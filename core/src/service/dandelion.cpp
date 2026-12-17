#include "plume_spark/service/dandelion.hpp"

#include <arrow/c/bridge.h>
#include <cpr/cpr.h>

#include "duckdb/common/arrow/arrow_converter.hpp"
#include "plume/memory/adapter.hpp"
#include "plume/parser/converter.hpp"
#include "plume_spark/types/data_type.hpp"

namespace plume_spark {
    absl::StatusOr<plume::dandelion::BinaryData> run_on_dandelion(const plume::dandelion::BinaryData &body,
                                                              const std::string &url,       // e.g. "http://localhost:8080/hot/matmul"
                                                              std::chrono::milliseconds timeout) {
        cpr::Response resp = cpr::Post(
            cpr::Url{url},
            cpr::Body{reinterpret_cast<const char *>(body.data()), body.size()},   // binary body, no copy into a std::string first
            cpr::Header{{"Content-Type", "application/octet-stream"}},
            cpr::Timeout{timeout});

        // Transport error: connection refused, timeout, ... Not UNAVAILABLE: Spark clients retry that with
        // ReattachExecute, which isn't implemented, so they'd report an empty UNIMPLEMENTED instead of this message.
        if (resp.error)
            return absl::FailedPreconditionError("dandelion request to " + url + " failed: " + resp.error.message +
                                                 " (check plume.dandelionUrl)");
        if (resp.status_code < 200 || resp.status_code >= 300)
            return absl::InternalError("dandelion returned HTTP " + std::to_string(resp.status_code) + ": " + resp.text);

        return plume::dandelion::BinaryData(resp.text.begin(), resp.text.end());   // resp.text holds raw bytes
    }

    arrow::Result<std::vector<std::shared_ptr<arrow::RecordBatch>>>
    to_record_batches(duckdb::Connection &con, plume::dandelion::DataSetVec &sets, const plume::Schema &out_schema, const std::vector<ast::OutputColumn> &spark_cols, const std::string &session_tz) {
        // Arrow schema from the plan, so an empty result still has one.
         duckdb::vector<duckdb::LogicalType> types;
        duckdb::vector<std::string> names;
        for (const auto &c : out_schema.columns) {
            types.push_back(plume::ToLogicalType(c.type));
            names.push_back(c.name);
        }
        duckdb::ClientProperties props = con.context->GetClientProperties();
        ArrowSchema c_schema;
        duckdb::ArrowConverter::ToArrowSchema(&c_schema, types, names, props);
        ARROW_ASSIGN_OR_RAISE(auto plume_schema, arrow::ImportSchema(&c_schema));   // timestamps are int64 here

        // (1) Spark-facing schema: Spark's types and nullability on top of plume's physical layout.
        if (static_cast<size_t>(plume_schema->num_fields()) != spark_cols.size())
            return arrow::Status::Invalid("plan output and AST output have different column counts");
        arrow::FieldVector fields;
        for (int i = 0; i < plume_schema->num_fields(); ++i) {
            auto f = plume_schema->field(i);
            const auto id = spark_cols[i].type.id();
            if (id == types::TypeId::Timestamp || id == types::TypeId::TimestampNtz) {
                if (f->type()->id() != arrow::Type::INT64)   // only relabel when the layout is identical
                    return arrow::Status::Invalid("timestamp column '", f->name(), "' is not int64 in the plan");
                f = f->WithType(id == types::TypeId::Timestamp
                                    ? arrow::timestamp(arrow::TimeUnit::MICRO, session_tz)   // like Spark's ArrowUtils
                                    : arrow::timestamp(arrow::TimeUnit::MICRO));             // NTZ: no time zone
            }
            fields.push_back(f->WithNullable(spark_cols[i].nullable));
        }
        auto schema = arrow::schema(std::move(fields));

        std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
        plume::dandelion::DataSetVec::value_type no_items;
        auto &items = sets.empty() ? no_items : sets[0]; // no sets: still return an empty batch with the schema
        for (auto &item : items) {
            plume::Schema block_schema;
            auto chunks = plume::memory::ImportBlockChunks(item.data.data(), item.data.size(), block_schema);
            if (chunks.is_error()) return arrow::Status::Invalid(chunks.error_msg());
            for (auto &chunk : std::move(chunks).unwrap()) {
                if (chunk->GetTypes() != types)
                    return arrow::Status::Invalid("result block types differ from the plan's output schema");
                ArrowArray c_array;
                duckdb::ArrowConverter::ToArrowArray(*chunk, &c_array, props, {});
                // (2) import with the Spark schema: int64 buffers are read as timestamp[us], no copy
                ARROW_ASSIGN_OR_RAISE(auto rb, arrow::ImportRecordBatch(&c_array, schema));
                batches.push_back(std::move(rb));
            }
        }

        if (batches.empty()) {
            auto eb = arrow::RecordBatch::MakeEmpty(schema);
            if (!eb.ok()) return eb.status();
            batches.push_back(*std::move(eb));
        }
        return batches;
    }
} // namespace plume_spark
