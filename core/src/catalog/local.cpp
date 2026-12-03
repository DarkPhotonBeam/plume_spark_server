// Local sources (server-local files and Spark Connect LocalRelations) run as plume LOCAL_TABLE sources:
// plume reads them from a DuckDB table at composition time. This file builds those tables.
#include "plume_spark/catalog/data_source.hpp"

#include <exception>

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <arrow/array.h>
#include <arrow/csv/api.h>
#include <arrow/io/file.h>
#include <arrow/util/decimal.h>
#include <arrow/table.h>
#include <parquet/arrow/reader.h>
#include <parquet/exception.h>

#include "duckdb/common/types/value.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parser/keyword_helper.hpp"

namespace plume_spark::catalog {
    namespace {
        absl::Status from_arrow_status(const arrow::Status &st) {
            return st.ok() ? absl::OkStatus() : absl::InvalidArgumentError(st.ToString());
        }

        int64_t to_micros(const int64_t v, const arrow::TimeUnit::type unit) {
            switch (unit) {
                case arrow::TimeUnit::SECOND: return v * 1'000'000;
                case arrow::TimeUnit::MILLI: return v * 1'000;
                case arrow::TimeUnit::MICRO: return v;
                case arrow::TimeUnit::NANO: return v / 1'000;
            }
            return v;
        }

        // The value at `row` as a DuckDB value (cast to the table's column type when appended).
        absl::StatusOr<duckdb::Value> cell(const arrow::Array &a, const int64_t row) {
            if (a.IsNull(row)) return duckdb::Value();
            switch (a.type_id()) {
                case arrow::Type::BOOL: return duckdb::Value::BOOLEAN(static_cast<const arrow::BooleanArray &>(a).Value(row));
                case arrow::Type::INT8: return duckdb::Value::TINYINT(static_cast<const arrow::Int8Array &>(a).Value(row));
                case arrow::Type::INT16: return duckdb::Value::SMALLINT(static_cast<const arrow::Int16Array &>(a).Value(row));
                case arrow::Type::INT32: return duckdb::Value::INTEGER(static_cast<const arrow::Int32Array &>(a).Value(row));
                case arrow::Type::INT64: return duckdb::Value::BIGINT(static_cast<const arrow::Int64Array &>(a).Value(row));
                case arrow::Type::UINT8: return duckdb::Value::SMALLINT(static_cast<const arrow::UInt8Array &>(a).Value(row));
                case arrow::Type::UINT16: return duckdb::Value::INTEGER(static_cast<const arrow::UInt16Array &>(a).Value(row));
                case arrow::Type::UINT32: return duckdb::Value::BIGINT(static_cast<const arrow::UInt32Array &>(a).Value(row));
                case arrow::Type::FLOAT: return duckdb::Value::FLOAT(static_cast<const arrow::FloatArray &>(a).Value(row));
                case arrow::Type::DOUBLE: return duckdb::Value::DOUBLE(static_cast<const arrow::DoubleArray &>(a).Value(row));
                case arrow::Type::STRING:
                    return duckdb::Value(std::string(static_cast<const arrow::StringArray &>(a).GetView(row)));
                case arrow::Type::LARGE_STRING:
                    return duckdb::Value(std::string(static_cast<const arrow::LargeStringArray &>(a).GetView(row)));
                case arrow::Type::DATE32:
                    return duckdb::Value::DATE(duckdb::date_t(static_cast<const arrow::Date32Array &>(a).Value(row)));
                case arrow::Type::DATE64:
                    return duckdb::Value::DATE(duckdb::date_t(
                        static_cast<int32_t>(static_cast<const arrow::Date64Array &>(a).Value(row) / 86'400'000)));
                case arrow::Type::TIMESTAMP: {
                    // plume has no timestamp type: timestamps travel as int64 microseconds since the epoch
                    const auto &ts = static_cast<const arrow::TimestampArray &>(a);
                    const auto unit = static_cast<const arrow::TimestampType &>(*a.type()).unit();
                    return duckdb::Value::BIGINT(to_micros(ts.Value(row), unit));
                }
                case arrow::Type::DECIMAL128: {
                    const auto &d = static_cast<const arrow::Decimal128Array &>(a);
                    const auto &type = static_cast<const arrow::Decimal128Type &>(*a.type());
                    const arrow::Decimal128 v(d.GetValue(row));
                    const auto width = static_cast<uint8_t>(type.precision());
                    const auto scale = static_cast<uint8_t>(type.scale());
                    if (width <= 18) { // DuckDB stores these in an int64; the hugeint overload is for wider ones only
                        return duckdb::Value::DECIMAL(static_cast<int64_t>(v.low_bits()), width, scale);
                    }
                    return duckdb::Value::DECIMAL(duckdb::hugeint_t(v.high_bits(), v.low_bits()), width, scale);
                }
                case arrow::Type::DICTIONARY: {
                    const auto &d = static_cast<const arrow::DictionaryArray &>(a);
                    return cell(*d.dictionary(), d.GetValueIndex(row));
                }
                default:
                    return absl::UnimplementedError(absl::StrCat("cannot load Arrow type ", a.type()->ToString(), " into a local table"));
            }
        }

        absl::StatusOr<std::shared_ptr<arrow::Table>> read_parquet_file(const std::string &path) {
            auto file = arrow::io::ReadableFile::Open(path);
            if (!file.ok()) return from_arrow_status(file.status());
            try {
                auto reader = parquet::arrow::OpenFile(*file, arrow::default_memory_pool());
                if (!reader.ok()) return from_arrow_status(reader.status());
                auto table = (*reader)->ReadTable();
                if (!table.ok()) return from_arrow_status(table.status());
                return *table;
            } catch (const parquet::ParquetException &e) {
                return absl::InvalidArgumentError(absl::StrCat("reading '", path, "': ", e.what()));
            }
        }

        absl::StatusOr<std::shared_ptr<arrow::DataType>> csv_column_type(const plume::ColumnType &t) {
            switch (t.id) {
                case plume::TypeId::VARCHAR: return arrow::utf8();
                case plume::TypeId::INT64: return arrow::int64();
                case plume::TypeId::DOUBLE: return arrow::float64();
                case plume::TypeId::BOOLEAN: return arrow::boolean();
                default:
                    return absl::InternalError(absl::StrCat("unexpected CSV column type ", static_cast<int>(t.id)));
            }
        }

        // Reads with the schema the source was resolved to (names and types), so the rows match what Spark was told.
        absl::StatusOr<std::shared_ptr<arrow::Table>> read_csv_file(const std::string &path, const CsvOptions &opts,
                                                                    const plume::Schema &schema) {
            auto file = arrow::io::ReadableFile::Open(path);
            if (!file.ok()) return from_arrow_status(file.status());

            auto read = arrow::csv::ReadOptions::Defaults();
            read.skip_rows = opts.header ? 1 : 0;
            auto parse = arrow::csv::ParseOptions::Defaults();
            parse.delimiter = opts.delimiter;
            auto convert = arrow::csv::ConvertOptions::Defaults();
            convert.null_values = {""}; // Spark's default nullValue: only an empty field is null
            convert.strings_can_be_null = true;
            convert.true_values = {"true", "True", "TRUE"};
            convert.false_values = {"false", "False", "FALSE"};
            for (const auto &c : schema.columns) {
                read.column_names.push_back(c.name);
                auto t = csv_column_type(c.type);
                if (!t.ok()) return t.status();
                convert.column_types[c.name] = *t;
            }

            auto reader = arrow::csv::TableReader::Make(arrow::io::default_io_context(), *file, read, parse, convert);
            if (!reader.ok()) return from_arrow_status(reader.status());
            auto table = (*reader)->Read();
            if (!table.ok()) return absl::InvalidArgumentError(absl::StrCat("reading '", path, "': ", table.status().ToString()));
            return *table;
        }
    }

    absl::Status load_arrow_table(duckdb::Connection &con, const std::string &name, const arrow::Table &table,
                                  const plume::Schema &schema) {
        if (table.num_columns() != static_cast<int>(schema.columns.size())) {
            return absl::InvalidArgumentError(absl::StrCat("local table '", name, "' has ", table.num_columns(),
                                                           " columns, its schema ", schema.columns.size()));
        }

        std::vector<duckdb::LogicalType> types;
        std::vector<std::string> defs;
        for (const auto &c : schema.columns) {
            types.push_back(plume::ToLogicalType(c.type));
            defs.push_back(absl::StrCat(duckdb::SQLQuotedIdentifier::ToString(c.name), " ", types.back().ToString()));
        }
        const std::string create = absl::StrCat("CREATE TABLE ", duckdb::SQLQuotedIdentifier::ToString(name), " (",
                                                absl::StrJoin(defs, ", "), ")");
        if (auto r = con.Query(create); r->HasError()) {
            return absl::InternalError(absl::StrCat("creating local table '", name, "': ", r->GetError()));
        }

        try {
            duckdb::Appender appender(con, duckdb::Identifier(name));
            for (const auto &batch : arrow::TableBatchReader(table)) {
                if (!batch.ok()) return from_arrow_status(batch.status());
                const auto &rb = **batch;
                for (int64_t row = 0; row < rb.num_rows(); ++row) {
                    appender.BeginRow();
                    for (int col = 0; col < rb.num_columns(); ++col) {
                        auto v = cell(*rb.column(col), row);
                        if (!v.ok()) return v.status();
                        appender.Append(v->DefaultCastAs(types[col]));
                    }
                    appender.EndRow();
                }
            }
            appender.Close();
        } catch (const std::exception &e) {
            return absl::InvalidArgumentError(absl::StrCat("loading local table '", name, "': ", e.what()));
        }
        return absl::OkStatus();
    }

    absl::Status DataSource::materialize(duckdb::Connection &con) const {
        if (!local_) return absl::InternalError("materialize called on a remote source");
        const auto &plume_schema = *plume_src_->schema;

        std::shared_ptr<arrow::Table> table = local_->table;
        if (!table) {
            std::vector<std::shared_ptr<arrow::Table>> parts;
            for (const auto &path : local_->paths) {
                auto part = format_ == Format::Csv ? read_csv_file(path, local_->csv, plume_schema) : read_parquet_file(path);
                if (!part.ok()) return part.status();
                parts.push_back(*std::move(part));
            }
            auto all = arrow::ConcatenateTables(parts);
            if (!all.ok()) {
                return absl::InvalidArgumentError(absl::StrCat("the files of one read have different schemas: ", all.status().ToString()));
            }
            table = *std::move(all);
        }
        return load_arrow_table(con, plume_src_->name, *table, plume_schema);
    }
}
