#include "plume_spark/service.hpp"
#include <google/protobuf/text_format.h>
#include <spdlog/spdlog.h>
#include <grpcpp/grpcpp.h>
#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>
#include <absl/status/statusor.h>

#include "plume_spark/config_defaults.hpp"
#include "plume_spark/util/uuid.hpp"
#include "plume_spark/ast_builder.hpp"
#include "plume_spark/ast/expression.hpp"
#include "plume_spark/util/casts.hpp"

#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "plume/parser/compile.hpp"
#include "plume/parser/converter.hpp"
#include "plume_spark/parser/builder.hpp"
#include <cpr/cpr.h>

#include "duckdb/common/arrow/arrow_converter.hpp"
#include "plume/dandelion/api.hpp"
#include "plume/memory/adapter.hpp"
#include "plume_spark/util/plan_format.hpp"
#include "plume_spark/ast/format.hpp"
#include "plume_spark/types/spark_types.hpp"
#include "plume_spark/util/show_string.hpp"
#include <algorithm>
#include <functional>
#include <limits>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>

namespace plume_spark {
    namespace sc = ::spark::connect;

    absl::StatusOr<plume::dandelion::BinaryData> run_on_dandelion(const plume::dandelion::BinaryData &body,
                                                              const std::string &url,       // e.g. "http://localhost:8080/hot/matmul"
                                                              std::chrono::milliseconds timeout) {
        cpr::Response resp = cpr::Post(
            cpr::Url{url},
            cpr::Body{reinterpret_cast<const char *>(body.data()), body.size()},   // binary body, no copy into a std::string first
            cpr::Header{{"Content-Type", "application/octet-stream"}},
            cpr::Timeout{timeout});

        if (resp.error)                                   // transport error: connection refused, timeout, ...
            return absl::UnavailableError("dandelion request failed: " + resp.error.message);
        if (resp.status_code < 200 || resp.status_code >= 300)
            return absl::InternalError("dandelion returned HTTP " + std::to_string(resp.status_code) + ": " + resp.text);

        return plume::dandelion::BinaryData(resp.text.begin(), resp.text.end());   // resp.text holds raw bytes
    }

    arrow::Result<std::shared_ptr<arrow::RecordBatch>>
    retype_batch(const std::shared_ptr<arrow::RecordBatch> &rb, const std::shared_ptr<arrow::Schema> &target) {
        std::vector<std::shared_ptr<arrow::Array>> cols;
        cols.reserve(rb->num_columns());
        for (int i = 0; i < rb->num_columns(); ++i) {
            std::shared_ptr<arrow::Array> col = rb->column(i);
            const auto &want = target->field(i)->type();
            if (!col->type()->Equals(*want)) {
                ARROW_ASSIGN_OR_RAISE(col, col->View(want)); // int64 -> timestamp[us]
            }
            cols.push_back(std::move(col));
        }
        return arrow::RecordBatch::Make(target, rb->num_rows(), std::move(cols));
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

    plume::parser::ConverterConfig make_converter_config() {
        plume::parser::ConverterConfig cfg{};
        cfg.filter_pushdown = false;
        cfg.projection_pushdown = false;
        return cfg;
    }

    // Loads the data of every local source (local files, LocalRelation) in the plan into `con`, where plume's
    // LOCAL_TABLE sources read it from when the composition is built. A source read twice is loaded once.
    absl::Status register_local_tables(duckdb::Connection &con, const ast::Relation &root) {
        std::vector<const catalog::DataSource *> done;
        absl::Status st;
        std::function<void(const ast::Relation &)> visit = [&](const ast::Relation &rel) {
            if (!st.ok()) return;
            if (const auto *r = std::get_if<ast::Read>(&rel.node); r && r->data_source->is_local()) {
                const auto *ds = r->data_source.get();
                if (std::ranges::find(done, ds) == done.end()) {
                    done.push_back(ds);
                    st = ds->materialize(con);
                    if (!st.ok()) return;
                }
            }
            ast::for_each_child(rel, visit);
        };
        visit(root);
        return st;
    }

    struct Compiled {
        ast::RelPtr ast;
        std::unique_ptr<plume::parser::PhysicalPlan> plan; // only set when asked for
    };

    // Resolves a plan into the AST and, if `physical`, lowers it to a plume physical plan (shared by
    // ExecutePlan and AnalyzePlan).
    // `limit` puts a Limit on top of the resolved plan (used by show(), which needs only the first rows).
    absl::StatusOr<Compiled> compile(const sc::Relation &root, const bool physical,
                                     const std::optional<uint64_t> limit = std::nullopt) {
        AstBuilder ast_builder;
        auto ast = ast_builder.build(root);
        if (!ast.ok()) {
            spdlog::error("building ast failed: {}", ast.status().ToString());
            return ast.status();
        }
        Compiled out{.ast = *std::move(ast), .plan = nullptr};
        if (limit.has_value()) {
            out.ast = std::make_unique<ast::Relation>(std::nullopt, ast::Limit{std::move(out.ast), *limit});
        }
        if (!physical) return out;

        parser::PlumeBuilder builder(*out.ast, make_converter_config());
        auto plan = builder.convert();
        if (!plan.ok()) {
            spdlog::error("Building plume physical plan failed: {}", plan.status().ToString());
            return plan.status();
        }
        out.plan = *std::move(plan);
        spdlog::debug("plume physical plan:\n{}", out.plan->ToString());
        return out;
    }

    grpc::Status SparkConnectServiceImpl::ExecutePlan(grpc::ServerContext *ctx,
                                                      const sc::ExecutePlanRequest *req,
                                                      grpc::ServerWriter<sc::ExecutePlanResponse> *writer) {
        try {
            return execute_plan_impl(ctx, req, writer);
        } catch (const std::exception &e) {
            spdlog::error("ExecutePlan threw: {}", e.what());
            return {grpc::StatusCode::INTERNAL, e.what()};
        }
    }

    grpc::Status SparkConnectServiceImpl::execute_plan_impl(grpc::ServerContext *ctx,
                                                      const sc::ExecutePlanRequest *req,
                                                      grpc::ServerWriter<sc::ExecutePlanResponse> *writer) {
        auto s = session_manager_.resolve(*req);
        if (!s.ok()) {
            return util::to_grpc(s.status());
        }
        auto &sess = **s;

        const std::string op_id = req->has_operation_id() ? req->operation_id() : util::generate_uuid_v4();

        spdlog::debug("ExecutePlanRequest:\n{}\n{}", util::msg_to_text(*req), util::format_plan(req->plan()));

        if (!req->has_plan() || !req->plan().has_root()) {
            return grpc::Status::OK;
        }

        // df.show(): a ShowString root runs its input (only the rows it needs) and answers with the formatted table
        const sc::ShowString *show = req->plan().root().has_show_string() ? &req->plan().root().show_string() : nullptr;
        const int show_rows = show ? std::clamp(show->num_rows(), 0, std::numeric_limits<int32_t>::max() - 1) : 0;
        const sc::Relation &root = show ? show->input() : req->plan().root();

        auto compiled = compile(root, /*physical=*/true,
                                show ? std::optional<uint64_t>(static_cast<uint64_t>(show_rows) + 1) : std::nullopt);
        if (!compiled.ok()) return util::to_grpc(compiled.status());
        auto &ast = compiled->ast;

        /// CONVERSION STEP BEGIN

        const plume::parser::ConverterConfig converter_config = make_converter_config();

        plume::parser::CompiledComposition cc;
        cc.plan = std::move(compiled->plan);

        duckdb::DuckDB db(nullptr);
        duckdb::Connection con(db);
        if (auto st = register_local_tables(con, *ast); !st.ok()) return util::to_grpc(st);

        auto comp_res = plume::dandelion::BuildDandelionComposition(con, *cc.plan, "my_comp", converter_config);
        if (comp_res.is_error()) {
            spdlog::error("Building Dandelion Composition failed: {}", comp_res.error_msg());
            return {grpc::StatusCode::INTERNAL, comp_res.error_msg()};
        }

        spdlog::debug("Composition:\n{}", comp_res.unwrap().dsl);

        auto body = plume::dandelion::InvocationBody(comp_res.unwrap(), false);

        if (body.is_error()) {
            spdlog::error("Building Body failed: {}", body.error_msg());
            return {grpc::StatusCode::INTERNAL, body.error_msg()};
        }

        auto resp = run_on_dandelion(body.unwrap(), "http://localhost:9090/hot/matmul", std::chrono::seconds(60));
        if (!resp.ok()) {
            spdlog::error("run on dandelion failed: {}", resp.status().ToString());
            return util::to_grpc(resp.status());
        }

        auto text = plume::dandelion::ParseAndRenderResponseBody(*resp, cc.plan->output_schema);
        //spdlog::info("result:\n{}", text.is_ok() ? text.unwrap() : text.error_msg());


        /// CONVERSION STEP END


        auto sets = plume::dandelion::ParseResponseBody(*resp);
        if (sets.is_error()) return {grpc::StatusCode::INTERNAL, sets.error_msg()};
        auto owned_sets = std::move(sets).unwrap();                      // must be mutable: ImportBlockChunks swizzles

        const auto out_cols = ast::output_of(*ast);
        const std::string tz = sess.get_config("spark.sql.session.timeZone").value_or("UTC");
        auto batches_res = to_record_batches(con, owned_sets, cc.plan->output_schema, out_cols, tz);
        if (!batches_res.ok()) return {grpc::StatusCode::INTERNAL, batches_res.status().ToString()};
        auto batches = *batches_res;

        if (show) {
            auto text = util::show_string(batches, show_rows, show->truncate(), show->vertical());
            if (!text.ok()) return util::to_grpc(text.status());
            auto batch = util::show_string_batch(*std::move(text));
            if (!batch.ok()) return util::to_grpc(batch.status());
            batches = {*std::move(batch)};
        }



        auto make_response = [&] {
            sc::ExecutePlanResponse r;
            r.set_session_id(sess.session_id);
            r.set_server_side_session_id(sess.server_session_id);
            r.set_operation_id(op_id);
            r.set_response_id(util::generate_uuid_v4());
            return r;
        };


        // std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
        // auto dummy_batch = util::make_range_batch(20);
        // if (!dummy_batch.ok()) {
        //     spdlog::error("make_range_batch failed");
        //     return {grpc::StatusCode::INTERNAL, dummy_batch.status().ToString()};
        // }
        // batches.push_back(*dummy_batch);


        for (const auto &b : batches) {
            auto ipc = util::to_ipc_stream(*b);
            if (!ipc.ok()) return {grpc::StatusCode::INTERNAL, ipc.status().ToString()};

            auto res = make_response();
            auto *ab = res.mutable_arrow_batch();
            ab->set_row_count(b->num_rows());
            ab->set_data(std::move(*ipc));
            if (!writer->Write(res)) {
                return {grpc::StatusCode::CANCELLED, "client closed the stream"};
            }
        }

        auto done = make_response();
        done.mutable_result_complete();
        writer->Write(done);

        return grpc::Status::OK;
    }

    namespace {
        absl::StatusOr<const sc::Relation *> plan_root(const sc::Plan &plan) {
            if (!plan.has_root()) return absl::InvalidArgumentError("AnalyzePlan expects a relation, not a command");
            return &plan.root();
        }

        // stable key of a relation for the persist bookkeeping (map fields are serialized in a fixed order)
        std::string relation_key(const sc::Relation &rel) {
            std::string key;
            {
                google::protobuf::io::StringOutputStream sos(&key);
                google::protobuf::io::CodedOutputStream cos(&sos);
                cos.SetSerializationDeterministic(true);
                rel.SerializeToCodedStream(&cos);
            } // flushed when the streams go out of scope
            return key;
        }

        sc::StorageLevel storage_level(const bool disk, const bool memory, const bool deserialized) {
            sc::StorageLevel l;
            l.set_use_disk(disk);
            l.set_use_memory(memory);
            l.set_use_off_heap(false);
            l.set_deserialized(deserialized);
            l.set_replication(1);
            return l;
        }

        void collect_input_files(const ast::Relation &rel, std::vector<std::string> &out) {
            if (const auto *r = std::get_if<ast::Read>(&rel.node)) {
                for (const auto &path : r->data_source->plume_src()->paths) {
                    if (std::ranges::find(out, path) == out.end()) out.push_back(path);
                }
            }
            ast::for_each_child(rel, [&](const ast::Relation &c) { collect_input_files(c, out); });
        }

        absl::StatusOr<std::string> explain_string(const sc::Plan &plan, const sc::AnalyzePlanRequest::Explain::ExplainMode mode) {
            using Mode = sc::AnalyzePlanRequest::Explain;
            auto root = plan_root(plan);
            if (!root.ok()) return root.status();
            auto compiled = compile(**root, /*physical=*/true);
            if (!compiled.ok()) return compiled.status();

            const std::string physical = absl::StrCat("== Physical Plan ==\n", compiled->plan->ToString(), "\n");
            switch (mode) {
                case Mode::EXPLAIN_MODE_EXTENDED:
                case Mode::EXPLAIN_MODE_COST:      // no cost statistics to show
                case Mode::EXPLAIN_MODE_FORMATTED:
                    return absl::StrCat("== Parsed Logical Plan ==\n", util::format_plan(plan), "\n",
                                        "== Analyzed Logical Plan ==\n", ast::format_relation(*compiled->ast), "\n",
                                        physical);
                case Mode::EXPLAIN_MODE_CODEGEN: {
                    // the closest thing to Spark's generated code: the Dandelion composition that would run
                    duckdb::DuckDB db(nullptr);
                    duckdb::Connection con(db);
                    if (auto st = register_local_tables(con, *compiled->ast); !st.ok()) return st;
                    auto comp = plume::dandelion::BuildDandelionComposition(con, *compiled->plan, "my_comp",
                                                                            make_converter_config());
                    if (comp.is_error()) return absl::InternalError(comp.error_msg());
                    return absl::StrCat(physical, "\n== Dandelion Composition ==\n", comp.unwrap().dsl, "\n");
                }
                default: // SIMPLE, UNSPECIFIED
                    return physical;
            }
        }

        absl::Status analyze_plan_impl(Session &sess, const sc::AnalyzePlanRequest &req, sc::AnalyzePlanResponse &res) {
            using R = sc::AnalyzePlanRequest;
            switch (req.analyze_case()) {
                case R::kSchema:
                case R::kTreeString: {
                    const bool is_schema = req.analyze_case() == R::kSchema;
                    auto root = plan_root(is_schema ? req.schema().plan() : req.tree_string().plan());
                    if (!root.ok()) return root.status();
                    auto compiled = compile(**root, /*physical=*/false);
                    if (!compiled.ok()) return compiled.status();
                    const auto cols = ast::output_of(*compiled->ast);
                    if (is_schema) {
                        auto schema = types::schema_to_proto(cols);
                        if (!schema.ok()) return schema.status();
                        *res.mutable_schema()->mutable_schema() = *std::move(schema);
                    } else {
                        const auto &ts = req.tree_string();
                        res.mutable_tree_string()->set_tree_string(
                            types::tree_string(cols, ts.has_level() ? std::optional<int>(ts.level()) : std::nullopt));
                    }
                    return absl::OkStatus();
                }
                case R::kExplain: {
                    auto s = explain_string(req.explain().plan(), req.explain().explain_mode());
                    if (!s.ok()) return s.status();
                    res.mutable_explain()->set_explain_string(*std::move(s));
                    return absl::OkStatus();
                }
                case R::kSparkVersion:
                    res.mutable_spark_version()->set_version(std::string(kSparkVersion));
                    return absl::OkStatus();
                case R::kIsLocal:
                case R::kIsStreaming:
                case R::kInputFiles: {
                    const sc::Plan &plan = req.analyze_case() == R::kIsLocal       ? req.is_local().plan()
                                         : req.analyze_case() == R::kIsStreaming ? req.is_streaming().plan()
                                                                                 : req.input_files().plan();
                    auto root = plan_root(plan);
                    if (!root.ok()) return root.status();
                    auto compiled = compile(**root, /*physical=*/false); // an invalid plan is an error, like in Spark
                    if (!compiled.ok()) return compiled.status();
                    if (req.analyze_case() == R::kIsLocal) {
                        res.mutable_is_local()->set_is_local(false); // no local relations yet
                    } else if (req.analyze_case() == R::kIsStreaming) {
                        res.mutable_is_streaming()->set_is_streaming(false);
                    } else {
                        std::vector<std::string> files;
                        collect_input_files(*compiled->ast, files);
                        for (auto &f : files) res.mutable_input_files()->add_files(std::move(f));
                    }
                    return absl::OkStatus();
                }
                case R::kPersist: {
                    // nothing is cached: results are recomputed, only the level is remembered
                    const auto &p = req.persist();
                    sess.set_storage_level(relation_key(p.relation()),
                                           p.has_storage_level() ? p.storage_level()
                                                                 : storage_level(true, true, true)); // MEMORY_AND_DISK_DESER
                    res.mutable_persist();
                    return absl::OkStatus();
                }
                case R::kUnpersist:
                    sess.clear_storage_level(relation_key(req.unpersist().relation()));
                    res.mutable_unpersist();
                    return absl::OkStatus();
                case R::kGetStorageLevel: {
                    auto level = sess.storage_level(relation_key(req.get_storage_level().relation()));
                    *res.mutable_get_storage_level()->mutable_storage_level() =
                        level.value_or(storage_level(false, false, false)); // NONE
                    return absl::OkStatus();
                }
                case R::kDdlParse:
                    return absl::UnimplementedError("AnalyzePlan ddl_parse not implemented");
                case R::kSameSemantics:
                    return absl::UnimplementedError("AnalyzePlan same_semantics not implemented");
                case R::kSemanticHash:
                    return absl::UnimplementedError("AnalyzePlan semantic_hash not implemented");
                case R::kJsonToDdl:
                    return absl::UnimplementedError("AnalyzePlan json_to_ddl not implemented");
                case R::ANALYZE_NOT_SET:
                    return absl::InvalidArgumentError("AnalyzePlan request without an analysis");
            }
            return absl::UnimplementedError("unknown AnalyzePlan analysis");
        }
    }

    grpc::Status SparkConnectServiceImpl::AnalyzePlan(grpc::ServerContext *ctx,
                                                      const sc::AnalyzePlanRequest *req,
                                                      sc::AnalyzePlanResponse *res) {
        auto s = session_manager_.resolve(*req);
        if (!s.ok()) {
            return util::to_grpc(s.status());
        }
        auto &sess = **s;

        spdlog::debug("AnalyzePlanRequest:\n{}", util::msg_to_text(*req));

        res->set_session_id(sess.session_id);
        res->set_server_side_session_id(sess.server_session_id);
        try {
            return util::to_grpc(analyze_plan_impl(sess, *req, *res));
        } catch (const std::exception &e) {
            spdlog::error("AnalyzePlan threw: {}", e.what());
            return {grpc::StatusCode::INTERNAL, e.what()};
        }
    }

    grpc::Status SparkConnectServiceImpl::Config(grpc::ServerContext *ctx,
                                                 const sc::ConfigRequest *req,
                                                 sc::ConfigResponse *res) {
        auto s = session_manager_.resolve(*req);
        if (!s.ok()) {
            return util::to_grpc(s.status());
        }
        auto &sess = **s;


        res->set_session_id(req->session_id());
        res->set_server_side_session_id(sess.server_session_id);

        spdlog::debug("ConfigRequest:\n{}", util::msg_to_text(*req));

        auto add_pair = [&](const std::string &key, const std::optional<std::string> &value) {
            auto *p = res->add_pairs();
            p->set_key(key);
            if (value) p->set_value(*value);
        };

        auto &op = req->operation();
        switch (op.op_type_case()) {
            case sc::ConfigRequest_Operation::kSet: {
                spdlog::debug("ConfigOperation SET");
                std::vector<std::pair<std::string, std::string>> pairs;
                pairs.reserve(op.set().pairs_size());
                for (const auto &kv : op.set().pairs()) {
                    if (kv.has_value()) pairs.emplace_back(kv.key(), kv.value());
                }
                sess.set_configs(pairs);
                return grpc::Status::OK;
            }
            case sc::ConfigRequest_Operation::kGet: {
                spdlog::debug("ConfigOperation GET, keys:\n{}", util::msg_to_text(op.get()));
                for (const auto &k : op.get().keys()) {
                    add_pair(k, sess.get_config(k));
                }
                return grpc::Status::OK;
            }
            case sc::ConfigRequest_Operation::kGetWithDefault: {
                spdlog::debug("ConfigOperation GET_WITH_DEFAULT");
                for (const auto &kv : op.get_with_default().pairs()) {
                    auto v = sess.get_config(kv.key());
                    if (!v && kv.has_value()) v = kv.value();
                    add_pair(kv.key(), v);
                }
                return grpc::Status::OK;
            }
            case sc::ConfigRequest_Operation::kGetOption: {
                spdlog::debug("ConfigOperation GET_OPTION");
                for (const auto &k : op.get_option().keys()) {
                    add_pair(k, sess.get_config(k));
                }
                return grpc::Status::OK;
                break;
            }
            case sc::ConfigRequest_Operation::kGetAll:
                spdlog::debug("ConfigOperation GET_ALL");
                break;
            case sc::ConfigRequest_Operation::kUnset:
                spdlog::debug("ConfigOperation UNSET");
                break;
            case sc::ConfigRequest_Operation::kIsModifiable:
                spdlog::debug("ConfigOperation IS_MODIFIABLE");
                break;
            case sc::ConfigRequest_Operation::OP_TYPE_NOT_SET:
                spdlog::debug("ConfigOperation OP_TYPE_NOT_SET");
                return {grpc::StatusCode::INVALID_ARGUMENT, "ConfigRequest without operation"};
        }

        return {grpc::StatusCode::UNIMPLEMENTED, "Config not implemented yet"};
    }

    grpc::Status SparkConnectServiceImpl::ReleaseExecute(grpc::ServerContext *ctx,
                                                         const sc::ReleaseExecuteRequest *req,
                                                         sc::ReleaseExecuteResponse *res) {
        auto s = session_manager_.resolve(*req);
        if (!s.ok()) {
            return util::to_grpc(s.status());
        }
        auto &sess = **s;

        spdlog::debug("ReleaseExecuteRequest:\n{}", util::msg_to_text(*req));
        res->set_session_id(req->session_id());
        res->set_server_side_session_id(sess.server_session_id);
        return grpc::Status::OK;
    }
} // namespace plume_spark
