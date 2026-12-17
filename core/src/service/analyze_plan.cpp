#include "plume_spark/service.hpp"

#include <algorithm>
#include <optional>

#include <absl/strings/str_cat.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <spdlog/spdlog.h>

#include "duckdb/main/database.hpp"
#include "plume/catalog/composition_inputs.hpp"
#include "plume_spark/ast/format.hpp"
#include "plume_spark/config_defaults.hpp"
#include "plume_spark/service/compile.hpp"
#include "plume_spark/types/spark_types.hpp"
#include "plume_spark/util/casts.hpp"
#include "plume_spark/util/plan_format.hpp"

namespace plume_spark {
    namespace sc = ::spark::connect;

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

        absl::StatusOr<std::string> explain_string(const sc::Plan &plan, const sc::AnalyzePlanRequest::Explain::ExplainMode mode,
                                                   const CompileConfig &cfg) {
            using Mode = sc::AnalyzePlanRequest::Explain;
            auto root = plan_root(plan);
            if (!root.ok()) return root.status();
            auto compiled = compile(**root, /*physical=*/true, cfg);
            if (!compiled.ok()) return compiled.status();

            const std::string physical = absl::StrCat("== Physical Plan ==\n", compiled->plan->ToString(), "\n");
            switch (mode) {
                case Mode::EXPLAIN_MODE_EXTENDED:
                case Mode::EXPLAIN_MODE_COST:      // no cost statistics to show
                case Mode::EXPLAIN_MODE_FORMATTED:
                    return absl::StrCat("== Parsed Logical Plan ==\n", util::format_plan(plan), "\n",
                                        "== Analyzed Logical Plan ==\n", compiled->analyzed, "\n",
                                        "== Optimized Logical Plan ==\n", ast::format_relation(*compiled->ast), "\n",
                                        physical);
                case Mode::EXPLAIN_MODE_CODEGEN: {
                    // the closest thing to Spark's generated code: the Dandelion composition that would run
                    duckdb::DuckDB db(nullptr);
                    duckdb::Connection con(db);
                    if (auto st = register_local_tables(con, *compiled->ast); !st.ok()) return st;
                    auto comp = plume::catalog::BuildDandelionComposition(con, *compiled->plan, "my_comp", cfg.converter);
                    if (comp.is_error()) return absl::InternalError(comp.error_msg());
                    return absl::StrCat(physical, "\n== Dandelion Composition ==\n", comp.unwrap().dsl, "\n");
                }
                default: // SIMPLE, UNSPECIFIED
                    return physical;
            }
        }

        absl::Status analyze_plan_impl(Session &sess, const sc::AnalyzePlanRequest &req, sc::AnalyzePlanResponse &res) {
            // only plans being compiled need it: a bad plume.* value doesn't fail e.g. spark_version
            const auto cfg = make_compile_config(sess);
            using R = sc::AnalyzePlanRequest;
            switch (req.analyze_case()) {
                case R::kSchema:
                case R::kTreeString: {
                    const bool is_schema = req.analyze_case() == R::kSchema;
                    auto root = plan_root(is_schema ? req.schema().plan() : req.tree_string().plan());
                    if (!root.ok()) return root.status();
                    if (!cfg.ok()) return cfg.status();
                    std::vector<ast::OutputColumn> cols;
                    if ((*root)->has_sql() && cfg->sql_dialect == SqlDialect::DuckDB) {
                        auto query = sql_query((*root)->sql());
                        if (!query.ok()) return query.status();
                        duckdb::DuckDB db(nullptr);
                        duckdb::Connection con(db);
                        auto compiled = compile_sql(con, *query, "analyze", *cfg);
                        if (!compiled.ok()) return compiled.status();
                        cols = std::move(compiled->cols);
                    } else {
                        auto compiled = compile(**root, /*physical=*/false, *cfg);
                        if (!compiled.ok()) return compiled.status();
                        cols = ast::output_of(*compiled->ast);
                    }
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
                    if (!cfg.ok()) return cfg.status();
                    auto s = explain_string(req.explain().plan(), req.explain().explain_mode(), *cfg);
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
                    if (!cfg.ok()) return cfg.status();
                    auto compiled = compile(**root, /*physical=*/false, *cfg); // an invalid plan is an error, like in Spark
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
} // namespace plume_spark
