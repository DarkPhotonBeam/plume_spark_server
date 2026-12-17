#include "plume_spark/service.hpp"

#include <algorithm>
#include <limits>
#include <optional>

#include <spdlog/spdlog.h>

#include "duckdb/main/database.hpp"
#include "plume/catalog/composition_inputs.hpp"
#include "plume/dandelion/composition.hpp"
#include "plume_spark/service/compile.hpp"
#include "plume_spark/service/dandelion.hpp"
#include "plume_spark/util/casts.hpp"
#include "plume_spark/util/plan_format.hpp"
#include "plume_spark/util/show_string.hpp"
#include "plume_spark/util/uuid.hpp"

namespace plume_spark {
    namespace sc = ::spark::connect;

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

    static grpc::Status run_on_dandelion_and_return(grpc::ServerWriter<sc::ExecutePlanResponse> *writer, Session &sess, const std::string &op_id, const sc::ShowString *show, const int show_rows, duckdb::Connection &con, std::shared_ptr<plume::plan::PhysicalPlan> plan, const plume::plan::PlannerConfig &converter_config, const std::vector<ast::OutputColumn> &spark_cols) {
        auto comp_res = plume::catalog::BuildDandelionComposition(con, *plan, "my_comp", converter_config);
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

        std::string url = sess.get_config("plume.dandelionUrl").value_or("http://localhost:8080");
        spdlog::warn("DANDELION URL: {}", url);
        auto resp = run_on_dandelion(body.unwrap(), url + "/hot/matmul", std::chrono::seconds(60));
        if (!resp.ok()) {
            spdlog::error("run on dandelion failed: {}", resp.status().ToString());
            return util::to_grpc(resp.status());
        }

        auto text = plume::dandelion::ParseAndRenderResponseBody(*resp, plan->output_schema);
        //spdlog::info("result:\n{}", text.is_ok() ? text.unwrap() : text.error_msg());


        /// CONVERSION STEP END


        auto sets = plume::dandelion::ParseResponseBody(*resp);
        if (sets.is_error()) return {grpc::StatusCode::INTERNAL, sets.error_msg()};
        auto owned_sets = std::move(sets).unwrap();                      // must be mutable: ImportBlockChunks swizzles

        //const auto out_cols = ast::output_of(*ast);
        const std::string tz = sess.get_config("spark.sql.session.timeZone").value_or("UTC");
        auto batches_res = to_record_batches(con, owned_sets, plan->output_schema, spark_cols, tz);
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

        auto make_response = [&] {
            sc::ExecutePlanResponse r;
            r.set_session_id(sess.session_id);
            r.set_server_side_session_id(sess.server_session_id);
            r.set_operation_id(op_id);
            r.set_response_id(util::generate_uuid_v4());
            return r;
        };

        if (req->plan().has_command()) {
            const auto &cmd = req->plan().command();
            if (cmd.has_create_dataframe_view()) {
                // DataFrame.createOrReplaceTempView / createTempView
                const auto &view = cmd.create_dataframe_view();
                if (view.is_global()) {
                    return {grpc::StatusCode::UNIMPLEMENTED, "global temporary views are not supported"};
                }
                auto name = temp_view_name(view.name());
                if (!name.ok()) return util::to_grpc(name.status());
                // like Spark, the view is resolved now: an invalid one fails here, not where it is used
                auto compile_config = make_compile_config(sess);
                if (!compile_config.ok()) return util::to_grpc(compile_config.status());
                if (auto c = compile(view.input(), /*physical=*/false, *compile_config); !c.ok()) {
                    return util::to_grpc(c.status());
                }
                if (!sess.create_temp_view(*name, view.input(), view.replace())) {
                    return util::to_grpc(absl::AlreadyExistsError(absl::StrCat(
                        "[TEMP_TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create the temporary view `", view.name(),
                        "` because it already exists. Choose a different name, drop or replace the existing view, or "
                        "add the IF NOT EXISTS clause to tolerate pre-existing views. SQLSTATE: 42P07")));
                }
                auto done = make_response();
                done.mutable_result_complete();
                writer->Write(done);
                return grpc::Status::OK;
            }
            if (!cmd.has_sql_command())
                return {grpc::StatusCode::UNIMPLEMENTED, "unsupported command"};
            // spark.sql(): like Spark for a query, run nothing and hand back the relation to build the DataFrame on;
            // the client executes it later with that relation as the plan root.
            const auto &sql_cmd = cmd.sql_command();
            sc::Relation rel;
            if (sql_cmd.has_input()) {
                if (!sql_cmd.input().has_sql())
                    return {grpc::StatusCode::UNIMPLEMENTED, "SQL commands on views of DataFrames are not supported"};
                rel = sql_cmd.input();
            } else {
                auto *sql = rel.mutable_sql();
                sql->set_query(sql_cmd.sql());
                *sql->mutable_args() = sql_cmd.args();
                *sql->mutable_pos_args() = sql_cmd.pos_args();
                *sql->mutable_named_arguments() = sql_cmd.named_arguments();
                *sql->mutable_pos_arguments() = sql_cmd.pos_arguments();
            }
            {
                // fail on the spark.sql() call for queries that don't parse or resolve, like Spark does
                auto compile_config = make_compile_config(sess);
                if (!compile_config.ok()) return util::to_grpc(compile_config.status());
                if (compile_config->sql_dialect == SqlDialect::DuckDB) {
                    auto query = sql_query(rel.sql());
                    if (!query.ok()) return util::to_grpc(query.status());
                    duckdb::DuckDB db(nullptr);
                    duckdb::Connection con(db);
                    if (auto c = compile_sql(con, *query, op_id, *compile_config); !c.ok())
                        return util::to_grpc(c.status());
                } else if (auto c = compile(rel, /*physical=*/false, *compile_config); !c.ok()) {
                    return util::to_grpc(c.status());
                }
            }
            auto res = make_response();
            *res.mutable_sql_command_result()->mutable_relation() = std::move(rel);
            if (!writer->Write(res)) return {grpc::StatusCode::CANCELLED, "client closed the stream"};
            auto done = make_response();
            done.mutable_result_complete();
            writer->Write(done);
            return grpc::Status::OK;
        }

        if (!req->plan().has_root()) {
            return grpc::Status::OK;
        }

        // df.show(): a ShowString root runs its input (only the rows it needs) and answers with the formatted table
        const sc::ShowString *show = req->plan().root().has_show_string() ? &req->plan().root().show_string() : nullptr;
        const int show_rows = show ? std::clamp(show->num_rows(), 0, std::numeric_limits<int32_t>::max() - 1) : 0;
        const sc::Relation &root = show ? show->input() : req->plan().root();
        const std::optional<uint64_t> limit =
            show ? std::optional<uint64_t>(static_cast<uint64_t>(show_rows) + 1) : std::nullopt;

        std::shared_ptr<plume::plan::PhysicalPlan> physical_plan;
        std::shared_ptr<plume::catalog::SourceCatalog> sql_catalog; // keeps a SQL plan's sources alive
        std::vector<ast::OutputColumn> out_cols;

        duckdb::DuckDB db(nullptr);
        duckdb::Connection con(db);

        auto compile_config = make_compile_config(sess);
        if (!compile_config.ok()) return util::to_grpc(compile_config.status());

        if (root.has_sql() && compile_config->sql_dialect == SqlDialect::DuckDB) {
            // DataFrame from spark.sql(), in DuckDB's dialect
            auto query = sql_query(root.sql());
            if (!query.ok()) return util::to_grpc(query.status());
            auto compiled = compile_sql(con, *query, op_id, *compile_config, limit);
            if (!compiled.ok()) return util::to_grpc(compiled.status());
            sql_catalog = std::move(compiled->catalog);
            physical_plan = std::move(compiled->plan);
            out_cols = std::move(compiled->cols);
        } else {
            // DataFrame API, and Spark SQL (AstBuilder parses it)
            auto compiled = compile(root, /*physical=*/true, *compile_config, limit);
            if (!compiled.ok()) return util::to_grpc(compiled.status());
            auto &ast = compiled->ast;
            if (auto st = register_local_tables(con, *ast); !st.ok()) return util::to_grpc(st);
            physical_plan = std::move(compiled->plan);
            out_cols = ast::output_of(*ast);
        }

        return run_on_dandelion_and_return(writer, sess, op_id, show, show_rows, con, std::move(physical_plan), compile_config->converter, out_cols);
    }
} // namespace plume_spark
