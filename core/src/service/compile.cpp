#include "plume_spark/service/compile.hpp"

#include <algorithm>
#include <functional>

#include <absl/strings/str_cat.h>
#include <spdlog/spdlog.h>

#include "duckdb/main/database.hpp"
#include "plume/catalog/plume_remote.hpp"
#include "plume/parser/compile.hpp"
#include "plume_spark/ast_builder.hpp"
#include "plume_spark/ast/format.hpp"
#include "plume_spark/catalog/data_source.hpp"
#include "plume_spark/optimizer/optimizer.hpp"
#include "plume_spark/parser/builder.hpp"

namespace plume_spark {
    namespace sc = ::spark::connect;

    plume::parser::ConverterConfig make_converter_config() {
        plume::parser::ConverterConfig cfg{};
        cfg.filter_pushdown = true;
        cfg.projection_pushdown = true;
        return cfg;
    }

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

    absl::StatusOr<Compiled> compile(const sc::Relation &root, const bool physical,
                                     const std::optional<uint64_t> limit) {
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
        out.analyzed = ast::format_relation(*out.ast);

        const auto cfg = make_converter_config();
        auto optimized = optimizer::optimize(std::move(out.ast), {.filter_pushdown = cfg.filter_pushdown,
                                                                  .projection_pushdown = cfg.projection_pushdown});
        if (!optimized.ok()) {
            spdlog::error("optimizing ast failed: {}", optimized.status().ToString());
            return optimized.status();
        }
        out.ast = *std::move(optimized);
        if (!physical) return out;

        parser::PlumeBuilder builder(*out.ast, cfg);
        auto plan = builder.convert();
        if (!plan.ok()) {
            spdlog::error("Building plume physical plan failed: {}", plan.status().ToString());
            return plan.status();
        }
        out.plan = *std::move(plan);
        spdlog::debug("plume physical plan:\n{}", out.plan->ToString());
        return out;
    }

    // Spark-facing output columns of a plan compiled from SQL, read off plume's output schema.
    static absl::StatusOr<std::vector<ast::OutputColumn>> output_from_plume(const plume::Schema &schema) {
        auto fields = catalog::schema_from_plume(schema);
        if (!fields.ok()) return fields.status();
        std::vector<ast::OutputColumn> out;
        out.reserve(fields->size());
        for (size_t i = 0; i < fields->size(); ++i) {
            auto &f = (*fields)[i];
            out.push_back(ast::OutputColumn{.id = ast::ColumnId{i}, .name = std::move(f.name), .qualifier = "",
                                            .type = std::move(f.type), .nullable = f.nullable});
        }
        return out;
    }

    absl::StatusOr<std::string> sql_query(const sc::SQL &sql) {
        if (!sql.args().empty() || !sql.pos_args().empty() || !sql.named_arguments().empty() ||
            !sql.pos_arguments().empty())
            return absl::UnimplementedError("parameterized SQL queries are not supported");
        return sql.query();
    }

    absl::StatusOr<CompiledSql> compile_sql(duckdb::Connection &con, const std::string &query,
                                            const std::string &name,
                                            const std::optional<uint64_t> limit) {
        const std::string q = limit ? absl::StrCat("SELECT * FROM (", query, ") LIMIT ", *limit) : query;
        CompiledSql out;
        out.catalog = std::make_shared<plume::catalog::SourceCatalog>();
        // plume rewrites file sources into plume_remote(...) calls, which DuckDB must know to bind them
        auto registry = duckdb::make_shared_ptr<plume::catalog::PlumeRemoteInfo>();
        registry->catalog = out.catalog;
        plume::catalog::RegisterPlumeRemote(con, std::move(registry));
        auto cc = plume::parser::CompileQuery(con, *out.catalog, q, name, make_converter_config());
        if (cc.is_error()) return absl::InvalidArgumentError(absl::StrCat("compiling SQL failed: ", cc.error_msg()));
        out.plan = std::move(cc).unwrap().plan;
        spdlog::debug("plume physical plan (SQL):\n{}", out.plan->ToString());
        auto cols = output_from_plume(out.plan->output_schema);
        if (!cols.ok()) return cols.status();
        out.cols = *std::move(cols);
        return out;
    }
} // namespace plume_spark
