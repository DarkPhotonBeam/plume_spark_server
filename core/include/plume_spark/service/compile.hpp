#pragma once
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <absl/status/status.h>
#include <absl/status/statusor.h>
#include <spark/connect/relations.pb.h>

#include "duckdb/main/connection.hpp"
#include "plume/catalog/catalog.hpp"
#include "plume/plan/config.hpp"
#include "plume/plan/physical_plan.hpp"
#include "plume_spark/ast/relation.hpp"
#include "plume_spark/catalog/data_source.hpp"
#include "plume_spark/session.hpp"
#include "plume_spark/sql/parser_options.hpp"

namespace plume_spark {
    // How spark.sql() queries are read: Spark SQL, through the same resolution as DataFrame plans, or DuckDB's
    // SQL, compiled by plume directly (the earlier path, kept for queries the Spark SQL path cannot run yet).
    enum class SqlDialect { Spark, DuckDB };

    // Settings for compiling a plan with plume, read from the session's config.
    struct CompileConfig {
        plume::plan::PlannerConfig converter;                    // plume.converter.*
        size_t fetcher_threads = catalog::kDefaultFetcherThreads; // plume.fetcherThreads
        SqlDialect sql_dialect = SqlDialect::Spark;               // plume.sql.dialect: spark | duckdb
        sql::SqlParserOptions sql_parser;                         // from spark.sql.ansi.* and spark.sql.legacy.*
        std::shared_ptr<const TempViews> temp_views;              // the session's, when the config was made
    };

    // The key a temporary view is stored under: its name, unquoted if in backticks, in lower case (names are
    // case-insensitive). Like Spark, only single-part names: anything else is TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS.
    absl::StatusOr<std::string> temp_view_name(std::string_view name);

    // Unset keys keep plume's defaults. A value that doesn't parse as the key's type is an InvalidArgument error.
    absl::StatusOr<CompileConfig> make_compile_config(const Session &sess);

    // Loads the data of every local source (local files, LocalRelation) in the plan into `con`, where plume's
    // LOCAL_TABLE sources read it from when the composition is built. A source read twice is loaded once.
    absl::Status register_local_tables(duckdb::Connection &con, const ast::Relation &root);

    struct Compiled {
        std::string analyzed; // the resolved AST before optimization, formatted (for explain)
        ast::RelPtr ast;      // optimized
        std::unique_ptr<plume::plan::PhysicalPlan> plan; // only set when asked for
    };

    // Resolves a plan into the AST, optimizes it (filter pushdown, column pruning) and, if `physical`, lowers it
    // to a plume physical plan (shared by ExecutePlan and AnalyzePlan).
    // `limit` puts a Limit on top of the resolved plan (used by show(), which needs only the first rows).
    absl::StatusOr<Compiled> compile(const ::spark::connect::Relation &root, bool physical,
                                     const CompileConfig &cfg,
                                     std::optional<uint64_t> limit = std::nullopt);

    struct CompiledSql {
        std::shared_ptr<plume::catalog::SourceCatalog> catalog; // kept alive as long as the plan
        std::shared_ptr<plume::plan::PhysicalPlan> plan;
        std::vector<ast::OutputColumn> cols;
    };

    // The query of a Relation{sql}; parameterized SQL is not supported.
    absl::StatusOr<std::string> sql_query(const ::spark::connect::SQL &sql);

    // Compiles a SQL query (DuckDB dialect, plume.sql.dialect=duckdb) with plume; `limit` caps the rows (used by
    // show()). Spark SQL goes through compile() instead: AstBuilder reads Relation{sql} like any other relation.
    absl::StatusOr<CompiledSql> compile_sql(duckdb::Connection &con, const std::string &query,
                                            const std::string &name, const CompileConfig &cfg,
                                            std::optional<uint64_t> limit = std::nullopt);
} // namespace plume_spark
