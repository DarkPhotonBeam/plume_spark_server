#include "plume_spark/service/compile.hpp"

#include <algorithm>
#include <functional>
#include <string_view>
#include <type_traits>

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <spdlog/spdlog.h>

#include "duckdb/main/database.hpp"
#include "plume/catalog/plume_remote.hpp"
#include "plume/parser/compile.hpp"
#include "plume/plan/planner.hpp"
#include "plume_spark/ast_builder.hpp"
#include "plume_spark/ast/format.hpp"
#include "plume_spark/catalog/data_source.hpp"
#include "plume_spark/optimizer/optimizer.hpp"
#include "plume_spark/parser/builder.hpp"

namespace plume_spark {
    namespace sc = ::spark::connect;

    namespace {
        using ConverterConfig = plume::plan::PlannerConfig;

        bool parse_value(std::string_view s, bool &out) {
            if (!absl::EqualsIgnoreCase(s, "true") && !absl::EqualsIgnoreCase(s, "false")) return false;
            out = absl::EqualsIgnoreCase(s, "true");
            return true;
        }
        bool parse_value(std::string_view s, uint32_t &out) { return absl::SimpleAtoi(s, &out); }
        bool parse_value(std::string_view s, uint64_t &out) { return absl::SimpleAtoi(s, &out); }
        bool parse_value(std::string_view s, double &out) { return absl::SimpleAtod(s, &out); }

        template <typename T> constexpr std::string_view type_name() {
            if constexpr (std::is_same_v<T, bool>) return "a boolean";
            else if constexpr (std::is_same_v<T, double>) return "a number";
            else return "a non-negative integer";
        }

        template <typename T> absl::Status parse_into(std::string_view key, std::string_view value, T &out) {
            if (!parse_value(value, out))
                return absl::InvalidArgumentError(
                    absl::StrCat("invalid value '", value, "' for ", key, ": expected ", type_name<T>()));
            return absl::OkStatus();
        }

        struct ConfigOption {
            std::string_view key;
            absl::Status (*apply)(std::string_view key, std::string_view value, CompileConfig &cfg);
        };

        template <auto Field> absl::Status apply_converter(std::string_view key, std::string_view value,
                                                            CompileConfig &cfg) {
            return parse_into(key, value, cfg.converter.*Field);
        }

        absl::Status apply_fetcher_threads(std::string_view key, std::string_view value, CompileConfig &cfg) {
            uint64_t n = 0;
            if (auto st = parse_into(key, value, n); !st.ok()) return st;
            if (n == 0) return absl::InvalidArgumentError(absl::StrCat(key, " must be at least 1"));
            cfg.fetcher_threads = n;
            return absl::OkStatus();
        }

        absl::Status apply_sql_dialect(std::string_view key, std::string_view value, CompileConfig &cfg) {
            if (absl::EqualsIgnoreCase(value, "spark")) cfg.sql_dialect = SqlDialect::Spark;
            else if (absl::EqualsIgnoreCase(value, "duckdb")) cfg.sql_dialect = SqlDialect::DuckDB;
            else return absl::InvalidArgumentError(absl::StrCat("invalid value '", value, "' for ", key, ": expected spark or duckdb"));
            return absl::OkStatus();
        }

        template <auto Field> absl::Status apply_sql_parser(std::string_view key, std::string_view value,
                                                             CompileConfig &cfg) {
            return parse_into(key, value, cfg.sql_parser.*Field);
        }

        // The parser options that depend on ANSI mode, as Spark's SQLConf derives them: reserved keywords and
        // double-quoted identifiers apply only with spark.sql.ansi.enabled (true by default since Spark 4.0).
        absl::Status apply_ansi_parser_options(const Session &sess, CompileConfig &cfg) {
            const auto flag = [&](std::string_view key, bool fallback) -> absl::StatusOr<bool> {
                const auto value = sess.get_config(key);
                if (!value) return fallback;
                bool b = fallback;
                if (auto st = parse_into(key, *value, b); !st.ok()) return st;
                return b;
            };
            const auto ansi = flag("spark.sql.ansi.enabled", true);
            if (!ansi.ok()) return ansi.status();
            const auto reserved = flag("spark.sql.ansi.enforceReservedKeywords", false);
            if (!reserved.ok()) return reserved.status();
            const auto double_quoted = flag("spark.sql.ansi.doubleQuotedIdentifiers", false);
            if (!double_quoted.ok()) return double_quoted.status();
            cfg.sql_parser.sql_standard_keyword_behavior = *ansi && *reserved;
            cfg.sql_parser.double_quoted_identifiers = *ansi && *double_quoted;
            return absl::OkStatus();
        }

        // converter key names match plume's benchmark runner config (third_party/plume/benchmarks/runner/src/config.cpp)
        constexpr ConfigOption kConfigOptions[] = {
            {"plume.fetcherThreads", apply_fetcher_threads},
            {"plume.sql.dialect", apply_sql_dialect},
            {"spark.sql.legacy.setopsPrecedence.enabled",
             apply_sql_parser<&sql::SqlParserOptions::legacy_setops_precedence>},
            {"spark.sql.legacy.exponentLiteralAsDecimal.enabled",
             apply_sql_parser<&sql::SqlParserOptions::legacy_exponent_literal_as_decimal>},
            {"plume.converter.preAggregate", apply_converter<&ConverterConfig::early_aggregation>},
            {"plume.converter.projectionPushdown", apply_converter<&ConverterConfig::projection_pushdown>},
            {"plume.converter.filterPushdown", apply_converter<&ConverterConfig::filter_pushdown>},
            {"plume.converter.optimizeRemoteFetching", apply_converter<&ConverterConfig::optimize_remote_fetching>},
            {"plume.converter.dynamicFilter", apply_converter<&ConverterConfig::dynamic_filter>},
            {"plume.converter.maxSplits", apply_converter<&ConverterConfig::max_splits>},
            {"plume.converter.targetRowsPerSplit", apply_converter<&ConverterConfig::target_rows_per_split>},
            {"plume.converter.maxRegionSize", apply_converter<&ConverterConfig::max_region_bytes>},
            {"plume.converter.coalesceDistance", apply_converter<&ConverterConfig::coalesce_distance>},
            {"plume.converter.dynamicFilterMaxMatchFraction",
             apply_converter<&ConverterConfig::dynamic_filter_max_match_fraction>},
            {"plume.converter.dynamicFilterSelectivityThreshold",
             apply_converter<&ConverterConfig::dynamic_filter_selectivity_threshold>},
            {"plume.converter.dynamicFilterMaxRowgroupCoverage",
             apply_converter<&ConverterConfig::dynamic_filter_max_rowgroup_coverage>},
            {"plume.converter.dynamicFilterMaxValues", apply_converter<&ConverterConfig::dynamic_filter_max_values>},
            {"plume.converter.dynamicFilterBloomBitsPerKey",
             apply_converter<&ConverterConfig::dynamic_filter_bloom_bits_per_key>},
            {"plume.converter.dynamicFilterMaxBloomBytes",
             apply_converter<&ConverterConfig::dynamic_filter_max_bloom_bytes>},
            {"plume.converter.dynamicFilterMaxChainDepth",
             apply_converter<&ConverterConfig::dynamic_filter_max_chain_depth>},
        };
    } // namespace

    absl::StatusOr<std::string> temp_view_name(const std::string_view name) {
        const auto invalid = [&] {
            return absl::InvalidArgumentError(absl::StrCat(
                "[TEMP_VIEW_NAME_TOO_MANY_NAME_PARTS] CREATE TEMPORARY VIEW or the corresponding Dataset APIs only "
                "accept single-part view names, but got: ", name, ". SQLSTATE: 428EK"));
        };
        if (name.empty()) return invalid();
        if (name.front() != '`') {
            if (name.find_first_of(".`") != std::string_view::npos) return invalid();
            return absl::AsciiStrToLower(name);
        }
        std::string part;   // `a``b` is a`b
        size_t i = 1;
        for (; i < name.size(); ++i) {
            if (name[i] != '`') {
                part += name[i];
            } else if (i + 1 < name.size() && name[i + 1] == '`') {
                part += '`';
                ++i;
            } else {
                break;   // the closing backtick
            }
        }
        if (i != name.size() - 1 || part.empty()) return invalid();   // unclosed, or more after it
        return absl::AsciiStrToLower(part);
    }

    absl::StatusOr<CompileConfig> make_compile_config(const Session &sess) {
        CompileConfig cfg{};
        for (const auto &opt : kConfigOptions) {
            const auto value = sess.get_config(opt.key);
            if (!value) continue;
            if (auto st = opt.apply(opt.key, *value, cfg); !st.ok()) return st;
        }
        if (auto st = apply_ansi_parser_options(sess, cfg); !st.ok()) return st;
        cfg.temp_views = sess.temp_views();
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
                                     const CompileConfig &cfg,
                                     const std::optional<uint64_t> limit) {
        AstBuilder ast_builder(cfg.fetcher_threads, cfg.sql_parser, cfg.temp_views);
        auto ast = ast_builder.build(root);
        if (!ast.ok()) {
            spdlog::error("building ast failed: {}", ast.status().ToString());
            return ast.status();
        }
        Compiled out{.ast = *std::move(ast), .plan = nullptr};
        if (limit.has_value()) {
            out.ast = std::make_unique<ast::Relation>(std::nullopt, ast::Limit{.input = std::move(out.ast), .limit = *limit});
        }
        out.analyzed = ast::format_relation(*out.ast);

        auto optimized = optimizer::optimize(std::move(out.ast), {.filter_pushdown = cfg.converter.filter_pushdown,
                                                                  .projection_pushdown = cfg.converter.projection_pushdown});
        if (!optimized.ok()) {
            spdlog::error("optimizing ast failed: {}", optimized.status().ToString());
            return optimized.status();
        }
        out.ast = *std::move(optimized);
        if (!physical) return out;

        parser::PlumeBuilder builder(*out.ast, cfg.converter);
        auto logical = builder.convert();
        if (!logical.ok()) {
            spdlog::error("Building plume logical plan failed: {}", logical.status().ToString());
            return logical.status();
        }
        spdlog::debug("plume logical plan:\n{}", logical->ToString());

        auto physical_res = plume::plan::PlanStatically(*std::move(logical), cfg.converter);
        if (physical_res.is_error()) {
            spdlog::error("Planning plume physical plan failed: {}", physical_res.error_msg());
            return absl::InternalError(absl::StrCat("planning plume physical plan failed: ", physical_res.error_msg()));
        }
        out.plan = std::move(physical_res).unwrap();

        // client facing names (plume's names are internal)
        const auto cols = ast::output_of(*out.ast);
        auto &schema_cols = out.plan->output_schema.columns;
        if (cols.size() != schema_cols.size())
            return absl::InternalError(absl::StrCat("plan root has ", schema_cols.size(), " columns, AST says ", cols.size()));
        for (size_t i = 0; i < cols.size(); ++i) schema_cols[i].name = cols[i].name;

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
                                            const std::string &name, const CompileConfig &cfg,
                                            const std::optional<uint64_t> limit) {
        const std::string q = limit ? absl::StrCat("SELECT * FROM (", query, ") LIMIT ", *limit) : query;
        CompiledSql out;
        out.catalog = std::make_shared<plume::catalog::SourceCatalog>();
        // plume rewrites file sources into plume_remote(...) calls, which DuckDB must know to bind them
        auto registry = duckdb::make_shared_ptr<plume::catalog::PlumeRemoteInfo>();
        registry->catalog = out.catalog;
        plume::catalog::RegisterPlumeRemote(con, std::move(registry));
        auto cc = plume::parser::CompileQuery(con, *out.catalog, q, name, cfg.converter, cfg.fetcher_threads);
        if (cc.is_error()) return absl::InvalidArgumentError(absl::StrCat("compiling SQL failed: ", cc.error_msg()));
        out.plan = std::move(cc).unwrap().plan;
        spdlog::debug("plume physical plan (SQL):\n{}", out.plan->ToString());
        auto cols = output_from_plume(out.plan->output_schema);
        if (!cols.ok()) return cols.status();
        out.cols = *std::move(cols);
        return out;
    }
} // namespace plume_spark
