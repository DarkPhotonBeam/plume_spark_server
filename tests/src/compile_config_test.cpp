#include <gtest/gtest.h>

#include "plume_spark/service/compile.hpp"
#include "plume_spark/session.hpp"

namespace {
    using plume_spark::Session;

    // Session holds a mutex (not movable), so it's built in place here
    absl::StatusOr<plume_spark::CompileConfig>
    config_from(const std::vector<std::pair<std::string, std::string>> &pairs = {}) {
        Session sess("user", "session", "server-session");
        sess.set_configs(pairs);
        return plume_spark::make_compile_config(sess);
    }

    TEST(CompileConfig, DefaultsWhenUnset) {
        const auto cfg = config_from();
        ASSERT_TRUE(cfg.ok()) << cfg.status();
        const plume::plan::PlannerConfig def{};
        EXPECT_EQ(cfg->converter.filter_pushdown, def.filter_pushdown);
        EXPECT_EQ(cfg->converter.projection_pushdown, def.projection_pushdown);
        EXPECT_EQ(cfg->converter.max_splits, def.max_splits);
        EXPECT_EQ(cfg->converter.dynamic_filter_max_match_fraction, def.dynamic_filter_max_match_fraction);
        EXPECT_EQ(cfg->fetcher_threads, plume_spark::catalog::kDefaultFetcherThreads);
    }

    TEST(CompileConfig, ParsesEachType) {
        const auto cfg = config_from({
            {"plume.converter.filterPushdown", "false"},
            {"plume.converter.preAggregate", "FALSE"},
            {"plume.converter.maxSplits", "8"},
            {"plume.converter.targetRowsPerSplit", "10000000000"},
            {"plume.converter.dynamicFilterMaxMatchFraction", "0.25"},
            {"plume.fetcherThreads", "4"},
        });
        ASSERT_TRUE(cfg.ok()) << cfg.status();
        EXPECT_FALSE(cfg->converter.filter_pushdown);
        EXPECT_FALSE(cfg->converter.early_aggregation);
        EXPECT_TRUE(cfg->converter.projection_pushdown);
        EXPECT_EQ(cfg->converter.max_splits, 8u);
        EXPECT_EQ(cfg->converter.target_rows_per_split, 10000000000ull);
        EXPECT_DOUBLE_EQ(cfg->converter.dynamic_filter_max_match_fraction, 0.25);
        EXPECT_EQ(cfg->fetcher_threads, 4u);
    }

    TEST(CompileConfig, RejectsBadValues) {
        for (const auto &[key, value] : std::vector<std::pair<std::string, std::string>>{
                 {"plume.converter.maxSplits", "abc"},
                 {"plume.converter.maxSplits", "4294967296"}, // out of uint32 range
                 {"plume.converter.maxSplits", "-1"},
                 {"plume.converter.filterPushdown", "yes"},
                 {"plume.converter.dynamicFilterMaxMatchFraction", "half"},
                 {"plume.fetcherThreads", "0"},
                 {"plume.fetcherThreads", "many"},
             }) {
            const auto cfg = config_from({{key, value}});
            ASSERT_FALSE(cfg.ok()) << key << "=" << value;
            EXPECT_EQ(cfg.status().code(), absl::StatusCode::kInvalidArgument);
            EXPECT_NE(cfg.status().message().find(key), std::string_view::npos);
        }
    }
} // namespace

namespace {
    TEST(CompileConfig, SqlDialect) {
        const auto def = config_from();
        ASSERT_TRUE(def.ok()) << def.status();
        EXPECT_EQ(def->sql_dialect, plume_spark::SqlDialect::Spark);

        const auto duck = config_from({{"plume.sql.dialect", "DuckDB"}});
        ASSERT_TRUE(duck.ok()) << duck.status();
        EXPECT_EQ(duck->sql_dialect, plume_spark::SqlDialect::DuckDB);

        const auto spark = config_from({{"plume.sql.dialect", "spark"}});
        ASSERT_TRUE(spark.ok()) << spark.status();
        EXPECT_EQ(spark->sql_dialect, plume_spark::SqlDialect::Spark);

        EXPECT_EQ(config_from({{"plume.sql.dialect", "postgres"}}).status().code(), absl::StatusCode::kInvalidArgument);
    }
}

namespace {
    TEST(CompileConfig, SqlParserOptions) {
        const auto def = config_from();
        ASSERT_TRUE(def.ok()) << def.status();
        EXPECT_FALSE(def->sql_parser.sql_standard_keyword_behavior);
        EXPECT_FALSE(def->sql_parser.double_quoted_identifiers);
        EXPECT_FALSE(def->sql_parser.legacy_setops_precedence);

        const auto ansi = config_from({{"spark.sql.ansi.enforceReservedKeywords", "true"},
                                       {"spark.sql.ansi.doubleQuotedIdentifiers", "true"},
                                       {"spark.sql.legacy.setopsPrecedence.enabled", "true"}});
        ASSERT_TRUE(ansi.ok()) << ansi.status();
        EXPECT_TRUE(ansi->sql_parser.sql_standard_keyword_behavior);
        EXPECT_TRUE(ansi->sql_parser.double_quoted_identifiers);
        EXPECT_TRUE(ansi->sql_parser.legacy_setops_precedence);

        // reserved keywords and double-quoted identifiers need ANSI mode
        const auto off = config_from({{"spark.sql.ansi.enabled", "false"},
                                      {"spark.sql.ansi.enforceReservedKeywords", "true"},
                                      {"spark.sql.ansi.doubleQuotedIdentifiers", "true"}});
        ASSERT_TRUE(off.ok()) << off.status();
        EXPECT_FALSE(off->sql_parser.sql_standard_keyword_behavior);
        EXPECT_FALSE(off->sql_parser.double_quoted_identifiers);

        EXPECT_EQ(config_from({{"spark.sql.ansi.enabled", "maybe"}}).status().code(), absl::StatusCode::kInvalidArgument);
    }

    TEST(CompileConfig, TempViewNames) {
        using plume_spark::temp_view_name;
        EXPECT_EQ(*temp_view_name("Orders"), "orders");
        EXPECT_EQ(*temp_view_name("`My.View`"), "my.view");
        EXPECT_EQ(*temp_view_name("`a``b`"), "a`b");
        for (const char *bad : {"db.v", "", "`a`.b", "`open", "``", "a`b"}) {
            EXPECT_EQ(temp_view_name(bad).status().code(), absl::StatusCode::kInvalidArgument) << bad;
        }
    }
}
