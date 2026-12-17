#include <gtest/gtest.h>

#include <fstream>
#include <sstream>
#include <string>

#include <absl/strings/match.h>

#include "plume_spark/sql/parser.hpp"

// Phase 0 of Spark SQL support: Spark's grammar, its C++ base classes and the parse driver, syntax only.
namespace plume_spark::sql {
    namespace {
        std::string read_file(const std::string &path) {
            std::ifstream in(path);
            std::stringstream ss;
            ss << in.rdbuf();
            return ss.str();
        }

        void expect_syntax_error(std::string_view sql, std::string_view message_prefix,
                                 const SqlParserOptions &options = {}) {
            const auto st = check_syntax(sql, options);
            EXPECT_EQ(st.code(), absl::StatusCode::kInvalidArgument) << sql << ": " << st;
            EXPECT_TRUE(absl::StartsWith(st.message(), message_prefix)) << sql << ": " << st;
        }

        // Spark's own TPC-H queries (tests/data/sql/tpch, from Spark's test resources), in lower case
        class TpchSyntax : public testing::TestWithParam<int> {};

        TEST_P(TpchSyntax, Parses) {
            const auto path = std::string(PLUME_SPARK_TEST_SQL_DIR) + "/tpch/q" + std::to_string(GetParam()) + ".sql";
            const auto sql = read_file(path);
            ASSERT_FALSE(sql.empty()) << "cannot read " << path;
            EXPECT_TRUE(check_syntax(sql).ok()) << path << ": " << check_syntax(sql);
        }
        INSTANTIATE_TEST_SUITE_P(Spark, TpchSyntax, testing::Range(1, 23));

        TEST(SqlSyntax, KeywordsAreCaseInsensitive) {
            EXPECT_TRUE(check_syntax("SELECT a FROM t WHERE a > 1 ORDER BY a").ok());
            EXPECT_TRUE(check_syntax("select a from t where a > 1 order by a").ok());
            EXPECT_TRUE(check_syntax("SeLeCt a FrOm t").ok());
        }

        TEST(SqlSyntax, OneStatement) {
            EXPECT_TRUE(check_syntax("SELECT 1;").ok());
            expect_syntax_error("SELECT 1; SELECT 2", "[PARSE_SYNTAX_ERROR]");
        }

        TEST(SqlSyntax, ErrorAtEndOfInput) {
            const auto st = check_syntax("SELECT 1 +");
            EXPECT_EQ(st.message(),
                      "[PARSE_SYNTAX_ERROR] Syntax error at or near end of input. SQLSTATE: 42601 (line 1, pos 10)");
        }

        TEST(SqlSyntax, ErrorInTheMiddle) {
            expect_syntax_error("SELECT * FROM t WHERE (a = 1", "[PARSE_SYNTAX_ERROR] Syntax error at or near");
            expect_syntax_error("SELECT 1 FROM t\nWHERE ) = 1", "[PARSE_SYNTAX_ERROR] Syntax error at or near ')'");
        }

        TEST(SqlSyntax, NumericLiterals) {   // isValidDecimal
            EXPECT_TRUE(check_syntax("SELECT 1, 1L, 2S, 3Y, 1.5, 1.5D, 1.5F, 1.5BD, 1E3, .5, 2.").ok());
            EXPECT_TRUE(check_syntax("SELECT 34.E2+0.12").ok());
        }

        TEST(SqlSyntax, Comments) {   // isHint, markUnclosedComment
            EXPECT_TRUE(check_syntax("SELECT /* a /* nested */ comment */ 1 -- trailing").ok());
            EXPECT_TRUE(check_syntax("SELECT /*+ BROADCAST(t) */ * FROM t").ok());
            expect_syntax_error("SELECT 1 /* never closed", "[UNCLOSED_BRACKETED_COMMENT]");
        }

        TEST(SqlSyntax, ComplexTypesAndShifts) {   // the complex type counter: >> closes two types, or shifts
            EXPECT_TRUE(check_syntax("SELECT CAST(NULL AS MAP<INT, ARRAY<INT>>)").ok());
            EXPECT_TRUE(check_syntax("SELECT CAST(NULL AS ARRAY<ARRAY<ARRAY<INT>>>)").ok());
            EXPECT_TRUE(check_syntax("SELECT CAST(NULL AS STRUCT<>)").ok());   // decComplexTypeLevelCounterOfLexer
            EXPECT_TRUE(check_syntax("SELECT 8 >> 1, 8 >>> 1, 8 << 1").ok());
        }

        TEST(SqlSyntax, DollarQuotedStrings) {   // the dollar tag stack: only the opening tag closes
            EXPECT_TRUE(check_syntax("CREATE VIEW v WITH METRICS AS $yaml$ a: $x$ costs $5 $yaml$").ok());
            expect_syntax_error("CREATE VIEW v WITH METRICS AS $yaml$ never closed $other$", "[PARSE_SYNTAX_ERROR]");
        }

        TEST(SqlSyntax, DoubleQuotes) {   // double_quoted_identifiers
            EXPECT_TRUE(check_syntax("SELECT \"a string\"").ok());
            EXPECT_TRUE(check_syntax("SELECT * FROM `t`").ok());
            expect_syntax_error("SELECT * FROM \"t\"", "[PARSE_SYNTAX_ERROR]");
            EXPECT_TRUE(check_syntax("SELECT * FROM \"t\"", {.double_quoted_identifiers = true}).ok());
        }

        TEST(SqlSyntax, PipeOperators) {   // isOperatorPipeStart: a pipe operator, or bitwise OR
            EXPECT_TRUE(check_syntax("FROM t |> WHERE a = 1 |> SELECT a").ok());
            EXPECT_TRUE(check_syntax("FROM t | WHERE a = 1").ok());
            EXPECT_TRUE(check_syntax("SELECT a | b FROM t").ok());
            expect_syntax_error("FROM t | WHERE a = 1", "[PARSE_SYNTAX_ERROR]", {.single_character_pipe_operator = false});
        }
    }
}
