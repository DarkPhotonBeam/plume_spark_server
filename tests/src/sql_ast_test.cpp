#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <unistd.h>

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "plume_spark/ast/format.hpp"
#include "plume_spark/ast_builder.hpp"
#include "plume_spark/session.hpp"
#include "plume_spark/types/spark_types.hpp"

// spark.sql() through AstBuilder: Relation{sql} is parsed (Spark SQL) and resolved like a DataFrame plan.
namespace plume_spark {
    namespace {
        namespace fs = std::filesystem;
        namespace sc = ::spark::connect;

        sc::Relation sql_relation(const std::string &query) {
            sc::Relation r;
            r.mutable_sql()->set_query(query);
            return r;
        }

        // the output as "name:type, ..."
        std::string output(const ast::Relation &r) {
            std::string s;
            for (const auto &c : ast::output_of(r))
                absl::StrAppend(&s, s.empty() ? "" : ", ", c.name, ":", types::simple_string(c.type));
            return s;
        }

        TEST(SqlAst, QueryOverRange) {
            AstBuilder b;
            auto ast = b.build(sql_relation(
                "SELECT id AS n, id * 2 AS twice FROM range(10) WHERE id > 1 AND id - 5 <> 0 ORDER BY n DESC LIMIT 3"));
            ASSERT_TRUE(ast.ok()) << ast.status();
            EXPECT_EQ(output(**ast), "n:bigint, twice:bigint");
        }

        TEST(SqlAst, JoinWithAliases) {
            AstBuilder b;
            auto ast = b.build(sql_relation(
                "SELECT a.id, b.id AS other FROM range(3) a JOIN range(5) AS b ON a.id = b.id"));
            ASSERT_TRUE(ast.ok()) << ast.status();
            EXPECT_EQ(output(**ast), "id:bigint, other:bigint");
        }

        // DataFrame columns of spark.sql(...) refer to the SQL relation's plan id
        TEST(SqlAst, KeepsThePlanId) {
            auto rel = sql_relation("SELECT id FROM range(3)");
            rel.mutable_common()->set_plan_id(7);
            AstBuilder b;
            auto ast = b.build(rel);
            ASSERT_TRUE(ast.ok()) << ast.status();
            EXPECT_EQ((*ast)->plan_id, 7);
        }

        TEST(SqlAst, FileAsTable) {
            const fs::path dir = fs::temp_directory_path() / ("plume_spark_sql_ast_test_" + std::to_string(::getpid()));
            fs::create_directories(dir);
            const std::string csv = (dir / "t.csv").string();
            std::ofstream(csv) << "1,x\n2,y\n";

            AstBuilder b;
            auto ast = b.build(sql_relation(absl::StrCat("SELECT _c1 AS s FROM csv.`", csv, "` WHERE _c0 = '2'")));
            fs::remove_all(dir);
            ASSERT_TRUE(ast.ok()) << ast.status();
            EXPECT_EQ(output(**ast), "s:string");
        }

        // like Spark names them: Spark's toPrettySQL
        TEST(SqlAst, NamesComputedColumns) {
            AstBuilder b;
            auto ast = b.build(sql_relation("SELECT id + 1, -id, 1.5D, 'x', DATE '2020-01-02', id = 1 FROM range(1)"));
            ASSERT_TRUE(ast.ok()) << ast.status();
            EXPECT_EQ(output(**ast), "(id + 1):bigint, (- id):bigint, 1.5:double, x:string, DATE '2020-01-02':date, "
                                     "(id = 1):boolean");
        }

        TEST(SqlAst, Aggregates) {
            AstBuilder b;
            const auto check = [&](const std::string &query, const std::string &expected) {
                auto ast = b.build(sql_relation(query));
                ASSERT_TRUE(ast.ok()) << query << ": " << ast.status();
                EXPECT_EQ(output(**ast), expected) << query;
            };
            check("SELECT count(*), sum(id) * 2, max(id) FROM range(10)", "count(1):bigint, (sum(id) * 2):bigint, max(id):bigint");
            check("SELECT id > 4 AS big, count(*) AS n, sum(id) AS total FROM range(10) GROUP BY id > 4 ORDER BY big",
                  "big:boolean, n:bigint, total:bigint");
            // a grouping column keeps its name; sorting by an aggregate not selected adds and drops a column
            check("SELECT r.id FROM range(10) r GROUP BY id HAVING count(*) >= 1 ORDER BY sum(id) DESC", "id:bigint");
            check("SELECT id + 1 AS k, count(*) AS n FROM range(5) GROUP BY k ORDER BY n, 1", "k:bigint, n:bigint");
            check("SELECT * FROM range(3) GROUP BY id", "id:bigint");
            check("SELECT avg(id) AS a FROM range(4) HAVING a > 1", "a:double");
        }

        // ORDER BY a column the SELECT drops: computed below the sort and dropped above it, like in Spark
        TEST(SqlAst, OrderByUnselectedColumn) {
            AstBuilder b;
            auto ast = b.build(sql_relation("SELECT id * 2 AS d FROM range(5) ORDER BY id DESC, d"));
            ASSERT_TRUE(ast.ok()) << ast.status();
            EXPECT_EQ(output(**ast), "d:bigint");
            ASSERT_TRUE(std::holds_alternative<ast::Project>((*ast)->node));

            // with DISTINCT the sort sees only the output, like in Spark
            auto distinct = b.build(sql_relation("SELECT DISTINCT id * 2 AS d FROM range(5) ORDER BY id"));
            EXPECT_TRUE(absl::StrContains(distinct.status().message(), "[UNRESOLVED_COLUMN]")) << distinct.status();
        }

        TEST(SqlAst, CommonTableExpressions) {
            AstBuilder b;
            // a self-join of a CTE: each reference is resolved apart
            auto ast = b.build(sql_relation(
                "WITH r AS (SELECT id FROM range(5)) SELECT a.id, b.id AS other FROM r a JOIN r b ON a.id = b.id + 1"));
            ASSERT_TRUE(ast.ok()) << ast.status();
            EXPECT_EQ(output(**ast), "id:bigint, other:bigint");
        }

        TEST(SqlAst, TemporaryViews) {
            Session sess("user", "session", "server-session");
            sc::Relation range;
            range.mutable_range()->set_end(10);
            range.mutable_range()->set_step(1);
            ASSERT_TRUE(sess.create_temp_view("nums", range, /*replace=*/false));
            EXPECT_FALSE(sess.create_temp_view("nums", range, /*replace=*/false));
            // replaced by a view over the old one: it keeps the definition it was created with
            ASSERT_TRUE(sess.create_temp_view("nums", sql_relation("SELECT id * 10 AS id FROM nums WHERE id < 3"),
                                              /*replace=*/true));

            AstBuilder b(catalog::kDefaultFetcherThreads, {}, sess.temp_views());
            auto ast = b.build(sql_relation("SELECT nums.id AS n FROM Nums WHERE id > 5"));
            ASSERT_TRUE(ast.ok()) << ast.status();
            EXPECT_EQ(output(**ast), "n:bigint");

            sc::Relation table;   // spark.table("nums")
            table.mutable_read()->mutable_named_table()->set_unparsed_identifier("nums");
            ast = b.build(table);
            ASSERT_TRUE(ast.ok()) << ast.status();
            EXPECT_EQ(output(**ast), "id:bigint");

            // a later view does not change an earlier snapshot
            ASSERT_TRUE(sess.drop_temp_view("nums"));
            EXPECT_TRUE(b.build(table).ok());
            AstBuilder after(catalog::kDefaultFetcherThreads, {}, sess.temp_views());
            EXPECT_TRUE(absl::StrContains(after.build(table).status().message(), "[TABLE_OR_VIEW_NOT_FOUND]"));
        }

        // a date compared with a string literal compares dates, like in Spark (TPC-H: l_shipdate >= '1994-01-01')
        TEST(SqlAst, DateComparedWithStringLiteral) {
            AstBuilder b;
            const std::string dates = "WITH t AS (SELECT DATE '1994-03-01' AS d, 'x' AS s FROM range(1)) ";
            for (const std::string where : {"d >= '1994-01-01'", "'1995-1-1' > d", "d = '1994-03-01 12:00:00'",
                                            "d BETWEEN '1994' AND '1994-12-31'"}) {
                auto ast = b.build(sql_relation(dates + "SELECT d FROM t WHERE " + where));
                ASSERT_TRUE(ast.ok()) << where << ": " << ast.status();
                EXPECT_EQ(output(**ast), "d:date") << where;
            }
            auto folded = b.build(sql_relation(dates + "SELECT d FROM t WHERE d >= '1994-01-01'"));
            ASSERT_TRUE(folded.ok()) << folded.status();
            EXPECT_TRUE(absl::StrContains(ast::format_relation(**folded), "DATE '1994-01-01'"))
                << ast::format_relation(**folded);

            auto malformed = b.build(sql_relation(dates + "SELECT d FROM t WHERE d >= '1994-13-01'"));
            EXPECT_EQ(malformed.status().code(), absl::StatusCode::kInvalidArgument);
            EXPECT_TRUE(absl::StrContains(malformed.status().message(), "[CAST_INVALID_INPUT]")) << malformed.status();

            auto column = b.build(sql_relation(dates + "SELECT d FROM t WHERE d >= s"));
            EXPECT_EQ(column.status().code(), absl::StatusCode::kUnimplemented) << column.status();
        }

        // OR and IN (Column.isin): IN is built as ORed equalities over the value and items' common type
        TEST(SqlAst, OrAndIn) {
            AstBuilder b;
            const auto check = [&](const std::string &query, const std::string &expected) {
                auto ast = b.build(sql_relation(query));
                ASSERT_TRUE(ast.ok()) << query << ": " << ast.status();
                EXPECT_EQ(output(**ast), expected) << query;
            };
            check("SELECT id = 1 OR id > 3 FROM range(5)", "((id = 1) OR (id > 3)):boolean");
            check("SELECT id IN (1, 3) FROM range(5)", "(id IN (1, 3)):boolean");
            check("SELECT id FROM range(5) WHERE id IN (1, 3) OR id NOT IN (2, 4, 0)", "id:bigint");
            check("SELECT id FROM range(5) WHERE id IN (2)", "id:bigint");

            auto in = b.build(sql_relation("SELECT id FROM range(5) WHERE id IN (1, 2.5D, 3)"));
            ASSERT_TRUE(in.ok()) << in.status();
            const std::string plan = ast::format_relation(**in);
            EXPECT_TRUE(absl::StrContains(plan, " OR ")) << plan;
            EXPECT_TRUE(absl::StrContains(plan, "2.5")) << plan;

            auto not_boolean = b.build(sql_relation("SELECT id OR id = 1 FROM range(5)"));
            EXPECT_TRUE(absl::StrContains(not_boolean.status().message(), "of OR not of boolean type")) << not_boolean.status();
            auto no_common = b.build(sql_relation("SELECT id FROM range(5) WHERE id IN ('a', 1)"));
            EXPECT_TRUE(absl::StrContains(no_common.status().message(), "no common type")) << no_common.status();
        }

        TEST(SqlAst, AggregateErrors) {
            AstBuilder b;
            const auto error = [&](const std::string &query, std::string_view expected) {
                auto ast = b.build(sql_relation(query));
                ASSERT_FALSE(ast.ok()) << query;
                EXPECT_TRUE(absl::StrContains(ast.status().message(), expected)) << query << ": " << ast.status();
            };
            error("SELECT id, count(*) FROM range(5)", "[MISSING_GROUP_BY]");
            error("SELECT id, count(*) FROM range(5) GROUP BY id + 1", "[MISSING_AGGREGATION] The non-aggregating expression \"id\"");
            error("SELECT count(*) AS n FROM range(5) GROUP BY n", "[GROUP_BY_AGGREGATE]");
            error("SELECT id FROM range(5) GROUP BY id HAVING id", "HAVING condition is not of boolean type");
        }

        TEST(SqlAst, Errors) {
            AstBuilder b;
            auto missing = b.build(sql_relation("SELECT * FROM orders"));
            EXPECT_EQ(missing.status().code(), absl::StatusCode::kInvalidArgument);
            EXPECT_TRUE(absl::StrContains(missing.status().message(), "[TABLE_OR_VIEW_NOT_FOUND]")) << missing.status();

            auto syntax = b.build(sql_relation("SELEC 1"));
            EXPECT_EQ(syntax.status().code(), absl::StatusCode::kInvalidArgument);
            EXPECT_TRUE(absl::StrContains(syntax.status().message(), "[PARSE_SYNTAX_ERROR]")) << syntax.status();

            auto subquery = b.build(sql_relation("SELECT (SELECT 1) FROM range(3)"));
            EXPECT_EQ(subquery.status().code(), absl::StatusCode::kUnimplemented) << subquery.status();

            auto unresolved = b.build(sql_relation("SELECT nope FROM range(3)"));
            EXPECT_TRUE(absl::StrContains(unresolved.status().message(), "[UNRESOLVED_COLUMN]")) << unresolved.status();

            auto params = sql_relation("SELECT ?");
            params.mutable_sql()->add_pos_arguments()->mutable_literal()->set_integer(1);
            EXPECT_EQ(b.build(params).status().code(), absl::StatusCode::kUnimplemented);
        }
    }
}
