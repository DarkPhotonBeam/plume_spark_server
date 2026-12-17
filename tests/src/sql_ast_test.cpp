#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <unistd.h>

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "plume_spark/ast_builder.hpp"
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

        TEST(SqlAst, Errors) {
            AstBuilder b;
            auto missing = b.build(sql_relation("SELECT * FROM orders"));
            EXPECT_EQ(missing.status().code(), absl::StatusCode::kInvalidArgument);
            EXPECT_TRUE(absl::StrContains(missing.status().message(), "[TABLE_OR_VIEW_NOT_FOUND]")) << missing.status();

            auto syntax = b.build(sql_relation("SELEC 1"));
            EXPECT_EQ(syntax.status().code(), absl::StatusCode::kInvalidArgument);
            EXPECT_TRUE(absl::StrContains(syntax.status().message(), "[PARSE_SYNTAX_ERROR]")) << syntax.status();

            auto group_by = b.build(sql_relation("SELECT id FROM range(3) GROUP BY id"));
            EXPECT_EQ(group_by.status().code(), absl::StatusCode::kUnimplemented) << group_by.status();

            auto unresolved = b.build(sql_relation("SELECT nope FROM range(3)"));
            EXPECT_TRUE(absl::StrContains(unresolved.status().message(), "[UNRESOLVED_COLUMN]")) << unresolved.status();

            auto params = sql_relation("SELECT ?");
            params.mutable_sql()->add_pos_arguments()->mutable_literal()->set_integer(1);
            EXPECT_EQ(b.build(params).status().code(), absl::StatusCode::kUnimplemented);
        }
    }
}
