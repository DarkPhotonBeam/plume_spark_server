#include <gtest/gtest.h>

#include <initializer_list>
#include <string>

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <google/protobuf/text_format.h>
#include <google/protobuf/util/message_differencer.h>

#include "plume_spark/sql/parser.hpp"

// Spark SQL -> spark::connect::Relation (parse_query): each query against the plan expected in protobuf text format.
namespace plume_spark::sql {
    namespace {
        namespace sc = ::spark::connect;
        using absl::StrCat;

        // ---- expected plans, in text format ----

        std::string A(std::string_view name) { return StrCat(R"(unresolved_attribute { unparsed_identifier: ")", name, R"(" })"); }
        std::string L(std::string_view literal) { return StrCat("literal { ", literal, " }"); }
        std::string I(int v) { return L(StrCat("integer: ", v)); }
        std::string S(std::string_view v) { return L(StrCat(R"(string: ")", v, R"(")")); }
        std::string F(std::string_view name, std::initializer_list<std::string> args, bool distinct = false) {
            std::string s = StrCat(R"(unresolved_function { function_name: ")", name, R"(")");
            for (const auto &a : args) absl::StrAppend(&s, " arguments { ", a, " }");
            if (distinct) absl::StrAppend(&s, " is_distinct: true");
            return s + " }";
        }
        std::string T(std::string_view name) { return StrCat(R"(read { named_table { unparsed_identifier: ")", name, R"(" } })"); }
        std::string project(std::string_view input, std::initializer_list<std::string> exprs) {
            std::string s = StrCat("project { input { ", input, " }");
            for (const auto &e : exprs) absl::StrAppend(&s, " expressions { ", e, " }");
            return s + " }";
        }
        std::string filter(std::string_view input, std::string_view condition) {
            return StrCat("filter { input { ", input, " } condition { ", condition, " } }");
        }
        std::string star() { return "unresolved_star {}"; }
        std::string alias(std::string_view e, std::string_view name) {
            return StrCat("alias { expr { ", e, R"( } name: ")", name, R"(" })");
        }
        // an aggregating query block: Relation.extension holding a SqlAggregate
        std::string aggregate(std::string_view input, std::initializer_list<std::string> grouping,
                              std::initializer_list<std::string> select, std::string_view rest = "") {
            std::string s = StrCat("extension { [type.googleapis.com/plume_spark.plan.SqlAggregate] { input { ", input, " }");
            for (const auto &g : grouping) absl::StrAppend(&s, " grouping_expressions { ", g, " }");
            for (const auto &e : select) absl::StrAppend(&s, " select_expressions { ", e, " }");
            return StrCat(s, " ", rest, " } }");
        }
        std::string order(std::string_view e, bool desc = false) {
            return StrCat("order { child { ", e, " } direction: ", desc ? "SORT_DIRECTION_DESCENDING" : "SORT_DIRECTION_ASCENDING",
                          " null_ordering: ", desc ? "SORT_NULLS_LAST" : "SORT_NULLS_FIRST", " }");
        }

        // ---- checks ----

        sc::Relation from_text(std::string_view text) {
            sc::Relation r;
            EXPECT_TRUE(google::protobuf::TextFormat::ParseFromString(std::string(text), &r)) << "bad expected plan: " << text;
            return r;
        }

        void expect_plan(std::string_view sql, std::string_view expected) {
            const auto got = parse_query(sql);
            ASSERT_TRUE(got.ok()) << sql << ": " << got.status();
            const auto want = from_text(expected);
            EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(*got, want))
                << sql << "\n--- got:\n" << got->DebugString() << "--- expected:\n" << want.DebugString();
        }

        // `condition` translated in a WHERE clause (where aggregate and other function calls are translated too)
        void expect_expr(std::string_view condition, std::string_view expected) {
            expect_plan(StrCat("SELECT * FROM t WHERE ", condition), project(filter(T("t"), expected), {star()}));
        }

        void expect_error(std::string_view sql, absl::StatusCode code, std::string_view message_part) {
            const auto got = parse_query(sql);
            ASSERT_FALSE(got.ok()) << sql << " translated to:\n" << got->DebugString();
            EXPECT_EQ(got.status().code(), code) << sql << ": " << got.status();
            EXPECT_TRUE(absl::StrContains(got.status().message(), message_part)) << sql << ": " << got.status();
        }

        // ---- queries ----

        TEST(SqlPlan, SelectFromWhere) {
            expect_plan("SELECT a, b AS c FROM t WHERE a > 1",
                        project(filter(T("t"), F(">", {A("a"), I(1)})),
                                {A("a"), StrCat(R"(alias { expr { )", A("b"), R"( } name: "c" })")}));
            expect_plan("select * from t", project(T("t"), {star()}));
            expect_plan("SELECT t.* FROM t", project(T("t"), {R"(unresolved_star { unparsed_target: "t.*" })"}));
        }

        TEST(SqlPlan, Identifiers) {
            expect_plan("SELECT t.a, `b.c`, `we``ird`, Mixed FROM db.t",
                        project(T("db.t"), {A("t.a"), A("`b.c`"), A("`we``ird`"), A("Mixed")}));
            expect_error("SELECT * FROM my-table", absl::StatusCode::kInvalidArgument, "[INVALID_IDENTIFIER]");
        }

        TEST(SqlPlan, FilesAsTables) {   // resolved by AstBuilder; here only the name, quoted where it has a dot
            expect_plan("SELECT * FROM parquet.`/data/t.parquet`", project(T("parquet.`/data/t.parquet`"), {star()}));
        }

        TEST(SqlPlan, SelectWithoutFromReadsOneRow) {
            expect_plan("SELECT 1", project("range { end: 1 step: 1 }", {I(1)}));
        }

        TEST(SqlPlan, Range) {
            expect_plan("SELECT id FROM range(5)", project("range { end: 5 step: 1 }", {A("id")}));
            expect_plan("SELECT id FROM range(-2, 10, 2) r",
                        project(R"(subquery_alias { input { range { start: -2 end: 10 step: 2 } } alias: "r" })", {A("id")}));
        }

        TEST(SqlPlan, Joins) {
            const auto join = [](std::string_view type, std::string_view rest = "") {
                return project(StrCat("join { left { ", T("t1"), " } right { ", T("t2"), " } join_type: ", type, " ", rest, " }"),
                               {star()});
            };
            const auto on = StrCat("join_condition { ", F("==", {A("t1.id"), A("t2.id")}), " }");
            expect_plan("SELECT * FROM t1 JOIN t2 ON t1.id = t2.id", join("JOIN_TYPE_INNER", on));
            expect_plan("SELECT * FROM t1 INNER JOIN t2 ON t1.id = t2.id", join("JOIN_TYPE_INNER", on));
            expect_plan("SELECT * FROM t1 LEFT OUTER JOIN t2 ON t1.id = t2.id", join("JOIN_TYPE_LEFT_OUTER", on));
            expect_plan("SELECT * FROM t1 RIGHT JOIN t2 ON t1.id = t2.id", join("JOIN_TYPE_RIGHT_OUTER", on));
            expect_plan("SELECT * FROM t1 FULL JOIN t2 ON t1.id = t2.id", join("JOIN_TYPE_FULL_OUTER", on));
            expect_plan("SELECT * FROM t1 LEFT SEMI JOIN t2 ON t1.id = t2.id", join("JOIN_TYPE_LEFT_SEMI", on));
            expect_plan("SELECT * FROM t1 ANTI JOIN t2 ON t1.id = t2.id", join("JOIN_TYPE_LEFT_ANTI", on));
            expect_plan("SELECT * FROM t1 CROSS JOIN t2", join("JOIN_TYPE_CROSS"));
            expect_plan("SELECT * FROM t1 JOIN t2 USING (id, k)", join("JOIN_TYPE_INNER", R"(using_columns: "id" using_columns: "k")"));
            expect_plan("SELECT * FROM t1, t2", join("JOIN_TYPE_INNER"));   // comma: inner join, no condition
            expect_error("SELECT * FROM t1 NATURAL JOIN t2", absl::StatusCode::kUnimplemented, "NATURAL JOIN");
        }

        TEST(SqlPlan, Aliases) {
            expect_plan("SELECT x.a FROM t AS x", project(StrCat(R"(subquery_alias { input { )", T("t"), R"( } alias: "x" })"), {A("x.a")}));
            expect_plan("SELECT s.a FROM (SELECT a FROM t) s",
                        project(StrCat(R"(subquery_alias { input { )", project(T("t"), {A("a")}), R"( } alias: "s" })"), {A("s.a")}));
            expect_error("SELECT * FROM t x(a, b)", absl::StatusCode::kUnimplemented, "column aliases");
        }

        TEST(SqlPlan, OrderLimitOffset) {
            const std::string sorted = StrCat(
                "sort { input { ", project(T("t"), {A("a"), A("b")}), " }",
                " order { child { ", A("a"), " } direction: SORT_DIRECTION_DESCENDING null_ordering: SORT_NULLS_FIRST }",
                " order { child { ", A("b"), " } direction: SORT_DIRECTION_ASCENDING null_ordering: SORT_NULLS_FIRST }",
                " is_global: true }");
            expect_plan("SELECT a, b FROM t ORDER BY a DESC NULLS FIRST, b", sorted);
            // OFFSET applies before LIMIT, like in Spark: rows 6 to 15
            expect_plan("SELECT a, b FROM t ORDER BY a DESC NULLS FIRST, b LIMIT 10 OFFSET 5",
                        StrCat("limit { input { offset { input { ", sorted, " } offset: 5 } } limit: 10 }"));
            expect_plan("SELECT a FROM t ORDER BY a DESC", StrCat(
                "sort { input { ", project(T("t"), {A("a")}), " } order { child { ", A("a"),
                " } direction: SORT_DIRECTION_DESCENDING null_ordering: SORT_NULLS_LAST } is_global: true }"));
            expect_plan("SELECT a FROM t LIMIT ALL", project(T("t"), {A("a")}));
            expect_error("SELECT a FROM t LIMIT -1", absl::StatusCode::kInvalidArgument, "IS_NEGATIVE");
            expect_error("SELECT a FROM t LIMIT 1.5", absl::StatusCode::kInvalidArgument, "DATA_TYPE");
            expect_error("SELECT a FROM t LIMIT a", absl::StatusCode::kUnimplemented, "LIMIT");
        }

        TEST(SqlPlan, OrderByPosition) {
            const auto sort_by = [](std::string_view input, std::string_view key) {
                return StrCat("sort { input { ", input, " } order { child { ", key,
                              " } direction: SORT_DIRECTION_ASCENDING null_ordering: SORT_NULLS_FIRST } is_global: true }");
            };
            expect_plan("SELECT a, b AS x FROM t ORDER BY 2",
                        sort_by(project(T("t"), {A("a"), StrCat(R"(alias { expr { )", A("b"), R"( } name: "x" })")}), A("x")));
            expect_plan("SELECT t.a FROM t ORDER BY 1", sort_by(project(T("t"), {A("t.a")}), A("a")));
            expect_error("SELECT a FROM t ORDER BY 2", absl::StatusCode::kInvalidArgument, "[ORDER_BY_POS_OUT_OF_RANGE]");
            expect_error("SELECT a + 1 FROM t ORDER BY 1", absl::StatusCode::kUnimplemented, "without alias");
            expect_error("SELECT * FROM t ORDER BY 1", absl::StatusCode::kUnimplemented, "after a *");
        }

        TEST(SqlPlan, Distinct) {
            expect_plan("SELECT DISTINCT a FROM t",
                        StrCat("deduplicate { input { ", project(T("t"), {A("a")}), " } all_columns_as_keys: true }"));
            expect_plan("SELECT ALL a FROM t", project(T("t"), {A("a")}));
        }

        TEST(SqlPlan, SetOperations) {   // translated; AstBuilder does not run them yet
            const auto a = project(T("t"), {A("a")});
            const auto b = project(T("u"), {A("a")});
            const auto set_op = [&](std::string_view type, bool all) {
                return StrCat("set_op { left_input { ", a, " } right_input { ", b, " } set_op_type: ", type,
                              " is_all: ", all ? "true" : "false", " }");
            };
            expect_plan("SELECT a FROM t UNION SELECT a FROM u", set_op("SET_OP_TYPE_UNION", false));
            expect_plan("SELECT a FROM t UNION ALL SELECT a FROM u", set_op("SET_OP_TYPE_UNION", true));
            expect_plan("SELECT a FROM t EXCEPT SELECT a FROM u", set_op("SET_OP_TYPE_EXCEPT", false));
            expect_plan("SELECT a FROM t MINUS SELECT a FROM u", set_op("SET_OP_TYPE_EXCEPT", false));
            expect_plan("SELECT a FROM t INTERSECT SELECT a FROM u", set_op("SET_OP_TYPE_INTERSECT", false));
        }

        TEST(SqlPlan, TableStatement) { expect_plan("TABLE t", T("t")); }

        // ---- common table expressions: inlined, aliased with their name ----

        std::string sub(std::string_view input, std::string_view name) {
            return StrCat("subquery_alias { input { ", input, R"( } alias: ")", name, R"(" })");
        }

        TEST(SqlCte, Inlined) {
            const auto x = project(T("t"), {A("a")});
            expect_plan("WITH x AS (SELECT a FROM t) SELECT a FROM x", project(sub(x, "x"), {A("a")}));
            expect_plan("WITH x AS (SELECT a FROM t) SELECT * FROM X AS y", project(sub(sub(x, "x"), "y"), {star()}));
            expect_plan("WITH x AS (SELECT a FROM t) TABLE x", sub(x, "x"));
            // referenced twice: two copies (resolved apart, so a self-join works)
            expect_plan("WITH x AS (SELECT a FROM t) SELECT * FROM x, x AS z",
                        project(StrCat("join { left { ", sub(x, "x"), " } right { ", sub(sub(x, "x"), "z"),
                                       " } join_type: JOIN_TYPE_INNER }"), {star()}));
        }

        TEST(SqlCte, Scopes) {
            // a definition sees the ones before it
            expect_plan("WITH x AS (SELECT a FROM t), y AS (SELECT a FROM x) SELECT * FROM y",
                        project(sub(project(sub(project(T("t"), {A("a")}), "x"), {A("a")}), "y"), {star()}));
            // an inner WITH shadows an outer one, and its names end with its query
            const auto one = project("range { end: 1 step: 1 }", {alias(I(1), "a")});
            const auto two = project("range { end: 1 step: 1 }", {alias(I(2), "a")});
            expect_plan("WITH x AS (SELECT 1 AS a) SELECT * FROM (WITH x AS (SELECT 2 AS a) SELECT * FROM x) s, x",
                        project(StrCat("join { left { ", sub(project(sub(two, "x"), {star()}), "s"), " } right { ",
                                       sub(one, "x"), " } join_type: JOIN_TYPE_INNER }"), {star()}));
            expect_plan("SELECT * FROM (WITH x AS (SELECT 1 AS a) SELECT * FROM x) s, x",
                        project(StrCat("join { left { ", sub(project(sub(one, "x"), {star()}), "s"), " } right { ",
                                       T("x"), " } join_type: JOIN_TYPE_INNER }"), {star()}));
            // not visible in its own definition: a table of that name
            expect_plan("WITH t AS (SELECT a FROM t) SELECT a FROM t", project(sub(project(T("t"), {A("a")}), "t"), {A("a")}));
            // a qualified name is no CTE
            expect_plan("WITH x AS (SELECT a FROM t) SELECT * FROM db.x", project(T("db.x"), {star()}));
        }

        TEST(SqlCte, Errors) {
            expect_error("WITH x AS (SELECT 1), X AS (SELECT 2) SELECT * FROM x", absl::StatusCode::kInvalidArgument,
                         "[DUPLICATED_CTE_NAMES]");
            expect_error("WITH RECURSIVE x AS (SELECT 1) SELECT * FROM x", absl::StatusCode::kUnimplemented, "WITH RECURSIVE");
            expect_error("WITH x(a) AS (SELECT 1) SELECT * FROM x", absl::StatusCode::kUnimplemented, "column aliases");
        }

        // ---- aggregation ----

        TEST(SqlAggregate, GroupBy) {
            expect_plan("SELECT a, sum(b) AS s FROM t WHERE c > 0 GROUP BY a",
                        aggregate(filter(T("t"), F(">", {A("c"), I(0)})), {A("a")}, {A("a"), alias(F("sum", {A("b")}), "s")}));
            expect_plan("SELECT count(*), max(b) FROM t",   // aggregate functions without GROUP BY: one group
                        aggregate(T("t"), {}, {F("count", {I(1)}), F("max", {A("b")})}));
            expect_plan("SELECT a FROM t GROUP BY a, b", aggregate(T("t"), {A("a"), A("b")}, {A("a")}));
            expect_plan("SELECT count(DISTINCT a) FROM t", aggregate(T("t"), {}, {F("count", {A("a")}, true)}));
        }

        TEST(SqlAggregate, Having) {
            expect_plan("SELECT a FROM t GROUP BY a HAVING count(*) > 1",
                        aggregate(T("t"), {A("a")}, {A("a")}, StrCat("having { ", F(">", {F("count", {I(1)}), I(1)}), " }")));
            expect_plan("SELECT sum(a) FROM t HAVING sum(a) > 0",   // HAVING alone aggregates too
                        aggregate(T("t"), {}, {F("sum", {A("a")})}, StrCat("having { ", F(">", {F("sum", {A("a")}), I(0)}), " }")));
        }

        TEST(SqlAggregate, GroupByPositionAndAll) {
            expect_plan("SELECT a + 1, sum(b) FROM t GROUP BY 1",
                        aggregate(T("t"), {F("+", {A("a"), I(1)})}, {F("+", {A("a"), I(1)}), F("sum", {A("b")})}));
            expect_plan("SELECT a AS x, b, sum(c) FROM t GROUP BY ALL",
                        aggregate(T("t"), {A("a"), A("b")}, {alias(A("a"), "x"), A("b"), F("sum", {A("c")})}));
            // a name is kept as written: AstBuilder resolves it as a column, else as a select alias
            expect_plan("SELECT a + 1 AS k, count(*) FROM t GROUP BY k",
                        aggregate(T("t"), {A("k")}, {alias(F("+", {A("a"), I(1)}), "k"), F("count", {I(1)})}));
            expect_error("SELECT a, sum(b) FROM t GROUP BY 2", absl::StatusCode::kInvalidArgument, "[GROUP_BY_POS_AGGREGATE]");
            expect_error("SELECT a FROM t GROUP BY 3", absl::StatusCode::kInvalidArgument, "[GROUP_BY_POS_OUT_OF_RANGE]");
            expect_error("SELECT a FROM t GROUP BY ROLLUP(a)", absl::StatusCode::kUnimplemented, "ROLLUP");
            expect_error("SELECT a FROM t GROUP BY a WITH CUBE", absl::StatusCode::kUnimplemented, "ROLLUP, CUBE");
        }

        TEST(SqlAggregate, OrderBy) {
            // into the aggregate, which can sort by what it does not output
            expect_plan("SELECT a FROM t GROUP BY a ORDER BY sum(b) DESC LIMIT 3",
                        StrCat("limit { input { ", aggregate(T("t"), {A("a")}, {A("a")}, order(F("sum", {A("b")}), true)),
                               " } limit: 3 }"));
            // a position: the item's expression
            expect_plan("SELECT a, sum(b) AS s FROM t GROUP BY a ORDER BY 2",
                        aggregate(T("t"), {A("a")}, {A("a"), alias(F("sum", {A("b")}), "s")}, order(F("sum", {A("b")}))));
            // with DISTINCT, ORDER BY sees the output only: above it
            expect_plan("SELECT DISTINCT a, count(*) AS c FROM t GROUP BY a ORDER BY c",
                        StrCat("sort { input { deduplicate { input { ",
                               aggregate(T("t"), {A("a")}, {A("a"), alias(F("count", {I(1)}), "c")}),
                               " } all_columns_as_keys: true } } ", order(A("c")), " is_global: true }"));
        }

        TEST(SqlAggregate, InSetOperationsAndSubqueries) {
            const auto count = [](std::string_view table) { return aggregate(T(table), {}, {F("count", {I(1)})}); };
            expect_plan("SELECT count(*) FROM t UNION ALL SELECT count(*) FROM u",
                        StrCat("set_op { left_input { ", count("t"), " } right_input { ", count("u"),
                               " } set_op_type: SET_OP_TYPE_UNION is_all: true }"));
            expect_plan("SELECT n FROM (SELECT count(*) AS n FROM t) s",
                        project(StrCat("subquery_alias { input { ", aggregate(T("t"), {}, {alias(F("count", {I(1)}), "n")}),
                                       R"( } alias: "s" })"), {A("n")}));
        }

        // ---- expressions ----

        TEST(SqlExpr, NumericLiterals) {   // typed like Spark's parser
            expect_expr("a = 1", F("==", {A("a"), I(1)}));
            expect_expr("a = -5", F("==", {A("a"), I(-5)}));
            expect_expr("a = 3000000000", F("==", {A("a"), L("long: 3000000000")}));
            expect_expr("a = 99999999999999999999", F("==", {A("a"), L(R"(decimal { value: "99999999999999999999" })")}));
            expect_expr("a = 7L", F("==", {A("a"), L("long: 7")}));
            expect_expr("a = 2S", F("==", {A("a"), L("short: 2")}));
            expect_expr("a = 3Y", F("==", {A("a"), L("byte: 3")}));
            expect_expr("a = 1.50", F("==", {A("a"), L(R"(decimal { value: "1.50" })")}));
            expect_expr("a = 1.5BD", F("==", {A("a"), L(R"(decimal { value: "1.5" })")}));
            expect_expr("a = 1.5D", F("==", {A("a"), L("double: 1.5")}));
            expect_expr("a = 1E3", F("==", {A("a"), L("double: 1000")}));
            expect_expr("a = 2.5F", F("==", {A("a"), L("float: 2.5")}));
            expect_error("SELECT 128Y", absl::StatusCode::kInvalidArgument, "[INVALID_NUMERIC_LITERAL_RANGE]");
            expect_error("SELECT 9223372036854775808L", absl::StatusCode::kInvalidArgument, "[INVALID_NUMERIC_LITERAL_RANGE]");
        }

        TEST(SqlExpr, OtherLiterals) {
            expect_expr("a = NULL", F("==", {A("a"), L("null { null {} }")}));
            expect_expr("a = TRUE", F("==", {A("a"), L("boolean: true")}));
            expect_expr("a = 'it''s'", F("==", {A("a"), S("it\\'s")}));
            expect_expr("a = \"double\"", F("==", {A("a"), S("double")}));
            expect_expr(R"(a = 'tab\there')", F("==", {A("a"), S("tab\\there")}));
            expect_expr(R"(a = 'caf\u00e9')", F("==", {A("a"), S("caf\\303\\251")}));
            expect_expr(R"(a = r'C:\raw')", F("==", {A("a"), S("C:\\\\raw")}));
            expect_expr(R"(a LIKE 'x\_%')", F("like", {A("a"), S("x\\\\_%")}));   // \_ keeps its backslash
            expect_expr("a = 'con' 'cat'", F("==", {A("a"), S("concat")}));
            expect_expr("d = DATE '1998-12-01'", F("==", {A("d"), L("date: 10561")}));
            expect_expr("d = DATE '2000-2-29'", F("==", {A("d"), L("date: 11016")}));
            expect_expr("d = DATE '1969-12-31 23:59:59'", F("==", {A("d"), L("date: -1")}));
            expect_expr("d = DATE '2020-03'", F("==", {A("d"), L("date: 18322")}));
            expect_expr("d = DATE '2020'", F("==", {A("d"), L("date: 18262")}));
            expect_error("SELECT DATE '2021-02-29'", absl::StatusCode::kInvalidArgument, "[INVALID_TYPED_LITERAL]");
            expect_error("SELECT DATE '20-01-01'", absl::StatusCode::kInvalidArgument, "[INVALID_TYPED_LITERAL]");
            expect_error("SELECT TIMESTAMP '2020-01-01 00:00:00'", absl::StatusCode::kUnimplemented, "TIMESTAMP");
            expect_error("SELECT INTERVAL '1' DAY", absl::StatusCode::kUnimplemented, "INTERVAL");
        }

        TEST(SqlExpr, Operators) {
            expect_expr("a + b * 2 > c", F(">", {F("+", {A("a"), F("*", {A("b"), I(2)})}), A("c")}));
            expect_expr("a <> 1", F("not", {F("==", {A("a"), I(1)})}));
            expect_expr("a != 1", F("not", {F("==", {A("a"), I(1)})}));
            expect_expr("a == 1", F("==", {A("a"), I(1)}));
            expect_expr("a <=> 1", F("<=>", {A("a"), I(1)}));
            expect_expr("-a < 1", F("<", {F("negative", {A("a")}), I(1)}));
            expect_expr("a % 2 = 0 AND a DIV 2 = 1", F("and", {F("==", {F("%", {A("a"), I(2)}), I(0)}),
                                                              F("==", {F("div", {A("a"), I(2)}), I(1)})}));
            expect_expr("NOT a AND b OR c", F("or", {F("and", {F("not", {A("a")}), A("b")}), A("c")}));
            expect_expr("(a OR b) AND c", F("and", {F("or", {A("a"), A("b")}), A("c")}));
        }

        TEST(SqlExpr, Predicates) {
            const auto between = F("and", {F(">=", {A("a"), I(1)}), F("<=", {A("a"), I(3)})});
            expect_expr("a BETWEEN 1 AND 3", between);
            expect_expr("a NOT BETWEEN 1 AND 3", F("not", {between}));
            expect_expr("a IN (1, 2)", F("in", {A("a"), I(1), I(2)}));
            expect_expr("a NOT IN (1, 2)", F("not", {F("in", {A("a"), I(1), I(2)})}));
            expect_expr("a LIKE 'x%'", F("like", {A("a"), S("x%")}));
            expect_expr("a NOT LIKE 'x%'", F("not", {F("like", {A("a"), S("x%")})}));
            expect_expr("a LIKE 'x!%' ESCAPE '!'", F("like", {A("a"), S("x!%"), S("!")}));
            expect_expr("a ILIKE 'x%'", F("ilike", {A("a"), S("x%")}));
            expect_expr("a RLIKE '^x'", F("rlike", {A("a"), S("^x")}));
            expect_expr("a IS NULL", F("isnull", {A("a")}));
            expect_expr("a IS NOT NULL", F("isnotnull", {A("a")}));
            expect_expr("a IS TRUE", F("<=>", {A("a"), L("boolean: true")}));
            expect_expr("a IS NOT FALSE", F("not", {F("<=>", {A("a"), L("boolean: false")})}));
            expect_expr("a IS DISTINCT FROM b", F("not", {F("<=>", {A("a"), A("b")})}));
            expect_expr("a IS NOT DISTINCT FROM b", F("<=>", {A("a"), A("b")}));
            expect_error("SELECT * FROM t WHERE a IN (SELECT b FROM u)", absl::StatusCode::kUnimplemented, "IN (subquery)");
            expect_error("SELECT * FROM t WHERE EXISTS (SELECT b FROM u)", absl::StatusCode::kUnimplemented, "EXISTS");
        }

        TEST(SqlExpr, Functions) {
            expect_expr("UPPER(a) = 'X'", F("==", {F("upper", {A("a")}), S("X")}));
            expect_expr("coalesce(a, b, 0) = 1", F("==", {F("coalesce", {A("a"), A("b"), I(0)}), I(1)}));
            expect_expr("count(*) > 1", F(">", {F("count", {I(1)}), I(1)}));   // count(*) is count(1)
            expect_expr("count(DISTINCT a) > 1", F(">", {F("count", {A("a")}, true), I(1)}));
            expect_expr("SUBSTRING(a FROM 2 FOR 3) = 'x'", F("==", {F("substring", {A("a"), I(2), I(3)}), S("x")}));
            expect_expr("substr(a, 2) = 'x'", F("==", {F("substr", {A("a"), I(2)}), S("x")}));   // a plain call
            expect_expr("TRIM(LEADING 'x' FROM a) = ''", F("==", {F("ltrim", {A("a"), S("x")}), S("")}));
            expect_expr("TRIM(BOTH FROM a) = ''", F("==", {F("trim", {A("a")}), S("")}));
            expect_expr("TRIM(a) = ''", F("==", {F("trim", {A("a")}), S("")}));
            expect_expr("EXTRACT(YEAR FROM d) = 2020", F("==", {F("extract", {S("YEAR"), A("d")}), I(2020)}));
            expect_error("SELECT * FROM t WHERE sum(a) OVER () > 1", absl::StatusCode::kUnimplemented, "window functions");
        }

        TEST(SqlExpr, CaseAndCast) {
            expect_expr("CASE WHEN a > 1 THEN 'x' ELSE 'y' END = 'x'",
                        F("==", {F("when", {F(">", {A("a"), I(1)}), S("x"), S("y")}), S("x")}));
            expect_expr("CASE a WHEN 1 THEN 'x' WHEN 2 THEN 'y' END = 'x'",
                        F("==", {F("when", {F("==", {A("a"), I(1)}), S("x"), F("==", {A("a"), I(2)}), S("y")}), S("x")}));
            expect_expr("CAST(a AS DECIMAL(10, 2)) > 1",
                        F(">", {StrCat("cast { expr { ", A("a"), R"pb( } type_str: "DECIMAL(10, 2)" })pb"), I(1)}));
            expect_expr("TRY_CAST(a AS INT) > 1",
                        F(">", {StrCat("cast { expr { ", A("a"), R"( } type_str: "INT" eval_mode: EVAL_MODE_TRY })"), I(1)}));
            expect_expr("a::bigint > 1", F(">", {StrCat("cast { expr { ", A("a"), R"( } type_str: "bigint" })"), I(1)}));
        }

        // ---- not translated yet, or not queries ----

        TEST(SqlPlan, Unsupported) {
            const auto code = absl::StatusCode::kUnimplemented;
            expect_error("SELECT (SELECT 1)", code, "scalar subqueries");
            expect_error("SELECT * FROM VALUES (1), (2)", code, "VALUES");
            expect_error("CREATE TABLE x (a INT)", code, "CREATE");
            expect_error("INSERT INTO x SELECT 1", code, "INSERT");
            expect_error("SET spark.sql.ansi.enabled = true", code, "SET");
        }

        TEST(SqlPlan, SyntaxErrors) {
            expect_error("SELECT a FROM t WHERE (a = 1", absl::StatusCode::kInvalidArgument, "[PARSE_SYNTAX_ERROR]");
            expect_error("SELECT a FROM t WHERE a =", absl::StatusCode::kInvalidArgument, "end of input");
            // WHERE is not reserved by default (spark.sql.ansi.enforceReservedKeywords=false): an alias here
            expect_plan("SELECT a FROM t WHERE",
                        project(StrCat(R"(subquery_alias { input { )", T("t"), R"( } alias: "WHERE" })"), {A("a")}));
        }
    }
}
