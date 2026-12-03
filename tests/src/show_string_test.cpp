#include <gtest/gtest.h>

#include <arrow/builder.h>
#include <arrow/record_batch.h>

#include "plume_spark/util/show_string.hpp"

namespace {
    using plume_spark::util::show_string;
    using Batches = std::vector<std::shared_ptr<arrow::RecordBatch>>;

    std::shared_ptr<arrow::Array> ints(const std::vector<std::optional<int64_t>> &vs) {
        arrow::Int64Builder b;
        for (auto v : vs) v ? (void)b.Append(*v) : (void)b.AppendNull();
        return b.Finish().ValueOrDie();
    }

    std::shared_ptr<arrow::Array> strings(const std::vector<std::optional<std::string>> &vs) {
        arrow::StringBuilder b;
        for (const auto &v : vs) v ? (void)b.Append(*v) : (void)b.AppendNull();
        return b.Finish().ValueOrDie();
    }

    std::shared_ptr<arrow::Array> doubles(const std::vector<double> &vs) {
        arrow::DoubleBuilder b;
        for (auto v : vs) (void)b.Append(v);
        return b.Finish().ValueOrDie();
    }

    Batches batch(std::vector<std::string> names, std::vector<std::shared_ptr<arrow::Array>> cols) {
        arrow::FieldVector fields;
        for (size_t i = 0; i < names.size(); ++i) fields.push_back(arrow::field(names[i], cols[i]->type()));
        const int64_t n = cols.empty() ? 0 : cols[0]->length();
        return {arrow::RecordBatch::Make(arrow::schema(fields), n, std::move(cols))};
    }

    std::string show(const Batches &b, int rows = 20, int truncate = 20, bool vertical = false) {
        auto s = show_string(b, rows, truncate, vertical);
        EXPECT_TRUE(s.ok()) << s.status();
        return s.ok() ? *s : "";
    }

    TEST(ShowString, Table) {
        auto b = batch({"id", "name"}, {ints({1, 22, std::nullopt}), strings({"Alice", std::nullopt, "Bo"})});
        EXPECT_EQ(show(b),
                  "+----+-----+\n"
                  "|  id| name|\n"
                  "+----+-----+\n"
                  "|   1|Alice|\n"
                  "|  22| NULL|\n"
                  "|NULL|   Bo|\n"
                  "+----+-----+\n");
    }

    TEST(ShowString, NoTruncateLeftAligns) {
        auto b = batch({"id"}, {ints({1})});
        EXPECT_EQ(show(b, 20, 0),
                  "+---+\n"
                  "|id |\n"
                  "+---+\n"
                  "|1  |\n"
                  "+---+\n");
    }

    TEST(ShowString, MoreRowsFooter) {
        auto b = batch({"id"}, {ints({1, 2, 3})});
        EXPECT_EQ(show(b, 2),
                  "+---+\n"
                  "| id|\n"
                  "+---+\n"
                  "|  1|\n"
                  "|  2|\n"
                  "+---+\n"
                  "only showing top 2 rows");
        EXPECT_EQ(show(b, 1).substr(show(b, 1).rfind("only")), "only showing top 1 row");
    }

    TEST(ShowString, Truncation) {
        auto b = batch({"s"}, {strings({"abcdefghij", "a\tb"})});
        EXPECT_EQ(show(b, 20, 6),
                  "+------+\n"
                  "|     s|\n"
                  "+------+\n"
                  "|abc...|\n"
                  "|  a\\tb|\n"
                  "+------+\n");
        EXPECT_EQ(show(b, 20, 2),
                  "+---+\n"
                  "|  s|\n"
                  "+---+\n"
                  "| ab|\n"
                  "| a\\|\n"
                  "+---+\n");
    }

    TEST(ShowString, JavaDoubles) {
        auto b = batch({"d"}, {doubles({100.0, 0.1, 1e7, 1.5e-4, 123456.789, -2.5})});
        EXPECT_EQ(show(b),
                  "+----------+\n"
                  "|         d|\n"
                  "+----------+\n"
                  "|     100.0|\n"
                  "|       0.1|\n"
                  "|     1.0E7|\n"
                  "|    1.5E-4|\n"
                  "|123456.789|\n"
                  "|      -2.5|\n"
                  "+----------+\n");
    }

    TEST(ShowString, FullWidthCharacters) {
        auto b = batch({"s"}, {strings({"日本", "ab"})});
        EXPECT_EQ(show(b),
                  "+----+\n"
                  "|   s|\n"
                  "+----+\n"
                  "|日本|\n"
                  "|  ab|\n"
                  "+----+\n");
    }

    TEST(ShowString, Vertical) {
        auto b = batch({"id", "name"}, {ints({1, 2}), strings({"Alice", "Bo"})});
        EXPECT_EQ(show(b, 20, 20, true),
                  "-RECORD 0-----\n"
                  " id   | 1     \n"
                  " name | Alice \n"
                  "-RECORD 1-----\n"
                  " id   | 2     \n"
                  " name | Bo    \n");
        auto empty = batch({"id"}, {ints({})});
        EXPECT_EQ(show(empty, 20, 20, true), "(0 rows)");
    }

    TEST(ShowString, Timestamps) {
        arrow::TimestampBuilder b(arrow::timestamp(arrow::TimeUnit::MICRO, "Europe/Zurich"), arrow::default_memory_pool());
        (void)b.Append(1'700'000'000'500'000); // 2023-11-14 22:13:20.5 UTC
        auto col = b.Finish().ValueOrDie();
        auto out = show(batch({"ts"}, {col}), 20, /*truncate=*/0); // 21 characters: the default 20 would cut it
        EXPECT_NE(out.find("|2023-11-14 23:13:20.5|"), std::string::npos) << out;
    }
}
