#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <optional>
#include <unistd.h>

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <arrow/util/decimal.h>
#include <parquet/arrow/writer.h>

#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "plume_spark/catalog/data_source.hpp"

namespace plume_spark::catalog {
    namespace {
        namespace fs = std::filesystem;
        using types::DataType;

        class TempDir {
        public:
            TempDir() : path_(fs::temp_directory_path() / ("plume_spark_ds_test_" + std::to_string(::getpid()))) {
                fs::create_directories(path_);
            }
            ~TempDir() { fs::remove_all(path_); }
            std::string file(const std::string &name, const std::string &content) const {
                const auto p = path_ / name;
                std::ofstream(p) << content;
                return p.string();
            }
            std::string path(const std::string &name) const { return (path_ / name).string(); }
        private:
            fs::path path_;
        };

        template <class Builder, class T>
        std::shared_ptr<arrow::Array> make_array(const std::vector<std::optional<T>> &values) {
            Builder b;
            for (const auto &v : values) {
                if (v) EXPECT_TRUE(b.Append(*v).ok());
                else EXPECT_TRUE(b.AppendNull().ok());
            }
            std::shared_ptr<arrow::Array> out;
            EXPECT_TRUE(b.Finish(&out).ok());
            return out;
        }
        using Strings = std::vector<std::optional<std::string>>;

        std::vector<std::string> names(const Schema &s) {
            std::vector<std::string> out;
            for (const auto &f : s) out.push_back(f.name);
            return out;
        }

        // runs `sql` against the source's DuckDB table and returns the first value as a string
        std::string query_one(duckdb::Connection &con, const DataSource &ds, const std::string &select) {
            auto r = con.Query("SELECT " + select + " FROM \"" + ds.plume_src()->name + "\"");
            if (r->HasError()) return "ERROR: " + r->GetError();
            auto chunk = r->Fetch();
            if (!chunk || chunk->size() == 0) return "NO ROWS";
            return chunk->GetValue(0, 0).ToString();
        }
    }

    TEST(CsvOptions, SparkDefaultsAndParsing) {
        auto d = CsvOptions::from_spark({});
        ASSERT_TRUE(d.ok());
        EXPECT_FALSE(d->header);
        EXPECT_FALSE(d->infer_schema);
        EXPECT_EQ(d->delimiter, ',');

        auto o = CsvOptions::from_spark({{"HEADER", "True"}, {"inferSchema", "true"}, {"sep", ";"}});
        ASSERT_TRUE(o.ok()) << o.status();
        EXPECT_TRUE(o->header);
        EXPECT_TRUE(o->infer_schema);
        EXPECT_EQ(o->delimiter, ';');

        EXPECT_EQ(CsvOptions::from_spark({{"quote", "'"}}).status().code(), absl::StatusCode::kUnimplemented);
        EXPECT_EQ(CsvOptions::from_spark({{"header", "yes"}}).status().code(), absl::StatusCode::kInvalidArgument);
        EXPECT_EQ(CsvOptions::from_spark({{"sep", "::"}}).status().code(), absl::StatusCode::kUnimplemented);
    }

    TEST(Paths, RemoteVsLocal) {
        EXPECT_TRUE(is_remote_path("https://example.com/a.parquet"));
        EXPECT_TRUE(is_remote_path("HTTP://example.com/a.parquet"));
        EXPECT_FALSE(is_remote_path("/data/a.parquet"));

        std::vector<std::string> remote{"http://h/a", "https://h/b"};
        EXPECT_EQ(paths_are_local(remote).value(), false);

        std::vector<std::string> local{"file:///data/a.csv", "/data/b.csv"};
        EXPECT_EQ(paths_are_local(local).value(), true);
        EXPECT_EQ(local[0], "/data/a.csv");

        std::vector<std::string> mixed{"http://h/a", "/data/b"};
        EXPECT_EQ(paths_are_local(mixed).status().code(), absl::StatusCode::kInvalidArgument);

        std::vector<std::string> s3{"s3://bucket/a"};
        EXPECT_EQ(paths_are_local(s3).status().code(), absl::StatusCode::kUnimplemented);
    }

    TEST(UniqueSourceName, Distinct) {
        EXPECT_NE(unique_source_name("x"), unique_source_name("x"));
    }

    TEST(LocalCsv, NoHeaderReadsStrings) {
        TempDir dir;
        const auto p = dir.file("a.csv", "1,foo,2.5\n2,,3.5\n3,bar,\n");
        auto ds = DataSource::csv({p}, CsvOptions{});
        ASSERT_TRUE(ds.ok()) << ds.status();
        EXPECT_TRUE((*ds)->is_local());
        EXPECT_EQ(names((*ds)->schema()), (std::vector<std::string>{"_c0", "_c1", "_c2"}));
        for (const auto &f : (*ds)->schema()) EXPECT_EQ(f.type, DataType::string()) << f.name;

        duckdb::DuckDB db(nullptr);
        duckdb::Connection con(db);
        { auto st = (*ds)->materialize(con); ASSERT_TRUE(st.ok()) << st; }
        EXPECT_EQ(query_one(con, **ds, "count(*)"), "3"); // the first row is kept without a header
        EXPECT_EQ(query_one(con, **ds, "count(_c1)"), "2"); // an empty field is null
        EXPECT_EQ(query_one(con, **ds, "min(_c0)"), "1");
    }

    TEST(LocalCsv, HeaderAndInferSchema) {
        TempDir dir;
        const auto p = dir.file("b.csv", "id;name;score;ok\n1;foo;2.5;true\n2;bar;3.5;false\n");
        auto ds = DataSource::csv({p}, CsvOptions{.header = true, .infer_schema = true, .delimiter = ';'});
        ASSERT_TRUE(ds.ok()) << ds.status();
        EXPECT_EQ(names((*ds)->schema()), (std::vector<std::string>{"id", "name", "score", "ok"}));
        const auto &s = (*ds)->schema();
        EXPECT_EQ(s[0].type, DataType::int64());
        EXPECT_EQ(s[1].type, DataType::string());
        EXPECT_EQ(s[2].type, DataType::float64());
        EXPECT_EQ(s[3].type, DataType::boolean());

        duckdb::DuckDB db(nullptr);
        duckdb::Connection con(db);
        { auto st = (*ds)->materialize(con); ASSERT_TRUE(st.ok()) << st; }
        EXPECT_EQ(query_one(con, **ds, "max(id)"), "2");
        EXPECT_EQ(query_one(con, **ds, "max(score)"), "3.5");
        EXPECT_EQ(query_one(con, **ds, "count(*) FILTER (WHERE ok)"), "1");
    }

    TEST(RemoteCsv, NoHeaderIsRejected) {
        auto ds = DataSource::csv({"http://localhost:1/a.csv"}, CsvOptions{});
        EXPECT_EQ(ds.status().code(), absl::StatusCode::kUnimplemented);
    }

    TEST(LocalParquet, ReadsThroughArrow) {
        TempDir dir;
        auto table = arrow::Table::Make(
            arrow::schema({arrow::field("id", arrow::int64()), arrow::field("name", arrow::utf8())}),
            {make_array<arrow::Int64Builder, int64_t>({1, 2, 3}), make_array<arrow::StringBuilder, std::string>(Strings{"a", std::nullopt, "c"})});
        const auto p = dir.path("t.parquet");
        {
            auto out = arrow::io::FileOutputStream::Open(p);
            ASSERT_TRUE(out.ok());
            ASSERT_TRUE(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *out).ok());
            ASSERT_TRUE((*out)->Close().ok());
        }

        auto ds = DataSource::parquet({p});
        ASSERT_TRUE(ds.ok()) << ds.status();
        EXPECT_TRUE((*ds)->is_local());
        EXPECT_EQ(names((*ds)->schema()), (std::vector<std::string>{"id", "name"}));
        EXPECT_EQ((*ds)->plume_src()->cardinality_total, 3u);

        duckdb::DuckDB db(nullptr);
        duckdb::Connection con(db);
        { auto st = (*ds)->materialize(con); ASSERT_TRUE(st.ok()) << st; }
        EXPECT_EQ(query_one(con, **ds, "max(id)"), "3");
        EXPECT_EQ(query_one(con, **ds, "count(name)"), "2");
    }

    TEST(LocalRelation, LoadsArrowTable) {
        arrow::Decimal128Builder dec(arrow::decimal128(10, 2));
        ASSERT_TRUE(dec.Append(arrow::Decimal128(1234)).ok()); // 12.34
        ASSERT_TRUE(dec.AppendNull().ok());
        std::shared_ptr<arrow::Array> dec_arr;
        ASSERT_TRUE(dec.Finish(&dec_arr).ok());

        auto table = arrow::Table::Make(
            arrow::schema({arrow::field("n", arrow::int32()), arrow::field("s", arrow::utf8()),
                           arrow::field("d", arrow::decimal128(10, 2))}),
            {make_array<arrow::Int32Builder, int32_t>({7, std::nullopt}), make_array<arrow::StringBuilder, std::string>(Strings{"x", "y"}), dec_arr});

        auto ds = DataSource::local_relation(table);
        ASSERT_TRUE(ds.ok()) << ds.status();
        EXPECT_EQ((*ds)->format(), Format::LocalRelation);
        EXPECT_EQ((*ds)->schema()[0].type, DataType::int32());
        EXPECT_EQ((*ds)->schema()[2].type, DataType::decimal(10, 2));

        duckdb::DuckDB db(nullptr);
        duckdb::Connection con(db);
        { auto st = (*ds)->materialize(con); ASSERT_TRUE(st.ok()) << st; }
        EXPECT_EQ(query_one(con, **ds, "count(*)"), "2");
        EXPECT_EQ(query_one(con, **ds, "max(n)"), "7");
        EXPECT_EQ(query_one(con, **ds, "max(d)"), "12.34");
    }
}
