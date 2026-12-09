#pragma once
#include <arrow/type.h>
#include <map>
#include <optional>
#include <string_view>
#include <memory>
#include <string>
#include <vector>
#include <absl/status/statusor.h>
#include "plume/catalog/catalog.hpp"
#include "plume_spark/types/data_type.hpp"

namespace arrow { class Table; }
namespace duckdb { class Connection; }

namespace plume_spark::catalog {
    // Threads plume's resolver fetches file metadata (footers, sizes) with; plume's CompileQuery default.
    inline constexpr size_t kDefaultFetcherThreads = 10;
    // The format the data is stored in. Where it lives (remote URLs vs. server-local files/inline data)
    // is told by DataSource::is_local().
    enum class Format { Parquet, Csv, LocalRelation };
    using Schema = std::vector<types::Field>;

    absl::StatusOr<Schema> schema_from_arrow(const arrow::Schema &schema);

    // Spark's CSV reader options that plume supports.
    struct CsvOptions {
        bool header = false;       // Spark default: no header row, columns are named _c0, _c1, ...
        bool infer_schema = false; // Spark default: every column is a string
        char delimiter = ',';

        // Parses Spark's (case-insensitive) options; unsupported ones are rejected.
        static absl::StatusOr<CsvOptions> from_spark(const std::map<std::string, std::string> &options);
    };

    // true for URLs plume's HTTP stage can fetch; everything else is a server-local path
    bool is_remote_path(const std::string &path);

    // A fresh, process-wide unique name for a plume source. A LOCAL_TABLE source is looked up by name
    // in the DuckDB connection, so names must not collide.
    std::string unique_source_name(std::string_view prefix);

    // Converts a plume column type to the Spark type it reads as.
    absl::StatusOr<types::DataType> data_type_from_plume(const plume::ColumnType &t);
    absl::StatusOr<Schema> schema_from_plume(const plume::Schema &schema);

    // The data behind a LOCAL_TABLE source; loaded into a DuckDB table when a query runs.
    struct LocalPayload {
        std::shared_ptr<arrow::Table> table; // LocalRelation: decoded up front
        std::vector<std::string> paths;      // local files: read when the query runs
        CsvOptions csv;                      // for Format::Csv files
    };

    class DataSource {
        struct Key { explicit Key() = default; };
    public:
        DataSource(Key, Format f, Schema s, std::shared_ptr<plume::catalog::DataSource> p, std::optional<LocalPayload> local = {})
            : format_(f), schema_(std::move(s)), plume_src_(std::move(p)), local_(std::move(local)) {}

        static absl::StatusOr<std::shared_ptr<const DataSource>> parquet(std::vector<std::string> paths,
                                                                         size_t fetcher_threads = kDefaultFetcherThreads);
        static absl::StatusOr<std::shared_ptr<const DataSource>> csv(std::vector<std::string> paths, const CsvOptions &options,
                                                                     size_t fetcher_threads = kDefaultFetcherThreads);
        // Spark Connect LocalRelation: data sent inline by the client
        static absl::StatusOr<std::shared_ptr<const DataSource>> local_relation(std::shared_ptr<arrow::Table> table);

        [[nodiscard]] Format format() const { return format_; }
        [[nodiscard]] const Schema &schema() const { return schema_; }
        [[nodiscard]] bool is_local() const { return local_.has_value(); }

        [[nodiscard]] const std::shared_ptr<plume::catalog::DataSource> &plume_src() const { return plume_src_; }

        // For a local source: creates the DuckDB table plume's LOCAL_TABLE source reads (named like the plume source).
        absl::Status materialize(duckdb::Connection &con) const;

    private:
        // Wraps a resolved source over local files as a LOCAL_TABLE source with the same plume schema and cardinality.
        // `schema` is the Spark schema to report, derived from the plume schema when not given.
        static absl::StatusOr<std::shared_ptr<const DataSource>> local_files(Format format, const plume::catalog::DataSource &resolved,
                                                                             std::vector<std::string> paths, std::optional<Schema> schema,
                                                                             CsvOptions csv = {});

        Format format_;
        Schema schema_;
        std::shared_ptr<plume::catalog::DataSource> plume_src_;
        std::optional<LocalPayload> local_;
    };

    // Resolves a plume source (schema, sizes, cardinalities) through plume's resolver; works for both
    // remote URLs and local paths.
    absl::Status resolve_plume_source(plume::catalog::DataSource &src, size_t threads = kDefaultFetcherThreads);

    // Whether the read's paths are server-local (vs. remote URLs); mixing both in one read is rejected.
    // Normalizes local paths in place: strips a file:// prefix and expands a leading ~/ against $HOME.
    absl::StatusOr<bool> paths_are_local(std::vector<std::string> &paths);

    // Creates the DuckDB table `name` with the given plume schema and fills it from an Arrow table.
    absl::Status load_arrow_table(duckdb::Connection &con, const std::string &name, const arrow::Table &table,
                                  const plume::Schema &schema);

    inline std::string_view format_as(const Format f) {
        switch (f) {
            case Format::Parquet:
                return "Parquet";
            case Format::Csv:
                return "Csv";
            case Format::LocalRelation:
                return "LocalRelation";
            default:
                break;
        }
        return "Unknown";
    }
}
