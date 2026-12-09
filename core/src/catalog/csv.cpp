#include "plume_spark/catalog/data_source.hpp"

#include <absl/strings/str_cat.h>
#include <plume/catalog/csv.hpp>

namespace plume_spark::catalog {
    namespace pc = plume::catalog;

    absl::StatusOr<std::shared_ptr<const DataSource>> DataSource::csv(std::vector<std::string> paths, const CsvOptions &options,
                                                                  const size_t fetcher_threads) {
        auto local = paths_are_local(paths);
        if (!local.ok()) return local.status();

        if (!*local && !options.header) {
            // plume's csv_stage always skips the first line of a region (the header, or the tail of a
            // record cut off by the previous region), so without a header the first row would be lost
            return absl::UnimplementedError(
                "reading remote CSV without a header row is not supported yet; use .option(\"header\", \"true\")");
        }

        plume::csv::CSVOptions plume_opts;
        plume_opts.delimiter = static_cast<uint8_t>(options.delimiter);
        plume_opts.has_header = options.header;

        auto src = std::static_pointer_cast<pc::RemoteCSVDataSource>(
            pc::CreateRemoteCSVSource(unique_source_name("csv"), paths, plume_opts));
        if (auto st = resolve_plume_source(*src, fetcher_threads); !st.ok()) return st;

        // Turn plume's sniffed schema into the one Spark would report. Resolve() skips sources whose schema
        // is already set, so the schema can only be adjusted after resolving (keeping file sizes and cardinality).
        plume::Schema schema = *src->schema;
        for (size_t i = 0; i < schema.columns.size(); ++i) {
            auto &c = schema.columns[i];
            if (!options.header) c.name = absl::StrCat("_c", i);
            // without inferSchema Spark reads every column as a string; with it, plume's sniffed
            // INT64/DOUBLE/BOOLEAN/VARCHAR stand in for Spark's inference (which would pick int for small integers)
            if (!options.infer_schema) c.type = plume::ColumnType{plume::TypeId::VARCHAR, 0, 0};
            c.nullable = true;
        }
        src->schema = std::move(schema);

        if (*local) {
            return local_files(Format::Csv, *src, std::move(paths), std::nullopt, options);
        }

        auto spark_schema = schema_from_plume(*src->schema);
        if (!spark_schema.ok()) return spark_schema.status();
        return std::make_shared<const DataSource>(Key{}, Format::Csv, *std::move(spark_schema), std::move(src));
    }
}
