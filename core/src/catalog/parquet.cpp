#include "plume_spark/catalog/parquet.hpp"
#include <cstdio>
#include <memory>
#include <string>
#include <vector>

#include <absl/status/status.h>
#include <absl/strings/str_cat.h>
#include <arrow/type.h>
#include <parquet/arrow/schema.h>
#include <parquet/exception.h>
#include <parquet/metadata.h>

#include <plume/catalog/remote_resolver.hpp>
#include "plume_spark/types/data_type.hpp"
#include "plume_spark/catalog/data_source.hpp"

namespace plume_spark::catalog {
    namespace pc = plume::catalog;

    namespace {
        absl::StatusOr<std::shared_ptr<pc::RemoteParquetDataSource> >
    resolve_with_plume(std::string name, std::vector<std::string> urls, size_t threads = 8) {
            pc::RemoteResolver resolver(pc::AutoFetcher(), threads);
            auto src = std::static_pointer_cast<pc::RemoteParquetDataSource>(
                pc::CreateRemoteParquetSource(std::move(name), std::move(urls)));

            if (auto r = src->Resolve(resolver); r.is_error())
                return absl::InvalidArgumentError(r.error_msg());
            if (auto r = resolver.Execute(); r.is_error())
                return absl::InvalidArgumentError(r.error_msg());
            return src;
        }

        // check_codecs: plume's parquet stage only decodes uncompressed and snappy pages (local files are read
        // through Arrow, which decodes all of them)
        absl::StatusOr<std::shared_ptr<arrow::Schema> > arrow_schema_from_footer(const std::vector<uint8_t> &bytes,
                                                                                const bool check_codecs = true) {
            if (bytes.size() < 8) return absl::InvalidArgumentError("footer too short");
            std::shared_ptr<parquet::FileMetaData> md;
            try {
                md = parquet::FileMetaData::Make(bytes.data(), static_cast<int64_t>(bytes.size() - 8));
                for (int g = 0; check_codecs && g < md->num_row_groups(); ++g) {
                    auto rg = md->RowGroup(g);
                    for (int c = 0; c < rg->num_columns(); ++c) {
                        auto codec = rg->ColumnChunk(c)->compression();
                        if (codec != parquet::Compression::UNCOMPRESSED && codec != parquet::Compression::SNAPPY)
                            return absl::UnimplementedError(absl::StrCat(
                                "parquet codec ", arrow::util::Codec::GetCodecAsString(codec), " is not supported by plume"));
                    }
                }
            } catch (const parquet::ParquetException &e) {
                // the low-level parquet:: API throws
                return absl::InvalidArgumentError(e.what());
            }
            std::shared_ptr<arrow::Schema> schema;
            auto st = parquet::arrow::FromParquetSchema(md->schema(), parquet::default_arrow_reader_properties(),
                                                        md->key_value_metadata(), &schema); // 6
            if (!st.ok()) return absl::InvalidArgumentError(st.ToString());
            return schema;
        }
    }

    absl::StatusOr<types::DataType> to_ast_type(const arrow::DataType &t) {
        switch (t.id()) {
            case arrow::Type::DICTIONARY: // pyarrow-written strings: use the value type
                return to_ast_type(*dynamic_cast<const arrow::DictionaryType &>(t).value_type());
            case arrow::Type::NA: return types::DataType::null();
            case arrow::Type::BOOL: return types::DataType::boolean();
            case arrow::Type::INT8: return types::DataType::int8();
            case arrow::Type::INT32: return types::DataType::int32();
            case arrow::Type::INT64: return types::DataType::int64();
            case arrow::Type::FLOAT: return types::DataType::float32();
            case arrow::Type::DOUBLE: return types::DataType::float64();
            case arrow::Type::STRING:
            case arrow::Type::LARGE_STRING: return types::DataType::string();
            case arrow::Type::DECIMAL128: {
                const auto &d = static_cast<const arrow::Decimal128Type &>(t);
                return types::DataType::decimal(static_cast<uint8_t>(d.precision()), static_cast<uint8_t>(d.scale()));
            }
            case arrow::Type::TIMESTAMP: return types::DataType::int64(); // todo: replace with actual timestamp type
            // TIMESTAMP: tz set -> Spark TimestampType, no tz -> TimestampNTZType (needs DataType factories)
            default:
                return absl::UnimplementedError(absl::StrCat("unsupported column type ", t.ToString()));
        }
    }

    absl::StatusOr<ResolvedParquet> resolve_parquet(std::string name, std::vector<std::string> urls) {
        auto src = resolve_with_plume(std::move(name), std::move(urls));
        if (!src.ok()) return src.status();

        auto schema = arrow_schema_from_footer((*src)->footer_bytes.at(0));
        if (!schema.ok()) return schema.status();

        return ResolvedParquet{*std::move(src), *std::move(schema)};
    }

    absl::StatusOr<std::shared_ptr<const DataSource>> DataSource::parquet(std::vector<std::string> paths,
                                                                      const size_t fetcher_threads) {
        auto local = paths_are_local(paths);
        if (!local.ok()) return local.status();

        auto src = std::static_pointer_cast<pc::RemoteParquetDataSource>(
            pc::CreateRemoteParquetSource(unique_source_name("pq"), paths));
        if (auto st = resolve_plume_source(*src, fetcher_threads); !st.ok()) return st;

        auto arr_schema = arrow_schema_from_footer(src->footer_bytes.at(0), /*check_codecs=*/!*local);
        if (!arr_schema.ok()) return arr_schema.status();

        auto schema = schema_from_arrow(**arr_schema);
        if (!schema.ok()) return schema.status();

        if (*local) {
            return local_files(Format::Parquet, *src, std::move(paths), *std::move(schema));
        }

        return std::make_shared<const DataSource>(Key{}, Format::Parquet, *std::move(schema), std::move(src));
    }
}
