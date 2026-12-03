#include "plume_spark/catalog/data_source.hpp"

#include <atomic>
#include <cstdlib>

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <arrow/table.h>

#include <plume/catalog/data_fetcher.hpp>
#include <plume/catalog/local.hpp>
#include <plume/catalog/remote_resolver.hpp>

#include "plume_spark/parser/translations.hpp"

namespace plume_spark::catalog {
    namespace pc = plume::catalog;

    absl::StatusOr<Schema> schema_from_arrow(const arrow::Schema &schema) {
        Schema out;
        for (auto &f : schema.fields()) {
            auto t = types::DataType::from_arrow(*f->type());
            if (!t.ok()) return t.status();
            out.push_back(types::Field{
                .name = f->name(),
                .type = *t,
                .nullable = f->nullable(),
            });
        }
        return out;
    }

    absl::StatusOr<CsvOptions> CsvOptions::from_spark(const std::map<std::string, std::string> &options) {
        auto parse_bool = [](const std::string &key, const std::string &v) -> absl::StatusOr<bool> {
            if (absl::EqualsIgnoreCase(v, "true")) return true;
            if (absl::EqualsIgnoreCase(v, "false")) return false;
            return absl::InvalidArgumentError(absl::StrCat("CSV option '", key, "' expects true or false, got '", v, "'"));
        };

        CsvOptions out;
        for (const auto &[key, value] : options) {
            const std::string k = absl::AsciiStrToLower(key);
            if (k == "header") {
                auto b = parse_bool(key, value);
                if (!b.ok()) return b.status();
                out.header = *b;
            } else if (k == "inferschema") {
                auto b = parse_bool(key, value);
                if (!b.ok()) return b.status();
                out.infer_schema = *b;
            } else if (k == "sep" || k == "delimiter") {
                if (value.size() != 1) {
                    return absl::UnimplementedError(absl::StrCat("CSV option '", key, "' must be a single character, got '", value, "'"));
                }
                out.delimiter = value[0];
            } else if (k == "path") {
                // pyspark also passes the path as an option in some versions; the paths field is authoritative
            } else {
                return absl::UnimplementedError(absl::StrCat("CSV option '", key, "' is not supported"));
            }
        }
        return out;
    }

    bool is_remote_path(const std::string &path) {
        return absl::StartsWithIgnoreCase(path, "http://") || absl::StartsWithIgnoreCase(path, "https://");
    }

    absl::StatusOr<bool> paths_are_local(std::vector<std::string> &paths) {
        if (paths.empty()) return absl::InvalidArgumentError("a file data source needs at least one path");
        size_t remote = 0;
        for (const auto &p : paths) remote += is_remote_path(p) ? 1 : 0;
        if (remote != 0 && remote != paths.size()) {
            return absl::InvalidArgumentError(absl::StrCat("cannot read remote URLs and local paths together: ", absl::StrJoin(paths, ", ")));
        }
        if (remote != 0) return false;

        for (auto &p : paths) {
            if (absl::StartsWithIgnoreCase(p, "file://")) p = p.substr(7);
            if (p == "~" || p.starts_with("~/")) {
                if (const char *home = std::getenv("HOME")) p = absl::StrCat(home, p.substr(1));
            }
            if (p.find("://") != std::string::npos) {
                return absl::UnimplementedError(absl::StrCat("unsupported URL scheme in '", p, "' (expected http(s):// or a local path)"));
            }
        }
        return true;
    }

    std::string unique_source_name(const std::string_view prefix) {
        static std::atomic<uint64_t> next{0};
        return absl::StrCat(prefix, "_", next.fetch_add(1, std::memory_order_relaxed));
    }

    absl::StatusOr<types::DataType> data_type_from_plume(const plume::ColumnType &t) {
        using plume::TypeId;
        switch (t.id) {
            case TypeId::BOOLEAN: return types::DataType::boolean();
            case TypeId::INT8: return types::DataType::int8();
            case TypeId::INT16: return types::DataType::int16();
            case TypeId::INT32: return types::DataType::int32();
            case TypeId::INT64: return types::DataType::int64();
            case TypeId::FLOAT: return types::DataType::float32();
            case TypeId::DOUBLE: return types::DataType::float64();
            case TypeId::VARCHAR: return types::DataType::string();
            case TypeId::DECIMAL: return types::DataType::decimal(t.decimal_width, t.decimal_scale);
            case TypeId::DATE: return types::DataType::date();
            case TypeId::TIME:
            case TypeId::HUGEINT:
                break;
        }
        return absl::UnimplementedError(absl::StrCat("no Spark type for plume type ", static_cast<int>(t.id)));
    }

    absl::StatusOr<Schema> schema_from_plume(const plume::Schema &schema) {
        Schema out;
        for (const auto &c : schema.columns) {
            auto t = data_type_from_plume(c.type);
            if (!t.ok()) return t.status();
            out.push_back(types::Field{.name = c.name, .type = *t, .nullable = c.nullable});
        }
        return out;
    }

    absl::Status resolve_plume_source(pc::DataSource &src, const size_t threads) {
        pc::RemoteResolver resolver(pc::AutoFetcher(), threads);
        if (auto r = src.Resolve(resolver); r.is_error()) return absl::InvalidArgumentError(r.error_msg());
        if (auto r = resolver.Execute(); r.is_error()) return absl::InvalidArgumentError(r.error_msg());
        if (!src.schema.has_value()) {
            return absl::InternalError(absl::StrCat("resolving '", absl::StrJoin(src.paths, ", "), "' produced no schema"));
        }
        return absl::OkStatus();
    }

    absl::StatusOr<std::shared_ptr<const DataSource>> DataSource::local_files(const Format format, const pc::DataSource &resolved,
                                                                              std::vector<std::string> paths, std::optional<Schema> spark_schema,
                                                                              CsvOptions csv) {
        if (!resolved.schema.has_value()) return absl::InternalError("local file source has no resolved schema");
        absl::StatusOr<Schema> schema = spark_schema ? *std::move(spark_schema) : schema_from_plume(*resolved.schema);
        if (!schema.ok()) return schema.status();

        auto table = pc::CreateTableSource(unique_source_name("local"), *resolved.schema);
        table->paths = paths;
        table->cardinalities = resolved.cardinalities;
        table->cardinality_total = resolved.cardinality_total;

        LocalPayload payload{.table = nullptr, .paths = std::move(paths), .csv = csv};
        return std::make_shared<const DataSource>(Key{}, format, *std::move(schema), std::move(table), std::move(payload));
    }

    absl::StatusOr<std::shared_ptr<const DataSource>> DataSource::local_relation(std::shared_ptr<arrow::Table> table) {
        if (!table) return absl::InvalidArgumentError("LocalRelation without data");
        auto schema = schema_from_arrow(*table->schema());
        if (!schema.ok()) return schema.status();

        plume::Schema plume_schema;
        for (const auto &f : *schema) {
            auto t = parser::translate_col_type(f.type);
            if (!t.ok()) return t.status();
            plume_schema.columns.push_back(plume::Column{.name = f.name, .type = *t, .nullable = f.nullable});
        }

        auto src = pc::CreateTableSource(unique_source_name("local"), std::move(plume_schema));
        src->cardinality_total = static_cast<uint64_t>(table->num_rows());

        LocalPayload payload{.table = std::move(table)};
        return std::make_shared<const DataSource>(Key{}, Format::LocalRelation, *std::move(schema), std::move(src), std::move(payload));
    }
}
