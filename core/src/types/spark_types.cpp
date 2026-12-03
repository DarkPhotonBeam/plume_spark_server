#include "plume_spark/types/spark_types.hpp"

#include <limits>

#include <absl/strings/str_cat.h>

namespace plume_spark::types {
    namespace sc = ::spark::connect;

    absl::StatusOr<sc::DataType> to_proto(const DataType &t) {
        sc::DataType out;
        switch (t.id()) {
            case TypeId::Null: out.mutable_null(); break;
            case TypeId::Boolean: out.mutable_boolean(); break;
            case TypeId::Int8: out.mutable_byte(); break;
            case TypeId::Int16: out.mutable_short_(); break;
            case TypeId::Int32: out.mutable_integer(); break;
            case TypeId::Int64: out.mutable_long_(); break;
            case TypeId::Float32: out.mutable_float_(); break;
            case TypeId::Float64: out.mutable_double_(); break;
            case TypeId::Decimal: {
                auto *d = out.mutable_decimal();
                d->set_precision(t.get_precision());
                d->set_scale(t.get_scale());
                break;
            }
            case TypeId::String: out.mutable_string(); break;
            case TypeId::Binary: out.mutable_binary(); break;
            case TypeId::Date: out.mutable_date(); break;
            case TypeId::Timestamp: out.mutable_timestamp(); break;
            case TypeId::TimestampNtz: out.mutable_timestamp_ntz(); break;
            case TypeId::List: {
                auto element = to_proto(t.element_type());
                if (!element.ok()) return element.status();
                auto *a = out.mutable_array();
                *a->mutable_element_type() = *std::move(element);
                a->set_contains_null(true); // DataType doesn't expose ListInfo::contains_null
                break;
            }
            case TypeId::Struct:
            case TypeId::Map:
                return absl::UnimplementedError("struct and map types cannot be converted to Spark Connect types yet");
        }
        return out;
    }

    absl::StatusOr<sc::DataType> schema_to_proto(std::span<const ast::OutputColumn> cols) {
        sc::DataType out;
        auto *st = out.mutable_struct_();
        for (const auto &c : cols) {
            auto t = to_proto(c.type);
            if (!t.ok()) return t.status();
            auto *f = st->add_fields();
            f->set_name(c.name);
            *f->mutable_data_type() = *std::move(t);
            f->set_nullable(c.nullable);
        }
        return out;
    }

    std::string type_name(const DataType &t) {
        switch (t.id()) {
            case TypeId::Null: return "void";
            case TypeId::Boolean: return "boolean";
            case TypeId::Int8: return "byte";
            case TypeId::Int16: return "short";
            case TypeId::Int32: return "integer";
            case TypeId::Int64: return "long";
            case TypeId::Float32: return "float";
            case TypeId::Float64: return "double";
            case TypeId::Decimal: return absl::StrCat("decimal(", t.get_precision(), ",", t.get_scale(), ")");
            case TypeId::String: return "string";
            case TypeId::Binary: return "binary";
            case TypeId::Date: return "date";
            case TypeId::Timestamp: return "timestamp";
            case TypeId::TimestampNtz: return "timestamp_ntz";
            case TypeId::List: return "array";
            case TypeId::Struct: return "struct";
            case TypeId::Map: return "map";
        }
        return "unknown";
    }

    std::string simple_string(const DataType &t) {
        switch (t.id()) {
            case TypeId::Int8: return "tinyint";
            case TypeId::Int16: return "smallint";
            case TypeId::Int32: return "int";
            case TypeId::Int64: return "bigint";
            case TypeId::List: return absl::StrCat("array<", simple_string(t.element_type()), ">");
            default: return type_name(t);
        }
    }

    namespace {
        // One line per (nested) field, like Spark's StructField.buildFormattedString.
        void append_field(std::string &out, const std::string &prefix, const std::string &name, const DataType &t,
                          const std::string_view null_label, const bool nullable, const int depth, const int max_depth) {
            if (depth > max_depth) return;
            absl::StrAppend(&out, prefix, "-- ", name, ": ", type_name(t), " (", null_label, " = ",
                            nullable ? "true" : "false", ")\n");
            if (t.id() == TypeId::List) {
                append_field(out, absl::StrCat(prefix, "    |"), "element", t.element_type(), "containsNull", true,
                             depth + 1, max_depth);
            }
        }
    }

    std::string tree_string(std::span<const ast::OutputColumn> cols, const std::optional<int> level) {
        const int max_depth = level.has_value() && *level > 0 ? *level : std::numeric_limits<int>::max();
        std::string out = "root\n";
        for (const auto &c : cols) {
            append_field(out, " |", c.name, c.type, "nullable", c.nullable, 1, max_depth);
        }
        return out;
    }

}
