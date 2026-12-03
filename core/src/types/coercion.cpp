#include "plume_spark/types/coercion.hpp"

#include <algorithm>

namespace plume_spark::types {
    namespace {
        constexpr uint8_t kMaxDecimalPrecision = 38;

        // position in Spark's numericPrecedence; -1 for non-numeric types and decimals
        int numeric_rank(const TypeId id) {
            switch (id) {
                case TypeId::Int8: return 0;
                case TypeId::Int16: return 1;
                case TypeId::Int32: return 2;
                case TypeId::Int64: return 3;
                case TypeId::Float32: return 4;
                case TypeId::Float64: return 5;
                default: return -1;
            }
        }

        bool is_integral(const TypeId id) {
            return id == TypeId::Int8 || id == TypeId::Int16 || id == TypeId::Int32 || id == TypeId::Int64;
        }

        bool is_floating(const TypeId id) {
            return id == TypeId::Float32 || id == TypeId::Float64;
        }

        // the decimal that holds every value of an integral type (Spark's DecimalType.forType)
        DataType decimal_for(const TypeId id) {
            switch (id) {
                case TypeId::Int8: return DataType::decimal(3, 0);
                case TypeId::Int16: return DataType::decimal(5, 0);
                case TypeId::Int32: return DataType::decimal(10, 0);
                default: return DataType::decimal(20, 0); // Int64
            }
        }

        // Spark's DecimalPrecision.widerDecimalType, bounded to precision 38
        DataType wider_decimal(const DataType &a, const DataType &b) {
            const int scale = std::max(a.get_scale(), b.get_scale());
            const int range = std::max(a.get_precision() - a.get_scale(), b.get_precision() - b.get_scale());
            const int precision = std::min(range + scale, static_cast<int>(kMaxDecimalPrecision));
            return DataType::decimal(static_cast<uint8_t>(precision), static_cast<uint8_t>(std::min(scale, precision)));
        }

        bool is_datetime(const TypeId id) {
            return id == TypeId::Date || id == TypeId::Timestamp || id == TypeId::TimestampNtz;
        }
    }

    std::optional<DataType> wider_type(const DataType &a, const DataType &b) {
        if (a == b) return a;
        const TypeId ia = a.id(), ib = b.id();
        if (ia == TypeId::Null) return b;
        if (ib == TypeId::Null) return a;

        // integers and floats
        if (const int ra = numeric_rank(ia), rb = numeric_rank(ib); ra >= 0 && rb >= 0) {
            return ra >= rb ? a : b;
        }

        // decimals
        if (ia == TypeId::Decimal || ib == TypeId::Decimal) {
            const DataType &dec = ia == TypeId::Decimal ? a : b;
            const DataType &other = ia == TypeId::Decimal ? b : a;
            if (other.id() == TypeId::Decimal) return wider_decimal(dec, other);
            if (is_integral(other.id())) return wider_decimal(dec, decimal_for(other.id()));
            if (is_floating(other.id())) return DataType::float64();
            return std::nullopt;
        }

        // dates and timestamps
        if (is_datetime(ia) && is_datetime(ib)) {
            if (ia == TypeId::Timestamp || ib == TypeId::Timestamp) return DataType::timestamp();
            return DataType::timestamp_ntz(); // date with timestamp_ntz
        }

        return std::nullopt;
    }

    std::optional<DataType> wider_type(const std::span<const DataType> types) {
        if (types.empty()) return std::nullopt;
        std::optional<DataType> acc = types.front();
        for (const auto &t : types.subspan(1)) {
            acc = wider_type(*acc, t);
            if (!acc) return std::nullopt;
        }
        return acc;
    }

}
