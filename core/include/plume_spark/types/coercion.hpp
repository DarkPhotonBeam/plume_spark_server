#pragma once
#include <optional>
#include <span>

#include "plume_spark/types/data_type.hpp"

namespace plume_spark::types {

    // The type two values are implicitly cast to when they meet in one expression (a comparison, coalesce,
    // the keys of a USING join), following Spark's findWiderTypeForTwo:
    //   - equal types stay as they are; NULL fits any type
    //   - integers and floats widen along int8 < int16 < int32 < int64 < float32 < float64
    //   - decimals widen to hold both ranges and both scales (at most precision 38);
    //     an integer is treated as the decimal that holds it, a float/double turns the result into float64
    //   - date with a timestamp becomes that timestamp; timestamp with timestamp_ntz becomes timestamp
    // Returns nullopt when there is no implicit common type (e.g. string vs. int).
    std::optional<DataType> wider_type(const DataType &a, const DataType &b);

    // The decimal that holds every value of an integral type (Spark's DecimalType.forType):
    // int8 -> decimal(3,0), int16 -> decimal(5,0), int32 -> decimal(10,0), int64 -> decimal(20,0).
    DataType decimal_for(TypeId id);

    // The wider type of all of them, folding from the left; nullopt if `types` is empty or any pair fails.
    std::optional<DataType> wider_type(std::span<const DataType> types);

}
