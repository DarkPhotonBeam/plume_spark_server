#pragma once
#include <optional>
#include <span>
#include <string>

#include <absl/status/statusor.h>

#include "plume_spark/ast/common.hpp"
#include "plume_spark/types/data_type.hpp"
#include "spark/connect/types.pb.h"

namespace plume_spark::types {

    // Spark Connect's representation of a type. Struct and Map are not supported yet.
    absl::StatusOr<::spark::connect::DataType> to_proto(const DataType &t);

    // A struct with one field per column (name, type, nullability): the schema of a DataFrame.
    absl::StatusOr<::spark::connect::DataType> schema_to_proto(std::span<const ast::OutputColumn> cols);

    // Spark's DataType.typeName: "integer", "long", "decimal(10,2)", "array", ... (used by printSchema).
    std::string type_name(const DataType &t);

    // Spark's DataType.simpleString: "int", "bigint", "decimal(10,2)", "array<int>", ... (used in plans).
    std::string simple_string(const DataType &t);

    // Spark's printSchema() output. `level` limits the nesting depth; nullopt or <= 0 means unlimited.
    //   root
    //    |-- customer_id: integer (nullable = true)
    std::string tree_string(std::span<const ast::OutputColumn> cols, std::optional<int> level);

}
