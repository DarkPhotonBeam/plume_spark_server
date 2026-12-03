#pragma once

#include <string>

#include "plume_spark/ast/relation.hpp"
#include "plume_spark/ast/expression.hpp"

namespace plume_spark::ast {

    // The resolved plan as a tree, one node per line, with Spark's `name#id` column naming
    // (shown as the "Analyzed Logical Plan" of EXTENDED explain):
    //
    //   Join LeftOuter, (customer_id#0 = customer_id#9)
    //   ├─ Relation parquet [customer_id#0, name#1]
    //   └─ Filter (amount#11 > cast(100 as double))
    //      └─ Relation parquet [customer_id#9, amount#11]
    std::string format_relation(const Relation &rel);

}
