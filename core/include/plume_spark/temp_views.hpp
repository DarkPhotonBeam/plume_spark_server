#pragma once
#include <functional>
#include <map>
#include <memory>
#include <string>

#include "spark/connect/relations.pb.h"

namespace plume_spark {
    struct TempView;
    // A session's temporary views by name (lower case: names are case-insensitive, like Spark's default). Immutable
    // once shared: creating or dropping a view makes a new map, so a snapshot stays valid without a lock.
    using TempViews = std::map<std::string, TempView, std::less<>>;

    // A temporary view (DataFrame.createOrReplaceTempView): its unresolved plan, resolved wherever it is used, and
    // the views as they were when it was created, which names in the plan refer to. Like in Spark, a view keeps
    // the definitions it was created with: replacing `v` by a DataFrame read from `v` reads the old `v`.
    struct TempView {
        ::spark::connect::Relation plan;
        std::shared_ptr<const TempViews> scope;
    };
}
