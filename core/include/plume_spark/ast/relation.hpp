#pragma once
#include <memory>
#include <variant>
#include <string>
#include <vector>
#include <absl/functional/function_ref.h>
#include <optional>

#include "plume_spark/ast/common.hpp"
#include "plume_spark/ast/expression.hpp"
#include "plume_spark/catalog/data_source.hpp"

namespace plume_spark::ast {

    struct NamedExpr {
        ColumnId id;
        std::string name;
        ExprPtr expr;
        std::string qualifier;
    };

    struct Relation;
    using RelPtr = std::unique_ptr<Relation>;

    struct Read {
        std::shared_ptr<const catalog::DataSource> data_source;
        std::vector<OutputColumn> output; // the scanned columns: all of the source's, or a subset after pruning

        // a copy of the predicates of the Filter directly above, for row group pruning (set by the optimizer);
        // only a hint, the Filter stays in place. null -> none
        ExprPtr pushed_filter = nullptr;
    };

    struct Filter {
        RelPtr input;
        ExprPtr condition;
    };

    struct Project {
        RelPtr input;
        std::vector<NamedExpr> columns;
    };

    enum class AggFunc { CountStar, Count, Sum, Min, Max, Avg };

    struct AggCall {
        ColumnId id;
        std::string name;
        AggFunc func;
        std::vector<ExprPtr> args;
        bool distinct;
        types::DataType type;
        bool nullable;
    };

    struct Aggregate {
        RelPtr input;
        std::vector<NamedExpr> keys;
        std::vector<AggCall> aggs;
    };

    enum class JoinType { Inner, LeftOuter, RightOuter, FullOuter, LeftSemi, LeftAnti, Cross };

    struct Join {
        RelPtr left;
        RelPtr right;
        JoinType type;
        ExprPtr condition; // null -> no condition
    };

    enum class SortDir { Asc, Desc };
    enum class NullOrder { First, Last };

    struct SortKey {
        ExprPtr expr;
        SortDir dir;
        NullOrder nulls;
    };

    struct Sort {
        RelPtr input;
        std::vector<SortKey> keys;
    };

    // skips `offset` rows, then keeps at most `limit` rows (null -> all remaining)
    struct Limit {
        RelPtr input;
        std::optional<uint64_t> limit;
        uint64_t offset = 0;
    };

    struct SubqueryAlias {
        RelPtr input;
        std::string alias;
    };

    struct Relation {
        std::optional<int64_t> plan_id;
        std::variant<Read, Filter, Project, Aggregate, Join, Sort, Limit, SubqueryAlias> node;
    };

    void for_each_child(const Relation &r, absl::FunctionRef<void(const Relation &)> f);

    std::vector<OutputColumn> output_of(const Relation &r);
}
