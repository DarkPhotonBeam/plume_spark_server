#pragma once
#include <memory>
#include <variant>
#include <string>
#include <vector>

#include "plume_spark/ast/common.hpp"
#include "plume_spark/ast/expression.hpp"
#include "plume_spark/catalog/data_source.hpp"

namespace plume_spark::ast {

    struct NamedExpr {
        ColumnId id;
        std::string name;
        ExprPtr expr;
    };

    struct Relation;
    using RelPtr = std::unique_ptr<Relation>;

    struct Read {
        std::shared_ptr<const catalog::DataSource> data_source;
        std::vector<OutputColumn> output;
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

    enum class JoinType { LeftOuter, /* ... */ };

    struct Join {
        RelPtr left;
        RelPtr right;
        JoinType type;
        ExprPtr condition;
    };

    enum class SortDir { Asc, Desc };
    enum class NullOrder { First, Last };

    struct SortKey {
        ExprPtr expr;
        SortDir dir;
        NullOrder nulls;
    };

    // todo: null ordering per Sort or key?
    struct Sort {
        RelPtr input;
        std::vector<SortKey> keys;
    };

    struct Limit {
        RelPtr input;
        uint64_t limit;
    };

    struct Relation {
        std::variant<Read, Filter, Project, Aggregate, Join, Sort, Limit> node;
    };



    std::vector<OutputColumn> output_of(const Relation &r);
}
