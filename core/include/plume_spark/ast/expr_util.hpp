#pragma once
#include <map>
#include <vector>

#include "plume_spark/ast/expression.hpp"

namespace plume_spark::ast {

    // flattens nested ANDs into their leaves
    void collect_conjuncts(const Expression &e, std::vector<const Expression *> &out);

    // like collect_conjuncts, but takes ownership of the leaves
    void split_conjuncts(ExprPtr e, std::vector<ExprPtr> &out);

    // every ColumnId referenced by `e` (with duplicates)
    void collect_refs(const Expression &e, std::vector<ColumnId> &out);

    ExprPtr clone(const Expression &e);

    // structural equality: same nodes, operators, column ids, literal values and types
    bool equal(const Expression &a, const Expression &b);

    // AND of the conjuncts, left-deep; null if there are none
    ExprPtr make_and(std::vector<ExprPtr> conjuncts);

    // replaces each Reference whose id is in `defs` by a copy of its definition
    void substitute_refs(Expression &e, const std::map<ColumnId, const Expression *> &defs);
}
