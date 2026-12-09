#pragma once
#include <absl/status/statusor.h>

#include "plume_spark/ast/relation.hpp"

// Logical rewrites of the resolved AST, run between AstBuilder and PlumeBuilder. Each rule consumes the
// tree and returns the rewritten one; the output columns of the root never change.
namespace plume_spark::optimizer {

    struct Options {
        bool filter_pushdown = true;
        bool projection_pushdown = true;
    };

    absl::StatusOr<ast::RelPtr> optimize(ast::RelPtr root, const Options &opts = {});

    // Moves Filter conjuncts as far down as is valid (through Project, Sort, SubqueryAlias, Aggregate keys and
    // into join inputs/conditions) and copies the ones that end directly above a remote Read into
    // Read::pushed_filter.
    absl::StatusOr<ast::RelPtr> push_down_filters(ast::RelPtr root);

    // Drops Project columns nobody above uses and narrows each Read::output to the columns needed.
    absl::StatusOr<ast::RelPtr> prune_columns(ast::RelPtr root);
}
