#pragma once
#include <absl/status/statusor.h>
#include <plume/expression/expression.hpp>

#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume_spark/ast/expression.hpp"
#include "plume_spark/ast/relation.hpp"

namespace plume_spark::parser {

    absl::StatusOr<plume::ColumnType> translate_col_type(const types::DataType &t);

    absl::StatusOr<plume::expr::ExprNode> translate_expr(const ast::Expression &expr, const std::map<ast::ColumnId, uint32_t> &pos);

    absl::StatusOr<plume::exec::AggregateSpec> translate_aggregate(const ast::AggCall &agg, const std::map<ast::ColumnId, uint32_t> &pos);

    absl::StatusOr<plume::exec::JoinKind> translate_join_type(ast::JoinType type);

}
