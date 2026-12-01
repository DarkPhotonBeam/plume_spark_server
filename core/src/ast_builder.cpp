#include "plume_spark/ast_builder.hpp"
#include <spdlog/spdlog.h>
#include <plume/catalog/parquet.hpp>

#include "plume_spark/catalog/parquet.hpp"
#include "plume_spark/ast/expression.hpp"
#include "plume_spark/ast/relation.hpp"

namespace plume_spark {
    namespace sc = ::spark::connect;
    using namespace ast;

    static std::string expr_case_name(const sc::Expression &e) {
        const auto *field = sc::Expression::descriptor()->FindFieldByNumber(e.expr_type_case());
        if (!field) return "EXPR_TYPE_NOT_SET";
        return std::string(field->name());
    }

    static std::string rel_case_name(const sc::Relation &r) {
        const auto *field = sc::Relation::descriptor()->FindFieldByNumber(r.rel_type_case());
        if (!field) return "REL_TYPE_NOT_SET";
        return std::string(field->name());
    }

    static std::string lit_case_name(const sc::Expression_Literal &l) {
        const auto *field = sc::Expression_Literal::descriptor()->FindFieldByNumber(l.literal_type_case());
        if (!field) return "LITERAL_TYPE_NOT_SET";
        return std::string(field->name());
    }

    absl::StatusOr<ExprPtr> AstBuilder::build_lit(const sc::Expression_Literal &lit) {
        switch (lit.literal_type_case()) {
            case spark::connect::Expression_Literal::kNull:
                break;
            case spark::connect::Expression_Literal::kBinary:
                break;
            case spark::connect::Expression_Literal::kBoolean:
                break;
            case spark::connect::Expression_Literal::kByte:
                break;
            case spark::connect::Expression_Literal::kShort:
                break;
            case spark::connect::Expression_Literal::kInteger:
                return lit_i32(lit.integer());
            case spark::connect::Expression_Literal::kLong:
                return lit_i64(lit.long_());
            case spark::connect::Expression_Literal::kFloat:
                break;
            case spark::connect::Expression_Literal::kDouble:
                return lit_f64(lit.double_());
            case spark::connect::Expression_Literal::kDecimal:
                break;
            case spark::connect::Expression_Literal::kString:
                return lit_string(lit.string());
            case spark::connect::Expression_Literal::kDate:
                break;
            case spark::connect::Expression_Literal::kTimestamp:
                break;
            case spark::connect::Expression_Literal::kTimestampNtz:
                break;
            case spark::connect::Expression_Literal::kCalendarInterval:
                break;
            case spark::connect::Expression_Literal::kYearMonthInterval:
                break;
            case spark::connect::Expression_Literal::kDayTimeInterval:
                break;
            case spark::connect::Expression_Literal::kArray:
                break;
            case spark::connect::Expression_Literal::kMap:
                break;
            case spark::connect::Expression_Literal::kStruct:
                break;
            case spark::connect::Expression_Literal::kSpecializedArray:
                break;
            case spark::connect::Expression_Literal::kTime:
                break;
            case spark::connect::Expression_Literal::kTimestampNtzNanos:
                break;
            case spark::connect::Expression_Literal::kTimestampLtzNanos:
                break;
            case spark::connect::Expression_Literal::LITERAL_TYPE_NOT_SET:
                break;
        }
        return absl::InternalError(absl::StrCat("literal '", lit_case_name(lit), "' not implemented"));
    }

    static bool is_ref(const Expression &e) {
        return std::holds_alternative<Reference>(e.node);
    }

    static ExprPtr cast_to(ExprPtr e, const types::DataType &target) {
        if (e->type == target) return e;
        const bool nullable = e->nullable;
        return expr(Cast{std::move(e)}, target, nullable);
    }

    static void coerce_to_reference(ExprPtr &lhs, ExprPtr &rhs) {
        const bool l = is_ref(*lhs), r = is_ref(*rhs);
        if (l && !r) rhs = cast_to(std::move(rhs), lhs->type);
        else if (r && !l) lhs = cast_to(std::move(lhs), rhs->type);
    }

    absl::StatusOr<ExprPtr> AstBuilder::build_expr(const sc::Expression &exp, const Scope &scope) {
        switch (exp.expr_type_case()) {
            case spark::connect::Expression::kLiteral: {
                auto lit = build_lit(exp.literal());
                if (!lit.ok()) return lit.status();
                return *std::move(lit);
            }
            case spark::connect::Expression::kUnresolvedAttribute:
            {
                auto c = scope.lookup(exp.unresolved_attribute().unparsed_identifier());
                if (!c.ok()) return c.status();
                return expr(Reference{(*c)->id}, (*c)->type, (*c)->nullable);
            }
            case spark::connect::Expression::kUnresolvedFunction:
            {
                using dt = types::DataType;
                auto &uf = exp.unresolved_function();
                auto &name = uf.function_name();
                auto n_args = uf.arguments_size();
                if (n_args == 1) {
                    // unary
                    auto expr = build_expr(uf.arguments(0), scope);
                    if (!expr.ok()) return expr.status();
                }  else if (n_args == 2) {
                    // binary
                    auto lhs_res = build_expr(uf.arguments(0), scope);
                    if (!lhs_res.ok()) return lhs_res.status();
                    auto lhs = *std::move(lhs_res);
                    auto rhs_res = build_expr(uf.arguments(1), scope);
                    if (!rhs_res.ok()) return rhs_res.status();
                    auto rhs = *std::move(rhs_res);
                    auto op = BinOp::And;
                    auto rt = types::DataType::null();
                    if (name == "and") {
                        op = BinOp::And;
                        rt = dt::boolean();
                        if (lhs->type != dt::boolean() || rhs->type != dt::boolean()) {
                            return absl::InvalidArgumentError("type error: lhs or rhs of AND not of boolean type");
                        }
                    } else if (name == "<=") {
                        op = BinOp::Lte;
                        rt = dt::boolean();
                        if (!lhs->type.is_numeric() || !rhs->type.is_numeric()) {
                            return absl::InvalidArgumentError("type error: comparison on non-numeric types");
                        }
                    } else if (name == "<") {
                        op = BinOp::Lt;
                        rt = dt::boolean();
                        if (!lhs->type.is_numeric() || !rhs->type.is_numeric()) {
                            return absl::InvalidArgumentError("type error: comparison on non-numeric types");
                        }
                    } else if (name == ">=") {
                        op = BinOp::Gte;
                        rt = dt::boolean();
                        if (!lhs->type.is_numeric() || !rhs->type.is_numeric()) {
                            return absl::InvalidArgumentError("type error: comparison on non-numeric types");
                        }
                    }  else if (name == ">") {
                        op = BinOp::Gt;
                        rt = dt::boolean();
                        if (!lhs->type.is_numeric() || !rhs->type.is_numeric()) {
                            return absl::InvalidArgumentError("type error: comparison on non-numeric types");
                        }
                    } else if (name == "==") {
                        op = BinOp::Eq;
                        rt = dt::boolean();
                    } else {
                        return absl::UnimplementedError(absl::StrCat("binop '", name, "' not implemented"));
                    }

                    spdlog::warn("todo: binops: naive casts, typecheck instead");

                    coerce_to_reference(lhs, rhs);
                    if (lhs->type != rhs->type) {
                        return absl::InvalidArgumentError("type error: operand types differ");
                    }
                    const bool nullable = lhs->nullable || rhs->nullable;

                    return expr(Binary{op, std::move(lhs), std::move(rhs)}, rt, nullable);
                } else {
                    return absl::UnimplementedError("functions of this arity not implemented");
                }
                return absl::UnimplementedError(absl::StrCat("unresolved_function '", exp.unresolved_function().function_name(), "' not implemented"));
            }
            case spark::connect::Expression::kExpressionString:
                break;
            case spark::connect::Expression::kUnresolvedStar:
                break;
            case spark::connect::Expression::kAlias:
                break;
            case spark::connect::Expression::kCast:
                break;
            case spark::connect::Expression::kUnresolvedRegex:
                break;
            case spark::connect::Expression::kSortOrder:
                break;
            case spark::connect::Expression::kLambdaFunction:
                break;
            case spark::connect::Expression::kWindow:
                break;
            case spark::connect::Expression::kUnresolvedExtractValue:
                break;
            case spark::connect::Expression::kUpdateFields:
                break;
            case spark::connect::Expression::kUnresolvedNamedLambdaVariable:
                break;
            case spark::connect::Expression::kCommonInlineUserDefinedFunction:
                break;
            case spark::connect::Expression::kCallFunction:
                break;
            case spark::connect::Expression::kNamedArgumentExpression:
                break;
            case spark::connect::Expression::kMergeAction:
                break;
            case spark::connect::Expression::kTypedAggregateExpression:
                break;
            case spark::connect::Expression::kSubqueryExpression:
                break;
            case spark::connect::Expression::kDirectShufflePartitionId:
                break;
            case spark::connect::Expression::kExtension:
                break;
            case spark::connect::Expression::EXPR_TYPE_NOT_SET:
                break;
        }
        return absl::UnimplementedError(absl::StrCat("expression '", expr_case_name(exp), "' not implemented"));
    }

    absl::StatusOr<RelPtr> AstBuilder::build(const spark::connect::Relation &root) {
        return build_rel(root);
    }

    static absl::StatusOr<std::shared_ptr<const catalog::DataSource>> get_data_source(const sc::Read_DataSource &ds) {
        auto &format = ds.format();
        std::vector<std::string> paths;
        for (auto &p : ds.paths()) {
            paths.push_back(p);
        }
        if (format == "parquet") {
            return catalog::DataSource::parquet("pq", std::move(paths));
        }
        return absl::UnimplementedError("the data source format " + format + " is not supported");
    }

    absl::StatusOr<std::vector<OutputColumn>> AstBuilder::generate_columns(const catalog::DataSource &src) {
        std::vector<OutputColumn> out;
        for (const auto &[name, type, nullable] : src.schema()) {
            out.push_back(OutputColumn{
                .id = fresh_id(),
                .name = name,
                .type = type,
                .nullable = nullable,
            });
        }
        return out;
    }

    static absl::StatusOr<OutputColumn> column_by_id(const std::vector<OutputColumn> &columns, ColumnId id) {
        for (auto col : columns) {
            if (id == col.id) {
                return col;
            }
        }
        return absl::NotFoundError("column not found");
    }

    absl::StatusOr<RelPtr> AstBuilder::build_rel(const sc::Relation &rel) {
        switch (rel.rel_type_case()) {
            case spark::connect::Relation::kRead:
            {
                auto ds = get_data_source(rel.read().data_source());
                if (!ds.ok()) return ds.status();

                auto cols = generate_columns(**ds);
                if (!cols.ok()) return cols.status();

                return std::make_unique<Relation>(Read{.data_source = *ds, .output = *cols});
            }
            case spark::connect::Relation::kProject:
            {
                auto input = build_rel(rel.project().input());
                if (!input.ok()) return input.status();

                auto input_cols = output_of(**input);

                const Scope scope{input_cols};

                std::vector<NamedExpr> cols;
                for (auto &e : rel.project().expressions()) {
                    switch (e.expr_type_case()) {
                        case sc::Expression::kAlias: // renamed expression
                        {
                            const auto &a = e.alias();
                            if (a.name_size() != 1) {
                                return absl::UnimplementedError("alias with multiple names");
                            }
                            auto built_expr = build_expr(a.expr(), scope);
                            if (!built_expr.ok()) return built_expr.status();
                            cols.push_back(NamedExpr{fresh_id(), a.name(0), *std::move(built_expr)});
                            break;
                        }
                        case sc::Expression::kUnresolvedStar:
                            if (e.unresolved_star().has_unparsed_target()) {
                                return absl::UnimplementedError("qualified star");
                            }
                            for (const auto &c : input_cols) {
                                cols.push_back({c.id, c.name, expr(Reference{c.id}, c.type, c.nullable)});
                            }
                            break;
                        default: {
                            auto built_expr = build_expr(e, scope);
                            if (!built_expr.ok()) return built_expr.status();
                            if (const auto *ref = std::get_if<Reference>(&(*built_expr)->node)) {
                                const auto in = column_by_id(input_cols, ref->id);
                                if (!in.ok()) return in.status();
                                cols.push_back({in->id, in->name, *std::move(built_expr)});
                            } else {
                                return absl::UnimplementedError("todo: unnamed projection expressions");
                            }
                            break;
                        }
                    }
                }

                return std::make_unique<Relation>(Project{.input = *std::move(input), .columns = std::move(cols)});
            }
            case spark::connect::Relation::kFilter: {
                auto input = build_rel(rel.filter().input());
                if (!input.ok()) return input.status();

                auto input_cols = output_of(**input);

                auto built_cond = build_expr(rel.filter().condition(), Scope{input_cols});
                if (!built_cond.ok()) return built_cond.status();
                if ((*built_cond)->type != types::DataType::boolean()) {
                    return absl::InvalidArgumentError("type error: filter condition is not a boolean");
                }

                return std::make_unique<Relation>(Filter{.input = *std::move(input), .condition = *std::move(built_cond)});
            }
            case spark::connect::Relation::kJoin:
                break;
            case spark::connect::Relation::kSetOp:
                break;
            case spark::connect::Relation::kSort: {
                auto input = build_rel(rel.sort().input());
                if (!input.ok()) return input.status();

                auto input_cols = output_of(**input);

                std::vector<SortKey> sort_keys;
                for (const auto &s : rel.sort().order()) {
                    auto expr = build_expr(s.child(), Scope{input_cols});
                    if (!expr.ok()) return expr.status();

                    auto get_dir = [](const sc::Expression_SortOrder_SortDirection d) -> absl::StatusOr<SortDir> {
                        switch (d) {
                            case spark::connect::Expression_SortOrder_SortDirection_SORT_DIRECTION_ASCENDING:
                                return SortDir::Asc;
                            case spark::connect::Expression_SortOrder_SortDirection_SORT_DIRECTION_DESCENDING:
                                return SortDir::Desc;
                            case spark::connect::Expression_SortOrder_SortDirection_SORT_DIRECTION_UNSPECIFIED:
                            case spark::connect::Expression_SortOrder_SortDirection_Expression_SortOrder_SortDirection_INT_MIN_SENTINEL_DO_NOT_USE_:
                            case spark::connect::Expression_SortOrder_SortDirection_Expression_SortOrder_SortDirection_INT_MAX_SENTINEL_DO_NOT_USE_:
                            default:
                                return absl::InvalidArgumentError("unexpected sort direction");
                        }
                    };

                    auto get_null_order = [](const sc::Expression_SortOrder_NullOrdering n) -> absl::StatusOr<NullOrder> {
                        switch (n) {
                            case spark::connect::Expression_SortOrder_NullOrdering_SORT_NULLS_FIRST:
                                return NullOrder::First;
                            case spark::connect::Expression_SortOrder_NullOrdering_SORT_NULLS_LAST:
                                return NullOrder::Last;
                            case spark::connect::Expression_SortOrder_NullOrdering_SORT_NULLS_UNSPECIFIED:
                            case spark::connect::Expression_SortOrder_NullOrdering_Expression_SortOrder_NullOrdering_INT_MIN_SENTINEL_DO_NOT_USE_:
                            case spark::connect::Expression_SortOrder_NullOrdering_Expression_SortOrder_NullOrdering_INT_MAX_SENTINEL_DO_NOT_USE_:
                            default:
                                return absl::InvalidArgumentError("unexpected null ordering");
                        }
                    };

                    auto dir = get_dir(s.direction());
                    if (!dir.ok()) return dir.status();

                    auto null_order = get_null_order(s.null_ordering());
                    if (!null_order.ok()) return null_order.status();

                    sort_keys.emplace_back(*std::move(expr), *dir, *null_order);
                }
                return std::make_unique<Relation>(Sort{.input = *std::move(input), .keys = std::move(sort_keys)});
            }
            case spark::connect::Relation::kLimit: {
                auto input = build_rel(rel.limit().input());
                if (!input.ok()) return input.status();
                auto lim = rel.limit().limit();
                if (lim < 0) {
                    return absl::InvalidArgumentError("Limit must be positive");
                }
                uint64_t limit = lim;
                return std::make_unique<Relation>(Limit{.input = *std::move(input), .limit = limit});
            }
            case spark::connect::Relation::kAggregate:
                break;
            case spark::connect::Relation::kShowString:
                break;
            case spark::connect::Relation::kUnknown:
                break;
            case spark::connect::Relation::REL_TYPE_NOT_SET:
                break;
            default:
                break;
        }
        return absl::UnimplementedError(absl::StrCat("relation '", rel_case_name(rel), "' not implemented"));
    }
}
