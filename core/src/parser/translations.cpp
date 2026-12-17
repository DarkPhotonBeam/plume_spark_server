#include "plume_spark/parser/translations.hpp"

#include "plume_spark/util/casts.hpp"

namespace plume_spark::parser {
    namespace pe = plume::expr;
    namespace pexe = plume::exec;

    namespace {
        constexpr plume::ColumnType ct(plume::TypeId id) { return {id, 0, 0}; }
    }

    absl::StatusOr<plume::ColumnType> translate_col_type(const types::DataType &t) {
        switch (t.id()) {
            case types::TypeId::Null:
                break;
            case types::TypeId::Boolean:
                return ct(plume::TypeId::BOOLEAN);
            case types::TypeId::Int8:
                return ct(plume::TypeId::INT8);
            case types::TypeId::Int16:
                return ct(plume::TypeId::INT16);
            case types::TypeId::Int32:
                return ct(plume::TypeId::INT32);
            case types::TypeId::Int64:
                return ct(plume::TypeId::INT64);
            case types::TypeId::Float32:
                return ct(plume::TypeId::FLOAT);
            case types::TypeId::Float64:
                return ct(plume::TypeId::DOUBLE);
            case types::TypeId::Decimal:
                return plume::ColumnType{plume::TypeId::DECIMAL, t.get_precision(), t.get_scale()};
            case types::TypeId::String:
                return ct(plume::TypeId::VARCHAR);
            case types::TypeId::Date:
                return ct(plume::TypeId::DATE);
            case types::TypeId::Timestamp:
            case types::TypeId::TimestampNtz:
                // plume doesn't have a timestamp type, use int64
                return ct(plume::TypeId::INT64);
            case types::TypeId::Binary:
                return absl::UnimplementedError("no translation for type Binary");
            case types::TypeId::List:
                return absl::UnimplementedError("no translation for type List");
            case types::TypeId::Struct:
                return absl::UnimplementedError("no translation for type Struct");
            case types::TypeId::Map:
                return absl::UnimplementedError("no translation for type Map");
        }

        return absl::InternalError("unhandled type case");
    }

    absl::StatusOr<duckdb::Value> translate_value(const ast::Value &value, const types::DataType &type) {
        auto visitor = util::overloaded{
            [](std::monostate) -> absl::StatusOr<duckdb::Value> { return duckdb::Value(); },
            [](const bool v) -> absl::StatusOr<duckdb::Value> { return duckdb::Value::BOOLEAN(v); },
            [](const int8_t v) -> absl::StatusOr<duckdb::Value> { return duckdb::Value::TINYINT(v); },
            [](const int16_t v) -> absl::StatusOr<duckdb::Value> { return duckdb::Value::SMALLINT(v); },
            [](const int32_t v) -> absl::StatusOr<duckdb::Value> { return duckdb::Value::INTEGER(v); },
            [](const int64_t v) -> absl::StatusOr<duckdb::Value> { return duckdb::Value::BIGINT(v); },
            [](const float v) -> absl::StatusOr<duckdb::Value> { return duckdb::Value::FLOAT(v); },
            [](const double v) -> absl::StatusOr<duckdb::Value> { return duckdb::Value::DOUBLE(v); },
            [type](const ast::Decimal &v) -> absl::StatusOr<duckdb::Value> {
                // DuckDB's hugeint overload is only for widths above 18 (stored as INT128); narrower decimals are
                // stored as INT16/32/64, which the int64_t overload picks
                constexpr uint8_t kMaxInt64Width = 18;
                if (type.get_precision() <= kMaxInt64Width) {
                    return duckdb::Value::DECIMAL(static_cast<int64_t>(v.unscaled), type.get_precision(), type.get_scale());
                }
                duckdb::hugeint_t h(absl::Int128High64(v.unscaled), absl::Int128Low64(v.unscaled));
                return duckdb::Value::DECIMAL(h, type.get_precision(), type.get_scale());
            },
            [](const std::string &s) -> absl::StatusOr<duckdb::Value> {
                duckdb::Value str(s);
                return str;
            },
            [](const ast::Bytes &b) -> absl::StatusOr<duckdb::Value> {
                return absl::UnimplementedError("bytes value translation not implemented");
            },
            [](const ast::Date &b) -> absl::StatusOr<duckdb::Value> {
                duckdb::date_t d(b.days);
                return duckdb::Value::DATE(d);
            },
            [](const ast::Timestamp &t) -> absl::StatusOr<duckdb::Value> {
                // plume has no timestamp type: timestamps are int64 microseconds (see translate_col_type)
                return duckdb::Value::BIGINT(t.micros);
            },
            [type](const ast::ListValue &lv) -> absl::StatusOr<duckdb::Value> {
                duckdb::vector<duckdb::Value> vals;
                for (auto &item : lv.items) {
                    auto conv = translate_value(item, type);
                    if (!conv.ok()) return conv.status();
                    vals.push_back(*conv);
                }
                // todo: call LIST(child_type, vals), needed for empty lists, needs translator to duckdb types
                return duckdb::Value::LIST(vals);
            },
        };
        return std::visit(visitor, value.v);
    }

    absl::StatusOr<duckdb::ExpressionType> translate_binop(ast::BinOp op) {
        switch (op) {
            case ast::BinOp::Eq:
                return duckdb::ExpressionType::COMPARE_EQUAL;
            case ast::BinOp::Lt:
                return duckdb::ExpressionType::COMPARE_LESSTHAN;
            case ast::BinOp::Lte:
                return duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO;
            case ast::BinOp::Gt:
                return duckdb::ExpressionType::COMPARE_GREATERTHAN;
            case ast::BinOp::Gte:
                return duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
            case ast::BinOp::NullSafeEq:
                return duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
            case ast::BinOp::Add:
                return absl::UnimplementedError("binop Add not implemented");
            case ast::BinOp::Sub:
                return absl::UnimplementedError("binop Sub not implemented");
            case ast::BinOp::Mul:
                return absl::UnimplementedError("binop Mul not implemented");
            case ast::BinOp::Div:
                return absl::UnimplementedError("binop Div not implemented");
            case ast::BinOp::Mod:
                return absl::UnimplementedError("binop Mod not implemented");
            case ast::BinOp::And:
                return duckdb::ExpressionType::CONJUNCTION_AND;
            case ast::BinOp::Or:
                return duckdb::ExpressionType::CONJUNCTION_OR;
        }
        return absl::UnimplementedError("unimplemented binop type in translate_binop()");
    }

    absl::StatusOr<pe::ExprNode> translate_expr(const ast::Expression &expr, const std::map<ast::ColumnId, uint32_t> &pos) {
        auto t = translate_col_type(expr.type);
        if (!t.ok()) return t.status();

        auto visitor = util::overloaded{
            [&](const ast::Binary &b) -> absl::StatusOr<pe::ExprNode> {
                auto lhs = translate_expr(*b.lhs, pos);
                if (!lhs.ok()) return lhs.status();
                auto rhs = translate_expr(*b.rhs, pos);
                if (!rhs.ok()) return rhs.status();

                std::vector<pe::ExprNode> children{
                    *lhs,
                    *rhs,
                };

                // arithmetic: DuckDB's operator functions; the AST already cast the operands to the result type
                // (to double for /)
                switch (b.op) {
                    case ast::BinOp::Add: return pe::ExprNode::Function("+", *t, std::move(children));
                    case ast::BinOp::Sub: return pe::ExprNode::Function("-", *t, std::move(children));
                    case ast::BinOp::Mul: return pe::ExprNode::Function("*", *t, std::move(children));
                    case ast::BinOp::Div: return pe::ExprNode::Function("/", *t, std::move(children));
                    case ast::BinOp::Mod: return pe::ExprNode::Function("%", *t, std::move(children));
                    default: break;
                }

                auto op = translate_binop(b.op);
                if (!op.ok()) return op.status();

                switch (b.op) {
                    case ast::BinOp::And:
                    case ast::BinOp::Or:
                        return pe::ExprNode::Conjunction(*op, std::move(children));
                    case ast::BinOp::Eq:
                    case ast::BinOp::Lt:
                    case ast::BinOp::Lte:
                    case ast::BinOp::Gt:
                    case ast::BinOp::Gte:
                    case ast::BinOp::NullSafeEq:
                        return pe::ExprNode::Comparison(*op, std::move(children[0]), std::move(children[1]));
                    default:
                        return absl::UnimplementedError("binary operator not implemented");
                }

                return absl::UnimplementedError("binary operator not implemented");
            },
            [&](const ast::Unary &u) -> absl::StatusOr<pe::ExprNode> {
                auto child = translate_expr(*u.expr, pos);
                if (!child.ok()) return child.status();
                switch (u.op) {
                    case ast::UnOp::Not:
                        return pe::ExprNode::Operator(duckdb::ExpressionType::OPERATOR_NOT, *t, {*std::move(child)});
                    case ast::UnOp::Negative: // DuckDB's "-" has unary overloads
                        return pe::ExprNode::Function("-", *t, {*std::move(child)});
                    default:
                        return absl::UnimplementedError("unary operator not implemented");
                }
            },
            [&](const ast::Cast &c) -> absl::StatusOr<pe::ExprNode> {
                auto child = translate_expr(*c.expr, pos);
                if (!child.ok()) return child.status();
                return pe::ExprNode::Cast(*child, *t, false);
            },
            [&](const ast::Reference &r) -> absl::StatusOr<pe::ExprNode> {
                if (auto it = pos.find(r.id); it != pos.end()) {
                    return pe::ExprNode::Reference(it->second, *t);
                }
                return absl::NotFoundError("didn't find mapping for ColumnId " + std::to_string(r.id.value));
            },
            [&](const ast::Literal &l) -> absl::StatusOr<pe::ExprNode> {
                auto val = translate_value(l.value, expr.type);
                if (!val.ok()) return val.status();
                return pe::ExprNode::Constant(*val, *t);
            },
            [&](const ast::Coalesce &c) -> absl::StatusOr<pe::ExprNode> {
                std::vector<pe::ExprNode> children;
                children.reserve(c.args.size());
                for (const auto &a : c.args) {
                    auto child = translate_expr(*a, pos);
                    if (!child.ok()) return child.status();
                    children.push_back(*std::move(child));
                }
                return pe::ExprNode::Operator(duckdb::ExpressionType::OPERATOR_COALESCE, *t, std::move(children));
            },
        };
        return std::visit(visitor, expr.node);
    }

    namespace {
        constexpr bool is_integer_plume_type(const plume::TypeId id) {
            switch (id) {
                case plume::TypeId::INT32:
                case plume::TypeId::INT64:
                case plume::TypeId::HUGEINT:
                case plume::TypeId::INT8:
                case plume::TypeId::INT16:
                    return true;
                default:
                    break;
            }
            return false;
        }

        constexpr bool is_numeric_plume_type(const plume::TypeId id) {
            switch (id) {
                case plume::TypeId::INT32:
                case plume::TypeId::INT64:
                case plume::TypeId::FLOAT:
                case plume::TypeId::DOUBLE:
                case plume::TypeId::DECIMAL:
                case plume::TypeId::HUGEINT:
                case plume::TypeId::INT8:
                case plume::TypeId::INT16:
                    return true;
                default:
                    break;
            }
            return false;
        }

        absl::StatusOr<plume::ColumnType> get_agg_func_type(const ast::AggFunc func, const plume::ColumnType *type) {
            switch (func) {
                case ast::AggFunc::CountStar:
                case ast::AggFunc::Count:
                    return ct(plume::TypeId::INT64);
                case ast::AggFunc::Sum:
                    // DuckDB's decimal sum: DECIMAL(38, scale); cast_agg_outputs narrows it to Spark's type
                    if (type->id == plume::TypeId::DECIMAL) return plume::ColumnType{plume::TypeId::DECIMAL, 38, type->decimal_scale};
                    if (is_integer_plume_type(type->id)) return ct(plume::TypeId::HUGEINT);
                    if (type->id == plume::TypeId::DOUBLE) return ct(plume::TypeId::DOUBLE);
                    return absl::InvalidArgumentError("unexpected type for sum agg func");
                case ast::AggFunc::Avg:
                    // DuckDB's decimal avg returns DOUBLE; cast_agg_outputs casts it to Spark's decimal(p + 4, s + 4)
                    if (type->id == plume::TypeId::DECIMAL) return ct(plume::TypeId::DOUBLE);
                    if (is_numeric_plume_type(type->id)) return ct(plume::TypeId::DOUBLE);
                    return absl::InvalidArgumentError("unexpected type for avg agg func");
                case ast::AggFunc::Min:
                case ast::AggFunc::Max:
                    return *type;
            }
            return absl::InvalidArgumentError("unexpected agg func");
        }

        constexpr std::string_view get_agg_func_name(const ast::AggFunc func) {
            switch (func) {
                case ast::AggFunc::CountStar:
                    return "count_star";
                case ast::AggFunc::Count:
                    return "count";
                case ast::AggFunc::Sum:
                    return "sum";
                case ast::AggFunc::Min:
                    return "min";
                case ast::AggFunc::Max:
                    return "max";
                case ast::AggFunc::Avg:
                    return "avg";
            }
            return "";
        }

        constexpr size_t agg_arity(ast::AggFunc f) { return f == ast::AggFunc::CountStar ? 0 : 1; }

        // Plume resolves kernels by exact argument type (no DuckDB binder), so widen the types
        // that sum/avg have no overload for, as DuckDB's implicit casts would.
        pe::ExprNode widen_agg_arg(ast::AggFunc f, pe::ExprNode arg) {
            if (f != ast::AggFunc::Sum && f != ast::AggFunc::Avg) return arg;
            switch (arg.return_type.id) {
                case plume::TypeId::INT8:  return pe::ExprNode::Cast(std::move(arg), {plume::TypeId::INT16, 0, 0}, false);
                case plume::TypeId::FLOAT: return pe::ExprNode::Cast(std::move(arg), {plume::TypeId::DOUBLE, 0, 0}, false);
                default: return arg;
            }
        }
    }

    absl::StatusOr<plume::exec::AggregateSpec> translate_aggregate(const ast::AggCall &agg, const std::map<ast::ColumnId, uint32_t> &pos) {
        if (agg.args.size() != agg_arity(agg.func)) {
            return absl::InternalError(absl::StrCat("aggregate '", get_agg_func_name(agg.func), "' expects ",
                                                    agg_arity(agg.func), " argument(s), got ", agg.args.size()));
        }

        pexe::AggregateSpec spec;
        spec.func_name = get_agg_func_name(agg.func);
        spec.distinct = agg.distinct;
        spec.arguments.reserve(agg.args.size());
        for (auto &expr : agg.args) {
            auto arg = translate_expr(*expr, pos);
            if (!arg.ok()) return arg.status();
            auto widened_arg = widen_agg_arg(agg.func, *std::move(arg));
            spec.arguments.push_back(std::move(widened_arg));
        }
        auto rt = get_agg_func_type(agg.func, spec.arguments.empty() ? nullptr : &spec.arguments[0].return_type);
        if (!rt.ok()) return rt.status();
        spec.return_type = *rt;
        return spec;
    }

    absl::StatusOr<plume::exec::JoinKind> translate_join_type(ast::JoinType type) {
        // todo: all mappings correct?
        switch (type) {
            case ast::JoinType::Inner:
                return pexe::JoinKind::INNER;
            case ast::JoinType::LeftOuter:
                return pexe::JoinKind::LEFT;
            case ast::JoinType::RightOuter:
                return pexe::JoinKind::RIGHT;
            case ast::JoinType::FullOuter:
                return pexe::JoinKind::OUTER;
            case ast::JoinType::LeftSemi:
                return pexe::JoinKind::SEMI;
            case ast::JoinType::LeftAnti:
                return pexe::JoinKind::ANTI;
            case ast::JoinType::Cross: // an inner join; without a condition, a cross product
                return pexe::JoinKind::INNER;
            default:
                return absl::UnimplementedError("unsupported join type");
        }
    }
}
