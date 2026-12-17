#include "plume_spark/ast/expr_util.hpp"

#include <algorithm>

#include "plume_spark/util/casts.hpp"

namespace plume_spark::ast {
    namespace {
        bool is_and(const Expression &e) {
            const auto *bin = std::get_if<Binary>(&e.node);
            return bin != nullptr && bin->op == BinOp::And;
        }
    }

    void collect_conjuncts(const Expression &e, std::vector<const Expression *> &out) {
        if (is_and(e)) {
            const auto &bin = std::get<Binary>(e.node);
            collect_conjuncts(*bin.lhs, out);
            collect_conjuncts(*bin.rhs, out);
            return;
        }
        out.push_back(&e);
    }

    void split_conjuncts(ExprPtr e, std::vector<ExprPtr> &out) {
        if (is_and(*e)) {
            auto &bin = std::get<Binary>(e->node);
            split_conjuncts(std::move(bin.lhs), out);
            split_conjuncts(std::move(bin.rhs), out);
            return;
        }
        out.push_back(std::move(e));
    }

    void collect_refs(const Expression &e, std::vector<ColumnId> &out) {
        auto visitor = util::overloaded{
            [&](const Unary &u) { collect_refs(*u.expr, out); },
            [&](const Binary &b) { collect_refs(*b.lhs, out); collect_refs(*b.rhs, out); },
            [&](const Reference &r) { out.push_back(r.id); },
            [](const Literal &) {},
            [&](const Cast &c) { collect_refs(*c.expr, out); },
            [&](const Coalesce &c) { for (const auto &a : c.args) collect_refs(*a, out); },
        };
        std::visit(visitor, e.node);
    }

    ExprPtr clone(const Expression &e) {
        auto visitor = util::overloaded{
            [](const Unary &u) -> ExprNodeType { return Unary{u.op, clone(*u.expr)}; },
            [](const Binary &b) -> ExprNodeType { return Binary{b.op, clone(*b.lhs), clone(*b.rhs)}; },
            [](const Reference &r) -> ExprNodeType { return r; },
            [](const Literal &l) -> ExprNodeType { return l; },
            [](const Cast &c) -> ExprNodeType { return Cast{clone(*c.expr)}; },
            [](const Coalesce &c) -> ExprNodeType {
                Coalesce out;
                out.args.reserve(c.args.size());
                for (const auto &a : c.args) out.args.push_back(clone(*a));
                return out;
            },
        };
        return std::make_unique<Expression>(Expression{e.type, e.nullable, std::visit(visitor, e.node)});
    }

    namespace {
        bool equal_values(const Value &a, const Value &b) {
            if (a.v.index() != b.v.index()) return false;
            auto visitor = util::overloaded{
                [](const std::monostate &, const std::monostate &) { return true; },
                [](const Decimal &x, const Decimal &y) { return x.unscaled == y.unscaled; },
                [](const Bytes &x, const Bytes &y) { return x.data == y.data; },
                [](const Date &x, const Date &y) { return x.days == y.days; },
                [](const Timestamp &x, const Timestamp &y) { return x.micros == y.micros; },
                [](const ListValue &x, const ListValue &y) {
                    return std::ranges::equal(x.items, y.items, equal_values);
                },
                []<class T>(const T &x, const T &y) { return x == y; },
                [](const auto &, const auto &) { return false; },   // different alternatives: excluded above
            };
            return std::visit(visitor, a.v, b.v);
        }
    }

    bool equal(const Expression &a, const Expression &b) {
        if (a.node.index() != b.node.index() || a.type != b.type || a.nullable != b.nullable) return false;
        auto visitor = util::overloaded{
            [](const Unary &x, const Unary &y) { return x.op == y.op && equal(*x.expr, *y.expr); },
            [](const Binary &x, const Binary &y) {
                return x.op == y.op && equal(*x.lhs, *y.lhs) && equal(*x.rhs, *y.rhs);
            },
            [](const Reference &x, const Reference &y) { return x.id == y.id; },
            [](const Literal &x, const Literal &y) { return equal_values(x.value, y.value); },
            [](const Cast &x, const Cast &y) { return equal(*x.expr, *y.expr); },
            [](const Coalesce &x, const Coalesce &y) {
                return std::ranges::equal(x.args, y.args, [](const ExprPtr &l, const ExprPtr &r) { return equal(*l, *r); });
            },
            [](const auto &, const auto &) { return false; },
        };
        return std::visit(visitor, a.node, b.node);
    }

    ExprPtr make_and(std::vector<ExprPtr> conjuncts) {
        ExprPtr out;
        for (auto &c : conjuncts) {
            if (!out) {
                out = std::move(c);
                continue;
            }
            const bool nullable = out->nullable || c->nullable;
            out = expr(Binary{BinOp::And, std::move(out), std::move(c)}, types::DataType::boolean(), nullable);
        }
        return out;
    }

    void substitute_refs(Expression &e, const std::map<ColumnId, const Expression *> &defs) {
        if (const auto *ref = std::get_if<Reference>(&e.node)) {
            auto it = defs.find(ref->id);
            if (it != defs.end()) e = std::move(*clone(*it->second));
            return;
        }
        auto visitor = util::overloaded{
            [&](Unary &u) { substitute_refs(*u.expr, defs); },
            [&](Binary &b) { substitute_refs(*b.lhs, defs); substitute_refs(*b.rhs, defs); },
            [](Reference &) {},
            [](Literal &) {},
            [&](Cast &c) { substitute_refs(*c.expr, defs); },
            [&](Coalesce &c) { for (auto &a : c.args) substitute_refs(*a, defs); },
        };
        std::visit(visitor, e.node);
    }
}
