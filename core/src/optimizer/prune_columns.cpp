#include <set>

#include "plume_spark/ast/expr_util.hpp"
#include "plume_spark/optimizer/optimizer.hpp"
#include "plume_spark/util/casts.hpp"

namespace plume_spark::optimizer {
    namespace {
        using IdSet = std::set<ast::ColumnId>;

        void add_refs(const ast::Expression &e, IdSet &out) {
            std::vector<ast::ColumnId> refs;
            ast::collect_refs(e, refs);
            out.insert(refs.begin(), refs.end());
        }

        IdSet only(const IdSet &ids, const ast::Relation &rel) {
            IdSet out;
            for (const auto &c : ast::output_of(rel)) {
                if (ids.contains(c.id)) out.insert(c.id);
            }
            return out;
        }

        // `required`: the output columns of `rel` that something above uses
        void prune(ast::Relation &rel, IdSet required) {
            auto visitor = util::overloaded{
                [&](ast::Read &r) {
                    if (r.pushed_filter) add_refs(*r.pushed_filter, required);
                    std::vector<ast::OutputColumn> kept;
                    for (auto &c : r.output) {
                        if (required.contains(c.id)) kept.push_back(std::move(c));
                    }
                    // nothing needed (e.g. count(*)): still scan one column, it carries the row count
                    if (kept.empty() && !r.output.empty()) kept.push_back(std::move(r.output.front()));
                    r.output = std::move(kept);
                },
                [&](ast::Project &p) {
                    std::vector<ast::NamedExpr> kept;
                    for (auto &ne : p.columns) {
                        if (required.contains(ne.id)) kept.push_back(std::move(ne));
                    }
                    // a Project without columns would lose the row count
                    if (kept.empty() && !p.columns.empty()) kept.push_back(std::move(p.columns.front()));
                    p.columns = std::move(kept);
                    IdSet in;
                    for (const auto &ne : p.columns) add_refs(*ne.expr, in);
                    prune(*p.input, std::move(in));
                },
                [&](ast::Filter &f) {
                    add_refs(*f.condition, required);
                    prune(*f.input, std::move(required));
                },
                [&](ast::Sort &s) {
                    for (const auto &k : s.keys) add_refs(*k.expr, required);
                    prune(*s.input, std::move(required));
                },
                [&](ast::Limit &l) { prune(*l.input, std::move(required)); },
                [&](ast::SubqueryAlias &sa) { prune(*sa.input, std::move(required)); },
                [&](ast::Aggregate &a) {
                    // the aggregate's own outputs are kept: they are cheap and usually all used
                    IdSet in;
                    for (const auto &k : a.keys) add_refs(*k.expr, in);
                    for (const auto &agg : a.aggs) {
                        for (const auto &arg : agg.args) add_refs(*arg, in);
                    }
                    prune(*a.input, std::move(in));
                },
                [&](ast::Join &j) {
                    if (j.condition) add_refs(*j.condition, required);
                    IdSet left = only(required, *j.left);
                    IdSet right = only(required, *j.right);
                    prune(*j.left, std::move(left));
                    prune(*j.right, std::move(right));
                },
            };
            std::visit(visitor, rel.node);
        }
    }

    absl::StatusOr<ast::RelPtr> prune_columns(ast::RelPtr root) {
        IdSet all;
        for (const auto &c : ast::output_of(*root)) all.insert(c.id);
        prune(*root, std::move(all));
        return root;
    }

    absl::StatusOr<ast::RelPtr> optimize(ast::RelPtr root, const Options &opts) {
        if (opts.filter_pushdown) {
            auto r = push_down_filters(std::move(root));
            if (!r.ok()) return r.status();
            root = *std::move(r);
        }
        if (opts.projection_pushdown) {
            auto r = prune_columns(std::move(root));
            if (!r.ok()) return r.status();
            root = *std::move(r);
        }
        return root;
    }
}
