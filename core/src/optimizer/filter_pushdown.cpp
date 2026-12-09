#include <algorithm>
#include <map>
#include <set>

#include "plume_spark/ast/expr_util.hpp"
#include "plume_spark/optimizer/optimizer.hpp"

namespace plume_spark::optimizer {
    namespace {
        using ast::ExprPtr;
        using ast::RelPtr;
        using Conjuncts = std::vector<ExprPtr>;
        using IdSet = std::set<ast::ColumnId>;

        IdSet ids_of(const ast::Relation &rel) {
            IdSet out;
            for (const auto &c : ast::output_of(rel)) out.insert(c.id);
            return out;
        }

        enum class Side { None, Left, Right, Both, Unknown };

        // which join input(s) the columns referenced by `e` come from
        Side side_of(const ast::Expression &e, const IdSet &left, const IdSet &right) {
            std::vector<ast::ColumnId> refs;
            ast::collect_refs(e, refs);
            bool l = false, r = false;
            for (const auto &id : refs) {
                if (left.contains(id)) l = true;
                else if (right.contains(id)) r = true;
                else return Side::Unknown;
            }
            if (l && r) return Side::Both;
            if (l) return Side::Left;
            if (r) return Side::Right;
            return Side::None;
        }

        // puts the conjuncts back as a Filter above `input`
        RelPtr wrap(RelPtr input, Conjuncts conjuncts) {
            if (conjuncts.empty()) return input;
            return std::make_unique<ast::Relation>(std::nullopt,
                                                   ast::Filter{std::move(input), ast::make_and(std::move(conjuncts))});
        }

        absl::StatusOr<RelPtr> push(RelPtr rel, Conjuncts pending);

        // pushes nothing into `child` from here, but keeps rewriting below it
        absl::Status recurse(RelPtr &child) {
            auto r = push(std::move(child), {});
            if (!r.ok()) return r.status();
            child = *std::move(r);
            return absl::OkStatus();
        }

        absl::Status push_into(RelPtr &child, Conjuncts pending) {
            auto r = push(std::move(child), std::move(pending));
            if (!r.ok()) return r.status();
            child = *std::move(r);
            return absl::OkStatus();
        }

        absl::StatusOr<RelPtr> push_join(RelPtr rel, Conjuncts pending) {
            auto &j = std::get<ast::Join>(rel->node);
            const IdSet left_ids = ids_of(*j.left);
            const IdSet right_ids = ids_of(*j.right);

            const bool inner = j.type == ast::JoinType::Inner || j.type == ast::JoinType::Cross;
            // the inputs whose rows a WHERE predicate on them only may drop before the join
            const bool to_left = inner || j.type == ast::JoinType::LeftOuter || j.type == ast::JoinType::LeftSemi ||
                                 j.type == ast::JoinType::LeftAnti;
            const bool to_right = inner || j.type == ast::JoinType::RightOuter;

            Conjuncts left_pending, right_pending, stay, condition;

            // conjuncts from above the join (WHERE)
            for (auto &c : pending) {
                switch (side_of(*c, left_ids, right_ids)) {
                    case Side::Left:
                        (to_left ? left_pending : stay).push_back(std::move(c));
                        break;
                    case Side::Right:
                        (to_right ? right_pending : stay).push_back(std::move(c));
                        break;
                    case Side::Both:
                        (inner ? condition : stay).push_back(std::move(c));
                        break;
                    case Side::None:
                    case Side::Unknown:
                        stay.push_back(std::move(c));
                        break;
                }
            }

            // conjuncts of the join's own condition (ON) that concern one input only
            if (j.condition) {
                Conjuncts on;
                ast::split_conjuncts(std::move(j.condition), on);
                for (auto &c : on) {
                    const Side s = side_of(*c, left_ids, right_ids);
                    // Inner: an ON predicate on one input filters that input. LeftSemi: a right-only one
                    // narrows the rows a left row may match.
                    // Not done for the null-supplying side of an outer join or for LeftAnti, although valid:
                    // it can make that input empty, which plume currently mishandles (outer/anti joins with
                    // an empty side return no rows).
                    if (inner && s == Side::Left) left_pending.push_back(std::move(c));
                    else if ((inner || j.type == ast::JoinType::LeftSemi) && s == Side::Right)
                        right_pending.push_back(std::move(c));
                    else condition.push_back(std::move(c));
                }
            }
            j.condition = ast::make_and(std::move(condition));
            if (j.type == ast::JoinType::Cross && j.condition) j.type = ast::JoinType::Inner;

            if (auto st = push_into(j.left, std::move(left_pending)); !st.ok()) return st;
            if (auto st = push_into(j.right, std::move(right_pending)); !st.ok()) return st;
            return wrap(std::move(rel), std::move(stay));
        }

        absl::StatusOr<RelPtr> push(RelPtr rel, Conjuncts pending) {
            auto &node = rel->node;

            if (auto *f = std::get_if<ast::Filter>(&node)) {
                // the Filter node dissolves; its conjuncts are re-created wherever they end up
                ast::split_conjuncts(std::move(f->condition), pending);
                return push(std::move(f->input), std::move(pending));
            }

            if (auto *p = std::get_if<ast::Project>(&node)) {
                // rewrite in terms of the Project's input
                std::map<ast::ColumnId, const ast::Expression *> defs;
                for (const auto &ne : p->columns) defs[ne.id] = ne.expr.get();
                for (auto &c : pending) ast::substitute_refs(*c, defs);
                if (auto st = push_into(p->input, std::move(pending)); !st.ok()) return st;
                return rel;
            }

            if (auto *s = std::get_if<ast::Sort>(&node)) {
                if (auto st = push_into(s->input, std::move(pending)); !st.ok()) return st;
                return rel;
            }

            if (auto *sa = std::get_if<ast::SubqueryAlias>(&node)) {
                if (auto st = push_into(sa->input, std::move(pending)); !st.ok()) return st;
                return rel;
            }

            if (auto *l = std::get_if<ast::Limit>(&node)) {
                // filtering before a limit changes which rows it keeps
                if (auto st = recurse(l->input); !st.ok()) return st;
                return wrap(std::move(rel), std::move(pending));
            }

            if (auto *a = std::get_if<ast::Aggregate>(&node)) {
                // a predicate on grouping keys only drops whole groups, so it can run before grouping.
                // Not for a global aggregate: it returns one row even for an empty input.
                Conjuncts down, stay;
                if (a->keys.empty()) {
                    stay = std::move(pending);
                } else {
                    std::map<ast::ColumnId, const ast::Expression *> defs;
                    for (const auto &k : a->keys) defs[k.id] = k.expr.get();
                    for (auto &c : pending) {
                        std::vector<ast::ColumnId> refs;
                        ast::collect_refs(*c, refs);
                        const bool keys_only = std::ranges::all_of(refs, [&](const ast::ColumnId &id) {
                            return defs.contains(id);
                        });
                        if (keys_only) {
                            ast::substitute_refs(*c, defs);
                            down.push_back(std::move(c));
                        } else {
                            stay.push_back(std::move(c));
                        }
                    }
                }
                if (auto st = push_into(a->input, std::move(down)); !st.ok()) return st;
                return wrap(std::move(rel), std::move(stay));
            }

            if (std::holds_alternative<ast::Join>(node)) {
                return push_join(std::move(rel), std::move(pending));
            }

            if (auto *r = std::get_if<ast::Read>(&node)) {
                // plume prunes row groups only of remote sources (it ignores the hint for local tables)
                if (!pending.empty() && !r->data_source->is_local()) {
                    Conjuncts copies;
                    copies.reserve(pending.size());
                    for (const auto &c : pending) copies.push_back(ast::clone(*c));
                    r->pushed_filter = ast::make_and(std::move(copies));
                }
                return wrap(std::move(rel), std::move(pending));
            }

            return absl::InternalError("filter pushdown: unhandled relation node");
        }
    }

    absl::StatusOr<RelPtr> push_down_filters(RelPtr root) {
        return push(std::move(root), {});
    }
}
