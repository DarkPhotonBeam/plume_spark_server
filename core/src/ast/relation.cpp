#include "plume_spark/ast/relation.hpp"

#include "plume_spark/util/casts.hpp"

namespace plume_spark::ast {
    void for_each_child(const Relation &r, absl::FunctionRef<void(const Relation &)> f) {
        auto visitor = util::overloaded{
            [](const Read &) {},
            [&](const Join &j) { f(*j.left); f(*j.right); },
            [&](const Project &p) { f(*p.input); },
            [&](const Filter &x) { f(*x.input); },
            [&](const Sort &s) { f(*s.input); },
            [&](const Limit &l) { f(*l.input); },
            [&](const Aggregate &a) { f(*a.input); },
            [&](const SubqueryAlias &s) { f(*s.input); },
        };
        std::visit(visitor, r.node);
    }

    std::vector<OutputColumn> output_of(const Relation &r) {
        auto visitor = util::overloaded{
            [](const Read &read) {
                return read.output;
            },
            [](const Project &proj) {

                std::vector<OutputColumn> cols;
                for (const auto &[id, name, expr, qualifier] : proj.columns) {
                    cols.push_back(OutputColumn{
                        .id = id,
                        .name = name,
                        .qualifier = qualifier,
                        .type = expr->type,
                        .nullable = expr->nullable,
                    });
                }
                return cols;
            },
            [](const Filter &filt) {
                return output_of(*filt.input);
            },
            [](const Limit &l) {
                return output_of(*l.input);
            },
            [](const Sort &s) {
                return output_of(*s.input);
            },
            [](const Aggregate &a) {
                std::vector<OutputColumn> cols;
                for (auto &k : a.keys) {
                    cols.push_back(OutputColumn{
                        .id = k.id,
                        .name = k.name,
                        .qualifier = k.qualifier,
                        .type = k.expr->type,
                        .nullable = k.expr->nullable,
                    });
                }
                for (auto &agg : a.aggs) {
                    cols.push_back(OutputColumn{
                        .id = agg.id,
                        .name = agg.name,
                        .type = agg.type,
                        .nullable = agg.nullable,
                    });
                }
                return cols;
            },
            [](const Join &j) {
                auto left_cols = output_of(*j.left);
                auto right_cols = output_of(*j.right);
                std::vector<OutputColumn> cols;
                for (auto &col : left_cols) {
                    if (j.type == JoinType::RightOuter || j.type == JoinType::FullOuter) {
                        col.nullable = true;
                    }
                    cols.push_back(col);
                }
                if (j.type == JoinType::LeftAnti || j.type == JoinType::LeftSemi) {
                    // return left cols only
                    return cols;
                }
                for (auto &col : right_cols) {
                    if (j.type == JoinType::LeftOuter || j.type == JoinType::FullOuter) {
                        col.nullable = true;
                    }
                    cols.push_back(col);
                }
                return cols;
            },
            [](const SubqueryAlias &sa) {
                auto cols = output_of(*sa.input);
                for (auto &col : cols) {
                    col.qualifier = sa.alias;
                }
                return cols;
            }
        };

        return std::visit(visitor, r.node);
    }
}


