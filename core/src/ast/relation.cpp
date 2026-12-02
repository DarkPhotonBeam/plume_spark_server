#include "plume_spark/ast/relation.hpp"

#include "plume_spark/util/casts.hpp"

namespace plume_spark::ast {
    std::vector<OutputColumn> output_of(const Relation &r) {
        auto visitor = plume_spark::util::overloaded{
            [](const Read &read) {
                return read.output;
            },
            [](const Project &proj) {
                std::vector<OutputColumn> cols;
                for (const auto &[id, name, expr] : proj.columns) {
                    cols.push_back(OutputColumn{
                        .id = id,
                        .name = name,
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
                // todo: add joined outputs
                return output_of(*j.left);
            }
        };

        return std::visit(visitor, r.node);
    }
}


