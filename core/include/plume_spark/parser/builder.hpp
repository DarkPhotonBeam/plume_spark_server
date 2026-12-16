#pragma once
#include <map>

#include <absl/status/statusor.h>

#include "plume_spark/ast/relation.hpp"
#include <plume/plan/config.hpp>
#include <plume/plan/logical_plan.hpp>

namespace plume_spark::parser {

    // Lowers the optimized AST into a plume LogicalPlan. Physical planning (stages, exchanges, splits,
    // early aggregation, dynamic filters) is plume's job: see plume::plan::PlanStatically.
    class PlumeBuilder {
    public:
        explicit PlumeBuilder(const ast::Relation &ast, plume::plan::PlannerConfig cfg) : ast_(ast), cfg_(std::move(cfg)) {}

        absl::StatusOr<plume::plan::LogicalPlan> convert();
    private:
        plume::Schema schema_of(plume::plan::NodeId node) const { return plan_[node].OutputSchema(); }
        uint32_t width_of(plume::plan::NodeId node) const { return static_cast<uint32_t>(plan_[node].columns.size()); }
        absl::StatusOr<plume::plan::NodeId> add_operator(plume::plan::NodeId input, std::shared_ptr<plume::exec::OperatorTemplate> op, const plume::Schema & schema);

        struct Built {
            plume::plan::NodeId node;
            std::map<ast::ColumnId, uint32_t> pos;   // ColumnId -> position in plan_[node]'s output
        };

        absl::StatusOr<Built> build_read(const ast::Read &r);
        absl::StatusOr<Built> build_project(const ast::Project &p);
        absl::StatusOr<Built> build_filter(const ast::Filter &f);
        absl::StatusOr<Built> build_limit(const ast::Limit &l);
        absl::StatusOr<Built> build_sort(const ast::Sort &s);
        absl::StatusOr<Built> build_aggregate(const ast::Aggregate &a);
        // casts the aggregate results of `node` (an aggregate's output) to their Spark types where they differ
        absl::StatusOr<plume::plan::NodeId> cast_agg_outputs(plume::plan::NodeId node, const ast::Aggregate &a);
        absl::StatusOr<Built> build_join(const ast::Join &j);
        // passes every column of `node` on and appends `value`; returns the new node and the appended column's index
        absl::StatusOr<std::pair<plume::plan::NodeId, uint32_t>> append_column(plume::plan::NodeId node,
                                                                               plume::expr::ExprNode value);

        absl::StatusOr<Built> build(const ast::Relation &rel);

        std::shared_ptr<plume::plan::ScanSource> new_scan(std::shared_ptr<plume::catalog::DataSource> source);

        const ast::Relation &ast_;
        plume::plan::PlannerConfig cfg_;
        plume::plan::LogicalPlan plan_;
        std::map<const plume::catalog::DataSource *, std::shared_ptr<const plume::plan::SourceDescriptor>> descriptors_;
    };
}
