#include "plume_spark/parser/builder.hpp"

#include <absl/strings/str_cat.h>

#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/filter.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/execution/operators/limit.hpp"
#include "plume/execution/operators/projection.hpp"
#include "plume/execution/operators/sort.hpp"
#include "plume/expression/expression.hpp"
#include "plume_spark/ast/expr_util.hpp"
#include "plume_spark/parser/translations.hpp"
#include "plume_spark/util/casts.hpp"

namespace plume_spark::parser {
    namespace pp = plume::plan;
    namespace pe = plume::expr;
    namespace pexe = plume::exec;

    namespace {
        enum class Side { None, Left, Right, Both };

        // which join input(s) the columns referenced by `e` come from
        [[maybe_unused]] absl::StatusOr<Side> side_of(const ast::Expression &e,
                                                      const std::map<ast::ColumnId, uint32_t> &left,
                                                      const std::map<ast::ColumnId, uint32_t> &right) {
            std::vector<ast::ColumnId> refs;
            ast::collect_refs(e, refs);
            bool l = false, r = false;
            for (const auto &id : refs) {
                if (left.contains(id)) l = true;
                else if (right.contains(id)) r = true;
                else return absl::InternalError("join condition references a column of neither input");
            }
            if (l && r) return Side::Both;
            if (l) return Side::Left;
            if (r) return Side::Right;
            return Side::None;
        }

        absl::Status todo(std::string_view what) {
            return absl::UnimplementedError(absl::StrCat("PlumeBuilder: ", what, " is not implemented yet"));
        }
    }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_read(const ast::Read &) { return todo("Read"); }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_project(const ast::Project &) { return todo("Project"); }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_filter(const ast::Filter &) { return todo("Filter"); }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_limit(const ast::Limit &) { return todo("Limit"); }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_sort(const ast::Sort &) { return todo("Sort"); }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_aggregate(const ast::Aggregate &) { return todo("Aggregate"); }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_join(const ast::Join &) { return todo("Join"); }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build(const ast::Relation &rel) {
        using R = absl::StatusOr<Built>;
        auto visitor = util::overloaded{
            [this](const ast::Read &r) -> R { return build_read(r); },
            [this](const ast::Project &p) -> R { return build_project(p); },
            [this](const ast::Filter &f) -> R { return build_filter(f); },
            [this](const ast::Limit &l) -> R { return build_limit(l); },
            [this](const ast::Sort &s) -> R { return build_sort(s); },
            [this](const ast::Aggregate &a) -> R { return build_aggregate(a); },
            [this](const ast::Join &j) -> R { return build_join(j); },
            [this](const ast::SubqueryAlias &sa) -> R { return build(*sa.input); },
        };
        return std::visit(visitor, rel.node);
    }

    absl::StatusOr<plume::plan::LogicalPlan> PlumeBuilder::convert() {
        auto built = build(ast_);
        if (!built.ok()) return built.status();
        plan_.root = built->node;
        // client facing output names are set on the physical plan's output schema (see compile())
        return std::move(plan_);
    }
}
