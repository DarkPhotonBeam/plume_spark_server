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

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_read(const ast::Read &r) {
        auto plume_src = r.data_source->plume_src();
        if (!plume_src->schema.has_value()) {
            return absl::UnimplementedError("building plume schemas from scratch is not implemented");
        }
        const plume::Schema &schema_full = *plume_src->schema;

        struct Scanned {
            ast::ColumnId id;
            uint32_t storage;
        };

        std::vector<Scanned> scanned;
        scanned.reserve(r.output.size());
        for (const auto &c : r.output) {
            std::optional<uint32_t> found;
            for (uint32_t s = 0; s < schema_full.columns.size(); s++) {
                if (schema_full.columns[s].name != c.name) continue;
                if (found.has_value()) {
                    return absl::InternalError(absl::StrCat("ambiguous column name mapping for '", c.name, "'"));
                }
                found = s;
            }
            if (!found.has_value()) {
                return absl::NotFoundError(absl::StrCat("column '", c.name, "' not found in the source schema"));
            }
            scanned.push_back({c.id, *found});
        }
        std::ranges::sort(scanned, {}, &Scanned::storage);

        std::map<ast::ColumnId, uint32_t> pos;
        std::map<ast::ColumnId, uint32_t> storage_pos; // index in full schema
        plume::Schema schema_scanned;
        auto projection = std::make_shared<std::vector<uint32_t>>();
        for (uint32_t i = 0; i < scanned.size(); i++) {
            pos[scanned[i].id] = i;
            storage_pos[scanned[i].id] = scanned[i].storage;
            projection->push_back(scanned[i].storage);
            schema_scanned.columns.push_back(schema_full.columns[scanned[i].storage]);
        }

        // plume reads local tables whole (it ignores a pushed projection and filter for them)
        const bool local = r.data_source->is_local();

        // row group pruning hint; references file columns. The exact filter stays in the Filter above.
        std::shared_ptr<pe::ExprNode> pushed_filter = nullptr;
        if (cfg_.filter_pushdown && !local && r.pushed_filter) {
            auto pred = translate_expr(*r.pushed_filter, storage_pos);
            if (pred.ok()) pushed_filter = std::make_shared<pe::ExprNode>(*std::move(pred)); // else: just no pruning
        }

        const bool push_projection = cfg_.projection_pushdown && !local;
        auto scan = new_scan(plume_src);
        scan->pushed_filter = std::move(pushed_filter);
        pp::NodeId cur;
        if (push_projection) {
            scan->projection = std::move(projection);
            cur = plan_.AddScan(std::move(scan), schema_scanned);
        } else {
            cur = plan_.AddScan(std::move(scan), schema_full);
            // select the scanned columns from the full row
            auto t = std::make_shared<pexe::ProjectionTemplate>();
            for (const auto &sc : scanned) {
                t->projections.push_back(pe::ExprNode::Reference(sc.storage, schema_full.columns[sc.storage].type));
            }
            auto cur_res = add_operator(cur, std::move(t), schema_scanned);
            if (!cur_res.ok()) return cur_res.status();
            cur = *cur_res;
        }

        return Built {
            .node = cur,
            .pos = std::move(pos),
        };
    }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_project(const ast::Project &p) {
        auto prev = build(*p.input);
        if (!prev.ok()) return prev.status();

        std::map<ast::ColumnId, uint32_t> new_pos;

        auto t = std::make_shared<pexe::ProjectionTemplate>();
        t->projections.reserve(p.columns.size());
        for (auto &ne : p.columns) {
            auto e = translate_expr(*ne.expr, prev->pos);
            if (!e.ok()) return e.status();
            new_pos[ne.id] = t->projections.size();
            t->projections.push_back(std::move(*e));
        }

        const plume::Schema out = t->SchemaAfter(schema_of(prev->node));
        auto cur = add_operator(prev->node, std::move(t), out);
        if (!cur.ok()) return cur.status();

        return Built {
            .node = *cur,
            .pos = new_pos,
        };
    }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_filter(const ast::Filter &f) {
        auto prev = build(*f.input);
        if (!prev.ok()) return prev.status();

        auto cond = translate_expr(*f.condition, prev->pos);
        if (!cond.ok()) return cond.status();

        const plume::Schema schema = schema_of(prev->node);

        auto t = std::make_shared<plume::exec::FilterTemplate>(*std::move(cond));
        auto cur = add_operator(prev->node, std::move(t), schema);
        if (!cur.ok()) return cur.status();

        return Built {
            .node = *cur,
            .pos = std::move(prev->pos),
        };
    }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_limit(const ast::Limit &l) {
        auto prev = build(*l.input);
        if (!prev.ok()) return prev.status();

        auto t = std::make_shared<pexe::LimitTemplate>();

        t->has_limit = l.limit.has_value();
        t->limit = l.limit.value_or(0);
        t->offset = l.offset;

        auto cur = add_operator(prev->node, std::move(t), schema_of(prev->node));
        if (!cur.ok()) return cur.status();

        return Built {
            .node = *cur,
            .pos = std::move(prev->pos),
        };
    }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_sort(const ast::Sort &s) {
        auto prev = build(*s.input);
        if (!prev.ok()) return prev.status();

        std::vector<plume::exec::SortKey> sort_keys;
        sort_keys.reserve(s.keys.size());
        for (auto &sk : s.keys) {
            auto e = translate_expr(*sk.expr, prev->pos);
            if (!e.ok()) return e.status();
            plume::exec::SortKey key;
            key.expr = *std::move(e);
            key.order = (sk.dir == ast::SortDir::Asc) ? pexe::SortOrder::ASCENDING : pexe::SortOrder::DESCENDING;
            key.null_order = (sk.nulls == ast::NullOrder::First) ? pexe::NullOrder::NULLS_FIRST : pexe::NullOrder::NULLS_LAST;
            sort_keys.push_back(std::move(key));
        }
        auto t = std::make_shared<pexe::SortTemplate>(std::move(sort_keys));

        auto cur = add_operator(prev->node, std::move(t), schema_of(prev->node));
        if (!cur.ok()) return cur.status();

        return Built {
            .node = *cur,
            .pos = std::move(prev->pos),
        };
    }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_aggregate(const ast::Aggregate &a) {
        auto prev = build(*a.input);
        if (!prev.ok()) return prev.status();

        std::vector<pe::ExprNode> groups;
        groups.reserve(a.keys.size());
        for (const auto &k : a.keys) {
            auto e = translate_expr(*k.expr, prev->pos);
            if (!e.ok()) return e.status();
            groups.push_back(*std::move(e));
        }

        std::vector<pexe::AggregateSpec> aggs;
        aggs.reserve(a.aggs.size());
        for (const auto &call : a.aggs) {
            auto spec = translate_aggregate(call, prev->pos);
            if (!spec.ok()) return spec.status();
            aggs.push_back(*std::move(spec));
        }

        auto t = std::make_shared<pexe::AggregateTemplate>(std::move(aggs), std::move(groups));
        const plume::Schema out = t->SchemaAfter(schema_of(prev->node));
        auto cur = add_operator(prev->node, std::move(t), out);
        if (!cur.ok()) return cur.status();

        // output layout: first group keys, then aggs
        std::map<ast::ColumnId, uint32_t> pos;
        const auto num_keys = static_cast<uint32_t>(a.keys.size());
        for (uint32_t i = 0; i < num_keys; i++) pos[a.keys[i].id] = i;
        for (uint32_t j = 0; j < a.aggs.size(); j++) pos[a.aggs[j].id] = num_keys + j;

        auto casted = cast_agg_outputs(*cur, a);
        if (!casted.ok()) return casted.status();

        return Built {
            .node = *casted,
            .pos = std::move(pos),
        };
    }

    absl::StatusOr<pp::NodeId> PlumeBuilder::cast_agg_outputs(pp::NodeId node, const ast::Aggregate &a) {
        const plume::Schema in = schema_of(node);
        const size_t num_keys = a.keys.size();
        if (in.columns.size() != num_keys + a.aggs.size()) {
            return absl::InternalError("aggregate output layout mismatch");
        }

        auto proj = std::make_shared<pexe::ProjectionTemplate>();
        plume::Schema out = in; // keeps the column names; fixes the types below
        bool needed = false;
        for (uint32_t i = 0; i < in.columns.size(); i++) {
            const plume::ColumnType have = in.columns[i].type;
            pe::ExprNode e = pe::ExprNode::Reference(i, have);
            if (i >= num_keys) {
                // DuckDB's result type may differ from Spark's (e.g. sum(int): HUGEINT vs BIGINT)
                auto want = translate_col_type(a.aggs[i - num_keys].type);
                if (!want.ok()) return want.status();
                if (*want != have) {
                    e = pe::ExprNode::Cast(std::move(e), *want, /*try_cast=*/false); // overflow -> error (like ANSI Spark)
                    out.columns[i].type = *want;
                    needed = true;
                }
            }
            proj->projections.push_back(std::move(e));
        }
        if (!needed) return node;
        return add_operator(node, std::move(proj), out);
    }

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

    std::shared_ptr<plume::plan::ScanSource> PlumeBuilder::new_scan(std::shared_ptr<plume::catalog::DataSource> source) {
        auto &descriptor = descriptors_[source.get()];
        if (!descriptor) {
            descriptor = std::make_shared<const pp::SourceDescriptor>(plume::catalog::Describe(*source));
        }
        auto scan = std::make_shared<pp::ScanSource>();
        scan->source = descriptor;
        scan->data_source = std::move(source);
        return scan;
    }

    absl::StatusOr<plume::plan::LogicalPlan> PlumeBuilder::convert() {
        auto built = build(ast_);
        if (!built.ok()) return built.status();
        plan_.root = built->node;
        // client facing output names are set on the physical plan's output schema (see compile())
        return std::move(plan_);
    }

    // wrapper for plan_.AddOperator for absl StatusOr
    absl::StatusOr<plume::plan::NodeId> PlumeBuilder::add_operator(plume::plan::NodeId input,
        std::shared_ptr<plume::exec::OperatorTemplate> op, const plume::Schema &schema) {
        auto s = plan_.AddOperator(input, op, schema);
        if (!s.is_ok()) return absl::InternalError(s.error_msg());
        return s.unwrap();
    }
}
