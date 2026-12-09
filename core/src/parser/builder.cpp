#include "plume_spark/parser/builder.hpp"
#include "plume/parser/plan_builder.hpp"
#include "plume/execution/operators/projection.hpp"
#include "plume/expression/expression.hpp"
#include "plume/catalog/parquet.hpp"
#include "plume/execution/operators/filter.hpp"
#include "plume/execution/operators/limit.hpp"
#include "plume/execution/operators/sort.hpp"
#include "plume/execution/operators/join.hpp"
#include <algorithm>
#include <numeric>
#include <tuple>
#include "plume/parser/converter.hpp"
#include "plume_spark/ast/expr_util.hpp"
#include "plume_spark/parser/translations.hpp"
#include "plume_spark/util/casts.hpp"

namespace plume_spark::parser {
    namespace pp = plume::parser;
    namespace pe = plume::expr;
    namespace pexe = plume::exec;

    namespace {
        enum class Side { None, Left, Right, Both };

        // which join input(s) the columns referenced by `e` come from
        absl::StatusOr<Side> side_of(const ast::Expression &e, const std::map<ast::ColumnId, uint32_t> &left,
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
    }

    uint32_t PlumeBuilder::split_count(uint64_t estimated_rows) const {
        if (cfg_.max_splits <= 1 || cfg_.target_rows_per_split == 0) {
            return cfg_.max_splits; // parallelism disabled, or "split as far as allowed"
        }
        uint64_t n = (estimated_rows + cfg_.target_rows_per_split - 1) / cfg_.target_rows_per_split;
        if (n < 1) {
            n = 1;
        }
        if (n > cfg_.max_splits) {
            n = cfg_.max_splits;
        }
        return static_cast<uint32_t>(n);
    }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_read(const ast::Read &r) {
        auto plume_src = r.data_source->plume_src();
        if (!plume_src->schema.has_value()) {
            return absl::UnimplementedError("building plume schemas from scratch is not implemented");
        }
        const plume::Schema &schema_full = *plume_src->schema;

        // storage index of each scanned column (r.output may be a pruned subset), in storage order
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

        std::map<ast::ColumnId, uint32_t> pos;         // -> index among the scanned columns
        std::map<ast::ColumnId, uint32_t> storage_pos; // -> index in the source's full schema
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

        // row group pruning hint; references storage indices. The exact filter stays in the Filter above.
        std::shared_ptr<pe::ExprNode> pushed_filter;
        if (cfg_.filter_pushdown && !local && r.pushed_filter) {
            auto pred = translate_expr(*r.pushed_filter, storage_pos);
            if (pred.ok()) pushed_filter = std::make_shared<pe::ExprNode>(*std::move(pred)); // else: just no pruning
        }

        const bool push_projection = cfg_.projection_pushdown && !local;
        plume::parser::PlanBuilder::SharedOpNode cur =
            push_projection ? builder_.Scan(plume_src, schema_scanned, std::move(projection), std::move(pushed_filter))
                            : builder_.Scan(plume_src, schema_full, nullptr, std::move(pushed_filter));
        plume::parser::LeafStage *leaf_stage = builder_.LeafStageAt(cur->stage_idx);
        leaf_stage->source_splits = split_count(plume_src->cardinality_total);
        // PlanBuilder sets a stage's output schema only when it materializes an operator node in it, never for a
        // bare Scan; a scan with no operator after it (a pushed projection) would otherwise output no columns.
        leaf_stage->output_schema = cur->output_schema;

        if (!push_projection) {
            // select the scanned columns from the full row
            auto proj = std::make_shared<plume::exec::ProjectionTemplate>();
            for (const auto &sc : scanned) {
                proj->projections.push_back(pe::ExprNode::Reference(sc.storage, schema_full.columns[sc.storage].type));
            }
            cur = builder_.After(std::move(cur), std::move(proj), std::move(schema_scanned));
        }

        return Built{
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

        plume::Schema out = plume::exec::ProjectionSchema(t->projections, prev->node->output_schema);

        auto cur = builder_.After(std::move(prev->node), std::move(t), std::move(out));

        return Built {
            .node = cur,
            .pos = std::move(new_pos),
        };
    }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_filter(const ast::Filter &f) {
        auto prev = build(*f.input);
        if (!prev.ok()) return prev.status();

        auto cond = translate_expr(*f.condition, prev->pos);
        if (!cond.ok()) return cond.status();

        plume::Schema out = prev->node->output_schema;

        auto ft = std::make_shared<plume::exec::FilterTemplate>(*std::move(cond));
        auto cur = builder_.After(std::move(prev->node), std::move(ft), std::move(out));

        return Built {
            .node = cur,
            .pos = std::move(prev->pos),
        };
    }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_limit(const ast::Limit &l) {
        auto prev = build(*l.input);
        if (!prev.ok()) return prev.status();

        auto lt = std::make_shared<plume::exec::LimitTemplate>(l.limit);
        lt->limit = l.limit;
        lt->has_limit = true;

        // todo: offset

        auto out = prev->node->output_schema;

        auto cur = builder_.Shuffle(std::move(prev->node), std::move(lt), std::move(out), {}, 1);

        return Built {
            .node = cur,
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

        plume::Schema out = prev->node->output_schema;

        auto cur = builder_.Shuffle(std::move(prev->node), std::move(t), std::move(out), {}, 1);

        return Built {
            .node = cur,
            .pos = std::move(prev->pos),
        };
    }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_aggregate(const ast::Aggregate &a) {
        auto prev = build(*a.input);
        if (!prev.ok()) return prev.status();

        std::vector<pe::ExprNode> groups;
        groups.reserve(a.keys.size());
        for (auto &g : a.keys) {
            auto key = translate_expr(*g.expr, prev->pos);
            if (!key.ok()) return key.status();
            groups.push_back(*std::move(key));
        }

        std::vector<pexe::AggregateSpec> aggs;
        aggs.reserve(a.aggs.size());
        for (auto &e : a.aggs) {
            auto spec = translate_aggregate(e, prev->pos);
            if (!spec.ok()) return spec.status();
            aggs.push_back(*std::move(spec));
        }

        const uint32_t num_groups = static_cast<uint32_t>(groups.size());
        bool two_phase = cfg_.early_aggregation;
        bool has_distinct = false;
        for (const auto &spec : aggs) {
            if (spec.distinct) {
                has_distinct = true;
                break;
            }
        }
        if (two_phase) {
            for (const auto &agg : aggs) {
                const std::string &f = agg.func_name;
                if (agg.distinct || (f != "sum" && f != "count" && f != "count_star" && f != "min" && f != "max" && f != "avg")) {
                    two_phase = false;
                    break;
                }
            }
        }

        std::map<ast::ColumnId, uint32_t> out_pos;
        for (uint32_t i = 0; i < a.keys.size(); ++i) out_pos[a.keys[i].id] = i;
        for (uint32_t j = 0; j < a.aggs.size(); ++j) out_pos[a.aggs[j].id] = num_groups + j;

        auto single_phase = [&]() {
            // AVG on a DECIMAL requires a AverageDecimalBindData to descale its result. Since we always
            // use a null bind_data we sidestep this issue by casting to a DOUBLE.
            std::vector<pexe::AggregateSpec> specs = aggs;
            for (auto &spec : specs) {
                if (spec.func_name == "avg" && spec.arguments.size() == 1 &&
                    spec.arguments[0].return_type.id == plume::TypeId::DECIMAL) {
                    spec.arguments[0] =
                        pe::ExprNode::Cast(std::move(spec.arguments[0]), plume::ColumnType{plume::TypeId::DOUBLE}, /*try_cast=*/false);
                    }
            }
            return std::make_shared<pexe::AggregateTemplate>(std::move(specs), groups);
        };

        if (!two_phase) {
            std::vector<uint32_t> split_keys;
            uint32_t partitions = 1;
            bool bare_columns = num_groups > 0;
            for (const auto &g : groups) {
                if (g.kind != pe::ExprKind::REFERENCE) {
                    bare_columns = false;
                    break;
                }
            }
            if (bare_columns) {
                split_keys.reserve(num_groups);
                for (const auto &g : groups) {
                    split_keys.push_back(g.ref_index);
                }
                partitions = cfg_.max_splits;
            }
            auto t = single_phase();
            plume::Schema out = pexe::AggregateSchema(*t, prev->node->output_schema);
            auto cur = builder_.Shuffle(std::move(prev->node), std::move(t), std::move(out), std::move(split_keys), partitions);
            auto casted = cast_agg_outputs(std::move(cur), a);
            if (!casted.ok()) return casted.status();
            return Built{
                .node = *std::move(casted),
                .pos = std::move(out_pos)
            };
        }

        // two-phase aggregation
        auto early_agg = std::make_shared<plume::parser::PlanBuilder::EarlyAggregate>();
        early_agg->single_phase = single_phase();
        pexe::AggregateTemplate desired_templ(aggs, groups);
        plume::Schema desired = pexe::AggregateSchema(desired_templ, prev->node->output_schema);

        std::vector<plume::ColumnType> key_types;
        key_types.reserve(num_groups);
        for (const auto &g : groups) {
            key_types.push_back(g.return_type);
        }

        std::vector<pexe::AggregateSpec> partials;
        std::vector<pexe::AggregateSpec> combines;
        std::vector<pe::ExprNode> finals;
        uint32_t pcol = num_groups; // next partial output column
        uint32_t ccol = num_groups; // next combine output column
        bool need_projection = false;

        const plume::ColumnType kHugeint{plume::TypeId::HUGEINT}; // sum over an integral partial
        const plume::ColumnType kInt64{plume::TypeId::INT64};     // count's result
        const plume::ColumnType kDouble{plume::TypeId::DOUBLE};

        auto partial_ref = [&](uint32_t idx, plume::ColumnType type) { return pe::ExprNode::Reference(idx, type); };

        for (auto &agg : aggs) {
            const std::string &f = agg.func_name;
            if (f == "sum" || f == "min" || f == "max") {
                // sum/min/max are self-combining and the combine preserves the type:
                // sum(decimal(38,s))->decimal(38,s), sum(hugeint)->hugeint, etc.
                partials.push_back({f, agg.return_type, agg.arguments});
                uint32_t pi = pcol++;
                combines.push_back({f, agg.return_type, {partial_ref(pi, agg.return_type)}});
                uint32_t ci = ccol++;
                finals.push_back(partial_ref(ci, agg.return_type));
            } else if (f == "count" || f == "count_star") {
                // count partial -> sum of counts; the sum widens (BIGINT->HUGEINT), so
                // cast back to the original count type in the post-projection.
                partials.push_back({f, agg.return_type, agg.arguments});
                uint32_t pi = pcol++;
                combines.push_back({"sum", kHugeint, {partial_ref(pi, agg.return_type)}});
                uint32_t ci = ccol++;
                finals.push_back(pe::ExprNode::Cast(partial_ref(ci, kHugeint), agg.return_type, /*try_cast=*/false));
                need_projection = true;
            } else {
                // avg = sum / count. avg is floating, so sum the argument as DOUBLE
                // (also sidesteps DuckDB's unbound decimal-sum return type).
                pe::ExprNode arg_as_double = pe::ExprNode::Cast(agg.arguments.at(0), kDouble, /*try_cast=*/false);
                partials.push_back({"sum", kDouble, {std::move(arg_as_double)}});
                uint32_t pi_sum = pcol++;
                partials.push_back({"count", kInt64, agg.arguments});
                uint32_t pi_cnt = pcol++;

                combines.push_back({"sum", kDouble, {partial_ref(pi_sum, kDouble)}});
                uint32_t ci_sum = ccol++;
                combines.push_back({"sum", kHugeint, {partial_ref(pi_cnt, kInt64)}});
                uint32_t ci_cnt = ccol++;

                pe::ExprNode den = pe::ExprNode::Cast(partial_ref(ci_cnt, kHugeint), kDouble, false);
                pe::ExprNode quotient =
                    pe::ExprNode::Function("/", kDouble, {partial_ref(ci_sum, kDouble), std::move(den)});
                finals.push_back(agg.return_type.id == plume::TypeId::DOUBLE ? std::move(quotient)
                                 : pe::ExprNode::Cast(std::move(quotient), agg.return_type, false));
                need_projection = true;
            }
        }

        // early aggregation node
        auto partial = std::make_shared<pexe::AggregateTemplate>(std::move(partials), std::move(groups));
        plume::Schema partial_out = pexe::AggregateSchema(*partial, prev->node->output_schema);
        plume::parser::PlanBuilder::SharedOpNode produced = builder_.After(std::move(prev->node), std::move(partial), partial_out);
        early_agg->partial = produced;

        // final aggregation node
        std::vector<uint32_t> split_keys;
        uint32_t partitions = 1;
        if (num_groups > 0) {
            split_keys.reserve(num_groups);
            for (uint32_t i = 0; i < num_groups; i++) {
                split_keys.push_back(i);
            }
            partitions = cfg_.max_splits;
        }
        std::vector<pe::ExprNode> final_group_keys;
        final_group_keys.reserve(num_groups);
        for (uint32_t i = 0; i < num_groups; i++) {
            final_group_keys.push_back(pe::ExprNode::Reference(i, key_types[i]));
        }
        auto final_agg = std::make_shared<pexe::AggregateTemplate>(std::move(combines), std::move(final_group_keys));
        plume::Schema final_out = pexe::AggregateSchema(*final_agg, partial_out);
        plume::parser::PlanBuilder::SharedOpNode cur = builder_.Shuffle(
            std::move(produced), std::move(final_agg), final_out, std::move(split_keys), partitions);

        if (need_projection) {
            auto proj = std::make_shared<pexe::ProjectionTemplate>();
            for (uint32_t i = 0; i < num_groups; i++) {
                proj->projections.push_back(pe::ExprNode::Reference(i, key_types[i]));
            }
            for (auto &fe : finals) {
                proj->projections.push_back(std::move(fe));
            }
            cur = builder_.After(std::move(cur), std::move(proj), desired);
        }
        if (num_groups > 0) {
            cur->early_agg = std::move(early_agg);
        }
        auto casted = cast_agg_outputs(std::move(cur), a);
        if (!casted.ok()) return casted.status();
        return Built{
            .node = *std::move(casted),
            .pos = std::move(out_pos)
        };
    }

    absl::StatusOr<PlumeBuilder::Built> PlumeBuilder::build_join(const ast::Join &j) {
        auto left = build(*j.left);
        if (!left.ok()) return left.status();
        auto right = build(*j.right);
        if (!right.ok()) return right.status();

        auto kind = translate_join_type(j.type);
        if (!kind.ok()) return kind.status();

        const auto left_size_orig = static_cast<uint32_t>(left->node->output_schema.columns.size());
        const auto right_size_orig = static_cast<uint32_t>(right->node->output_schema.columns.size());

        plume::parser::PlanBuilder::SharedOpNode left_node = left->node;
        plume::parser::PlanBuilder::SharedOpNode right_node = right->node;

        // split the condition into equi keys and residual predicates
        // no condition (a cross product): no equi keys and no residual, so the constant key below matches every pair
        std::vector<const ast::Expression *> conjuncts;
        if (j.condition) ast::collect_conjuncts(*j.condition, conjuncts);

        std::vector<uint32_t> left_keys;
        std::vector<uint32_t> right_keys;
        std::vector<const ast::Expression *> residuals;

        // returns the column index of `e` in `node`, appending a computed column if needed
        auto key_column = [this](plume::parser::PlanBuilder::SharedOpNode &node, const ast::Expression &e,
                                 const std::map<ast::ColumnId, uint32_t> &pos) -> absl::StatusOr<uint32_t> {
            if (auto *ref = std::get_if<ast::Reference>(&e.node)) {
                auto it = pos.find(ref->id);
                if (it == pos.end()) return absl::InternalError("join key column not found");
                return it->second;
            }
            auto value = translate_expr(e, pos);
            if (!value.ok()) return value.status();
            auto type = value->return_type;
            uint32_t idx;
            std::tie(node, idx) = builder_.AppendColumn(std::move(node), *std::move(value), type);
            return idx;
        };

        for (const auto *c : conjuncts) {
            const auto *bin = std::get_if<ast::Binary>(&c->node);
            if (bin == nullptr || bin->op != ast::BinOp::Eq || !(bin->lhs->type == bin->rhs->type)) {
                residuals.push_back(c);
                continue;
            }
            auto ls = side_of(*bin->lhs, left->pos, right->pos);
            if (!ls.ok()) return ls.status();
            auto rs = side_of(*bin->rhs, left->pos, right->pos);
            if (!rs.ok()) return rs.status();

            const ast::Expression *l_expr;
            const ast::Expression *r_expr;
            if (*ls == Side::Left && *rs == Side::Right) {
                l_expr = bin->lhs.get();
                r_expr = bin->rhs.get();
            } else if (*ls == Side::Right && *rs == Side::Left) {
                l_expr = bin->rhs.get();
                r_expr = bin->lhs.get();
            } else {
                residuals.push_back(c);
                continue;
            }

            auto lk = key_column(left_node, *l_expr, left->pos);
            if (!lk.ok()) return lk.status();
            auto rk = key_column(right_node, *r_expr, right->pos);
            if (!rk.ok()) return rk.status();
            left_keys.push_back(*lk);
            right_keys.push_back(*rk);
        }
        const bool has_equi_keys = !left_keys.empty();

        // without equi keys, join on a constant key
        bool is_broadcast_join = false;
        if (!has_equi_keys) {
            is_broadcast_join = *kind == pexe::JoinKind::INNER;
            const auto broadcast_type = plume::ColumnType{plume::TypeId::INT32};
            uint32_t lk, rk;
            std::tie(left_node, lk) = builder_.AppendColumn(std::move(left_node),
                pe::ExprNode::Constant(duckdb::Value::INTEGER(0), broadcast_type), broadcast_type);
            std::tie(right_node, rk) = builder_.AppendColumn(std::move(right_node),
                pe::ExprNode::Constant(duckdb::Value::INTEGER(0), broadcast_type), broadcast_type);
            left_keys.push_back(lk);
            right_keys.push_back(rk);
        }

        const auto left_size = static_cast<uint32_t>(left_node->output_schema.columns.size());
        const auto right_size = static_cast<uint32_t>(right_node->output_schema.columns.size());

        auto t = std::make_shared<pexe::JoinTemplate>(left_keys, right_keys, right_node->output_schema, *kind);

        // residual predicates are evaluated against the natural (left ++ right) layout
        if (!residuals.empty()) {
            std::map<ast::ColumnId, uint32_t> combined_pos = left->pos;
            for (const auto &[id, idx] : right->pos) {
                combined_pos[id] = idx + left_size;
            }
            std::vector<pe::ExprNode> preds;
            preds.reserve(residuals.size());
            for (const auto *r : residuals) {
                auto pred = translate_expr(*r, combined_pos);
                if (!pred.ok()) return pred.status();
                preds.push_back(*std::move(pred));
            }
            t->has_residual = true;
            t->residual = preds.size() == 1
                ? std::move(preds[0])
                : pe::ExprNode::Conjunction(duckdb::ExpressionType::CONJUNCTION_AND, std::move(preds));
        }

        // partitioning
        uint32_t probe_partitions;
        uint32_t build_partitions;
        std::vector<uint32_t> probe_split_columns;
        std::vector<uint32_t> build_split_columns;
        if (is_broadcast_join) {
            probe_partitions = cfg_.max_splits;
            build_partitions = 1;
            probe_split_columns.resize(left_size_orig);
            std::iota(probe_split_columns.begin(), probe_split_columns.end(), 0);
        } else if (!has_equi_keys) {
            // every row matches the constant key: a single partition
            probe_partitions = 1;
            build_partitions = 1;
            probe_split_columns = left_keys;
            build_split_columns = right_keys;
        } else {
            probe_partitions = cfg_.max_splits;
            build_partitions = cfg_.max_splits;
            probe_split_columns = left_keys;
            build_split_columns = right_keys;
        }

        plume::Schema natural = pexe::JoinSchema(*t, left_node->output_schema);
        plume::parser::PlanBuilder::SharedOpNode cur = builder_.Join(left_node, right_node, std::move(t), natural,
            std::move(probe_split_columns), std::move(build_split_columns), probe_partitions, build_partitions);

        const bool has_right = *kind != pexe::JoinKind::SEMI && *kind != pexe::JoinKind::ANTI;

        // remove appended key columns
        if (left_size != left_size_orig || (has_right && right_size != right_size_orig)) {
            auto proj = std::make_shared<pexe::ProjectionTemplate>();
            plume::Schema out;
            auto add = [&](uint32_t natural_idx) {
                const plume::Column &col = natural.columns[natural_idx];
                proj->projections.push_back(pe::ExprNode::Reference(natural_idx, col.type));
                out.columns.push_back(col);
            };
            for (uint32_t i = 0; i < left_size_orig; i++) add(i);
            if (has_right) {
                for (uint32_t i = 0; i < right_size_orig; i++) add(left_size + i);
            }
            cur = builder_.After(std::move(cur), std::move(proj), std::move(out));
        }

        std::map<ast::ColumnId, uint32_t> new_pos = std::move(left->pos);
        if (has_right) {
            for (const auto &[id, idx] : right->pos) {
                new_pos[id] = idx + left_size_orig;
            }
        }

        return Built{
            .node = cur,
            .pos = std::move(new_pos),
        };
    }

    absl::StatusOr<plume::parser::PlanBuilder::SharedOpNode> PlumeBuilder::cast_agg_outputs(
        plume::parser::PlanBuilder::SharedOpNode node, const ast::Aggregate &a) {
        const plume::Schema &in = node->output_schema;
        const size_t num_groups = a.keys.size();
        if (in.columns.size() != num_groups + a.aggs.size()) {
            return absl::InternalError("aggregate output layout mismatch");
        }

        auto proj = std::make_shared<pexe::ProjectionTemplate>();
        plume::Schema out = in;                       // keep the column names, fix types below
        bool needed = false;
        for (uint32_t i = 0; i < in.columns.size(); ++i) {
            const plume::ColumnType have = in.columns[i].type;
            pe::ExprNode e = pe::ExprNode::Reference(i, have);
            if (i >= num_groups) {
                auto want = translate_col_type(a.aggs[i - num_groups].type);
                if (!want.ok()) return want.status();
                if (*want != have) {
                    e = pe::ExprNode::Cast(std::move(e), *want, /*try_cast=*/false);  // overflow -> error (like ANSI Spark)
                    out.columns[i].type = *want;
                    needed = true;
                }
            }
            proj->projections.push_back(std::move(e));
        }
        if (!needed) return node;
        return builder_.After(std::move(node), std::move(proj), std::move(out));
    }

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


    absl::StatusOr<std::unique_ptr<plume::parser::PhysicalPlan>> PlumeBuilder::convert() {
        auto built = build(ast_);
        if (!built.ok()) return built.status();

        const auto root_node = built->node;

        plume::parser::PlanBuilder::CollapseEarlyAggregates(root_node);

        // fix client facing names
        const auto cols = ast::output_of(ast_);
        auto &schema_cols = root_node->output_schema.columns;
        if (cols.size() != schema_cols.size()) {
            return absl::InternalError(absl::StrCat("root has ", schema_cols.size(), " columns, AST says ", cols.size()));
        }

        for (size_t i = 0; i < cols.size(); ++i) {
            schema_cols[i].name = cols[i].name;
        }

        return builder_.Export(root_node);
    }
}
