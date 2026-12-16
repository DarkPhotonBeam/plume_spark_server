#include "plume_spark/ast/format.hpp"

#include <chrono>
#include <map>
#include <type_traits>

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <fmt/format.h>

#include "plume_spark/types/spark_types.hpp"
#include "plume_spark/util/casts.hpp"

namespace plume_spark::ast {
    namespace {
        using Names = std::map<ColumnId, std::string>;

        // every column any node of the tree outputs, so references can be printed as name#id
        void collect_names(const Relation &rel, Names &names) {
            for (const auto &c : output_of(rel)) names.emplace(c.id, c.name);
            for_each_child(rel, [&](const Relation &child) { collect_names(child, names); });
        }

        std::string col(const ColumnId id, const std::string &name) { return absl::StrCat(name, "#", id.value); }

        std::string col(const ColumnId id, const Names &names) {
            auto it = names.find(id);
            return col(id, it != names.end() ? it->second : std::string{});
        }

        std::string format_date(const int32_t days) {
            const std::chrono::year_month_day ymd{std::chrono::sys_days{std::chrono::days{days}}};
            return fmt::format("{:04}-{:02}-{:02}", static_cast<int>(ymd.year()), static_cast<unsigned>(ymd.month()),
                               static_cast<unsigned>(ymd.day()));
        }

        std::string format_timestamp(const int64_t micros) {
            using namespace std::chrono;
            const sys_time<microseconds> tp{microseconds{micros}};
            const auto day = floor<days>(tp);
            const hh_mm_ss hms{tp - day};
            return fmt::format("{} {:02}:{:02}:{:02}.{:06}", format_date(static_cast<int32_t>(day.time_since_epoch().count())),
                               hms.hours().count(), hms.minutes().count(), hms.seconds().count(),
                               hms.subseconds().count());
        }

        std::string format_decimal(const absl::int128 unscaled, const int scale) {
            const bool negative = unscaled < 0;
            std::string digits;
            absl::uint128 v = negative ? -static_cast<absl::uint128>(unscaled) : static_cast<absl::uint128>(unscaled);
            do {
                digits.insert(digits.begin(), static_cast<char>('0' + static_cast<int>(v % 10)));
                v /= 10;
            } while (v != 0);
            if (scale > 0) {
                if (static_cast<int>(digits.size()) <= scale) digits.insert(0, scale - digits.size() + 1, '0');
                digits.insert(digits.size() - scale, ".");
            }
            return negative ? "-" + digits : digits;
        }

        std::string format_value(const Value &value, const types::DataType &type) {
            auto visitor = util::overloaded{
                [](std::monostate) -> std::string { return "null"; },
                [](const bool b) -> std::string { return b ? "true" : "false"; },
                [](const std::string &s) -> std::string { return absl::StrCat("'", s, "'"); },
                [](const Bytes &b) -> std::string { return absl::StrCat("X'<", b.data.size(), " bytes>'"); },
                [&](const Decimal &d) -> std::string { return format_decimal(d.unscaled, type.get_scale()); },
                [](const Date &d) -> std::string { return absl::StrCat("DATE '", format_date(d.days), "'"); },
                [](const Timestamp &t) -> std::string { return absl::StrCat("TIMESTAMP '", format_timestamp(t.micros), "'"); },
                [](const ListValue &l) -> std::string { return absl::StrCat("array(<", l.items.size(), " items>)"); },
                [](const auto &n) -> std::string { // integers and floats
                    if constexpr (std::is_integral_v<std::decay_t<decltype(n)>>) {
                        return absl::StrCat(static_cast<int64_t>(n)); // int8_t would print as a character
                    } else {
                        return absl::StrCat(n);
                    }
                },
            };
            return std::visit(visitor, value.v);
        }

        std::string_view binop_symbol(const BinOp op) {
            switch (op) {
                case BinOp::Eq: return "=";
                case BinOp::Lt: return "<";
                case BinOp::Lte: return "<=";
                case BinOp::Gt: return ">";
                case BinOp::Gte: return ">=";
                case BinOp::NullSafeEq: return "<=>";
                case BinOp::Add: return "+";
                case BinOp::Sub: return "-";
                case BinOp::Mul: return "*";
                case BinOp::Div: return "/";
                case BinOp::Mod: return "%";
                case BinOp::And: return "AND";
                case BinOp::Or: return "OR";
            }
            return "?";
        }

        std::string format_expr(const Expression &e, const Names &names) {
            auto visitor = util::overloaded{
                [&](const Unary &u) -> std::string {
                    const auto inner = format_expr(*u.expr, names);
                    switch (u.op) {
                        case UnOp::Not: return absl::StrCat("NOT ", inner);
                        case UnOp::Negative: return absl::StrCat("-", inner);
                        case UnOp::IsNull: return absl::StrCat("isnull(", inner, ")");
                        case UnOp::IsNotNull: return absl::StrCat("isnotnull(", inner, ")");
                    }
                    return inner;
                },
                [&](const Binary &b) -> std::string {
                    return absl::StrCat("(", format_expr(*b.lhs, names), " ", binop_symbol(b.op), " ",
                                        format_expr(*b.rhs, names), ")");
                },
                [&](const Reference &r) -> std::string { return col(r.id, names); },
                [&](const Literal &l) -> std::string { return format_value(l.value, e.type); },
                [&](const Cast &c) -> std::string {
                    return absl::StrCat("cast(", format_expr(*c.expr, names), " as ", types::simple_string(e.type), ")");
                },
                [&](const Coalesce &c) -> std::string {
                    return absl::StrCat("coalesce(", absl::StrJoin(c.args, ", ", [&](std::string *out, const ExprPtr &a) {
                        out->append(format_expr(*a, names));
                    }), ")");
                },
            };
            return std::visit(visitor, e.node);
        }

        std::string format_named(const NamedExpr &ne, const Names &names) {
            if (const auto *ref = std::get_if<Reference>(&ne.expr->node); ref != nullptr && ref->id == ne.id) {
                return col(ne.id, ne.name); // a pass-through column
            }
            return absl::StrCat(format_expr(*ne.expr, names), " AS ", col(ne.id, ne.name));
        }

        std::string_view agg_name(const AggFunc f) {
            switch (f) {
                case AggFunc::CountStar:
                case AggFunc::Count: return "count";
                case AggFunc::Sum: return "sum";
                case AggFunc::Min: return "min";
                case AggFunc::Max: return "max";
                case AggFunc::Avg: return "avg";
            }
            return "?";
        }

        std::string_view join_name(const JoinType t) {
            switch (t) {
                case JoinType::Inner: return "Inner";
                case JoinType::LeftOuter: return "LeftOuter";
                case JoinType::RightOuter: return "RightOuter";
                case JoinType::FullOuter: return "FullOuter";
                case JoinType::LeftSemi: return "LeftSemi";
                case JoinType::LeftAnti: return "LeftAnti";
                case JoinType::Cross: return "Cross";
            }
            return "?";
        }

        template <class Range, class Fn>
        std::string list(const Range &r, Fn fn) {
            return absl::StrCat("[", absl::StrJoin(r, ", ", [&](std::string *out, const auto &x) { out->append(fn(x)); }), "]");
        }

        // the node's own line (without its children)
        std::string format_node(const Relation &rel, const Names &names) {
            auto visitor = util::overloaded{
                [&](const Read &r) -> std::string {
                    std::string fmt_name = absl::AsciiStrToLower(catalog::format_as(r.data_source->format()));
                    std::string s = absl::StrCat("Relation ", fmt_name, " ",
                                                 list(r.output, [](const OutputColumn &c) { return col(c.id, c.name); }));
                    if (r.pushed_filter) absl::StrAppend(&s, ", PushedFilters: ", format_expr(*r.pushed_filter, names));
                    return s;
                },
                [&](const Filter &f) -> std::string { return absl::StrCat("Filter ", format_expr(*f.condition, names)); },
                [&](const Project &p) -> std::string {
                    return absl::StrCat("Project ", list(p.columns, [&](const NamedExpr &ne) { return format_named(ne, names); }));
                },
                [&](const Aggregate &a) -> std::string {
                    auto keys = list(a.keys, [&](const NamedExpr &ne) { return format_named(ne, names); });
                    auto aggs = list(a.aggs, [&](const AggCall &c) {
                        std::string args = c.func == AggFunc::CountStar
                            ? "1"
                            : absl::StrJoin(c.args, ", ", [&](std::string *out, const ExprPtr &x) { out->append(format_expr(*x, names)); });
                        return absl::StrCat(agg_name(c.func), "(", c.distinct ? "DISTINCT " : "", args, ") AS ", col(c.id, c.name));
                    });
                    return absl::StrCat("Aggregate ", keys, ", ", aggs);
                },
                [&](const Join &j) -> std::string {
                    std::string s = absl::StrCat("Join ", join_name(j.type));
                    if (j.condition) absl::StrAppend(&s, ", ", format_expr(*j.condition, names));
                    return s;
                },
                [&](const Sort &s) -> std::string {
                    return absl::StrCat("Sort ", list(s.keys, [&](const SortKey &k) {
                        return absl::StrCat(format_expr(*k.expr, names), k.dir == SortDir::Asc ? " ASC" : " DESC",
                                            k.nulls == NullOrder::First ? " NULLS FIRST" : " NULLS LAST");
                    }));
                },
                [&](const Limit &l) -> std::string {
                    std::string s = l.limit.has_value() ? absl::StrCat("Limit ", *l.limit) : "Limit ALL";
                    if (l.offset > 0) absl::StrAppend(&s, " OFFSET ", l.offset);
                    return s;
                },
                [&](const SubqueryAlias &sa) -> std::string { return absl::StrCat("SubqueryAlias ", sa.alias); },
            };
            return std::visit(visitor, rel.node);
        }

        void format_tree(const Relation &rel, const Names &names, const std::string &prefix, const std::string &branch,
                         std::string &out) {
            absl::StrAppend(&out, prefix, branch, format_node(rel, names), "\n");
            std::vector<const Relation *> children;
            for_each_child(rel, [&](const Relation &c) { children.push_back(&c); });
            // children are indented under this node's text
            const std::string child_prefix = branch.empty() ? prefix
                                           : absl::StrCat(prefix, branch == "└─ " ? "   " : "│  ");
            for (size_t i = 0; i < children.size(); ++i) {
                format_tree(*children[i], names, child_prefix, i + 1 == children.size() ? "└─ " : "├─ ", out);
            }
        }
    }

    std::string format_relation(const Relation &rel) {
        Names names;
        collect_names(rel, names);
        std::string out;
        format_tree(rel, names, "", "", out);
        return out;
    }

}
