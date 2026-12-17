#include "plume_spark/ast_builder.hpp"
#include <spdlog/spdlog.h>
#include <plume/catalog/parquet.hpp>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/reader.h>
#include <arrow/table.h>
#include <absl/strings/str_join.h>
#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <map>
#include <type_traits>
#include <variant>

#include "plume_spark/catalog/parquet.hpp"
#include "plume_spark/ast/expression.hpp"
#include "plume_spark/ast/relation.hpp"
#include "plume_spark/ast/expr_util.hpp"
#include "plume_spark/util/casts.hpp"
#include "plume_spark/sql/literals.hpp"
#include "plume_spark/sql/parser.hpp"
#include "plume_spark/sql_aggregate.pb.h"
#include "plume_spark/types/coercion.hpp"

namespace plume_spark {
    namespace sc = ::spark::connect;
    using namespace ast;

    namespace {
        using types::DataType;
        using types::TypeId;

        constexpr int kMaxDecimalPrecision = 38;   // Spark DecimalType.MAX_PRECISION (128-bit unscaled value)
        constexpr int kSumExtraPrecision   = 10;   // Spark Sum.resultType: bounded(p + 10, s)
        constexpr int kAvgExtraDigits      = 4;    // Spark Average.resultType: bounded(p + 4, s + 4)

        // spark.range is generated on the server and shipped to Dandelion as a local table (loaded cell by cell):
        // above this many rows that gets too slow and large, so it is refused instead
        constexpr int64_t kMaxLocalRangeRows = 10'000'000;

        // whether <, <=, >, >= apply: every atomic type orders; lists, structs and maps are not supported
        bool is_orderable(const DataType &t) {
            const TypeId id = t.id();
            return id != TypeId::List && id != TypeId::Struct && id != TypeId::Map;
        }

        std::string expr_case_name(const sc::Expression &e) {
            const auto *field = sc::Expression::descriptor()->FindFieldByNumber(e.expr_type_case());
            if (!field) return "EXPR_TYPE_NOT_SET";
            return std::string(field->name());
        }

        std::string rel_case_name(const sc::Relation &r) {
            const auto *field = sc::Relation::descriptor()->FindFieldByNumber(r.rel_type_case());
            if (!field) return "REL_TYPE_NOT_SET";
            return std::string(field->name());
        }

        std::string lit_case_name(const sc::Expression_Literal &l) {
            const auto *field = sc::Expression_Literal::descriptor()->FindFieldByNumber(l.literal_type_case());
            if (!field) return "LITERAL_TYPE_NOT_SET";
            return std::string(field->name());
        }

        std::optional<AggFunc> agg_func_from_name(std::string_view name) {
            static const std::unordered_map<std::string_view, AggFunc> funcs = {
                {"count", AggFunc::Count},
                {"avg", AggFunc::Avg},
                {"mean", AggFunc::Avg},
                {"sum", AggFunc::Sum},
                {"min", AggFunc::Min},
                {"max", AggFunc::Max},
            };
            auto it = funcs.find(name);
            return it == funcs.end() ? std::nullopt : std::optional{it->second};
        }

        bool is_count_star(const sc::Expression &arg) {
            if (arg.has_unresolved_star()) return true;
            return arg.has_literal() && !arg.literal().has_null();
        }

        // whether `e` calls an aggregate function
        bool contains_aggregate_call(const sc::Expression &e) {
            switch (e.expr_type_case()) {
                case sc::Expression::kUnresolvedFunction:
                    if (agg_func_from_name(e.unresolved_function().function_name())) return true;
                    return std::ranges::any_of(e.unresolved_function().arguments(), contains_aggregate_call);
                case sc::Expression::kAlias: return contains_aggregate_call(e.alias().expr());
                case sc::Expression::kCast: return contains_aggregate_call(e.cast().expr());
                default: return false;
            }
        }

        DataType bounded_decimal(int p, int s) {
            return DataType::decimal(
                static_cast<uint8_t>(std::min(p, kMaxDecimalPrecision)),
                static_cast<uint8_t>(std::min(s, kMaxDecimalPrecision)) );
        }

        // Spark's DecimalType.adjustPrecisionScale (spark.sql.decimalOperations.allowPrecisionLoss, the default):
        // a result wider than 38 digits keeps its integer digits and gives up scale, down to at least 6
        DataType adjusted_decimal(const int p, const int s) {
            if (p <= kMaxDecimalPrecision) return DataType::decimal(static_cast<uint8_t>(p), static_cast<uint8_t>(s));
            constexpr int kMinAdjustedScale = 6;
            const int int_digits = p - s;
            const int scale = std::max(kMaxDecimalPrecision - int_digits, std::min(s, kMinAdjustedScale));
            return DataType::decimal(static_cast<uint8_t>(kMaxDecimalPrecision), static_cast<uint8_t>(scale));
        }

        // the number of decimal digits of |v| (at least 1)
        int decimal_digits(absl::uint128 v) {
            int n = 1;
            while (v >= 10) {
                v /= 10;
                n++;
            }
            return n;
        }

        absl::uint128 abs_value(const absl::int128 v) {
            return v < 0 ? -static_cast<absl::uint128>(v) : static_cast<absl::uint128>(v);
        }

        // The decimal type an operand of decimal arithmetic takes (Spark's DecimalPrecision): a decimal keeps its
        // type, an integral literal the fewest digits that hold it (spark.sql.legacy.literal.pickMinimumPrecision,
        // the default), any other integral the decimal that holds its whole type. nullopt for non-decimal-able types.
        std::optional<DataType> decimal_operand_type(const Expression &e) {
            const TypeId id = e.type.id();
            if (id == TypeId::Decimal) return e.type;
            if (id != TypeId::Int8 && id != TypeId::Int16 && id != TypeId::Int32 && id != TypeId::Int64) return std::nullopt;
            if (const auto *lit = std::get_if<Literal>(&e.node); lit != nullptr && !lit->is_null()) {
                const absl::int128 v = std::visit([]<class T>(const T &x) -> absl::int128 {
                    if constexpr (std::is_integral_v<T> && !std::is_same_v<T, bool>) return x;
                    else return 0;
                }, lit->value.v);
                return DataType::decimal(static_cast<uint8_t>(decimal_digits(abs_value(v))), 0);
            }
            return types::decimal_for(id);
        }

        // Spark's result type of decimal + - * / (BinaryArithmetic.resultDecimalType)
        DataType decimal_result_type(const BinOp op, const DataType &a, const DataType &b) {
            const int p1 = a.get_precision(), s1 = a.get_scale();
            const int p2 = b.get_precision(), s2 = b.get_scale();
            switch (op) {
                case BinOp::Mul:
                    return adjusted_decimal(p1 + p2 + 1, s1 + s2);
                case BinOp::Div: {
                    const int scale = std::max(6, s1 + p2 + 1);
                    return adjusted_decimal(p1 - s1 + s2 + scale, scale);
                }
                default: { // Add, Sub
                    const int scale = std::max(s1, s2);
                    return adjusted_decimal(std::max(p1 - s1, p2 - s2) + scale + 1, scale);
                }
            }
        }

        // Parses a decimal literal's string ("0.05", "-7", "1E+3", "1.5e-7") into its unscaled value and scale;
        // a negative scale (1E+3) is scaled out, as Spark does without spark.sql.legacy.allowNegativeScaleOfDecimal
        absl::StatusOr<std::pair<absl::int128, int>> parse_decimal(std::string_view s) {
            const std::string_view orig = s;
            const auto bad = [&] { return absl::InvalidArgumentError(absl::StrCat("invalid decimal literal '", orig, "'")); };
            bool negative = false;
            if (!s.empty() && (s.front() == '-' || s.front() == '+')) {
                negative = s.front() == '-';
                s.remove_prefix(1);
            }
            absl::uint128 unscaled = 0;
            int digits = 0, scale = 0;
            bool any_digit = false, in_fraction = false;
            while (!s.empty() && s.front() != 'e' && s.front() != 'E') {
                const char c = s.front();
                s.remove_prefix(1);
                if (c == '.') {
                    if (in_fraction) return bad();
                    in_fraction = true;
                    continue;
                }
                if (c < '0' || c > '9') return bad();
                any_digit = true;
                if (unscaled != 0 || c != '0') digits++;
                if (digits > kMaxDecimalPrecision) {
                    return absl::InvalidArgumentError(absl::StrCat("decimal literal '", orig, "' has more than 38 digits"));
                }
                unscaled = unscaled * 10 + static_cast<unsigned>(c - '0');
                if (in_fraction) scale++;
            }
            if (!any_digit) return bad();
            if (!s.empty()) { // exponent
                s.remove_prefix(1);
                int exp = 0;
                if (!absl::SimpleAtoi(s, &exp) || exp < -100 || exp > 100) return bad();
                scale -= exp;
            }
            for (; scale < 0; scale++) { // 1E+3 -> 1000, scale 0
                if (++digits > kMaxDecimalPrecision) {
                    return absl::InvalidArgumentError(absl::StrCat("decimal literal '", orig, "' has more than 38 digits"));
                }
                unscaled *= 10;
            }
            if (scale > kMaxDecimalPrecision) {
                return absl::InvalidArgumentError(absl::StrCat("decimal literal '", orig, "' has a scale above 38"));
            }
            const auto v = static_cast<absl::int128>(unscaled);
            return std::pair{negative ? -v : v, scale};
        }

        absl::StatusOr<DataType> agg_res_type(AggFunc f, const DataType *arg) {
            switch (f) {
                case AggFunc::CountStar:
                case AggFunc::Count:
                    return DataType::int64();
                case AggFunc::Min:
                case AggFunc::Max:
                    return *arg;
                case AggFunc::Sum:
                    switch (arg->id()) {
                        case TypeId::Int8:
                        case TypeId::Int16:
                        case TypeId::Int32:
                        case TypeId::Int64:
                            return DataType::int64();
                        case TypeId::Float32:
                        case TypeId::Float64:
                            return DataType::float64();
                        case TypeId::Decimal:
                            return bounded_decimal(arg->get_precision() + kSumExtraPrecision, arg->get_scale());
                        default:
                            break;
                    }
                    break;
                case AggFunc::Avg:
                    if (arg->id() == TypeId::Decimal) {
                        return bounded_decimal(arg->get_precision() + kAvgExtraDigits, arg->get_scale() + kAvgExtraDigits);
                    }
                    if (arg->is_numeric()) return DataType::float64();
                    break;
            }
            return absl::InvalidArgumentError("aggregate function cannot be applied to the argument's type");
        }

        std::string default_agg_name(std::string_view fname, const sc::Expression &arg, bool distinct, AggFunc f) {
            if (f == AggFunc::CountStar) return "count(1)";
            std::string arg_name = arg.has_unresolved_attribute() ? arg.unresolved_attribute().unparsed_identifier() : "expr";
            return absl::StrCat(fname, "(", distinct ? "DISTINCT " : "", arg_name, ")");
        }

        absl::StatusOr<std::vector<std::string>> parse_identifier(std::string_view s) {
            std::vector<std::string> parts;
            std::string cur;
            bool quoted = false;
            for (size_t i = 0; i < s.size(); ++i) {
                const char ch = s[i];
                if (quoted) {
                    if (ch != '`') cur += ch;
                    else if (i + 1 < s.size() && s[i + 1] == '`') { cur += '`'; ++i; }   // `` = literal backtick
                    else quoted = false;
                } else if (ch == '`') {
                    quoted = true;
                } else if (ch == '.') {
                    parts.push_back(std::exchange(cur, {}));
                } else {
                    cur += ch;
                }
            }
            if (quoted) return absl::InvalidArgumentError(absl::StrCat(absl::StrCat("empty name part in identifier '", s, "'")));
            parts.push_back(std::move(cur));
            if (std::ranges::any_of(parts, &std::string::empty)) return absl::InvalidArgumentError("empty backtick quote");
            return parts;
        }

        std::string display(std::span<const std::string> parts) { return absl::StrJoin(parts, "."); }

        // Java's Double.toString / Float.toString, which Spark names numeric literals with: 1.0, 0.5, 1.0E20
        template <class F>
        std::string java_float_string(const F v) {
            if (std::isnan(v)) return "NaN";
            if (std::isinf(v)) return v > 0 ? "Infinity" : "-Infinity";
            char buf[64];
            const F a = std::abs(v);
            if (a == 0 || (a >= F(1e-3) && a < F(1e7))) {
                const auto r = std::to_chars(buf, buf + sizeof buf, v, std::chars_format::fixed);
                std::string out(buf, r.ptr);
                if (out.find('.') == std::string::npos) out += ".0";
                return out;
            }
            const auto r = std::to_chars(buf, buf + sizeof buf, v, std::chars_format::scientific);   // 1.5e+20
            const std::string sci(buf, r.ptr);
            const size_t e = sci.find('e');
            std::string mantissa = sci.substr(0, e);
            if (mantissa.find('.') == std::string::npos) mantissa += ".0";
            std::string exponent = sci.substr(e + 1);
            const bool negative = exponent[0] == '-';
            exponent.erase(0, 1);   // the sign
            exponent.erase(0, std::min(exponent.find_first_not_of('0'), exponent.size() - 1));
            return absl::StrCat(mantissa, "E", negative ? "-" : "", exponent);
        }

        std::string literal_name(const sc::Expression_Literal &l) {
            using L = sc::Expression_Literal;
            switch (l.literal_type_case()) {
                case L::kNull: return "NULL";
                case L::kBoolean: return l.boolean() ? "true" : "false";
                case L::kByte: return absl::StrCat(l.byte());
                case L::kShort: return absl::StrCat(l.short_());
                case L::kInteger: return absl::StrCat(l.integer());
                case L::kLong: return absl::StrCat(l.long_());
                case L::kFloat: return java_float_string(l.float_());
                case L::kDouble: return java_float_string(l.double_());
                case L::kDecimal: return l.decimal().value();
                case L::kString: return l.string();
                case L::kDate: {
                    const std::chrono::year_month_day ymd{std::chrono::sys_days{std::chrono::days{l.date()}}};
                    char buf[32];
                    std::snprintf(buf, sizeof buf, "DATE '%04d-%02u-%02u'", static_cast<int>(ymd.year()),
                                  static_cast<unsigned>(ymd.month()), static_cast<unsigned>(ymd.day()));
                    return buf;
                }
                default: return "literal";
            }
        }

        std::string sql_name(const sc::Expression &e);

        std::string function_sql_name(const sc::Expression_UnresolvedFunction &f) {
            const std::string &n = f.function_name();
            std::vector<std::string> args;
            for (const auto &a : f.arguments()) args.push_back(sql_name(a));
            static const std::map<std::string_view, std::string_view> kInfix = {
                {"==", "="}, {"<=>", "<=>"}, {"<", "<"}, {"<=", "<="}, {">", ">"}, {">=", ">="}, {"+", "+"},
                {"-", "-"}, {"*", "*"}, {"/", "/"}, {"%", "%"}, {"div", "div"}, {"and", "AND"}, {"or", "OR"},
                {"&", "&"}, {"|", "|"}, {"^", "^"},
            };
            if (const auto it = kInfix.find(n); it != kInfix.end() && args.size() == 2) {
                return absl::StrCat("(", args[0], " ", it->second, " ", args[1], ")");
            }
            if (args.size() == 1) {
                if (n == "not") return absl::StrCat("(NOT ", args[0], ")");
                if (n == "negative") return absl::StrCat("(- ", args[0], ")");
                if (n == "positive") return absl::StrCat("(+ ", args[0], ")");
                if (n == "isnull") return absl::StrCat("(", args[0], " IS NULL)");
                if (n == "isnotnull") return absl::StrCat("(", args[0], " IS NOT NULL)");
            }
            if (n == "in" && !args.empty()) {
                return absl::StrCat("(", args[0], " IN (", absl::StrJoin(args.begin() + 1, args.end(), ", "), "))");
            }
            if (n == "when") {
                std::string out = "CASE";
                size_t i = 0;
                for (; i + 1 < args.size(); i += 2) absl::StrAppend(&out, " WHEN ", args[i], " THEN ", args[i + 1]);
                if (i < args.size()) absl::StrAppend(&out, " ELSE ", args[i]);
                return out + " END";
            }
            return absl::StrCat(n, "(", f.is_distinct() ? "DISTINCT " : "", absl::StrJoin(args, ", "), ")");
        }

        // The name Spark gives an unaliased expression (toPrettySQL): columns by their name, literals by their
        // value, operators infix and parenthesized, e.g. "(a + 1)", "sum(price)", "count(1)".
        std::string sql_name(const sc::Expression &e) {
            switch (e.expr_type_case()) {
                case sc::Expression::kLiteral: return literal_name(e.literal());
                case sc::Expression::kUnresolvedAttribute: {
                    const auto parts = parse_identifier(e.unresolved_attribute().unparsed_identifier());
                    return parts.ok() ? parts->back() : e.unresolved_attribute().unparsed_identifier();
                }
                case sc::Expression::kUnresolvedFunction: return function_sql_name(e.unresolved_function());
                case sc::Expression::kAlias:
                    return e.alias().name_size() == 1 ? e.alias().name(0) : sql_name(e.alias().expr());
                case sc::Expression::kCast: {
                    std::string type = e.cast().has_type_str() ? absl::AsciiStrToUpper(e.cast().type_str()) : "?";
                    std::erase(type, ' ');
                    return absl::StrCat("CAST(", sql_name(e.cast().expr()), " AS ", type, ")");
                }
                case sc::Expression::kUnresolvedStar:
                    return e.unresolved_star().has_unparsed_target() ? e.unresolved_star().unparsed_target() : "*";
                default: return "expr";
            }
        }

        // Only `name` and `qualifier.name` are supported (no struct fields, no catalog.db.table qualifiers).
        absl::Status check_parts(std::span<const std::string> parts) {
            if (parts.empty()) return absl::InvalidArgumentError("empty column name");
            if (parts.size() > 2) {
                return absl::UnimplementedError(absl::StrCat(
                    "column '", display(parts), "': nested field access or multi-part qualifiers are not supported"));
            }
            return absl::OkStatus();
        }

        // Case-insensitive, like Spark's default resolver (spark.sql.caseSensitive=false).
        // One part matches the name regardless of qualifier; two parts need qualifier and name.
        bool matches(const ast::OutputColumn &c, std::span<const std::string> parts) {
            switch (parts.size()) {
                case 1: return absl::EqualsIgnoreCase(c.name, parts[0]);
                case 2: return absl::EqualsIgnoreCase(c.qualifier, parts[0]) && absl::EqualsIgnoreCase(c.name, parts[1]);
                default: return false;
            }
        }

        struct PlanHit {
            const ast::Relation *rel;
            int depth;
        };

        void find_plan(const ast::Relation &r, int64_t const plan_id, const int depth, std::vector<PlanHit> &out) {
            if (r.plan_id == plan_id) {
                out.push_back({&r, depth});
                return;
            }
            // TODO once Union exists: treat it as a leaf (Spark doesn't search inside Union)
            for_each_child(r, [&](const ast::Relation &c) { find_plan(c, plan_id, depth + 1, out); });
        }
    }

    absl::StatusOr<const ast::OutputColumn *> Scope::lookup(std::span<const std::string> parts) const {
        if (auto s = check_parts(parts); !s.ok()) return s;

        const ast::OutputColumn *found = nullptr;
        for (const auto &c : cols) {
            if (!matches(c, parts)) continue;
            if (found) {
                return absl::InvalidArgumentError(absl::StrCat("[AMBIGUOUS_REFERENCE] column '", display(parts), "' is ambiguous"));
            }
            found = &c;
        }
        if (!found) {
            return absl::InvalidArgumentError(absl::StrCat("[UNRESOLVED_COLUMN] column '", display(parts), "' not found"));
        }
        return found;
    }

    absl::StatusOr<const ast::OutputColumn *> Scope::lookup(std::span<const std::string> parts, const int64_t plan_id) const {
        if (auto s = check_parts(parts); !s.ok()) return s;

        // 1. Find the nodes with this plan_id below each input (depth 0 = the input itself).
        std::vector<PlanHit> hits;
        for (const ast::Relation *in : inputs) find_plan(*in, plan_id, 0, hits);
        if (hits.empty()) {   // e.g. df1.select(df2.a)
            return absl::InvalidArgumentError(absl::StrCat(
                "[CANNOT_RESOLVE_DATAFRAME_COLUMN] column '", display(parts), "' refers to a DataFrame (plan_id ",
                plan_id, ") that is not an input here"));
        }

        // 2. Resolve the name against each hit's output, and keep only columns still visible here.
        //    Checking ColumnId membership in `cols` is equivalent to Spark's per-node path filter,
        //    because ColumnIds are unique per occurrence of a subtree.
        struct Candidate {
            const ast::OutputColumn *col;   // points into `cols`, NOT into output_of()'s temporary
            int depth;
        };
        std::vector<Candidate> cands;
        for (const auto &[rel, depth] : hits) {
            for (const auto &c : ast::output_of(*rel)) {
                if (!matches(c, parts)) continue;
                auto vis = std::ranges::find(cols, c.id, &ast::OutputColumn::id);
                if (vis == cols.end()) continue;                                   // projected away on the path
                if (std::ranges::any_of(cands, [&](const Candidate &x) { return x.col == &*vis; })) continue;
                cands.push_back({&*vis, depth});
            }
        }

        // 3. Node found, but the column isn't visible any more: Spark falls back to name-only resolution
        //    (e.g. df.select(df.v).sort(df.id)).
        if (cands.empty()) return lookup(parts);

        // 4. One candidate wins; or a direct match (depth 0) beats all deeper ones. Everything else is ambiguous
        //    (two at depth 0, or best at depth >= 1 plus another one).
        std::ranges::sort(cands, {}, &Candidate::depth);
        if (cands.size() == 1 || (cands[0].depth == 0 && cands[1].depth > 0)) return cands[0].col;
        return absl::InvalidArgumentError(absl::StrCat(
            "[AMBIGUOUS_COLUMN_REFERENCE] column '", display(parts), "' is ambiguous; use DataFrame.alias() to qualify it"));
    }


    absl::StatusOr<ExprPtr> AstBuilder::build_lit(const sc::Expression_Literal &lit) {
        switch (lit.literal_type_case()) {
            case spark::connect::Expression_Literal::kNull:
                break;
            case spark::connect::Expression_Literal::kBinary:
                break;
            case spark::connect::Expression_Literal::kBoolean:
                break;
            case spark::connect::Expression_Literal::kByte:
                break;
            case spark::connect::Expression_Literal::kShort:
                break;
            case spark::connect::Expression_Literal::kInteger:
                return lit_i32(lit.integer());
            case spark::connect::Expression_Literal::kLong:
                return lit_i64(lit.long_());
            case spark::connect::Expression_Literal::kFloat:
                break;
            case spark::connect::Expression_Literal::kDouble:
                return lit_f64(lit.double_());
            case spark::connect::Expression_Literal::kDecimal: {
                // typed like Spark's LiteralValueProtoConverter: the value's own precision and scale, widened to the
                // declared ones (PySpark declares decimal(10,0) for every Decimal, so 0.05 becomes decimal(10,2))
                const auto &d = lit.decimal();
                auto parsed = parse_decimal(d.value());
                if (!parsed.ok()) return parsed.status();
                auto [unscaled, scale] = *parsed;
                if (d.has_scale() && d.scale() > scale) {
                    if (d.scale() > kMaxDecimalPrecision) return absl::InvalidArgumentError("decimal literal: scale above 38");
                    for (; scale < d.scale(); scale++) unscaled *= 10;
                }
                int precision = std::max(decimal_digits(abs_value(unscaled)), scale);
                if (d.has_precision()) precision = std::max(precision, d.precision());
                if (precision > kMaxDecimalPrecision) {
                    return absl::InvalidArgumentError(absl::StrCat("decimal literal '", d.value(), "' needs more than 38 digits"));
                }
                return expr(Literal{Value{Decimal{unscaled}}},
                            DataType::decimal(static_cast<uint8_t>(precision), static_cast<uint8_t>(scale)),
                            /*nullable=*/false);
            }
            case spark::connect::Expression_Literal::kString:
                return lit_string(lit.string());
            case spark::connect::Expression_Literal::kDate: // days since the epoch
                return expr(Literal{Value{Date{lit.date()}}}, DataType::date());
            case spark::connect::Expression_Literal::kTimestamp: // microseconds since the epoch, UTC
                return expr(Literal{Value{Timestamp{lit.timestamp()}}}, DataType::timestamp());
            case spark::connect::Expression_Literal::kTimestampNtz: // microseconds, wall clock
                return expr(Literal{Value{Timestamp{lit.timestamp_ntz()}}}, DataType::timestamp_ntz());
            case spark::connect::Expression_Literal::kCalendarInterval:
                break;
            case spark::connect::Expression_Literal::kYearMonthInterval:
                break;
            case spark::connect::Expression_Literal::kDayTimeInterval:
                break;
            case spark::connect::Expression_Literal::kArray:
                break;
            case spark::connect::Expression_Literal::kMap:
                break;
            case spark::connect::Expression_Literal::kStruct:
                break;
            case spark::connect::Expression_Literal::kSpecializedArray:
                break;
            case spark::connect::Expression_Literal::kTime:
                break;
            case spark::connect::Expression_Literal::kTimestampNtzNanos:
                break;
            case spark::connect::Expression_Literal::kTimestampLtzNanos:
                break;
            case spark::connect::Expression_Literal::LITERAL_TYPE_NOT_SET:
                break;
        }
        return absl::InternalError(absl::StrCat("literal '", lit_case_name(lit), "' not implemented"));
    }

    static ExprPtr cast_to(ExprPtr e, const types::DataType &target) {
        if (e->type == target) return e;
        // an untyped NULL literal just takes the target type
        if (const auto *lit = std::get_if<Literal>(&e->node); lit != nullptr && lit->is_null()) {
            return expr(Literal{Value{}}, target, true);
        }
        const bool nullable = e->nullable;
        return expr(Cast{std::move(e)}, target, nullable);
    }

    // Casts all of `exprs` to their wider type (see types::wider_type) and returns it.
    static absl::StatusOr<types::DataType> coerce_to_common(std::span<ExprPtr *const> exprs, std::string_view what) {
        std::vector<types::DataType> ts;
        ts.reserve(exprs.size());
        for (const ExprPtr *e : exprs) ts.push_back((*e)->type);
        auto common = types::wider_type(ts);
        if (!common.has_value()) {
            return absl::InvalidArgumentError(absl::StrCat("type error: ", what, " has no common type for its operands"));
        }
        for (ExprPtr *e : exprs) *e = cast_to(std::move(*e), *common);
        return *common;
    }

    // A comparison of a date with a string compares dates, like in Spark: the string is cast to a date. Only a
    // string literal is cast, here and now (the casts Spark's stringToDate accepts: yyyy[-[m]m[-[d]d]], anything
    // after a ' ' or 'T' following the day ignored); a string that isn't one fails like Spark's cast in ANSI mode.
    // Other strings are rejected, since plume has no string to date cast.
    static absl::Status cast_string_literal_to_date(ExprPtr &lhs, ExprPtr &rhs, const std::string_view op) {
        for (auto [date, str] : {std::pair{&lhs, &rhs}, std::pair{&rhs, &lhs}}) {
            if ((*date)->type.id() != TypeId::Date || (*str)->type.id() != TypeId::String) continue;
            const auto *lit = std::get_if<Literal>(&(*str)->node);
            if (lit == nullptr) {
                return absl::UnimplementedError(absl::StrCat(
                    "'", op, "' of a date with a string that isn't a literal is not implemented (no cast of strings "
                    "to dates); compare with a date literal or a string literal"));
            }
            if (lit->is_null()) {
                *str = expr(Literal{Value{}}, DataType::date(), true);
                return absl::OkStatus();
            }
            const auto &text = std::get<std::string>(lit->value.v);
            const auto days = sql::parse_date_literal(text);
            if (!days.ok()) {
                return absl::InvalidArgumentError(absl::StrCat(
                    "[CAST_INVALID_INPUT] The value '", text, "' of the type \"STRING\" cannot be cast to \"DATE\" "
                    "because it is malformed. SQLSTATE: 22018"));
            }
            *str = expr(Literal{Value{Date{*days}}}, DataType::date(), false);
            return absl::OkStatus();
        }
        return absl::OkStatus();
    }

    // Decimal + - * /, typed like Spark (decimal_result_type), with operands `dl` and `dr` as decimal_operand_type
    // gives them. Plume's decimal kernels (DuckDB's) compute on the result's storage width and expect their operands
    // cast the way DuckDB's binder casts them:
    //   + -  both operands at the result type (same scale)
    //   *    each operand keeps its scale, at the result's width; the product's scale is the sum of both
    //   /    no decimal kernel: divided as doubles, then cast to the result type (last digits may differ from Spark)
    static absl::StatusOr<ExprPtr> build_decimal_arith(const BinOp op, const std::string_view name,
                                                       ExprPtr lhs, const types::DataType &dl,
                                                       ExprPtr rhs, const types::DataType &dr) {
        using dt = types::DataType;
        if (op == BinOp::Mod) {
            return absl::UnimplementedError("'%' on decimals is not implemented");
        }
        const dt result = decimal_result_type(op, dl, dr);
        lhs = cast_to(std::move(lhs), dl); // integral operands become decimals
        rhs = cast_to(std::move(rhs), dr);
        switch (op) {
            case BinOp::Add:
            case BinOp::Sub: {
                // when the result was narrowed past 38 digits, the operands are rounded to its scale first, where
                // Spark rounds the exact result
                const bool nullable = lhs->nullable || rhs->nullable;
                lhs = cast_to(std::move(lhs), result);
                rhs = cast_to(std::move(rhs), result);
                return expr(Binary{op, std::move(lhs), std::move(rhs)}, result, nullable);
            }
            case BinOp::Mul: {
                // computed at the exact scale s1 + s2, then cast if Spark narrowed the result (precision above 38);
                // there it can overflow where Spark, computing exactly, would not
                const int scale = dl.get_scale() + dr.get_scale();
                if (scale > kMaxDecimalPrecision) {
                    return absl::UnimplementedError(absl::StrCat("decimal '", name, "': product scale ", scale, " above 38"));
                }
                const int width = std::min(dl.get_precision() + dr.get_precision() + 1, kMaxDecimalPrecision);
                const dt exact = dt::decimal(static_cast<uint8_t>(width), static_cast<uint8_t>(scale));
                const bool nullable = lhs->nullable || rhs->nullable;
                lhs = cast_to(std::move(lhs), dt::decimal(static_cast<uint8_t>(width), dl.get_scale()));
                rhs = cast_to(std::move(rhs), dt::decimal(static_cast<uint8_t>(width), dr.get_scale()));
                auto product = expr(Binary{op, std::move(lhs), std::move(rhs)}, exact, nullable);
                return cast_to(std::move(product), result);
            }
            case BinOp::Div: {
                // division by zero: Spark (ANSI) raises an error; here the double inf fails the cast to decimal
                lhs = cast_to(std::move(lhs), dt::float64());
                rhs = cast_to(std::move(rhs), dt::float64());
                auto quotient = expr(Binary{op, std::move(lhs), std::move(rhs)}, dt::float64(), true);
                return cast_to(std::move(quotient), result);
            }
            default:
                return absl::InternalError("not a decimal arithmetic operator");
        }
    }

    absl::StatusOr<ExprPtr> AstBuilder::build_expr(const sc::Expression &exp, const Scope &scope) {
        switch (exp.expr_type_case()) {
            case spark::connect::Expression::kLiteral: {
                auto lit = build_lit(exp.literal());
                if (!lit.ok()) return lit.status();
                return *std::move(lit);
            }
            case spark::connect::Expression::kUnresolvedAttribute:
            {
                auto &ua = exp.unresolved_attribute();
                auto parts = parse_identifier(ua.unparsed_identifier());
                if (!parts.ok()) return parts.status();
                auto c = ua.has_plan_id() ? scope.lookup(*parts, ua.plan_id()) : scope.lookup(*parts);
                if (!c.ok()) return c.status();
                return expr(Reference{(*c)->id}, (*c)->type, (*c)->nullable);
            }
            case spark::connect::Expression::kUnresolvedFunction:
            {
                using dt = types::DataType;
                auto &uf = exp.unresolved_function();
                auto &name = uf.function_name();
                auto n_args = uf.arguments_size();
                if (name == "in") {
                    // value IN (v1, ..., vn) (Column.isin), like Spark's In: the value and the items share their
                    // wider type. Built as value = v1 OR ... OR value = vn, which has In's null semantics: NULL if
                    // nothing matches and the value or an item is NULL. An empty list is false, like Spark 4
                    // (spark.sql.legacy.nullInEmptyListBehavior=false).
                    if (n_args == 0) return absl::InvalidArgumentError("IN requires a value");
                    std::vector<ExprPtr> args;
                    args.reserve(n_args);
                    for (const auto &a : uf.arguments()) {
                        auto built = build_expr(a, scope);
                        if (!built.ok()) return built.status();
                        args.push_back(*std::move(built));
                    }
                    if (args.size() == 1) return expr(Literal{Value{false}}, dt::boolean(), false);
                    std::vector<ExprPtr *> arg_ptrs;
                    arg_ptrs.reserve(args.size());
                    for (auto &a : args) arg_ptrs.push_back(&a);
                    if (auto common = coerce_to_common(arg_ptrs, "IN"); !common.ok()) return common.status();
                    ExprPtr out;
                    for (size_t i = 1; i < args.size(); ++i) {
                        auto value = i + 1 == args.size() ? std::move(args[0]) : clone(*args[0]);
                        const bool eq_nullable = value->nullable || args[i]->nullable;
                        auto eq = expr(Binary{BinOp::Eq, std::move(value), std::move(args[i])}, dt::boolean(), eq_nullable);
                        if (!out) {
                            out = std::move(eq);
                            continue;
                        }
                        const bool nullable = out->nullable || eq->nullable;
                        out = expr(Binary{BinOp::Or, std::move(out), std::move(eq)}, dt::boolean(), nullable);
                    }
                    return out;
                }
                if (name == "coalesce") {
                    if (n_args == 0) return absl::InvalidArgumentError("coalesce requires at least one argument");
                    std::vector<ExprPtr> args;
                    args.reserve(n_args);
                    for (const auto &a : uf.arguments()) {
                        auto built = build_expr(a, scope);
                        if (!built.ok()) return built.status();
                        args.push_back(*std::move(built));
                    }
                    std::vector<ExprPtr *> arg_ptrs;
                    arg_ptrs.reserve(args.size());
                    for (auto &a : args) arg_ptrs.push_back(&a);
                    auto rt = coerce_to_common(arg_ptrs, "coalesce");
                    if (!rt.ok()) return rt.status();
                    const bool nullable = std::ranges::all_of(args, [](const ExprPtr &a) { return a->nullable; });
                    return expr(Coalesce{std::move(args)}, *rt, nullable);
                }
                if (n_args == 1) {
                    // unary
                    auto arg_res = build_expr(uf.arguments(0), scope);
                    if (!arg_res.ok()) return arg_res.status();
                    auto arg = *std::move(arg_res);
                    if (name == "not") { // also what != arrives as: not(a == b)
                        if (arg->type != dt::boolean() && arg->type != dt::null()) {
                            return absl::InvalidArgumentError("type error: argument of NOT not of boolean type");
                        }
                        const bool nullable = arg->nullable;
                        return expr(Unary{UnOp::Not, std::move(arg)}, dt::boolean(), nullable);
                    }
                    if (name == "negative") { // unary minus: -col
                        if (!arg->type.is_numeric()) {
                            return absl::InvalidArgumentError("type error: argument of unary minus not numeric");
                        }
                        dt type = arg->type;
                        if (type.id() == types::TypeId::Decimal) {
                            // as 0 - x: plume has no unary decimal kernel (its '-' kernels for decimals are binary);
                            // same type as x, like Spark, and it cannot overflow
                            const bool nullable = arg->nullable;
                            auto zero = expr(Literal{Value{Decimal{0}}}, type, /*nullable=*/false);
                            return expr(Binary{BinOp::Sub, std::move(zero), std::move(arg)}, std::move(type), nullable);
                        }
                        const bool nullable = arg->nullable;
                        return expr(Unary{UnOp::Negative, std::move(arg)}, std::move(type), nullable);
                    }
                }  else if (n_args == 2) {
                    // binary
                    auto lhs_res = build_expr(uf.arguments(0), scope);
                    if (!lhs_res.ok()) return lhs_res.status();
                    auto lhs = *std::move(lhs_res);
                    auto rhs_res = build_expr(uf.arguments(1), scope);
                    if (!rhs_res.ok()) return rhs_res.status();
                    auto rhs = *std::move(rhs_res);
                    auto op = BinOp::And;
                    auto rt = types::DataType::null();
                    if (name == "and") {
                        op = BinOp::And;
                        rt = dt::boolean();
                        if (lhs->type != dt::boolean() || rhs->type != dt::boolean()) {
                            return absl::InvalidArgumentError("type error: lhs or rhs of AND not of boolean type");
                        }
                    } else if (name == "or") {
                        op = BinOp::Or;
                        rt = dt::boolean();
                        if (lhs->type != dt::boolean() || rhs->type != dt::boolean()) {
                            return absl::InvalidArgumentError("type error: lhs or rhs of OR not of boolean type");
                        }
                    } else if (name == "<=" || name == "<" || name == ">=" || name == ">") {
                        op = name == "<=" ? BinOp::Lte : name == "<" ? BinOp::Lt : name == ">=" ? BinOp::Gte : BinOp::Gt;
                        rt = dt::boolean();
                        // any atomic type orders (strings byte-wise, like Spark); the operands must still share a
                        // common type, which coerce_to_common below checks
                        if (!is_orderable(lhs->type) || !is_orderable(rhs->type)) {
                            return absl::InvalidArgumentError(absl::StrCat("type error: '", name, "' on a complex type"));
                        }
                    } else if (name == "==") {
                        op = BinOp::Eq;
                        rt = dt::boolean();
                    } else if (name == "+" || name == "-" || name == "*" || name == "/" || name == "%") {
                        // arithmetic, typed like Spark: the operands' common type, except / which is always double
                        const BinOp aop = name == "+" ? BinOp::Add : name == "-" ? BinOp::Sub
                                        : name == "*" ? BinOp::Mul : name == "/" ? BinOp::Div : BinOp::Mod;
                        if (!lhs->type.is_numeric() || !rhs->type.is_numeric()) {
                            return absl::UnimplementedError(absl::StrCat("'", name, "' on non-numeric types is not implemented"));
                        }
                        if (lhs->type.id() == types::TypeId::Decimal || rhs->type.id() == types::TypeId::Decimal) {
                            // a decimal with a decimal or an integral: decimal arithmetic (with a float: double, below)
                            auto dl = decimal_operand_type(*lhs);
                            auto dr = decimal_operand_type(*rhs);
                            if (dl && dr) return build_decimal_arith(aop, name, std::move(lhs), *dl, std::move(rhs), *dr);
                        }
                        ExprPtr *const arith_operands[] = {&lhs, &rhs};
                        auto common = coerce_to_common(arith_operands, absl::StrCat("'", name, "'"));
                        if (!common.ok()) return common.status();
                        if (aop == BinOp::Mod && common->id() != types::TypeId::Float32 &&
                            common->id() != types::TypeId::Float64) {
                            // plume has no integer % kernel (DuckDB binds it only with a client context): the stage
                            // fails at runtime, which currently surfaces as an empty result, so reject it here
                            return absl::UnimplementedError("'%' on integer types is not implemented");
                        }
                        dt result = *common;
                        if (aop == BinOp::Div) {
                            lhs = cast_to(std::move(lhs), dt::float64());
                            rhs = cast_to(std::move(rhs), dt::float64());
                            result = dt::float64();
                        }
                        // division by zero: Spark in ANSI mode raises an error; plume's double kernels give inf/NaN
                        const bool nullable = aop == BinOp::Div || aop == BinOp::Mod || lhs->nullable || rhs->nullable;
                        return expr(Binary{aop, std::move(lhs), std::move(rhs)}, result, nullable);
                    } else {
                        return absl::UnimplementedError(absl::StrCat("binop '", name, "' not implemented"));
                    }

                    if (auto st = cast_string_literal_to_date(lhs, rhs, name); !st.ok()) return st;
                    ExprPtr *const operands[] = {&lhs, &rhs};
                    if (auto common = coerce_to_common(operands, absl::StrCat("'", name, "'")); !common.ok()) {
                        return common.status();
                    }
                    const bool nullable = lhs->nullable || rhs->nullable;

                    return expr(Binary{op, std::move(lhs), std::move(rhs)}, rt, nullable);
                } else {
                    return absl::UnimplementedError("functions of this arity not implemented");
                }
                return absl::UnimplementedError(absl::StrCat("unresolved_function '", exp.unresolved_function().function_name(), "' not implemented"));
            }
            case spark::connect::Expression::kExpressionString:
                break;
            case spark::connect::Expression::kUnresolvedStar:
                break;
            case spark::connect::Expression::kAlias:
                break;
            case spark::connect::Expression::kCast:
                break;
            case spark::connect::Expression::kUnresolvedRegex:
                break;
            case spark::connect::Expression::kSortOrder:
                break;
            case spark::connect::Expression::kLambdaFunction:
                break;
            case spark::connect::Expression::kWindow:
                break;
            case spark::connect::Expression::kUnresolvedExtractValue:
                break;
            case spark::connect::Expression::kUpdateFields:
                break;
            case spark::connect::Expression::kUnresolvedNamedLambdaVariable:
                break;
            case spark::connect::Expression::kCommonInlineUserDefinedFunction:
                break;
            case spark::connect::Expression::kCallFunction:
                break;
            case spark::connect::Expression::kNamedArgumentExpression:
                break;
            case spark::connect::Expression::kMergeAction:
                break;
            case spark::connect::Expression::kTypedAggregateExpression:
                break;
            case spark::connect::Expression::kSubqueryExpression:
                break;
            case spark::connect::Expression::kDirectShufflePartitionId:
                break;
            case spark::connect::Expression::kExtension:
                break;
            case spark::connect::Expression::EXPR_TYPE_NOT_SET:
                break;
        }
        return absl::UnimplementedError(absl::StrCat("expression '", expr_case_name(exp), "' not implemented"));
    }

    absl::StatusOr<AggCall> AstBuilder::build_agg_expr(const sc::Expression &exp, const Scope &scope) {
        if (exp.has_alias()) {
            auto c = build_agg_expr(exp.alias().expr(), scope);
            if (!c.ok()) return c.status();
            c->name = exp.alias().name(0);
            return c;
        }
        if (!exp.has_unresolved_function()) {
            return absl::UnimplementedError("only plain aggregate calls are supported");
        }

        const auto &uf = exp.unresolved_function();
        const std::string &fname = uf.function_name();

        auto func = agg_func_from_name(fname);
        if (!func) return absl::UnimplementedError(absl::StrCat("agg func '", fname, "' not implemented"));
        if (uf.arguments_size() != 1) {
            return absl::InvalidArgumentError(absl::StrCat("'", fname, "' expects 1 arguments, got ", uf.arguments_size()));
        }
        const sc::Expression &arg_exp = uf.arguments(0);
        const bool distinct = uf.is_distinct();

        std::vector<ExprPtr> args;
        if (*func == AggFunc::Count && !distinct && is_count_star(arg_exp)) {
            func = AggFunc::CountStar;
        } else {
            auto arg = build_expr(arg_exp, scope);
            if (!arg.ok()) return arg.status();
            args.push_back(*std::move(arg));
        }

        auto type = agg_res_type(*func, args.empty() ? nullptr : &args[0]->type);
        if (!type.ok()) return type.status();

        const bool is_count = *func == AggFunc::Count || *func == AggFunc::CountStar;
        return AggCall {
            .id = fresh_id(),
            .name = default_agg_name(fname, arg_exp, distinct, *func),
            .func = *func,
            .args = std::move(args),
            .distinct = distinct,
            .type = *std::move(type),
            .nullable = !is_count,
        };
    }

    absl::StatusOr<RelPtr> AstBuilder::build(const spark::connect::Relation &root) {
        return build_rel(root);
    }

    static absl::StatusOr<std::shared_ptr<const catalog::DataSource>> get_data_source(const sc::Read_DataSource &ds,
                                                                                     const size_t fetcher_threads) {
        // like Spark with the default spark.sql.sources.default
        const std::string format = ds.has_format() ? absl::AsciiStrToLower(ds.format()) : "parquet";
        if (ds.has_schema() && !ds.schema().empty()) {
            return absl::UnimplementedError("reading with a user-specified schema is not supported yet");
        }
        std::vector<std::string> paths(ds.paths().begin(), ds.paths().end());
        const std::map<std::string, std::string> options(ds.options().begin(), ds.options().end());

        if (format == "parquet") {
            for (const auto &[key, _] : options) {
                if (!absl::EqualsIgnoreCase(key, "path")) {
                    return absl::UnimplementedError(absl::StrCat("parquet option '", key, "' is not supported"));
                }
            }
            return catalog::DataSource::parquet(std::move(paths), fetcher_threads);
        }
        if (format == "csv") {
            auto opts = catalog::CsvOptions::from_spark(options);
            if (!opts.ok()) return opts.status();
            return catalog::DataSource::csv(std::move(paths), *opts, fetcher_threads);
        }
        return absl::UnimplementedError("the data source format " + format + " is not supported");
    }

    // A table by name (spark.table(), or a table in SQL). There is no catalog yet, so only Spark's "SQL on files"
    // names resolve: <format>.`<path>`, e.g. parquet.`/data/t.parquet`, read like spark.read.format(...).load(path).
    static absl::StatusOr<std::shared_ptr<const catalog::DataSource>> get_named_table(const sc::Read_NamedTable &nt,
                                                                                     const size_t fetcher_threads) {
        auto parts = parse_identifier(nt.unparsed_identifier());
        if (!parts.ok()) return parts.status();
        static constexpr std::string_view kFileFormats[] = {"parquet", "csv", "json", "orc", "text", "avro", "binaryfile"};
        if (parts->size() == 2 && std::ranges::find(kFileFormats, absl::AsciiStrToLower((*parts)[0])) != std::end(kFileFormats)) {
            sc::Read_DataSource ds;
            ds.set_format(absl::AsciiStrToLower((*parts)[0]));
            ds.add_paths((*parts)[1]);
            ds.mutable_options()->insert(nt.options().begin(), nt.options().end());
            return get_data_source(ds, fetcher_threads);
        }
        return absl::InvalidArgumentError(absl::StrCat(
            "[TABLE_OR_VIEW_NOT_FOUND] The table or view `", display(*parts),
            "` cannot be found (there are temporary views and files, as <format>.`<path>`, but no catalog). "
            "SQLSTATE: 42P01"));
    }

    // A temporary view is resolved where it is used, like a subquery aliased with its name, and with the views it
    // was created with in scope for names in it.
    std::optional<absl::StatusOr<RelPtr>> AstBuilder::build_temp_view(const sc::Read_NamedTable &nt,
                                                                      const std::optional<int64_t> plan_id) {
        if (!temp_views_) return std::nullopt;
        const auto parts = parse_identifier(nt.unparsed_identifier());
        if (!parts.ok() || parts->size() != 1) return std::nullopt;
        const auto it = temp_views_->find(absl::AsciiStrToLower(parts->front()));
        if (it == temp_views_->end()) return std::nullopt;

        auto outer = temp_views_;   // keeps the view alive while its own scope is current
        temp_views_ = it->second.scope;
        sc::Relation aliased;
        *aliased.mutable_subquery_alias()->mutable_input() = it->second.plan;
        aliased.mutable_subquery_alias()->set_alias(parts->front());
        auto built = build_rel(aliased);
        temp_views_ = std::move(outer);
        if (built.ok()) (*built)->plan_id = plan_id;
        return built;
    }

    // Spark Connect LocalRelation: the client's data, inline as an Arrow IPC stream
    static absl::StatusOr<std::shared_ptr<const catalog::DataSource>> get_local_relation(const sc::LocalRelation &lr) {
        if (!lr.has_data()) {
            return absl::UnimplementedError("a LocalRelation without data (schema only) is not supported yet");
        }
        auto buf = arrow::Buffer::FromString(lr.data());
        auto reader = arrow::ipc::RecordBatchStreamReader::Open(std::make_shared<arrow::io::BufferReader>(buf));
        if (!reader.ok()) return absl::InvalidArgumentError("LocalRelation data: " + reader.status().ToString());
        auto table = (*reader)->ToTable();
        if (!table.ok()) return absl::InvalidArgumentError("LocalRelation data: " + table.status().ToString());
        // the Arrow schema already carries the names and types of LocalRelation.schema (pyspark builds the batch from it)
        return catalog::DataSource::local_relation(*std::move(table));
    }

    absl::StatusOr<std::vector<OutputColumn>> AstBuilder::generate_columns(const catalog::DataSource &src) {
        std::vector<OutputColumn> out;
        for (const auto &[name, type, nullable] : src.schema()) {
            out.push_back(OutputColumn{
                .id = fresh_id(),
                .name = name,
                .type = type,
                .nullable = true, // like Spark: columns read from files are always nullable
            });
        }
        return out;
    }

    static absl::StatusOr<OutputColumn> column_by_id(const std::vector<OutputColumn> &columns, ColumnId id) {
        for (auto col : columns) {
            if (id == col.id) {
                return col;
            }
        }
        return absl::NotFoundError("column not found");
    }

    static absl::StatusOr<std::pair<SortDir, NullOrder>> sort_spec(const sc::Expression::SortOrder &s) {
        SortDir dir;
        switch (s.direction()) {
            case sc::Expression::SortOrder::SORT_DIRECTION_ASCENDING: dir = SortDir::Asc; break;
            case sc::Expression::SortOrder::SORT_DIRECTION_DESCENDING: dir = SortDir::Desc; break;
            default: return absl::InvalidArgumentError("unexpected sort direction");
        }
        switch (s.null_ordering()) {
            case sc::Expression::SortOrder::SORT_NULLS_FIRST: return std::pair{dir, NullOrder::First};
            case sc::Expression::SortOrder::SORT_NULLS_LAST: return std::pair{dir, NullOrder::Last};
            default: return absl::InvalidArgumentError("unexpected null ordering");
        }
    }

    // The state of resolving a SqlAggregate, as Spark's analyzer resolves Aggregate(grouping, select list): every
    // expression above the aggregate (select list, HAVING, ORDER BY) is built over its input, then aggregate calls
    // become their results and subexpressions equal to a grouping expression its key. A column left over is neither
    // grouped nor aggregated: an error.
    struct AstBuilder::SqlAggregation {
        AstBuilder &builder;
        const plan::SqlAggregate &query;
        std::vector<OutputColumn> input_cols;
        const Relation *inputs[1];
        std::vector<NamedExpr> keys;
        std::vector<AggCall> aggs;
        std::vector<OutputColumn> agg_cols;   // the aggregates as columns named agg#i, for expressions over them
        std::vector<std::pair<std::string, const sc::Expression *>> aliases;   // of the select list

        [[nodiscard]] Scope input_scope() const { return Scope{.cols = input_cols, .inputs = inputs}; }

        // the aliased expression, if `e` is a bare name that is a select alias and no input column
        // (spark.sql.groupByAliases; HAVING and ORDER BY can refer to aliases too)
        [[nodiscard]] const sc::Expression *alias_for(const sc::Expression &e) const {
            if (!e.has_unresolved_attribute() || e.unresolved_attribute().has_plan_id()) return nullptr;
            const auto parts = parse_identifier(e.unresolved_attribute().unparsed_identifier());
            if (!parts.ok() || parts->size() != 1 || input_scope().lookup(*parts).ok()) return nullptr;
            for (const auto &[name, aliased] : aliases) {
                if (absl::EqualsIgnoreCase(name, (*parts)[0])) return aliased;
            }
            return nullptr;
        }

        void inline_aliases(sc::Expression &e) const {
            if (const auto *aliased = alias_for(e)) {
                e = *aliased;
                return;
            }
            if (e.has_unresolved_function()) {
                for (auto &a : *e.mutable_unresolved_function()->mutable_arguments()) inline_aliases(a);
            } else if (e.has_cast()) {
                inline_aliases(*e.mutable_cast()->mutable_expr());
            }
        }

        static bool same_call(const AggCall &a, const AggCall &b) {
            return a.func == b.func && a.distinct == b.distinct &&
                   std::ranges::equal(a.args, b.args, [](const ExprPtr &x, const ExprPtr &y) { return ast::equal(*x, *y); });
        }

        // replaces each aggregate call in `e` by the column of its result, adding it to `aggs` (once)
        absl::Status hoist_aggregates(sc::Expression &e) {
            if (e.has_unresolved_function() && agg_func_from_name(e.unresolved_function().function_name())) {
                auto call = builder.build_agg_expr(e, input_scope());
                if (!call.ok()) return call.status();
                call->name = sql_name(e);
                size_t i = 0;
                while (i < aggs.size() && !same_call(aggs[i], *call)) ++i;
                if (i == aggs.size()) {
                    agg_cols.push_back(OutputColumn{.id = call->id, .name = absl::StrCat("agg#", i),
                                                    .type = call->type, .nullable = call->nullable});
                    aggs.push_back(*std::move(call));
                }
                e.Clear();
                e.mutable_unresolved_attribute()->set_unparsed_identifier(absl::StrCat("`agg#", i, "`"));
                return absl::OkStatus();
            }
            if (e.has_unresolved_function()) {
                for (auto &a : *e.mutable_unresolved_function()->mutable_arguments()) {
                    if (auto st = hoist_aggregates(a); !st.ok()) return st;
                }
            } else if (e.has_cast()) {
                return hoist_aggregates(*e.mutable_cast()->mutable_expr());
            } else if (e.has_alias()) {
                return hoist_aggregates(*e.mutable_alias()->mutable_expr());
            }
            return absl::OkStatus();
        }

        [[nodiscard]] absl::Status not_grouped(const ColumnId id) const {
            if (query.grouping_expressions().empty()) {
                return absl::InvalidArgumentError(
                    "[MISSING_GROUP_BY] The query does not include a GROUP BY clause. Add GROUP BY or turn it into the "
                    "window functions using OVER clauses. SQLSTATE: 42803");
            }
            std::string name = "?";
            for (const auto &c : input_cols) if (c.id == id) name = c.name;
            return absl::InvalidArgumentError(absl::StrCat(
                "[MISSING_AGGREGATION] The non-aggregating expression \"", name, "\" is based on columns which are not "
                "participating in the GROUP BY clause. Add the columns or the expression to the GROUP BY, aggregate the "
                "expression, or use \"any_value(", name, ")\" if you do not care which of the values within a group is "
                "returned. SQLSTATE: 42803"));
        }

        // replaces subexpressions equal to a grouping expression by its key; other columns must be aggregates
        [[nodiscard]] absl::Status ground(ExprPtr &x) const {
            for (const auto &k : keys) {
                if (ast::equal(*x, *k.expr)) {
                    x = expr(Reference{k.id}, k.expr->type, k.expr->nullable);
                    return absl::OkStatus();
                }
            }
            auto visitor = util::overloaded{
                [&](Reference &r) {
                    const bool aggregated = std::ranges::any_of(aggs, [&](const AggCall &a) { return a.id == r.id; });
                    return aggregated ? absl::OkStatus() : not_grouped(r.id);
                },
                [](Literal &) { return absl::OkStatus(); },
                [&](Unary &u) { return ground(u.expr); },
                [&](Binary &b) {
                    auto st = ground(b.lhs);
                    return st.ok() ? ground(b.rhs) : st;
                },
                [&](Cast &c) { return ground(c.expr); },
                [&](Coalesce &c) {
                    for (auto &a : c.args) {
                        if (auto st = ground(a); !st.ok()) return st;
                    }
                    return absl::OkStatus();
                },
            };
            return std::visit(visitor, x->node);
        }

        // `e` as an expression over the aggregate's output
        absl::StatusOr<ExprPtr> build(sc::Expression e) {
            if (auto st = hoist_aggregates(e); !st.ok()) return st;
            std::vector<OutputColumn> cols = input_cols;
            cols.insert(cols.end(), agg_cols.begin(), agg_cols.end());
            auto built = builder.build_expr(e, Scope{.cols = cols, .inputs = inputs});
            if (!built.ok()) return built.status();
            if (auto st = ground(*built); !st.ok()) return st;
            return built;
        }
    };

    // Aggregate(keys, aggregates) -> [Filter(HAVING)] -> Project(select list [+ hidden sort columns]) -> [Sort ->
    // [Project(select list)]]
    absl::StatusOr<RelPtr> AstBuilder::build_sql_aggregate(const plan::SqlAggregate &query,
                                                           const std::optional<int64_t> plan_id) {
        auto input = build_rel(query.input());
        if (!input.ok()) return input.status();
        SqlAggregation a{.builder = *this, .query = query, .input_cols = output_of(**input), .inputs = {input->get()}};
        for (const auto &e : query.select_expressions()) {
            if (e.has_alias() && e.alias().name_size() == 1) a.aliases.emplace_back(e.alias().name(0), &e.alias().expr());
        }

        for (const auto &g : query.grouping_expressions()) {
            const sc::Expression *key_expr = &g;
            if (const auto *aliased = a.alias_for(g)) {
                if (contains_aggregate_call(*aliased)) {
                    return absl::InvalidArgumentError(absl::StrCat(
                        "[GROUP_BY_AGGREGATE] Aggregate functions are not allowed in GROUP BY, but found ",
                        sql_name(*aliased), ". SQLSTATE: 42903"));
                }
                key_expr = aliased;
            }
            auto key = build_expr(*key_expr, a.input_scope());
            if (!key.ok()) return key.status();
            if (std::ranges::any_of(a.keys, [&](const NamedExpr &k) { return ast::equal(*k.expr, **key); })) continue;
            if (const auto *ref = std::get_if<Reference>(&(*key)->node)) {   // a column: keeps its id and qualifier
                auto col = column_by_id(a.input_cols, ref->id);
                if (!col.ok()) return col.status();
                a.keys.push_back(NamedExpr{col->id, col->name, *std::move(key), col->qualifier});
            } else {
                a.keys.push_back(NamedExpr{fresh_id(), sql_name(*key_expr), *std::move(key)});
            }
        }

        std::vector<NamedExpr> columns;
        for (const auto &e : query.select_expressions()) {
            if (e.has_unresolved_star()) {   // every input column, each of which must be grouped
                if (e.unresolved_star().has_unparsed_target()) return absl::UnimplementedError("qualified star");
                for (const auto &c : a.input_cols) {
                    ExprPtr ref = expr(Reference{c.id}, c.type, c.nullable);
                    if (auto st = a.ground(ref); !st.ok()) return st;
                    columns.push_back(NamedExpr{c.id, c.name, std::move(ref), c.qualifier});
                }
                continue;
            }
            if (e.has_alias() && e.alias().name_size() != 1) return absl::UnimplementedError("alias with multiple names");
            const sc::Expression &inner = e.has_alias() ? e.alias().expr() : e;
            auto built = a.build(inner);
            if (!built.ok()) return built.status();
            if (e.has_alias()) {
                columns.push_back(NamedExpr{fresh_id(), e.alias().name(0), *std::move(built)});
                continue;
            }
            // a grouping column selected as is keeps its identity; anything else is named like Spark names it
            if (const auto *ref = std::get_if<Reference>(&(*built)->node)) {
                const auto key = std::ranges::find_if(a.keys, [&](const NamedExpr &k) {
                    return k.id == ref->id && std::holds_alternative<Reference>(k.expr->node);
                });
                if (key != a.keys.end()) {
                    columns.push_back(NamedExpr{key->id, key->name, *std::move(built), key->qualifier});
                    continue;
                }
            }
            columns.push_back(NamedExpr{fresh_id(), sql_name(inner), *std::move(built)});
        }

        ExprPtr having;
        if (query.has_having()) {
            sc::Expression h = query.having();
            a.inline_aliases(h);
            auto built = a.build(std::move(h));
            if (!built.ok()) return built.status();
            if ((*built)->type != DataType::boolean()) {
                return absl::InvalidArgumentError("type error: the HAVING condition is not of boolean type");
            }
            having = *std::move(built);
        }

        // ORDER BY: a name of the select list is that output column (Spark resolves ORDER BY against it first);
        // otherwise an expression equal to a select item is that item, and anything else a hidden column
        const size_t n_out = columns.size();
        std::vector<SortKey> sort_keys;
        for (const auto &o : query.order()) {
            auto spec = sort_spec(o);
            if (!spec.ok()) return spec.status();
            const NamedExpr *target = nullptr;
            if (o.child().has_unresolved_attribute() && !o.child().unresolved_attribute().has_plan_id()) {
                const auto parts = parse_identifier(o.child().unresolved_attribute().unparsed_identifier());
                if (parts.ok() && parts->size() == 1) {
                    for (size_t i = 0; i < n_out && !target; ++i)
                        if (absl::EqualsIgnoreCase(columns[i].name, (*parts)[0])) target = &columns[i];
                }
            }
            if (!target) {
                sc::Expression k = o.child();
                a.inline_aliases(k);
                auto built = a.build(std::move(k));
                if (!built.ok()) return built.status();
                for (const auto &c : columns)
                    if (ast::equal(*c.expr, **built)) target = &c;
                if (!target) {
                    columns.push_back(NamedExpr{fresh_id(), absl::StrCat("sort#", columns.size() - n_out), *std::move(built)});
                    target = &columns.back();
                }
            }
            sort_keys.push_back(SortKey{expr(Reference{target->id}, target->expr->type, target->expr->nullable),
                                        spec->first, spec->second});
        }
        std::vector<NamedExpr> outputs;   // the select list over the sort, without the hidden columns
        if (columns.size() > n_out) {
            for (size_t i = 0; i < n_out; ++i) {
                const auto &c = columns[i];
                outputs.push_back(NamedExpr{c.id, c.name, expr(Reference{c.id}, c.expr->type, c.expr->nullable), c.qualifier});
            }
        }

        RelPtr rel = std::make_unique<Relation>(std::nullopt, Aggregate{*std::move(input), std::move(a.keys), std::move(a.aggs)});
        if (having) rel = std::make_unique<Relation>(std::nullopt, Filter{std::move(rel), std::move(having)});
        rel = std::make_unique<Relation>(std::nullopt, Project{std::move(rel), std::move(columns)});
        if (!sort_keys.empty()) rel = std::make_unique<Relation>(std::nullopt, Sort{std::move(rel), std::move(sort_keys)});
        if (!outputs.empty()) rel = std::make_unique<Relation>(std::nullopt, Project{std::move(rel), std::move(outputs)});
        rel->plan_id = plan_id;
        return rel;
    }

    // Spark's USING join: an equi-join on the named columns, followed by a projection that outputs each
    // using column once, then the remaining left columns, then the remaining right columns.
    absl::StatusOr<RelPtr> AstBuilder::build_using_join(RelPtr left, RelPtr right, const JoinType type,
            const google::protobuf::RepeatedPtrField<std::string> &using_columns, const std::optional<int64_t> plan_id) {
        // a Cross USING join behaves like an inner one (Spark treats Cross as InnerLike); it takes the default branches below
        const auto left_cols = output_of(*left);
        const auto right_cols = output_of(*right);

        // Like Spark, take the first column with a matching name on each side.
        auto find_col = [](const std::vector<OutputColumn> &cols, const std::string &name,
                           const char *side) -> absl::StatusOr<const OutputColumn *> {
            for (const auto &c : cols) {
                if (absl::EqualsIgnoreCase(c.name, name)) return &c;
            }
            return absl::InvalidArgumentError(absl::StrCat(
                "[UNRESOLVED_USING_COLUMN_FOR_JOIN] USING column '", name, "' cannot be resolved on the ", side, " side of the join"));
        };

        struct KeyPair {
            const OutputColumn *l;
            const OutputColumn *r;
        };
        std::vector<KeyPair> keys;
        ExprPtr condition;
        for (const auto &name : using_columns) {
            auto l = find_col(left_cols, name, "left");
            if (!l.ok()) return l.status();
            auto r = find_col(right_cols, name, "right");
            if (!r.ok()) return r.status();
            if (std::ranges::any_of(keys, [&](const KeyPair &k) { return k.l == *l; })) continue; // listed twice
            // compare both keys as their wider type
            ExprPtr lhs = expr(Reference{(*l)->id}, (*l)->type, (*l)->nullable);
            ExprPtr rhs = expr(Reference{(*r)->id}, (*r)->type, (*r)->nullable);
            ExprPtr *const operands[] = {&lhs, &rhs};
            if (auto common = coerce_to_common(operands, absl::StrCat("USING column '", name, "'")); !common.ok()) {
                return common.status();
            }
            const bool eq_nullable = lhs->nullable || rhs->nullable;
            auto eq = expr(Binary{BinOp::Eq, std::move(lhs), std::move(rhs)}, types::DataType::boolean(), eq_nullable);
            if (condition) {
                const bool nullable = condition->nullable || eq->nullable;
                condition = expr(Binary{BinOp::And, std::move(condition), std::move(eq)}, types::DataType::boolean(), nullable);
            } else {
                condition = std::move(eq);
            }
            keys.push_back({*l, *r});
        }

        auto join = std::make_unique<Relation>(std::nullopt, Join{std::move(left), std::move(right), type, std::move(condition)});
        // the join's output carries the outer-join nullability
        const auto join_cols = output_of(*join);

        std::vector<NamedExpr> cols;
        auto pass_through = [&](ColumnId id) -> absl::Status {
            auto c = column_by_id(join_cols, id);
            if (!c.ok()) return c.status();
            cols.push_back({c->id, c->name, expr(Reference{c->id}, c->type, c->nullable), c->qualifier});
            return absl::OkStatus();
        };
        auto is_key = [&](ColumnId id) {
            return std::ranges::any_of(keys, [&](const KeyPair &k) { return k.l->id == id || k.r->id == id; });
        };

        for (const auto &k : keys) {
            absl::Status s;
            switch (type) {
                case JoinType::RightOuter:
                    s = pass_through(k.r->id);
                    break;
                case JoinType::FullOuter: {
                    // like Spark: coalesce(l, r) of the wider type; the other join types keep the side's own type
                    ExprPtr l = expr(Reference{k.l->id}, k.l->type, true);
                    ExprPtr r = expr(Reference{k.r->id}, k.r->type, true);
                    ExprPtr *const operands[] = {&l, &r};
                    auto common = coerce_to_common(operands, "coalesce");
                    if (!common.ok()) return common.status();
                    std::vector<ExprPtr> args;
                    args.push_back(std::move(l));
                    args.push_back(std::move(r));
                    const bool nullable = k.l->nullable && k.r->nullable;
                    cols.push_back({fresh_id(), k.l->name, expr(Coalesce{std::move(args)}, *common, nullable), ""});
                    break;
                }
                default: // inner, left outer, semi, anti
                    s = pass_through(k.l->id);
                    break;
            }
            if (!s.ok()) return s;
        }
        for (const auto &c : left_cols) {
            if (is_key(c.id)) continue;
            if (auto s = pass_through(c.id); !s.ok()) return s;
        }
        if (type != JoinType::LeftSemi && type != JoinType::LeftAnti) {
            for (const auto &c : right_cols) {
                if (is_key(c.id)) continue;
                if (auto s = pass_through(c.id); !s.ok()) return s;
            }
        }

        return std::make_unique<Relation>(plan_id, Project{.input = std::move(join), .columns = std::move(cols)});
    }

    absl::StatusOr<RelPtr> AstBuilder::build_rel(const sc::Relation &rel) {
        std::optional<int64_t> plan_id = rel.common().has_plan_id() ? std::make_optional(rel.common().plan_id()) : std::nullopt;
        switch (rel.rel_type_case()) {
            case spark::connect::Relation::kRead:
            {
                if (rel.read().has_named_table()) {
                    if (auto view = build_temp_view(rel.read().named_table(), plan_id)) return *std::move(view);
                }
                auto ds = rel.read().has_named_table() ? get_named_table(rel.read().named_table(), fetcher_threads_)
                                                       : get_data_source(rel.read().data_source(), fetcher_threads_);
                if (!ds.ok()) return ds.status();

                auto cols = generate_columns(**ds);
                if (!cols.ok()) return cols.status();

                return std::make_unique<Relation>(plan_id, Read{.data_source = *ds, .output = *cols});
            }
            case spark::connect::Relation::kLocalRelation:
            {
                auto ds = get_local_relation(rel.local_relation());
                if (!ds.ok()) return ds.status();

                auto cols = generate_columns(**ds);
                if (!cols.ok()) return cols.status();

                return std::make_unique<Relation>(plan_id, Read{.data_source = *ds, .output = *cols});
            }
            case spark::connect::Relation::kRange: {
                // generated here as a local relation with a single non-nullable bigint column `id`, like Spark's
                const auto &rg = rel.range();
                const int64_t start = rg.has_start() ? rg.start() : 0;
                const int64_t end = rg.end();
                const int64_t step = rg.step();
                if (step == 0) return absl::InvalidArgumentError("range: step must not be 0");

                // the number of rows, ceil((end - start) / step) if positive; in 128 bits, so it cannot overflow
                const absl::int128 span = absl::int128(end) - start;
                absl::int128 n = 0;
                if ((step > 0 && span > 0) || (step < 0 && span < 0)) {
                    const absl::int128 s = step;
                    n = (span + s + (step > 0 ? -1 : 1)) / s;
                }
                if (n > kMaxLocalRangeRows) {
                    return absl::UnimplementedError(absl::StrCat("range: more than ", kMaxLocalRangeRows,
                                                                 " rows are not supported (generated locally)"));
                }
                const auto rows = static_cast<int64_t>(n);

                arrow::Int64Builder builder;
                if (auto st = builder.Reserve(rows); !st.ok()) return absl::InternalError(st.ToString());
                int64_t v = start;
                for (int64_t i = 0; i < rows; i++) {
                    builder.UnsafeAppend(v);
                    if (i + 1 < rows) v += step; // the last value is within [start, end): no step past it
                }
                std::shared_ptr<arrow::Array> ids;
                if (auto st = builder.Finish(&ids); !st.ok()) return absl::InternalError(st.ToString());
                auto table = arrow::Table::Make(
                    arrow::schema({arrow::field("id", arrow::int64(), /*nullable=*/false)}), {ids});

                auto ds = catalog::DataSource::local_relation(std::move(table));
                if (!ds.ok()) return ds.status();
                auto cols = generate_columns(**ds);
                if (!cols.ok()) return cols.status();
                (*cols)[0].nullable = false; // Spark's range id is not nullable
                return std::make_unique<Relation>(plan_id, Read{.data_source = *ds, .output = *cols});
            }
            case spark::connect::Relation::kSql: {
                // spark.sql(): parsed into the plan a DataFrame program would send, then resolved like one
                const auto &query = rel.sql();
                if (!query.args().empty() || !query.pos_args().empty() || !query.named_arguments().empty() ||
                    !query.pos_arguments().empty()) {
                    return absl::UnimplementedError("parameterized SQL queries are not supported");
                }
                auto parsed = sql::parse_query(query.query(), sql_options_);
                if (!parsed.ok()) return parsed.status();
                auto built = build_rel(*parsed);
                if (!built.ok()) return built.status();
                // columns of the resulting DataFrame refer to it by the SQL relation's plan id
                if (plan_id) (*built)->plan_id = plan_id;
                return built;
            }
            case spark::connect::Relation::kExtension: {
                plan::SqlAggregate aggregate;   // from the SQL translator
                if (rel.extension().UnpackTo(&aggregate)) return build_sql_aggregate(aggregate, plan_id);
                return absl::UnimplementedError(
                    absl::StrCat("relation extension '", rel.extension().type_url(), "' not implemented"));
            }
            case spark::connect::Relation::kCachedLocalRelation:
                return absl::UnimplementedError(
                    "CachedLocalRelation (createDataFrame data above spark.sql.session.localRelationCacheThreshold) is not supported");
            case spark::connect::Relation::kProject:
            {
                auto input = build_rel(rel.project().input());
                if (!input.ok()) return input.status();

                auto input_cols = output_of(**input);
                const Relation *inputs[] = {input->get()};
                const Scope scope{.cols = input_cols, .inputs = inputs};

                std::vector<NamedExpr> cols;
                for (auto &e : rel.project().expressions()) {
                    switch (e.expr_type_case()) {
                        case sc::Expression::kAlias: // renamed expression
                        {
                            const auto &a = e.alias();
                            if (a.name_size() != 1) {
                                return absl::UnimplementedError("alias with multiple names");
                            }
                            auto built_expr = build_expr(a.expr(), scope);
                            if (!built_expr.ok()) return built_expr.status();
                            cols.push_back(NamedExpr{fresh_id(), a.name(0), *std::move(built_expr)});
                            break;
                        }
                        case sc::Expression::kUnresolvedStar:
                            if (e.unresolved_star().has_unparsed_target()) {
                                return absl::UnimplementedError("qualified star");
                            }
                            for (const auto &c : input_cols) {
                                cols.push_back({c.id, c.name, expr(Reference{c.id}, c.type, c.nullable), c.qualifier});
                            }
                            break;
                        default: {
                            auto built_expr = build_expr(e, scope);
                            if (!built_expr.ok()) return built_expr.status();
                            if (const auto *ref = std::get_if<Reference>(&(*built_expr)->node)) {
                                const auto in = column_by_id(input_cols, ref->id);
                                if (!in.ok()) return in.status();
                                cols.push_back({in->id, in->name, *std::move(built_expr), in->qualifier});
                            } else {   // a computed column, named like Spark names it: "(a + 1)", "upper(s)"
                                cols.push_back(NamedExpr{fresh_id(), sql_name(e), *std::move(built_expr)});
                            }
                            break;
                        }
                    }
                }

                return std::make_unique<Relation>(plan_id, Project{.input = *std::move(input), .columns = std::move(cols)});
            }
            case spark::connect::Relation::kFilter: {
                auto input = build_rel(rel.filter().input());
                if (!input.ok()) return input.status();

                auto input_cols = output_of(**input);
                const Relation *inputs[] = {input->get()};
                auto built_cond = build_expr(rel.filter().condition(), Scope{.cols = input_cols, .inputs = inputs});
                if (!built_cond.ok()) return built_cond.status();
                if ((*built_cond)->type != types::DataType::boolean()) {
                    return absl::InvalidArgumentError("type error: filter condition is not a boolean");
                }

                return std::make_unique<Relation>(plan_id, Filter{.input = *std::move(input), .condition = *std::move(built_cond)});
            }
            case spark::connect::Relation::kJoin: {
                auto &j = rel.join();

                if (j.has_join_data_type()) return absl::UnimplementedError("joinWith (join_data_type) is not supported");

                auto left = build_rel(j.left());
                if (!left.ok()) return left.status();
                auto right = build_rel(j.right());
                if (!right.ok()) return right.status();

                JoinType join_type = JoinType::Inner;
                switch (j.join_type()) {
                    case spark::connect::Join_JoinType_JOIN_TYPE_INNER:
                        join_type = JoinType::Inner;
                        break;
                    case spark::connect::Join_JoinType_JOIN_TYPE_FULL_OUTER:
                        join_type = JoinType::FullOuter;
                        break;
                    case spark::connect::Join_JoinType_JOIN_TYPE_LEFT_OUTER:
                        join_type = JoinType::LeftOuter;
                        break;
                    case spark::connect::Join_JoinType_JOIN_TYPE_RIGHT_OUTER:
                        join_type = JoinType::RightOuter;
                        break;
                    case spark::connect::Join_JoinType_JOIN_TYPE_LEFT_ANTI:
                        join_type = JoinType::LeftAnti;
                        break;
                    case spark::connect::Join_JoinType_JOIN_TYPE_LEFT_SEMI:
                        join_type = JoinType::LeftSemi;
                        break;
                    case spark::connect::Join_JoinType_JOIN_TYPE_CROSS:
                        join_type = JoinType::Cross;
                        break;
                    case spark::connect::Join_JoinType_JOIN_TYPE_UNSPECIFIED:
                        return absl::InvalidArgumentError("join type not specified");
                    default:
                        return absl::UnimplementedError("unsupported join type");
                }

                if (j.using_columns_size() > 0) {
                    if (j.has_join_condition()) {
                        return absl::InvalidArgumentError("join cannot have both a condition and using columns");
                    }
                    return build_using_join(*std::move(left), *std::move(right), join_type, j.using_columns(), plan_id);
                }
                if (!j.has_join_condition()) {
                    // cross product, e.g. crossJoin() or join() without `on`; Spark allows this for every join type
                    return std::make_unique<Relation>(plan_id, Join{*std::move(left), *std::move(right), join_type, nullptr});
                }

                auto input_cols = output_of(**left);
                auto right_cols = output_of(**right);
                input_cols.insert(input_cols.end(), std::make_move_iterator(right_cols.begin()), std::make_move_iterator(right_cols.end()));
                const Relation *inputs[] = {left->get(), right->get()};

                auto condition = build_expr(j.join_condition(), Scope{.cols = input_cols, .inputs = inputs});
                if (!condition.ok()) return condition.status();

                if ((*condition)->type.id() != types::TypeId::Boolean) {
                    return absl::InvalidArgumentError("type error: join condition is not a boolean");
                }

                return std::make_unique<Relation>(plan_id, Join{*std::move(left), *std::move(right), join_type, *std::move(condition)});
            }
            case spark::connect::Relation::kSubqueryAlias: {
                auto &sa = rel.subquery_alias();
                if (sa.qualifier_size() > 0) {
                    return absl::UnimplementedError("SubqueryAlias with a multi-part qualifier");
                }
                auto input = build_rel(sa.input());
                if (!input.ok()) return input.status();
                return std::make_unique<Relation>(plan_id, SubqueryAlias{.input = *std::move(input), .alias = sa.alias()});
            }
            case spark::connect::Relation::kSort: {
                auto input = build_rel(rel.sort().input());
                if (!input.ok()) return input.status();

                const auto input_cols = output_of(**input);
                const Relation *inputs[] = {input->get()};
                // Like Spark (ResolveMissingReferences), a key over a projection may use columns it drops, as in
                // SELECT a FROM t ORDER BY b: the projection computes such a key as an extra column, the sort uses
                // it, and a projection above drops it again.
                auto *project = std::get_if<Project>(&(*input)->node);
                std::vector<OutputColumn> below_cols;
                const Relation *below[] = {project ? project->input.get() : nullptr};
                if (project) below_cols = output_of(*project->input);
                bool hidden = false;

                std::vector<SortKey> sort_keys;
                for (const auto &s : rel.sort().order()) {
                    auto expr = build_expr(s.child(), Scope{.cols = input_cols, .inputs = inputs});
                    if (!expr.ok() && project && absl::StartsWith(expr.status().message(), "[UNRESOLVED_COLUMN]")) {
                        auto missing = build_expr(s.child(), Scope{.cols = below_cols, .inputs = below});
                        if (missing.ok()) {
                            const ColumnId id = fresh_id();
                            ExprPtr ref = ast::expr(Reference{id}, (*missing)->type, (*missing)->nullable);
                            project->columns.push_back(NamedExpr{id, absl::StrCat("sort#", sort_keys.size()), *std::move(missing)});
                            expr = std::move(ref);
                            hidden = true;
                        }
                    }
                    if (!expr.ok()) return expr.status();

                    auto spec = sort_spec(s);
                    if (!spec.ok()) return spec.status();
                    sort_keys.push_back(SortKey{*std::move(expr), spec->first, spec->second});
                }
                if (!hidden) {
                    return std::make_unique<Relation>(plan_id, Sort{.input = *std::move(input), .keys = std::move(sort_keys)});
                }
                std::vector<NamedExpr> outputs;
                for (const auto &c : input_cols) {
                    outputs.push_back(NamedExpr{c.id, c.name, ast::expr(Reference{c.id}, c.type, c.nullable), c.qualifier});
                }
                auto sorted = std::make_unique<Relation>(std::nullopt, Sort{.input = *std::move(input), .keys = std::move(sort_keys)});
                return std::make_unique<Relation>(plan_id, Project{.input = std::move(sorted), .columns = std::move(outputs)});
            }
            case spark::connect::Relation::kLimit: {
                auto input = build_rel(rel.limit().input());
                if (!input.ok()) return input.status();
                auto lim = rel.limit().limit();
                if (lim < 0) {
                    return absl::InvalidArgumentError("Limit must be positive");
                }
                uint64_t limit = lim;
                return std::make_unique<Relation>(plan_id, Limit{.input = *std::move(input), .limit = limit});
            }
            case spark::connect::Relation::kOffset: {
                auto input = build_rel(rel.offset().input());
                if (!input.ok()) return input.status();
                auto off = rel.offset().offset();
                if (off < 0) {
                    return absl::InvalidArgumentError("Offset must not be negative");
                }
                uint64_t offset = off;
                return std::make_unique<Relation>(plan_id, Limit{
                    .input = *std::move(input),
                    .limit = std::nullopt,
                    .offset = offset,
                });
            }
            case spark::connect::Relation::kAggregate: {
                auto input = build_rel(rel.aggregate().input());
                if (!input.ok()) return input.status();

                auto input_cols = output_of(**input);
                const Relation *inputs[] = {input->get()};
                Scope scope{.cols = input_cols, .inputs = inputs};

                std::vector<NamedExpr> keys;
                std::vector<AggCall> aggs;

                for (const auto &ae : rel.aggregate().aggregate_expressions()) {
                    auto e = build_agg_expr(ae, scope);
                    if (!e.ok()) return e.status();
                    aggs.push_back(*std::move(e));
                }

                for (const auto &ge : rel.aggregate().grouping_expressions()) {
                    if (ge.expr_type_case() == sc::Expression::kAlias) { // a computed (or renamed) key: a new column
                        const auto &al = ge.alias();
                        if (al.name_size() != 1) {
                            return absl::UnimplementedError("alias with multiple names");
                        }
                        auto key = build_expr(al.expr(), scope);
                        if (!key.ok()) return key.status();
                        keys.push_back(NamedExpr{.id = fresh_id(), .name = al.name(0), .expr = *std::move(key)});
                        continue;
                    }
                    auto key = build_expr(ge, scope);
                    if (!key.ok()) return key.status();
                    const auto *ref = std::get_if<Reference>(&(*key)->node);
                    if (!ref) return absl::UnimplementedError("grouping expressions other than column references are not implemented");
                    auto col = column_by_id(input_cols, ref->id);
                    if (!col.ok()) return col.status();
                    keys.push_back(NamedExpr{.id = col->id, .name = col->name, .expr = *std::move(key), .qualifier = col->qualifier});
                }

                return std::make_unique<Relation>(plan_id, Aggregate{*std::move(input), std::move(keys), std::move(aggs)});
            }
            case spark::connect::Relation::kDeduplicate: {
                const auto &d = rel.deduplicate();
                if (d.within_watermark()) {
                    return absl::UnimplementedError("deduplicate within watermark is not implemented");
                }
                if (!d.all_columns_as_keys()) {
                    // dropDuplicates(subset): would keep first(...) of the other columns
                    return absl::UnimplementedError("deduplicate on a subset of the columns is not implemented");
                }
                auto input = build_rel(d.input());
                if (!input.ok()) return input.status();

                // distinct(): an aggregate grouping by every column, without aggregates
                std::vector<NamedExpr> keys;
                for (const auto &c : output_of(**input)) {
                    keys.push_back(NamedExpr{
                        .id = c.id,
                        .name = c.name,
                        .expr = expr(Reference{c.id}, c.type, c.nullable),
                        .qualifier = c.qualifier,
                    });
                }
                return std::make_unique<Relation>(plan_id, Aggregate{*std::move(input), std::move(keys), {}});
            }
            case spark::connect::Relation::kShowString:
                break;
            case spark::connect::Relation::kUnknown:
                break;
            case spark::connect::Relation::REL_TYPE_NOT_SET:
                break;
            default:
                break;
        }
        return absl::UnimplementedError(absl::StrCat("relation '", rel_case_name(rel), "' not implemented"));
    }
}
