// Spark SQL -> spark::connect::Relation: the unresolved plan a DataFrame program would send for the same query,
// built from the parse tree the way Spark's AstBuilder builds its LogicalPlan. Syntax only: names, types and
// functions are resolved later by plume_spark::AstBuilder, like for any other plan. Constructs without a
// translation yet are Unimplemented errors that name the construct and its position.

#include <algorithm>
#include <cmath>
#include <optional>
#include <string>
#include <unordered_set>
#include <vector>

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

#include "plume_spark/sql/literals.hpp"
#include "parse_driver.hpp"
#include "plume_spark/sql/parser.hpp"
#include "plume_spark/sql_aggregate.pb.h"

// `lhs = *std::move(rexpr)` for an absl::StatusOr, or return its error
#define SQL_ASSIGN_OR_RETURN(lhs, rexpr) SQL_ASSIGN_OR_RETURN_IMPL(SQL_CONCAT(sql_status_or_, __LINE__), lhs, rexpr)
#define SQL_ASSIGN_OR_RETURN_IMPL(tmp, lhs, rexpr) \
    auto tmp = (rexpr);                            \
    if (!tmp.ok()) return tmp.status();            \
    lhs = *std::move(tmp)
#define SQL_CONCAT(a, b) SQL_CONCAT_INNER(a, b)
#define SQL_CONCAT_INNER(a, b) a##b

namespace plume_spark::sql {

    namespace {
        namespace sc = ::spark::connect;
        using P = gen::SqlBaseParser;
        using Expr = sc::Expression;
        using Rel = sc::Relation;
        template <class T> using StatusOr = absl::StatusOr<T>;

        // ---- errors ----------------------------------------------------------------------------------------

        std::string position(const antlr4::ParserRuleContext *ctx) {
            const auto *t = ctx->getStart();
            return absl::StrCat("line ", t->getLine(), ", pos ", t->getCharPositionInLine());
        }

        absl::Status unsupported(const antlr4::ParserRuleContext *ctx, std::string_view what) {
            return absl::UnimplementedError(
                absl::StrCat(what, " is not supported in SQL queries yet (", position(ctx), ")"));
        }

        // the SQL text of `ctx` as written (getText() drops the whitespace between tokens)
        std::string original_text(antlr4::ParserRuleContext *ctx) {
            const auto *start = ctx->getStart();
            const auto *stop = ctx->getStop();
            if (!start || !stop || stop->getStopIndex() < start->getStartIndex()) return ctx->getText();
            return start->getInputStream()->getText(antlr4::misc::Interval(start->getStartIndex(), stop->getStopIndex()));
        }

        // ---- building blocks -------------------------------------------------------------------------------

        Expr call(std::string name, std::vector<Expr> args, const bool distinct = false) {
            Expr e;
            auto *f = e.mutable_unresolved_function();
            f->set_function_name(std::move(name));
            for (auto &a : args) *f->add_arguments() = std::move(a);
            if (distinct) f->set_is_distinct(true);
            return e;
        }

        Expr negate(Expr e) { return call("not", {std::move(e)}); }

        Expr lit_bool(const bool v) {
            Expr e;
            e.mutable_literal()->set_boolean(v);
            return e;
        }

        Expr lit_int(const int32_t v) {
            Expr e;
            e.mutable_literal()->set_integer(v);
            return e;
        }

        Expr lit_string(std::string v) {
            Expr e;
            e.mutable_literal()->set_string(std::move(v));
            return e;
        }

        // a name part as it goes into an unparsed identifier: backtick-quoted if it contains what
        // AstBuilder's identifier parser would split on
        std::string quote_part(const std::string &part) {
            if (!part.empty() && part.find_first_of(".`") == std::string::npos) return part;
            return absl::StrCat("`", absl::StrReplaceAll(part, {{"`", "``"}}), "`");
        }

        std::string unparsed_identifier(const std::vector<std::string> &parts) {
            std::vector<std::string> quoted;
            quoted.reserve(parts.size());
            for (const auto &p : parts) quoted.push_back(quote_part(p));
            return absl::StrJoin(quoted, ".");
        }

        // the last name part of an unparsed identifier: `a.b`.c -> c, t.`x.y` -> x.y
        std::string last_part(const std::string &unparsed) {
            std::string part;
            bool quoted = false;
            for (size_t i = 0; i < unparsed.size(); ++i) {
                const char c = unparsed[i];
                if (c == '`') {
                    if (quoted && i + 1 < unparsed.size() && unparsed[i + 1] == '`') {
                        part += '`';
                        ++i;
                    } else {
                        quoted = !quoted;
                    }
                } else if (c == '.' && !quoted) {
                    part.clear();
                } else {
                    part += c;
                }
            }
            return part;
        }

        Expr attribute(const std::vector<std::string> &parts) {
            Expr e;
            e.mutable_unresolved_attribute()->set_unparsed_identifier(unparsed_identifier(parts));
            return e;
        }

        // the value of an integer literal, also a negated one (-5 parses as negative(5) or as the literal -5)
        std::optional<int64_t> integer_value(const Expr &e) {
            if (e.has_literal()) {
                const auto &l = e.literal();
                if (l.has_integer()) return l.integer();
                if (l.has_long_()) return l.long_();
                return std::nullopt;
            }
            if (e.has_unresolved_function() && e.unresolved_function().function_name() == "negative" &&
                e.unresolved_function().arguments_size() == 1) {
                if (auto v = integer_value(e.unresolved_function().arguments(0))) return -*v;
            }
            return std::nullopt;
        }

        // Spark's aggregate functions, to tell an aggregating query (not supported yet) from a projection
        bool is_aggregate_function(const std::string &name) {
            static const std::unordered_set<std::string_view> kAggregates = {
                "any", "any_value", "approx_count_distinct", "approx_percentile", "array_agg", "avg", "bit_and",
                "bit_or", "bit_xor", "bool_and", "bool_or", "collect_list", "collect_set", "corr", "count",
                "count_if", "count_min_sketch", "covar_pop", "covar_samp", "every", "first", "first_value",
                "grouping", "grouping_id", "histogram_numeric", "kurtosis", "last", "last_value", "listagg",
                "max", "max_by", "mean", "median", "min", "min_by", "mode", "percentile", "percentile_approx",
                "regr_avgx", "regr_avgy", "regr_count", "regr_intercept", "regr_r2", "regr_slope", "regr_sxx",
                "regr_sxy", "regr_syy", "skewness", "some", "std", "stddev", "stddev_pop", "stddev_samp",
                "string_agg", "sum", "try_avg", "try_sum", "var_pop", "var_samp", "variance",
            };
            return kAggregates.contains(name);
        }

        // ---- identifiers -----------------------------------------------------------------------------------

        // `a``b` -> a`b, "a""b" -> a"b
        std::string unquote(const std::string &token, const char quote) {
            const std::string inner = token.substr(1, token.size() - 2);
            const std::string q(1, quote);
            return absl::StrReplaceAll(inner, {{q + q, q}});
        }

        StatusOr<std::string> strict_identifier(P::StrictIdentifierContext *ctx) {
            if (auto *q = dynamic_cast<P::QuotedIdentifierAlternativeContext *>(ctx)) {
                auto *qi = q->quotedIdentifier();
                if (auto *bt = qi->BACKQUOTED_IDENTIFIER()) return unquote(bt->getText(), '`');
                return unquote(qi->DOUBLEQUOTED_STRING()->getText(), '"');
            }
            if (dynamic_cast<P::IdentifierLiteralContext *>(ctx)) return unsupported(ctx, "IDENTIFIER('...')");
            return ctx->getText();   // an unquoted identifier or a non-reserved keyword, as written
        }

        StatusOr<std::string> identifier(P::IdentifierContext *ctx) {
            if (auto *s = ctx->strictIdentifier()) return strict_identifier(s);
            return ctx->getText();   // strictNonReserved: a keyword usable as a name
        }

        StatusOr<std::string> identifier(P::ErrorCapturingIdentifierContext *ctx) {
            if (dynamic_cast<P::ErrorIdentContext *>(ctx->errorCapturingIdentifierExtra())) {
                const std::string text = original_text(ctx);
                return absl::InvalidArgumentError(absl::StrCat(
                    "[INVALID_IDENTIFIER] The unquoted identifier ", text, " is invalid and must be back quoted as: `",
                    text, "`. SQLSTATE: 42602 (", position(ctx), ")"));
            }
            return identifier(ctx->identifier());
        }

        StatusOr<std::vector<std::string>> multipart_identifier(P::MultipartIdentifierContext *ctx) {
            std::vector<std::string> parts;
            for (auto *p : ctx->errorCapturingIdentifier()) {
                SQL_ASSIGN_OR_RETURN(auto part, identifier(p));
                parts.push_back(std::move(part));
            }
            return parts;
        }

        StatusOr<std::vector<std::string>> identifier_list(P::IdentifierListContext *ctx) {
            std::vector<std::string> names;
            for (auto *i : ctx->identifierSeq()->errorCapturingIdentifier()) {
                SQL_ASSIGN_OR_RETURN(auto name, identifier(i));
                names.push_back(std::move(name));
            }
            return names;
        }

        StatusOr<std::vector<std::string>> qualified_name(P::QualifiedNameContext *ctx) {
            std::vector<std::string> parts;
            for (auto *i : ctx->identifier()) {
                SQL_ASSIGN_OR_RETURN(auto part, identifier(i));
                parts.push_back(std::move(part));
            }
            return parts;
        }

        // ---- literals --------------------------------------------------------------------------------------

        StatusOr<std::string> string_literal(P::StringLitContext *ctx) {
            std::string out;
            for (auto *s : ctx->singleStringLit()) {   // 'a' 'b' is 'ab'
                auto *lit = s->singleStringLitWithoutMarker();
                if (!lit) return unsupported(s, "a parameter marker");
                out += unescape_sql_string(lit->getStart()->getText());
            }
            return out;
        }

        absl::Status out_of_range(antlr4::ParserRuleContext *ctx, std::string_view type, std::string_view min,
                                  std::string_view max) {
            return absl::InvalidArgumentError(absl::StrCat(
                "[INVALID_NUMERIC_LITERAL_RANGE] Numeric literal ", ctx->getText(), " is outside the valid range for ",
                type, " with minimum value of ", min, " and maximum value of ", max, ". SQLSTATE: 22003 (",
                position(ctx), ")"));
        }

        Expr decimal_literal(std::string value) {
            Expr e;
            e.mutable_literal()->mutable_decimal()->set_value(std::move(value));   // precision and scale from the value
            return e;
        }

        // Typed like Spark: an integer is an int, else a bigint, else a decimal; 1.5 is a decimal and 1.5E0 a
        // double (unless spark.sql.legacy.exponentLiteralAsDecimal.enabled); suffixes L S Y D F BD fix the type.
        StatusOr<Expr> number(P::NumberContext *ctx) {
            const std::string text = ctx->getText();   // with its sign, e.g. -12L
            const auto strip = [&](size_t n) { return text.substr(0, text.size() - n); };
            Expr e;
            auto *l = e.mutable_literal();
            if (dynamic_cast<P::IntegerLiteralContext *>(ctx)) {
                int32_t i;
                int64_t v;
                if (absl::SimpleAtoi(text, &i)) l->set_integer(i);
                else if (absl::SimpleAtoi(text, &v)) l->set_long_(v);
                else return decimal_literal(text);
            } else if (dynamic_cast<P::BigIntLiteralContext *>(ctx)) {
                int64_t v;
                if (!absl::SimpleAtoi(strip(1), &v))
                    return out_of_range(ctx, "bigint", "-9223372036854775808", "9223372036854775807");
                l->set_long_(v);
            } else if (dynamic_cast<P::SmallIntLiteralContext *>(ctx)) {
                int32_t v;
                if (!absl::SimpleAtoi(strip(1), &v) || v < INT16_MIN || v > INT16_MAX)
                    return out_of_range(ctx, "smallint", "-32768", "32767");
                l->set_short_(v);
            } else if (dynamic_cast<P::TinyIntLiteralContext *>(ctx)) {
                int32_t v;
                if (!absl::SimpleAtoi(strip(1), &v) || v < INT8_MIN || v > INT8_MAX)
                    return out_of_range(ctx, "tinyint", "-128", "127");
                l->set_byte(v);
            } else if (dynamic_cast<P::DoubleLiteralContext *>(ctx) || dynamic_cast<P::ExponentLiteralContext *>(ctx)) {
                const bool suffixed = dynamic_cast<P::DoubleLiteralContext *>(ctx) != nullptr;
                double v;
                if (!absl::SimpleAtod(suffixed ? strip(1) : text, &v) || std::isinf(v))
                    return out_of_range(ctx, "double", "-1.7976931348623157E+308", "1.7976931348623157E+308");
                l->set_double_(v);
            } else if (dynamic_cast<P::FloatLiteralContext *>(ctx)) {
                float v;
                if (!absl::SimpleAtof(strip(1), &v) || std::isinf(v))
                    return out_of_range(ctx, "float", "-3.4028235E+38", "3.4028235E+38");
                l->set_float_(v);
            } else if (dynamic_cast<P::BigDecimalLiteralContext *>(ctx)) {
                return decimal_literal(strip(2));
            } else {   // decimalLiteral, legacyDecimalLiteral
                return decimal_literal(text);
            }
            return e;
        }

        StatusOr<Expr> typed_literal(P::TypeConstructorContext *ctx) {
            auto *type = ctx->literalType();
            const std::string value = unescape_sql_string(ctx->singleStringLitWithoutMarker()->getStart()->getText());
            if (type->DATE()) {
                SQL_ASSIGN_OR_RETURN(const int32_t days, parse_date_literal(value));
                Expr e;
                e.mutable_literal()->set_date(days);
                return e;
            }
            if (type->unsupportedType) {
                return absl::InvalidArgumentError(absl::StrCat(
                    "[UNSUPPORTED_TYPED_LITERAL] Literals of the type ", absl::AsciiStrToUpper(type->getText()),
                    " are not supported. SQLSTATE: 0A000 (", position(ctx), ")"));
            }
            return unsupported(ctx, absl::StrCat(absl::AsciiStrToUpper(type->getText()), " literals"));
        }

        StatusOr<Expr> constant(P::ConstantContext *ctx) {
            if (dynamic_cast<P::NullLiteralContext *>(ctx)) {
                Expr e;
                e.mutable_literal()->mutable_null()->mutable_null();
                return e;
            }
            if (auto *b = dynamic_cast<P::BooleanLiteralContext *>(ctx)) return lit_bool(b->booleanValue()->TRUE() != nullptr);
            if (auto *n = dynamic_cast<P::NumericLiteralContext *>(ctx)) return number(n->number());
            if (auto *s = dynamic_cast<P::StringLiteralContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto value, string_literal(s->stringLit()));
                return lit_string(std::move(value));
            }
            if (auto *t = dynamic_cast<P::TypeConstructorContext *>(ctx)) return typed_literal(t);
            if (dynamic_cast<P::IntervalLiteralContext *>(ctx)) return unsupported(ctx, "INTERVAL literals");
            return unsupported(ctx, "parameter markers");
        }

        // ---- expressions -----------------------------------------------------------------------------------

        StatusOr<Expr> expression(P::ExpressionContext *ctx);
        StatusOr<Expr> boolean_expression(P::BooleanExpressionContext *ctx);
        StatusOr<Expr> value_expression(P::ValueExpressionContext *ctx);
        StatusOr<Expr> primary_expression(P::PrimaryExpressionContext *ctx);

        StatusOr<Expr::SortOrder> sort_item(P::SortItemContext *ctx) {
            Expr::SortOrder s;
            SQL_ASSIGN_OR_RETURN(*s.mutable_child(), expression(ctx->expression()));
            const bool desc = ctx->ordering && ctx->ordering->getType() == P::DESC;
            s.set_direction(desc ? Expr::SortOrder::SORT_DIRECTION_DESCENDING : Expr::SortOrder::SORT_DIRECTION_ASCENDING);
            // Spark's default: nulls first ascending, last descending
            const bool nulls_first = ctx->nullOrder ? ctx->nullOrder->getType() == P::FIRST : !desc;
            s.set_null_ordering(nulls_first ? Expr::SortOrder::SORT_NULLS_FIRST : Expr::SortOrder::SORT_NULLS_LAST);
            return s;
        }

        StatusOr<Expr> cast(P::ExpressionContext *value, P::DataTypeContext *type, const bool try_cast) {
            Expr e;
            auto *c = e.mutable_cast();
            SQL_ASSIGN_OR_RETURN(*c->mutable_expr(), expression(value));
            c->set_type_str(original_text(type));   // Spark parses the type string itself
            if (try_cast) c->set_eval_mode(Expr::Cast::EVAL_MODE_TRY);
            return e;
        }

        StatusOr<Expr> function_call(P::FunctionCallContext *ctx) {
            if (ctx->windowSpec()) return unsupported(ctx, "window functions (OVER)");
            if (ctx->WITHIN()) return unsupported(ctx, "WITHIN GROUP");
            if (ctx->where) return unsupported(ctx, "aggregate FILTER (WHERE ...)");
            if (ctx->nullsOption) return unsupported(ctx, "IGNORE NULLS / RESPECT NULLS");

            auto *fn = ctx->functionName();
            std::string name;
            if (auto *q = fn->qualifiedName()) {
                SQL_ASSIGN_OR_RETURN(auto parts, qualified_name(q));
                if (parts.size() != 1) return unsupported(fn, "qualified function names");
                name = std::move(parts[0]);
            } else if (fn->expression()) {
                return unsupported(fn, "IDENTIFIER(...) function names");
            } else {
                name = fn->getText();   // IDENTIFIER, FILTER, LEFT, RIGHT
            }
            name = absl::AsciiStrToLower(name);   // resolved case-insensitively; plume compares lower case

            const bool distinct = ctx->setQuantifier() && ctx->setQuantifier()->DISTINCT();
            std::vector<Expr> args;
            for (auto *a : ctx->functionArgument()) {
                if (auto *named = a->namedArgumentExpression()) {
                    Expr e;
                    auto *n = e.mutable_named_argument_expression();
                    SQL_ASSIGN_OR_RETURN(auto key, identifier(named->key));
                    n->set_key(std::move(key));
                    SQL_ASSIGN_OR_RETURN(*n->mutable_value(), expression(named->value));
                    args.push_back(std::move(e));
                    continue;
                }
                SQL_ASSIGN_OR_RETURN(auto arg, expression(a->expression()));
                args.push_back(std::move(arg));
            }
            // count(*) is count(1), like in Spark's parser
            if (name == "count" && !distinct && args.size() == 1 && args[0].has_unresolved_star() &&
                !args[0].unresolved_star().has_unparsed_target()) {
                args[0] = lit_int(1);
            }
            return call(std::move(name), std::move(args), distinct);
        }

        // CASE WHEN c1 THEN v1 ... ELSE e END -> when(c1, v1, ..., e), as F.when(...).otherwise(...) sends it;
        // CASE x WHEN a THEN ... compares x == a in each branch
        StatusOr<Expr> case_when(const std::vector<P::WhenClauseContext *> &whens, P::ExpressionContext *value,
                                 P::ExpressionContext *otherwise) {
            std::optional<Expr> subject;
            if (value) {
                SQL_ASSIGN_OR_RETURN(subject, expression(value));
            }
            std::vector<Expr> args;
            for (auto *w : whens) {
                SQL_ASSIGN_OR_RETURN(auto condition, expression(w->condition));
                if (subject) condition = call("==", {*subject, std::move(condition)});
                args.push_back(std::move(condition));
                SQL_ASSIGN_OR_RETURN(auto result, expression(w->result));
                args.push_back(std::move(result));
            }
            if (otherwise) {
                SQL_ASSIGN_OR_RETURN(auto e, expression(otherwise));
                args.push_back(std::move(e));
            }
            return call("when", std::move(args));
        }

        StatusOr<Expr> primary_expression(P::PrimaryExpressionContext *ctx) {
            if (auto *c = dynamic_cast<P::ConstantDefaultContext *>(ctx)) return constant(c->constant());
            if (auto *c = dynamic_cast<P::ColumnReferenceContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto name, identifier(c->identifier()));
                return attribute({std::move(name)});
            }
            if (auto *d = dynamic_cast<P::DereferenceContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto field, identifier(d->fieldName));
                SQL_ASSIGN_OR_RETURN(auto base, primary_expression(d->base));
                if (base.has_unresolved_attribute()) {   // a.b.c: one multi-part name, like Spark's parser
                    Expr e = std::move(base);
                    auto *ua = e.mutable_unresolved_attribute();
                    ua->set_unparsed_identifier(absl::StrCat(ua->unparsed_identifier(), ".", quote_part(field)));
                    return e;
                }
                Expr e;   // a field of a computed value
                *e.mutable_unresolved_extract_value()->mutable_child() = std::move(base);
                *e.mutable_unresolved_extract_value()->mutable_extraction() = lit_string(std::move(field));
                return e;
            }
            if (auto *p = dynamic_cast<P::ParenthesizedExpressionContext *>(ctx)) return expression(p->expression());
            if (auto *f = dynamic_cast<P::FunctionCallContext *>(ctx)) return function_call(f);
            if (auto *s = dynamic_cast<P::StarContext *>(ctx)) {
                if (s->exceptClause()) return unsupported(ctx, "* EXCEPT");
                Expr e;
                auto *star = e.mutable_unresolved_star();
                if (auto *q = s->qualifiedName()) {
                    SQL_ASSIGN_OR_RETURN(auto parts, qualified_name(q));
                    star->set_unparsed_target(absl::StrCat(unparsed_identifier(parts), ".*"));
                }
                return e;
            }
            if (auto *c = dynamic_cast<P::CastContext *>(ctx)) return cast(c->expression(), c->dataType(), c->TRY_CAST() != nullptr);
            if (auto *c = dynamic_cast<P::CastByColonContext *>(ctx)) {   // x::type, with x a primary expression
                Expr e;
                auto *cast_expr = e.mutable_cast();
                SQL_ASSIGN_OR_RETURN(*cast_expr->mutable_expr(), primary_expression(c->primaryExpression()));
                cast_expr->set_type_str(original_text(c->dataType()));
                return e;
            }
            if (auto *c = dynamic_cast<P::SearchedCaseContext *>(ctx)) return case_when(c->whenClause(), nullptr, c->elseExpression);
            if (auto *c = dynamic_cast<P::SimpleCaseContext *>(ctx)) return case_when(c->whenClause(), c->value, c->elseExpression);
            if (auto *s = dynamic_cast<P::SubscriptContext *>(ctx)) {
                Expr e;
                auto *ev = e.mutable_unresolved_extract_value();
                SQL_ASSIGN_OR_RETURN(*ev->mutable_child(), primary_expression(s->value));
                SQL_ASSIGN_OR_RETURN(*ev->mutable_extraction(), value_expression(s->index));
                return e;
            }
            if (auto *c = dynamic_cast<P::CurrentLikeContext *>(ctx)) return call(absl::AsciiStrToLower(c->name->getText()), {});
            // FIRST(x [IGNORE NULLS]) and friends: the ignore-nulls flag is a second argument
            const auto first_like = [&](std::string name, P::ExpressionContext *arg, bool ignore_nulls) -> StatusOr<Expr> {
                SQL_ASSIGN_OR_RETURN(auto e, expression(arg));
                return call(std::move(name), {std::move(e), lit_bool(ignore_nulls)});
            };
            if (auto *f = dynamic_cast<P::FirstContext *>(ctx)) return first_like("first", f->expression(), f->IGNORE() != nullptr);
            if (auto *f = dynamic_cast<P::LastContext *>(ctx)) return first_like("last", f->expression(), f->IGNORE() != nullptr);
            if (auto *f = dynamic_cast<P::Any_valueContext *>(ctx)) return first_like("any_value", f->expression(), f->IGNORE() != nullptr);
            if (auto *p = dynamic_cast<P::PositionContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto substr, value_expression(p->substr));
                SQL_ASSIGN_OR_RETURN(auto str, value_expression(p->str));
                return call("position", {std::move(substr), std::move(str)});
            }
            if (auto *x = dynamic_cast<P::ExtractContext *>(ctx)) {   // EXTRACT(YEAR FROM d) -> extract('YEAR', d)
                SQL_ASSIGN_OR_RETURN(auto source, value_expression(x->source));
                return call("extract", {lit_string(x->field->getText()), std::move(source)});
            }
            if (auto *s = dynamic_cast<P::SubstringContext *>(ctx)) {
                std::vector<Expr> args;
                for (auto *v : {s->str, s->pos, s->len}) {
                    if (!v) continue;
                    SQL_ASSIGN_OR_RETURN(auto e, value_expression(v));
                    args.push_back(std::move(e));
                }
                return call("substring", std::move(args));
            }
            if (auto *t = dynamic_cast<P::TrimContext *>(ctx)) {   // TRIM([BOTH|LEADING|TRAILING] [chars] FROM s)
                std::string name = "trim";   // trim/ltrim/rtrim(s[, chars]), as Spark's StringTrim[Left|Right]
                if (t->trimOption && t->trimOption->getType() == P::LEADING) name = "ltrim";
                if (t->trimOption && t->trimOption->getType() == P::TRAILING) name = "rtrim";
                std::vector<Expr> args;
                SQL_ASSIGN_OR_RETURN(auto src, value_expression(t->srcStr));
                args.push_back(std::move(src));
                if (t->trimStr) {
                    SQL_ASSIGN_OR_RETURN(auto chars, value_expression(t->trimStr));
                    args.push_back(std::move(chars));
                }
                return call(std::move(name), std::move(args));
            }
            if (auto *o = dynamic_cast<P::OverlayContext *>(ctx)) {
                std::vector<Expr> args;
                for (auto *v : {o->input, o->replace, o->position, o->length}) {
                    if (!v) continue;
                    SQL_ASSIGN_OR_RETURN(auto e, value_expression(v));
                    args.push_back(std::move(e));
                }
                return call("overlay", std::move(args));
            }
            if (dynamic_cast<P::SubqueryExpressionContext *>(ctx)) return unsupported(ctx, "scalar subqueries");
            if (dynamic_cast<P::LambdaContext *>(ctx)) return unsupported(ctx, "lambda functions");
            if (dynamic_cast<P::StructContext *>(ctx)) return unsupported(ctx, "STRUCT(...)");
            if (dynamic_cast<P::RowConstructorContext *>(ctx)) return unsupported(ctx, "row constructors");
            return unsupported(ctx, absl::StrCat("the expression '", original_text(ctx), "'"));
        }

        StatusOr<Expr> value_expression(P::ValueExpressionContext *ctx) {
            if (auto *d = dynamic_cast<P::ValueExpressionDefaultContext *>(ctx)) return primary_expression(d->primaryExpression());
            if (auto *u = dynamic_cast<P::ArithmeticUnaryContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto value, value_expression(u->valueExpression()));
                switch (u->operator_->getType()) {
                    case P::MINUS: return call("negative", {std::move(value)});
                    case P::PLUS: return call("positive", {std::move(value)});
                    default: return call("~", {std::move(value)});   // TILDE
                }
            }
            if (auto *b = dynamic_cast<P::ArithmeticBinaryContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto left, value_expression(b->left));
                SQL_ASSIGN_OR_RETURN(auto right, value_expression(b->right));
                std::string name;
                switch (b->operator_->getType()) {
                    case P::ASTERISK: name = "*"; break;
                    case P::SLASH: name = "/"; break;
                    case P::PERCENT: name = "%"; break;
                    case P::DIV: name = "div"; break;
                    case P::PLUS: name = "+"; break;
                    case P::MINUS: name = "-"; break;
                    case P::CONCAT_PIPE: name = "concat"; break;
                    case P::AMPERSAND: name = "&"; break;
                    case P::HAT: name = "^"; break;
                    case P::PIPE: name = "|"; break;
                    default: return unsupported(ctx, absl::StrCat("the operator ", b->operator_->getText()));
                }
                return call(std::move(name), {std::move(left), std::move(right)});
            }
            if (auto *s = dynamic_cast<P::ShiftExpressionContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto left, value_expression(s->left));
                SQL_ASSIGN_OR_RETURN(auto right, value_expression(s->right));
                auto *op = s->shiftOperator();
                const char *name = op->SHIFT_LEFT() ? "shiftleft" : op->SHIFT_RIGHT() ? "shiftright" : "shiftrightunsigned";
                return call(name, {std::move(left), std::move(right)});
            }
            if (auto *c = dynamic_cast<P::ComparisonContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto left, value_expression(c->left));
                SQL_ASSIGN_OR_RETURN(auto right, value_expression(c->right));
                auto *op = c->comparisonOperator();
                if (op->NEQ() || op->NEQJ()) return negate(call("==", {std::move(left), std::move(right)}));   // <>, !=
                const char *name = op->EQ() ? "==" : op->LT() ? "<" : op->LTE() ? "<=" : op->GT() ? ">"
                                 : op->GTE() ? ">=" : "<=>";
                return call(name, {std::move(left), std::move(right)});
            }
            return unsupported(ctx, absl::StrCat("the expression '", original_text(ctx), "'"));
        }

        // `value` followed by a predicate: BETWEEN, IN, LIKE, IS ...
        StatusOr<Expr> predicate(Expr value, P::PredicateContext *ctx) {
            const bool negated = ctx->errorCapturingNot() != nullptr;
            const auto maybe_not = [negated](Expr e) { return negated ? negate(std::move(e)) : e; };
            switch (ctx->kind->getType()) {
                case P::BETWEEN: {   // as Spark's parser: value >= lower AND value <= upper
                    SQL_ASSIGN_OR_RETURN(auto lower, value_expression(ctx->lower));
                    SQL_ASSIGN_OR_RETURN(auto upper, value_expression(ctx->upper));
                    return maybe_not(call("and", {call(">=", {value, std::move(lower)}),
                                                  call("<=", {value, std::move(upper)})}));
                }
                case P::IN: {
                    if (ctx->query()) return unsupported(ctx, "IN (subquery)");
                    std::vector<Expr> args{std::move(value)};
                    for (auto *e : ctx->expression()) {
                        SQL_ASSIGN_OR_RETURN(auto item, expression(e));
                        args.push_back(std::move(item));
                    }
                    return maybe_not(call("in", std::move(args)));
                }
                case P::RLIKE: {
                    SQL_ASSIGN_OR_RETURN(auto pattern, value_expression(ctx->pattern));
                    return maybe_not(call("rlike", {std::move(value), std::move(pattern)}));
                }
                case P::LIKE:
                case P::ILIKE: {
                    if (ctx->quantifier) return unsupported(ctx, "LIKE ANY / LIKE ALL");
                    const std::string name = ctx->kind->getType() == P::LIKE ? "like" : "ilike";
                    SQL_ASSIGN_OR_RETURN(auto pattern, value_expression(ctx->pattern));
                    std::vector<Expr> args{std::move(value), std::move(pattern)};
                    if (ctx->escapeChar) {
                        SQL_ASSIGN_OR_RETURN(auto escape, string_literal(ctx->escapeChar));
                        if (escape.size() != 1) {
                            return absl::InvalidArgumentError(absl::StrCat(
                                "[INVALID_ESCAPE_CHAR] The escape character must be a string literal of length one, "
                                "but got '", escape, "'. SQLSTATE: 42604 (", position(ctx), ")"));
                        }
                        args.push_back(lit_string(std::move(escape)));
                    }
                    return maybe_not(call(name, std::move(args)));
                }
                case P::NULL_:
                    return call(negated ? "isnotnull" : "isnull", {std::move(value)});
                case P::TRUE:
                case P::FALSE:   // IS [NOT] TRUE: null-safe equality, like Spark
                    return maybe_not(call("<=>", {std::move(value), lit_bool(ctx->kind->getType() == P::TRUE)}));
                case P::UNKNOWN:
                    return call(negated ? "isnotnull" : "isnull", {std::move(value)});
                case P::DISTINCT: {   // IS [NOT] DISTINCT FROM
                    SQL_ASSIGN_OR_RETURN(auto right, value_expression(ctx->right));
                    auto same = call("<=>", {std::move(value), std::move(right)});
                    return negated ? same : negate(std::move(same));
                }
                default:
                    return unsupported(ctx, absl::StrCat("the predicate '", original_text(ctx), "'"));
            }
        }

        StatusOr<Expr> boolean_expression(P::BooleanExpressionContext *ctx) {
            if (auto *p = dynamic_cast<P::PredicatedContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto value, value_expression(p->valueExpression()));
                if (!p->predicate()) return value;
                return predicate(std::move(value), p->predicate());
            }
            if (auto *b = dynamic_cast<P::LogicalBinaryContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto left, boolean_expression(b->left));
                SQL_ASSIGN_OR_RETURN(auto right, boolean_expression(b->right));
                return call(b->operator_->getType() == P::AND ? "and" : "or", {std::move(left), std::move(right)});
            }
            if (auto *n = dynamic_cast<P::LogicalNotContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto e, boolean_expression(n->booleanExpression()));
                return negate(std::move(e));
            }
            if (dynamic_cast<P::ExistsContext *>(ctx)) return unsupported(ctx, "EXISTS (subquery)");
            return unsupported(ctx, absl::StrCat("the expression '", original_text(ctx), "'"));
        }

        StatusOr<Expr> expression(P::ExpressionContext *ctx) { return boolean_expression(ctx->booleanExpression()); }

        // whether the parse tree under `t` calls an aggregate function (not looking into subqueries)
        bool contains_aggregate(antlr4::tree::ParseTree *t) {
            if (dynamic_cast<P::QueryContext *>(t)) return false;
            if (auto *f = dynamic_cast<P::FunctionCallContext *>(t); f && !f->windowSpec()) {
                if (auto *q = f->functionName()->qualifiedName(); q && q->identifier().size() == 1 &&
                    is_aggregate_function(absl::AsciiStrToLower(q->getText()))) {
                    return true;
                }
            }
            if (dynamic_cast<P::FirstContext *>(t) || dynamic_cast<P::LastContext *>(t) ||
                dynamic_cast<P::Any_valueContext *>(t)) {
                return true;
            }
            return std::ranges::any_of(t->children, contains_aggregate);
        }

        // ---- relations -------------------------------------------------------------------------------------

        // A select list item as later clauses see it: ORDER BY 2 and GROUP BY 2 refer to the second item.
        struct SelectItem {
            std::optional<std::string> name;   // unset: a computed expression without alias
            bool star = false;
            Expr expr;                         // without its alias
            std::string text;                  // as written, for messages
            bool aggregate = false;            // calls an aggregate function
        };

        // A query term: a relation and, for a plain SELECT, its select list. An aggregating SELECT is kept apart
        // until ORDER BY is known, which goes into it (it may sort by aggregates that are not selected).
        struct Query {
            Rel rel;   // unless `aggregate`
            std::optional<std::vector<SelectItem>> select;
            std::optional<::plume_spark::plan::SqlAggregate> aggregate;
            bool distinct = false;   // SELECT DISTINCT of `aggregate`
        };

        // the relation of a query term
        Rel finish(Query &q) {
            if (!q.aggregate) return std::move(q.rel);
            Rel rel;
            rel.mutable_extension()->PackFrom(*q.aggregate);
            q.aggregate.reset();
            if (q.distinct) {
                Rel d;
                *d.mutable_deduplicate()->mutable_input() = std::move(rel);
                d.mutable_deduplicate()->set_all_columns_as_keys(true);
                rel = std::move(d);
            }
            return rel;
        }

        StatusOr<Rel> query(P::QueryContext *ctx);
        StatusOr<Rel> relation(P::RelationContext *ctx);

        Rel named_table(const std::vector<std::string> &parts) {
            Rel r;
            r.mutable_read()->mutable_named_table()->set_unparsed_identifier(unparsed_identifier(parts));
            return r;
        }

        // ---- common table expressions ----

        // The CTEs in scope while a query is translated, one list per WITH, innermost last. Thread-local instead of
        // a parameter of every function: a translation runs on one thread, and parse_query starts it empty.
        struct CteDefinition {
            std::string name;
            Rel rel;
        };
        thread_local std::vector<std::vector<CteDefinition>> cte_scopes;

        // a WITH clause: its definitions are in scope until it is destroyed
        class CteScope {
        public:
            CteScope() { cte_scopes.emplace_back(); }
            ~CteScope() { cte_scopes.pop_back(); }
            CteScope(const CteScope &) = delete;
            CteScope &operator=(const CteScope &) = delete;
        };

        // A table by name: the innermost CTE of that name (one-part names, case-insensitive), inlined like Spark
        // inlines CTEs, as a subquery aliased with the CTE's name; otherwise a table for AstBuilder (a temporary
        // view or a file). Each reference is resolved on its own, so a self-join of a CTE works.
        Rel table_reference(const std::vector<std::string> &parts) {
            if (parts.size() == 1) {
                for (auto scope = cte_scopes.rbegin(); scope != cte_scopes.rend(); ++scope) {
                    for (const auto &cte : *scope) {
                        if (!absl::EqualsIgnoreCase(cte.name, parts[0])) continue;
                        Rel r;
                        *r.mutable_subquery_alias()->mutable_input() = cte.rel;
                        r.mutable_subquery_alias()->set_alias(cte.name);
                        return r;
                    }
                }
            }
            return named_table(parts);
        }

        StatusOr<Rel> with_alias(Rel rel, P::TableAliasContext *ctx) {
            if (!ctx || !ctx->strictIdentifier()) return rel;
            if (ctx->identifierList()) return unsupported(ctx, "column aliases (t(a, b))");
            SQL_ASSIGN_OR_RETURN(auto alias, strict_identifier(ctx->strictIdentifier()));
            Rel r;
            auto *sa = r.mutable_subquery_alias();
            *sa->mutable_input() = std::move(rel);
            sa->set_alias(std::move(alias));
            return r;
        }

        // range(end), range(start, end[, step[, numPartitions]]) in FROM
        StatusOr<Rel> table_function(P::TableFunctionCallWithTrailingClausesContext *ctx) {
            if (ctx->identifiedByClause() || ctx->watermarkClause()) return unsupported(ctx, "streaming clauses");
            auto *call_ctx = ctx->tableFunctionCall();
            const std::string name = absl::AsciiStrToLower(original_text(call_ctx->functionName()));
            if (name != "range") return unsupported(call_ctx, absl::StrCat("the table-valued function ", name));
            std::vector<int64_t> args;
            for (auto *a : call_ctx->functionTableArgument()) {
                if (!a->functionArgument() || !a->functionArgument()->expression())
                    return unsupported(a, "this argument of range");
                SQL_ASSIGN_OR_RETURN(auto e, expression(a->functionArgument()->expression()));
                auto v = integer_value(e);
                if (!v) return unsupported(a, "a range argument other than an integer literal");
                args.push_back(*v);
            }
            if (args.empty() || args.size() > 4) {
                return absl::InvalidArgumentError(absl::StrCat(
                    "range takes 1 to 4 arguments, got ", args.size(), " (", position(call_ctx), ")"));
            }
            Rel r;
            auto *range = r.mutable_range();
            if (args.size() == 1) {
                range->set_end(args[0]);
            } else {
                range->set_start(args[0]);
                range->set_end(args[1]);
            }
            range->set_step(args.size() >= 3 ? args[2] : 1);
            if (args.size() == 4) range->set_num_partitions(static_cast<int32_t>(args[3]));
            return with_alias(std::move(r), ctx->tableAlias());
        }

        StatusOr<Rel> relation_primary(P::RelationPrimaryContext *ctx) {
            if (auto *t = dynamic_cast<P::TableNameContext *>(ctx)) {
                if (t->temporalClause() || t->sample() || t->watermarkClause()) return unsupported(t, "this table clause");
                if (t->optionsClause()) return unsupported(t, "table options (WITH (...))");
                auto *ref = t->temporalTableIdentifierReference();
                if (ref->AT_SIGN() || ref->AT_VERSION()) return unsupported(t, "time travel");
                auto *id = ref->identifierReference();
                if (!id->multipartIdentifier()) return unsupported(t, "IDENTIFIER(...) table names");
                SQL_ASSIGN_OR_RETURN(auto parts, multipart_identifier(id->multipartIdentifier()));
                return with_alias(table_reference(parts), t->tableAlias());
            }
            if (auto *q = dynamic_cast<P::AliasedQueryContext *>(ctx)) {
                if (q->sample() || q->watermarkClause()) return unsupported(q, "this subquery clause");
                SQL_ASSIGN_OR_RETURN(auto rel, query(q->query()));
                return with_alias(std::move(rel), q->tableAlias());
            }
            if (auto *r = dynamic_cast<P::AliasedRelationContext *>(ctx)) {
                if (r->sample() || r->watermarkClause()) return unsupported(r, "this relation clause");
                SQL_ASSIGN_OR_RETURN(auto rel, relation(r->relation()));
                return with_alias(std::move(rel), r->tableAlias());
            }
            if (auto *f = dynamic_cast<P::TableValuedFunctionContext *>(ctx)) {
                return table_function(f->tableFunctionCallWithTrailingClauses());
            }
            if (dynamic_cast<P::InlineTableDefault2Context *>(ctx)) return unsupported(ctx, "VALUES");
            return unsupported(ctx, absl::StrCat("the relation '", original_text(ctx), "'"));
        }

        sc::Join::JoinType join_type(P::JoinTypeContext *ctx) {
            if (ctx->CROSS()) return sc::Join::JOIN_TYPE_CROSS;
            if (ctx->SEMI()) return sc::Join::JOIN_TYPE_LEFT_SEMI;
            if (ctx->ANTI()) return sc::Join::JOIN_TYPE_LEFT_ANTI;
            if (ctx->LEFT()) return sc::Join::JOIN_TYPE_LEFT_OUTER;
            if (ctx->RIGHT()) return sc::Join::JOIN_TYPE_RIGHT_OUTER;
            if (ctx->FULL()) return sc::Join::JOIN_TYPE_FULL_OUTER;
            return sc::Join::JOIN_TYPE_INNER;
        }

        StatusOr<Rel> join(Rel left, P::JoinRelationContext *ctx) {
            if (ctx->NATURAL()) return unsupported(ctx, "NATURAL JOIN");
            if (ctx->ASOF()) return unsupported(ctx, "ASOF JOIN");
            if (ctx->LATERAL()) return unsupported(ctx, "LATERAL JOIN");
            Rel r;
            auto *j = r.mutable_join();
            *j->mutable_left() = std::move(left);
            SQL_ASSIGN_OR_RETURN(*j->mutable_right(), relation_primary(ctx->right));
            j->set_join_type(join_type(ctx->joinType()));
            if (auto *post = ctx->joinPostfix()) {   // none: a cross product (a JOIN b without ON)
                auto *criteria = post->joinCriteria();
                if (!criteria) return unsupported(post, "NEAREST BY");
                if (criteria->booleanExpression()) {
                    SQL_ASSIGN_OR_RETURN(*j->mutable_join_condition(), boolean_expression(criteria->booleanExpression()));
                } else {
                    SQL_ASSIGN_OR_RETURN(auto names, identifier_list(criteria->identifierList()));
                    for (auto &n : names) j->add_using_columns(std::move(n));
                }
            }
            return r;
        }

        StatusOr<Rel> relation(P::RelationContext *ctx) {
            if (ctx->LATERAL()) return unsupported(ctx, "LATERAL");
            SQL_ASSIGN_OR_RETURN(auto rel, relation_primary(ctx->relationPrimary()));
            for (auto *ext : ctx->relationExtension()) {
                if (!ext->joinRelation()) return unsupported(ext, "PIVOT, UNPIVOT and BIN BY");
                SQL_ASSIGN_OR_RETURN(rel, join(std::move(rel), ext->joinRelation()));
            }
            return rel;
        }

        // FROM a, b, c: inner joins without condition, left to right, like Spark
        StatusOr<Rel> from_clause(P::FromClauseContext *ctx) {
            if (!ctx->lateralView().empty()) return unsupported(ctx, "LATERAL VIEW");
            if (ctx->pivotClause() || ctx->unpivotClause()) return unsupported(ctx, "PIVOT and UNPIVOT");
            std::optional<Rel> result;
            for (auto *r : ctx->relation()) {
                SQL_ASSIGN_OR_RETURN(auto rel, relation(r));
                if (!result) {
                    result = std::move(rel);
                    continue;
                }
                Rel j;
                *j.mutable_join()->mutable_left() = *std::move(result);
                *j.mutable_join()->mutable_right() = std::move(rel);
                j.mutable_join()->set_join_type(sc::Join::JOIN_TYPE_INNER);
                result = std::move(j);
            }
            return *std::move(result);
        }

        // GROUP BY: expressions, positions in the select list (spark.sql.groupByOrdinal) or ALL. Names of select
        // aliases (spark.sql.groupByAliases) are resolved later, as they apply only when no input column matches.
        StatusOr<std::vector<Expr>> group_by(P::AggregationClauseContext *ctx, const std::vector<SelectItem> &items) {
            if (ctx->kind) return unsupported(ctx, "ROLLUP, CUBE and GROUPING SETS");
            std::vector<P::ExpressionContext *> exprs;
            for (auto *g : ctx->groupingExpressionsWithGroupingAnalytics) {
                if (g->groupingAnalytics()) return unsupported(g, "ROLLUP, CUBE and GROUPING SETS");
                exprs.push_back(g->expression());
            }
            for (auto *n : ctx->groupingExpressions) exprs.push_back(n->expression());

            std::vector<Expr> keys;
            if (exprs.size() == 1 && absl::EqualsIgnoreCase(original_text(exprs[0]), "ALL")) {
                // GROUP BY ALL: by every select item without aggregate functions
                for (const auto &item : items) {
                    if (item.star) return unsupported(ctx, "GROUP BY ALL with *");
                    if (!item.aggregate) keys.push_back(item.expr);
                }
                return keys;
            }
            for (auto *x : exprs) {
                SQL_ASSIGN_OR_RETURN(auto e, expression(x));
                if (!e.has_literal() || !e.literal().has_integer()) {
                    keys.push_back(std::move(e));
                    continue;
                }
                const int64_t pos = e.literal().integer();
                if (pos < 1 || pos > static_cast<int64_t>(items.size())) {
                    return absl::InvalidArgumentError(absl::StrCat(
                        "[GROUP_BY_POS_OUT_OF_RANGE] GROUP BY position ", pos, " is not in select list (valid range is [1, ",
                        items.size(), "]). SQLSTATE: 42805 (", position(x), ")"));
                }
                for (int64_t i = 0; i < pos; ++i)
                    if (items[i].star) return unsupported(x, "GROUP BY position after a *");
                const auto &item = items[pos - 1];
                if (item.aggregate) {
                    return absl::InvalidArgumentError(absl::StrCat(
                        "[GROUP_BY_POS_AGGREGATE] GROUP BY ", pos, " refers to an expression ", item.text,
                        " that contains an aggregate function. Aggregate functions are not allowed in GROUP BY. "
                        "SQLSTATE: 42903 (", position(x), ")"));
                }
                keys.push_back(item.expr);
            }
            return keys;
        }

        // SELECT ... FROM ... WHERE ..., built bottom-up in Spark's order: FROM, WHERE, SELECT, DISTINCT. With GROUP
        // BY, HAVING or an aggregate function it aggregates: a SqlAggregate, resolved by AstBuilder.
        StatusOr<Query> query_specification(P::QuerySpecificationContext *ctx) {
            auto *spec = dynamic_cast<P::RegularQuerySpecificationContext *>(ctx);
            if (!spec) return unsupported(ctx, "SELECT TRANSFORM / MAP / REDUCE");
            auto *select = spec->selectClause();
            if (!spec->lateralView().empty()) return unsupported(spec, "LATERAL VIEW");
            if (spec->windowClause()) return unsupported(spec->windowClause(), "WINDOW");
            if (spec->qualifyClause()) return unsupported(spec->qualifyClause(), "QUALIFY");
            const bool aggregating = spec->aggregationClause() || spec->havingClause() || contains_aggregate(select);
            // hints (/*+ ... */) only guide Spark's planner: ignored

            Rel rel;
            if (auto *from = spec->fromClause()) {
                SQL_ASSIGN_OR_RETURN(rel, from_clause(from));
            } else {
                // SELECT without FROM reads one row (Spark's OneRowRelation), here range(1)
                rel.mutable_range()->set_end(1);
                rel.mutable_range()->set_step(1);
            }
            if (auto *where = spec->whereClause()) {
                Rel f;
                *f.mutable_filter()->mutable_input() = std::move(rel);
                SQL_ASSIGN_OR_RETURN(*f.mutable_filter()->mutable_condition(), boolean_expression(where->booleanExpression()));
                rel = std::move(f);
            }

            std::vector<Expr> exprs;
            std::vector<SelectItem> items;
            for (auto *ne : select->namedExpressionSeq()->namedExpression()) {
                SQL_ASSIGN_OR_RETURN(auto e, expression(ne->expression()));
                SelectItem item{.expr = e, .text = original_text(ne->expression()),
                                .aggregate = contains_aggregate(ne->expression())};
                if (ne->name || ne->identifierList()) {
                    std::vector<std::string> names;
                    if (ne->name) {
                        SQL_ASSIGN_OR_RETURN(auto name, identifier(ne->name));
                        names.push_back(std::move(name));
                    } else {
                        SQL_ASSIGN_OR_RETURN(names, identifier_list(ne->identifierList()));
                    }
                    if (names.size() == 1) item.name = names[0];
                    Expr alias;
                    *alias.mutable_alias()->mutable_expr() = std::move(e);
                    for (auto &n : names) alias.mutable_alias()->add_name(std::move(n));
                    e = std::move(alias);
                } else if (e.has_unresolved_star()) {
                    item.star = true;
                } else if (e.has_unresolved_attribute()) {
                    item.name = last_part(e.unresolved_attribute().unparsed_identifier());   // t.a is named a
                }
                exprs.push_back(std::move(e));
                items.push_back(std::move(item));
            }
            const bool distinct = select->setQuantifier() && select->setQuantifier()->DISTINCT();

            if (aggregating) {
                ::plume_spark::plan::SqlAggregate agg;
                *agg.mutable_input() = std::move(rel);
                for (auto &e : exprs) *agg.add_select_expressions() = std::move(e);
                if (auto *group = spec->aggregationClause()) {
                    SQL_ASSIGN_OR_RETURN(auto keys, group_by(group, items));
                    for (auto &k : keys) *agg.add_grouping_expressions() = std::move(k);
                }
                if (auto *having = spec->havingClause()) {
                    SQL_ASSIGN_OR_RETURN(*agg.mutable_having(), boolean_expression(having->booleanExpression()));
                }
                return Query{.select = std::move(items), .aggregate = std::move(agg), .distinct = distinct};
            }

            Rel project;
            *project.mutable_project()->mutable_input() = std::move(rel);
            for (auto &e : exprs) *project.mutable_project()->add_expressions() = std::move(e);
            rel = std::move(project);
            if (distinct) {
                Rel d;
                *d.mutable_deduplicate()->mutable_input() = std::move(rel);
                d.mutable_deduplicate()->set_all_columns_as_keys(true);
                rel = std::move(d);
            }
            return Query{.rel = std::move(rel), .select = std::move(items)};
        }

        StatusOr<Query> query_term(P::QueryTermContext *ctx);

        StatusOr<Query> query_primary(P::QueryPrimaryContext *ctx) {
            if (auto *d = dynamic_cast<P::QueryPrimaryDefaultContext *>(ctx)) return query_specification(d->querySpecification());
            if (auto *s = dynamic_cast<P::SubqueryContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto rel, query(s->query()));
                return Query{.rel = std::move(rel)};
            }
            if (auto *t = dynamic_cast<P::TableContext *>(ctx)) {   // TABLE t
                if (!t->identifierReference()->multipartIdentifier()) return unsupported(t, "IDENTIFIER(...) table names");
                SQL_ASSIGN_OR_RETURN(auto parts, multipart_identifier(t->identifierReference()->multipartIdentifier()));
                return Query{.rel = table_reference(parts)};
            }
            if (dynamic_cast<P::FromStmtContext *>(ctx)) return unsupported(ctx, "FROM-first queries");
            return unsupported(ctx, "VALUES");
        }

        StatusOr<Query> query_term(P::QueryTermContext *ctx) {
            if (auto *d = dynamic_cast<P::QueryTermDefaultContext *>(ctx)) return query_primary(d->queryPrimary());
            if (auto *s = dynamic_cast<P::SetOperationContext *>(ctx)) {
                SQL_ASSIGN_OR_RETURN(auto left, query_term(s->left));
                SQL_ASSIGN_OR_RETURN(auto right, query_term(s->right));
                Rel r;
                auto *op = r.mutable_set_op();
                *op->mutable_left_input() = finish(left);
                *op->mutable_right_input() = finish(right);
                switch (s->operator_->getType()) {
                    case P::UNION: op->set_set_op_type(sc::SetOperation::SET_OP_TYPE_UNION); break;
                    case P::INTERSECT: op->set_set_op_type(sc::SetOperation::SET_OP_TYPE_INTERSECT); break;
                    default: op->set_set_op_type(sc::SetOperation::SET_OP_TYPE_EXCEPT); break;   // EXCEPT, MINUS
                }
                // UNION, INTERSECT and EXCEPT are DISTINCT unless ALL
                op->set_is_all(s->setQuantifier() && s->setQuantifier()->ALL());
                return Query{.rel = std::move(r)};
            }
            return unsupported(ctx, "SQL pipe operators");
        }

        // ORDER BY 2: the second select item (spark.sql.orderByOrdinal). Above a SELECT it is referred to by its
        // name; in an aggregate by its expression, which AstBuilder matches to the item.
        StatusOr<Expr> order_by_ordinal(const int64_t pos, const std::optional<std::vector<SelectItem>> &select,
                                        const bool in_aggregate, P::SortItemContext *ctx) {
            if (!select) return unsupported(ctx, "ORDER BY position here (only after a plain SELECT)");
            if (pos < 1 || pos > static_cast<int64_t>(select->size())) {
                return absl::InvalidArgumentError(absl::StrCat(
                    "[ORDER_BY_POS_OUT_OF_RANGE] ORDER BY position ", pos, " is not in select list (valid range is [1, ",
                    select->size(), "]). SQLSTATE: 42805 (", position(ctx), ")"));
            }
            for (int64_t i = 0; i < pos; ++i)
                if ((*select)[i].star) return unsupported(ctx, "ORDER BY position after a *");
            const auto &item = (*select)[pos - 1];
            if (in_aggregate) return item.expr;
            if (!item.name) return unsupported(ctx, "ORDER BY position of an expression without alias");
            Expr e;
            e.mutable_unresolved_attribute()->set_unparsed_identifier(quote_part(*item.name));
            return e;
        }

        // LIMIT and OFFSET take a non-negative int constant
        StatusOr<int32_t> limit_value(P::ExpressionContext *ctx, std::string_view clause) {
            SQL_ASSIGN_OR_RETURN(auto e, expression(ctx));
            if (!e.has_literal() && !integer_value(e)) return unsupported(ctx, absl::StrCat(clause, " other than a literal"));
            const auto v = integer_value(e);
            if (!v || *v > INT32_MAX) {
                return absl::InvalidArgumentError(absl::StrCat(
                    "[INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE] The ", clause, " expression ", original_text(ctx),
                    " is invalid: it must be an int. SQLSTATE: 42K0E (", position(ctx), ")"));
            }
            if (*v < 0) {
                return absl::InvalidArgumentError(absl::StrCat(
                    "[INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE] The ", clause, " expression ", original_text(ctx),
                    " is invalid: it must be equal to or greater than 0. SQLSTATE: 42K0E (", position(ctx), ")"));
            }
            return static_cast<int32_t>(*v);
        }

        // ORDER BY, then OFFSET, then LIMIT on top of the query term, like Spark. ORDER BY of an aggregate goes
        // into it, as it may refer to its input (aggregates, grouping expressions), unless SELECT DISTINCT
        // limits it to the output.
        StatusOr<Rel> query_organization(Query q, P::QueryOrganizationContext *ctx) {
            if (!ctx->clusterBy.empty() || !ctx->distributeBy.empty() || !ctx->sort.empty())
                return unsupported(ctx, "CLUSTER BY, DISTRIBUTE BY and SORT BY");
            if (ctx->windowClause()) return unsupported(ctx->windowClause(), "WINDOW");
            const bool order_in_aggregate = q.aggregate && !q.distinct;
            std::vector<Expr::SortOrder> orders;
            for (auto *item : ctx->order) {
                SQL_ASSIGN_OR_RETURN(auto order, sort_item(item));
                if (order.child().has_literal() && order.child().literal().has_integer()) {
                    SQL_ASSIGN_OR_RETURN(*order.mutable_child(), order_by_ordinal(order.child().literal().integer(),
                                                                                  q.select, order_in_aggregate, item));
                }
                if (order_in_aggregate) *q.aggregate->add_order() = std::move(order);
                else orders.push_back(std::move(order));
            }
            Rel rel = finish(q);
            if (!orders.empty()) {
                Rel s;
                auto *sort = s.mutable_sort();
                for (auto &o : orders) *sort->add_order() = std::move(o);
                *sort->mutable_input() = std::move(rel);
                sort->set_is_global(true);
                rel = std::move(s);
            }
            if (ctx->offset) {
                SQL_ASSIGN_OR_RETURN(const int32_t offset, limit_value(ctx->offset, "OFFSET"));
                Rel o;
                *o.mutable_offset()->mutable_input() = std::move(rel);
                o.mutable_offset()->set_offset(offset);
                rel = std::move(o);
            }
            if (ctx->limit) {
                SQL_ASSIGN_OR_RETURN(const int32_t limit, limit_value(ctx->limit, "LIMIT"));
                Rel l;
                *l.mutable_limit()->mutable_input() = std::move(rel);
                l.mutable_limit()->set_limit(limit);
                rel = std::move(l);
            }
            return rel;
        }

        StatusOr<Rel> query(P::QueryContext *ctx) {
            // WITH a AS (...), b AS (...): each definition may refer to the ones before it
            std::optional<CteScope> scope;
            if (auto *ctes = ctx->ctes()) {
                if (ctes->RECURSIVE()) return unsupported(ctes, "WITH RECURSIVE");
                scope.emplace();
                for (auto *nq : ctes->namedQuery()) {
                    SQL_ASSIGN_OR_RETURN(auto name, identifier(nq->name));
                    if (nq->columnAliases) return unsupported(nq->columnAliases, "CTE column aliases (x(a, b) AS ...)");
                    if (nq->MAX()) return unsupported(nq, "MAX RECURSION LEVEL");
                    for (const auto &cte : cte_scopes.back()) {
                        if (absl::EqualsIgnoreCase(cte.name, name)) {
                            return absl::InvalidArgumentError(absl::StrCat(
                                "[DUPLICATED_CTE_NAMES] CTE definition can't have duplicate names: `", name,
                                "`. SQLSTATE: 42602 (", position(nq), ")"));
                        }
                    }
                    SQL_ASSIGN_OR_RETURN(auto rel, query(nq->query()));
                    cte_scopes.back().push_back({std::move(name), std::move(rel)});
                }
            }
            SQL_ASSIGN_OR_RETURN(auto term, query_term(ctx->queryTerm()));
            return query_organization(std::move(term), ctx->queryOrganization());
        }

        StatusOr<Rel> statement(P::SingleStatementContext *ctx) {
            auto *stmt = ctx->statement();
            if (!stmt) return unsupported(ctx, "SET and RESET");
            auto *q = dynamic_cast<P::StatementDefaultContext *>(stmt);
            if (!q) {
                return unsupported(stmt, absl::StrCat("the statement ", absl::AsciiStrToUpper(stmt->getStart()->getText()),
                                                      " (only queries are)"));
            }
            return query(q->query());
        }
    } // namespace

    absl::StatusOr<sc::Relation> parse_query(std::string_view sql, const SqlParserOptions &options) {
        try {
            cte_scopes.clear();
            SQL_ASSIGN_OR_RETURN(auto parsed, parse_statement(sql, options));
            return statement(parsed->tree);
        } catch (const std::exception &e) {   // the runtime only throws for internal errors; keep them from callers
            return absl::InternalError(absl::StrCat("SQL parser failed: ", e.what()));
        }
    }

} // namespace plume_spark::sql

#undef SQL_ASSIGN_OR_RETURN
#undef SQL_ASSIGN_OR_RETURN_IMPL
#undef SQL_CONCAT
#undef SQL_CONCAT_INNER
