#include "plume_spark/util/show_string.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <optional>
#include <stdexcept>
#include <string_view>

#include <absl/strings/str_cat.h>
#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/type.h>
#include <arrow/util/checked_cast.h>
#include <fmt/format.h>

namespace plume_spark::util {
    namespace {
        using arrow::internal::checked_cast;

        constexpr int kMinColWidth = 3; // Spark's minimumColWidth

        // ---- cell values, like Spark's ToPrettyString ----

        // Java's Double.toString / Float.toString: the shortest digits that round-trip, plain notation for
        // 1e-3 <= |v| < 1e7 ("100.0", "0.001"), computerized scientific notation otherwise ("1.0E7", "1.5E-4").
        template <class F>
        std::string java_float(const F v) {
            if (std::isnan(v)) return "NaN";
            if (std::isinf(v)) return v > 0 ? "Infinity" : "-Infinity";
            if (v == 0) return std::signbit(v) ? "-0.0" : "0.0";

            char buf[64];
            const auto res = std::to_chars(buf, buf + sizeof(buf), v, std::chars_format::scientific); // shortest
            std::string_view s(buf, res.ptr - buf);
            const bool negative = s.front() == '-';
            if (negative) s.remove_prefix(1);
            const auto e = s.find('e');
            int exp = 0;
            std::from_chars(s.data() + e + 1 + (s[e + 1] == '+' ? 1 : 0), s.data() + s.size(), exp);
            std::string digits;
            for (const char c : s.substr(0, e)) {
                if (c != '.') digits += c;
            }

            std::string out;
            const F a = std::abs(v);
            if (a >= static_cast<F>(1e-3) && a < static_cast<F>(1e7)) {
                const int point = exp + 1; // digits before the decimal point
                if (point <= 0) {
                    out = absl::StrCat("0.", std::string(-point, '0'), digits);
                } else if (point >= static_cast<int>(digits.size())) {
                    out = absl::StrCat(digits, std::string(point - digits.size(), '0'), ".0");
                } else {
                    out = absl::StrCat(digits.substr(0, point), ".", digits.substr(point));
                }
            } else {
                out = absl::StrCat(digits.substr(0, 1), ".", digits.size() > 1 ? digits.substr(1) : "0", "E", exp);
            }
            return negative ? "-" + out : out;
        }

        std::string format_ymd(const std::chrono::year_month_day ymd) {
            return fmt::format("{:04}-{:02}-{:02}", static_cast<int>(ymd.year()), static_cast<unsigned>(ymd.month()),
                               static_cast<unsigned>(ymd.day()));
        }

        std::string format_date(const int64_t days) {
            return format_ymd(std::chrono::year_month_day{std::chrono::sys_days{std::chrono::days{days}}});
        }

        // minutes east of UTC for a "+HH:MM" / "-HH:MM" zone, nullopt for anything else
        std::optional<int> parse_offset(const std::string_view tz) {
            if (tz.size() != 6 || (tz[0] != '+' && tz[0] != '-') || tz[3] != ':') return std::nullopt;
            int h = 0, m = 0;
            if (std::from_chars(tz.data() + 1, tz.data() + 3, h).ec != std::errc{} ||
                std::from_chars(tz.data() + 4, tz.data() + 6, m).ec != std::errc{}) {
                return std::nullopt;
            }
            return (tz[0] == '-' ? -1 : 1) * (h * 60 + m);
        }

        // "yyyy-MM-dd HH:mm:ss[.ffffff]" in `tz` (no conversion if empty), fraction without trailing zeros
        std::string format_timestamp(const int64_t micros, const std::string &tz) {
            using namespace std::chrono;
            const sys_time<microseconds> tp{microseconds{micros}};
            local_time<microseconds> lt{tp.time_since_epoch()};
            if (!tz.empty() && tz != "UTC" && tz != "Z") {
                if (auto off = parse_offset(tz)) {
                    lt += minutes{*off};
                } else {
                    try {
                        lt = locate_zone(tz)->to_local(tp);
                    } catch (const std::runtime_error &) {
                        // unknown zone: keep UTC
                    }
                }
            }
            const auto day = floor<days>(lt);
            const hh_mm_ss hms{lt - day};
            std::string out = fmt::format("{} {:02}:{:02}:{:02}", format_ymd(year_month_day{day}), hms.hours().count(),
                                          hms.minutes().count(), hms.seconds().count());
            if (const auto frac = hms.subseconds().count(); frac != 0) {
                std::string f = fmt::format("{:06}", frac);
                f.erase(f.find_last_not_of('0') + 1);
                absl::StrAppend(&out, ".", f);
            }
            return out;
        }

        int64_t to_micros(const int64_t v, const arrow::TimeUnit::type unit) {
            switch (unit) {
                case arrow::TimeUnit::SECOND: return v * 1'000'000;
                case arrow::TimeUnit::MILLI: return v * 1'000;
                case arrow::TimeUnit::MICRO: return v;
                case arrow::TimeUnit::NANO: return v / 1'000;
            }
            return v;
        }

        // Spark's default binary rendering: [48 65 6C 6C 6F]
        std::string format_binary(const std::string_view bytes) {
            std::string out = "[";
            for (size_t i = 0; i < bytes.size(); ++i) {
                absl::StrAppend(&out, i ? " " : "", fmt::format("{:02X}", static_cast<unsigned char>(bytes[i])));
            }
            return out + "]";
        }

        std::string format_cell(const arrow::Array &arr, int64_t i);

        std::string format_range(const arrow::Array &values, const int64_t begin, const int64_t end) {
            std::string out = "[";
            for (int64_t k = begin; k < end; ++k) {
                absl::StrAppend(&out, k > begin ? ", " : "", format_cell(values, k));
            }
            return out + "]";
        }

        std::string format_cell(const arrow::Array &arr, const int64_t i) {
            if (arr.IsNull(i)) return "NULL";
            using T = arrow::Type;
            switch (arr.type_id()) {
                case T::BOOL: return checked_cast<const arrow::BooleanArray &>(arr).Value(i) ? "true" : "false";
                case T::INT8: return absl::StrCat(static_cast<int>(checked_cast<const arrow::Int8Array &>(arr).Value(i)));
                case T::INT16: return absl::StrCat(checked_cast<const arrow::Int16Array &>(arr).Value(i));
                case T::INT32: return absl::StrCat(checked_cast<const arrow::Int32Array &>(arr).Value(i));
                case T::INT64: return absl::StrCat(checked_cast<const arrow::Int64Array &>(arr).Value(i));
                case T::UINT8: return absl::StrCat(static_cast<unsigned>(checked_cast<const arrow::UInt8Array &>(arr).Value(i)));
                case T::UINT16: return absl::StrCat(checked_cast<const arrow::UInt16Array &>(arr).Value(i));
                case T::UINT32: return absl::StrCat(checked_cast<const arrow::UInt32Array &>(arr).Value(i));
                case T::UINT64: return absl::StrCat(checked_cast<const arrow::UInt64Array &>(arr).Value(i));
                case T::FLOAT: return java_float(checked_cast<const arrow::FloatArray &>(arr).Value(i));
                case T::DOUBLE: return java_float(checked_cast<const arrow::DoubleArray &>(arr).Value(i));
                case T::DECIMAL128: return checked_cast<const arrow::Decimal128Array &>(arr).FormatValue(i);
                case T::DECIMAL256: return checked_cast<const arrow::Decimal256Array &>(arr).FormatValue(i);
                case T::STRING: return std::string(checked_cast<const arrow::StringArray &>(arr).GetView(i));
                case T::LARGE_STRING: return std::string(checked_cast<const arrow::LargeStringArray &>(arr).GetView(i));
                case T::STRING_VIEW: return std::string(checked_cast<const arrow::StringViewArray &>(arr).GetView(i));
                case T::BINARY: return format_binary(checked_cast<const arrow::BinaryArray &>(arr).GetView(i));
                case T::LARGE_BINARY: return format_binary(checked_cast<const arrow::LargeBinaryArray &>(arr).GetView(i));
                case T::BINARY_VIEW: return format_binary(checked_cast<const arrow::BinaryViewArray &>(arr).GetView(i));
                case T::FIXED_SIZE_BINARY: return format_binary(checked_cast<const arrow::FixedSizeBinaryArray &>(arr).GetView(i));
                case T::DATE32: return format_date(checked_cast<const arrow::Date32Array &>(arr).Value(i));
                case T::DATE64: return format_date(checked_cast<const arrow::Date64Array &>(arr).Value(i) / 86'400'000);
                case T::TIMESTAMP: {
                    const auto &ts = checked_cast<const arrow::TimestampType &>(*arr.type());
                    const int64_t v = checked_cast<const arrow::TimestampArray &>(arr).Value(i);
                    return format_timestamp(to_micros(v, ts.unit()), ts.timezone());
                }
                case T::MAP: { // before LIST: a map is a list of key/value structs
                    const auto &m = checked_cast<const arrow::MapArray &>(arr);
                    std::string out = "{";
                    for (int64_t k = m.value_offset(i); k < m.value_offset(i) + m.value_length(i); ++k) {
                        absl::StrAppend(&out, k > m.value_offset(i) ? ", " : "", format_cell(*m.keys(), k), " -> ",
                                        format_cell(*m.items(), k));
                    }
                    return out + "}";
                }
                case T::LIST: {
                    const auto &l = checked_cast<const arrow::ListArray &>(arr);
                    return format_range(*l.values(), l.value_offset(i), l.value_offset(i) + l.value_length(i));
                }
                case T::LARGE_LIST: {
                    const auto &l = checked_cast<const arrow::LargeListArray &>(arr);
                    return format_range(*l.values(), l.value_offset(i), l.value_offset(i) + l.value_length(i));
                }
                case T::FIXED_SIZE_LIST: {
                    const auto &l = checked_cast<const arrow::FixedSizeListArray &>(arr);
                    return format_range(*l.values(), l.value_offset(i), l.value_offset(i) + l.value_length(i));
                }
                case T::STRUCT: {
                    const auto &s = checked_cast<const arrow::StructArray &>(arr);
                    std::string out = "{";
                    for (int f = 0; f < s.num_fields(); ++f) {
                        absl::StrAppend(&out, f ? ", " : "", format_cell(*s.field(f), i));
                    }
                    return out + "}";
                }
                case T::DICTIONARY: {
                    const auto &d = checked_cast<const arrow::DictionaryArray &>(arr);
                    return format_cell(*d.dictionary(), d.GetValueIndex(i));
                }
                default: {
                    auto scalar = arr.GetScalar(i);
                    return scalar.ok() ? (*scalar)->ToString() : "?";
                }
            }
        }

        // ---- text layout, like Spark's Dataset.showString ----

        // decodes one UTF-8 code point at `pos` and advances it (invalid bytes count as one code point)
        char32_t next_code_point(const std::string_view s, size_t &pos) {
            const auto c = static_cast<unsigned char>(s[pos]);
            const int len = c < 0x80 ? 1 : (c >> 5) == 0x6 ? 2 : (c >> 4) == 0xE ? 3 : (c >> 3) == 0x1E ? 4 : 1;
            if (len == 1 || pos + len > s.size()) {
                ++pos;
                return c;
            }
            char32_t cp = c & (0xFF >> (len + 1));
            for (int k = 1; k < len; ++k) cp = (cp << 6) | (static_cast<unsigned char>(s[pos + k]) & 0x3F);
            pos += len;
            return cp;
        }

        int utf16_units(const char32_t cp) { return cp >= 0x10000 ? 2 : 1; }

        // Spark's Utils.fullWidthRegex
        bool is_full_width(const char32_t cp) {
            return (cp >= 0x1100 && cp <= 0x115F) || (cp >= 0x2E80 && cp <= 0xA4CF) || (cp >= 0xAC00 && cp <= 0xD7A3) ||
                   (cp >= 0xF900 && cp <= 0xFAFF) || (cp >= 0xFE10 && cp <= 0xFE19) || (cp >= 0xFE30 && cp <= 0xFE6F) ||
                   (cp >= 0xFF00 && cp <= 0xFF60) || (cp >= 0xFFE0 && cp <= 0xFFE6);
        }

        // Spark measures in UTF-16 units (Java's String.length)
        int java_length(const std::string_view s) {
            int n = 0;
            for (size_t pos = 0; pos < s.size();) n += utf16_units(next_code_point(s, pos));
            return n;
        }

        // Spark's Utils.stringHalfWidth: full-width characters take two columns
        int half_width(const std::string_view s) {
            int n = 0;
            for (size_t pos = 0; pos < s.size();) {
                const char32_t cp = next_code_point(s, pos);
                n += utf16_units(cp) + (is_full_width(cp) ? 1 : 0);
            }
            return n;
        }

        // the first `units` UTF-16 units of `s` (a surrogate pair is never split)
        std::string java_prefix(const std::string_view s, const int units) {
            int n = 0;
            size_t pos = 0;
            while (pos < s.size()) {
                size_t next = pos;
                const char32_t cp = next_code_point(s, next);
                if (n + utf16_units(cp) > units) break;
                n += utf16_units(cp);
                pos = next;
            }
            return std::string(s.substr(0, pos));
        }

        // Spark's SchemaUtils.escapeMetaCharacters, so a cell can't break the table
        std::string escape_meta(const std::string_view s) {
            std::string out;
            out.reserve(s.size());
            for (const char c : s) {
                switch (c) {
                    case '\n': out += "\\n"; break;
                    case '\r': out += "\\r"; break;
                    case '\t': out += "\\t"; break;
                    case '\f': out += "\\f"; break;
                    case '\b': out += "\\b"; break;
                    case '\v': out += "\\v"; break;
                    case '\a': out += "\\a"; break;
                    default: out += c;
                }
            }
            return out;
        }

        std::string truncate_cell(std::string s, const int truncate) {
            if (truncate <= 0 || java_length(s) <= truncate) return s;
            if (truncate < 4) return java_prefix(s, truncate); // no ellipsis for very short limits
            return java_prefix(s, truncate - 3) + "...";
        }

        // pads `s` with spaces to `width` display columns, on the left (right-aligned) or the right
        std::string pad(const std::string &s, const int width, const bool left, const char fill = ' ') {
            const int missing = width - half_width(s);
            if (missing <= 0) return s;
            return left ? std::string(missing, fill) + s : s + std::string(missing, fill);
        }
    }

    absl::StatusOr<std::string> show_string(const std::vector<std::shared_ptr<arrow::RecordBatch>> &batches,
                                            int num_rows, const int truncate, const bool vertical) {
        num_rows = std::max(num_rows, 0);
        if (batches.empty()) return absl::InternalError("show_string needs at least one (possibly empty) batch");
        const auto &schema = *batches.front()->schema();
        const int num_cols = schema.num_fields();

        // rows[0] is the header
        std::vector<std::vector<std::string>> rows;
        rows.emplace_back();
        for (const auto &f : schema.fields()) rows.front().push_back(escape_meta(f->name()));

        bool has_more = false;
        for (const auto &b : batches) {
            for (int64_t r = 0; r < b->num_rows(); ++r) {
                if (static_cast<int64_t>(rows.size()) - 1 >= num_rows) {
                    has_more = true;
                    break;
                }
                std::vector<std::string> row;
                row.reserve(num_cols);
                for (int c = 0; c < num_cols; ++c) {
                    row.push_back(truncate_cell(escape_meta(format_cell(*b->column(c), r)), truncate));
                }
                rows.push_back(std::move(row));
            }
            if (has_more) break;
        }

        std::string sb;
        if (!vertical) {
            std::vector<int> widths(num_cols, kMinColWidth);
            for (const auto &row : rows) {
                for (int c = 0; c < num_cols; ++c) widths[c] = std::max(widths[c], half_width(row[c]));
            }
            std::string sep = "+";
            for (const int w : widths) absl::StrAppend(&sep, std::string(w, '-'), "+");
            sep += "\n";

            auto append_row = [&](const std::vector<std::string> &row) {
                sb += "|";
                for (int c = 0; c < num_cols; ++c) absl::StrAppend(&sb, pad(row[c], widths[c], truncate > 0), "|");
                sb += "\n";
            };
            sb += sep;
            append_row(rows.front());
            sb += sep;
            for (size_t r = 1; r < rows.size(); ++r) append_row(rows[r]);
            sb += sep;
        } else {
            const auto &names = rows.front();
            int name_width = kMinColWidth;
            for (const auto &n : names) name_width = std::max(name_width, half_width(n));
            int data_width = kMinColWidth;
            for (size_t r = 1; r < rows.size(); ++r) {
                for (const auto &cell : rows[r]) data_width = std::max(data_width, half_width(cell));
            }
            for (size_t r = 1; r < rows.size(); ++r) {
                absl::StrAppend(&sb, pad(absl::StrCat("-RECORD ", r - 1), name_width + data_width + 5, false, '-'), "\n");
                for (int c = 0; c < num_cols; ++c) {
                    absl::StrAppend(&sb, " ", pad(names[c], name_width, false), " | ", pad(rows[r][c], data_width, false),
                                    " \n");
                }
            }
        }

        // the footer has no trailing newline (unlike the table), as in Spark 4
        if (vertical && rows.size() == 1) {
            sb += "(0 rows)";
        } else if (has_more) {
            absl::StrAppend(&sb, "only showing top ", num_rows, num_rows == 1 ? " row" : " rows");
        }
        return sb;
    }

    absl::StatusOr<std::shared_ptr<arrow::RecordBatch>> show_string_batch(std::string text) {
        arrow::StringBuilder builder;
        if (auto s = builder.Append(text); !s.ok()) return absl::InternalError(s.ToString());
        std::shared_ptr<arrow::Array> array;
        if (auto s = builder.Finish(&array); !s.ok()) return absl::InternalError(s.ToString());
        auto schema = arrow::schema({arrow::field("show_string", arrow::utf8(), /*nullable=*/false)});
        return arrow::RecordBatch::Make(std::move(schema), 1, {std::move(array)});
    }

}
