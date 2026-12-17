#include "plume_spark/sql/literals.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace plume_spark::sql {

    namespace {
        void append_utf8(std::string &out, uint32_t cp) {
            if (cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) cp = 0xFFFD;   // not a scalar value
            if (cp < 0x80) {
                out += static_cast<char>(cp);
            } else if (cp < 0x800) {
                out += static_cast<char>(0xC0 | (cp >> 6));
                out += static_cast<char>(0x80 | (cp & 0x3F));
            } else if (cp < 0x10000) {
                out += static_cast<char>(0xE0 | (cp >> 12));
                out += static_cast<char>(0x80 | ((cp >> 6) & 0x3F));
                out += static_cast<char>(0x80 | (cp & 0x3F));
            } else {
                out += static_cast<char>(0xF0 | (cp >> 18));
                out += static_cast<char>(0x80 | ((cp >> 12) & 0x3F));
                out += static_cast<char>(0x80 | ((cp >> 6) & 0x3F));
                out += static_cast<char>(0x80 | (cp & 0x3F));
            }
        }

        bool all_hex(std::string_view s) {
            for (char c : s) if (!absl::ascii_isxdigit(static_cast<unsigned char>(c))) return false;
            return true;
        }

        uint32_t hex_value(std::string_view s) {
            uint32_t v = 0;
            for (char c : s) v = v * 16 + static_cast<uint32_t>(absl::ascii_isdigit(c) ? c - '0' : absl::ascii_tolower(c) - 'a' + 10);
            return v;
        }

        bool is_octal(char c) { return c >= '0' && c <= '7'; }

        bool is_leap(int64_t y) { return (y % 4 == 0 && y % 100 != 0) || y % 400 == 0; }

        // days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's days_from_civil)
        int64_t days_from_civil(int64_t y, unsigned m, unsigned d) {
            y -= m <= 2;
            const int64_t era = (y >= 0 ? y : y - 399) / 400;
            const auto yoe = static_cast<unsigned>(y - era * 400);
            const unsigned doy = (153 * (m > 2 ? m - 3 : m + 9) + 2) / 5 + d - 1;
            const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
            return era * 146097 + static_cast<int64_t>(doe) - 719468;
        }
    }

    std::string unescape_sql_string(std::string_view b) {
        std::string out;
        if (b.size() < 2) return out;
        if (b[0] == 'r' || b[0] == 'R') return std::string(b.substr(2, b.size() - 3));   // raw: r'...' or r"..."

        const char quote = b[0];
        const std::string_view s = b.substr(1, b.size() - 2);
        out.reserve(s.size());
        for (size_t i = 0; i < s.size();) {
            const char c = s[i];
            if (c == quote && i + 1 < s.size() && s[i + 1] == quote) {   // '' inside '...', "" inside "..."
                out += quote;
                i += 2;
                continue;
            }
            if (c != '\\' || i + 1 == s.size()) {
                out += c;
                ++i;
                continue;
            }
            const char e = s[i + 1];
            if (e == 'u' && i + 6 <= s.size() && all_hex(s.substr(i + 2, 4))) {
                uint32_t cp = hex_value(s.substr(i + 2, 4));
                i += 6;
                // a UTF-16 surrogate pair written as two \u escapes is one character
                if (cp >= 0xD800 && cp <= 0xDBFF && i + 6 <= s.size() && s[i] == '\\' && s[i + 1] == 'u' &&
                    all_hex(s.substr(i + 2, 4))) {
                    const uint32_t lo = hex_value(s.substr(i + 2, 4));
                    if (lo >= 0xDC00 && lo <= 0xDFFF) {
                        cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                        i += 6;
                    }
                }
                append_utf8(out, cp);
            } else if (e == 'U' && i + 10 <= s.size() && all_hex(s.substr(i + 2, 8))) {
                append_utf8(out, hex_value(s.substr(i + 2, 8)));
                i += 10;
            } else if (e >= '0' && e <= '3' && i + 4 <= s.size() && is_octal(s[i + 2]) && is_octal(s[i + 3])) {
                append_utf8(out, static_cast<uint32_t>((e - '0') * 64 + (s[i + 2] - '0') * 8 + (s[i + 3] - '0')));
                i += 4;
            } else {
                switch (e) {
                    case '0': out += '\0'; break;
                    case 'b': out += '\b'; break;
                    case 'n': out += '\n'; break;
                    case 'r': out += '\r'; break;
                    case 't': out += '\t'; break;
                    case 'Z': out += '\x1A'; break;
                    case '%': out += "\\%"; break;   // kept escaped for LIKE patterns
                    case '_': out += "\\_"; break;
                    default: out += e; break;        // \\ \' \" and any other character: itself
                }
                i += 2;
            }
        }
        return out;
    }

    absl::StatusOr<int32_t> parse_date_literal(std::string_view s) {
        const auto invalid = [&] {
            return absl::InvalidArgumentError(absl::StrCat(
                "[INVALID_TYPED_LITERAL] The value of the typed literal \"DATE\" is invalid: '", s, "'. SQLSTATE: 42604"));
        };
        std::string_view t = absl::StripAsciiWhitespace(s);
        bool negative = false;
        if (!t.empty() && (t.front() == '-' || t.front() == '+')) {
            negative = t.front() == '-';
            t.remove_prefix(1);
        }
        // up to three segments: year (4-7 digits), month and day (1-2 digits each), separated by '-'
        int64_t seg[3] = {0, 1, 1};
        int n = 0;
        size_t i = 0;
        while (n < 3) {
            const size_t start = i;
            seg[n] = 0;   // was the default for a missing month or day
            while (i < t.size() && absl::ascii_isdigit(static_cast<unsigned char>(t[i]))) seg[n] = seg[n] * 10 + (t[i++] - '0');
            const size_t digits = i - start;
            if (n == 0 ? digits < 4 || digits > 7 : digits < 1 || digits > 2) return invalid();
            if (n == 0) seg[0] = negative ? -seg[0] : seg[0];
            ++n;
            if (i == t.size()) break;
            if (n < 3 && t[i] == '-') {
                ++i;
                continue;
            }
            if (n == 3 && (t[i] == ' ' || t[i] == 'T')) break;   // a time part after the day is ignored
            return invalid();
        }
        if (n < 3 && i != t.size()) return invalid();
        const auto [y, m, d] = seg;
        static constexpr int kDays[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
        if (m < 1 || m > 12) return invalid();
        const int max_day = kDays[m - 1] + (m == 2 && is_leap(y) ? 1 : 0);
        if (d < 1 || d > max_day) return invalid();
        const int64_t days = days_from_civil(y, static_cast<unsigned>(m), static_cast<unsigned>(d));
        if (days < INT32_MIN || days > INT32_MAX) return invalid();
        return static_cast<int32_t>(days);
    }

}
