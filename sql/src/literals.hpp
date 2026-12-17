#pragma once
// Spark SQL literal text -> values, as Spark's parser reads them.

#include <cstdint>
#include <string>
#include <string_view>

#include <absl/status/statusor.h>

namespace plume_spark::sql {

    // The value of one string literal token, quotes included: 'it''s', "a\tb", r'C:\raw'. Spark's
    // unescapeSQLString (spark.sql.parser.escapedStringLiterals=false): backslash escapes (\n, \t, \uXXXX,
    // \UXXXXXXXX, octal \ddd, ...; \% and \_ keep their backslash for LIKE), a doubled quote is one quote, and raw
    // strings (r'...') are taken as they are.
    std::string unescape_sql_string(std::string_view token);

    // DATE 'yyyy[-[m]m[-[d]d]]' (anything after a ' ' or 'T' following the day is ignored, like Spark's
    // stringToDate) -> days since 1970-01-01. InvalidArgument for anything else.
    absl::StatusOr<int32_t> parse_date_literal(std::string_view s);

}
