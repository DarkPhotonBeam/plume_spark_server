#pragma once
#include <string_view>

#include <absl/status/status.h>

#include "plume_spark/sql/parser_options.hpp"

namespace plume_spark::sql {

    // Parses `sql` as one Spark SQL statement (Spark's grammar, rule singleStatement) and reports only whether it
    // is syntactically valid: OK, or InvalidArgument with a Spark-style message such as
    // "[PARSE_SYNTAX_ERROR] Syntax error at or near 'FROM'. SQLSTATE: 42601 (line 1, pos 7)".
    absl::Status check_syntax(std::string_view sql, const SqlParserOptions &options = {});

}
