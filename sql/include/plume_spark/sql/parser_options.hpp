#pragma once

namespace plume_spark::sql {

    // The switches of Spark's SQL grammar (the members its predicates test), with Spark's defaults.
    struct SqlParserOptions {
        // spark.sql.legacy.setopsPrecedence.enabled: INTERSECT binds no tighter than UNION and EXCEPT
        bool legacy_setops_precedence = false;
        // spark.sql.legacy.exponentLiteralAsDecimal.enabled: 1E2 is a decimal rather than a double
        bool legacy_exponent_literal_as_decimal = false;
        // spark.sql.ansi.enabled && spark.sql.ansi.enforceReservedKeywords: ANSI reserved keywords
        bool sql_standard_keyword_behavior = false;
        // spark.sql.ansi.enabled && spark.sql.ansi.doubleQuotedIdentifiers: "x" is an identifier, not a string
        bool double_quoted_identifiers = false;
        // parameter markers (? and :name) are allowed wherever a literal is
        bool parameter_substitution = true;
        // spark.sql.legacy.identifierClause: only the legacy IDENTIFIER(expression) syntax
        bool legacy_identifier_clause_only = false;
        // a single '|' can start a SQL pipe operator, like '|>'
        bool single_character_pipe_operator = true;
    };

}
