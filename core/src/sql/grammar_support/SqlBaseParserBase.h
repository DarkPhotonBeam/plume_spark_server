#pragma once
// Base class of the parser ANTLR generates from core/grammar/SqlBaseParser.g4: the C++ port of the Java @members
// block of Spark's grammar, which scripts/fetch_grammar.py removes. Member names are those the grammar's
// predicates and actions use, so they must not be renamed.

#include "antlr4-runtime.h"
#include "plume_spark/sql/parser_options.hpp"

namespace plume_spark::sql {

    class SqlBaseParserBase : public antlr4::Parser {
    public:
        explicit SqlBaseParserBase(antlr4::TokenStream *input) : Parser(input) {}

        void configure(const SqlParserOptions &o) {
            legacy_setops_precedence_enabled = o.legacy_setops_precedence;
            legacy_exponent_literal_as_decimal_enabled = o.legacy_exponent_literal_as_decimal;
            SQL_standard_keyword_behavior = o.sql_standard_keyword_behavior;
            double_quoted_identifiers = o.double_quoted_identifiers;
            parameter_substitution_enabled = o.parameter_substitution;
            legacy_identifier_clause_only = o.legacy_identifier_clause_only;
            single_character_pipe_operator_enabled = o.single_character_pipe_operator;
        }

    protected:
        // see SqlParserOptions
        bool legacy_setops_precedence_enabled = false;
        bool legacy_exponent_literal_as_decimal_enabled = false;
        bool SQL_standard_keyword_behavior = false;
        bool double_quoted_identifiers = false;
        bool parameter_substitution_enabled = true;
        bool legacy_identifier_clause_only = false;
        bool single_character_pipe_operator_enabled = true;

        // At a PIPE token: whether the token after it can start a pipe operator's right side, which tells a
        // single-character pipe operator from bitwise OR.
        bool isOperatorPipeStart();

        // STRUCT<> lexes as STRUCT NEQ, so no GT decrements the lexer's complex type counter: do it here.
        void decComplexTypeLevelCounterOfLexer();
    };

}
