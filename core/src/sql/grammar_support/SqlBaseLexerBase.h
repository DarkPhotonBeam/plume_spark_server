#pragma once
// Base class of the lexer ANTLR generates from core/grammar/SqlBaseLexer.g4: the C++ port of the Java @members
// block of Spark's grammar, which scripts/fetch_grammar.py removes. Method names are those the grammar's
// actions and predicates call.

#include <string>
#include <vector>

#include "antlr4-runtime.h"

namespace plume_spark::sql {

    class SqlBaseLexerBase : public antlr4::Lexer {
    public:
        explicit SqlBaseLexerBase(antlr4::CharStream *input) : Lexer(input) {}

        // Set when the input ends inside a /* comment; the parse driver turns it into an error.
        bool has_unclosed_bracketed_comment = false;

        // Also called by the parser: `STRUCT<>` lexes as STRUCT NEQ, so no GT closes the STRUCT.
        void decComplexTypeLevelCounter() {
            if (complex_type_level_counter_ > 0) --complex_type_level_counter_;
        }

    protected:
        // Whether the token just matched (containing a dot) is a valid decimal: the next character is not a
        // letter, digit or underscore. "2.3_" and "2.3W" are not, "34.E2+0.12" is. Only checks A-Z because the
        // input is upper-cased (UpperCaseCharStream), like in Spark.
        bool isValidDecimal() {
            const size_t c = _input->LA(1);
            return !((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_');
        }

        // After "/*": a following '+' makes it a hint, not a comment.
        bool isHint() { return _input->LA(1) == '+'; }

        void markUnclosedComment() { has_unclosed_bracketed_comment = true; }

        // ARRAY, MAP and STRUCT open a complex type, whose closing '>' must not lex as part of '>>' or '>>>'.
        void incComplexTypeLevelCounter() { ++complex_type_level_counter_; }
        bool isShiftRightOperator() const { return complex_type_level_counter_ == 0; }

        // Dollar-quoted strings ($tag$ ... $tag$): the open tags, innermost last.
        void pushDollarTag() { dollar_tags_.push_back(getText()); }
        bool isDollarTagEnd() { return !dollar_tags_.empty() && getText() == dollar_tags_.back(); }
        void popDollarTag() { dollar_tags_.pop_back(); }

    private:
        int complex_type_level_counter_ = 0;
        std::vector<std::string> dollar_tags_;
    };

}
