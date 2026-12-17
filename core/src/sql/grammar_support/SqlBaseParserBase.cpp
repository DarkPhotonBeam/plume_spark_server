#include "SqlBaseParserBase.h"

#include "SqlBaseLexer.h"   // generated: the token types (the parser's are the same, via tokenVocab)
#include "SqlBaseLexerBase.h"

namespace plume_spark::sql {

    bool SqlBaseParserBase::isOperatorPipeStart() {
        if (!single_character_pipe_operator_enabled) return false;
        using L = gen::SqlBaseLexer;
        // the current token is PIPE; look at the one after it
        switch (_input->LA(2)) {
            case L::SELECT: case L::EXTEND: case L::SET: case L::DROP:
            case L::AS: case L::WHERE: case L::PIVOT: case L::UNPIVOT:
            case L::TABLESAMPLE: case L::INNER: case L::CROSS: case L::LEFT:
            case L::RIGHT: case L::FULL: case L::NATURAL: case L::SEMI:
            case L::ANTI: case L::ASOF: case L::JOIN: case L::UNION: case L::EXCEPT:
            case L::SETMINUS: case L::INTERSECT: case L::ORDER: case L::CLUSTER:
            case L::DISTRIBUTE: case L::SORT: case L::LIMIT: case L::OFFSET:
            case L::AGGREGATE: case L::WINDOW: case L::LATERAL: case L::BIN:
                return true;
            default:
                return false;
        }
    }

    void SqlBaseParserBase::decComplexTypeLevelCounterOfLexer() {
        if (auto *lexer = dynamic_cast<SqlBaseLexerBase *>(getTokenStream()->getTokenSource()))
            lexer->decComplexTypeLevelCounter();
    }

}
