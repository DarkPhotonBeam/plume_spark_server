#include "parse_driver.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>

#include "plume_spark/sql/parser.hpp"

namespace plume_spark::sql {

    namespace {
        constexpr std::string_view kSyntaxErrorState = "SQLSTATE: 42601";

        // the offending token as Spark shows it in syntax errors
        std::string token_display(const antlr4::Token &t) {
            if (t.getType() == antlr4::Token::EOF) return "end of input";
            return absl::StrCat("'", absl::StrReplaceAll(t.getText(), {{"\n", "\\n"}, {"\r", "\\r"}, {"\t", "\\t"}}),
                                "'");
        }
    }

    void FirstErrorListener::syntaxError(antlr4::Recognizer *, antlr4::Token *offending, size_t line, size_t pos,
                                         const std::string &msg, std::exception_ptr) {
        if (error_) return;
        // a parser error names the token it failed at; a lexer error has none, only ANTLR's message
        const std::string what = offending ? absl::StrCat(" at or near ", token_display(*offending))
                                           : absl::StrCat(": ", msg);
        error_ = absl::InvalidArgumentError(absl::StrCat("[PARSE_SYNTAX_ERROR] Syntax error", what, ". ",
                                                         kSyntaxErrorState, " (line ", line, ", pos ", pos, ")"));
    }

    ParsedStatement::ParsedStatement(std::string_view sql)
        : input(sql), upper(input), lexer(&upper), tokens(&lexer), parser(&tokens) {}

    absl::StatusOr<std::unique_ptr<ParsedStatement>> parse_statement(std::string_view sql,
                                                                     const SqlParserOptions &options) {
        auto p = std::make_unique<ParsedStatement>(sql);
        p->lexer.removeErrorListeners();
        p->lexer.addErrorListener(&p->errors);
        p->parser.removeErrorListeners();
        p->parser.configure(options);

        auto *atn = p->parser.getInterpreter<antlr4::atn::ParserATNSimulator>();
        try {
            // First the faster SLL prediction, giving up at the first error. It accepts no invalid input and
            // almost all valid input; on an error the input is still reparsed with full LL before reporting it.
            // No error listener on the parser yet: the bail strategy still reports the error it gives up at.
            atn->setPredictionMode(antlr4::atn::PredictionMode::SLL);
            p->parser.setErrorHandler(std::make_shared<antlr4::BailErrorStrategy>());
            p->tree = p->parser.singleStatement();
        } catch (const antlr4::ParseCancellationException &) {
            p->tokens.seek(0);
            p->parser.reset();
            p->parser.addErrorListener(&p->errors);
            atn->setPredictionMode(antlr4::atn::PredictionMode::LL);
            p->parser.setErrorHandler(std::make_shared<antlr4::DefaultErrorStrategy>());
            p->tree = p->parser.singleStatement();
        }

        // An unclosed comment swallows the rest of the input, so it is the likely cause of any syntax error too.
        if (p->lexer.has_unclosed_bracketed_comment) {
            return absl::InvalidArgumentError(absl::StrCat(
                "[UNCLOSED_BRACKETED_COMMENT] Found an unclosed bracketed comment. Please, append */ at the end of "
                "the comment. ", kSyntaxErrorState));
        }
        if (p->errors.error()) return *p->errors.error();
        return p;
    }

    absl::Status check_syntax(std::string_view sql, const SqlParserOptions &options) {
        try {
            return parse_statement(sql, options).status();
        } catch (const std::exception &e) {   // the runtime only throws for internal errors; keep them from callers
            return absl::InternalError(absl::StrCat("SQL parser failed: ", e.what()));
        }
    }

}
