#pragma once
// Runs Spark's SQL grammar over a string, like Spark's ParseDriver: upper-cased input, a fast SLL pass and an
// LL pass only if that fails, and Spark-style errors.

#include <memory>
#include <optional>
#include <string_view>

#include <absl/status/status.h>
#include <absl/status/statusor.h>

#include "SqlBaseLexer.h"    // generated
#include "SqlBaseParser.h"   // generated
#include "plume_spark/sql/parser_options.hpp"
#include "upper_case_char_stream.hpp"

namespace plume_spark::sql {

    // Keeps the first syntax error reported by the lexer or parser.
    class FirstErrorListener final : public antlr4::BaseErrorListener {
    public:
        void syntaxError(antlr4::Recognizer *recognizer, antlr4::Token *offending, size_t line,
                         size_t pos, const std::string &msg, std::exception_ptr e) override;

        const std::optional<absl::Status> &error() const { return error_; }

    private:
        std::optional<absl::Status> error_;
    };

    // A parsed statement. The parse tree belongs to the parser, which needs the token stream, lexer and input,
    // so all of them live here; members are destroyed in reverse order, the parser first.
    struct ParsedStatement {
        explicit ParsedStatement(std::string_view sql);
        ParsedStatement(const ParsedStatement &) = delete;
        ParsedStatement &operator=(const ParsedStatement &) = delete;

        FirstErrorListener errors;
        antlr4::ANTLRInputStream input;
        UpperCaseCharStream upper;
        gen::SqlBaseLexer lexer;
        antlr4::CommonTokenStream tokens;
        gen::SqlBaseParser parser;
        gen::SqlBaseParser::SingleStatementContext *tree = nullptr;   // owned by `parser`
    };

    absl::StatusOr<std::unique_ptr<ParsedStatement>> parse_statement(std::string_view sql,
                                                                     const SqlParserOptions &options);

}
