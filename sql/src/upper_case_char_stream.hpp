#pragma once

#include "antlr4-runtime.h"

namespace plume_spark::sql {

    // Wraps the input so the lexer sees it upper-cased, while token text keeps the original case. Spark's
    // grammar spells keywords and letters upper-case only and relies on this (Spark's UpperCaseCharStream).
    // Spark upper-cases with Character.toUpperCase; this does ASCII only. Every keyword is ASCII, and the
    // lexer matches other letters with \p{L}, so the difference only shows for the few non-ASCII letters whose
    // upper case is ASCII (dotless ı, long ſ): Spark would read "ſelect" as SELECT.
    class UpperCaseCharStream final : public antlr4::CharStream {
    public:
        explicit UpperCaseCharStream(antlr4::CharStream &wrapped) : wrapped_(wrapped) {}

        size_t LA(ssize_t i) override {
            const size_t c = wrapped_.LA(i);
            return c >= 'a' && c <= 'z' ? c - ('a' - 'A') : c;   // EOF and 0 pass through unchanged
        }

        void consume() override { wrapped_.consume(); }
        ssize_t mark() override { return wrapped_.mark(); }
        void release(ssize_t marker) override { wrapped_.release(marker); }
        size_t index() override { return wrapped_.index(); }
        void seek(size_t index) override { wrapped_.seek(index); }
        size_t size() override { return wrapped_.size(); }
        std::string getSourceName() const override { return wrapped_.getSourceName(); }
        std::string getText(const antlr4::misc::Interval &interval) override { return wrapped_.getText(interval); }
        std::string toString() const override { return wrapped_.toString(); }

    private:
        antlr4::CharStream &wrapped_;
    };

}
