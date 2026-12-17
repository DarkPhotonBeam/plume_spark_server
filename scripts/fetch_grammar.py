#!/usr/bin/env python3
"""Downloads Spark's SQL grammar (SqlBaseLexer.g4, SqlBaseParser.g4) into core/grammar, adapted for ANTLR's C++ target.

Usage: scripts/fetch_grammar.py [--tag v4.3.0]   (or SPARK_TAG=...)

Spark's grammar embeds Java: two @members blocks, a Java @header and three Java actions. ANTLR copies embedded code
verbatim into whatever it generates and has no per-language actions, so these are the only edits. The logic now lives
in hand-written C++ base classes (core/src/sql/grammar_support), which the generated lexer and parser derive from
(CMake passes -DsuperClass). All other embedded predicates and actions are plain calls or flags, valid C++ as they are.

Each edit must match exactly once, and afterwards every embedded action or predicate must be a plain call or flag;
otherwise the script stops, writes nothing, and names the problem. That means a Spark upgrade changed the grammar
where we depend on it: port the new Java to the base classes and adapt EDITS. Review the result with `git diff`.
"""
import argparse
import os
import re
import sys
import urllib.request
from pathlib import Path

BASE = "https://raw.githubusercontent.com/apache/spark/{tag}/sql/api/src/main/antlr4/org/apache/spark/sql/catalyst/parser/{file}"
DEST = Path(__file__).resolve().parent.parent / "core" / "grammar"

# (file, description, regex, replacement); each regex must match exactly once
EDITS = [
    ("SqlBaseLexer.g4", "Java imports -> include of the C++ lexer base class",
     r"^@header \{\nimport java\.util\.ArrayDeque;\nimport java\.util\.Deque;\n\}\n",
     '@postinclude {\n#include "SqlBaseLexerBase.h"\n}\n'),
    ("SqlBaseLexer.g4", "Java @members -> SqlBaseLexerBase",
     r"^@members \{\n.*?^\}\n", ""),
    ("SqlBaseLexer.g4", "dollar-quoted string start (tags.push)",
     r"\{tags\.push\(getText\(\)\);\}", "{pushDollarTag();}"),
    ("SqlBaseLexer.g4", "dollar-quoted string end (tags.peek / tags.pop)",
     r"\{getText\(\)\.equals\(tags\.peek\(\)\)\}\? \{tags\.pop\(\);\}", "{isDollarTagEnd()}? {popDollarTag();}"),
    ("SqlBaseParser.g4", "Java @members -> SqlBaseParserBase",
     r"^@members \{\n.*?^\}\n", '@postinclude {\n#include "SqlBaseParserBase.h"\n}\n'),
    ("SqlBaseParser.g4", "STRUCT<> resets the lexer's complex type counter (Java cast to the lexer)",
     r"\{\(\(SqlBaseLexer\) getTokenStream\(\)\.getTokenSource\(\)\)\.decComplexTypeLevelCounter\(\);\}",
     "{decComplexTypeLevelCounterOfLexer();}"),
]

GRAMMAR_DECL = re.compile(r"^(lexer|parser) grammar \w+;$", re.M)
# what embedded code may be after the edits: a flag or a call, possibly negated, e.g. {!isHint()}? or {pushDollarTag();}
PLAIN_CODE = re.compile(r"^!?[A-Za-z_][A-Za-z0-9_]*(\(\))?;?$")
# named actions and options blocks, whose braces hold no rule code
BLOCK_PREFIX = re.compile(r"(@postinclude|options)\s*$")


def embedded_code(text):
    """Yields (line, code) for every {...} in the grammar, skipping string literals, char sets and comments."""
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        if text.startswith("//", i):
            i = text.find("\n", i) + 1 or n
        elif text.startswith("/*", i):
            i = text.find("*/", i + 2) + 2
        elif c in "'[":
            close = "'" if c == "'" else "]"
            i += 1
            while i < n and text[i] != close:
                i += 2 if text[i] == "\\" else 1
            i += 1
        elif c == "{":
            start, depth = i, 0
            while True:
                depth += {"{": 1, "}": -1}.get(text[i], 0)
                i += 1
                if depth == 0:
                    break
            if not BLOCK_PREFIX.search(text[:start]):
                yield text.count("\n", 0, start) + 1, text[start + 1:i - 1].strip()
        else:
            i += 1


def provenance(tag, edits):
    lines = [f"// Spark's grammar at {tag}, adapted for ANTLR's C++ target by scripts/fetch_grammar.py. Changes:"]
    lines += [f"//  - {d}" for d in edits]
    lines.append("// Do not edit by hand: rerun the script (see its docstring).")
    return "\n".join(lines) + "\n"


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--tag", default=os.environ.get("SPARK_TAG", "v4.3.0"))
    tag = ap.parse_args().tag

    out, errors = {}, []
    for file in ("SqlBaseLexer.g4", "SqlBaseParser.g4"):
        print(f"fetching {file} at {tag}")
        with urllib.request.urlopen(BASE.format(tag=tag, file=file)) as r:
            text = r.read().decode("utf-8")
        applied = []
        for f, desc, pattern, repl in EDITS:
            if f != file:
                continue
            text, count = re.subn(pattern, lambda _: repl, text, flags=re.M | re.S)
            if count != 1:
                errors.append(f"{file}: edit '{desc}' matched {count} times, expected 1")
            applied.append(desc)
        for line, code in embedded_code(text):
            if not PLAIN_CODE.match(code):
                errors.append(f"{file}:{line}: embedded code is not a plain call or flag (Java?): {{{code}}}")
        decl = GRAMMAR_DECL.search(text)
        if not decl:
            errors.append(f"{file}: no grammar declaration found")
            continue
        out[file] = text[:decl.start()] + provenance(tag, applied) + "\n" + text[decl.start():]

    if errors:
        print("\n".join(["grammar not written:"] + errors), file=sys.stderr)
        return 1
    DEST.mkdir(parents=True, exist_ok=True)
    for file, text in out.items():
        (DEST / file).write_text(text, encoding="utf-8")
    print(f"done: wrote {', '.join(out)} to {DEST}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
