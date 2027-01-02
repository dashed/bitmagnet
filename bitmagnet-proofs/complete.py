#!/usr/bin/env python3
"""Fails if a function of a translated crate is not in its translation, as no theorem can be about it.

    complete.py CRATE TRANSLATED.lean [FUNCTION]    FUNCTION, such as `Ledger::new`, has to be missing
    complete.py controls                            plants one thing of each kind, and has to find it

Aeneas writes above each definition where its source begins, so each `fn` in the crate has to be there with
its line. What a macro or a `derive` makes has no `fn` in the source, so it is not seen, and neither is what
only tests are built with.
"""

import re
import sys
from pathlib import Path

CRATES = Path(__file__).resolve().parents[1] / "bitmagnet-rs" / "crates"

FUNCTION = re.compile(r'\s*(?:pub(?:\([^)]*\))? )?(?:(?:default|const|async|unsafe|extern(?: "\w+")?) )*fn (\w+)')
MODULE = re.compile(r"(\s*)(?:pub(?:\([^)]*\))? )?mod (\w+)( \{|;)")
ONLY_IN_TESTS = re.compile(r"\s*#\[cfg\((?:all\()?(?:test|kani)\b")


def functions(text):
    """{line: name} of the functions, and the names of the modules that only tests have."""
    found, modules, of, tests, until = {}, set(), None, False, None
    for number, line in enumerate(text.splitlines(), 1):
        if until is not None:
            until = None if line == until else until
        elif ONLY_IN_TESTS.match(line):
            tests = True
        elif line.lstrip().startswith(("//", "#[")):
            pass  # between `#[cfg(test)]` and what it is about
        else:
            if tests and (module := MODULE.match(line)):
                modules |= {module[2]} if module[3] == ";" else set()
                until = f"{module[1]}}}" if module[3] != ";" else None
            elif line.startswith("impl"):
                of = re.sub(r"<[^<>]*>", "", re.sub(r"<[^<>]*>", "", line)).split(" where")[0]
                of = of.rstrip(" {").split()[-1]
            elif line.startswith("}"):
                of = None
            elif (function := FUNCTION.match(line)) and not tests:
                found[number] = f"{of}::{function[1]}" if of else function[1]
            tests = False
    return found, modules


def missing(sources, translated):
    """The functions that the translation does not have. `sources` are {path from bitmagnet-rs: text}."""
    begins = set(re.findall(r"^ *Source: '([^']+)', lines (\d+):", translated, re.M))
    parsed = {path: functions(text) for path, text in sources.items()}
    only_in_tests = set().union(*(modules for _, modules in parsed.values()))
    return {name for path, (found, _) in parsed.items()
            if not only_in_tests & {Path(path).stem, Path(path).parent.name}
            for line, name in found.items() if (path, str(line)) not in begins}


def problems(crate, sources, translated, without=()):
    lacks = missing(sources, translated)
    for name in sorted(lacks - set(without)):
        yield f"{crate}: `{name}` is not in the translation, so nothing is proven about it. " \
              "Call it from a public function, or name it in crates.txt"
    for name in sorted(set(without) - lacks):
        yield f"{crate}: `{name}` is translated or gone, so take it out of crates.txt"


def controls():
    source = ("impl Ledger {\n    pub fn new() {}\n    #[must_use]\n    pub const fn take(&mut self) {}\n}\n"
              "fn free<T>(t: T) {}\n#[cfg(test)]\nmod tests {\n    fn helper() {}\n}\n"
              "#[cfg(test)]\nmod drive;\n#[cfg(kani)]\nmod kani_proofs;\n"
              "#[cfg(test)]\n#[allow(dead_code)]\nfn probe() {}\nfn last() {}\n")
    sources = {"crates/a/src/lib.rs": source, "crates/a/src/drive.rs": "fn drive() {}\n",
               "crates/a/src/kani_proofs.rs": "fn harness() {}\n"}

    def lean(*lines):
        return "".join(f"    Source: 'crates/a/src/lib.rs', lines {line}:4-99:5\n" for line in lines)

    for name, translated, without, want in (
            ("all are there", lean(2, 4, 6, 18), (), []),
            ("one is left out, as crates.txt says", lean(4, 6, 18), ("Ledger::new",), []),
            ("a method is missing", lean(2, 6, 18), (), ["`Ledger::take` is not in"]),
            ("a function outside of a type is missing", lean(2, 4, 18), (), ["`free` is not in"]),
            ("what follows the tests is missing", lean(2, 4, 6), (), ["`last` is not in"]),
            ("another one than crates.txt says", lean(2, 4, 18), ("Ledger::new",),
             ["`free` is not in", "`Ledger::new` is translated or gone"]),
            ("of another file", lean(2, 4, 6, 18).replace("a/src", "b/src"), (),
             ["`Ledger::new` is", "`Ledger::take` is", "`free` is", "`last` is"]),
    ):
        got = list(problems("a", sources, translated, without))
        if len(got) != len(want) or not all(any(part in line for line in got) for part in want):
            yield f"{name}: {got}, not {want}"


def main():
    if sys.argv[1:] == ["controls"]:
        wrong = list(controls())
    elif len(sys.argv) in (3, 4):
        crate, file, *without = sys.argv[1:]
        sources = {str(path.relative_to(CRATES.parent)): path.read_text()
                   for path in sorted((CRATES / crate / "src").rglob("*.rs"))}
        found = sum(len(functions(text)[0]) for text in sources.values())
        wrong = list(problems(crate, sources, Path(file).read_text(), without)) if found else [
            f"{crate} has no function"]
    else:
        sys.exit(__doc__)
    print(*wrong, sep="\n", end="\n" if wrong else "", file=sys.stderr)
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
