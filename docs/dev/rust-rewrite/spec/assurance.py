#!/usr/bin/env python3
"""Checks assurance.toml, which says how well each guarantee of the Rust port is established.

  assurance.py check     Fails if a guarantee claims a level without the evidence for it, if there is
                         a way around an owner that the file does not name, if a guarantee names a
                         rule of Semguard that does not exist, if none names one that does, if a crate's
                         clippy.toml lacks a line of the one for all, if a crawler module with a branch is missing
                         from the inventory, or if ../assurance.md is out of date.
  assurance.py write     Writes ../assurance.md.
  assurance.py controls  Plants one wrong thing of each kind, and fails if one of them gets through, or if a
                         harmless change doesn't.
  assurance.py decisions Prints each module of the crawler that decides something, with the row or the issue for it.

It runs nothing. What it takes for evidence are the lines of campaigns.txt, and campaigns.py fails
if one of those did not run or ended in another way. evidence.py says what a line is about.
"""

import re
import sys
import tomllib
from copy import deepcopy
from fnmatch import fnmatchcase
from functools import cache
from pathlib import Path

sys.dont_write_bytecode = True
import evidence
from campaigns import entries
from evidence import CRATES, ROOT, SPEC, built_from

RULES = ROOT / "bitmagnet-rs" / ".semguard" / "rules"
PAGE = SPEC.parent / "assurance.md"

LEVELS = {
    1: "formal specification",
    2: "model verified",
    3: "implementation conforms",
    4: "correct by construction",
    5: "implementation proven",
    6: "refinement proven",
}
# What can establish a level: kinds of lines in campaigns.txt.
KINDS = {
    # `inductive` is a proof by Spock that a model keeps its rules at every size.
    2: ("model", "chart", "theorem", "inductive"),
    3: ("driver", "trace", "generated", "test"),
    5: ("harness", "proof"),
    6: ("refinement",),
}
TEXTS = ("id", "part", "promise", "priority", "missing", "change", "technique", "accept")


def campaigns():
    """Each line of campaigns.txt, and whether it holds, was refused, or says neither."""
    lines = {}
    for _, campaign, ended, _ in entries((SPEC / "campaigns.txt").read_text()):
        lines[campaign] = evidence.judged(campaign, ended)
    return lines


def modules(text, after=""):
    """The modules in files of their own that a file names, and the path if it gives one."""
    for more, name in re.findall(after + r"((?:#\[[^\n]*\n)*)(?:pub(?:\([a-z]+\))? )?mod (\w+);", text):
        path = re.search(r'path = "([^"]+)"', more)
        yield name, path and path[1]


def places(file, name, path):
    """Where the module can be that `file` names."""
    if path:
        return {file.parent / path}
    is_first = file.name in ("lib.rs", "main.rs", "mod.rs") or file.parent.name == "bin"
    folder = file.parent if is_first else file.with_suffix("")
    return {folder / f"{name}.rs", folder / name / "mod.rs"}


# Up to the first line that is only a brace. If a string of a test has such a line, the rest of
# the module counts as production code, so that is a false alarm and hides nothing.
TESTS = re.compile(r"^#\[cfg\((?:all\()?(?:test|kani)\b[^\n]*\]\n(?:#\[[^\n]*\n)*"
                   r"(?:pub(?:\([a-z]+\))? )?mod \w+ \{\n.*?^\}$", re.MULTILINE | re.DOTALL)


def without_tests(text):
    """A Rust file without its test modules and comments. What follows a module stays."""
    return "\n".join(line for line in TESTS.sub("", text).splitlines()
                     if not line.lstrip().startswith("//"))


def production():
    """The text of the Rust programs and libraries, without tests, proofs and comments."""
    sources = {file: file.read_text() for file in CRATES.glob("*/src/**/*.rs")}
    only_in_tests = set()
    for file, text in sources.items():
        for name, path in modules(text, r"#\[cfg\((?:all\()?(?:test|kani)\b[^\n]*\]\n"):
            only_in_tests |= places(file, name, path)
    # The modules of such a module are for tests as well.
    look_at = only_in_tests & sources.keys()
    while look_at:
        file = look_at.pop()
        for name, path in modules(sources[file]):
            more = places(file, name, path) & sources.keys() - only_in_tests
            only_in_tests |= more
            look_at |= more
    lines = {}
    for file, text in sources.items():
        if file in only_in_tests:
            continue
        lines[str(file.relative_to(CRATES))] = without_tests(text)
    return lines


ITEM = re.compile(r"^( *)pub(?:\([a-z]+\))? (?:const |async |unsafe )*"
                  r"(?:fn|struct|enum|trait|const|type|static) (\w+)")


@cache
def vocabulary(text):
    """The words of a module, and what it offers: its public items, and the methods that it adds to
    types from elsewhere."""
    # To name something in a `use` or a `pub use` is not to use it.
    text = re.sub(r"^\s*(?:pub(?:\([a-z]+\))? )?use [^;]*;", "", text, flags=re.M)
    words = set(re.findall(r"\w+", text)) | set(re.findall(r"(?=\b(\w+::\w+))", text))
    names, methods, of = set(), {}, None
    for line in text.splitlines():
        if line.startswith("impl"):
            of = re.sub(r"<.*?>+", "", line.split(" where")[0]).rstrip(" {").split()[-1]
        elif item := ITEM.match(line):
            (methods.setdefault(of, set()) if item[1] else names).add(item[2])
    return words, names.union(*(more for of, more in methods.items() if of not in names))


@cache
def uses(sources, programs=None):
    """The modules of programs and their libraries, for all programs or for these, each with the others that use it.

    A module counts as a caller if its body mentions a public name from another module and it does not
    define that name itself. Only callers that are themselves in use count. An alias can hide a use and
    unrelated items with the same name can suggest one."""
    programs = programs or {file.parent.parent.name for file in CRATES.glob("*/src/main.rs")} \
        | {file.parent.parent.parent.name for file in CRATES.glob("*/src/bin/*.rs")}
    built = set().union(*(built_from(program) for program in programs))
    names, words = {}, {}
    for file, text in sources:
        crate, _, module = file.partition("/src/")
        if crate in built:
            words[file], offers = vocabulary(text)
            names[file] = set() if re.search(r"^bin/|(^|/)(main|lib|mod)\.rs$", module) else offers
    found = set()
    while True:
        users = {}
        for file in words.keys() - found:
            for word in words[file] - names[file]:
                users.setdefault(word, set()).add(file)
        used = {file: set().union(*(users.get(name, set()) | users.get(f"{Path(file).stem}::{name}", set())
                                    for name in names[file])) for file in names.keys() - found}
        more = {file for file, by in used.items() if names[file] and not by}
        if not more:
            return found, used
        found |= more


def unused(sources, programs=None):
    """The modules that nothing but tests uses."""
    return uses(sources, programs)[0]


FUNCTION = re.compile(r"^ *(?:pub(?:\([a-z]+\))? )?(?:const |async |unsafe )*fn (\w+)", re.M)
BRANCH = re.compile(r"\b(?:match|if|while)\b|\b(?:select|matches)!|\.(?:filter|then|then_some|min|max|clamp|"
                    r"unwrap_or\w*|map_or\w*|is_\w+_and|is_none_or|or_else|take_while|skip_while)\(")


@cache
def deciding(sources, program):
    """The modules that a program uses and in which something can go one way or the other: the functions where."""
    built, idle, found = built_from(program), unused(sources, (program,)), {}
    for file, text in sources:
        if file.partition("/src/")[0] in built and file not in idle:
            starts = list(FUNCTION.finditer(text))
            ends = [start.start() for start in starts[1:]] + [len(text)]
            if functions := [start[1] for start, end in zip(starts, ends) if BRANCH.search(text, start.end(), end)]:
                found[file] = functions
    return found


def without_a_row(guarantees, decisions, sources):
    """The modules in which the program decides something, and nothing says where that is proven or to be proven."""
    program, still_open, nothing = decisions["program"], decisions["open"], decisions["nothing"]
    if program != "bitmagnet-dht-crawler-app":
        yield "[decisions] must name bitmagnet-dht-crawler-app"
        return
    found = deciding(tuple(sources.items()), program)
    if not found:
        yield f"[decisions] found no modules of {program}"
    rows = {path.removeprefix(f"{CRATES.relative_to(ROOT)}/") for guarantee in guarantees
            if program in guarantee.get("programs", []) for path in guarantee.get("owner", [])}
    for file in sorted(found.keys() - rows - still_open.keys() - nothing.keys()):
        yield (f"{file}: {program} decides something here, in {', '.join(found[file])}, and nothing says where that is "
               f"proven. It needs a row that names {program}, or a line under [decisions.open] or [decisions.nothing]")
    for file in sorted(still_open.keys() | nothing.keys()):
        if file not in found:
            yield f"{file} is under [decisions], but {program} decides nothing there, or it is gone"
        elif file in nothing and (file in rows or file in still_open):
            yield f"{file} is under [decisions.nothing], but it has a row or an issue"
    for file, what in still_open.items():
        if vague(what.partition("[#")[0]) or not re.search(
                r"\[#([1-9][0-9]*)\]\(https://github\.com/dashed/bitmagnet/issues/\1\)\.?$", what):
            yield f"{file}: [decisions.open] has to say what is decided there, and then the issue that is about it"
    yield from (f"{file}: [decisions.nothing] has to say why there is nothing to prove"
                for file, why in nothing.items() if vague(why))


@cache
def has(pattern, text):
    return bool(re.search(pattern, text))


def only_in(name, pattern, wanted, sources):
    found = {file for file, text in sources.items() if has(pattern, text)}
    for file in sorted(found - set(wanted)):
        yield f"{name}: {file} goes around the owner: `{pattern}`"
    for file in sorted(set(wanted) - found):
        yield f"{name}: {file} has no `{pattern}` any more, so take it off the list"


def semguard():
    """Semguard's rules about guarded places. .semguard/check.py plants a way around each of these places."""
    return {rule.stem for rule in RULES.glob("*.dl") if "\ndoor(" in rule.read_text()}


def vague(text):
    return len(re.findall(r"\w+", text)) < 4


def sorted_out(guarantee, lines):
    """The lines that count for the guarantee, as (line, what it is about, whether it holds), those that do
    not and why, and what is wrong with `evidence`, `elsewhere`, `runs` and `asks`."""
    counted, others, wrong = [], {}, []
    patterns, elsewhere = guarantee.get("evidence", []), guarantee.get("elsewhere", {})
    for pattern in patterns:
        found = [line for line in lines if fnmatchcase(line, pattern)]
        if not found:
            wrong.append(f"campaigns.txt has no `{pattern}`")
        elif all(lines[line] is None for line in found):
            wrong.append(f"nothing that `{pattern}` stands for holds or is refused")
        for line in found:
            kind, (about, why) = line.split()[0], evidence.source(line, guarantee)
            if about:
                counted.append((line, about, lines[line]))
            elif pattern in elsewhere and kind in KINDS[3]:
                # What it says is about something else, so its control is one for that, and not for this.
                if lines[line]:
                    counted.append((line, None, True))
            elif kind in ("generated", "test"):
                others.setdefault(pattern, why)
            else:
                others[pattern] = why
                wrong.append(f"`{line}` is not about it: {why}")
    for pattern, why in elsewhere.items():
        about = [evidence.source(line, guarantee)[0] for line in lines if fnmatchcase(line, pattern)]
        if pattern not in patterns or all(about):
            wrong.append(f"`{pattern}` is in `elsewhere`, but not in `evidence`, or it is about this")
        if vague(why):
            wrong.append(f"`elsewhere` has to say why `{pattern}` counts here")
    for field in ("runs", "asks"):
        for pattern in guarantee.get(field, {}):
            why = f"it is in `{field}`, but not in `evidence`" if pattern not in patterns else others.get(pattern)
            if why:
                wrong.append(f"`{pattern}` does not count: {why}")
    return counted, others, wrong


def judges(about, path):
    """Whether a proof about this module or crate is one about the file."""
    return about in (evidence.module_of(path), *evidence.crates_of([path]))


def without_proof(guarantee, counted, level):
    """What `states` lacks, which says where the promise is proven, and which files of the owner have no
    proof or no control. Or a proof about one file would do for each that is put beside it."""
    states, unproven = guarantee.get("states", {}), guarantee.get("unproven", {})
    if not states:
        yield f"level {level} needs `states`: each proof that states a part of the promise, and which part"
        return
    of_level = [(line, about, holds) for line, about, holds in counted if line.split()[0] in KINDS[level]]
    proofs = {line: about for line, about, holds in of_level if holds and about}
    refused = {about for _, about, holds in of_level if holds is False}
    claimed = [l for l in guarantee.get("levels", []) if l >= 5] or [level]
    if level == min(claimed):
        all_kinds = {kind for l in claimed for kind in KINDS.get(l, ())}
        all_proofs = {line: about for line, about, holds in counted
                      if holds and about and line.split()[0] in all_kinds}
        for line, says in states.items():
            if line not in all_proofs:
                yield f"`{line}` is in `states`, but it is no proof about its `owner` that holds, by its full name"
            elif vague(says):
                yield f"`states` has to say which part of the promise `{line}` proves"
    for path in guarantee["owner"]:
        stated = [line for line in states if line in proofs and judges(proofs[line], path)]
        if path in unproven:
            if stated:
                yield f"{path} is in `unproven`, but `states` has a proof about it"
            if 3 not in guarantee["levels"]:
                yield f"{path} is in `unproven`, so level 3 has to cover it"
        elif not stated:
            yield f"level {level} says nothing about {path}: no line in `states` is about it"
        elif not (refused & {proofs[line] for line in stated}
                  or any(evidence.noticed(listed, [path], stated) for listed in guarantee.get("planted", []))):
            yield (f"level {level} needs something that is refused for {path}: a list in `planted` with a bug "
                   "that a line in `states` notices. A sentence is no control")
    # A proof also stops at right code that is written in another way. So alone it doesn't show a mistake.
    for path, bug, listed in evidence.without_a_test():
        if path in guarantee["owner"]:
            yield f"level {level} needs a test that notices each bug planted in {path}, and {listed} has none for `{bug}`"


def unwatched(guarantee, lines, rules):
    """What a proof takes for granted has to stand somewhere, and something has to notice if it is not so."""
    for one in guarantee.get("assumes", []):
        what, (path, _, item) = one.get("what", ""), one.get("where", "").partition("::")
        if vague(what):
            yield "`assumes` has to say `what`"
        elif not (ROOT / path).is_file() or not re.search(rf"\b(fn|struct|enum|trait|type) {re.escape(item) or '$'}\b",
                                                         (ROOT / path).read_text()):
            yield f"it assumes that {what}, and {one.get('where')} does not exist"
        elif not one.get("watched"):
            yield f"it assumes that {what}, and nothing watches over it"
        for watch in one.get("watched", []):
            listed, _, bug = watch.partition(".toml: ")
            if bug:
                holds = (SPEC / f"{listed}.toml").is_file() and bug in evidence.noticed_by_tests(listed)
            else:
                holds = watch.removeprefix("rule ") in rules if watch.startswith("rule ") else lines.get(watch)
            if not holds:
                yield (f"`{watch}` does not watch over an assumption: it is no line of campaigns.txt that holds, "
                       "no `rule` of Semguard, and no bug of a list that a test notices")


def has_control(guarantee, counted, level):
    """Whether a check of this level can fail. Without that, one that takes everything would look the same."""
    of_level = [(line, about, holds) for line, about, holds in counted if line.split()[0] in KINDS[level]]
    good = {about for _, about, holds in of_level if holds and about}
    if good & {about for _, about, holds in of_level if holds is False}:
        return True
    lines = [line for line, about, holds in of_level if holds and about]
    return any(evidence.noticed(listed, guarantee["owner"], lines) for listed in guarantee.get("planted", []))


def without_evidence(guarantee, counted):
    now = guarantee.get("levels", [])
    for level in now:
        if level == 1 and not any(path.endswith((".spock", ".tla", ".lean")) for path in guarantee.get("spec", [])):
            yield "level 1 needs a `spec`"
        if level == 4 and not (guarantee.get("by_construction") and not guarantee.get("bypasses")
                               and (guarantee.get("rules") or guarantee.get("only_in"))):
            yield "level 4 needs `by_construction`, `rules` or `only_in`, and no `bypasses`"
        if level not in KINDS:
            continue
        good = [line for line, _, holds in counted if holds and line.split()[0] in KINDS[level]]
        if not good:
            yield (f"level {level} needs a line of campaigns.txt that holds and is about it, one of "
                   + ", ".join(KINDS[level]))
            continue
        if level >= 5:
            yield from without_proof(guarantee, counted, level)
        elif not has_control(guarantee, counted, level):
            yield (f"level {level} needs something that is refused, about the same as what holds, or a list "
                   "in `planted`. A sentence is no control")
        if level == 3:
            for crate in sorted(evidence.crates_of(guarantee["owner"])
                                - set().union(*map(evidence.crates_run, good))):
                yield f"level 3 says nothing about {crate}: no line that holds runs it"
    for path, why in guarantee.get("unproven", {}).items():
        if path not in guarantee["owner"] or max(now, default=0) < 5:
            yield f"{path} is in `unproven`, but it is not in `owner`, or nothing here is proven"
        if vague(why):
            yield f"`unproven` has to say what {path} does, and what covers it"
    for listed in guarantee.get("planted", []):
        if why := evidence.planted(listed)[1]:
            yield f"{listed} doesn't count: {why}"
        elif not evidence.noticed(listed, guarantee["owner"], [line for line, _, holds in counted if holds]):
            yield f"{listed} doesn't count: it has no bug in its `owner` that a line of its `evidence` notices"


def forbidden():
    """The calls and types that clippy refuses: for all crates, and for each that has a file of its own for that."""
    return {path.parent.name: {one["path"] for name, refused in tomllib.loads(path.read_text()).items()
                               if name.startswith("disallowed-") for one in refused}
            for path in [CRATES.parent / "clippy.toml", *CRATES.glob("*/*clippy.toml")]}


def problems(guarantees, abstractions, lines, sources, spare, decisions, calls, rules):
    for crate, own in sorted(calls.items()):
        for call in sorted(calls[CRATES.parent.name] - own):
            yield f"{crate}: its clippy.toml takes the place of the one for all crates, and lacks {call}"
    for file in sorted(unused(tuple(sources.items())) ^ set(spare)):
        yield f"{file}: " + ("is on the list of unused modules, but it is used or gone"
                             if file in spare else "no program uses this. Wire it up, delete it, or "
                             "say under [unused] why it is there")
    yield from without_a_row(guarantees, decisions, sources)
    named = {rule for guarantee in guarantees for rule in guarantee.get("rules", [])}
    for rule in sorted(named ^ rules):
        yield f"Semguard's rule {rule}: " + ("is named by no guarantee" if rule in rules else
                                             "is named by a guarantee, and does not exist")
    names = [guarantee.get("id") for guarantee in guarantees]
    for abstraction in abstractions:
        name = abstraction["name"]
        if not (ROOT / abstraction["owner"]).exists():
            yield f"{name}: {abstraction['owner']} does not exist"
        for guarantee in abstraction["guarantees"]:
            if guarantee not in names:
                yield f"{name}: there is no guarantee {guarantee}"
        if "instead_of" in abstraction:
            yield from only_in(name, abstraction["instead_of"], abstraction["left"], sources)
    for name in {name for name in names if names.count(name) > 1}:
        yield f"{name}: stands there twice"
    for guarantee in guarantees:
        name = guarantee.get("id", "a guarantee without an id")
        lacks = [field for field in TEXTS if not guarantee.get(field)]
        if lacks or not guarantee.get("owner"):
            yield f"{name}: has no {', '.join(lacks) or 'owner'}"
            continue
        if gone := [path for path in [*guarantee["owner"], *guarantee.get("spec", [])]
                    if not (ROOT / path).is_file()]:
            yield from (f"{name}: {path} does not exist" for path in gone)
            continue

        if not guarantee.get("programs"):
            yield f"{name}: names none of the `programs` that rest on it"
        for program in guarantee.get("programs", []):
            for crate in sorted(evidence.crates_of(guarantee["owner"]) - built_from(program)):
                yield f"{name}: {program} is built without {crate}, so this does nothing for it"

        counted, _, wrong = sorted_out(guarantee, lines)
        yield from (f"{name}: {one}" for one in [*wrong, *without_evidence(guarantee, counted)])
        yield from (f"{name}: {one}" for one in unwatched(guarantee, lines, rules))
        if guarantee["target"] not in LEVELS or guarantee["target"] < max(guarantee.get("levels", []), default=0):
            yield f"{name}: its target is below what it has"

        for pattern, wanted in guarantee.get("only_in", {}).items():
            yield from only_in(name, pattern, wanted, sources)


def every_decision(guarantees, decisions, sources):
    """A table of each module that decides something, what its functions are, and where it is proven or will be."""
    program = decisions["program"]
    users = uses(tuple(sources.items()), (program,))[1]
    yield from ("| Module | Functions that decide | Modules with one of its names | Row or issue |",
                "| --- | --- | --- | --- |")
    for file, functions in sorted(deciding(tuple(sources.items()), program).items()):
        rows = [f"{one['id']} ({short(one.get('levels', []))}, target L{one['target']})" for one in guarantees
                if program in one["programs"] and f"{CRATES.relative_to(ROOT)}/{file}" in one["owner"]]
        rows += [decisions[kind][file] for kind in ("open", "nothing") if file in decisions[kind]]
        named = [", ".join(f"`{one}`" for one in some) for some in (functions, sorted(users[file]))]
        yield f"| `{file}` | {named[0]} | {named[1]} | {'; '.join(rows)} |"


def short(levels):
    return "none" if not levels else ", ".join(f"L{level}" for level in levels)


def named(lines):
    return ", ".join(f"`{line}`" for line in lines)


def refusals(guarantee, counted):
    """What was refused, by its level, and the bugs that were planted."""
    for level, kinds in KINDS.items():
        about = {about for line, about, holds in counted if holds and about and line.split()[0] in kinds}
        if refused := [line for line, of, holds in counted
                       if holds is False and of in about and line.split()[0] in kinds]:
            yield f"L{level}: {len(refused)} in the same campaigns"
    for listed in guarantee.get("planted", []):
        bugs = evidence.noticed(listed, guarantee["owner"], [line for line, _, holds in counted if holds])
        when = "in CI" if listed == "kani_controls.py" else "when somebody starts them"
        yield f"{bugs} bugs planted in the code by [`{listed}`](spec/{listed}), {when}"


def page(guarantees, abstractions, spare, decisions, lines):
    yield from ("<!-- Written by spec/assurance.py from spec/assurance.toml. Change that file. -->", "",
                "# How well each guarantee is established", "",
                "A level belongs to one guarantee, not to a program. CI fails if a level here has no "
                "check in [`campaigns.txt`](spec/campaigns.txt) that establishes it, if that check is about "
                "something else, if nothing shows that it can fail, or if there is a way around an "
                "owner that this page does not name.", "",
                "| Level | Means | Established by |", "| --- | --- | --- |",
                "| L1 | Formal specification | a model that states the rule |",
                "| L2 | Model verified | Spock, Everystate, or a theorem about a definition. It says "
                "nothing about the code, also where the line is `inductive`: a proof for every size "
                "of the model |",
                "| L3 | Implementation conforms | the real code, driven by Spock, recorded and judged, "
                "or run on generated input. It holds for the runs that were tried |",
                "| L4 | Correct by construction | types, and one place in the code that can do it |",
                "| L5 | Implementation proven | a proof about the real Rust code, by Lean or Kani |",
                "| L6 | Refinement proven | a proof that the real code refines the specification |", "",
                "Go's behaviour is no specification of a guarantee. Only the parsers and the "
                "classifier take it as one. A comparison with recorded answers of Go is worth having, "
                "and gives no level here.", "",
                "**For the crawler, level 5 is for what it decides.** The network, how Tokio schedules its "
                "tasks, and what PostgreSQL does stay at level 3: they are checked by running the real code, "
                "and no proof covers them. So a guarantee at level 5 also names what it leaves to them.", "",
                "CI can't tell whether a theorem or a model says what the promise means. So each proof "
                "that counts for L5 or L6 has a sentence here, for a reader to compare.", "",
                "**A check counts only as long as it notices planted bugs.** The bugs for the proofs are planted "
                "again when the code or the proofs change. Each list in [`planted`](spec/planted) runs in its turn "
                f"on the main line, about once a week, and [these runs]({NIGHTLY}) are red if one has had no good run "
                "in 14 days.", "", "## Overview", "",
                "| Part | Guarantee | Now | Target | Priority |", "| --- | --- | --- | --- | --- |")
    for guarantee in guarantees:
        yield (f"| {guarantee['part']} | [{guarantee['promise']}](#{guarantee['id']}) | "
               f"{short(guarantee.get('levels', []))} | L{guarantee['target']} | "
               f"{guarantee['priority']} |")
    part = None
    for guarantee in guarantees:
        if guarantee["part"] != part:
            part = guarantee["part"]
            yield from ("", f"## {part}")
        counted, others, _ = sorted_out(guarantee, lines)
        elsewhere = guarantee.get("elsewhere", {})
        rows = [
            ("Owner", ", ".join(f"`{path}`" for path in guarantee["owner"])),
            ("Programs", ", ".join(f"`{program}`" for program in guarantee["programs"])),
            ("Choke points", "; ".join(
                [f"Semguard's rule [`{rule}`](../../../bitmagnet-rs/.semguard/rules/{rule}.dl)"
                 for rule in guarantee.get("rules", [])] +
                [f"`{pattern}` only in " + (", ".join(f"`{file}`" for file in files) or "tests")
                 for pattern, files in guarantee.get("only_in", {}).items()])),
            ("Ways around it", guarantee.get("bypasses", "none known")),
            ("Now", short(guarantee.get("levels", [])) + ". " + guarantee.get("state", "")),
            ("Specification", ", ".join(f"`{path}`" for path in guarantee.get("spec", []))),
            ("Evidence", named(line for line in guarantee.get("evidence", [])
                               if line not in others and line not in elsewhere) or "none that gives a level"),
            ("Asks the real server for", named(dict.fromkeys(
                route for asked in guarantee.get("asks", {}).values() for route in asked))),
            ("Evidence from elsewhere", "; ".join(f"`{line}`: {why}" for line, why in elsewhere.items())),
            ("Runs too, and counts for no level", named(others)),
            ("Proven", "; ".join(f"{says} (`{line}`)" for line, says in guarantee.get("states", {}).items())),
            ("Not proven", "; ".join(
                f"`{path}`: {why}" for path, why in guarantee.get("unproven", {}).items())),
            ("Assumed", "; ".join(f"{one['what']} (`{one['where']}`, watched by {named(one['watched'])})"
                                  for one in guarantee.get("assumes", []))),
            ("Refused", "; ".join(refusals(guarantee, counted)) or "nothing yet"),
            ("About the controls", guarantee.get("controls", "")),
            ("Bounds", guarantee.get("bounds", "")),
            ("Missing", guarantee["missing"]),
            ("Architecture", guarantee["change"]),
            (f"Way to L{guarantee['target']}", guarantee["technique"]),
            ("Done when", guarantee["accept"]),
            ("Depends on", ", ".join(guarantee.get("needs", []))),
        ]
        yield from ("", f"### {guarantee['id']}", "", guarantee["promise"] + ".", "")
        yield from (f"- **{title}:** {text.strip()}" for title, text in rows if text.strip())
    yield from ("", "## One abstraction for each class of defects", "",
                "| Abstraction | Rules out | Now | Next |", "| --- | --- | --- | --- |")
    for one in abstractions:
        left = "".join(f"<br>`{file}`" for file in one.get("left", []))
        yield (f"| **{one['name']}**<br>`{one['owner'].removeprefix('bitmagnet-rs/crates/')}` | "
               f"{one['rules_out']} | {one['state']}" + (f" Found in:{left}" if left else "")
               + f" | {one['next']} |")
    yield from ("", "## Crawler decisions to review", "",
                f"CI looks for branches in modules of `{decisions['program']}`. It uses names to estimate which modules "
                "the program uses. "
                "It fails if one has neither a row above that names this program nor a line here. "
                "`python3 -B docs/dev/rust-rewrite/spec/assurance.py decisions` lists them all, with their functions. "
                "A module with a row can still have a decision that the row is not about. Then it is here as well, "
                "if somebody has noticed it: CI can't tell.", "", "Still open:", "")
    yield from (f"- `{file}`: {what}" for file, what in decisions["open"].items())
    yield from ("", "Modules outside the crawler’s decisions:", "")
    yield from (f"- `{file}`: {why}" for file, why in decisions["nothing"].items())
    yield from ("", "## Modules that no program uses", "",
                "CI fails if there is another one, or if one of these is wired up or gone.", "")
    yield from (f"- `{file}`: {why}" for file, why in spare.items())
    yield ""


NIGHTLY = "https://github.com/dashed/bitmagnet/actions/workflows/planted-nightly.yml"
DECODER = "harness bitmagnet_dht::inbound::proofs::a_look_ahead_is_the_next_byte"
LOOKS = "The decoder looks at the next byte"
# What must give no level, although somebody could take it for a result.
SAY_NOTHING = {
    "model a::known_limit_b": "invariant State::rule",
    "model a::b": "ok in only 63 states",
    "chart a/known_limit_b": "liveness GoodJobsSettle",
    "driver a::known_limit_b": "diverges at State::step in field",
    "driver a::b": "error: `refused_enabled` with 0 of 7 actions",
    "driver a::c": "diverges at State::init in field",
    "driver a::d": "ok in 0 runs, 1 of 7 actions",
    "driver a::e": "ok in 30 runs, 0 of 7 actions",
    "driver a::f": "error: no step was taken",
    "driver a::g": "ok in 30 runs",
    "driver a::h": "diverges",
    "driver a::i": "refused_enabled",
    "driver a::j": "refused_enabled at State::init",
    "test a.test::b": "skipped",
    "test a::b": "ignored",
    "trace a": "matches all 0 lines",
    "generated a": "passed 0 tests, seed 1\nreached a label",
    "generated b": "passed 60 tests",
    "generated c": "passed 60 tests, seed 1",
    "generated d": "failed 7 tests",
    "generated e": "failed 7 tests, seed 1",
    "harness a::b": "0 covers",
    "inductive a::b": "proved 0 obligations",
    "theorem a": "propext, sorryAx",
    "proof a": "Lean.ofReduceBool",
    "refinement a": "Lean.ofReduceBool",
}
# Ends of a driver's script that do not run the code of the web app.
NOT_THE_WEB_APP = [
    'cd "$(dirname "$0")/../webui-react"\nexec node -e 0 "$@"',
    'cd "$(dirname "$0")/../webui"\nexec node scripts/drive.mjs "$@"',
]


FORK = "pub fn whither(way: u8) -> u8 {\n    match way {\n        1 => 2,\n        way => way,\n    }\n}\n"
STRAIGHT = "pub fn whither(way: u8) -> u8 {\n    way\n}\n"
ISSUE = "[#216](https://github.com/dashed/bitmagnet/issues/216)"


def module(text, **more):
    """A new module of the crawler, which one that it has already uses."""
    def plant(at):
        at["sources"]["bitmagnet-dht-crawler/src/new_route.rs"] = text
        at["sources"]["bitmagnet-dht-crawler/src/stage.rs"] += "\nfn more() { new_route::whither(1) }\n"
        for kind, says in more.items():
            at["decisions"][kind]["bitmagnet-dht-crawler/src/new_route.rs"] = says
    return plant


def moved(old, new, *, keep_old_caller=False):
    """Rename a module in the inventory and, unless testing a stale entry, in the lists of callers."""
    def plant(at):
        at["sources"][new] = at["sources"].pop(old)
        for kind in ("open", "nothing"):
            if old in at["decisions"][kind]:
                at["decisions"][kind][new] = at["decisions"][kind].pop(old)
        if not keep_old_caller:
            for row in at["guarantee"]:
                for callers in row.get("only_in", {}).values():
                    if old in callers:
                        callers[callers.index(old)] = new
    return plant


def straightened(file):
    """A module of the crawler has nothing left to decide, and its line is gone."""
    def plant(at):
        at["sources"][file] = "\n".join(f"pub fn {name}() {{}}" for name in FUNCTION.findall(at["sources"][file]))
        del at["decisions"]["open"][file]
    return plant


def harmless():
    """Changes that nobody may be stopped from, and what they are."""
    yield "a new module that decides something, with an issue", module(FORK, open=f"Where a hash goes next: {ISSUE}.")
    yield "a new module that decides nothing", module(STRAIGHT)
    yield "a file used only by other programs gets another name", moved(
        "bitmagnet-common/src/settings.rs", "bitmagnet-common/src/other_settings.rs")
    yield "a file with an open decision gets another name", moved(
        "bitmagnet-dht-crawler/src/get_peers.rs", "bitmagnet-dht-crawler/src/who_has_it.rs")
    yield "a module has nothing left to decide", straightened("bitmagnet-dht/src/dht_crawler_target.rs")


def faults(lines, sources):
    """(why it has to be refused, what is changed) for each planted fault."""
    def on(name, **claims):
        """The entry with these claims, and with none of those that it has today: they must not hide a fault."""
        def plant(at):
            one = next(one for one in at["guarantee"] if one["id"] == name)
            for claim in ("levels", "evidence", "controls", "planted", "states", "unproven", "elsewhere", "runs",
                          "asks"):
                one.pop(claim, None)
            one.update(claims)
        return plant

    def decoder(**claims):
        return on("dht-decoder", **claims)

    def proven(states, **claims):
        return decoder(**{"levels": [5], "evidence": [DECODER], "planted": ["kani_controls.py"],
                          "states": states, **claims})

    kani = {"levels": [5], "planted": ["kani_controls.py"]}
    inbound, tree = ("bitmagnet-rs/crates/bitmagnet-dht/src/inbound.rs",
                     "bitmagnet-rs/crates/bitmagnet-routing-tree/src/lib.rs")
    lost = "docs/dev/rust-rewrite/spec/lost_replies.spock"
    skipped = next(line for line in lines if line.startswith("test ") and lines[line] is None)
    theorem = next(line for line in lines if line.startswith("proof bitmagnet_routing_tree."))

    # What a proof takes for granted.
    def assumes(**claims):
        return lambda at: next(one for one in at["guarantee"] if one["id"] == "stage-books").update(assumes=[{
            "what": "The loop makes the call that belongs to the answer",
            "where": "bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs::run", "watched": ["rule stage-books"],
            **claims}])

    yield "`assumes` has to say `what`", assumes(what="It works")
    yield "stage.rs::walk does not exist", assumes(where="bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs::walk")
    yield "stage.rs does not exist", assumes(where="bitmagnet-rs/crates/bitmagnet-dht-crawler/src/stage.rs")
    yield "nothing watches over it", assumes(watched=[])
    yield "does not watch over an assumption", assumes(watched=["rule stage-loops"])
    yield "does not watch over an assumption", assumes(watched=["driver crawler_stages::the_real_crawler"])
    # This one ran and was refused.
    yield "does not watch over an assumption", assumes(watched=["driver crawler_stages::bug_knows_everything"])
    yield "does not watch over an assumption", assumes(watched=["planted/crawler-stages.toml: a stage ends"])
    # A good rule cannot stand in for a missing list beside it.
    yield "does not watch over an assumption", assumes(
        watched=["rule stage-books", "planted/nobody.toml: a batch goes missing"])

    # A decision of the crawler that nobody answers for.
    yield "must name bitmagnet-dht-crawler-app", lambda at: at.update(
        decisions={"program": "absent", "open": {}, "nothing": {}})
    yield "has to say what is decided there, and then the issue", module(
        FORK, open=f"Where a hash goes next: {ISSUE.replace('bitmagnet', 'another-project')}.")
    yield "has to say what is decided there, and then the issue", module(
        FORK, open=f"Where a hash goes next: {ISSUE.replace('216', '0')}.")
    yield "new_route.rs: bitmagnet-dht-crawler-app decides something here, in whither", module(FORK)
    yield "new_route.rs is under [decisions], but bitmagnet-dht-crawler-app decides nothing there", module(
        STRAIGHT, open=f"Where a hash goes next: {ISSUE}.")
    yield "has to say what is decided there, and then the issue", module(FORK, open="Where a hash goes next.")
    yield "has to say what is decided there, and then the issue", module(FORK, open=f"Later: {ISSUE}.")
    yield "has to say why there is nothing to prove", module(FORK, nothing="It is fine")
    yield "new_route.rs is under [decisions.nothing], but it has a row or an issue", module(
        FORK, open=f"Where a hash goes next: {ISSUE}.", nothing="It only has to do with other programs.")
    yield "node-answers: bitmagnet-dht-crawler/src/who_has_it.rs goes around the owner", moved(
        "bitmagnet-dht-crawler/src/get_peers.rs", "bitmagnet-dht-crawler/src/who_has_it.rs", keep_old_caller=True)
    # A row that is gone, or no longer about this program.
    yield "bitmagnet-metadata-exchange/src/lib.rs: bitmagnet-dht-crawler-app decides something here", lambda at: at.update(
        guarantee=[one for one in at["guarantee"] if one["id"] != "metadata-exchange"])
    yield "bitmagnet-bloom/src/lib.rs: bitmagnet-dht-crawler-app decides something here", lambda at: next(
        one for one in at["guarantee"] if one["id"] == "filter-cells").update(programs=["bitmagnet-processor"])

    # A level without evidence, or with the wrong kind of it.
    yield "level 1 needs a `spec`", decoder(levels=[1])
    yield "level 4 needs `by_construction`", decoder(levels=[4])
    yield "level 5 needs a line of campaigns.txt that holds", decoder(levels=[5])
    yield "level 6 needs a line of campaigns.txt that holds", on(
        "lock-order", levels=[6], evidence=["proof bitmagnet_lock_order.*"])
    # A refinement claim needs a planted bug that breaks the refinement, and `states` naming the refinement.
    refines = "refinement bitmagnet_lock_order.lock_order_refines_spec"
    lock_order_lib = "bitmagnet-rs/crates/bitmagnet-lock-order/src/lib.rs"
    lock_order_unproven = {
        "bitmagnet-rs/crates/bitmagnet-db/src/write.rs": "Write typestate is checked at level 3 by drivers and rustc"
    }
    yield "level 6 needs something that is refused", on(
        "lock-order", levels=[3, 6],
        evidence=["driver lock_order::*", refines],
        states={refines: "The translated lock order refines the abstract order"},
        unproven=lock_order_unproven, planted=[])
    yield f"level 6 says nothing about {lock_order_lib}", on(
        "lock-order", levels=[3, 5, 6],
        evidence=["driver lock_order::*", "proof bitmagnet_lock_order.*", refines],
        states={"proof bitmagnet_lock_order.no_circle": "No reachable state of any number of programs forms a circle"},
        unproven=lock_order_unproven, planted=["planted/lock-order.toml"])
    yield "level 3 needs a line of campaigns.txt that holds", on(
        "worker-keeps-torrents", levels=[3], evidence=["model lost_replies::*"])
    # A proof about a model, for every size, still says nothing about the code.
    yield "level 3 needs a line of campaigns.txt that holds", on(
        "stage-books", levels=[3], evidence=["inductive stage_ledger::*"])
    yield "campaigns.txt has no `driver nobody::*`", decoder(levels=[3], evidence=["driver nobody::*"])
    yield "stands for holds or is refused", on(
        "crawler-save", levels=[2], evidence=["model crawler_save::driven*"])

    # Evidence about something else.
    batch_proof = next(line for line in lines if line.startswith("proof bitmagnet_batch_plan."))
    yield f"`{theorem}` is not about it", decoder(levels=[5], evidence=[theorem], controls="todo")
    yield f"`{batch_proof}` is not about it", decoder(levels=[5], evidence=[batch_proof], controls="todo")
    # Queue evidence regression (#213 / #121): a green harness from another owner cannot establish L5.
    backoff = "harness bitmagnet_queue::backoff::proofs::every_draw_is_below_its_limit"
    for extra in ({"controls": "todo"}, {"planted": ["kani_controls.py"]}):
        yield f"`{backoff}` is not about it: it is not in a module of its `owner`", on(
            "worker-keeps-torrents", levels=[5], evidence=[backoff],
            states={backoff: "Every draw stays below its retry limit"}, **extra)
    yield "`model lost_replies::", decoder(levels=[2], evidence=["model lost_replies::*"])
    yield "`driver batch_queue::batch_worker` is not about it", decoder(
        levels=[3], evidence=["driver batch_queue::batch_worker", skipped])
    # It drives Go's program only.
    yield "none of its owner's crates is in", on("queue-one-owner", levels=[3], evidence=["driver queue_standby::*"])
    # So does this one, although the same model has drivers of the owner too.
    yield "`driver torrent_two_names::real_crawler` is not about it: none of its owner's crates is in", on(
        "torrent-two-names", levels=[3], evidence=["driver torrent_two_names::real_*"])
    # It drives the web app only.
    yield "none of its owner's crates is in", on(
        "webui-answers", levels=[3], evidence=["driver webui_question::*"],
        owner=["bitmagnet-rs/crates/bitmagnet-queue/src/lib.rs"])
    # The same crate, and even a name that begins in the same way, but another file.
    yield "it is not in a module of its `owner`", proven({DECODER: LOOKS}, owner=[
        "bitmagnet-rs/crates/bitmagnet-dht/src/lib.rs"])
    yield "level 3 needs a line of campaigns.txt that holds", on(
        "crawler-save", levels=[3], evidence=["generated crawler_saves"])
    for item, why in {"nothing": "no file of its `owner` offers `nothing`",
                      "PgDhtTorrentBatchWriter": "does not use `PgDhtTorrentBatchWriter`"}.items():
        yield why, on("crawler-save", levels=[3], evidence=["generated crawler_histories"],
                      runs={"generated crawler_histories": item})

    # A comparison over HTTP that says nothing about its owner.
    listed, real = "generated queue_jobs_parity", "POST /api/queue/jobs"

    def over_http(*asked, line=listed, **claims):
        def plant(at):
            at["lines"].setdefault(line, True)
            on("queue-job-list", **{"levels": [3], "evidence": [line], "asks": {line: list(asked)},
                                    "planted": ["planted/jobs.toml"], **claims})(at)
        return plant
    # No route table has the path, or it has it for another method.
    for route in "POST /api/queue/nothing", "GET /api/queue/jobs":
        yield f"bitmagnet-api has no `{route}`", over_http(real, route)
    yield "`asks` names no request", over_http()
    # Another test of the same program asks for this one.
    yield "the file with this test does not ask for `/api/torrents/files`", over_http(
        real, "POST /api/torrents/files")
    # It has the routes of the crate, but the answers are made up.
    yield "`requests` does not start the program bitmagnet-api", over_http(
        real, line="test requests::an_empty_request_is_for_the_newest_torrents")
    # No bug, those in a file of another owner, and those that only another test has noticed.
    unnoticed = "that this very line notices"
    yield unnoticed, over_http(real, planted=[])
    yield unnoticed, over_http(real, owner=["bitmagnet-rs/crates/bitmagnet-service/src/health.rs"])
    yield unnoticed, over_http(real, line="test go_parity::jobs::a_job_that_is_kept_for_days_hides_no_other")
    yield "it is in `asks`, but not in `evidence`", over_http(real, evidence=[])

    # The API tests use the campaign crate directly. Only the tests of the search query crate
    # need bitmagnet-diff, so a passing API comparison cannot cover it.
    comparison = "test go_parity::both_find_the_same_torrents"
    yield "level 3 says nothing about bitmagnet-diff", on(
        "crawler-save", levels=[3], evidence=[comparison], runs={comparison: "Refusal"},
        owner=["bitmagnet-rs/crates/bitmagnet-campaign/src/lib.rs",
               "bitmagnet-rs/crates/bitmagnet-diff/src/lib.rs"])

    # Reasons that are none.
    borrowed = "driver lost_replies::real_worker"
    yield "`elsewhere` has to say why", decoder(evidence=[borrowed], elsewhere={borrowed: "todo"})
    yield "or it is about this", on("worker-keeps-torrents", evidence=[borrowed], elsewhere={
        borrowed: "The real worker runs here with lost replies"})
    for level, kind in {2: "model", 3: "driver"}.items():
        every = f"{kind} lost_replies::*"
        yield "`model lost_replies::" if level == 2 else "level 3 needs something that is refused", decoder(
            levels=[level], evidence=[every], elsewhere={every: "This one is about packets as well"})

    # Controls that are none.
    yield "level 3 needs something that is refused", on(
        "crawler-save", levels=[3], evidence=["driver crawler_save::real_crawler"], controls="Bugs, planted by hand.")
    yield f"nothing that `{skipped}` stands for holds or is refused", on(
        "crawler-save", levels=[3], evidence=["driver crawler_save::real_crawler", skipped])
    ignored_control = "test bitmagnet_blocking::versions::beside_lean::ignored_control"

    def beside_an_ignored_test(at):
        at["lines"][ignored_control] = None
        on("deletions", levels=[3], evidence=["test bitmagnet_blocking::versions::beside_lean::*"])(at)
    yield "level 3 needs something that is refused", beside_an_ignored_test

    def placeholder_control_on_worker(at):
        one = next(one for one in at["guarantee"] if one["id"] == "worker-keeps-torrents")
        one["planted"] = []
        one["controls"] = "todo"
    yield "level 5 needs something that is refused", placeholder_control_on_worker
    yield "level 2 needs something that is refused", on(
        "queue-one-owner", levels=[2], evidence=["model both_workers::both", "model both_workers::known_limit_*"])
    yield "level 2 needs something that is refused", on(
        "queue-one-owner", levels=[2], evidence=["model both_workers::both", "model queue_standby::bug_*"])
    yield "level 5 needs something that is refused", proven({DECODER: LOOKS}, planted=[])
    # The bugs of this list are noticed by `batch_planner`, which is in the same program.
    runs = "generated batch_runs"
    yield "level 3 needs something that is refused", on(
        "batch-plan", levels=[3], evidence=[runs], runs={runs: "BatchPlanner"}, planted=["planted/batch-planner.toml"])
    # No bug of the list takes the proof of this one.
    counts = "proof bitmagnet_routing_tree.branch_counts_are_true"
    yield "level 5 needs something that is refused", on(
        "dht-routing-tree", levels=[5], evidence=[counts], states={counts: "The counts in a branch are right"},
        planted=["planted/routing-tree.toml"])
    # It is about the same module, but shows only that a test can fail, and no proof.
    failing = "test bitmagnet_dht::inbound::tests::fails"

    def beside_a_test(at):
        at["lines"][failing] = False
        proven({DECODER: LOOKS}, planted=[], evidence=[DECODER, failing])(at)
    yield "level 5 needs something that is refused", beside_a_test
    yield "it is no list of planted bugs", proven({DECODER: LOOKS}, planted=["README.md"])
    yield "there is no list nobody", proven({DECODER: LOOKS}, planted=["planted/nobody.toml"])
    # It is one, but for other files.
    yield "it has no bug in its `owner`", proven({DECODER: LOOKS}, planted=["planted/worker-loop.toml"])

    # Proofs that don't say what they prove.
    yield "level 5 needs `states`", proven({})
    yield "but it is no proof about its `owner`", proven({"harness bitmagnet_dht::inbound::proofs::*": LOOKS})
    yield "`states` has to say which part", proven({DECODER: "Yes"})
    # A file with a proof beside one without.
    yield f"level 5 says nothing about {inbound}", decoder(**kani, owner=[inbound, tree], evidence=[theorem], states={
        theorem: "The tree counts its IDs right"})
    yield f"level 5 says nothing about {tree}", proven({DECODER: LOOKS}, owner=[inbound, tree])
    yield "so level 3 has to cover it", proven({DECODER: LOOKS}, owner=[inbound, tree], unproven={
        tree: "It has the IDs, and only tests cover it"})
    yield "`unproven` has to say what", proven({DECODER: LOOKS}, unproven={inbound: "todo"})
    yield "or nothing here is proven", decoder(unproven={inbound: "It reads packets, and only tests cover it"})

    # Programs and ways around an owner.
    yield "is built without bitmagnet-parquet", decoder(owner=["bitmagnet-rs/crates/bitmagnet-parquet/src/lib.rs"])
    yield "no program uses this", lambda at: at["unused"].popitem()
    yield "receive.rs: is on the list of unused", lambda at: at["unused"].update({"bitmagnet-dht/src/receive.rs": ""})
    yield "rule stage-books: is named by no guarantee", lambda at: [
        one.pop("rules") for one in at["guarantee"] if "stage-books" in one.get("rules", [])]
    yield "rule nothing: is named by a guarantee, and does not exist", decoder(rules=["dht-decoder", "nothing"])
    yield "new.rs goes around the owner", lambda at: at["sources"].update(
        {"bitmagnet-queue/src/new.rs": 'query("DELETE FROM torrent_contents");'})
    yield "after.rs goes around the owner", lambda at: at["sources"].update(
        {"bitmagnet-queue/src/after.rs": without_tests(
            "#[cfg(test)]\nmod tests {\n    fn test() {}\n}\n\n"
            "fn after() {\n    query(\"DELETE FROM torrent_contents\");\n}\n")})
    yield "persist.rs has no", lambda at: at["sources"].update({"bitmagnet-processor/src/persist.rs":
        sources["bitmagnet-processor/src/persist.rs"].replace("torrent_contents", "nothing")})
    yield "and lacks tokio::time::sleep", lambda at: at["calls"]["bitmagnet-parquet"].remove("tokio::time::sleep")
    yield "and lacks std::net::TcpListener", lambda at: at["calls"]["bitmagnet-parquet"].remove("std::net::TcpListener")
    # Each way to write that a transaction begins. The search once saw only the first.
    for number, code in enumerate(("pool.begin().await", "self.pool().begin().await", "connection.begin().await",
                                   "pool\n        .begin_with(BEGIN_SQL)\n        .await",
                                   "self.pool()\n        .begin()\n        .await")):
        path = f"bitmagnet-queue/src/begins{number}.rs"
        yield f"commit-outcome: {path} goes around the owner", lambda at, path=path, code=code: at["sources"].update(
            {path: f"    let tx = {code}?;"})


def controls(file, lines, sources):
    """Yields what a planted fault should have been called and was not, and what is said about a harmless change."""
    def found(at):
        return list(problems(at["guarantee"], at["abstraction"], at["lines"], at["sources"], at["unused"],
                             at["decisions"], at["calls"], semguard()))

    before = found({**file, "sources": sources, "lines": lines, "calls": forbidden()})
    yield from (f"Without a planted fault: {one}" for one in before)
    whole = "test whole_crawler::both_crawlers_save_the_same_torrents"
    for crate in ("bitmagnet-crawler-network", "bitmagnet-commit-trace"):
        if crate not in evidence.crates_run(whole):
            yield f"{whole} is missing its direct test dependency {crate}"
    for campaign, ended in SAY_NOTHING.items():
        if evidence.judged(campaign, ended) is not None:
            yield f"PLANTED AND NOT FOUND: `{campaign}  {ended}` counts for something"
    for script in NOT_THE_WEB_APP:
        if evidence.starts_web(script):
            yield f"PLANTED AND NOT FOUND: `{script}` counts as the web app"
    for reason, plant in faults(lines, sources):
        planted = {**deepcopy(file), "sources": dict(sources), "lines": dict(lines), "calls": forbidden()}
        plant(planted)
        now = found(planted)
        if not any(reason in one for one in now):
            yield f"PLANTED AND NOT FOUND: {reason}. It said {now or 'nothing'}"
    for what, change in harmless():
        changed = {**deepcopy(file), "sources": dict(sources), "lines": dict(lines), "calls": forbidden()}
        change(changed)
        yield from (f"REFUSED, ALTHOUGH IT IS HARMLESS: {what}. It said {one}" for one in found(changed))


def main():
    command = sys.argv[1] if len(sys.argv) == 2 else ""
    if command not in ("check", "write", "controls", "decisions"):
        sys.exit(__doc__)
    file = tomllib.loads((SPEC / "assurance.toml").read_text())
    guarantees, abstractions, spare = file["guarantee"], file["abstraction"], file["unused"]
    lines, sources = campaigns(), production()
    if command == "controls":
        missed = list(controls(file, lines, sources))
        count = len(SAY_NOTHING) + len(NOT_THE_WEB_APP) + len(list(faults(lines, sources)))
        print(*(missed or [f"Each of the {count} planted faults was found, for its own reason, and none of the "
                           f"{len(list(harmless()))} harmless changes was refused."]), sep="\n")
        return 1 if missed else 0
    if command == "decisions":
        print(*every_decision(guarantees, file["decisions"], sources), sep="\n")
        return 0
    wrong = list(problems(guarantees, abstractions, lines, sources, spare, file["decisions"], forbidden(), semguard()))
    if not wrong:
        text = "\n".join(page(guarantees, abstractions, spare, file["decisions"], lines))
        if command == "write":
            PAGE.write_bytes(text.encode())
        elif not PAGE.exists() or PAGE.read_bytes() != text.encode():
            wrong.append(f"{PAGE.name} is out of date: run assurance.py write")
    count = {level: sum(level in guarantee.get("levels", []) for guarantee in guarantees)
             for level in LEVELS}
    print(*(wrong or [f"{len(guarantees)} guarantees: "
                      + ", ".join(f"{count[level]} at L{level}" for level in LEVELS)]), sep="\n")
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
