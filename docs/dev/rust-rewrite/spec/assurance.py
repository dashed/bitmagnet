#!/usr/bin/env python3
"""Checks assurance.toml, which says how well each guarantee of the Rust port is established.

  assurance.py check     Fails if a guarantee claims a level without the evidence for it, if there is
                         a way around an owner that the file does not name, if a crate's clippy.toml
                         lacks a line of the one for all, or if ../assurance.md is out of date.
  assurance.py write     Writes ../assurance.md.
  assurance.py controls  Plants one wrong thing of each kind, and fails if one of them gets through.

It runs nothing. What it takes for evidence are the lines of campaigns.txt, and campaigns.py fails
if one of those did not run or ended in another way.
"""

import re
import sys
import tomllib
from copy import deepcopy
from fnmatch import fnmatchcase
from functools import cache
from pathlib import Path

sys.dont_write_bytecode = True
from campaigns import split

SPEC = Path(__file__).resolve().parent
ROOT = SPEC.parents[3]
CRATES = ROOT / "bitmagnet-rs" / "crates"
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
    """Each line of campaigns.txt, and whether it has to hold or to be refused."""
    lines = {}
    for line in (SPEC / "campaigns.txt").read_text().splitlines():
        if not line or line.startswith(("#", "[")):
            continue
        campaign, ended, _ = split(line)
        holds = campaign.startswith(("theorem ", "proof ")) or re.match(
            r"ok|matches|passed|proved|\d", ended)
        lines[campaign] = bool(holds) and "known_limit" not in campaign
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


@cache
def built_from(crate):
    """The crates of the workspace that end up in a program, with itself."""
    manifest = CRATES / crate / "Cargo.toml"
    if not manifest.exists():
        return set()
    names = tomllib.loads(manifest.read_text()).get("dependencies", {})
    return {crate}.union(*(built_from(name) for name in names if (CRATES / name).is_dir()))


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


def unused(sources):
    """The modules of programs and their libraries that nothing but tests uses.

    A module is in use if another one, itself in use, has one of its public names and does not
    define that name. So two things of one name can hide a module, but none is listed wrongly."""
    programs = {file.parent.parent.name for file in CRATES.glob("*/src/main.rs")} \
        | {file.parent.parent.parent.name for file in CRATES.glob("*/src/bin/*.rs")}
    built = set().union(*(built_from(program) for program in programs))
    names, words = {}, {}
    for file, text in sources.items():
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
        more = {file for file in names.keys() - found
                if names[file] and not any(
                    users.get(name) or users.get(f"{Path(file).stem}::{name}")
                    for name in names[file])}
        if not more:
            return found
        found |= more


def only_in(name, pattern, wanted, sources):
    found = {file for file, text in sources.items() if re.search(pattern, text)}
    for file in sorted(found - set(wanted)):
        yield f"{name}: {file} goes around the owner: `{pattern}`"
    for file in sorted(set(wanted) - found):
        yield f"{name}: {file} has no `{pattern}` any more, so take it off the list"


def forbidden():
    """The calls that clippy refuses: for all crates, and for each that has a file of its own for that."""
    return {path.parent.name: {call["path"] for call in tomllib.loads(path.read_text())["disallowed-methods"]}
            for path in [CRATES.parent / "clippy.toml", *CRATES.glob("*/*clippy.toml")]}


def problems(guarantees, abstractions, lines, sources, spare, calls):
    for crate, own in sorted(calls.items()):
        for call in sorted(calls[CRATES.parent.name] - own):
            yield f"{crate}: its clippy.toml takes the place of the one for all crates, and lacks {call}"
    for file in sorted(unused(sources) ^ set(spare)):
        yield f"{file}: " + ("is on the list of unused modules, but it is used or gone"
                             if file in spare else "no program uses this. Wire it up, delete it, or "
                             "say under [unused] why it is there")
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
        for path in [*guarantee["owner"], *guarantee.get("spec", [])]:
            if not (ROOT / path).exists():
                yield f"{name}: {path} does not exist"

        crates = {path.split("/")[2] for path in guarantee["owner"] if path.startswith("bitmagnet-rs/")}
        if not guarantee.get("programs"):
            yield f"{name}: names none of the `programs` that rest on it"
        for program in guarantee.get("programs", []):
            for crate in sorted(crates - built_from(program)):
                yield f"{name}: {program} is built without {crate}, so this does nothing for it"

        good, refused = set(), set()
        for pattern in guarantee.get("evidence", []):
            found = [line for line in lines if fnmatchcase(line, pattern)]
            if not found:
                yield f"{name}: campaigns.txt has no `{pattern}`"
            for line in found:
                (good if lines[line] else refused).add(line.split()[0])
        now = guarantee.get("levels", [])
        for level in now:
            if level == 1 and not guarantee.get("spec"):
                yield f"{name}: level 1 needs a `spec`"
            if level == 4 and not (guarantee.get("by_construction") and guarantee.get("only_in")
                                   and not guarantee.get("bypasses")):
                yield f"{name}: level 4 needs `by_construction` and `only_in`, and no `bypasses`"
            if level in KINDS and not good & set(KINDS[level]):
                yield f"{name}: level {level} needs a line of campaigns.txt that holds, one of " \
                      + ", ".join(KINDS[level])
            # Without a control, a check that takes everything would look the same.
            if level in (2, 3, 5, 6) and not (refused & set(KINDS[level])
                                              or guarantee.get("controls")):
                yield f"{name}: level {level} needs something that is refused, or `controls`"
        if guarantee["target"] not in LEVELS or guarantee["target"] < max(now, default=0):
            yield f"{name}: its target is below what it has"

        for pattern, wanted in guarantee.get("only_in", {}).items():
            yield from only_in(name, pattern, wanted, sources)


def short(levels):
    return "none" if not levels else ", ".join(f"L{level}" for level in levels)


def page(guarantees, abstractions, spare):
    yield from ("<!-- Written by spec/assurance.py from spec/assurance.toml. Change that file. -->", "",
                "# How well each guarantee is established", "",
                "A level belongs to one guarantee, not to a program. CI fails if a level here has no "
                "check in [`campaigns.txt`](spec/campaigns.txt) that establishes it, if there is no "
                "control that such a check refuses, or if there is a way around an owner that this "
                "page does not name.", "",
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
                "and gives no level here.", "", "## Overview", "",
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
        rows = [
            ("Owner", ", ".join(f"`{path}`" for path in guarantee["owner"])),
            ("Programs", ", ".join(f"`{program}`" for program in guarantee["programs"])),
            ("Choke points", "; ".join(
                f"`{pattern}` only in " + (", ".join(f"`{file}`" for file in files) or "tests")
                for pattern, files in guarantee.get("only_in", {}).items())),
            ("Ways around it", guarantee.get("bypasses", "none known")),
            ("Now", short(guarantee.get("levels", [])) + ". " + guarantee.get("state", "")),
            ("Specification", ", ".join(f"`{path}`" for path in guarantee.get("spec", []))),
            ("Evidence", ", ".join(f"`{line}`" for line in guarantee.get("evidence", []))
             or "none that gives a level"),
            ("Controls", guarantee.get("controls", "in the same campaigns")
             if guarantee.get("evidence") else guarantee.get("controls", "none yet")),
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
    yield from ("", "## Modules that no program uses", "",
                "CI fails if there is another one, or if one of these is wired up or gone.", "")
    yield from (f"- `{file}`: {why}" for file, why in spare.items())
    yield ""


def controls(file, lines, sources):
    """Yields what a planted fault should have been called and was not."""
    def first(at):
        one = next(one for one in at["guarantee"] if one["id"] == "dht-decoder")
        # What the entry says today must not hide a fault.
        for claim in ("levels", "evidence", "controls"):
            one.pop(claim, None)
        return one

    def claims(level):
        return lambda at: first(at).update(levels=[level])

    def evidence(*names):
        return lambda at: first(at).update(levels=[3], evidence=list(names))

    faults = {
        "level 5 needs a line of campaigns.txt that holds": claims(5),
        "level 4 needs `by_construction`": claims(4),
        "level 3 needs a line of campaigns.txt that holds": evidence("model lost_replies::*"),
        # A proof about a model, for every size, still says nothing about the code.
        "level 3 needs a line of campaigns.txt that holds, one of driver": evidence(
            "inductive stage_ledger::*"),
        "level 3 needs something that is refused": evidence("driver batch_queue::batch_worker"),
        "campaigns.txt has no `driver nobody::*`": evidence("driver nobody::*"),
        "is built without bitmagnet-parquet": lambda at: first(at).update(
            owner=["bitmagnet-rs/crates/bitmagnet-parquet/src/lib.rs"]),
        "no program uses this": lambda at: at["unused"].popitem(),
        "receive.rs: is on the list of unused": lambda at: at["unused"].update(
            {"bitmagnet-dht/src/receive.rs": ""}),
        "new.rs goes around the owner": lambda at: at["sources"].update(
            {"bitmagnet-dht/src/new.rs": "let message = KrpcMessage::decode_inbound(bytes);"}),
        "after.rs goes around the owner": lambda at: at["sources"].update(
            {"bitmagnet-dht/src/after.rs": without_tests(
                "#[cfg(test)]\nmod tests {\n    fn test() {}\n}\n\n"
                "fn after() {\n    KrpcMessage::decode_inbound(bytes);\n}\n")}),
        "receive.rs has no": lambda at: at["sources"].update({"bitmagnet-dht/src/receive.rs":
            sources["bitmagnet-dht/src/receive.rs"].replace("decode_inbound", "decode")}),
        "and lacks tokio::time::sleep": lambda at: at["calls"]["bitmagnet-parquet"].remove("tokio::time::sleep"),
    }
    # Each way to write that a transaction begins. The search once saw only the first.
    begins = {f"bitmagnet-queue/src/begins{number}.rs": f"    let tx = {code}?;"
              for number, code in enumerate((
                  "pool.begin().await", "self.pool().begin().await", "connection.begin().await",
                  "pool\n        .begin_with(BEGIN_SQL)\n        .await",
                  "self.pool()\n        .begin()\n        .await"))}
    faults[tuple(f"commit-outcome: {path} goes around the owner" for path in begins)] = \
        lambda at: at["sources"].update(begins)
    for reasons, plant in faults.items():
        planted = {**deepcopy(file), "sources": dict(sources), "calls": forbidden()}
        plant(planted)
        found = list(problems(planted["guarantee"], planted["abstraction"], lines, planted["sources"],
                              planted["unused"], planted["calls"]))
        for reason in [reasons] if isinstance(reasons, str) else reasons:
            if not any(reason in one for one in found):
                yield f"PLANTED AND NOT FOUND: {reason}. It said {found or 'nothing'}"


def main():
    command = sys.argv[1] if len(sys.argv) == 2 else ""
    if command not in ("check", "write", "controls"):
        sys.exit(__doc__)
    file = tomllib.loads((SPEC / "assurance.toml").read_text())
    guarantees, abstractions, spare = file["guarantee"], file["abstraction"], file["unused"]
    lines, sources = campaigns(), production()
    if command == "controls":
        missed = list(controls(file, lines, sources))
        print(*(missed or ["Each planted fault was found, for its own reason."]), sep="\n")
        return 1 if missed else 0
    wrong = list(problems(guarantees, abstractions, lines, sources, spare, forbidden()))
    if not wrong:
        text = "\n".join(page(guarantees, abstractions, spare))
        if command == "write":
            PAGE.write_text(text)
        elif not PAGE.exists() or PAGE.read_text() != text:
            wrong.append(f"{PAGE.name} is out of date: run assurance.py write")
    count = {level: sum(level in guarantee.get("levels", []) for guarantee in guarantees)
             for level in LEVELS}
    print(*(wrong or [f"{len(guarantees)} guarantees: "
                      + ", ".join(f"{count[level]} at L{level}" for level in LEVELS)]), sep="\n")
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
