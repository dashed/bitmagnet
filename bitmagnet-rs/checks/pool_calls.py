#!/usr/bin/env python3
"""Finds the calls to PostgreSQL that can wait for ever, and lets their number only go down.

    pool_calls.py         fails if there is one that isn't in pool_calls.txt
    pool_calls.py write   takes those off pool_calls.txt that are gone
    pool_calls.py show    prints all of them

sqlx waits for an answer as long as it takes. If PostgreSQL falls silent, that is for ever, and a `statement_timeout`
doesn't help, because the silent server is the one that keeps it. So a program asks through `Reader` or
`BoundedTransaction` of bitmagnet-db, which wait until a given time. It neither hands a pool of connections to sqlx
itself, nor opens a connection without a pool. pool_calls.txt has the places from before this check, and nobody adds one.

The compiler says what each call gets: cargo builds the libraries and the programs with `--emit=mir`, and there
`fetch_one::<&Pool<Postgres>>` stands for a pool under any name, also behind a field, an alias or a function that takes
any executor. The compiler doesn't promise to write it like that for ever. So bitmagnet-db has an example with one call
of each kind, `pool_calls`, and in every run the check has to recognise exactly those.

It doesn't see what somebody does with a connection from `PoolConnection::detach`, but it sees where that one comes
from. Tests may ask as they like.
"""

import json
import os
import re
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.dont_write_bytecode = True
import old_list

ROOT = Path(__file__).resolve().parent.parent
LIST = Path(__file__).with_suffix(".txt")
EXAMPLE = "pool_calls"
# The one place that puts a limit on what it does with a pool.
LIMITED = ("bitmagnet-db", "bounded::")
POOL = r"(?:\w+::)*Pool<(?:\w+::)*Postgres>"
# What a pool can do without asking PostgreSQL. A program that ends closes it, and has a limit for that.
HARMLESS = {"clone", "close", "close_event", "connect_options", "is_closed", "num_idle", "options", "size"}
# What opens a connection without a pool. A pool has a limit for that, `acquire_timeout`.
ALONE = re.compile(r"<?\b(Pg(?:Connection|ConnectOptions|Listener))(?: as [^(]*?>)?::(connect\w*)")
OWN = re.compile(r"\bPool::<(?:\w+::)*Postgres>::(\w+)")
AS_TRAIT = re.compile(rf"<&(?:'\w+ )?{POOL} as (?:\w+::)*(?:Executor|Acquire)\b.*?>::(\w+)")
A_POOL = re.compile(rf"&(?:'\w+ )?{POOL}")
# These take any type, and don't know what a pool is.
ANY_TYPE = {"std", "core", "alloc", "Option", "Result", "Arc", "Box", "Vec", "Pin"}


# Cargo builds without these. Their code asks DuckDB, and never PostgreSQL.
FEATURES = {"bitmagnet-filesearch/duckdb-engine", "bitmagnet-parquet/duckdb-sort"}


def unseen_features():
    """Features that this check doesn't know, so it can't say whether it misses their code."""
    done = subprocess.run(["cargo", "metadata", "--locked", "--no-deps", "--format-version=1"],
                          cwd=ROOT, capture_output=True, text=True, check=True)
    return {f"{package['name']}/{feature}" for package in json.loads(done.stdout)["packages"]
            for feature in package["features"] if feature != "default"} - FEATURES


def compiled():
    """What cargo builds: (package, target, its kind, what the compiler wrote about it)."""
    done = subprocess.run(
        ["cargo", "check", "--locked", "--workspace", "--lib", "--bins", "--example", EXAMPLE,
         "--message-format=json-render-diagnostics"],
        cwd=ROOT, env={**os.environ, "RUSTC_WORKSPACE_WRAPPER": str(Path(__file__).resolve())},
        stdout=subprocess.PIPE, text=True, check=False)
    if done.returncode:
        sys.exit("cargo check failed")
    for line in done.stdout.splitlines():
        message = json.loads(line)
        if message["reason"] != "compiler-artifact" or not message["manifest_path"].startswith(f"{ROOT}/"):
            continue
        target = message["target"]
        if {"custom-build", "proc-macro"} & {*target["kind"]}:
            continue
        for file in map(Path, message["filenames"]):
            if file.suffix == ".rmeta":
                text = file.with_name(file.stem.removeprefix("lib") + ".mir")
                if not text.is_file():
                    sys.exit(f"the compiler wrote nothing about {target['name']}: no {text}")
                package = Path(message["manifest_path"]).parent.name
                yield package, target["name"], target["kind"][0], text.read_text()


def outside_of_types(text, separator, end=""):
    """The parts of `text` between those separators that aren't in `<..>` or `(..)`, up to the first such `end`."""
    parts, depth, begins, at = [], 0, 0, 0
    while at < len(text) and not (depth == 0 and end and text.startswith(end, at)):
        if depth == 0 and text.startswith(separator, at):
            parts.append(text[begins:at])
            begins = at = at + len(separator)
            continue
        if text.startswith("->", at):
            at += 1
        elif text[at] in "<([":
            depth += 1
        elif text[at] in ">)]":
            depth -= 1
        at += 1
    return [*parts, text[begins:at]]


def given_a_pool(line):
    """What `line` calls with a pool for one of its types: `fetch_one` in `Query::<..>::fetch_one::<&Pool<..>>(..)`."""
    path = outside_of_types(line.partition(" = ")[2], "::", end="(")
    if len(path) > 1 and path[-1].startswith("<") and path[0] not in ANY_TYPE and not path[0].startswith("<"):
        if any(map(A_POOL.fullmatch, outside_of_types(path[-1][1:-1], ", "))):
            yield path[-2]


def calls(text):
    """Each call that gets a pool: (the function that it's in, what it calls)."""
    inside = ""
    for line in text.splitlines():
        if header := re.match(r"fn (.+?)\(", line):
            inside = re.sub(r"<impl at [^>]*>::|::\{[^}]*\}(?=::|$)", "", header[1])
            continue
        # In braces are closures and futures. A future is named after the call that has made it, so that would count twice.
        while line != (line := re.sub(r"\{[^{}]*\}", "", line)):
            pass
        yield from ((inside, name) for name in OWN.findall(line)
                    if name not in HARMLESS and not name.startswith("connect"))
        # On the right of `=` is the call, and on its left what comes back.
        yield from ((inside, "::".join(alone)) for alone in ALONE.findall(line.partition(" = ")[2]))
        yield from ((inside, name) for name in [*AS_TRAIT.findall(line), *given_a_pool(line)])


def ask():
    """All places, by crate, and those of the example."""
    found, example = defaultdict(Counter), Counter()
    for package, target, kind, text in compiled():
        for inside, called in calls(text):
            if kind == "example":
                example[f"{inside} {called}"] += 1
            elif not (package == LIMITED[0] and inside.startswith(LIMITED[1])):
                found[package][f"{target}::{inside} {called}" if kind == "bin" else f"{inside} {called}"] += 1
    return found, example


def misread(example):
    """What the check doesn't see in the example, or sees there and shouldn't."""
    text = (ROOT / "crates/bitmagnet-db/examples" / f"{EXAMPLE}.rs").read_text()
    wanted = {f"{function} {called}" for finds, function in re.findall(r"// finds: (.*)\n.*\bfn (\w+)", text)
              for called in finds.split(", ")}
    if not wanted:
        yield "it has nothing to find"
    for call in sorted(wanted ^ set(example)):
        yield f"{'misses' if call in wanted else 'also finds'} {call}"


def compare(known, found):
    """The places that aren't on the list, and the list without those that are gone."""
    new, kept = {}, {}
    for crate in {*known, *found}:
        now = found.get(crate, Counter())
        kept[crate] = known[crate] & now
        if known[crate][old_list.ALL]:
            kept[crate][old_list.ALL] = min(1, now.total())
        elif now - known[crate]:
            new[crate] = now - known[crate]
    return new, kept


def main():
    command = sys.argv[1] if len(sys.argv) > 1 else "check"
    if command not in ("check", "write", "show") or len(sys.argv) > 2:
        sys.exit(__doc__)
    if features := unseen_features():
        sys.exit(f"New features: {', '.join(sorted(features))}. If their code asks PostgreSQL, this check has to build it "
                 "with them. Otherwise add them to FEATURES.")
    found, example = ask()
    if wrong := list(misread(example)):
        rust = subprocess.run(["rustc", "--version"], cwd=ROOT, capture_output=True, text=True, check=False).stdout
        sys.exit("This check no longer recognises the calls in its own example, so it says nothing about the code.\n"
                 f"  {EXAMPLE}.rs: {', '.join(wrong)}\n"
                 f"If the example is as it was, look for no mistake there: {rust.strip()} writes a call in another way "
                 "than the one before. See what it writes with `cargo rustc -p bitmagnet-db --example pool_calls -- "
                 "--emit=mir`, and change the patterns in pool_calls.py.")
    if command == "show":
        for crate, names in sorted(found.items()):
            print("\n".join(f"{crate} {name}" for name in sorted(names.elements())))
        return
    known = old_list.read(LIST)
    new, kept = compare(known, found)
    if new:
        print("New calls that hand a pool to sqlx, or open a connection without one. If PostgreSQL falls silent, they wait "
              "for ever. Use `Reader` or `BoundedTransaction` of bitmagnet-db.")
        sys.exit("\n".join(f"  {crate} {name}" for crate in sorted(new) for name in sorted(new[crate].elements())))
    left = sum(names.total() for names in kept.values())
    if command == "write":
        old_list.write(LIST, kept)
    elif gone := sum(names.total() for names in known.values()) - left:
        print(f"{gone} lines of the list are about calls that are gone. `pool_calls.py write` takes them off.")
    print(f"No new call without a limit. {left} lines are left, for {sum(map(Counter.total, found.values()))} calls.")


if __name__ == "__main__":
    # Cargo calls this in place of the compiler: with its path, and all that it is to do.
    if len(sys.argv) > 1 and Path(sys.argv[1]).name == "rustc":
        os.execvp(sys.argv[1], [*sys.argv[1:], "--emit=mir"])
    main()
