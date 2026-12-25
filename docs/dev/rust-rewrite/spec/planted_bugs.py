#!/usr/bin/env python3
"""Plants the bugs of a list in the Rust code, one at a time, and runs the tests that have to catch them.

    planted_bugs.py run LIST [K/N] [FILE]   every Nth bug from the Kth on. FILE gets the results
    planted_bugs.py parts LIST              the parts for the machines of planted-bugs.yml, as JSON
    planted_bugs.py table LIST FILE...      the results of all parts as a table for a pull request

A list is planted/LIST.toml. It names for each bug the test that fails and a part of what that test says,
from before it ran. Another message, a test that runs out of time and code that does not compile are not
good enough. Each test first has to pass without a bug, on the same machine.

A program with a database gets a new one for each test, made from the one in POSTGRES_DSN.
"""

import hashlib
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import time
import tomllib
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlsplit

import campaigns
from controls import copies, each, part_of, planted, verdict, with_bug

LISTS = campaigns.SPEC / "planted"
BUGS_ON_A_MACHINE, MACHINES = 6, 6
# In seconds. The slowest test takes 10 without a bug.
LIMIT = 300


class Program(NamedTuple):
    """A test program: what `cargo test` needs to know to build only this one, and the databases that it
    uses, as {environment variable: name}."""
    cargo: str
    databases: dict = {}


class Edit(NamedTuple):
    old: str
    new: str


class Catch(NamedTuple):
    """The test that has to fail, and a part of the message of its panic."""
    program: str
    test: str
    message: str


class Bug(NamedTuple):
    name: str
    file: str
    edits: list
    caught_by: list


def read(name):
    """The programs and bugs of a list."""
    path = LISTS / f"{name}.toml"
    if not re.fullmatch(r"[a-z0-9-]+", name) or not path.exists():
        sys.exit(f"there is no list {name} in {LISTS}")
    try:
        listed = tomllib.loads(path.read_text())
        programs = {key: Program(**program) for key, program in listed.pop("programs").items()}
        bugs = [Bug(**bug | {"edits": [Edit(**edit) for edit in bug["edits"]],
                             "caught_by": [Catch(**catch) for catch in bug["caught_by"]]})
                for bug in listed.pop("bugs")]
    except (KeyError, TypeError, tomllib.TOMLDecodeError) as error:
        sys.exit(f"{path.name}: {type(error).__name__}: {error}")
    wrong = [f"it has more than programs and bugs: {', '.join(listed)}"] if listed else []
    if not bugs or len({bug.name for bug in bugs}) != len(bugs):
        wrong.append("it needs bugs, each with a name of its own")
    for bug in bugs:
        if not bug.edits or not bug.caught_by:
            wrong.append(f"{bug.name}: it needs an edit, and a test that catches it")
        for catch in bug.caught_by:
            if catch.program not in programs:
                wrong.append(f"{bug.name}: {catch.program} is not among the programs")
            if not catch.message.strip():
                wrong.append(f"{bug.name}: say what {catch.test} fails with")
    if wrong:
        sys.exit("\n".join(f"{path.name}: {one}" for one in wrong))
    return programs, bugs


def that_fit(name):
    """The same, if every bug still fits the code. A list that no longer does says so at once."""
    programs, bugs = read(name)
    for bug in bugs:
        planted((campaigns.WORKSPACE / bug.file).read_text(), bug.edits)
    return programs, bugs


class NotCaught(Exception):
    """What happened instead."""


def in_one_line(text):
    return " ".join(text.split())


def build(program, workspace):
    """Builds the test program, and says which one it is."""
    done = subprocess.run(["cargo", "test", "--no-run", "--message-format=json-render-diagnostics",
                           *shlex.split(program.cargo)], cwd=workspace, capture_output=True, text=True)
    if done.returncode:
        print(done.stderr[-4000:], flush=True)
        error = re.search(r"^error.*", done.stderr, re.M)
        raise NotCaught(f"it does not build: {error[0] if error else 'cargo says no more'}")
    binaries = [message["executable"] for message in map(json.loads, done.stdout.splitlines())
                if message.get("executable") and message["profile"]["test"]]
    if len(binaries) != 1:
        sys.exit(f"`cargo test {program.cargo}` builds {len(binaries)} test programs instead of one")
    return hashlib.sha256(Path(binaries[0]).read_bytes()).hexdigest()


def fresh(database):
    """The address of a new database with this name, a copy of the one in POSTGRES_DSN."""
    if not (address := os.environ.get("POSTGRES_DSN")):
        sys.exit("POSTGRES_DSN has to name a migrated database, to copy for the tests")
    server = urlsplit(address)
    template = server.path.strip("/")
    # It deletes what has the name, so only on this machine.
    if server.hostname not in ("localhost", "127.0.0.1") or database == template:
        sys.exit(f"{database} would not be a copy on this machine")
    subprocess.run(["psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", server._replace(path="/postgres").geturl(),
                    "-c", "SET client_min_messages = warning",
                    "-c", f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)',
                    "-c", f'CREATE DATABASE "{database}" TEMPLATE "{template}"'], check=True)
    return server._replace(path=f"/{database}").geturl()


def run_test(program, test, workspace):
    """What this one test prints."""
    environment = os.environ | {"RUST_BACKTRACE": "0"}
    for variable, database in program.databases.items():
        environment[variable] = fresh(database)
    running = subprocess.Popen(["cargo", "test", *shlex.split(program.cargo), "--", "--exact", test,
                                "--include-ignored"], cwd=workspace, env=environment, text=True,
                               errors="replace", stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                               start_new_session=True)
    try:
        return running.communicate(timeout=LIMIT)[0]
    except subprocess.TimeoutExpired:
        # Also what the test started.
        os.killpg(running.pid, signal.SIGKILL)
        running.communicate()
        raise NotCaught(f"it still ran after {LIMIT} s") from None


def panics(printed, test):
    """What the test itself said when it failed, and nothing if it passed."""
    results = re.findall(r"^test result: \w+\. (\d+) passed; (\d+) failed", printed, re.M)
    if results == [("1", "0")]:
        return []
    if results != [("0", "1")]:
        print(printed[-4000:], flush=True)
        raise NotCaught("no test has that name" if results == [("0", "0")] else "the test program gave no result")
    own = printed.split(f"\n---- {test} stdout ----\n", 1)[-1]
    # Not what another thread said, such as a task whose failure the test expects.
    said = re.findall(rf"^thread '(?:main|{re.escape(test)})'(?: \(\d+\))? panicked at [^\n]*:\n"
                      r"(.*?)(?=^note: run with |^stack backtrace:|^thread '|^failures:$|\Z)", own, re.M | re.S)
    if not said:
        print(printed[-4000:], flush=True)
        raise NotCaught("it failed without a panic of its own")
    return said


def catch_it(catch, printed):
    """The first line of the failure, if it is the one that was predicted."""
    said = panics(printed, catch.test)
    if not said:
        raise NotCaught("the test passes")
    first = in_one_line(said[0].strip().split("\n")[0])
    first = first if len(first) <= 120 else f"{first[:120]}…"
    message = in_one_line(catch.message)
    if not any(message in in_one_line(text) for text in said):
        print(printed[-4000:], flush=True)
        raise NotCaught(f"the test says something else: {first}")
    return first if message in first else f"{first} … {message}"


def run(name, part="1/1", file=None):
    programs, bugs = that_fit(name)
    mine = part_of(bugs, part)
    os.environ.setdefault("CARGO_TARGET_DIR", str(campaigns.WORKSPACE / "target"))
    rows, built = [], {}

    def without_a_bug(workspace):
        for key, test in dict.fromkeys((catch.program, catch.test) for bug in mine for catch in bug.caught_by):
            try:
                if key not in built:
                    built[key] = {build(programs[key], workspace)}
                if said := panics(run_test(programs[key], test, workspace), test):
                    raise NotCaught(f"it fails: {said[0]}")
            except NotCaught as why:
                sys.exit(f"Without a bug, {key} {test}: {why}")
            print(f"passes without a bug: {test}", flush=True)

    def caught(bug, workspace):
        before = len(rows)
        with with_bug(workspace / bug.file, bug.edits):
            for catch in bug.caught_by:
                row = {"bug": bug.name, "program": catch.program, "test": catch.test, "caught": False}
                began = time.monotonic()
                try:
                    which = build(programs[catch.program], workspace)
                    row["build"] = time.monotonic() - began
                    # The first test with this program shows whether the bug is in it: cargo compares only
                    # the times of the files.
                    if catch.program not in {row["program"] for row in rows[before:]}:
                        if which in built[catch.program]:
                            raise NotCaught("the program is the same as without this bug")
                        built[catch.program].add(which)
                    began = time.monotonic()
                    row["said"] = catch_it(catch, run_test(programs[catch.program], catch.test, workspace))
                    row["caught"] = True
                except NotCaught as why:
                    row["said"] = str(why)
                row["ran"] = time.monotonic() - began
                rows.append(row)
                print(f"{'caught' if row['caught'] else 'NOT AS PREDICTED'}: {bug.name}\n  {catch.test}: "
                      f"{row['said']}", flush=True)
        return [row["caught"] for row in rows[before:]] == [True] * len(bug.caught_by)

    with copies(1) as made:
        without_a_bug(made[0])
        ended = verdict([bug.name for bug in mine], each(mine, caught, made))
    if file:
        Path(file).write_text(json.dumps(rows))
    return ended


def table(name, files):
    """Prints the results of all parts. Returns the exit code."""
    _, bugs = read(name)
    rows = {(row["bug"], row["program"], row["test"]): row for file in files
            for row in json.loads(Path(file).read_text())}
    lines, missed = [], 0
    for bug in bugs:
        for catch in bug.caught_by:
            row = rows.get((bug.name, catch.program, catch.test), {"caught": False, "said": "it did not run"})
            missed += not row["caught"]
            cells = (bug.name, f"`{catch.test}`", ("" if row["caught"] else "**not as predicted:** ") + row["said"],
                     f"{row.get('build', 0):.0f} + {row.get('ran', 0):.0f}")
            lines.append(" | ".join(cell.replace("|", "\\|").replace("<", "&lt;") for cell in cells))
    where = os.environ.get("GITHUB_SHA", "this revision")[:9]
    if "GITHUB_RUN_ID" in os.environ:
        where += " in [this run]({GITHUB_SERVER_URL}/{GITHUB_REPOSITORY}/actions/runs/{GITHUB_RUN_ID})".format_map(os.environ)
    print(f"**Planted bugs, list `{name}`,** at {where}: ",
          f"{missed} of {len(lines)} not as predicted." if missed else
          f"{len(bugs)} bugs, and all {len(lines)} tests that had to fail did, with the predicted message.", sep="")
    print("", "| bug | test | how it fails | seconds to build + to fail |", "| --- | --- | --- | --- |",
          *(f"| {line} |" for line in lines), sep="\n")
    return 1 if missed else 0


def main():
    match sys.argv[1:]:
        case ["run", name, *rest] if len(rest) <= 2:
            return run(name, *rest)
        case ["parts", name]:
            machines = min(MACHINES, -(-len(that_fit(name)[1]) // BUGS_ON_A_MACHINE))
            print(json.dumps([f"{number}/{machines}" for number in range(1, machines + 1)]))
            return 0
        case ["table", name, *files]:
            return table(name, files)
    sys.exit(__doc__)


if __name__ == "__main__":
    sys.exit(main())
