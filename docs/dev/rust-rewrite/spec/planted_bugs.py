#!/usr/bin/env python3
"""Plants the bugs of a list in the Rust code, one at a time, and runs what has to catch them.

    planted_bugs.py fit                     whether the bugs of all lists still fit the code. Builds nothing
    planted_bugs.py run LIST [K/N] [FILE]   every Nth bug from the Kth on. FILE gets the results
    planted_bugs.py parts LIST              the parts for the machines of planted-bugs.yml, as JSON
    planted_bugs.py helpers LIST [FOLDER]   the programs that its tests start, as JSON, or builds them there
    planted_bugs.py enclosed LIST           whether one of its programs needs the enclosed network
    planted_bugs.py table LIST FILE...      the results of all parts as a table for a pull request

A list is planted/LIST.toml. It says for each bug what catches it, from before it ran:

    { program = "p", test = "a::b", message = "it is 2" }            a test, and a part of its panic. With
                                                                     `property` if it runs one for Ephyra
    { program = "p", driver = "t", ends = "diverges", at = "claim" } a driver of a Spock spec, how it ends
                                                                     and at which action
    { program = "p", refused = "is private" }                        the compiler, and a part of its errors
    { proof = "end_spec", loses = ["no_item_is_lost"] }              the first theorem at which Lean stops, and
                                                                     promises that have no proof then

A bug can change a file of the Rust workspace, a migration function or a role such as
`file = "../testdata/roles/process_torrent.sql"`.
The test program has to include the role with `include_str!`, or it would be the same as without the bug.

Nothing else is good enough, such as another message, a driver that does not start or a test that runs out of
time. Each test and driver first has to pass without a bug, on the same machine.

A driver has to leave its model within the first tenth of its runs, or in the first run if there are few. Later
is luck: any change of the model picks other steps. Give such a bug a path of its own, a `test` in the spec
whose model takes only the steps that lead to it. If it only needs so many runs because of numbers, such as a
limit that few runs reach, say so in words: `late_because = "…"`.

The last kind is for a crate that Aeneas translates, and proof_controls.py plants those. Here only the tests run.
A bug with a proof needs a test too: a proof also stops at right code that is written in another way. If no test
notices it yet, say why: `no_test_yet = "…"`. Until one does, assurance.py takes no level 5 for the file.

A program with a database gets a new one for each run, made from the one in POSTGRES_DSN. HELPERS is the
folder with the programs that `helpers` built.

A program with `enclosed = true` starts whole crawlers. It runs only where they can reach nobody, by way of
the command `enclosed` of .github/actions/enclosed-network. There it makes its databases itself.

A bug in a function of the database has the migration as its `file`, which has to be the newest one that creates
this function. It changes the function in the new database, and the code of the program stays as it is.
"""

import functools
import hashlib
import json
import os
import re
import shlex
import subprocess
import sys
import time
import tomllib
from contextlib import nullcontext
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlsplit

import campaigns
from controls import copies, each, part_of, planted, verdict, with_bug

LISTS = campaigns.SPEC / "planted"
# `error` is not among them: Spock says that of a driver that did not start.
ENDS = r"diverges|refused_enabled|invariant\(\w+::\w+\)"
BUGS_ON_A_MACHINE, MACHINES = 6, 6

# Programs that tests start, such as the other side of a comparison. No bug is planted in them, so they are
# built once, in the repository, as `$OUT`. The first word of a name says what planted-bugs.yml installs for
# that: `go` or `lean`.
LAKE = (
    'python3 -B bitmagnet-lean/toolchain.py check --project bitmagnet-lean && '
    'cd bitmagnet-lean && "${{LAKE:-lake}}" build --wfail {0} && cp .lake/build/bin/{0} "$OUT"'
)
HELPERS = {
    "go-server": 'CGO_ENABLED=0 go build -o "$OUT" .',
    "go-feed": 'CGO_ENABLED=0 go test -tags integration -c -o "$OUT" ./internal/torznab',
    "go-jobs": 'CGO_ENABLED=0 go test -tags integration -c -o "$OUT" ./internal/processor/processortest',
    "go-limits": 'CGO_ENABLED=0 go test -c -o "$OUT" ./internal/dhtcrawler',
    "go-importer": 'CGO_ENABLED=0 go test -c -o "$OUT" ./internal/importer',
    "go-liveoracle": 'CGO_ENABLED=0 go test -c -o "$OUT" ./internal/classifier',
    "lean-batch-planner": LAKE.format("batch-planner"),
    "lean-ensure-job": LAKE.format("ensure-job"),
    "lean-versions": LAKE.format("versions"),
    "lean-file-filter-oracle": LAKE.format("file-filter-oracle"),
}


class Program(NamedTuple):
    """A test program, or the drivers of a Spock spec."""
    # What `cargo test` needs to know to build only this program.
    cargo: str = ""
    # Or the name of a spec. Its scripts say what they build.
    spec: str = ""
    # {environment variable: name}
    databases: dict = {}
    # {environment variable: one of HELPERS}
    helpers: dict = {}
    # How many seconds a test may take.
    limit: int = 300
    # Whether it runs in a network without a way out, as it starts whole crawlers.
    enclosed: bool = False


class Edit(NamedTuple):
    old: str
    new: str


class Fails(NamedTuple):
    """The test that has to fail, and a part of the message of its panic."""
    program: str
    test: str
    message: str
    # Its name in campaigns.txt. The bug is a control for this one, and for no other in the program.
    property: str | None = None


class Leaves(NamedTuple):
    """The driver that has to leave its model, how that ends in Spock's words, and at which action."""
    program: str
    driver: str
    ends: str
    at: str
    # Why it may be late, if it may.
    late_because: str | None = None

    @property
    def test(self):
        return f"{self.program}::{self.driver}"


class Refused(NamedTuple):
    """The compiler has to refuse the program. Each of its errors has this in it, in the headline or a type mismatch label."""
    program: str
    refused: str
    test = "the compiler"


class Unproven(NamedTuple):
    """The first theorem at which Lean stops, and promises that lose their proof with it."""
    proof: str
    loses: list


def as_catch(catch):
    return (Leaves if "driver" in catch else Refused if "refused" in catch else Fails)(**catch)


class Bug(NamedTuple):
    name: str
    file: str
    edits: list
    caught_by: list
    # What proof_controls.py checks. In the file these are in `caught_by` too.
    unproven: list = []
    # Why only a proof notices it, if no test does.
    no_test_yet: str | None = None


class Listed(NamedTuple):
    programs: dict
    bugs: list
    # Fewer for tests that take minutes.
    bugs_on_a_machine: int


def migration(file):
    """Only SQL migrations name functions that we replace in a fresh database."""
    return re.fullmatch(r"\.\./migrations/[0-9]+_\w+\.sql", file) is not None


def read(name):
    path = LISTS / f"{name}.toml"
    if not re.fullmatch(r"[a-z0-9-]+", name) or not path.exists():
        sys.exit(f"there is no list {name} in {LISTS}")
    try:
        listed = tomllib.loads(path.read_text())
        programs = {key: Program(**program) for key, program in listed.pop("programs").items()}
        bugs = [Bug(**bug | {"edits": [Edit(**edit) for edit in bug["edits"]],
                             "caught_by": [as_catch(catch) for catch in bug["caught_by"] if "proof" not in catch],
                             "unproven": [Unproven(**catch) for catch in bug["caught_by"] if "proof" in catch]})
                for bug in listed.pop("bugs")]
        bugs_on_a_machine = listed.pop("bugs_on_a_machine", BUGS_ON_A_MACHINE)
    except (KeyError, TypeError, tomllib.TOMLDecodeError) as error:
        sys.exit(f"{path.name}: {type(error).__name__}: {error}")
    wrong = [f"it has more than programs and bugs: {', '.join(listed)}"] if listed else []
    if not bugs or len({bug.name for bug in bugs}) != len(bugs):
        wrong.append("it needs bugs, each with a name of its own")
    wrong += [f"{key}: it needs either `cargo` or `spec`" for key, program in programs.items()
              if bool(program.cargo) == bool(program.spec)]
    wrong += [f"{key}: what is enclosed can't be a `spec`, and can't reach the databases of the others"
              for key, program in programs.items() if program.enclosed and (program.spec or program.databases)]
    wrong += [f"{key}: {helper} is not among the HELPERS of planted_bugs.py" for key, program in programs.items()
              for helper in program.helpers.values() if helper not in HELPERS]
    for bug in bugs:
        source = Path(bug.file)
        if migration(bug.file):
            if bug.unproven or any(not programs[c.program].databases for c in bug.caught_by if c.program in programs):
                wrong.append(f"{bug.name}: a migration needs a test database for each check")
        elif source.is_absolute() or (".." in source.parts and not re.fullmatch(r"\.\./testdata/roles/\w+\.sql", bug.file)):
            wrong.append(f"{bug.name}: expected a workspace file, a role or a numbered SQL migration")
        if not bug.edits or not (bug.caught_by or bug.no_test_yet):
            wrong.append(f"{bug.name}: it needs an edit, and something that catches it" + (
                ". A proof also stops at right code that is written in another way, so a test has to notice the "
                "bug too, or `no_test_yet` says why none does" if bug.unproven else ""))
        if bug.no_test_yet and (bug.caught_by or not bug.unproven or len(bug.no_test_yet.split()) < 4):
            wrong.append(f"{bug.name}: `no_test_yet` is for a bug that a proof notices and no test, and says why")
        if len(bug.unproven) > 1 or not all(catch.proof and catch.loses for catch in bug.unproven):
            wrong.append(f"{bug.name}: name one `proof`, the first that stops, and what it `loses`")
        for catch in bug.caught_by:
            if catch.program not in programs:
                wrong.append(f"{bug.name}: {catch.program} is not among the programs")
            elif isinstance(catch, Leaves) != bool(programs[catch.program].spec):
                wrong.append(f"{bug.name}: a program with a `spec` is for drivers, and only for those")
            if not all(part.strip() for part in catch if part is not None):
                wrong.append(f"{bug.name}: say what {catch.test} fails with")
            if isinstance(catch, Leaves) and not re.fullmatch(ENDS, catch.ends):
                wrong.append(f"{bug.name}: a driver can't end with `{catch.ends}` because of a bug")
    if bugs and not any(bug.caught_by for bug in bugs):
        wrong.append("it needs a bug that a test notices")
    if wrong:
        sys.exit("\n".join(f"{path.name}: {one}" for one in wrong))
    return Listed(programs, bugs, bugs_on_a_machine)


def has_to_fit(bug):
    """It says so at once if the bug no longer fits the code."""
    if in_the_database(bug):
        return
    if not (code := campaigns.WORKSPACE / bug.file).is_file():
        sys.exit(f"there is no {bug.file}")
    planted(code.read_text(), bug.edits)


def that_fit(name):
    """The same, if every bug still fits the code."""
    listed = read(name)
    for bug in listed.bugs:
        has_to_fit(bug)
    return listed


def fit():
    """Prints each bug of each list that no longer fits the code. Returns the exit code. Whether a bug is still
    caught is another question, and only `run` answers it."""
    lists, bugs, wrong = sorted(LISTS.glob("*")), 0, []
    for file in lists:
        try:
            listed = read(file.name.removesuffix(".toml")).bugs
        except SystemExit as why:
            wrong.append(str(why))
            continue
        bugs += len(listed)
        for bug in listed:
            try:
                has_to_fit(bug)
            except SystemExit as why:
                wrong.append(f"{file.name}: {bug.name}: {why}")
    if not lists:
        wrong.append(f"there are no lists in {LISTS}")
    print(*wrong or [f"All {bugs} bugs of the {len(lists)} lists fit the code."], sep="\n")
    return 1 if wrong else 0


class NotCaught(Exception):
    """What happened instead."""


def in_the_database(bug):
    """The function of a migration with the bug, as SQL, or None if the bug is in Rust."""
    if not migration(bug.file):
        return None
    path = Path(bug.file)
    if not (campaigns.WORKSPACE / path).is_file():
        sys.exit(f"{bug.name}: missing {bug.file}")
    up = (campaigns.WORKSPACE / path).read_text().split("-- +goose Down")[0]
    created = re.findall(r"^CREATE FUNCTION (\S+?)\(.*?^\$function\$;$", up, re.M | re.S)
    if len(created) != 1:
        sys.exit(f"{path.name} creates {len(created)} functions, and a bug needs one")
    newer = [other.name for other in (campaigns.WORKSPACE / path).parent.glob("*.sql") if other.name > path.name and
             re.search(rf"FUNCTION {re.escape(created[0])}\(", other.read_text().split("-- +goose Down")[0])]
    if newer:
        sys.exit(f"{bug.name}: {created[0]} is another one since {', '.join(sorted(newer))}")
    function = re.search(r"^CREATE FUNCTION .*?^\$function\$;$", up, re.M | re.S)[0]
    return planted(function, bug.edits).replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1)


class DoesNotBuild(NotCaught):
    def __init__(self, errors):
        super().__init__(f"it does not build: {headline(errors[0]) if errors else 'cargo says no more'}")
        self.errors = errors


def headline(error):
    return error.split("\n")[0]


def errors_in(printed):
    """Keep each headline and the types rustc marks as mismatched. Ignore excerpts, notes and summaries."""
    errors = []
    for block in re.split(r"^(?=(?:error|warning|note|help)\b)", printed, flags=re.M):
        if not re.match(r"error(?!: could not compile |: aborting due to )", block):
            continue
        error = headline(block)
        if error == "error[E0308]: mismatched types":
            labels = re.findall(r"^ *\| +\^+ (expected (?:type parameter )?`[^`\n]+`, "
                                r"found (?:type parameter )?`[^`\n]+`)$", block, re.M)
            if len(labels) == 1:
                error += "\n" + labels[0]
        errors.append(error)
    return errors


def in_one_line(text):
    return " ".join(text.split())


def short(text):
    return text if len(text) <= 120 else f"{text[:120]}…"


def output(command, limit, **around):
    """What it prints, if it ends within this many seconds."""
    try:
        return campaigns.within(limit, command, **around)[0]
    except subprocess.TimeoutExpired:
        raise NotCaught(f"it still ran after {limit} s") from None


@functools.cache
def driver(spec, name):
    """Its `test` block in the spec."""
    listed = campaigns.run(campaigns.SPOCK, "test", "--list", "--json", str(campaigns.SPEC / f"{spec}.spock"))
    found = [test for test in json.loads(listed) if test["name"] == name and test["expect"] == "ok"]
    if not found:
        sys.exit(f"{spec}.spock has no driver {name} that fits its model")
    return found[0]


def built_by(program, catch):
    """The arguments of `cargo test` for what this runs."""
    if program.cargo:
        return program.cargo
    script = campaigns.SPEC / Path(driver(program.spec, catch.driver)["entry"]).name
    builds = campaigns.cargo_builds(script)
    if len(builds) != 1:
        sys.exit(f"{script.name} builds {len(builds)} Rust programs, so a bug could be in another one")
    return builds[0]


def build(cargo, workspace):
    """Builds the test program, and says which one it is. A server that it starts is a program of its own."""
    done = subprocess.run(["cargo", "test", "--no-run", "--color", "never",
                           "--message-format=json-render-diagnostics", *shlex.split(cargo)],
                          cwd=workspace, capture_output=True, text=True)
    if done.returncode:
        print(done.stderr[-4000:], flush=True)
        raise DoesNotBuild(errors_in(done.stderr))
    made = {message["executable"]: message["profile"]["test"] for message in map(json.loads, done.stdout.splitlines())
            if message.get("executable")}
    if (tests := sum(made.values())) != 1:
        sys.exit(f"`cargo test {cargo}` builds {tests} test programs instead of one")
    return tuple(hashlib.sha256(Path(program).read_bytes()).hexdigest() for program in sorted(made))


def helpers(name, folder=None):
    """Builds what the tests of the list start, or only says what that is."""
    wanted = sorted({helper for program in read(name).programs.values() for helper in program.helpers.values()})
    if not folder:
        print(json.dumps(wanted))
    # In CI, Lake would build libraries again that it has.
    environment = {key: value for key, value in os.environ.items() if key != "CI"}
    for helper in wanted if folder else ():
        path = Path(folder).resolve() / helper
        path.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["bash", "-euc", HELPERS[helper]], cwd=campaigns.WORKSPACE.parent, check=True,
                       env=environment | {"OUT": str(path)})
    return 0


def enclosed(name):
    print(json.dumps(any(program.enclosed for program in read(name).programs.values())))
    return 0


def built_helper(name):
    path = Path(os.environ.get("HELPERS", "")).resolve() / name
    if not path.is_file():
        sys.exit(f"{name} is not in HELPERS. `planted_bugs.py helpers LIST FOLDER` builds it")
    # An artifact of GitHub's does not keep that.
    path.chmod(0o755)
    return str(path)


def fresh(database, change=None):
    """The address of a new database with this name, a copy of the one in POSTGRES_DSN with this change."""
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
    address = server._replace(path=f"/{database}").geturl()
    if change:
        subprocess.run(["psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", address, "-c", change], check=True)
    return address


def printed_by(program, catch, workspace, change=None):
    """What the test or the driver prints on this code, with this change of the database."""
    environment = os.environ | {"RUST_BACKTRACE": "0"}
    for variable, helper in program.helpers.items():
        environment[variable] = built_helper(helper)
    for variable, database in program.databases.items():
        environment[variable] = fresh(database, change)
    if isinstance(catch, Leaves):
        repository = workspace.parent
        spec = repository / campaigns.SPEC.relative_to(campaigns.WORKSPACE.parent) / f"{program.spec}.spock"
        script = driver(program.spec, catch.driver)["entry"]
        # Spock would start the script of the folder that it is in, and that one the program without the bug.
        command = [campaigns.SPOCK, "test", spec, "--test", catch.driver, "--json",
                   "--entry-bin", f"{script}={repository / script}"]
        return output(command, program.limit, cwd=repository, env=environment)
    command = ["cargo", "test", *shlex.split(program.cargo), "--", "--exact", catch.test, "--include-ignored"]
    if program.enclosed:
        # What it needs has been fetched to build it.
        command = ["enclosed", *command[:2], "--offline", *command[2:]]
    return output(command, program.limit, cwd=workspace, env=environment, stderr=subprocess.STDOUT)


def panics(printed, test):
    """What the test itself said when it failed, and nothing if it passed."""
    results = re.findall(r"^test result: \w+\. (\d+) passed; (\d+) failed", printed, re.M)
    if results == [("1", "0")]:
        return []
    if results != [("0", "1")]:
        raise NotCaught("no test has that name" if results == [("0", "0")] else "the test program gave no result")
    own = printed.split(f"\n---- {test} stdout ----\n", 1)[-1]
    # Not what another thread said, such as a task whose failure the test expects.
    said = re.findall(rf"^thread '(?:main|{re.escape(test)})'(?: \(\d+\))? panicked at [^\n]*:\n"
                      r"(.*?)(?=^note: run with |^stack backtrace:|^thread '|^failures:$|\Z)", own, re.M | re.S)
    if not said:
        raise NotCaught("it failed without a panic of its own")
    return said


def departure(printed):
    """How the driver left its model, at which action, what Spock says of that, and in which run. Nothing if
    it fits."""
    try:
        [report] = json.loads(printed)
    except ValueError:
        raise NotCaught("Spock gave no report") from None
    if (ended := report["actual"]) == "ok":
        return []
    detail = report.get("detail") or ""
    # If more than one field differs, the first is on the next line.
    said = re.search(r"^(?:the spec's|the closest step) .*(?:(?<=:)\n.*)?", detail, re.M) or re.match(r".*", detail)
    return [ended, (campaigns.place(detail)[0] or "no action").split("::")[-1], short(in_one_line(said[0])),
            report["seeds_run"]]


def failure(catch, printed):
    """How it failed, for `catch_it` to compare. Nothing if it passed."""
    return departure(printed) if isinstance(catch, Leaves) else panics(printed, catch.test)


def in_time(catch, run, runs):
    """In which run it left its model, if that is no luck, or if the list says why it is late."""
    when = f"in run {run} of {runs}"
    if not campaigns.is_late(run, runs):
        return when
    if not catch.late_because:
        raise NotCaught(f"noticed only {when}, which is luck: any change of the model picks other steps. Give this "
                        "bug a path of its own, a `test` in the spec whose model takes only the steps that lead to "
                        "it. If it is only a matter of numbers, say so in `late_because`")
    return f"{when} (late, because {catch.late_because})"


def catch_it(catch, printed, runs=None):
    """How it failed, in a line, if that is what was predicted. `runs` is how many a driver may take."""
    if not (failed := failure(catch, printed)):
        raise NotCaught("the test passes")
    if isinstance(catch, Leaves):
        ended, action, said, run = failed
        if (ended, action) != (catch.ends, catch.at):
            raise NotCaught(f"the driver ends in another way: {ended} at {action}: {said}")
        return f"{ended} at {action} {in_time(catch, run, runs)}: {said}"
    first = short(in_one_line(failed[0].strip().split("\n")[0]))
    message = in_one_line(catch.message)
    if not any(message in in_one_line(text) for text in failed):
        raise NotCaught(f"the test says something else: {first}")
    return first if message in first else f"{first} … {message}"


def refusal(catch, cargo, workspace):
    """The first error of the compiler, if each is one that was predicted."""
    try:
        build(cargo, workspace)
    except DoesNotBuild as why:
        if not why.errors:
            raise NotCaught(f"the compiler says something else: {short(str(why))}") from None
        for error in why.errors:
            if catch.refused not in headline(error) and catch.refused != error.partition("\n")[2]:
                raise NotCaught(f"the compiler says something else: {short(headline(error))}") from None
        first = short(headline(why.errors[0]))
        return first if catch.refused in first else f"{first} … {catch.refused}"
    raise NotCaught("the compiler takes it")


def run(name, part="1/1", file=None):
    programs, bugs, _ = that_fit(name)
    mine = part_of([bug for bug in bugs if bug.caught_by], part)
    os.environ.setdefault("CARGO_TARGET_DIR", str(campaigns.WORKSPACE / "target"))
    # Those without a bug first, for each `cargo test`.
    rows, built = [], {}

    def without_a_bug(workspace):
        done = set()
        for catch in (catch for bug in mine for catch in bug.caught_by):
            program = programs[catch.program]
            if (catch.program, catch.test) in done:
                continue
            done.add((catch.program, catch.test))
            try:
                if (cargo := built_by(program, catch)) not in built:
                    built[cargo] = {build(cargo, workspace)}
                if not isinstance(catch, Refused) and (
                        failed := failure(catch, printed_by(program, catch, workspace))):
                    raise NotCaught(f"it fails: {' '.join(map(str, failed))}")
            except NotCaught as why:
                sys.exit(f"Without a bug, {catch.program} {catch.test}: {why}")
            print(f"passes without a bug: {catch.program} {catch.test}", flush=True)

    def caught(bug, workspace):
        before, seen, change = len(rows), set(), in_the_database(bug)
        with nullcontext() if change else with_bug(workspace / bug.file, bug.edits):
            for catch in bug.caught_by:
                row = {"bug": bug.name, "program": catch.program, "test": catch.test, "caught": False}
                program, began, printed = programs[catch.program], time.monotonic(), ""
                try:
                    cargo = built_by(program, catch)
                    if isinstance(catch, Refused):
                        row["said"] = refusal(catch, cargo, workspace)
                    else:
                        which = build(cargo, workspace)
                        row["build"] = time.monotonic() - began
                        # The first use of this program shows whether the bug is in it: cargo compares only
                        # the times of the files.
                        if not change and cargo not in seen and which in built[cargo]:
                            raise NotCaught("the program is the same as without this bug")
                        built[cargo].add(which)
                        seen.add(cargo)
                        began = time.monotonic()
                        printed = printed_by(program, catch, workspace, change)
                        runs = driver(program.spec, catch.driver)["seeds"] if program.spec else None
                        row["said"] = catch_it(catch, printed, runs)
                    row["caught"] = True
                except NotCaught as why:
                    row["said"] = str(why)
                    # Spock's report has many lines in one text.
                    print(printed[-10_000:].replace("\\n", "\n"), flush=True)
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
    bugs = read(name).bugs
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
    only_proofs = [bug for bug in bugs if not bug.caught_by]
    where = os.environ.get("GITHUB_SHA", "this revision")[:9]
    if "GITHUB_RUN_ID" in os.environ:
        where += " in [this run]({GITHUB_SERVER_URL}/{GITHUB_REPOSITORY}/actions/runs/{GITHUB_RUN_ID})".format_map(os.environ)
    print(f"**Planted bugs, list `{name}`,** at {where}: ",
          f"{missed} of {len(lines)} not as predicted." if missed else
          f"{len(bugs) - len(only_proofs)} bugs, and all {len(lines)} tests that had to fail did, with the predicted "
          "message.", sep="")
    print("", "| bug | test | how it fails | seconds to build + to fail |", "| --- | --- | --- | --- |",
          *(f"| {line} |" for line in lines), sep="\n")
    if only_proofs:
        print("", "**No test notices these yet, only a proof:**", "",
              *(f"- {bug.name}: {bug.no_test_yet}" for bug in only_proofs), sep="\n")
    return 1 if missed else 0


def main():
    campaigns.end_all_with_this()
    match sys.argv[1:]:
        case ["fit"]:
            return fit()
        case ["run", name, *rest] if len(rest) <= 2:
            return run(name, *rest)
        case ["parts", name]:
            listed = that_fit(name)
            machines = min(MACHINES, -(-sum(bool(bug.caught_by) for bug in listed.bugs) // listed.bugs_on_a_machine))
            print(json.dumps([f"{number}/{machines}" for number in range(1, machines + 1)]))
            return 0
        case ["helpers", name, *folder] if len(folder) <= 1:
            return helpers(name, *folder)
        case ["enclosed", name]:
            return enclosed(name)
        case ["table", name, *files]:
            return table(name, files)
    sys.exit(__doc__)


if __name__ == "__main__":
    sys.exit(main())
