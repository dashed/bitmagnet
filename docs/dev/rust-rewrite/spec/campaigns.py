#!/usr/bin/env python3
"""Runs what checks the models here, and compares what ran, and how it ended, with campaigns.txt.

    campaigns.py models          spock check, on every model, and spock prove, on the models without
                                 a size
    campaigns.py charts          everystate, on every configuration of every chart
    campaigns.py traces [DIR]    spock trace, on the runs that worker_pg recorded in SPOCK_TRACE_DIR
    campaigns.py drivers         spock test, which drives the real workers (needs POSTGRES_DSN)
    campaigns.py theorems        lake build, and the axioms of each theorem in bitmagnet-lean
    campaigns.py proofs          the same for bitmagnet-proofs, whose theorems are about translated Rust
    campaigns.py harnesses [CRATE...|CRATE::MODULE...]
                                 cargo kani, on these crates of bitmagnet-rs, on these modules of one
                                 crate, or on each crate that has a proof harness

Each compares the lines of its own kind. In CI, `start DIR` comes first and prints the variables
that make a job keep in DIR what it ran. `verdict` comes last and compares the job's whole section.
There, `drivers` leaves out what the list gives to another job.

    campaigns.py ignored         lists the tests that a plain `cargo test` leaves out
    campaigns.py everywhere DIR [BINARY...]
                                 each of them has to have passed in one of the jobs, whose list and
                                 records are in DIR/JOB, but for those of a BINARY, whose job was
                                 skipped. verified.py asks this before it says yes

by-hand.yml names in ONLY_FOR the crates and models that somebody wants to see. Then ran.sh runs the tests of
these crates, `drivers` drives these models, and the other commands do nothing. `verdict` compares what ran, and says
that this is no verdict about the job.

Exits with 1 if a campaign ended in another way than its line says, and with 2 if one did not run,
has no line, ran twice or gave no verdict. `start` does so if a tool is missing that the job needs.
SPOCK, EVERYSTATE and LAKE name the binaries.
"""

import contextlib
import ctypes
import importlib.util
import json
import os
import re
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# With REPOSITORY=FOLDER this script and those beside it look at that one. So the main line's own scripts can
# judge a commit whose scripts nobody has read yet.
ROOT = Path(os.environ.get("REPOSITORY") or Path(__file__).resolve().parents[4]).resolve()
SPEC = ROOT / "docs/dev/rust-rewrite/spec"
LIST = SPEC / "campaigns.txt"
WORKFLOWS = ROOT / ".github/workflows"
SPOCK = os.environ.get("SPOCK", "spock")
EVERYSTATE = os.environ.get("EVERYSTATE", "everystate")
WORKSPACE = ROOT / "bitmagnet-rs"
LEAN = ROOT / "bitmagnet-lean"
PROOFS = ROOT / "bitmagnet-proofs"
LAKE = os.environ.get("LAKE", "lake")
# `spock prove` starts it by this name.
SOLVER = "z3"
# What the lines of each kind need. A driver reads with jq which binary Cargo has built.
TOOLS = {
    "model": (SPOCK,),
    "inductive": (SPOCK, SOLVER),
    "trace": (SPOCK,),
    "driver": (SPOCK, "jq"),
    "chart": (EVERYSTATE,),
    "theorem": (LAKE,),
    "proof": (LAKE,),
    "refinement": (LAKE,),
    "harness": ("cargo-kani",),
}


# These drivers depend on real time, by a limit that is short for a machine with much to do. All others
# wait for what they need to see, for 30 seconds or more.
REAL_TIME = {
    "drive-both-workers.sh": "it gives up after 5 s on a row that a worker still has",
    "drive-go-importer.sh": "one mistake shows in what has no answer after 2 s",
    "drive-go-queue.sh": "a poll has 10 s",
    "drive-lost-claims.sh": "a worker waits 10 s for its note",
    "drive-queue-cleanup.sh": "a cleaner has 3 s to stop, and 2 s to say that it has swept",
    "drive-queue-worker.sh": "a worker has 3 s to stop, 8 s for its job, and polls each second",
    "drive-torznab-feed.sh": "a query has 3 s, and 8 s to end after that",
    "drive-two-rust-workers.sh": "a job has 1.5 s, and a lock 10 s",
}
# This many of them at once, of those that keep a processor busy. Those that wait don't count, as they take
# little from the others.
REAL_TIME_AT_ONCE = 3

# How a driver spends its time, which its line says before the end: it keeps a processor busy, or it mostly
# waits until time has passed, as for a program that polls once a second. This many of those that wait run
# beside the others.
WORKS, WAITS = "works", "waits"
WAITING_AT_ONCE = 2

# Whatever takes longer has stopped moving. It is ended and named, because GitHub ends a whole job without a word
# about what it was doing. In CI the slowest driver has taken 3 minutes, `spock check` for all models 4, and all
# charts together 11. .github/limits.py compares the first with the limits of the jobs.
DRIVER_MINUTES = 8
TOOL_MINUTES = 30
# Elsewhere a machine does other work beside it.
PATIENCE = 1 if os.environ.get("CI") else 4


class NoVerdict(Exception):
    """A tool, or something that it needs, is missing or broken."""


# What each tool reports, as (campaign, how it ended, details). Details are only printed.

UNLIKE_SPEC = ", but its `expect` is"
# What an indented line of the list says about the campaign above it. The actions of the model that a
# driver does not take, the labels that the runs of a generated campaign have to get, and what is wrong
# with the first case that fails.
NEVER, REACHED, BECAUSE = "never", "reached", "because"


def with_more(ended, said, names):
    """An end with what its indented lines say, one name a line, so that it can be compared."""
    return "\n".join([ended, *(f"{said} {name}" for name in sorted(names))])


def together(facts):
    """What `with_more` says one a line, with all names of a kind on one."""
    names = {}
    for said, _, name in (fact.partition(" ") for fact in facts):
        names.setdefault(said, []).append(name)
    return [f"{said} {(', ' if said == NEVER else '; ').join(them)}" for said, them in names.items()]


def ending(outcome):
    """The kind of an outcome, with the rule or the error that it names."""
    return " ".join(str(outcome[key]) for key in ("kind", "name", "message") if outcome.get(key))


def holds(states):
    # A model that starts nowhere, or stops at once, holds whatever its rules say.
    return "ok" if states >= 100 else f"ok in only {states} states"


def from_spock_check(text):
    for report in map(json.loads, text.splitlines()):
        if "obligations" in report:
            yield from_spock_prove(report)
            continue
        ended, states = ending(report["outcome"]), report.get("distinct", 0)
        if ended == "ok":
            ended = holds(states)
        if not report["passed"]:
            ended += f"{UNLIKE_SPEC} {report['expected']}"
        name = f"model {Path(report['spec']).stem}::{report['model']}"
        yield name, ended, f"{states} states, {report['seconds']:.1f} s"


def from_spock_prove(report, flaw=None):
    """A model whose rules hold for every size, by induction, or the steps that break one."""
    ended, count = ending(report["outcome"]), report["obligations"]
    if ended == "proved" and report["proved"] == count > 0:
        ended = f"proved {count} obligations"
    elif ended == "failed" and not report["unknown"]:
        ended = f"refused {', '.join(sorted(failure['label'] for failure in report['failures']))}"
    else:
        ended = f"error {ended}, {report['unknown']} of {count} obligations have no answer"
    if flaw is None and not report["passed"]:
        ended += f"{UNLIKE_SPEC} {report['expected']}"
    name = f"inductive {Path(report['spec']).stem}::{report['model']}" + (f"~{flaw}" if flaw else "")
    return name, ended, f"{report['seconds']:.1f} s"


def from_everystate(name, rules, text):
    report = json.loads(text)
    ended, states = report["status"], report.get("distinct", 0)
    if ended == "ok":
        ended = holds(states)
    else:
        # It does not always say which temporal property failed, but there may be only one.
        rule = report.get("name") or (rules[0] if len(rules) == 1 else None)
        ended += f" {rule or report.get('message') or 'of a rule that it does not name'}"
    yield f"chart {name}", ended, f"{states} states"


def from_spock_trace(name, text):
    report = json.loads(text)
    ended = ending(report["outcome"])
    if ended == "matches":
        ended = f"matches all {report['matched']} lines"
    elif report["outcome"].get("line"):
        ended += f" at line {report['outcome']['line']}"
    yield f"trace {name}", ended, ""


LEAVES = "diverges", "refused_enabled"


def without_end(text, name, end):
    """A spec in which the test `name` no longer says that it ends so. Only then spock tells where."""
    asked = name
    while test := re.search(rf"^test {name} \{{\n.*?^\}}", text, re.M | re.S):
        without, found = re.subn(rf"^ *expect = {end};\n", "", test[0], flags=re.M)
        if found == 1 and name == asked:
            return text.replace(test[0], without)
        if found == 1:
            # It has this from a test that it builds on. `ok` is what a test expects that says nothing.
            return re.sub(rf"^(test {asked} \{{\n.*?)^\}}", r"\1    expect = ok;\n}", text, flags=re.M | re.S)
        built_on = re.search(r"^ *\.\.(\w+);", test[0], re.M)
        if not built_on or re.search(r"^ *expect = ", test[0], re.M):
            break
        name = built_on[1]
    raise NoVerdict(f"the test {asked} does not say `expect = {end};`")


def place(detail):
    """The step at which a driver left its model, and the first field that differs, from the `detail` that
    spock gives of a test that should end in another way. The first state of all comes from the model's
    `init`. Nothing if it failed otherwise, and no field if there is none."""
    if refused := re.match(r"driver refused `([\w:]+)`", detail):
        return refused[1], None
    line = re.search(r"^.* line (\d+)\b", detail)
    if not line:
        return None, None
    if left := re.search(r"^ *the spec's ([\w:]+)", detail, re.M):
        field = re.search(r"and the line says (\w+) = |differs from the line:\n *(\w+): ", detail)
        return left[1], field and (field[1] or field[2])
    # A rule that is broken. Then spock shows only the line.
    step = re.search(rf'^ *{line[1]} \| {{"action":"([\w:]+)"', detail, re.M)
    return step and step[1], None


def is_late(run, runs):
    """Whether a driver was refused so late that it was luck. The seeds are always the same, but with any
    change of the model they pick other steps. The first run is never late, however few there are."""
    return run > 1 and run * 10 > runs


def only_for():
    """The crates and models that somebody has asked for by hand. None of them means all."""
    return set(os.environ.get("ONLY_FOR", "").split())


def driver(test):
    return f"driver {Path(test['spec']).stem}::{test['name']}"


def from_spock_test(text, placed=None, seeds=None):
    """`placed` is the campaign, if this was the run of a spec `without_end`. `seeds` is how many runs the
    driver may take."""
    for report in json.loads(text):
        ended, runs, never = report["actual"], report["seeds_run"], ()
        actions = f"{report['actions_covered']} of {report['actions_total']} actions"
        says_where = ended in LEAVES
        # One that takes no step agrees with every model. If it is refused, then for whatever keeps it from
        # working, unless the line says where.
        if ended != "error" and not report["actions_covered"] and not (placed and says_where):
            ended = f"error: `{ended}` with {actions}"
            if says_where:
                ended += f". The line has to say where, such as `{report['actual']} at State::init in FIELD`"
        elif ended == "ok" and (type(runs) is not int or runs <= 0):
            ended = f"error: `ok` in {runs} runs"
        elif ended == "ok":
            ended, never = f"ok in {runs} runs, {actions}", report["missing_actions"]
        if placed and says_where:
            # The scratch copy expects ok. Only a failing run of this very test can locate the difference.
            # drive_one asks for the whole sweep from zero, without --seed or --seed-start.
            seed = report["failed_seed"]
            covered, total = report["actions_covered"], report["actions_total"]
            if (driver(report) != placed or report["expected"] != "ok" or report["passed"] is not False
                    or not all(type(n) is int for n in (seed, runs, seeds, covered, total))
                    or not 0 <= seed < seeds or not 1 <= runs <= seeds or not 0 <= covered <= total
                    or (ended == "refused_enabled" and total == 0)):
                raise NoVerdict(f"{placed}: no failing run of this test with `expect = ok;`")
            step, field = place(report["detail"])
            if not step:
                raise NoVerdict(f"spock does not say where: {report['detail']}")
            ended += f" at {step} in {field}" if field else f" at {step}"
        elif not report["passed"]:
            ended += f"{UNLIKE_SPEC} {report['expected']}: {report.get('detail')}"
            if report.get("replay"):
                ended += f"\n  {report['replay']}\n"
        details = f"{report['seconds']:.0f} s"
        if report.get("shrunk_steps"):
            details = f"{report['shrunk_steps']} steps, {details}"
        if report["failed_seed"] is not None:
            details = f"{actions}, run {runs}" + (f" of {seeds}" if seeds else "") + f", {details}"
        yield placed or driver(report), with_more(ended, NEVER, never), details


def from_ephyra(text):
    """A campaign ends with its seed, which decides what is generated, and with the labels that it got,
    or with the reason of its failure. `bitmagnet-campaign` puts that on the first line. One without
    either shows nothing of what the code did, so it is no verdict, whatever its line says."""
    for report in map(json.loads, text.splitlines()):
        ended = f"{report['status'].lower()} {report['tests']} tests, seed {report['seed']}"
        if report["status"] == "Failed":
            said, names = BECAUSE, (report["failure"].get("message") or "").splitlines()[:1]
        elif report["status"] == "Passed":
            labels = report.get("labels") or {}
            if not isinstance(labels, dict):
                raise ValueError("labels must be an object")
            said = REACHED
            names = [name for name, count in labels.items() if type(count) is int and count > 0]
        else:
            said, names = REACHED, ()
            ended = f"error {report['status']} after {report['tests']} tests"
        if odd := [name for name in names if ";" in name or "#" in name or name != name.strip() or not name]:
            ended, names = f"error: the list can't have {odd}, of a run that {ended}", ()
        elif not names and report["status"] in ("Passed", "Failed"):
            ended = f"error: {ended}, and says no {'reason' if said == BECAUSE else 'label'}"
        yield f"generated {report['name']}", with_more(ended, said, names), ""


def from_lean(text, kind="theorem"):
    """A theorem ends with the axioms that its proof rests on."""
    for report in map(json.loads, text.splitlines()):
        ended = ", ".join(report["axioms"]) or "no axioms"
        # These are never a good end, whatever the list says: `sorry` and `native_decide` are axioms.
        if other := set(report["axioms"]) - {"propext", "Classical.choice", "Quot.sound"}:
            ended = f"error: rests on {', '.join(sorted(other))}"
        elif report["replaced"]:
            ended = "error: the program runs other code than the proofs are about"
        yield f"{kind if report['theorem'] else 'definition'} {report['name']}", ended, ""


def from_proofs(text):
    """Each theorem of `Promises.lean` is a proof, and each of `Refinement.lean` is a refinement.
    Of the lemmas and the translation only what may not be there, such as a function that Aeneas
    could name and not translate."""
    for line in text.splitlines():
        module = json.loads(line)["module"]
        kind = ("refinement" if module.endswith(".Refinement")
                else "proof" if module.endswith(".Promises")
                else "lemma")
        for result in from_lean(line, kind):
            if kind in ("proof", "refinement") or result[1].startswith("error"):
                yield result


def from_kani(text, modules=()):
    """A harness ends with the number of its covers, all reached, and with what it takes on trust: the
    functions that it replaces, and those of which it uses only the contract. Only the proofs of these
    modules ran, if any are given."""
    report = json.loads(text)
    if report["run_state"] != "COMPLETE":
        raise NoVerdict(f"Kani did not finish: {report['run_state']}")
    checks = report["configuration"]["checks"]
    needed = ("memory_safety", "overflow", "unwinding", "undefined_function", "assertion_reach_checks")
    if off := [name for name in needed if not checks[name]]:
        raise NoVerdict(f"Kani ran without {', '.join(off)}")
    if checks["prove_safety_only"] or report["harness_selection"]["requested_filters"] != [*modules]:
        raise NoVerdict("Kani ran only a part of the proofs or of their checks")
    yield "tool kani", report["tools"]["kani"], ""
    yield "tool cbmc", report["tools"]["cbmc"].split()[0], ""
    for harness in report["harnesses"]:
        name = f"{harness['crate_name']}::{harness['name']}"
        covers, attributes = harness["covers"], harness["attributes"]
        # What a harness asserts itself, or the function that it shares with others: the covers are where
        # the assertions are. That a proof does not reach all of a library, of a reference or of what
        # stands for a function is normal. The name of a check is FUNCTION.CLASS.NUMBER.
        places = {harness["name"], *(cover.rsplit(".", 2)[0] for cover in covers["satisfied"])}
        own = [check for check in harness["checks"]["unreachable"] if check.rsplit(".", 2)[0] in places]
        ended = f"{covers['total']} covers"
        for original, replacement in sorted((stub["original"].split("::")[-1].strip(),
                                             stub["replacement"].split("::")[-1].strip())
                                            for stub in attributes["stubs"]):
            ended += f", {replacement} for {original}"
        for function in attributes["verified_stubs"]:
            ended += f", by the contract of {function.split('::')[-1]}"
        if harness["outcome"]["kind"] != "COMPLETED":
            ended = f"error: {harness['outcome']['kind']}"
        elif harness["failed_properties"]:
            why = sorted({failed["description"] for failed in harness["failed_properties"]})
            ended = f"refuted: {'; '.join(why)}"
        # The solver gave up on the way, for want of memory for example.
        elif harness["outcome"]["verdict"] != "SUCCESS":
            ended = "error: not every check has an answer"
        # A harness that reaches nothing holds whatever it asserts. These are never a good end.
        elif not covers["total"]:
            ended = "error: it has no cover, so nothing shows that it reaches anything"
        elif len(covers["satisfied"]) != covers["total"]:
            missed = covers["unsatisfiable"] + covers["unreachable"] + covers["undetermined"]
            ended = f"error: not every cover is reached: {', '.join(missed)}"
        elif own:
            ended = f"error: never reached: {', '.join(own)}"
        seconds = harness["resources"]["verification_time_s"]
        yield f"harness {name}", ended, f"{harness['checks']['total']} checks, {seconds:.0f} s"


def from_test_binary(name, text):
    """`name` is the binary's: `worker_pg` of Cargo, or `importer.test` of Go."""
    ends = r"^test (\S+)(?: - should panic)? \.\.\. (ok|FAILED|ignored)"
    results = re.findall(ends, text, re.M)
    results += [(test, {"PASS": "ok", "SKIP": "skipped"}.get(ended, ended))
                for ended, test in re.findall(r"^--- (PASS|FAIL|SKIP): (\S+)", text, re.M)]
    for test, ended in results:
        yield f"test {name}::{test}", ended, ""


# Running the tools.


def within(seconds, command, **around):
    """What it prints, and its exit code. If it takes longer, it is ended with all that it started."""
    adopt()
    running = subprocess.Popen(command, stdout=subprocess.PIPE, text=True, errors="replace",
                               start_new_session=True, **around)
    try:
        return running.communicate(timeout=seconds)[0], running.returncode
    except subprocess.TimeoutExpired:
        # First so that a script can clean up behind itself.
        for sent in (signal.SIGTERM, signal.SIGKILL):
            end(running.pid, sent)
            with contextlib.suppress(subprocess.TimeoutExpired):
                running.communicate(timeout=5)
        clear(running.pid)
        raise


def adopt():
    """What a program leaves behind when it is killed comes to this script, and not to the first process of the
    machine, which in a container clears nothing."""
    if sys.platform == "linux":
        PR_SET_CHILD_SUBREAPER = 36
        ctypes.CDLL(None).prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0)


def clear(group):
    """Waits for all of a group that has been killed. Only for this group: `waitpid(-1)` would also take the exit
    code of what another thread runs, which then counts as 0."""
    until = time.monotonic() + 5
    with contextlib.suppress(ChildProcessError):
        while time.monotonic() < until:
            if os.waitpid(-group, os.WNOHANG) == (0, 0):
                time.sleep(0.01)


def end(group, sent):
    with contextlib.suppress(ProcessLookupError):
        os.killpg(group, sent)


def end_all_with_this():
    """If somebody stops this script, what it has started ends too. By itself it would go on, in its own session."""
    def stop(number, _):
        # The system knows them all. A list kept here would lack the one that is just starting.
        started = [int(child) for thread in Path("/proc/self/task").glob("*/children")
                   for child in thread.read_text().split()]
        for child in started:
            end(child, signal.SIGTERM)
        for child in started:
            clear(child)
        os._exit(128 + number)

    for number in (signal.SIGINT, signal.SIGTERM):
        signal.signal(number, stop)


def run(*command, cwd=SPEC, verdicts=(), minutes=TOOL_MINUTES, env=None):
    """What a tool prints. `verdicts` are the exit codes, other than 0, that come with a report."""
    called = " ".join(map(str, command))
    minutes = minutes and minutes * PATIENCE
    try:
        printed, code = within(minutes and 60 * minutes, command, cwd=cwd, env=env)
    except OSError as error:
        raise NoVerdict(f"{command[0]} did not start: {error.strerror}") from error
    except subprocess.TimeoutExpired:
        raise NoVerdict(f"`{called}` stood still: it still ran after {minutes} minutes") from None
    if code not in (0, *verdicts) or not printed.strip():
        raise NoVerdict(f"`{called}` gave no report (exit {code})")
    return printed


def version(tool):
    # `spock 0.18.0`, and `Z3 version 4.8.12 - 64 bit`
    said = run(tool, "--version")
    if not (words := re.match(r"(\w+)\D+([\d.]+)", said)):
        raise NoVerdict(f"{tool} does not say which version it is: {said.strip()}")
    yield f"tool {words[1].lower()}", words[2], ""


def models():
    yield from version(SPOCK)
    if expected("inductive"):
        yield from version(SOLVER)
    report = run(SPOCK, "check", "--json", "--no-cache", str(SPEC), verdicts=(1, 15, 150))
    yield from from_spock_check("\n".join(map(answered, report.splitlines())))
    # `spock check` accepts no model whose proof has to fail, so these are not in the specs.
    proven = {line for line in expected("inductive") if "~" not in line}
    tried = {line for line in expected("inductive") if "~" in line}
    for line in sorted(tried):
        yield flawed_proof(line.removeprefix("inductive "))
    if without := proven - {line.partition("~")[0] for line in tried}:
        raise NoVerdict(f"no line in {LIST.name} tries a flaw on the proof of "
                        + ", ".join(sorted(without)))


def answered(line):
    """The report on a model. If the solver was too slow for a step of its proof, once more."""
    report = json.loads(line)
    if "obligations" in report and report["unknown"]:
        print(f"{Path(report['spec']).stem}::{report['model']}: no answer for {report['unknown']} "
              f"of {report['obligations']} steps in 10 seconds each, so again with a minute",
              file=sys.stderr)
        # One line, as before. The reports on the other models come after it.
        return prove(SPEC / Path(report["spec"]).name, report["model"]).strip()
    return line


def prove(file, model, *options):
    # For each step, the solver has a minute here, and 10 seconds in `spock check`.
    command = (SPOCK, "prove", "--json", "--no-cache", "--timeout", "60", *options)
    return run(*command, file, "--model", model, verdicts=(1, 12, 13, 15, 150))


def flawed_proof(name):
    """`SPEC::MODEL~FLAW` is the proof of a model again, but with that flaw in its FLAWS."""
    spec, model, flaw = re.fullmatch(r"(\w+)::(\w+)~(\w+)", name).groups()
    with tempfile.TemporaryDirectory() as scratch:
        file = Path(scratch) / f"{spec}.spock"
        file.write_text(flawed((SPEC / file.name).read_text(), model, flaw))
        report = prove(file, model, "--ignore-expect", "--triage-depth", "0")
    return from_spock_prove(json.loads(report), flaw)


def flawed(text, model, flaw):
    """The spec, but this one model has the flaw."""
    flaws = rf"(^model {model} \{{\n(?:    .*\n)*?    const FLAWS = \{{)\}};"
    text, changed = re.subn(flaws, rf"\g<1>{flaw}}};", text, flags=re.M)
    if changed != 1:
        raise NoVerdict(f"the model {model} has no `const FLAWS = {{}};` for {flaw}")
    return text


def charts():
    yield from version(EVERYSTATE)
    for config in sorted(SPEC.glob("*/*.cfg")):
        chart = [file for file in config.parent.glob("*.tla") if not file.stem.endswith("Trace")]
        if len(chart) != 1:
            raise NoVerdict(f"{config.parent.name} must hold one chart, beside its *Trace.tla")
        command = (EVERYSTATE, "-json", "-config", config.name, "-workers", "1", "-deadlock")
        report = run(*command, chart[0].name, cwd=config.parent, verdicts=(12, 13))
        rules = re.findall(r"^(?:INVARIANT|PROPERTY) +(.+)", config.read_text(), re.M)
        yield from from_everystate(f"{config.parent.name}/{config.stem}", rules, report)


def undone(recorded, field):
    """The run, but its last step leaves `field` as it was."""
    *others, last = map(json.loads, recorded.read_text().splitlines())
    if last["state"][field] == others[-1]["state"][field]:
        raise NoVerdict(f"the last step of {recorded} does not change {field}")
    last["state"][field] = others[-1]["state"][field]
    return "".join(json.dumps(line) + "\n" for line in [*others, last])


def trace_models():
    """The models that `spock check` explores nothing of, as only recorded runs are for them."""
    return [line.removeprefix("model ") for line, ended in expected("model").items()
            if ended == holds(0)]


def its_model(run):
    """The good model for a recording: the one that its name starts with, or else `traces`."""
    spec, name = run.parent.name, run.stem
    own = [model for model in trace_models()
           if model.startswith(f"{spec}::") and name.startswith(f"{model.split('::')[1]}-")]
    return f"{spec}/{name}::{own[0].split('::')[1] if own else 'traces'}"


def unused(names):
    """The models for recorded runs that no `trace` line names."""
    named = {re.sub(r"/.*::", "::", name) for name in names}
    return [model for model in trace_models() if model not in named]


def traces():
    directory = sys.argv[2] if len(sys.argv) > 2 else os.environ.get("SPOCK_TRACE_DIR")
    if not directory:
        raise NoVerdict("no folder of recorded runs is given")
    directory = Path(directory)
    names = {its_model(run) for run in directory.glob("*/*.jsonl")}
    names |= {line.removeprefix("trace ") for line in expected("trace")}
    with tempfile.TemporaryDirectory() as scratch:
        for name in sorted(names):
            spec, run_name, field, model = re.fullmatch(r"(.+)/(.+?)(?:~(\w+))?::(\w+)", name).groups()
            recorded = directory / spec / f"{run_name}.jsonl"
            if not recorded.exists():
                continue  # `compare` misses it.
            if field:
                altered = Path(scratch) / "altered.jsonl"
                altered.write_text(undone(recorded, field))
                recorded = altered
            command = (SPOCK, "trace", SPEC / f"{spec}.spock", recorded, "--model", model, "--json")
            yield from from_spock_trace(name, run(*command, verdicts=(12, 13, 14, 150)))
    if unused(names):
        raise NoVerdict(f"no `trace` line in {LIST.name} checks a recorded run against "
                        + ", ".join(unused(names)))


def cargo_builds(script):
    """The arguments of each `cargo test` with which a script builds what it starts."""
    code = re.sub(r"^\s*#.*", "", script.read_text(), flags=re.M)
    builds = re.findall(r"\bcargo test (.+) --no-run", code)
    if len(builds) != len(re.findall(r"\bcargo\b", code)):
        raise NoVerdict(f"{script.name} calls cargo in another way than `cargo test ... --no-run`")
    return builds


def compile_first(scripts):
    """Builds what the scripts start. Later a compiler would take the time of those in REAL_TIME."""
    builds, broken = set(), []
    for script in scripts:
        try:
            builds.update(cargo_builds(script))
        except NoVerdict as error:
            broken.append(str(error))
    for build in sorted(builds):
        try:
            subprocess.run(["cargo", "test", *build.split(), "--no-run"], cwd=WORKSPACE, check=True)
        except (OSError, subprocess.CalledProcessError) as error:
            broken.append(f"`cargo test {build} --no-run` failed: {error}")
    return broken


def drive_one(test, end):
    """Ask where a driver left its model. For a test with no line yet, Spock lists its expected end."""
    run_test = ("--test", test["name"], "--json")
    end = end or test.get("expect", "")
    if end.partition("\n")[0].partition(" at ")[0] not in LEAVES:
        return run(SPOCK, "test", test["spec"], *run_test, verdicts=(1,), minutes=DRIVER_MINUTES), None, test["seeds"]
    spec = SPEC / test["spec"]
    with tempfile.TemporaryDirectory() as scratch:
        copy = Path(scratch) / spec.name
        copy.write_text(without_end(spec.read_text(), test["name"], end.split()[0]))
        # Spock looks for the script from where the spec is.
        script = f"{test['entry']}={WORKSPACE.parent / test['entry']}"
        report = run(SPOCK, "test", str(copy), *run_test, "--entry-bin", script, verdicts=(1,),
                     minutes=DRIVER_MINUTES)
        return report, driver(test), test["seeds"]


def said_by(blocks, name, field):
    """Which of these blocks says the field for this one, and what. `..name` takes over all that it doesn't say."""
    while name in blocks:
        if said := re.search(rf"^ *{field} = (.+);$", blocks[name], re.M):
            return name, said[1]
        built_on = re.search(r"^ *\.\.(\w+);", blocks[name], re.M)
        name = built_on and built_on[1]
    if name:
        raise NoVerdict(f"there is no `{name}` that says `{field}`")
    return None, None


def refused_elsewhere(text):
    """The driven tests of a spec that take `disabled_every` over from a test whose model has another `next`.

    With `disabled_every = 10`, spock offers a step at every tenth turn that `next` refuses, and the program has to
    refuse it too. Whoever wrote that knew their own `next`. Another one can have a condition that only keeps it to its
    path. Then the program may take such a step, and is said to leave a model that it fits. Spock offers nothing that a
    `next` leaves out altogether, so without such a condition any number is right."""
    blocks = {"test": {}, "model": {}}
    for kind, name, body in re.findall(r"^(test|model) (\w+) \{\n(.*?)^\}$", text, re.M | re.S):
        blocks[kind][name] = body
    tests, models = blocks["test"], blocks["model"]

    def path(name):
        return said_by(models, said_by(tests, name, "model")[1], "next")[1]

    for name in tests:
        owner, number = said_by(tests, name, "disabled_every")
        if owner is None or said_by(tests, name, "mode")[1] != "drive" or path(owner) == path(name):
            continue
        yield (f"the test {name} takes `disabled_every = {number}` over from {owner}, whose model has "
               f"`next = {path(owner)}`, but its own has `next = {path(name)}`. If this one has a condition only to "
               "keep to its path, spock offers steps that the real program rightly takes, and then says that it leaves "
               f"the model. So say it in {name}: 0 with such a condition, or else a number")


def drivers():
    time_of = time_of_drivers()
    if wrong := [f"{file.stem}: {why}" for file in sorted(SPEC.glob("*.spock"))
                 for why in refused_elsewhere(file.read_text())]:
        raise NoVerdict("; ".join(wrong))
    yield from version(SPOCK)
    tests = json.loads(run(SPOCK, "test", "--list", "--json", str(SPEC)))
    started = {Path(test["entry"]).name for test in tests}
    ends = expected("driver")
    job, only = this_job(), only_for()
    others = ends.keys() - expected("driver", job=job).keys()

    def selected(model):
        return not only or model in only

    tests = [test for test in tests if driver(test) not in others and selected(Path(test["spec"]).stem)]
    # Spock can miss a driver's failure at shutdown. Require fresh reports whenever the model
    # was requested, even if the driver itself is missing from the list that Spock returned.
    changes = []
    if job == "search-service-pg" and selected("user_changes"):
        if not (base := os.environ.get("SPOCK_DRIVE_HAPPENED")):
            raise NoVerdict("user_changes needs SPOCK_DRIVE_HAPPENED in search-service-pg")
        changes = [(Path(f"{base}.{way}"), f"user_changes {way} ok\n".encode())
                   for way in ("Mutations", "Endpoints", "PutsBack")]
        for report, _ in changes:
            report.unlink(missing_ok=True)
    broken = [f"no `test` block starts {script.name}"
              for script in sorted(SPEC.glob("drive-*.sh")) if script.name not in started]
    needed = {Path(test["entry"]).name for test in tests}
    broken += compile_first(script for script in SPEC.glob("drive-*.sh") if script.name in needed)

    # Each driver has a database of its own, so they can run at once.
    reports = [None] * len(tests)
    in_real_time, others, waiting = deque(), deque(), deque()
    for number, test in enumerate(tests):
        # One without a line counts as work, and the job fails in the end.
        waits = time_of.get(f"driver {Path(test['spec']).stem}::{test['name']}") == WAITS
        is_in_real_time = Path(test["entry"]).name in REAL_TIME
        (waiting if waits else in_real_time if is_in_real_time else others).append((number, test))

    def drive(*queues):
        for queue in queues:
            while queue:
                try:
                    number, test = queue.popleft()
                except IndexError:  # Another thread took the last one.
                    break
                try:
                    reports[number] = drive_one(test, ends.get(driver(test), ""))
                except NoVerdict as error:
                    broken.append(str(error))

    at_once = len(os.sched_getaffinity(0))
    # Whoever has no more work helps with those that wait.
    takes = [(in_real_time, others, waiting)] * REAL_TIME_AT_ONCE + [(others, waiting)] * at_once
    takes = takes[:at_once] + [(waiting,)] * WAITING_AT_ONCE
    with ThreadPoolExecutor(len(takes)) as pool:
        for thread in [pool.submit(drive, *queues) for queues in takes]:
            thread.result()
    for report in reports:
        try:
            yield from from_spock_test(*report or ["[]"])
        except NoVerdict as error:
            broken.append(str(error))
    for report, marker in changes:
        if report.is_file() and report.read_bytes() == marker:
            print(marker.decode(), end="")
        else:
            broken.append(f"user_changes left no complete report in {report.name}")
    if broken:
        raise NoVerdict("; ".join(broken))


def load_toolchain_module():
    """Load the authoritative slean toolchain verifier from bitmagnet-lean/toolchain.py."""
    path = Path(__file__).resolve().parents[4] / "bitmagnet-lean/toolchain.py"
    spec = importlib.util.spec_from_file_location("bitmagnet_slean_toolchain", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def verified_slean(project):
    """Verify the pinned slean toolchain for `project`, with zero fallback to official Lean or ambient PATH."""
    tc = load_toolchain_module()
    try:
        compiler = tc.verify(project=project, lake=LAKE, root=ROOT)
    except tc.ToolchainError as error:
        raise NoVerdict(str(error)) from error
    for line in compiler.summary_lines():
        print(line, file=sys.stderr)
    return compiler


def built(project, parts, compiler=None):
    """What Theorems.lean reports of a Lean project, after building it. Each list of files is read by itself."""
    lake = str(compiler.lake) if compiler is not None else LAKE
    env = compiler.env() if compiler is not None else None
    # `--wfail`, because a proof with `sorry` in it is only a warning.
    if subprocess.run([lake, "build", "--wfail"], cwd=project, env=env).returncode != 0:
        raise NoVerdict("`lake build` failed")
    return "".join(run(lake, "env", "lean", "--run", str(LEAN / "Theorems.lean"), *modules_of(project, files),
                       cwd=project, env=env, minutes=5) for files in parts)


def modules_of(project, files):
    return [".".join(file.relative_to(project).with_suffix("").parts) for file in files]


def theorems():
    compiler = verified_slean(LEAN)
    yield "tool slean", compiler.tag, ""
    yield "tool lean", compiler.lean_version, ""
    yield from sorted(from_lean(built(LEAN, [LEAN.glob("Bitmagnet/**/*.lean")], compiler)))


def proofs():
    os.environ.pop("CI", None)  # as in tools.sh there, or Lake compiles Aeneas's library again
    compiler = verified_slean(PROOFS)
    yield "tool slean", compiler.tag, ""
    yield "tool lean", compiler.lean_version, ""
    # Two crates may each have a type `Next`. Lean refuses to read both translations at once, because Aeneas
    # puts something of each such type outside the crate's namespace.
    crates = []
    for line in (PROOFS / "crates.txt").read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            _, folder, *_ = line.split()
            files = list((PROOFS / folder).glob("**/*.lean"))
            for name in ("Translated", "Spec", "Promises"):
                if PROOFS / folder / f"{name}.lean" not in files:
                    raise NoVerdict(f"{folder} has no {name}.lean")
            crates.append(files)
    yield from sorted(from_proofs(built(PROOFS, crates, compiler)))


def kani(crates, *options, workspace=WORKSPACE):
    """Kani's report on the harnesses of these crates."""
    with tempfile.TemporaryDirectory() as scratch:
        report = Path(scratch) / "kani.json"
        # It exits with 1 if a proof fails, and then the report says which one. The limits are for each
        # harness: without them, one that needs all memory ends the machine, and nothing says which.
        subprocess.run(["cargo", "kani", *(option for crate in crates for option in ("--package", crate)),
                        "--output-format", "terse", "--jobs", os.environ.get("KANI_JOBS", "2"),
                        "-Z", "unstable-options", "--harness-timeout", "4m",
                        "-Z", "export-json", "--export-json", report, *options,
                        # CBMC follows each byte of an array up to this size. Without that, a decoder that
                        # reads a fixed key out of a datagram has to consider every other key as well.
                        "--cbmc-args", "--max-field-sensitivity-array-size", "640"], cwd=workspace,
                       preexec_fn=lambda: resource.setrlimit(resource.RLIMIT_AS, (4 << 30, 4 << 30)))
        if not report.exists():
            raise NoVerdict("`cargo kani` gave no report")
        return report.read_text()


def module_of(line):
    """The module that a line about a harness names, behind its crate, as Cargo writes that."""
    crate, _, path = line.split()[1].partition("::")
    return f"{crate.replace('_', '-')}::{path.rpartition('::')[0]}"


def with_harnesses():
    """The modules with a proof harness, and those that have one on the list."""
    found = set(map(module_of, expected("harness")))
    for file in WORKSPACE.glob("crates/*/src/**/*.rs"):
        if "kani::proof" in file.read_text():
            crate, _, *path = file.relative_to(WORKSPACE / "crates").with_suffix("").parts
            found.add("::".join([crate, *(name for name in path if name not in ("lib", "main", "mod"))]))
    return sorted(found)


def covers(parts, module):
    return any(f"{module}::".startswith(f"{part}::") for part in parts)


def harnesses():
    every = with_harnesses()
    # CI gives each of its machines some of the crates, or some modules of one.
    named = [parts.split() for file in WORKFLOWS.glob("*.yml") for parts in re.findall(
        r"campaigns\.py harnesses((?: [a-z0-9_:-]+)*)$", file.read_text(), re.M)]
    if [] not in named and (left := [module for module in every if not covers(sum(named, []), module)]):
        raise NoVerdict(f"no job runs the harnesses of {', '.join(left)}")
    parts = sys.argv[2:] or [module.partition("::")[0] for module in every]
    crates = sorted({part.partition("::")[0] for part in parts})
    modules = [part.partition("::")[2] for part in parts if "::" in part]
    # Kani looks for the name of a module in all crates that it is given.
    if modules and (len(crates) > 1 or len(modules) < len(parts)):
        raise NoVerdict("modules can be named only of one crate, and not beside a whole one")
    options = [option for module in modules for option in ("--harness", f"{module}::")]
    yield from from_kani(kani(crates, *options), options[1::2])


# The list, and the comparison.


def split(line):
    """The campaign, how it must end, and for a driver how it spends its time, if the line says so."""
    kind, name, ended = line.split(None, 2)
    first, _, rest = ended.partition(" ")
    if kind == "driver" and first in (WORKS, WAITS):
        return f"{kind} {name}", rest.strip(), first
    return f"{kind} {name}", ended, None


def more_of(line):
    """What an indented line says, and the names that it says it of."""
    said, _, names = line.strip().partition(" ")
    if said == NEVER:
        names, _, why = names.partition(": ")
        if not why.strip():
            raise NoVerdict(f"{LIST.name}: why does the driver never get there? `{NEVER} ACTION, ACTION: why`, "
                            f"and not `{line.strip()}`")
        return said, names.split(", ")
    if said == REACHED:
        return said, [name.strip() for name in names.split(";")]
    if said == BECAUSE:
        return said, [names]
    raise NoVerdict(f"{LIST.name}: an indented line begins with {NEVER}, {REACHED} or {BECAUSE}: {line.strip()}")


def entries(text):
    """What the list says: for each campaign its job, how it must end, and how a driver spends its time.
    The end has what the indented lines below say, as `with_more` writes it. A comment begins at the start
    of a line or after a space: Spock numbers the parts of a rule, as in `State::the_limit_holds#2`."""
    job, found = None, []
    for line in text.splitlines():
        line = re.sub(r"(^|\s)#.*", "", line).rstrip()
        if line.startswith("["):
            job = line.strip("[]")
        elif line[:1].isspace():
            if not found or found[-1][0] != job:
                raise NoVerdict(f"{LIST.name}: an indented line without a campaign above it: {line.strip()}")
            said, names = more_of(line)
            found[-1][-1].update(f"{said} {name}" for name in names)
        elif line:
            found.append((job, *split(line), set()))
    for job, campaign, ended, time, more in found:
        yield job, campaign, "\n".join([ended, *sorted(more)]), time


def as_listed(campaign, ended, time=None):
    """The lines for the list. Whoever adds them has to say why a driver never takes an action."""
    ended, *more = ended.split("\n")
    lines = [f"{campaign}  {time}  {ended}" if time else f"{campaign}  {ended}"]
    never = [line.removeprefix(f"{NEVER} ") for line in more if line.startswith(f"{NEVER} ")]
    if never:
        lines.append(f"    {NEVER} {', '.join(never)}: WHY")
    for line in more:
        if line.startswith(f"{REACHED} ") and len(line) + len(lines[-1]) < 100 and REACHED in lines[-1][:11]:
            lines[-1] += f"; {line.removeprefix(REACHED).strip()}"
        elif not line.startswith(f"{NEVER} "):
            lines.append(f"    {line}")
    return "\n".join(lines)


def sections(text):
    """{job: {campaign: how it must end}}"""
    jobs = {}
    for job, campaign, ended, _ in entries(text):
        if job is None or campaign in jobs.setdefault(job, {}):
            raise NoVerdict(f"{LIST.name}: a line outside a job, or a second one: {campaign}  {ended}")
        jobs[job][campaign] = ended
    return jobs


def time_of_drivers():
    """{driver: WORKS or WAITS}. Each line has to say it, so that whoever adds one thinks of it. And one
    that leaves its model has to say where: anything else that is broken makes it end the same way."""
    drivers = [entry[1:] for entry in entries(LIST.read_text()) if entry[1].startswith("driver ")]
    if silent := [as_listed(driver, ended, WORKS) for driver, ended, time in drivers if not time]:
        raise NoVerdict("\n".join((
            f"{LIST.name} has to say of each driver whether it {WORKS} or {WAITS}. Write these lines "
            f"like this, but with `{WAITS}` for one that uses less than half a processor, because it "
            "waits until time has passed:", *silent)))
    if silent := [as_listed(*driver) for driver in drivers if driver[1].partition("\n")[0] in LEAVES]:
        raise NoVerdict("\n".join((
            f"{LIST.name} has to say of each driver that leaves its model where it does. Think which step "
            "of the model it can't follow, and which field of the state differs first, and write that: "
            "`diverges at State::STEP in FIELD`, or `refused_enabled at State::STEP`. If it is another one, "
            "the job says which:", *silent)))
    return {driver: time for driver, _, time in drivers}


def this_job():
    """The CI job that this runs in, if the list has it."""
    job = os.environ.get("GITHUB_JOB")
    return job if job in sections(LIST.read_text()) else None


def expected(*kinds, job=None):
    """The lines of these kinds, of one job or of all."""
    lines = [line for name, listed in sections(LIST.read_text()).items() if job in (None, name)
             for line in listed.items()]
    return {campaign: ended for campaign, ended in lines if campaign.split()[0] in kinds}


def difference(ended, wanted):
    """What a campaign's end and its line do not have in common."""
    if UNLIKE_SPEC in ended:
        return f"`{ended}`, not `{wanted}`"
    (ended, *has), (wanted, *needs) = ended.split("\n"), wanted.split("\n")
    said = [f"`{ended}`, not `{wanted}`"] if ended != wanted else []
    lacks, is_new = [more for more in needs if more not in has], [more for more in has if more not in needs]
    said += [f"its line has `{more}`, and the run has not" for more in together(lacks)]
    said += [f"the run has `{more}`, and its line has not" for more in together(is_new)]
    return "; ".join(said)


def compare(job, wanted, results, broken=()):
    """Prints what ran, and then what is wrong. Returns the exit code."""
    ran, late, other, missing = set(), [], [], [f"NO VERDICT  {why}" for why in broken]
    unlisted = []
    table = {"Holds": [], "Refused, as it must be": [], "Known limits": []}
    for campaign, ended, details in results:
        if campaign in ran:
            missing.append(f"RAN TWICE   {campaign}")
        elif ended.startswith("error"):
            missing.append(f"NO VERDICT  {campaign}: {ended}")
        elif campaign not in wanted and UNLIKE_SPEC in ended:
            missing.append(f"NO LINE     {campaign}: `{ended}`")
        elif campaign not in wanted:
            unlisted.append(as_listed(campaign, ended, WORKS if campaign.startswith("driver ") else None))
        elif ended != wanted[campaign]:
            other.append(f"WRONG END   {campaign}: {difference(ended, wanted[campaign])}")
        else:
            good = campaign.startswith(("theorem ", "proof ", "refinement ", "tool ")) or re.match(
                r"ok|matches|passed|proved|\d", ended)
            group = "Known limits" if "known_limit_" in campaign else (
                "Holds" if good else "Refused, as it must be")
            ended, *more = ended.split("\n")
            table[group].append("\n        ".join(
                [f"  {campaign}  {ended}" + (f"  ({details})" if details else ""), *more]))
            found = campaign.startswith("driver ") and re.search(r", run (\d+) of (\d+)\b", details)
            if found and is_late(int(found[1]), int(found[2])):
                late.append(f"  {campaign}  {found[0][2:]}")
        ran.add(campaign)
    left = [name for name in wanted if name not in ran]
    only = " ".join(sorted(only_for()))
    if not only:
        missing += [f"DID NOT RUN {name}, which must end with `{wanted[name].partition(chr(10))[0]}`" for name in left]
    for group, lines in table.items():
        if lines:
            print(f"{group}: {len(lines)}", *lines, sep="\n")
    if late:
        print(f"Refused only late: {len(late)}. More than a tenth of the runs is luck, which any change of a model",
              "can end. A path of its own makes it sure. This is only a report, and nothing fails for it.",
              *late, sep="\n")
    if unlisted:
        missing.append("NO LINE     If it ended as it should, add each of these to "
                       f"docs/dev/rust-rewrite/spec/{LIST.name}, under [{job}]"
                       + (f", with `{WAITS}` instead if it uses less than half a processor:"
                          if any(line.startswith("driver ") for line in unlisted) else ":"))
        missing += unlisted
    wrong = [*other, *missing]
    all_well = (f"The {len(ran)} that ran for {only} ended as {LIST.name} says. This is no verdict about {job}: "
                f"{len(left)} of its lines did not run." if only else
                f"All {len(ran)} ran, and ended as {LIST.name} says.")
    print(*(wrong or [all_well]), sep="\n")
    return 2 if missing else 1 if other else 0


def no_longer_expected():
    """Shows on the pull request which lines it takes out of the list, or changes."""
    base = subprocess.run(["git", "show", f"HEAD^1:./{LIST.name}"], cwd=SPEC,
                          capture_output=True, text=True)
    if base.returncode != 0:
        print(f"The base revision has no {LIST.name}, or is not here to compare with.")
        return
    # A line that moved to another job is still expected.
    now = {}
    for lines in sections(LIST.read_text()).values():
        for campaign, ended in lines.items():
            now.setdefault(campaign, []).extend(ended.split("\n"))
    for job, lines in sections(base.stdout).items():
        for campaign, ended in lines.items():
            if gone := [part for part in ended.split("\n") if part not in now.get(campaign, ())]:
                print(f"::warning::{job} no longer expects: {campaign}  {'; '.join(gone)}")


# The commands.


def collect(campaigns):
    """The results so far, and why there are no more."""
    results = []
    try:
        for result in campaigns:
            results.append(result)
    except NoVerdict as error:
        return results, [str(error)]
    except (ValueError, KeyError) as error:
        return results, [f"a report could not be read: {error!r}"]
    return results, []


def absent(job):
    """The tools that the lines of the job need, and that are not here."""
    kinds = {line.split()[0] for line in sections(LIST.read_text()).get(job, ())}
    needed = {tool: kind for kind in sorted(kinds) for tool in TOOLS.get(kind, ())}
    return [f"{tool} is missing, which the `{kind}` lines of {job} need"
            for tool, kind in sorted(needed.items()) if not shutil.which(tool)]


def start(directory):
    if missing := absent(os.environ.get("GITHUB_JOB")):
        print(*missing, sep="\n", file=sys.stderr)
        sys.exit(2)
    if expected("driver", job=os.environ.get("GITHUB_JOB")):
        try:  # Now, and not when all is built.
            time_of_drivers()
        except NoVerdict as error:
            print(error, file=sys.stderr)
            sys.exit(2)
    directory = Path(directory).resolve()
    if directory.exists():
        sys.exit(f"{directory} exists: it may hold the results of another run")
    directory.mkdir(parents=True)
    print(f"CAMPAIGNS={directory}")
    print(f"SPOCK_TRACE_DIR={directory / 'traces'}")
    # Cargo and Go start every test binary through this.
    print(f"CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER={SPEC / 'ran.sh'}")
    # With what the workflow says, such as the time that a test may take.
    print(" ".join([f"GOFLAGS=-exec={SPEC / 'ran.sh'}", *os.environ.get("GOFLAGS", "").split()]))


def ignored(workspace=WORKSPACE):
    """`test BINARY::TEST` for each ignored test, with the names that ran.sh keeps."""
    # Cargo itself says what it compiles.
    built = run("cargo", "test", "--workspace", "--lib", "--bins", "--tests", "--no-run",
                "--message-format=json", cwd=workspace, minutes=None)
    binaries = [message["executable"] for message in map(json.loads, built.splitlines())
                if message.get("executable") and message["profile"]["test"]]
    if not binaries:
        raise NoVerdict("cargo built no test")
    for binary in sorted(binaries):
        # A driver has a main of its own. Without spock it says so, and lists nothing.
        name = re.sub(r"-[0-9a-f]{16}$", "", Path(binary).name)
        printed = subprocess.run([binary, "--ignored", "--list"], stdout=subprocess.PIPE, text=True,
                                 stdin=subprocess.DEVNULL, cwd=workspace, check=True).stdout
        for test in re.findall(r"^(\S+): test$", printed, re.M):
            yield f"test {name}::{test}"


def everywhere(directory, skipped=()):
    """Prints the ignored tests that no job ran. Returns the exit code."""
    lists = list(directory.glob("*/ignored.txt"))
    if len(lists) != 1 or not (wanted := lists[0].read_text().splitlines()):
        print(f"NO VERDICT  {len(lists)} lists of ignored tests, or an empty one, in {directory}")
        return 2
    for name in skipped:
        tests = [test for test in wanted if test.startswith(f"test {name}::")]
        print(f"SKIPPED     {name}: {len(tests)} tests, as nothing that they test has changed")
        if not tests:
            print(f"NO VERDICT  no ignored test is in {name}")
            return 2
        wanted = [test for test in wanted if test not in tests]
    twice = sorted({test for test in wanted if wanted.count(test) > 1})
    ended = {}
    for file in sorted(set(directory.glob("*/*.txt")) - set(lists)):
        for test, end, _ in from_test_binary(file.stem, file.read_text()):
            ended.setdefault(test, set()).add(end)
    never = [test for test in wanted if "ok" not in ended.get(test, ())]
    for test in twice:
        print(f"TWO TESTS   {test}: rename one, or nobody can tell which one ran")
    for test in never:
        print(f"RAN NOWHERE {test}: no job of rust.yml passed it. Add it to one, or take it out")
    if not twice and not never:
        print(f"Each of the {len(wanted)} ignored tests passed in a job.")
    return 2 if twice or never else 0


def of_no_job():
    """The sections of the list that no job compares with what it ran."""
    comparing = re.compile(rf"campaigns\.py ({'|'.join(['verdict', *KINDS])}( bitmagnet-[a-z-]+)*)$", re.M)
    compared = {job[1] for file in WORKFLOWS.glob("*.yml") for job in re.finditer(
        r"(?ms)^  ([a-z-]+):\n(.*?)(?=^  [a-z-]+:$|\Z)", file.read_text())
        if comparing.search(job[2])}
    return [name for name in sections(LIST.read_text()) if name not in compared]


def verdict(job, directory):
    wanted = sections(LIST.read_text()).get(job, {})
    results = []
    broken = [f"[{name}] in {LIST.name}: no job of this name compares its lines, so nobody misses them"
              for name in of_no_job()]
    for file in sorted(directory.glob("*.json")):
        saved = json.loads(file.read_text())
        results += saved["results"]
        broken += saved["broken"]

    def recorded():
        for file in sorted(directory.glob("ephyra/*.jsonl")):
            yield from from_ephyra(file.read_text())
        # A listed test brings in all of its module, so a new one beside it needs a line too.
        modules = {name.rpartition("::")[0] for name in wanted if name.startswith("test ")}
        for file in sorted(directory.glob("tests/*.txt")):
            for result in from_test_binary(file.stem, file.read_text()):
                if result[0].rpartition("::")[0] in modules:
                    yield result

    more, why = collect(recorded())
    selected = []
    if only := only_for():
        def requested(name):
            return name.startswith("driver ") and name.removeprefix("driver ").partition("::")[0] in only

        selected = [result for result in results if requested(result[0])]
        missing = {name for name in wanted if requested(name)} - {name for name, *_ in selected}
        broken += [f"selected {name} did not run" for name in sorted(missing)]
        passed = {file.name for file in directory.glob("passed/*") if file.is_file()}
        if not selected and not only.intersection(passed):
            broken.append(f"nothing ran for {' '.join(sorted(only))}, so ask for another job or for other names")
    print(f"{job} at {os.environ.get('GITHUB_SHA', 'this revision')}")
    code = compare(job, wanted, results + more, broken + why)
    if code == 0 and selected:
        # A manual selection can run only drivers. Keep their actual results in the upload
        # directory beside any binary reports. The ignored-test check reads only *.txt.
        output = directory / "tests"
        output.mkdir(exist_ok=True)
        with (output / "drivers.json").open("x") as file:
            json.dump(selected, file)
    return code


KINDS = {
    "models": (models, "model", "inductive"),
    "charts": (charts, "chart"),
    "traces": (traces, "trace"),
    "drivers": (drivers, "driver"),
    "theorems": (theorems, "theorem"),
    "proofs": (proofs, "proof", "refinement"),
    "harnesses": (harnesses, "harness"),
}


def main():
    end_all_with_this()
    command = sys.argv[1] if len(sys.argv) > 1 else ""
    kept = os.environ.get("CAMPAIGNS")
    if command == "start" and len(sys.argv) == 3:
        start(sys.argv[2])
    elif command == "ignored" and len(sys.argv) == 2:
        print(*ignored(), sep="\n")
    elif command == "everywhere" and len(sys.argv) >= 3:
        return everywhere(Path(sys.argv[2]), sys.argv[3:])
    elif command == "verdict" and kept:
        code = verdict(os.environ["GITHUB_JOB"], Path(kept))
        no_longer_expected()
        return code
    elif command in KINDS:
        campaigns, *kinds = KINDS[command]
        if (only := only_for()) and command != "drivers":
            print(f"Left out, because somebody has only asked for {' '.join(sorted(only))}")
            return 0
        results, broken = collect(campaigns())
        if kept:
            with open(Path(kept) / f"{command}.json", "x") as file:
                json.dump({"results": results, "broken": broken}, file)
        tools = [name for name, *_ in results if name.startswith("tool ")]
        # Only drivers are in more than one job. The other kinds run whole, wherever they do.
        job = this_job() if "driver" in kinds else None
        wanted = expected(*kinds, job=job) | {
            name: ended for name, ended in expected("tool").items() if name in tools}
        if command == "harnesses" and (parts := sys.argv[2:]):
            wanted = {name: ended for name, ended in wanted.items()
                      if name in tools or covers(parts, module_of(name))}
        job = job or next(job for job, lines in sections(LIST.read_text()).items()
                          if any(line.startswith(f"{kinds[0]} ") for line in lines))
        return compare(job, wanted, results, broken)
    else:
        sys.exit(__doc__)
    return 0


if __name__ == "__main__":
    sys.exit(main())
