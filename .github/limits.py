#!/usr/bin/env python3
"""Does every job of every workflow end, whatever stands still in it, and does its log say what that was?

Without `timeout-minutes`, GitHub lets a job stand still for six hours, and it holds a machine for all that time. So
each job has a limit of its own, in minutes, with the longest successful run beside it:

    timeout-minutes: 15 # the longest took 6.4

The limit is at least twice that, and never less than 10. A job that has become slower needs both numbers anew.
Measure a run that found no cache: it compiles everything, and on a slow machine that takes half as long again. A
limit that is too short makes a good run red, which is worse than ten more minutes.

A job that its limit ends doesn't say what stood still. Whatever runs in it has to:

  cargo test    names each test that runs for more than a minute
  go test       names the tests that run, and where they are, when its own `-timeout` is over. So that has to be over
                long before the limit of the job
  campaigns.py  gives each tool a limit, and names the driver or the command

It runs without arguments, and then also shows that it notices what it has to.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SHORTEST, LONGEST_UNKNOWN = 10, 60
# So much is never too much.
ENOUGH = 20
# What `go test` takes if nothing is said.
GO_TAKES = 10
DRIVERS = "docs/dev/rust-rewrite/spec/campaigns.py"
HOW = "Give it twice what its longest run took, at least 10: `timeout-minutes: 15 # the longest took 6.4`"


def jobs_of(text):
    """(name, its lines) for each job, and (None, line) for a line that could hide one."""
    _, _, after = f"\n{text}".partition("\njobs:\n")
    name, lines = None, []
    for line in after.splitlines():
        if re.match(r"\S", line) and not line.startswith("#"):
            break
        if found := re.fullmatch(r"  ([\w-]+):", line):
            if name:
                yield name, "\n".join(lines)
            name, lines = found[1], []
        elif line.strip() and not line.startswith("    ") and not line.lstrip().startswith("#"):
            yield None, line
            # What follows belongs to that one.
            if name:
                yield name, "\n".join(lines)
            name = None
        else:
            lines.append(line)
    if name:
        yield name, "\n".join(lines)


def go_takes(text, job):
    """After how many minutes each `go test` of the job ends by itself. One with `-c` only compiles."""
    flags = [re.search(r"(?m)^ +GOFLAGS:.*-timeout=(\d+)m\b", part) for part in (job, text.partition("\njobs:\n")[0])]
    otherwise = next((int(found[1]) for found in flags if found), GO_TAKES)
    code = re.sub(r"(?m)^ *#.*$", "", job)
    for command in re.findall(r"\bgo test\b((?:(?!\bgo test\b| && |;)(?:\\\n|[^\n]))*)", code):
        if not re.search(r"(?:^| )-c\b", command):
            own = re.search(r"-timeout[ =](\d+)m\b", command)
            yield int(own[1]) if own else otherwise


def driver_takes():
    return int(re.search(r"(?m)^DRIVER_MINUTES = (\d+)$", (ROOT / DRIVERS).read_text())[1])


def judge_job(text, job, files, driver):
    if called := re.search(r"(?m)^    uses: *(.*)$", job):
        # GitHub allows no limit here. The jobs of a workflow in this folder have their own.
        if called[1].removeprefix("./.github/workflows/") not in files:
            yield f"calls {called[1]}, and nobody knows whether the jobs there have limits"
        return
    limits = re.findall(r"(?m)^    timeout-minutes:(.*)$", job)
    if len(limits) != 1:
        yield f"has {'more than one limit' if limits else 'no limit'}. {HOW}"
        return
    if not (said := re.fullmatch(r" (\d+) # (?:the longest took (\d+(?:\.\d+)?)|not measured)", limits[0])):
        yield f"has the limit `{limits[0].strip()}`, and not a number with what was measured. {HOW}"
        return
    limit, longest = int(said[1]), float(said[2] or 0)
    if limit < max(SHORTEST, 2 * longest):
        yield f"has only {limit} minutes. {HOW}"
    if limit > (max(ENOUGH, 3 * longest) if said[2] else LONGEST_UNKNOWN):
        yield f"has {limit} minutes, which is too much. {HOW}"
    if "campaigns.py drivers" in job and 2 * driver > limit:
        yield (f"has {limit} minutes, and campaigns.py gives each driver {driver}, see DRIVER_MINUTES there. "
               "More than half of the limit is too much, because nobody may hear which driver stood still")
    if late := [minutes for minutes in go_takes(text, job) if 2 * minutes > limit]:
        yield (f"has {limit} minutes, and a `go test` in it ends only after {max(late)}. Then nobody hears which test "
               "stood still. Half of the limit is right, as `GOFLAGS: -timeout=5m` in the `env` of the workflow")


def judge(files, driver):
    """What is wrong with these workflows, {name: text}, if a driver gets this many minutes."""
    for name, text in sorted(files.items()):
        jobs = list(jobs_of(text))
        if not jobs:
            yield f"{name}: I see no job in it"
        for job, lines in jobs:
            if job is None:
                yield f"{name}: I can't read `{lines.strip()}`. Is it a job? Each has a line of its own with its name"
            else:
                yield from (f"{name}, {job}: {wrong}" for wrong in judge_job(text, lines, files, driver))


def here():
    return {path.name: path.read_text() for path in (ROOT / ".github/workflows").glob("*.y*ml")}


def judge_tasks(text):
    """`task test` runs in a job too, and doesn't get its GOFLAGS."""
    for command in re.findall(r"\bgo test\b.*", text):
        if "-timeout" not in command:
            yield f"Taskfile.yml: `{command}` needs a `-timeout`"


LIMIT = "    timeout-minutes: 15 # the longest took 6.4\n"
JOB = f"    runs-on: ubuntu-latest\n{LIMIT}    steps:\n      - run: make\n"
GO = JOB.replace("make", "go test ./...")
DRIVEN = JOB.replace("make", "campaigns.py drivers")
FLAGS = "env:\n  GOFLAGS: -timeout=5m\n"


def workflow(job, name="  one:\n", before="", after=""):
    return {"a.yml": f"on: push\n{before}\njobs:\n  first:\n{JOB}\n{name}{job}{after}"}


# What a workflow says, and what the answer has to contain. None if nothing is wrong.
CASES = [
    ("a job with a limit", workflow(JOB), None),
    ("a job without one", workflow(JOB.replace(LIMIT, "")), "one: has no limit"),
    ("only a step has one", workflow(
        JOB.replace(LIMIT, "") + "        timeout-minutes: 5\n"),
     "one: has no limit"),
    ("it is a comment", workflow(JOB.replace("    timeout", "    # timeout")), "one: has no limit"),
    ("the last job has none", workflow(JOB, after="  last:\n    runs-on: ubuntu-latest\n"), "last: has no limit"),
    ("two limits", workflow(JOB + "    timeout-minutes: 360 # not measured\n"), "one: has more than one limit"),
    ("a matrix with a limit", workflow("    strategy:\n      matrix:\n        n: [1, 2]\n" + JOB), None),
    ("a matrix without one", workflow(
        "    strategy:\n      matrix:\n        n: [1, 2]\n    runs-on: ubuntu-latest\n"), "one: has no limit"),
    ("a limit from the matrix", workflow(JOB.replace("15 #", "${{ matrix.minutes }} #")), "and not a number"),
    ("nothing is measured", workflow(JOB.replace(" # the longest took 6.4", "")), "and not a number"),
    ("it says so", workflow(JOB.replace("the longest took 6.4", "not measured")), None),
    ("not measured, and too much", workflow(JOB.replace("15 # the longest took 6.4", "90 # not measured")), "too much"),
    ("shorter than 10", workflow(JOB.replace("15 # the longest took 6.4", "5 # the longest took 0.2")), "only 5"),
    ("short, and with 20", workflow(JOB.replace("15 # the longest took 6.4", "20 # the longest took 0.2")), None),
    ("short, and with more", workflow(JOB.replace("15 # the longest took 6.4", "25 # the longest took 0.2")), "too much"),
    ("just below twice the longest", workflow(JOB.replace("6.4", "7.6")), "only 15 minutes"),
    ("exactly 10", workflow(JOB.replace("15 # the longest took 6.4", "10 # the longest took 0.2")), None),
    ("far too much", workflow(JOB.replace("15 #", "360 #")), "360 minutes, which is too much"),
    ("a workflow of ours is called", workflow("    uses: ./.github/workflows/a.yml\n"), None),
    ("one that isn't there", workflow("    uses: ./.github/workflows/b.yml\n"), "nobody knows"),
    ("one from elsewhere", workflow("    uses: some/where/.github/workflows/a.yml@v1\n"), "nobody knows"),
    ("a job in one line", workflow("", name="  one: { runs-on: ubuntu-latest }\n"), "I can't read `one: {"),
    ("a job with a quoted name", workflow(JOB, name='  "one":\n'), 'I can\'t read `"one":`'),
    ("a job that has another indentation", workflow("      runs-on: x\n", name="   one:\n"), "I can't read `one:`"),
    ("no job at all", {"a.yml": "on: push\njobs: {}\n"}, "I see no job"),
    ("a key after the jobs", workflow(JOB, after="permissions:\n  contents: read\n"), None),
    ("a comment between the jobs", workflow(JOB, before="# x\n", after="\n  # And now?\n# Nothing.\n"), None),
    ("Go ends in time", workflow(GO, before=FLAGS), None),
    ("Go ends in time, by its job", workflow("    env:\n      GOFLAGS: -timeout=5m\n" + GO), None),
    ("Go ends in time, by its command", workflow(GO.replace("go test", "go test -timeout 7m")), None),
    ("Go ends with the job", workflow(GO), "ends only after 10"),
    ("Go ends too late in spite of the flags", workflow(GO.replace("go test", "go test -timeout=9m"), before=FLAGS),
     "ends only after 9"),
    ("one of two commands does", workflow(
        GO.replace("go test ./...", "go test -timeout=5m ./a && go test ./b")), "ends only after 10"),
    ("Go only compiles", workflow(GO.replace("./...", "-c ./a")), None),
    ("a driver ends in time", workflow(DRIVEN.replace("15 # the longest took 6.4", "20 # the longest took 9")), None),
    ("a driver ends with the job", workflow(DRIVEN), "gives each driver 10"),
    ("Go in a comment", workflow(JOB + "      # go test ./...\n"), None),
]


def controls(files):
    for what, planted, expected in CASES:
        found = list(judge(planted, driver=10))
        if expected is None and found or expected and not (len(found) == 1 and expected in found[0]):
            yield f"{what}: expected {expected or 'nothing'}, and it says {found or 'nothing'}"
    if not list(judge_tasks("      - go test ./...\n")) or list(judge_tasks("      - go test -timeout 5m ./...\n")):
        yield "it doesn't see whether a `go test` in Taskfile.yml has a limit"
    # Each job that we have, without its limit.
    for name, text in files.items():
        for job, lines in jobs_of(text):
            without = re.sub(r"(?m)^    timeout-minutes:.*\n", "", lines)
            found = judge({**files, name: text.replace(lines, without)}, driver_takes())
            if without != lines and not any(wrong.startswith(f"{name}, {job}: has no limit") for wrong in found):
                yield f"{name}, {job}: nobody notices if its limit is gone"


def main():
    files = here()
    wrong = [*judge(files, driver_takes()), *judge_tasks((ROOT / "Taskfile.yml").read_text())]
    # They need workflows with nothing wrong.
    missed = [] if wrong else list(controls(files))
    print(*wrong, *missed, sep="\n", end="\n" if wrong or missed else "")
    count = sum(1 for text in files.values() for _ in jobs_of(text))
    print(f"{count} jobs in {len(files)} workflows, and {len(CASES)} planted ones: {len(wrong) + len(missed)} wrong")
    return 1 if wrong or missed else 0


if __name__ == "__main__":
    sys.exit(main())
