#!/usr/bin/env python3
"""Runs `go test`, names each test that ran, and fails if one skipped itself that has to run.

    .github/go_tests.py go test -tags integration ./internal/queue

`go test` says `ok` for a package whose tests have all skipped themselves, as they do if they find no PostgreSQL.
That must not count as a run. Some tests only start a program that something else asks or steers. They skip
themselves in a run of their package, and are in ELSEWHERE.

Without arguments, it shows that it notices what it has to.
"""

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MODULE = "github.com/bitmagnet-io/bitmagnet/"
SPEC = "docs/dev/rust-rewrite/spec"
CRATES = "bitmagnet-rs/crates"
# The tests that may skip themselves, by package, and the file that starts each of them.
ELSEWHERE = {
    "internal/dhtcrawler": {
        "TestLimitsOracle": f"{CRATES}/bitmagnet-live-parity/tests/crawler_limits.rs",
        "TestPersistRows": f"{CRATES}/bitmagnet-dht-crawler/tests/save_pg/rows.rs",
        "TestSpockDriveTwoNames": f"{SPEC}/drive-two-names.sh",
    },
    "internal/importer": {
        "TestLiveImport": f"{CRATES}/bitmagnet-live-parity/tests/import_parity.rs",
        "TestSpockDrive": f"{SPEC}/drive-go-importer.sh",
    },
    "internal/queue": {
        "TestEnsureJobCaller": f"{CRATES}/bitmagnet-queue/tests/ensure_job/caller.rs",
    },
    "internal/queue/manager": {
        "TestQueueMutationParityCorpus": ".github/workflows/rust.yml",
    },
    "internal/queue/server": {
        "TestChangedBatchOracle": f"{CRATES}/bitmagnet-live-parity/tests/job_parity/changed_batch.rs",
        "TestChangedJobPoll": f"{CRATES}/bitmagnet-processor/tests/worker_pg/lost_replies/go.rs",
        "TestCleanupOnlyStartup": f"{CRATES}/bitmagnet-processor/tests/worker_pg/cleanup_restart.rs",
        "TestCleanupOracle": f"{CRATES}/bitmagnet-live-parity/tests/cleanup_parity.rs",
        "TestEnsureJobWorker": f"{CRATES}/bitmagnet-queue/tests/ensure_job/worker.rs",
        "TestQueueOwnerStartup": f"{CRATES}/bitmagnet-processor/tests/worker_pg/cleanup_restart/owners.rs",
        "TestSpockDrive": f"{SPEC}/drive-go-queue.sh",
        "TestSpockDriveBoth": f"{SPEC}/drive-both-workers.sh",
        "TestSpockDriveCleanup": f"{SPEC}/drive-queue-cleanup.sh",
    },
}


def judge(ended, chosen):
    """What is wrong if the tests, by (package, name), ended like this. `chosen` if only some were asked for."""
    if not ended:
        yield "no test ran"
    # A test that only starts a driver is allowed to skip, but it cannot be the
    # only evidence that the selected package ran.
    only_drivers = {package for package, _ in ended}
    for (package, test), how in sorted(ended.items()):
        may_skip = test in ELSEWHERE.get(package, {})
        if how != "skip" or not may_skip:
            only_drivers.discard(package)
        if how == "skip" and not may_skip:
            yield f"{package}: {test} skipped itself. If something else starts it, name that in ELSEWHERE"
        if how != "skip" and may_skip:
            yield f"{package}: {test} is in ELSEWHERE, and ran here"
    for package in sorted(only_drivers):
        yield f"{package}: only drivers were selected and no test ran"
    for package in sorted({package for package, _ in ended} if not chosen else ()):
        for test in ELSEWHERE.get(package, {}):
            if (package, test) not in ended:
                yield f"{package}: {test} is in ELSEWHERE, and isn't there"


def said(lines):
    """Prints what `go test -json` says, and gives how each test ended. Of a test that passed, only that."""
    ended, held = {}, {}
    for line in lines:
        try:
            event = json.loads(line)
        except ValueError:
            print(line, end="", flush=True)
            continue
        test = (event.get("Package", "").removeprefix(MODULE), event.get("Test"))
        if event["Action"] == "output":
            held.setdefault(test, []).append(event["Output"])
        elif event["Action"] in ("pass", "fail", "skip") and test[1]:
            ended[test] = event["Action"]
        if test[1] is None or test in ended:
            show(held.pop(test, []), only_the_end=ended.get(test) == "pass")
    # Those that never ended.
    for output in held.values():
        show(output)
    return ended


def show(output, only_the_end=False):
    for line in "".join(output).splitlines():
        if not line.startswith("=== ") and (not only_the_end or line.lstrip().startswith("--- ")):
            print(line, flush=True)


def is_chosen(command):
    return any(re.match(r"--?(run|skip)(=|$)", word) for word in command)


def run(command):
    if command[:2] != ["go", "test"]:
        sys.exit(f"not `go test`: {' '.join(command)}")
    with subprocess.Popen(["go", "test", "-json", *command[2:]], stdout=subprocess.PIPE, text=True) as go:
        ended = said(go.stdout)
    # After a panic, the tests behind it are missing, and Go's own answer is the one that matters.
    wrong = list(judge(ended, is_chosen(command) or go.returncode != 0))
    for line in wrong:
        print(f"::error::{line}")
    print(f"{sum(how == 'pass' for how in ended.values())} tests passed, {len(wrong)} things are wrong")
    return go.returncode or bool(wrong)


QUEUE = {("internal/queue", "TestA"): "pass", ("internal/queue", "TestEnsureJobCaller"): "skip"}
# How tests ended, whether they were chosen, and what the answer has to contain. None if nothing is wrong.
CASES = [
    ("all ran but the one of another program", QUEUE, False, None),
    ("one had no database", {**QUEUE, ("internal/queue", "TestB"): "skip"}, False, "TestB skipped itself"),
    ("a part of one had none", {**QUEUE, ("internal/queue", "TestA/b"): "skip"}, False, "TestA/b skipped itself"),
    ("it was chosen", {("internal/queue", "TestB"): "skip"}, True, "TestB skipped itself"),
    ("another package has one of that name", {**QUEUE, ("internal/a", "TestEnsureJobCaller"): "skip"}, False,
     "internal/a: TestEnsureJobCaller skipped itself"),
    ("one ran that may skip itself", {**QUEUE, ("internal/queue", "TestEnsureJobCaller"): "pass"}, False, "ran here"),
    ("one is gone, or was not built", {("internal/queue", "TestA"): "pass"}, False, "isn't there"),
    ("others were chosen", {("internal/queue", "TestA"): "pass"}, True, None),
    ("nothing ran", {}, True, "no test ran"),
    ("only the driver", {("internal/queue", "TestEnsureJobCaller"): "skip"}, True, "no test ran"),
    ("only drivers in one package", {("internal/queue", "TestEnsureJobCaller"): "skip",
                                      ("internal/a", "TestA"): "pass"}, False, "internal/queue: only drivers"),
]
COMMANDS = [
    ("go test ./a", False), ("go test -run X ./a", True), ("go test -run=X ./a", True), ("go test -race ./a", False),
]


def controls():
    for what, ended, chosen, expected in CASES:
        found = list(judge(ended, chosen))
        if expected is None and found or expected and not (len(found) == 1 and expected in found[0]):
            yield f"{what}: expected {expected or 'nothing'}, and it says {found or 'nothing'}"
    for command, chosen in COMMANDS:
        if is_chosen(command.split()) != chosen:
            yield f"`{command}` is read wrongly"
    for package, tests in ELSEWHERE.items():
        code = "".join(path.read_text() for path in (ROOT / package).glob("*_test.go"))
        for test, starter in tests.items():
            if f"func {test}(" not in code:
                yield f"{package} has no {test}"
            if not (ROOT / starter).is_file() or not re.search(rf"\b{test}\b", (ROOT / starter).read_text()):
                yield f"{starter} doesn't start {test}"


def main():
    if sys.argv[1:]:
        return run(sys.argv[1:])
    wrong = list(controls())
    print(*wrong, f"{len(CASES) + len(COMMANDS)} planted runs and commands: {len(wrong)} wrong", sep="\n")
    return bool(wrong)


if __name__ == "__main__":
    sys.exit(main())
