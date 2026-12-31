"""Does verified.py say no where it has to, and for the right reason? `verified.py controls` runs this."""

import json
import py_compile
import re
import tempfile
from contextlib import redirect_stdout
from fnmatch import fnmatchcase
from io import BytesIO, StringIO
from pathlib import Path
from subprocess import CalledProcessError
from unittest.mock import patch
from zipfile import ZipFile

import verified
from by_hand import asked, by_hand as jobs_by_hand, chosen, condition
from changed import ALL as IMAGES
from verified import WORKFLOWS, git, judge, judge_head, judge_line, names, needed_by, replaced, triggers

COMMIT, OTHER = "a" * 40, "b" * 40
CHECKS, RUST = WORKFLOWS + "checks.yml", WORKFLOWS + "rust.yml"
PUBLISH = "publish digest-authoritative GraphQL API image"


class World:
    """What GitHub says about a commit with two workflows. Everything is as it should be."""

    def __init__(self, event="pull_request"):
        self.event, self.commit, self.since = event, COMMIT, OTHER
        self.runs, self.checks, self.records, self.verified = [], [], {}, set()
        self.run(1, CHECKS, {"which checks have to run": "success", "lint": "success", "test": "skipped"})
        self.run(2, RUST, {"clippy": "success", "test": "success",
                           PUBLISH: "skipped" if event == "pull_request" else "success"})
        self.records[self.check("which checks have to run")["id"]] = [{"jobs": ["test"], "since": OTHER}]
        self.verified.add(OTHER)
        self.lists_are_wrong, self.compared = [], 0

    def compare(self, run, checks):
        self.compared += 1
        return self.lists_are_wrong

    def run(self, number, path, jobs, **more):
        self.runs.append({"id": number, "check_suite_id": number, "path": path, "event": self.event,
                          "head_sha": COMMIT, "status": "completed", "conclusion": "success",
                          "created_at": "2027-01-01T00:00:00Z", **more})
        for name, conclusion in jobs.items():
            self.checks.append({"id": 100 * number + len(self.checks), "name": name, "status": "completed",
                                "conclusion": conclusion, "check_suite": {"id": number}})

    def check(self, name, suite=None):
        return next(check for check in self.checks
                    if check["name"] == name and suite in (None, check["check_suite"]["id"]))

    def wrong(self):
        return [f"{kind}: {text}" for kind, text in judge(
            self.commit, self.event, {CHECKS, RUST}, self.runs, self.checks,
            lambda check: self.records.get(check, []), self.verified.__contains__, self.compare)]


def no_workflow(world):
    world.runs.pop()
    world.checks = [check for check in world.checks if check["check_suite"]["id"] == 1]


def cancelled(world):
    world.runs[1]["conclusion"] = world.check("clippy")["conclusion"] = "cancelled"


def at_its_limit(world):
    world.runs[1]["conclusion"] = world.check("clippy")["conclusion"] = "timed_out"


def at_its_limit_and_others_run(world):
    still_runs(world)
    world.check("test", 2)["conclusion"] = "timed_out"


def cancelled_before_a_job(world):
    world.runs[1]["conclusion"] = "cancelled"
    world.checks = [check for check in world.checks if check["check_suite"]["id"] == 1]


def failed_before_a_job(world):
    cancelled_before_a_job(world)
    world.runs[1]["conclusion"] = "startup_failure"


def failed(world):
    world.runs[1]["conclusion"] = world.check("clippy")["conclusion"] = "failure"


def red_stops_others(world, first, others):
    """The clippy job stops the others when it is red. GitHub may show the job itself as cancelled, too."""
    world.runs[1]["conclusion"] = "failure" if others == "skipped" else "cancelled"
    world.check("clippy")["conclusion"] = first
    world.check("test", 2)["conclusion"] = others


def red_and_others_skipped(world):
    red_stops_others(world, "failure", "skipped")


def red_and_others_cancelled(world):
    red_stops_others(world, "failure", "cancelled")


def red_stops_itself_too(world):
    red_stops_others(world, "cancelled", "cancelled")


def still_runs(world):
    world.runs[1].update(status="in_progress", conclusion=None)
    world.check("clippy").update(status="queued", conclusion=None)


def no_reason(world):
    world.records[world.check("which checks have to run")["id"]][0]["jobs"] = []


def no_notice(world):
    world.records.clear()


def no_notice_yet(world):
    no_notice(world)
    world.runs[0]["created_at"] = "2026-12-25T12:00:00Z"


def nothing_left_out(world):
    base_not_verified(world)
    world.check("test")["conclusion"] = "success"
    world.records[world.check("which checks have to run")["id"]] = [{"jobs": [], "since": None}]


def one_run_left_out(world):
    """No job of its own shows that."""
    nothing_left_out(world)
    world.records[world.check("which checks have to run")["id"]] = [{"jobs": [], "without": ["a"], "since": OTHER}]


def another_reason(world):
    world.records[world.check("which checks have to run")["id"]][0]["jobs"] = ["generated"]


def reason_of_a_failure(world):
    world.runs[0]["conclusion"] = world.check("which checks have to run")["conclusion"] = "failure"


def reason_of_another_job(world):
    """Only a job that asks changed.py can give a reason."""
    world.records = {world.check("lint")["id"]: [{"jobs": ["test"], "since": OTHER}]}


def reason_of_another_workflow(world):
    world.check("test", 2)["conclusion"] = "skipped"


def another_commit(world):
    for run in world.runs:
        run["head_sha"] = OTHER


def cancelled_later(world):
    world.run(3, RUST, {"clippy": "cancelled"}, conclusion="cancelled")


def green_later(world):
    cancelled(world)
    world.run(3, RUST, {"clippy": "success"})


def by_hand(world):
    world.run(3, WORKFLOWS + "planted-bugs.yml", {"planted": "failure"}, conclusion="failure",
              event="workflow_dispatch")


def by_hand_only(world):
    world.runs[1]["event"] = "workflow_dispatch"


def compiled_by_hand(world):
    """With the names that the needed jobs have, and the newest of all runs."""
    world.run(3, WORKFLOWS + "compile.yml", {"clippy": "success", "test": "success"}, event="workflow_dispatch")


def only_compiled_by_hand(world):
    no_workflow(world)
    compiled_by_hand(world)


def cancelled_and_compiled_by_hand(world):
    cancelled(world)
    compiled_by_hand(world)


def findings(world):
    world.checks.append({"id": 9, "name": "CodeQL", "status": "completed", "conclusion": "failure",
                         "check_suite": {"id": 9}})


def nothing_to_find(world):
    findings(world)
    world.checks[-1]["conclusion"] = "neutral"


def still_looks(world):
    findings(world)
    world.checks[-1].update(status="in_progress", conclusion=None)


def publish_skipped(world):
    world.check(PUBLISH)["conclusion"] = "skipped"


def publish_waits(world):
    world.runs[1].update(status="queued", conclusion=None)
    world.check(PUBLISH).update(status="queued", conclusion=None)


def publish_fails(world):
    world.runs[1]["conclusion"] = world.check(PUBLISH)["conclusion"] = "failure"


def publish_cancelled(world):
    world.runs[1]["conclusion"] = world.check(PUBLISH)["conclusion"] = "cancelled"


def publish_not_there_yet(world):
    publish_waits(world)
    world.checks.remove(world.check(PUBLISH))


def also_a_check_waits(world):
    publish_waits(world)
    world.check("clippy").update(status="queued", conclusion=None)


def also_a_check_fails(world):
    publish_waits(world)
    world.check("clippy")["conclusion"] = "failure"


def also_a_check_is_skipped(world):
    publish_waits(world)
    world.check("test", 2)["conclusion"] = "skipped"


def a_check_is_not_there_yet(world):
    publish_waits(world)
    world.checks.remove(world.check("test", 2))


def renamed(world):
    """A check that has failed is called what the job is called that publishes, and that is gone."""
    publish_not_there_yet(world)
    world.runs[1].update(status="completed", conclusion="failure")
    world.check("test", 2).update(name=PUBLISH, conclusion="failure")


def renamed_beside_it(world):
    publish_waits(world)
    world.check("test", 2)["name"] = PUBLISH


def renamed_and_replaced(world):
    """A new check takes the place of the one that is hidden."""
    renamed_beside_it(world)
    world.checks.append({**world.check("clippy"), "name": "test"})


def on_no_list(world):
    publish_waits(world)
    world.checks.append({**world.check("clippy"), "name": "new"})


def on_no_list_and_fails(world):
    on_no_list(world)
    world.check("new")["conclusion"] = "failure"


def in_another_workflow(world):
    world.runs[0].update(status="queued", conclusion=None)
    world.check("lint").update(name=PUBLISH, status="queued", conclusion=None)


def compared_by_a_job(world):
    """As in older pull requests."""
    world.checks.append({**world.check("clippy"), "name": verified.COMPARED})


def that_job_waits(world):
    compared_by_a_job(world)
    world.checks[-1].update(status="queued", conclusion=None)
    world.runs[1].update(status="queued", conclusion=None)


def that_job_waits_and_a_check(world):
    that_job_waits(world)
    world.check("clippy").update(status="queued", conclusion=None)


def that_job_and_publishing_wait(world):
    that_job_waits(world)
    world.check(PUBLISH).update(status="queued", conclusion=None)


def that_job_fails(world):
    compared_by_a_job(world)
    world.runs[1]["conclusion"] = world.checks[-1]["conclusion"] = "failure"


def a_test_ran_nowhere(world):
    world.lists_are_wrong = [("failed", "a test ran nowhere")]


def a_test_ran_nowhere_and_that_job_waits(world):
    a_test_ran_nowhere(world)
    that_job_waits(world)


def a_test_ran_nowhere_and_a_check_fails(world):
    a_test_ran_nowhere(world)
    failed(world)


def base_not_verified(world):
    world.verified.clear()


NOBODY = "missing: checks.yml, test: skipped, and nobody says why"
SILENT = "missing: checks.yml, which checks have to run: does not say what it leaves out"
ONE_WAITS = "waiting: rust.yml is queued, with 1 unfinished jobs"
NOT_SINCE = "missing: checks.yml leaves out what has not changed since bbbbbbbbb, and that is not verified"
# What is changed, for a pull request or a push, and all that has to be said about it.
FAULTS = [
    (None, "pull_request", []),
    (None, "push", []),
    (no_workflow, "pull_request", ["absent: rust.yml has not run"]),
    (cancelled, "pull_request", ["missing: rust.yml, clippy: cancelled"]),
    (at_its_limit, "pull_request", ["failed: rust.yml, clippy: ended by its time limit"]),
    (at_its_limit, "push", ["failed: rust.yml, clippy: ended by its time limit"]),
    (at_its_limit_and_others_run, "pull_request", [
        "waiting: rust.yml is in_progress, with 1 unfinished jobs", "failed: rust.yml, test: ended by its time limit"]),
    (cancelled_before_a_job, "push", ["missing: rust.yml has no jobs"]),
    (failed_before_a_job, "push", ["failed: rust.yml: startup_failure", "missing: rust.yml has no jobs"]),
    (failed, "pull_request", ["failed: rust.yml, clippy: failure"]),
    (red_and_others_skipped, "pull_request", [
        "failed: rust.yml, clippy: failure", "missing: rust.yml, test: skipped, and nobody says why"]),
    (red_and_others_cancelled, "pull_request", [
        "failed: rust.yml, clippy: failure", "missing: rust.yml, test: cancelled"]),
    (red_stops_itself_too, "pull_request", [
        "missing: rust.yml, clippy: cancelled", "missing: rust.yml, test: cancelled"]),
    (still_runs, "pull_request", ["waiting: rust.yml is in_progress, with 1 unfinished jobs"]),
    (no_reason, "pull_request", [NOBODY]),
    (another_reason, "pull_request", [NOBODY]),
    (reason_of_a_failure, "pull_request", ["failed: checks.yml, which checks have to run: failure", NOBODY]),
    (reason_of_another_job, "pull_request", [SILENT, NOBODY]),
    (no_notice, "pull_request", [SILENT, NOBODY]),
    (no_notice_yet, "pull_request", []),
    (no_notice_yet, "push", [SILENT, NOBODY]),
    (nothing_left_out, "push", []),
    (one_run_left_out, "pull_request", []),
    (one_run_left_out, "push", [NOT_SINCE]),
    (reason_of_another_workflow, "pull_request", ["missing: rust.yml, test: skipped, and nobody says why"]),
    (another_commit, "pull_request", ["absent: checks.yml has not run", "absent: rust.yml has not run"]),
    (cancelled_later, "pull_request", ["missing: rust.yml, clippy: cancelled"]),
    (green_later, "pull_request", []),
    (by_hand, "push", []),
    (by_hand_only, "push", ["absent: rust.yml has not run"]),
    (only_compiled_by_hand, "pull_request", ["absent: rust.yml has not run"]),
    (only_compiled_by_hand, "push", ["absent: rust.yml has not run"]),
    (cancelled_and_compiled_by_hand, "pull_request", ["missing: rust.yml, clippy: cancelled"]),
    (findings, "pull_request", ["failed: CodeQL: failure"]),
    (nothing_to_find, "pull_request", []),
    (still_looks, "pull_request", ["waiting: CodeQL is in_progress"]),
    (publish_skipped, "push", []),
    (publish_waits, "push", []),
    (publish_waits, "pull_request", [ONE_WAITS]),
    (publish_fails, "push", []),
    (publish_fails, "pull_request", [f"failed: rust.yml, {PUBLISH}: failure"]),
    (publish_cancelled, "push", []),
    (publish_not_there_yet, "push", []),
    (also_a_check_waits, "push", ["waiting: rust.yml is queued, with 2 unfinished jobs"]),
    (also_a_check_fails, "push", ["failed: rust.yml, clippy: failure"]),
    (also_a_check_is_skipped, "push", ["missing: rust.yml, test: skipped, and nobody says why"]),
    (a_check_is_not_there_yet, "push", [ONE_WAITS]),
    (renamed, "push", [f"failed: rust.yml, {PUBLISH}: failure"]),
    (renamed_beside_it, "push", [ONE_WAITS]),
    (renamed_and_replaced, "push", [ONE_WAITS]),
    (on_no_list, "push", [ONE_WAITS]),
    (on_no_list_and_fails, "push", [ONE_WAITS, "failed: rust.yml, new: failure"]),
    (in_another_workflow, "push", ["waiting: checks.yml is queued, with 1 unfinished jobs"]),
    (compared_by_a_job, "pull_request", []),
    (that_job_waits, "pull_request", []),
    (that_job_waits, "push", []),
    (that_job_waits_and_a_check, "pull_request", ["waiting: rust.yml is queued, with 2 unfinished jobs"]),
    (that_job_and_publishing_wait, "push", []),
    (that_job_fails, "pull_request", []),
    (a_test_ran_nowhere, "pull_request", ["failed: a test ran nowhere"]),
    (a_test_ran_nowhere, "push", ["failed: a test ran nowhere"]),
    (a_test_ran_nowhere_and_that_job_waits, "pull_request", ["failed: a test ran nowhere"]),
    # The lists may not even be there.
    (a_test_ran_nowhere_and_a_check_fails, "pull_request", ["failed: rust.yml, clippy: failure"]),
    # A pull request is compared with the main line as it is, and the complete run after the merge judges that.
    (base_not_verified, "pull_request", []),
    (base_not_verified, "push", [NOT_SINCE]),
]


def control_judge():
    lists, verified.COUNTS = verified.COUNTS, {"rust.yml": {"clippy", "test"}}
    yield from control_faults()
    yield from control_started_by_hand()
    verified.COUNTS = lists
    # The jobs of a matrix, of which each has its own name.
    run = {"status": "queued", "conclusion": None}
    for expected, jobs in ((True, ["Build Docker images (linux/amd64)", "Build Docker images (linux/arm64)"]),
                           (False, []), (False, ["Build Docker images (linux/amd64)", "Build Docker image"])):
        checks = [{"name": name, "status": "completed", "conclusion": "success"}
                  for name in ("Build distribution binaries", *jobs)]
        jobs = verified.spare("ghcr.yml", "push")
        if (verified.without(jobs, "ghcr.yml", "push", run, checks)[0]["status"] == "completed") != expected:
            yield f"only the images {jobs} are there: expected {expected}"
    # Multiple publish legs (or a matrix publish job) may wait or fail on a push, and skip on a PR.
    saved = verified.COUNTS, verified.PUBLISHES, verified.ELSEWHERE
    try:
        verified.COUNTS = {"rust.yml": {"clippy", "test"}}
        verified.PUBLISHES = {"rust.yml": {"publish digest-authoritative images (*)"}}
        verified.ELSEWHERE = {"publish digest-authoritative images": {"pull_request"}}
        base_checks = [{"name": name, "status": "completed", "conclusion": "success"} for name in ("clippy", "test")]
        spared = verified.spare("rust.yml", "push")
        for expected, extra in (
                (True, [{"name": "publish digest-authoritative images (graphql)", "status": "queued", "conclusion": None},
                        {"name": "publish digest-authoritative images (dht-crawler)", "status": "completed", "conclusion": "failure"}]),
                (True, [{"name": "publish digest-authoritative images", "status": "completed", "conclusion": "skipped"}]),
                (False, [{"name": "publish digest-authoritative images (graphql)", "status": "queued", "conclusion": None},
                         {"name": "publish digest-authoritative images (graphql)", "status": "completed", "conclusion": "failure"}]),
                (False, [{"name": "publish digest-authoritative images (graphql)", "status": "queued", "conclusion": None},
                         {"name": "unexpected", "status": "completed", "conclusion": "success"}])):
            got = verified.without(spared, "rust.yml", "push", run, base_checks + extra)[0]["status"] == "completed"
            if got != expected:
                yield f"matrix publish checks {extra}: expected {expected}"
        if not verified.may_skip({"name": "publish digest-authoritative images", "conclusion": "skipped"}, "pull_request"):
            yield "skipped matrix publish job was rejected on pull_request"
        if verified.may_skip({"name": "publish digest-authoritative images", "conclusion": "skipped"}, "push"):
            yield "skipped matrix publish job was allowed on push by ELSEWHERE"
    finally:
        verified.COUNTS, verified.PUBLISHES, verified.ELSEWHERE = saved


def control_started_by_hand():
    """A run that somebody has started changes no answer, whatever it says and whatever its file is. by-hand.yml runs
    the jobs of rust.yml, so its lists of tests and its names of jobs look like those that count."""
    for fault, event, _ in FAULTS:
        for path in (RUST, WORKFLOWS + "by-hand.yml"):
            for end in ("success", "failure", "cancelled", None):
                for inside in ("", "by hand / "):
                    world = World(event)
                    if fault:
                        fault(world)
                    before, compared = world.wrong(), world.compared
                    world.run(900, path, {inside + job: end for job in ("clippy", "test", PUBLISH)}, conclusion=end,
                              event="workflow_dispatch", status="completed" if end else "in_progress")
                    world.records[world.check(f"{inside}clippy", 900)["id"]] = [{"jobs": ["test"], "since": OTHER}]
                    if (after := world.wrong()) != before or world.compared != 2 * compared:
                        yield (f"{fault and fault.__name__}, {event}, and {path} by hand ends with {end}: "
                               f"expected {before}, found {after}")


def control_faults():
    for fault, event, expected in FAULTS:
        world = World(event)
        if fault:
            fault(world)
        if sorted(found := world.wrong()) != sorted(expected):
            yield f"{fault and fault.__name__}, {event}: expected {expected}, found {found}"
        if world.compared != (not [text for text in found if "rust.yml" in text]):
            yield f"{fault and fault.__name__}, {event}: the lists were compared {world.compared} times"


def control_lists():
    """Which lists count, and what is said about them."""
    jobs = {"test": "test", "with images": "docker-filesearch", "new": "new"}

    def check(name, hour, conclusion="success"):
        return {"name": name, "conclusion": conclusion, "execution": (name, f"T{hour}:00:00Z", f"T{hour}:30:00Z")}

    def artifact(name, hour, **more):
        return {"id": f"{name} {hour}", "name": name, "created_at": f"T{hour}:29:00Z", "expired": False, **more}

    checks = [check("test", 10), check("with images", 10), check("clippy", 10)]
    good = [artifact("ran-test", 10), artifact("ran-docker-filesearch", 10), artifact("an image", 10)]
    both = {"test": "ran-test 10", "docker-filesearch": "ran-docker-filesearch 10"}
    skipped = [checks[0], check("with images", 10, "skipped")]
    again = [check("test", 12), checks[1]]

    def missing(why="is not there, so look at why this job has uploaded none, and run it again", name="test"):
        return [("missing", f"rust.yml, {name}: the list of the tests that it has run {why}")]

    for what, checks, artifacts, expected in (
            ("all lists", checks, good, (both, [], [])),
            ("a job is left out", skipped, good[:1], ({"test": "ran-test 10"}, ["merge_memory"], [])),
            ("no list of a job", checks, good[1:], ({"docker-filesearch": both["docker-filesearch"]}, [], missing())),
            ("no list at all", checks, [], ({}, [], missing() + missing(name="with images"))),
            ("no job with a list", [check("clippy", 10)], [], ({}, [], [
                ("missing", "rust.yml: no job has a list of its tests")])),
            ("only a list of the attempt before", again, good, (
                {"docker-filesearch": both["docker-filesearch"]}, [], missing())),
            ("a list of each attempt", again, [*good, artifact("ran-test", 12)], (
                {**both, "test": "ran-test 12"}, [], [])),
            ("two lists of one attempt", checks, [*good, good[0]], (
                {"docker-filesearch": both["docker-filesearch"]}, [], missing())),
            ("an old run", checks, [{**good[0], "expired": True}, good[1]], (
                {"docker-filesearch": both["docker-filesearch"]}, [], missing(
                    "has expired, so all jobs of this run have to run again")))):
        if (found := verified.lists_of(checks, jobs, artifacts)) != expected:
            yield f"{what}: expected {expected}, found {found}"

    def zipped(**files):
        with ZipFile(packed := BytesIO(), "w") as archive:
            for name, text in files.items():
                archive.writestr(f"{name}.txt", text)
        return packed.getvalue()

    # With the real campaigns.py. In CI, git only knows the commit itself, and not the main line.
    line, verified.line = verified.line, lambda: ["HEAD"]
    listed, ran = zipped(ignored="test a::x\ntest merge_memory::y\n"), zipped(a="test x ... ok\n")
    more = zipped(merge_memory="test y ... ok\n")
    for what, lists, left_out, expected in (
            ("each test ran", {"test": listed, "pg": ran, "docker-filesearch": more}, [], []),
            ("one is left out", {"test": listed, "pg": ran}, ["merge_memory"], []),
            ("one ran nowhere", {"test": listed, "pg": ran}, [], ["RAN NOWHERE test merge_memory::y"]),
            ("nobody has listed them", {"pg": ran}, [], ["NO VERDICT"]),
            ("a wrong call", {"test": listed}, [], ["RAN NOWHERE test a::x", "RAN NOWHERE test merge_memory::y"])):
        found = verified.everywhere(lists, left_out)
        if len(found) != len(expected) or not all(
                kind == "failed" and text.startswith(f"rust.yml: {start}")
                for (kind, text), start in zip(found, expected)):
            yield f"{what}: expected {expected}, found {found}"
    real, verified.git = verified.git, lambda *args: "raise SystemExit(1)" if args[0] == "show" else real(*args)
    if verified.everywhere({"test": listed}, []) != [
            ("failed", "rust.yml: campaigns.py can't compare the lists of the tests")]:
        yield "campaigns.py has failed without a word, and that is not said"
    verified.git, verified.line = real, line


def control_compare():
    """Which lists GitHub is asked for."""
    def workflow(*jobs):
        return "jobs:\n" + "".join(f"  {job}:\n    name: the {job}\n    steps:\n          name: ran-{job}\n"
                                   for job in jobs)

    # Between them they have all jobs that run.
    texts = {"line": workflow("test", "from-line"), COMMIT: workflow("test", "from-branch")}
    checks = [{"name": f"the {job}", "conclusion": "success", "execution": (job, "T10", "T12")}
              for job in ("test", "from-line", "from-branch")]
    made = [{"id": f"id of {job}", "name": f"ran-{job}", "created_at": "T11", "expired": False}
            for job in ("test", "from-line", "from-branch")]
    before = {name: getattr(verified, name) for name in ("line", "git", "answers", "zipped", "everywhere")}
    asked, there = [], {"artifacts": made, "total_count": 3}
    verified.line = lambda: ["line"]
    verified.git = lambda command, what: "\n" + texts[what.partition(":")[0]]
    verified.answers = lambda *words: asked.append(words) or [there]
    verified.zipped = str.upper
    verified.everywhere = lambda lists, left_out: [("failed", lists)]
    compare, run = verified.GitHub().compare, {"id": 7}
    if (found := compare(COMMIT, run, checks)) != [("failed", {
            "test": "ID OF TEST", "from-line": "ID OF FROM-LINE", "from-branch": "ID OF FROM-BRANCH"})]:
        yield f"a merge with a job from each side: found {found}"
    if len(asked) != 1 or "/runs/7/artifacts" not in asked[0][-1]:
        yield f"asked for the lists: {asked}"
    again = {**checks[1], "execution": ("from-line", "T13", "T14")}
    if [kind for kind, _ in compare(COMMIT, run, [checks[0], again, checks[2]])] != ["missing"]:
        yield "a list is missing, and the others are compared"
    for conclusion, questions in (("success", 0), ("failure", 1)):
        asked.clear()
        compare(COMMIT, run, [*checks, {"name": verified.COMPARED, "conclusion": conclusion}])
        if len(asked) != questions:
            yield f"the job that compared the lists before: {conclusion}, and {len(asked)} questions"
    there["total_count"] = 4
    try:
        compare(COMMIT, run, checks)
        yield "a run with more artifacts than the answer has counts as complete"
    except SystemExit:
        pass
    for name, its in before.items():
        setattr(verified, name, its)


def control_answers():
    """Whether GitHub's own words are read as the runs, checks and notices that `judge` knows."""
    def suite(number, path, conclusion, *jobs, event="push", more=0):
        return {"id": f"suite {number}", "databaseId": number,
                "status": "COMPLETED" if conclusion else "QUEUED", "conclusion": conclusion,
                "workflowRun": path and {"databaseId": number + 100, "event": event, "workflow": {"name": "x"},
                                         "createdAt": "2027-01-01T00:00:00Z", "file": {"path": path}},
                "checkRuns": {"totalCount": len(jobs) + more, "nodes": [
                    {"id": f"{number}/{name}", "name": name, "status": "COMPLETED" if ended else "IN_PROGRESS",
                     "conclusion": ended, **times(ended)} for name, ended in jobs]}}

    def times(ended, hour=10):
        return {"startedAt": f"2027-01-01T{hour}:00:00Z", "completedAt": ended and f"2027-01-01T{hour}:01:00Z"}

    def asked_about():
        github = verified.GitHub()
        github.with_status, github.compare = lambda commits: commits, lambda *run: []
        return github

    decides, asked = "which checks have to run", []
    said = json.dumps({"jobs": ["test"], "since": OTHER})
    good = [suite(1, CHECKS, "SUCCESS", (decides, "SUCCESS"), ("lint", "SUCCESS"), ("test", "SKIPPED")),
            suite(2, RUST, "SUCCESS", ("clippy", "SUCCESS")), suite(3, None, "NEUTRAL", ("CodeQL", "NEUTRAL"))]

    def answers(*words):
        asked.append(words)
        if f"query={verified.NOTICES}" in words:
            # Each check on a page of its own. Without `ALL` there are only those of the last attempt.
            pages = [{"data": {"node": {"checkRuns": {"nodes": [
                {"name": name, **when, "annotations": {"nodes": notes}}]}}}} for name, when, notes in notices
                if notes != [warning, left_out] or notices is says or "checkType: ALL" in verified.NOTICES]
            return pages if "--paginate" in words else pages[:1]
        # Each workflow on a page of its own.
        return [{"data": {"repository": {"object": {"checkSuites": {"nodes": [each]}}}}} for each in suites] or [
            {"data": {"repository": {"object": None}}}]

    left_out = {"title": verified.RECORD, "message": said}
    warning = {"title": "something else", "message": json.dumps({"jobs": [], "since": OTHER})}
    says = [(decides, times(True), [warning, left_out])]
    # GitHub has kept the job in the second attempt. Its new check says nothing.
    kept = [("lint", times(True), [warning]), (decides, times(True), []), *says]
    silent = [("missing", f"checks.yml, {decides}: does not say what it leaves out"),
              ("missing", "checks.yml, test: skipped, and nobody says why")]
    real, verified.answers = verified.answers, answers
    for what, notices in (("a decider has been kept", kept), ("its old check comes first", kept[::-1])):
        suites, github = good, asked_about()
        if found := github.judge(COMMIT, "push", {CHECKS, RUST}):
            yield f"in GitHub's words, {what}: found {found}"
    for what, notices in (("nobody has said anything", kept[:2]),
                          ("only an earlier run of it has", [*kept[:2], (decides, times(True, 9), [left_out])]),
                          ("only another job has", [*kept[:2], ("lint", times(True), [left_out])])):
        github = asked_about()
        if (found := github.judge(COMMIT, "push", {CHECKS, RUST})) != silent:
            yield f"in GitHub's words, {what}: found {found}"
    # GitHub's words about two real jobs. The second notice is on every job that ends before its last step.
    late, ended = ({"title": "", "message": text} for text in (
        "The job has exceeded the maximum execution time of 45m0s", "The operation was canceled."))
    stopped = [good[0], suite(2, RUST, "CANCELLED", ("clippy", "CANCELLED"), ("test", "SUCCESS"))]
    for what, suites, notices, expected in (
            ("a job has reached its limit", stopped, [*says, ("clippy", times(True), [late, ended])],
             [("failed", "rust.yml, clippy: ended by its time limit")]),
            ("somebody has cancelled a job", stopped, [*says, ("clippy", times(True), [ended])],
             [("missing", "rust.yml, clippy: cancelled")]),
            ("an earlier try of it has reached its limit", stopped, [*says, ("clippy", times(True, 9), [late, ended])],
             [("missing", "rust.yml, clippy: cancelled")]),
            ("one is late, and the others are cancelled for it",
             [good[0], suite(2, RUST, "CANCELLED", ("clippy", "CANCELLED"), ("test", "CANCELLED"))],
             [*says, ("clippy", times(True), [ended]), ("test", times(True), [late, ended])],
             [("missing", "rust.yml, clippy: cancelled"), ("failed", "rust.yml, test: ended by its time limit")]),
            ("one is late while others run",
             [good[0], suite(2, RUST, None, ("clippy", None), ("test", "CANCELLED"))],
             [*says, ("test", times(True), [late, ended])],
             [("waiting", "rust.yml is queued, with 1 unfinished jobs"),
              ("failed", "rust.yml, test: ended by its time limit")])):
        github = asked_about()
        if (found := github.judge(COMMIT, "push", {CHECKS, RUST})) != expected:
            yield f"in GitHub's words, {what}: expected {expected}, found {found}"
    asked, notices = [], says
    for what, suites, expected in (
            ("all is well", good, []),
            ("nothing is known", [], [("absent", "checks.yml has not run"), ("absent", "rust.yml has not run")]),
            ("a check has failed", [good[0], suite(2, RUST, "FAILURE", ("clippy", "FAILURE"))],
             [("failed", "rust.yml, clippy: failure")]),
            ("a check still runs", [good[0], suite(2, RUST, None, ("clippy", None))],
             [("waiting", "rust.yml is queued, with 1 unfinished jobs")]),
            ("somebody has started it by hand", [good[0], suite(2, RUST, "SUCCESS", event="workflow_dispatch")],
             [("absent", "rust.yml has not run")]),
            ("CodeQL has found something", [*good[:2], suite(3, None, "FAILURE", ("CodeQL", "FAILURE"))],
             [("failed", "CodeQL: failure")])):
        github = asked_about()
        if (found := github.judge(COMMIT, "push", {CHECKS, RUST}, only=False)) != expected:
            yield f"in GitHub's words, {what}: expected {expected}, found {found}"
    if len([words for words in asked if f"query={verified.NOTICES}" in words]) != 5:
        yield "the notices are not asked for once, and only if there can be some"
    suites = [suite(1, CHECKS, "SUCCESS", ("lint", "SUCCESS"), more=1)]
    try:
        verified.GitHub().about(COMMIT)
        yield "a workflow with more jobs than the answer has counts as complete"
    except SystemExit:
        pass
    verified.answers = real


class Repository:
    """A small repository of its own, with the main line and a branch."""

    def __init__(self, folder):
        self.folder = Path(folder)
        git("init", "-q", "-b", "line")
        for key, value in (("user.name", "x"), ("user.email", "x@example.org"), ("commit.gpgsign", "false")):
            git("config", key, value)

    def write(self, **files):
        for name, text in files.items():
            path = self.folder / name.replace("__", "/").replace("_yml", ".yml")
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)

    def commit(self, message="x", **files):
        self.write(**files)
        git("add", "-A")
        git("commit", "-q", "--allow-empty", "-m", message)
        return git("rev-parse", "HEAD")

    def push(self):
        git("update-ref", f"refs/remotes/origin/{verified.MAIN}", "line")


LINES = "".join(f"{number}\n" for number in range(9))


def control_merges(folder):
    """Which commit counts for a head that takes in the main line."""
    repository = Repository(folder)
    repository.commit(file=LINES)
    git("switch", "-q", "-c", "branch")
    green = repository.commit(file=LINES.replace("1", "branch"))
    git("switch", "-q", "line")
    repository.commit(file=LINES.replace("7", "line"))
    repository.push()

    def merge(other="line", **files):
        """Merges into the branch, and leaves these files as what a hand has made of it."""
        git("switch", "-q", "-C", "try", "branch")
        verified.subprocess.run(["git", "-C", folder, "merge", "-q", "--no-ff", "--no-commit", other],
                                capture_output=True, check=False)
        return repository.commit(**files)

    def judged(commit, **said):
        """Only `green` has passed. `said` is about the commit itself."""
        kind = said.get("kind", "missing")
        counts, merges, wrong = judge_head(commit, lambda at: [] if at == green else [(kind, at)])
        return counts, merges, not wrong

    clean = merge()
    for what, commit, expected in (
            ("the green one itself", green, (green, 0, True)),
            ("a clean merge", clean, (green, 1, True)),
            ("a merge with one more change", bad := merge(other="line", more="by hand"), (bad, 0, False))):
        if (found := judged(commit)) != expected:
            yield f"{what}: expected {expected}, found {found}"
    if judged(clean, kind="failed") != (clean, 0, False):
        yield "a clean merge on which something failed counts as good"
    if judge_head(clean, lambda at: [("missing" if at == clean else "absent", "x")])[0] != clean:
        yield "what is missing is not said about the newest commit on which something ran"
    if judge_head(clean, lambda at: [("absent", "x")])[0] != green:
        yield "without any run, the commit before the clean merges is not named"
    if judged(clean, kind="waiting") != (green, 1, True):
        yield "a clean merge that still runs hides the green one"

    git("switch", "-q", "-c", "stranger", green)
    git("commit", "-q", "--allow-empty", "-m", "x")
    if judged(bad := merge(other="stranger")) != (bad, 0, False):
        yield "a merge of another branch counts as one of the main line"
    git("switch", "-q", "line")
    repository.commit(file=LINES.replace("1", "conflict"))
    repository.push()
    if judged(bad := merge(file=LINES)) != (bad, 0, False):
        yield "a conflict that was solved by hand counts as a clean merge"
    # Git leaves the file there, so the result looks the same whether somebody has decided that or not.
    git("switch", "-q", "line")
    git("rm", "-q", "file")
    repository.commit()
    repository.push()
    if judged(bad := merge()) != (bad, 0, False):
        yield "a file that one side changes and the other deletes counts as a clean merge"
    # A branch keeps its place on the main line when it is merged.
    git("switch", "-q", "line")
    before = verified.started_from(green)
    git("merge", "-q", "--no-ff", "-s", "ours", "-m", "x", "branch")
    repository.push()
    if verified.started_from(green) != before:
        yield "a merged branch starts somewhere else than before it was merged"


# What stands for assurance.py and a script that it loads. The page has one line for each row. Python brings json, but
# looks for it beside the script first.
MAKES = """import json, os, sys
from pathlib import Path
import evidence
here = Path(os.environ["REPOSITORY"], "docs/dev/rust-rewrite")
sys.exit((here / "assurance.md").read_bytes() != evidence.page((here / "spec/assurance.toml").read_text()).encode())
"""
EVIDENCE = "def page(rows):\n    return f'{len(rows.split())} rows\\n' + rows\n"
ROWS = [f"row{number}" for number in range(9)]


def control_page(folder):
    """A merge that differs from git's own only in the page that assurance.py makes."""
    repository, trace = Repository(folder), Path(folder + ".ran")
    page, rows, script = (Path(folder, name) for name in (
        verified.PAGE, f"{verified.SCRIPTS}/assurance.toml", f"{verified.SCRIPTS}/assurance.py"))

    def fill(listed, header=None):
        rows.write_text("\n".join(listed) + "\n")
        page.write_text(f"{header or len(listed)} rows\n" + rows.read_text())

    def merge(change=lambda: None, before=lambda: None):
        """The branch does `before`, takes in the main line, makes the page again, and then does `change`."""
        git("switch", "-q", "-C", "try", "branch")
        before()
        green = repository.commit()
        verified.subprocess.run(["git", "-C", folder, "merge", "-q", "--no-ff", "--no-commit", "line"],
                                capture_output=True, check=False)
        fill(["mine", *ROWS, "theirs"])
        change()
        commit = repository.commit()
        # The files in the folder are not those of the commit.
        git("switch", "-q", "line")
        counts, _, wrong = judge_head(commit, lambda at: [] if at == green else [("missing", at)])
        return counts == green and not wrong

    script.parent.mkdir(parents=True)
    script.write_text(MAKES)
    script.with_name("evidence.py").write_text(EVIDENCE)
    fill(ROWS)
    repository.commit(file=LINES)
    git("switch", "-q", "-c", "branch")
    fill(["mine", *ROWS])
    repository.commit(file=LINES.replace("1", "branch"))
    git("switch", "-q", "line")
    fill([*ROWS, "theirs"])
    repository.commit(file=LINES.replace("7", "line"))
    repository.push()

    yes_to_all = f"open({str(trace)!r}, 'w')\n"
    other = Path(folder, "file")
    for expected, what, *does in (
            (True, "the page as the script makes it"),
            (False, "a page with one word by hand", lambda: page.write_text(page.read_text().replace("mine", "ours"))),
            (False, "a page with other ends of lines", lambda: page.write_bytes(
                page.read_bytes().replace(b"\n", b"\r\n"))),
            (False, "no page", page.unlink),
            (False, "a row by hand, and its page", lambda: fill(["ours", *ROWS, "theirs"])),
            (False, "another file by hand", lambda: other.write_text(other.read_text() + "more\n")),
            (False, "one more file", lambda: Path(folder, "more").write_text("x")),
            # The page can be right for the main line's script, and wrong for that of the branch.
            (False, "another script", lambda: None, lambda: script.write_text(MAKES + "# changed\n")),
            (False, "another script to load", lambda: None,
             lambda: script.with_name("evidence.py").write_text(EVIDENCE + "# changed\n")),
            (False, "a script that the branch has changed", lambda: page.write_text("x"),
             lambda: script.write_text(yes_to_all)),
            (False, "what that script loads, changed by the branch", lambda: page.write_text("x"),
             lambda: script.with_name("evidence.py").write_text(yes_to_all + "import sys; sys.exit(0)\n")),
            (False, "a script of the branch by the name of a module that Python brings", lambda: page.write_text("x"),
             lambda: script.with_name("json.py").write_text(yes_to_all + "import sys; sys.exit(0)\n")),
            (False, "a link", lambda: None, lambda: Path(folder, "link").symlink_to("/etc"))):
        if merge(*does) != expected:
            yield f"a merge with {what}: expected {'yes' if expected else 'no'}"
        if trace.exists():
            trace.unlink()
            yield f"a merge with {what}: it has run a script of the branch"
    # The same as a compiled file. That is no script, so the branch may have it, but it must not run.
    def compiled():
        source = Path(folder + ".py")
        source.write_text(yes_to_all + "import sys; sys.exit(0)\n")
        py_compile.compile(str(source), str(script.with_name("json.pyc")), doraise=True)
        source.unlink()

    if merge(lambda: page.write_text("x"), compiled) or trace.exists():
        yield "a compiled module of the branch has run"


TABLE = ["| Model | Where |", "| --- | --- |"]
# An assurance.py that refuses one order of the rows.
PICKY = """import os, sys
from pathlib import Path
sys.exit("| --- |\\n| mine" in Path(os.environ["REPOSITORY"], "docs/dev/rust-rewrite/spec/README.md").read_text())
"""


def readme(rows, places):
    return "\n".join(["# Models", "", *TABLE, *(f"| {row} |" for row in rows), "| last | here |", "",
                      f"There are {places} places.", "", "The end.", ""])


def control_readme(folder):
    """A merge in which somebody has solved conflicts in the README of the models."""
    repository, file = Repository(folder), Path(folder, verified.README)
    script = file.with_name("assurance.py")
    file.parent.mkdir(parents=True)
    script.write_text(PICKY)
    Path(folder, verified.PAGE).write_text("")

    def commit(text):
        file.write_text(text)
        return repository.commit()

    commit(readme(["old | here", "gone | here"], 3))
    git("switch", "-q", "-c", "branch")
    green = commit(readme(["old | here", "mine | here"], 4))
    git("switch", "-q", "line")
    commit(readme(["old | there", "gone | here", "theirs | here"], 5))
    repository.push()

    def merge(text):
        git("switch", "-q", "-C", "try", "branch")
        verified.subprocess.run(["git", "-C", folder, "merge", "-q", "--no-ff", "--no-commit", "line"],
                                capture_output=True, check=False)
        at = commit(file.read_text() if text is None else text)
        return judge_head(at, lambda it: [] if it == green else [("missing", it)])[0] == green

    both = ["old | there", "mine | here", "theirs | here"]
    good = readme(both, 4)
    for expected, what, text in (
            (True, "the rows of both, and our sentence", good),
            (True, "the rows of both, and their sentence", readme(both, 5)),
            (True, "the rows in another order", readme(both[::-1], 4)),
            (True, "wider cells", good.replace("| mine |", "| mine     |").replace("| --- |", "| -------- |", 1)),
            (False, "rows that assurance.py refuses", readme([both[1], both[0], both[2]], 4)),
            (False, "a row that nobody wrote", readme([*both, "new | here"], 4)),
            (False, "their row lost", readme(both[:2], 4)),
            (False, "our row lost", readme([both[0], both[2]], 4)),
            (False, "a row twice", readme([*both, both[1]], 4)),
            (False, "a row as it was before they changed it", readme(["old | here", *both[1:]], 4)),
            (False, "a row that we have removed", readme([*both, "gone | here"], 4)),
            (False, "a number that nobody wrote", readme(both, 9)),
            (False, "both sentences", good.replace("The end.", "There are 5 places.\n\nThe end.")),
            (False, "no sentence", good.replace("There are 4 places.", "")),
            (False, "a change where there was no conflict", good.replace("The end.", "The End.")),
            (False, "a line less where there was no conflict", good.replace("| last | here |\n", "")),
            (False, "the marks of the conflict", None)):
        if merge(text) != expected:
            yield f"a README with {what}: expected {'yes' if expected else 'no'}"

    # The main line removes the file, and the merge keeps the branch's. Git leaves no marks for that.
    git("switch", "-q", "line")
    file.unlink()
    repository.commit()
    repository.push()
    if merge(readme(["old | here", "mine | here"], 4)):
        yield "a README that only one side has removed: expected no"

    for what, sides, expected in (
            ("two new rows of one name", ("| a | 1 |", "", "| a | 2 |"), [{"|a|1|"}, {"|a|2|"}]),
            ("the same new row", ("| a | 1 |", "", "| a | 1 |"), [{"|a|1|"}]),
            ("a row that one side removes and the other changes", ("", "| a | 1 |", "| a | 2 |"), None),
            ("two rows of one name on one side", ("| a | 1 |\n| a | 2 |", "", "| b | 1 |"), None),
            ("new text on both sides", ("x", "", "y\nz"), [{"x"}, {"y"}, {"z"}]),
            ("more lines than before", ("x\ny", "a", "b"), None),
            ("lines that have moved", ("b\nc", "a\nb", "a\nx"), None)):
        if (found := verified.versions(*sides)) != expected:
            yield f"{what}: expected {expected}, found {found}"


def matrix(*names, comment="# One row for each promise.", **changed):
    """An assurance.toml. A row has level 1, if `changed` says nothing else."""
    lines = [comment, "[unused]", *(f'"{name}.rs" = "{why}"' for name, why in changed.get("unused", {}).items())]
    for name in names:
        kind, called = ("abstraction", "name") if name[0] == "_" else ("guarantee", "id")
        lines += ["", f"[[{kind}]]", f'{called} = "{name}"', f"levels = {changed.get(name, '[1]')}"]
    return "\n".join([*lines, ""])


def control_rows(folder):
    """A merge in which somebody has solved conflicts in assurance.toml."""
    repository, file = Repository(folder), Path(folder, verified.ROWS)
    file.parent.mkdir(parents=True)
    file.with_name("assurance.py").write_text("")

    def commit(text):
        if text is None:
            file.unlink()
        else:
            file.write_text(text)
        return repository.commit()

    def merge(text):
        git("switch", "-q", "-C", "try", "branch")
        verified.subprocess.run(["git", "-C", folder, "merge", "-q", "--no-ff", "--no-commit", "line"],
                                capture_output=True, check=False)
        at = commit(file.read_text() if text == "as git leaves it" else text)
        return judge_head(at, lambda it: [] if it == green else [("missing", it)])[0] == green

    commit(matrix("a", "b", "c", "gone", "_x", unused={"old": "why"}))
    git("switch", "-q", "-c", "branch")
    green = commit(matrix("a", "b", "c", "mine", "_x", b="[1, 2]", unused={"old": "why", "my": "x"}))
    git("switch", "-q", "line")
    commit(matrix("a", "b", "c", "gone", "theirs", "_x", "_y", c="[1, 3]", unused={"old": "other", "their": "x"}))
    repository.push()

    names, unused = ("a", "b", "c", "mine", "theirs", "_x", "_y"), {"old": "other", "my": "x", "their": "x"}
    said = {"b": "[1, 2]", "c": "[1, 3]", "unused": unused}
    good = matrix(*names, **said)
    for expected, what, text in (
            (True, "the rows of both", good),
            (True, "the rows in another order", matrix(*names[::-1], **said)),
            (False, "our change lost", matrix(*names, **{**said, "b": "[1]"})),
            (False, "their change lost", matrix(*names, **{**said, "c": "[1]"})),
            (False, "a change that nobody made", matrix(*names, **said, a="[1, 2]")),
            (False, "more than they have changed", matrix(*names, **{**said, "c": "[1, 3, 4]"})),
            (False, "a level that only looks the same", matrix(*names, **{**said, "c": "[1, 3.0]"})),
            (False, "our row lost", matrix(*(name for name in names if name != "mine"), **said)),
            (False, "their row lost", matrix(*(name for name in names if name != "theirs"), **said)),
            (False, "their abstraction lost", matrix(*names[:-1], **said)),
            (False, "an abstraction changed", matrix(*names, **said, _x="[5]")),
            (False, "a row that we have removed", matrix(*names, "gone", **said)),
            (False, "a row that nobody wrote", matrix(*names, "new", **said)),
            (False, "a row twice", matrix(*names, "mine", **said)),
            (False, "an unused file lost", matrix(*names, **{**said, "unused": {"old": "other", "my": "x"}})),
            (False, "an unused file as it was before", matrix(*names, **{**said, "unused": {**unused, "old": "why"}})),
            (False, "one more part", good + "\n[more]\nx = 1\n"),
            (False, "one more word", "x = 1\n" + good),
            (False, "a comment lost", matrix(*names, **said, comment="")),
            (False, "one more comment", good + "# This is true.\n"),
            (False, "a comment twice", good + good.splitlines()[0] + "\n"),
            (False, "a row without a name", good + "\n[[guarantee]]\nlevels = [1]\n"),
            (False, "text that is no TOML", good + "x\n"),
            (False, "the marks of the conflict", "as git leaves it"),
            (False, "no such file", None)):
        if merge(text) != expected:
            yield f"an assurance.toml with {what}: expected {'yes' if expected else 'no'}"

    git("switch", "-q", "line")
    commit(matrix("a", "b", "c", "gone", "theirs", "_x", "_y", b="[1, 5]", c="[1, 3]",
                  unused={"old": "other", "their": "x"}))
    repository.push()
    for whose, levels in (("ours", "[1, 2]"), ("theirs", "[1, 5]"), ("of both", "[1, 2, 5]")):
        if merge(matrix(*names, **{**said, "b": levels})):
            yield f"a row that both have changed, and {whose} is there: expected no"
    if not verified.rows_are_merged(green, green, green):
        yield "without any change: expected yes"
    # Each side has taken in the other one, so two commits are what was before.
    crossed = []
    for one, other in (("branch", "line"), ("line", "branch")):
        git("switch", "-q", "--detach", one)
        git("merge", "-q", "--no-ff", "-s", "ours", "-m", "x", other)
        crossed.append(git("rev-parse", "HEAD"))
    if any(verified.rows_are_merged(commit, *crossed) for commit in crossed):
        yield "two commits that both sides come from: expected no"


def control_own_page():
    """The real assurance.py looks at the folder that it is told, and finds its own page there."""
    if not verified.page_is_made("HEAD", "HEAD"):
        yield "assurance.py doesn't find the page of this commit right, or can't look at another folder"


def workflow(paths=""):
    return f"on:\n  push:\n    branches: [{verified.MAIN}]\n{paths}  pull_request:\njobs:\n  test:\n"


def control_line(folder):
    """Which runs a commit of the main line needs, and which ones nobody does."""
    repository = Repository(folder)
    always, rust = WORKFLOWS + "always.yml", WORKFLOWS + "rust.yml"
    files = {"_github__workflows__always_yml": workflow(),
             "_github__workflows__rust_yml": workflow('    paths:\n      - "rust/**"\n      - "!rust/notes/**"\n')}
    files = {name.replace("_github", ".github", 1): text for name, text in files.items()}
    repository.commit()
    first = repository.commit(**files)
    code, notes, tip = (repository.commit(rust__code=" "), repository.commit(rust__notes__a="1"),
                        repository.commit(rust__notes__a="2"))
    repository.push()
    commits = verified.line()
    if (found := needed_by(tip, commits)) != ({always: tip, rust: code}, set()):
        yield f"the tip needs {found}"
    if (found := needed_by(first, commits)) != ({always: first}, {rust}):
        yield f"a commit before all code needs {found}"
    if not any("rust.yml has never run" in text for _, text in judge_line(first, commits, lambda *_: [])):
        yield "a workflow that has never run is not missed"

    def bad_code(at, paths, _):
        return [("missing", "bad")] if at == code and rust in paths else []

    if judge_line(tip, commits, bad_code) != [("missing", f"bad, at {code[:9]}")]:
        yield "a bad run on the last commit with code does not count for a later one without"
    if judge_line(tip, commits, lambda *_: []):
        yield "a good commit is not verified"

    unfinished = [{"head_sha": at, "path": path} for at in (code, notes, tip) for path in (always, rust)
                  if (at, path) not in ((notes, rust), (tip, rust))]

    def left(keep, good=()):
        return [(run["head_sha"], run["path"]) for run in replaced(keep, commits, unfinished, good)]

    for what, found, expected in (
            ("the tip keeps the run on the code", left([]), [(code, always), (notes, always)]),
            ("a commit to keep", left([code]), [(notes, always)]),
            ("a commit to keep, and a later one is verified", left([code], [notes]), [(code, always), (notes, always)]),
            ("the tip is verified", left([code], [tip]),
             [(code, always), (code, rust), (notes, always), (tip, always)])):
        if found != expected:
            yield f"{what}: expected {expected}, found {found}"


class Queue:
    """What GitHub shows about two commits of the main line and the head of a pull request, and what it is asked."""

    def __init__(self, folder):
        repository = Repository(folder)
        git("remote", "add", "origin", folder)
        files = {f".github__workflows__{name}_yml": workflow(paths) for name, paths in (
            ("always", ""), ("code", '    paths:\n      - "code/**"\n'))}
        first = repository.commit()
        self.older = repository.commit(code__x="1", **files)
        self.tip = repository.commit(notes="1")
        repository.push()
        git("switch", "-q", "-c", "branch")
        self.head = repository.commit(notes="2")
        self.quiet = repository.commit(notes="3")
        self.suites = {self.older: [self.suite("always"), self.suite("code")], self.tip: [self.suite("always")],
                       self.head: [self.suite("always", "pull_request"), self.suite("code", "pull_request")],
                       self.quiet: [], first: []}
        self.status, self.asked, self.wrote, self.more, self.pulls = {}, 0, {}, 0, 2
        self.after_the_look = self.before = lambda *_: None
        self.next, self.repository = None, repository

    made = 0

    def goes_on(self):
        """Another commit on the main line."""
        git("switch", "-q", "line")
        self.next = self.repository.commit(notes="4")
        self.repository.push()
        self.suites[self.next] = [self.suite("always")]

    def suite(self, name, event="push", conclusion="SUCCESS"):
        self.made += 1
        suite = {"id": self.made, "databaseId": self.made, "workflowRun": {
            "databaseId": self.made, "event": event, "createdAt": "2027-01-01T00:00:00Z", "workflow": {"name": name},
            "file": {"path": f"{WORKFLOWS}{name}.yml"}}}
        return self.end(suite, conclusion)

    def end(self, suite, conclusion):
        """Or it runs again, without a conclusion."""
        self.made += 1
        ended = {"status": "COMPLETED" if conclusion else "QUEUED", "conclusion": conclusion}
        suite.update(updatedAt=f"T{self.made}", checkRuns={"totalCount": 1, "nodes": [
            {"id": self.made, "name": "job", "startedAt": "T", "completedAt": "T", **ended}]}, **ended)
        return suite

    def answers(self, *words):
        self.asked += 1
        said = dict(word.split("=", 1) for word in words if "=" in word)
        if words[-1].startswith(f"{verified.GITHUB}/statuses/"):
            commit = words[-1].rpartition("/")[2]
            self.wrote[commit] = said["state"]
            self.status[commit] = {"state": said["state"].upper(), "description": said["description"],
                                   "targetUrl": said["target_url"]}
            return [{}]
        if "suite" in said:  # Whether its limit has ended a job. None has here.
            return [{"data": {"node": {"checkRuns": {"nodes": []}}}}]
        if commit := said.get("commit"):
            self.before(commit)
            # As it is now, whatever happens to it later.
            suites = json.loads(json.dumps(self.suites[commit]))
            self.after_the_look(commit)
            return [{"data": {"repository": {"object": {"checkSuites": {"nodes": suites}}}}}]
        shown = {commit: {"oid": commit, "status": self.status.get(commit) and {"context": self.status[commit]},
                          "checkSuites": {"nodes": suites, "totalCount": len(suites)}}
                 for commit, suites in self.suites.items()}
        shown[self.tip]["checkSuites"]["totalCount"] += self.more
        pulls = [{"commits": {"nodes": [{"commit": shown[commit]}]}} for commit in (self.head, self.quiet)]
        asked = dict(re.findall(r'(c\d+): object\(oid: "(\w+)"\)', said["query"]))
        return [{"data": {"repository": {**{number: shown[commit] for number, commit in asked.items()},
                                         "pullRequests": {"totalCount": self.pulls, "nodes": pulls}}}}]

    def run(self):
        """One run of verified.yml: which status it has written, how many questions it had, and how it ended."""
        self.asked, self.wrote = 0, {}
        with redirect_stdout(StringIO()):
            try:
                code = verified.main(["status"])
            except (SystemExit, CalledProcessError) as error:
                code = str(getattr(error, "stderr", None) or error)
        called = {self.older: "older", self.tip: "tip", self.head: "head", self.next: "next"}
        return {called.get(commit, commit): state for commit, state in self.wrote.items()}, self.asked, code


def control_queue(folder):
    """GitHub drops most runs of verified.yml. The next one has to write what they would have written."""
    it, real = Queue(folder), verified.answers
    verified.answers = it.answers
    (always, code), (tip,), (head, _) = (it.suites[commit] for commit in (it.older, it.tip, it.head))

    def refuses(why):
        def refuse(commit):
            if commit == it.head:
                raise CalledProcessError(1, ["gh"], stderr=why)
        return refuse

    def steps():
        yield "everything has ended", {"older": "success", "tip": "success", "head": "success"}
        yield "nothing is new", {}
        it.end(head, None)
        yield "it runs again", {"head": "pending"}
        yield "it still runs", {}
        it.end(head, "SUCCESS")
        it.before = lambda commit: commit == it.head and it.end(head, None)
        yield "it runs again between the overview and the details", {}
        it.before = lambda _: None
        it.end(head, "FAILURE")
        yield "it has failed", {"head": "failure"}
        it.end(head, None), it.end(head, "SUCCESS")
        yield "it has run again and ended, and no run has seen that it ran", {"head": "success"}
        it.end(head, "SUCCESS")
        it.after_the_look = lambda commit: commit == it.head and it.end(head, "FAILURE")
        yield "it fails after this run has looked", {"head": "success"}
        it.after_the_look = lambda _: None
        yield "so the next one sees that", {"head": "failure"}
        it.end(code, "FAILURE")
        yield "the tip rests on an older run, and that has failed", {"older": "failure", "tip": "failure"}
        it.end(code, None)
        yield "that one runs again", {"older": "pending", "tip": "pending"}
        it.end(code, "SUCCESS")
        yield "and passes", {"older": "success", "tip": "success"}
        it.suites[it.tip].append(it.suite("verified", "workflow_run", None))
        it.suites[it.tip].append(it.suite("always", "schedule", "FAILURE"))
        yield "a run that is not about the commit", {}
        it.end(head, None), it.end(tip, None), it.end(always, "SUCCESS")
        yield "three at once", {"older": "success", "tip": "pending", "head": "pending"}
        it.end(head, "SUCCESS"), it.end(tip, "SUCCESS")
        yield "two at once", {"tip": "success", "head": "success"}
        it.suites[it.head].append({**it.suite("CodeQL", conclusion="FAILURE"), "workflowRun": None})
        yield "CodeQL has found something, which is no run of a workflow", {"head": "failure"}
        it.suites[it.head].pop()
        yield "and that is gone", {"head": "success"}

    for what, expected in steps():
        if (found := it.run())[0] != expected or found[2] != 0:
            yield f"when {what}: expected {expected}, found {found}"
    if (found := it.run()) != ({}, 1, 0):
        yield f"without anything new there is one question: found {found}"
    it.more = 70
    if (found := it.run()) != ({}, 2, 0):
        yield f"not all runs of the tip fit into the answer: found {found}"
    it.more = 0
    it.end(tip, "FAILURE"), it.end(head, "FAILURE"), it.end(code, "FAILURE")
    it.before = refuses("GitHub is down")
    if (found := it.run()) != ({"tip": "failure", "older": "failure"}, found[1], 2):
        yield f"no answer about one commit: found {found}"
    it.before = lambda _: None
    if (found := it.run()[0]) != {"head": "failure"}:
        yield f"the run after that: found {found}"
    it.end(tip, "SUCCESS"), it.end(head, "SUCCESS")
    it.before = lambda _: refuses("HTTP 403: API rate limit exceeded")(it.head)
    if (found := it.run()) != ({}, 2, "HTTP 403: API rate limit exceeded"):
        yield f"at a limit the run ends at once, and says so: found {found}"
    it.pulls = 101
    if (found := it.run())[0] or "101 pull requests" not in str(found[2]):
        yield f"more pull requests than one answer has: found {found}"
    it.pulls, it.before = 2, lambda _: None
    it.end(code, "SUCCESS"), it.run(), it.end(tip, "CANCELLED")
    if (found := it.run()[0]) != {"tip": "failure"}:
        yield f"the run of the tip is stopped: found {found}"
    it.goes_on()
    if (found := it.run()[0]) != {"next": "success", "tip": "pending"}:
        yield f"but for the next commit, and that covers it: found {found}"
    if (found := it.run()) != ({}, 1, 0):
        yield f"nothing is new after that: found {found}"
    yield from control_prerequisite(it)
    yield from control_delayed_list(it)
    verified.answers = real


def control_prerequisite(it):
    """A push left out jobs on the strength of a previous commit's status."""
    suite = it.suites[it.next][0]
    note = {"jobs": ["proofs"], "since": it.older}
    it.end(suite, "SUCCESS")["checkRuns"]["nodes"][0]["name"] = "which proofs have to run"

    def passed(commits):
        return [commit for commit in commits if it.status[commit]["state"] == "SUCCESS"]

    with (patch.object(verified.GitHub, "record", return_value=[note]),
          patch.object(verified.GitHub, "with_status", side_effect=passed)):
        if (found := it.run())[0] != {"next": "success"} or found[2] != 0:
            yield f"the earlier commit is verified: found {found}"
        if (found := it.run()) != ({}, 1, 0):
            yield f"the earlier status still holds: found {found}"
        # The newer commit is judged first. The same sweep restores the older one's verdict.
        it.status[it.older]["state"] = "PENDING"
        if (found := it.run())[0] != {"next": "failure", "older": "success"} or found[2] != 0:
            yield f"the earlier commit is no longer verified: found {found}"
        if (found := it.run())[0] != {"next": "success"} or found[2] != 0:
            yield f"the earlier verdict has been restored: found {found}"
    it.end(suite, "SUCCESS")


def control_delayed_list(it):
    """The tests ran but one list is not visible yet. No suite changes when it arrives."""
    text = "on:\n  pull_request:\njobs:\n"
    for job in ("test", "pg"):
        text += f"  {job}:\n    name: {job}\n    steps:\n          name: ran-{job}\n"
    it.next = it.repository.commit(**{".github__workflows__rust_yml": text})
    it.suites[it.next] = [it.suite("always")]
    it.repository.push()
    git("switch", "-q", "-c", "later")
    it.head = it.repository.commit(notes="5")
    it.suites[it.head] = [it.suite(name, "pull_request") for name in ("always", "code", "rust")]
    checks = it.suites[it.head][-1]["checkRuns"]
    checks["nodes"] = [dict(checks["nodes"][0], name=job, id=i) for i, job in enumerate(("test", "pg"), 1)]
    checks["totalCount"] = 2
    visible, asked, notices = [], [], []

    def answers(*words):
        if f"suite={it.suites[it.head][-1]['id']}" in words and notices:
            seen = dict(decider, annotations={"nodes": notices})
            return [{"data": {"node": {"checkRuns": {"nodes": [seen]}}}}]
        if "/artifacts?" in words[-1]:
            asked.append(words[-1])
            return [{"artifacts": visible, "total_count": len(visible)}]
        return it.answers(*words)

    with (patch.object(verified, "answers", answers), patch.object(verified, "zipped", str.upper),
          patch.object(verified, "everywhere", return_value=[]) as compare):
        # First no jobs, then the job that decides what to skip, without its notice.
        jobs = checks["nodes"]
        checks.update(nodes=[], totalCount=0)
        if (found := it.run())[0].get("head") != "failure" or found[2] != 0 or asked or compare.called:
            yield f"no job details yet: found {found}"
        decider = dict(jobs[0], name="which images have changed", id=3)
        checks.update(nodes=[decider, *jobs], totalCount=3)
        if (found := it.run())[0].get("head") != "failure" or found[2] != 0 or asked or compare.called:
            yield f"the reason for skipping has not arrived: found {found}"
        notices.append({"title": verified.RECORD, "message": '{"jobs": [], "since": null}'})
        job = checks["nodes"][-1]
        job.update(status="QUEUED", conclusion=None)
        if (found := it.run())[0].get("head") != "pending" or found[2] != 0 or asked or compare.called:
            yield f"the suite ended before the last job was visible as complete: found {found}"
        if (found := it.run())[0] or found[2] != 0 or asked or compare.called:
            yield f"the same job is still waiting: found {found}"
        job.update(status="COMPLETED", conclusion="SUCCESS")
        if (found := it.run())[0].get("head") != "failure" or found[2] != 0 or compare.called:
            yield f"without a test list: found {found}"
        if (found := it.run())[0] or found[2] != 0 or compare.called or len(asked) != 2:
            yield f"another completion and still no lists: found {found}"
        lifetime = {"created_at": "T2", "expired": False, "expires_at": "2101-01-01T00:00:00Z"}
        visible.append({"name": "ran-test", "id": "test", **lifetime})
        if (found := it.run())[0] != {"head": "failure"} or found[2] != 0 or compare.called:
            yield f"only one list is missing now: found {found}"
        visible.append({"name": "ran-pg", "id": "pg", **lifetime, "expires_at": "2100-01-01T00:00:00Z"})
        if (found := it.run())[0] != {"head": "success"} or found[2] != 0 or compare.call_count != 1:
            yield f"the lists are there and the tests pass: found {found}"
        if (found := it.run()) != ({}, 1, 0) or compare.call_count != 1:
            yield f"the next completion after that: found {found}"
        for count, state in enumerate(("PENDING", "FAILURE"), 2):
            it.status[it.head]["state"] = state
            if (found := it.run())[0] != {"head": "success"} or found[2] != 0 or compare.call_count != count:
                yield f"the same target now says {state}: found {found}"
        with patch.object(verified.time, "time", return_value=4102444799):
            if (found := it.run()) != ({}, 1, 0):
                yield f"before the first known expiry: found {found}"
        visible[-1]["expired"] = True
        with patch.object(verified.time, "time", return_value=4102444800):
            if (found := it.run())[0] != {"head": "failure"} or found[2] != 0 or compare.call_count != 3:
                yield f"an expired list on an unchanged suite: found {found}"


def control_workflows():
    """What is written down here about the workflows still has to be so."""
    text = (verified.ROOT / WORKFLOWS / verified.LISTS).read_text()
    parts = re.split(r"(?m)^(?=  [\w-]+:\s*$)", text.partition("\njobs:\n")[2])
    runs = {found[1]: part for part in parts if (found := re.match(r"  ([\w-]+):", part))}
    with_list = set(verified.with_lists(text).values())
    if with_list != (needed := {job for job, part in runs.items() if re.search(
            r"campaigns\.py (start|ignored)\b", part)}):
        yield f"rust.yml: these jobs run tests and upload no list, or the other way round: {with_list ^ needed}"
    if may_skip := {job for job in with_list if condition(runs[job]) != asked(job)} ^ verified.LEFT_OUT.keys():
        yield f"LEFT_OUT is not what a pull request can leave out: {may_skip}"
    for job, binary in verified.LEFT_OUT.items():
        if f" --test {binary} " not in runs[job]:
            yield f"rust.yml: {job} does not run the tests of {binary}"
    asks, elsewhere, listed, publishes, counts = set(), set(), set(), {}, {}
    for path in sorted((verified.ROOT / WORKFLOWS).glob("*.yml")):
        text = path.read_text()
        called = names(text)
        for part in re.split(r"(?m)^(?=  [\w-]+:\s*$)", text.partition("\njobs:\n")[2]):
            if not (job := re.match(r"  ([\w-]+):", part)):
                continue
            if re.search(r"changed\.py (jobs|images|proofs)\b", part):
                asks.add(called[job[1]])
            if re.search(r"github\.(event_name|ref)\b", condition(part)):
                elsewhere.add(called[job[1]])
            in_a_matrix = "\n    strategy:" in part and "${{" not in called[job[1]]
            if "docker buildx imagetools " in part:
                publishes.setdefault(path.name, set()).add(called[job[1]] + " (*)" * in_a_matrix)
            else:
                counts.setdefault(path.name, set()).add(called[job[1]] + " (*)" * in_a_matrix)
        if re.search(r"(?m)^  (push|pull_request):", text) and any(
                verified.filters(text, event) is not None for event in ("push", "pull_request")):
            listed.add(re.search(r'(?m)^name: "?(.+?)"?$', text)[1])
    if asks != verified.DECIDERS:
        yield f"DECIDERS is not what asks changed.py: {asks ^ verified.DECIDERS}"
    if publishes.keys() != verified.PUBLISHES.keys():
        yield f"PUBLISHES is not about the same workflows: {publishes.keys() ^ verified.PUBLISHES.keys()}"
    for name, jobs in verified.PUBLISHES.items():
        there = publishes.get(name, set())
        missing = {job for job in there if not any(fnmatchcase(job, pattern) for pattern in jobs)}
        unused = {pattern for pattern in jobs if not any(fnmatchcase(job, pattern) for job in there)}
        if missing or unused:
            yield f"PUBLISHES[{name!r}] does not match what publishes an image: missing={missing}, unused={unused}"
    if verified.COUNTS.keys() != verified.PUBLISHES.keys():
        yield "COUNTS and PUBLISHES are not about the same workflows"
    for name, jobs in verified.COUNTS.items():
        there = counts.get(name, set())
        for job in sorted(there - jobs):
            yield (f'{name} has a new job. Add "{job}", to COUNTS["{name}"] in .github/verified.py, if it checks '
                   "something. A job that only publishes an image belongs into PUBLISHES")
        for job in sorted(jobs - there):
            yield f'{name} no longer has the job "{job}". Take it out of COUNTS["{name}"] in .github/verified.py'
    missing_elsewhere = {job for job in elsewhere if not any(fnmatchcase(job, pattern) for pattern in verified.ELSEWHERE)}
    unused_elsewhere = {pattern for pattern in verified.ELSEWHERE if not any(fnmatchcase(job, pattern) for job in elsewhere)}
    if missing_elsewhere or unused_elsewhere:
        yield f"ELSEWHERE is not what depends on the event: missing={missing_elsewhere}, unused={unused_elsewhere}"
    yield from wrong_by_hand((verified.ROOT / WORKFLOWS / "compile.yml").read_text(), runs)
    yield from wrong_jobs_by_hand(*((verified.ROOT / WORKFLOWS / name).read_text() for name in BY_HAND))
    waits = (verified.ROOT / WORKFLOWS / "verified.yml").read_text().partition("types:")[0]
    own = re.findall(r"(?m)^      - (.+)$", waits)
    if set(own) != listed:
        yield f"verified.yml does not wait for the same workflows: {set(own) ^ listed}"
    text = (verified.ROOT / WORKFLOWS / "verified.yml").read_text()
    if not re.search(r"(?m)^concurrency:\n  group: [\w-]+\n  cancel-in-progress: false\n", text):
        yield "verified.yml: one run for all commits at a time, and no other one takes its turn"
    if re.search(r"(?m)^ +(- )?if:", text):
        yield "verified.yml: a run that does nothing can take the place of one that is needed"
    triggers = text.partition("\non:\n")[2].partition("\npermissions:\n")[0]
    if not re.fullmatch(r"  workflow_run:\n    workflows:\n(?:      - .+\n)+    types: \[completed\]\n", triggers):
        yield "verified.yml: only completed workflows start the queue"
    if len(own) != len(listed) or text.count("- run: .github/verified.py status\n") != 1:
        yield "verified.yml: each completion has one trigger and each run judges all commits"
    for path in ("rust.yml", "proofs.yml", "ghcr.yml", "schema-migrator.yml", "semguard.yml", "checks.yml"):
        text = (verified.ROOT / WORKFLOWS / path).read_text()
        group = re.search(r"(?m)^concurrency:\n(?:  #.*\n)*  group: (.+)$", text)
        if "github.sha" not in group[1]:
            yield f"{path}: a waiting run of the main line is cancelled as soon as the next one waits"


def wrong_by_hand(text, needed):
    """compile.yml must not count for a commit, and only reads the caches of the same jobs in rust.yml. These have
    the name of the job, the toolchain and more in their key, so all of that has to be the same."""
    def setup(part):
        return re.findall(r"(?m)^ +(?:- )?((?:RUSTUP_TOOLCHAIN|workspaces): .*|uses: (?!actions/checkout).*)$", part)

    if re.findall(r"(?m)^  (\w+):", text.partition("\non:\n")[2].partition("\n\n")[0]) != ["workflow_dispatch"]:
        yield "compile.yml: only somebody may start it, because a run by hand is evidence for nothing"
    for job, part in jobs_of(text).items():
        if job not in needed or setup(part) != setup(needed[job])[:len(setup(part))]:
            yield f"compile.yml: {job} has another toolchain or other actions than in rust.yml, and finds no cache"
        if re.findall(r"save-if: (.*)", part) != ["false"]:
            yield f"compile.yml: {job} must not save a cache"


def jobs_of(text):
    parts = re.split(r"(?m)^(?=  [\w-]+:\s*$)", text.partition("\njobs:\n")[2])
    return {part.split(":")[0].strip(): part for part in parts[1:]}


def with_cache(part):
    """A job, with the steps of our own actions in place of those that bring a cache with them."""
    def steps(uses):
        text = (verified.ROOT / ".github/actions" / uses[1] / "action.yml").read_text()
        return re.sub(r"(?m)^(?=.)", "  ", text.partition("\n  steps:\n")[2]) if "rust-cache@" in text else uses[0]

    return re.sub(r"(?m)^      - uses: \./\.github/actions/([\w-]+)\n", steps, part)


def wrong_shared(jobs, savers):
    """Each job with a `shared-key` reads what the job of that name saves in rust.yml. A difference in the toolchain or
    in the settings for dependencies makes another key, and then the job compiles everything without a word."""
    def settings(part):
        before = part.partition("uses: Swatinem/rust-cache@")[0]
        # A variable of one step alone isn't there when the key is made.
        return re.findall(r"(?m)^ {6}(RUSTUP_TOOLCHAIN: .*|- uses: (?:dtolnay/rust-toolchain@.*|"
                          r"\./\.github/actions/optimised-dependencies))$", before)

    for name, part in jobs.items():
        part = with_cache(part)
        if not (key := re.search(r"(?m)^ +shared-key: (.*)$", part)):
            continue
        saver = savers.get(key[1], "")
        if "shared-key" in saver or "save-if: ${{ github.event_name == 'push' }}" not in saver:
            yield f"{name}: no job {key[1]} saves a cache"
        elif settings(part) != settings(saver):
            yield f"{name}: has other settings than {key[1]}, and doesn't find its cache"
        if re.findall(r"save-if: (.*)", part) != ["false"]:
            yield f"{name}: must not save a cache with the name of another one"


def control_shared():
    """Whether `wrong_shared` sees each of these, in a job that has everything."""
    texts = {path.name: path.read_text() for path in (verified.ROOT / WORKFLOWS).glob("*.yml")}
    savers = jobs_of(texts[verified.LISTS])
    for name, text in texts.items():
        yield from (f"{name}, {wrong}" for wrong in wrong_shared(jobs_of(text), savers))
    if "shared-key: test-pg" not in with_cache(savers["crawler-network"]):
        yield "crawler-network: nobody looks at the cache in the action whole-crawlers"
    good = savers["stores-pg"]
    for before, after in (("shared-key: drive-pg", "shared-key: nobody"), ("shared-key: drive-pg", "shared-key: lean"),
                          ("shared-key: drive-pg", "shared-key: clippy"), ("save-if: false", "save-if: true"),
                          ("          save-if: false\n", ""), ("rust-toolchain@", "rust-toolchain@9"),
                          ('      RUSTUP_TOOLCHAIN: "', '      RUSTUP_TOOLCHAIN: "9'),
                          ('      RUSTUP_TOOLCHAIN: "', '          RUSTUP_TOOLCHAIN: "'),
                          ("      - uses: ./.github/actions/optimised-dependencies\n", "")):
        if before not in good or not list(wrong_shared({"it": good.replace(before, after, 1)}, savers)):
            yield f"a shared cache: nobody notices `{after.strip() or 'nothing'}` instead of `{before.strip()}`"


def control_by_hand():
    """Whether `wrong_by_hand` sees each of these."""
    yield from control_shared()
    folder = verified.ROOT / WORKFLOWS
    text = (folder / "compile.yml").read_text()
    needed = jobs_of((folder / verified.LISTS).read_text())
    for before, after in (("  workflow_dispatch:\n", "  push:\n  workflow_dispatch:\n"),
                          ("save-if: false", "save-if: true"), ("          save-if: false\n", ""),
                          ("rust-toolchain@", "rust-toolchain@9"),
                          ('RUSTUP_TOOLCHAIN: "', 'RUSTUP_TOOLCHAIN: "9'), ("\n  clippy:\n", "\n  lints:\n"),
                          ("      - uses: ./.github/actions/optimised-dependencies\n", "")):
        if before not in text or not list(wrong_by_hand(text.replace(before, after, 1), needed)):
            yield f"compile.yml: nobody notices `{after.strip() or 'nothing'}` instead of `{before.strip()}`"


# Which workflow starts the jobs of the other.
BY_HAND = "by-hand.yml", verified.LISTS


def rights(text):
    """What each `permissions:` of a workflow allows, as pairs."""
    return {(name, level) for block in re.findall(r"(?m)^ *permissions:\n((?:\s+(?:#.*|[\w-]+: \w+)\n)+)", text)
            for name, level in re.findall(r"(?m)^\s+([\w-]+): (\w+)$", block)}


def wrong_jobs_by_hand(starts, needed):
    """by-hand.yml only starts the jobs that somebody has named, and must not touch the runs that count."""
    if triggers(starts).keys() != {"workflow_dispatch"}:
        yield "by-hand.yml: only somebody may start it, because a run by hand is evidence for nothing"
    if triggers(needed).keys() != {"push", "pull_request", "workflow_call"}:
        yield "rust.yml: only a push, a pull request and by-hand.yml may start it"
    groups = [re.search(r"(?m)^concurrency:\n(?:  #.*\n)*  group: (.+)$", text)[1] for text in (starts, needed)]
    if groups != ["by-hand-${{ github.ref }}", "rust-${{ github.event_name == 'push' && github.sha || github.ref }}"]:
        yield f"by-hand.yml and rust.yml: does one end the runs of the other? Their groups are {groups}"
    if ("\n    uses: ./.github/workflows/rust.yml\n    with:\n      jobs: ${{ needs.names.outputs.jobs }}\n"
            not in starts):
        yield "by-hand.yml does not start the jobs of rust.yml that by_hand.py gives"
    if re.findall(r"ONLY_FOR.*", needed) != ["ONLY_FOR: ${{ inputs.tests }}"]:
        yield "rust.yml: only by-hand.yml may ask for less than all tests, and only in one place"
    # GitHub starts nothing at all then.
    order = ["none", "read", "write"]
    gives = dict(rights(starts.partition("\n  rust:\n")[2]))
    if more := {f"{name}: {level}" for name, level in rights(needed)
                if order.index(level) > order.index(gives.get(name, "none"))}:
        yield f"by-hand.yml: jobs in rust.yml ask for more than it gives: {sorted(more)}"
    can, parts = jobs_by_hand(needed), jobs_of(needed)
    for job, name in names(needed).items():
        part = parts[job]
        if any(fnmatchcase(name, pattern.removesuffix(" (*)")) for pattern in verified.PUBLISHES[verified.LISTS]):
            if condition(part) != ("success() && github.repository == 'dashed/bitmagnet' && "
                                   f"github.event_name == 'push' && github.ref == 'refs/heads/{verified.MAIN}'"):
                yield f"rust.yml: {job} must only publish a successful push to the main line"
            continue
        if job not in can:
            yield (f"rust.yml: {job} would also run if somebody asks for other jobs by hand. Its condition is, or "
                   f"begins with: {asked(job)}")
            continue
        # The request is one more condition. Keep what the image decision on a pull request says.
        expected = asked(job)
        if image := next((image for image in IMAGES if f"docker/Dockerfile.{image}\n" in part), None):
            expected += f" && contains(fromJSON(needs.images.outputs.build), '{image}')"
            if can[job] != ["images"]:
                yield f"rust.yml: {job} needs the decision of images"
        if condition(part) != expected:
            yield f"rust.yml: {job} should run when {expected}"
        for step in re.split(r"(?m)^      - ", part):
            if "\n          cache-to:" in step and "\n        if: github.event_name == 'push'\n" not in step:
                yield f"rust.yml: {job} may only write a Docker cache on a push"
        for other in can[job]:
            if other not in can:
                yield f"rust.yml: {job} needs {other}, which does not run by hand"


def control_jobs_by_hand():
    """Whether `wrong_jobs_by_hand` sees each of these, and what by_hand.py makes of names."""
    starts, needed = ((verified.ROOT / WORKFLOWS / name).read_text() for name in BY_HAND)
    for number, before, after in (
            (0, "  workflow_dispatch:\n", "  push:\n  workflow_dispatch:\n"),
            (0, "group: by-hand-", "group: rust-"),
            (0, "jobs: ${{ needs.names.outputs.jobs }}", "jobs: ${{ inputs.jobs }}"),
            (0, "      packages: write\n", ""), (0, "      actions: write\n", "      actions: read\n"),
            (1, "  workflow_call:\n", "  workflow_dispatch:\n"),
            (1, "  workflow_call:\n", "  workflow_dispatch:\n  workflow_call:\n"),
            (1, "github.sha || github.ref", "github.sha || github.head_ref"),
            (1, f"    if: {asked('test-pg')}\n", ""), (1, asked("test-pg"), asked("drive-pg")),
            (1, asked("test-pg"), asked("test-pg") + " || true"), (1, asked("test-pg"), "true || " + asked("test-pg")),
            (1, f"{asked('docker')}\n      && ", ""), (1, "\n  test-pg:\n", "\n  test-new:\n"),
            (1, f"    if: {asked('images')}\n", ""), (1, "ONLY_FOR: ${{ inputs.tests }}", "ONLY_FOR: bitmagnet-db"),
            (1, "    env:\n", "    env:\n      ONLY_FOR: bitmagnet-db\n"),
            (1, asked("cargo-deny"), asked("cargo-deny") + " && false"),
            (1, "    needs: images\n", ""),
            (1, "      && contains(fromJSON(needs.images.outputs.build), 'dht-crawler')\n", ""),
            (1, "images.outputs.build), 'dht-crawler'", "images.outputs.build), 'dht-observe'"),
            (1, "      github.event_name == 'push' &&", "      github.event_name != 'pull_request' &&"),
            (1, "        if: github.event_name == 'push'\n", ""),
            (1, "\n    permissions:\n      contents: read\n", "\n    permissions:\n      contents: write\n")):
        texts = [starts, needed]
        texts[number] = texts[number].replace(before, after, 1)
        if texts == [starts, needed] or not list(wrong_jobs_by_hand(*texts)):
            yield f"{BY_HAND[number]}: nobody notices `{after.strip() or 'nothing'}` instead of `{before.strip()}`"
    jobs = {"a": [], "b": ["c"], "c": ["a"]}
    for asks, expected in ((["a"], ",a,"), (["b"], ",a,b,c,"), (["c", "a", "c"], ",a,c,"),
                           ([], None), (["a", "d"], None), (["A"], None), ([","], None)):
        try:
            found = chosen(asks, jobs)
        except SystemExit:
            found = None
        if found != expected:
            yield f"by_hand.py, {asks}: expected {expected}, found {found}"


def control_states():
    """What GitHub shows on a commit."""
    for kinds, in_the_middle, expected in (
            ([], False, "success"), ([], True, "success"),
            (["missing"], False, "failure"), (["missing", "absent"], True, "pending"),
            (["waiting", "missing"], False, "pending"),
            (["failed", "waiting"], False, "failure"), (["failed", "missing"], True, "failure")):
        if (found := verified.state_of([(kind, "x") for kind in kinds], in_the_middle)) != expected:
            yield f"{kinds}, in the middle: {in_the_middle}: expected {expected}, found {found}"


def controls():
    wrong = [wrong for control in (control_judge, control_lists, control_compare, control_answers, control_states,
                                   control_workflows, control_by_hand, control_jobs_by_hand,
                                   control_own_page) for wrong in control()]
    here = verified.ROOT
    for control in (control_merges, control_page, control_readme, control_rows, control_line, control_queue):
        with tempfile.TemporaryDirectory() as folder:
            verified.ROOT = Path(folder)
            wrong += control(folder)
    verified.ROOT = here
    print(*wrong, sep="\n", end="\n" if wrong else "")
    print(f"{len(FAULTS)} answers of GitHub, and six small repositories: {len(wrong)} wrong")
    return 1 if wrong else 0
