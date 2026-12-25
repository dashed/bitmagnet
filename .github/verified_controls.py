"""Does verified.py say no where it has to, and for the right reason? `verified.py controls` runs this."""

import json
import py_compile
import re
import tempfile
from pathlib import Path

import verified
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
            lambda check: self.records.get(check, []), self.verified.__contains__)]


def no_workflow(world):
    world.runs.pop()
    world.checks = [check for check in world.checks if check["check_suite"]["id"] == 1]


def cancelled(world):
    world.runs[1]["conclusion"] = world.check("clippy")["conclusion"] = "cancelled"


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
    # A pull request is compared with the main line as it is, and the complete run after the merge judges that.
    (base_not_verified, "pull_request", []),
    (base_not_verified, "push", [NOT_SINCE]),
]


def control_judge():
    lists, verified.COUNTS = verified.COUNTS, {"rust.yml": {"clippy", "test"}}
    yield from control_faults()
    verified.COUNTS = lists
    # The jobs of a matrix, of which each has its own name.
    run = {"status": "queued", "conclusion": None}
    for expected, jobs in ((True, ["Build Docker images (linux/amd64)", "Build Docker images (linux/arm64)"]),
                           (False, []), (False, ["Build Docker images (linux/amd64)", "Build Docker image"])):
        checks = [{"name": name, "status": "completed"} for name in ("Build distribution binaries", *jobs)]
        if (verified.before_publishing("ghcr.yml", run, checks)[0]["status"] == "completed") != expected:
            yield f"only the images {jobs} are there: expected {expected}"


def control_faults():
    for fault, event, expected in FAULTS:
        world = World(event)
        if fault:
            fault(world)
        if sorted(found := world.wrong()) != sorted(expected):
            yield f"{fault and fault.__name__}, {event}: expected {expected}, found {found}"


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
        suites, github = good, verified.GitHub()
        github.with_status = lambda commits: commits
        if found := github.judge(COMMIT, "push", {CHECKS, RUST}):
            yield f"in GitHub's words, {what}: found {found}"
    for what, notices in (("nobody has said anything", kept[:2]),
                          ("only an earlier run of it has", [*kept[:2], (decides, times(True, 9), [left_out])]),
                          ("only another job has", [*kept[:2], ("lint", times(True), [left_out])])):
        github = verified.GitHub()
        github.with_status = lambda commits: commits
        if (found := github.judge(COMMIT, "push", {CHECKS, RUST})) != silent:
            yield f"in GitHub's words, {what}: found {found}"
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
        github = verified.GitHub()
        github.with_status = lambda commits: commits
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


def control_workflows():
    """What is written down here about the workflows still has to be so."""
    asks, elsewhere, listed, publishes, counts = set(), set(), set(), {}, {}
    for path in sorted((verified.ROOT / WORKFLOWS).glob("*.yml")):
        text = path.read_text()
        called = names(text)
        for part in re.split(r"(?m)^(?=  [\w-]+:\s*$)", text.partition("\njobs:\n")[2]):
            if not (job := re.match(r"  ([\w-]+):", part)):
                continue
            if re.search(r"changed\.py (jobs|images|proofs)\b", part):
                asks.add(called[job[1]])
            condition = re.search(r"(?m)^    if:(.*(?:\n      .*)*)", part)
            if condition and re.search(r"github\.(event_name|ref)\b", condition[1]):
                elsewhere.add(called[job[1]])
            if "docker buildx imagetools " in part:
                publishes[path.name] = called[job[1]]
            else:
                in_a_matrix = "\n    strategy:" in part and "${{" not in called[job[1]]
                counts.setdefault(path.name, set()).add(called[job[1]] + " (*)" * in_a_matrix)
        if re.search(r"(?m)^  (push|pull_request):", text) and any(
                verified.filters(text, event) is not None for event in ("push", "pull_request")):
            listed.add(re.search(r'(?m)^name: "?(.+?)"?$', text)[1])
    if asks != verified.DECIDERS:
        yield f"DECIDERS is not what asks changed.py: {asks ^ verified.DECIDERS}"
    if publishes != verified.PUBLISHES:
        yield f"PUBLISHES is not what publishes an image: {publishes.items() ^ verified.PUBLISHES.items()}"
    if verified.COUNTS.keys() != verified.PUBLISHES.keys():
        yield "COUNTS and PUBLISHES are not about the same workflows"
    for name, jobs in verified.COUNTS.items():
        if jobs != counts.get(name):
            yield (f"{name} has other jobs than COUNTS in verified.py: {sorted(jobs ^ counts.get(name, set()))}. "
                   "All that check something belong there")
    if elsewhere != verified.ELSEWHERE.keys():
        yield f"ELSEWHERE is not what depends on the event: {elsewhere ^ verified.ELSEWHERE.keys()}"
    waits = (verified.ROOT / WORKFLOWS / "verified.yml").read_text().partition("types:")[0]
    own = re.findall(r"(?m)^      - (.+)$", waits)
    if set(own) != listed:
        yield f"verified.yml does not wait for the same workflows: {set(own) ^ listed}"
    for path in ("rust.yml", "proofs.yml", "ghcr.yml", "schema-migrator.yml", "semguard.yml", "checks.yml"):
        text = (verified.ROOT / WORKFLOWS / path).read_text()
        group = re.search(r"(?m)^concurrency:\n(?:  #.*\n)*  group: (.+)$", text)
        if "github.sha" not in group[1]:
            yield f"{path}: a waiting run of the main line is cancelled as soon as the next one waits"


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
    wrong = [*control_judge(), *control_answers(), *control_states(), *control_workflows(), *control_own_page()]
    here = verified.ROOT
    for control in (control_merges, control_page, control_readme, control_line):
        with tempfile.TemporaryDirectory() as folder:
            verified.ROOT = Path(folder)
            wrong += control(folder)
    verified.ROOT = here
    print(*wrong, sep="\n", end="\n" if wrong else "")
    print(f"{len(FAULTS)} answers of GitHub, and four small repositories: {len(wrong)} wrong")
    return 1 if wrong else 0
