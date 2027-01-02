#!/usr/bin/env python3
"""Is a commit verified? Yes only if every check that it needs has run on it and passed.

  verified.py head COMMIT           may this head of a pull request be merged?
  verified.py line COMMIT           has this commit of the main line had its complete run?
  verified.py status [COMMIT...]    writes the answer to GitHub, as the status `verified` of the commit. Without a
                                    commit, for each one whose status isn't about what GitHub shows now
  verified.py since COMMIT          the last verified commit of the main line before this one
  verified.py replaced COMMIT...    the unfinished runs of the main line that nobody needs. The tip needs
                                    its runs, and so do these commits
  verified.py controls              whether this script itself gives the right answers

Exit 0 is yes, 1 is no, 2 is "can't tell", for example because GitHub doesn't answer, and 3 is a commit
that isn't on the main line, for `line`.

A workflow that should have started and didn't is a no, and so is a check that is cancelled or still
runs. A skipped one needs a reason: changed.py has left it out and says so in a notice, or it stands in
ELSEWHERE. On the main line the jobs that only publish something don't count, see PUBLISHES. GitHub also
says "cancelled" of a job that its time limit has ended. That one has failed: something in it stood still.

A head that only takes in the main line needs no run of its own if git makes the same merge without
help. Then the commit before it counts, unless something has failed on the merge itself.

`cargo test` leaves the `#[ignore]`d tests out and passes. So before it says yes, this script compares two
things that the jobs of rust.yml have uploaded: which tests there are, and which of them have run. Lists of an
older attempt don't count, and a missing one is a no.

Three files may differ from git's merge, because nearly every pull request changes them. The page that
assurance.py makes has to be the one that it makes of this merge. This script makes it again to compare,
with the main line's scripts and never with those of the commit. In the README of the models, where both
sides have changed something, each line has to come from one of them, and none may be lost. In
assurance.toml each row has to be as the only side has it that has changed it. If both have changed one,
somebody has to look at it, so that is a no.

On the main line a workflow with `paths` doesn't start for each commit. What counts is its run on the
last commit that it starts for. That needs git with the history, and GitHub through `gh`.

Several merges in a row get one complete run, on the last of them. A commit in the middle loses its own
runs. It is covered by a later one that contains it and is verified, but it isn't verified itself: the
later one can repair what this one breaks. So nothing has to run for it, and nobody should deploy it.
"""

import json
import os
import re
import subprocess
import sys
import tempfile
import time
import tomllib
from collections import Counter
from datetime import datetime
from fnmatch import fnmatchcase
from functools import cache
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

ROOT = Path(os.environ.get("REPOSITORY") or Path(__file__).resolve().parents[1])
GITHUB = "repos/dashed/bitmagnet"
MAIN = "alberto/my-fork"
WORKFLOWS = ".github/workflows/"
NAME = "verified"
# The title of the notice in which changed.py says what it has left out.
RECORD = "left out"
# How GitHub's own notice begins on a job that has reached its `timeout-minutes`.
AT_ITS_LIMIT = "The job has exceeded the maximum execution time"
# The jobs that ask changed.py, and so can have such a notice.
DECIDERS = {"which checks have to run", "which images have changed", "which languages to analyze",
            "which proofs have to run"}
# The jobs of a workflow that only publish what the others have checked. They say nothing about the code, so on the
# main line nothing has to wait for them, or depends on whether they work. For that all others have to be there and
# have passed. GitHub doesn't show a job before those have ended that it waits for, so COUNTS has the others. A check
# that somebody renames into one that publishes is missing there.
PUBLISHES = {
    "ghcr.yml": {"Publish Docker multi-arch manifest"},
    "rust.yml": {"publish digest-authoritative images (*)"},
    "schema-migrator.yml": {"publish digest-authoritative schema migrator image"},
}
COUNTS = {
    "ghcr.yml": {
        "Build distribution binaries",
        "Build Docker images (*)",
    },
    "rust.yml": {
        "assurance matrix",
        "cargo-deny",
        "clippy and rustfmt",
        "docker build (filesearch sidecar)",
        "docker build (search sidecar)",
        "docker build (write-set and tape parity replay)",
        "docker build and smoke (DHT crawler)",
        "docker build and smoke (DHT observer)",
        "docker build and smoke (GraphQL API, read default)",
        "docker build and smoke (JSON API)",
        "docker build and smoke (Torznab server)",
        "docker build and smoke (process_torrent worker)",
        "docker build and smoke (process_torrent_batch worker)",
        "Lean proofs, and their definitions beside the Rust code",
        "live Go parity (generated inputs)",
        "live-PG integration (db + queue + processor + DHT + GraphQL reads/mutations + Torznab)",
        "live-PG programs (Spock drives them through their models)",
        "live-PG search queries (against Go's fixtures, with index backfills)",
        "live-PG search service (Spock drives it, and Ephyra compares it with Go)",
        "live-PG stores (the search index followers and the Parquet store)",
        "long tests (release)",
        "storage-opt proofs, controls, and Pareto checks",
        "test",
        "which images have changed",
        "whole crawlers on a made-up DHT",
        "whole crawlers whose database falls silent",
    },
    "schema-migrator.yml": {
        "bounded CLI and dependency contract",
        "build and smoke migration-only image",
        "up, down and interrupted on PostgreSQL",
    },
}
# Jobs that don't belong to these events. Matrix publish jobs are skipped before expansion, without ` (*)`.
ELSEWHERE = {
    **{job.removesuffix(" (*)"): {"pull_request"} for jobs in PUBLISHES.values() for job in jobs},
    "Build distribution binaries": {"pull_request", "push"},  # only for a tag
}
# `cargo test` leaves the ignored tests out and passes. So each test job of rust.yml uploads which tests it has run, as
# `ran-JOB`, and this script compares these lists with all tests that there are, see spec/test_lists.spock. This was a
# job of its own, which waited for a machine after all others had ended. Older pull requests still have it.
LISTS = "rust.yml"
COMPARED = "every ignored test ran in a job"
# The jobs with a list that a pull request can leave out, and what campaigns.py calls their tests.
LEFT_OUT = {"docker-filesearch": "merge_memory"}
# Older runs of pull requests have no such notices. There it is enough that the deciding job has passed. This can go
# as soon as no pull request with a run from before this time is open.
NOTICES_SINCE = "2026-12-26T12:00:00Z"
# Where assurance.py is and all that it loads, the page that it makes of the whole repository, the README of the models,
# which has a row for each of them, and the guarantees that the page is made of.
SCRIPTS = "docs/dev/rust-rewrite/spec"
PAGE = "docs/dev/rust-rewrite/assurance.md"
README = f"{SCRIPTS}/README.md"
ROWS = f"{SCRIPTS}/assurance.toml"
# How far back to look for the last run of a workflow with `paths`.
FAR = 1000


def git(*args, **options):
    return subprocess.run(["git", "-C", str(ROOT), *args], check=True, capture_output=True, text=True,
                          **options).stdout.strip()


def git_says(*args):
    return subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, check=False).returncode == 0


def answers(*args):
    """All that GitHub says, page by page."""
    said = subprocess.run(["gh", "api", *args], check=True, capture_output=True, text=True).stdout
    decoder, pages = json.JSONDecoder(), []
    while said := said.strip():
        page, end = decoder.raw_decode(said)
        pages.append(page)
        said = said[end:]
    return pages


def github(path, *args):
    return answers(*args, f"{GITHUB}/{path}")


# What a workflow says about itself. There is no reader for YAML here, so whatever is written in another
# way than ours is an error.

def triggers(text):
    """The events of a workflow, each with its filters."""
    block = re.search(r"(?m)^on:\n((?:[ #].*\n|\n)+)", text)
    if not block:
        raise SystemExit("a workflow has no readable `on:`")
    events, event, key = {}, None, None
    for line in block[1].splitlines():
        line = re.sub(r"\s+#.*$|^\s*#.*$", "", line)
        if not line.strip():
            continue
        if found := re.fullmatch(r"  (\w+):", line):
            event = events[found[1]] = {}
        elif found := re.fullmatch(r"    ([\w-]+):\s*(.*)", line):
            key = event[found[1]] = re.findall(r"[^\s,\[\]\"']+", found[2])
        elif found := re.fullmatch(r"      - [\"']?(.*?)[\"']?", line):
            key.append(found[1])
    return events


def names(text):
    """The jobs of a workflow, and the names that GitHub shows for them if they are skipped."""
    found = {}
    for part in re.split(r"(?m)^(?=  [\w-]+:\s*$)", text.partition("\njobs:\n")[2]):
        if job := re.match(r"  ([\w-]+):", part):
            name = re.search(r"(?m)^    name: (.+)$", part)
            found[job[1]] = name[1].strip() if name else job[1]
    return found


def with_lists(text):
    """The jobs that upload which tests they have run, by the names that GitHub shows."""
    parts = {found[1]: part for part in re.split(r"(?m)^(?=  [\w-]+:\s*$)", text.partition("\njobs:\n")[2])
             if (found := re.match(r"  ([\w-]+):", part))}
    return {name: job for job, name in names(text).items() if f"\n          name: ran-{job}\n" in parts[job]}


def fits(patterns, name):
    """GitHub's rule: the last pattern that fits decides."""
    last = False
    for pattern in patterns:
        wanted = re.escape(pattern.removeprefix("!")).replace(r"\*\*/", "(?:.*/)?").replace(r"\*\*", ".*")
        if re.fullmatch(wanted.replace(r"\*", "[^/]*"), name):
            last = not pattern.startswith("!")
    return last


def filters(text, event):
    """What this workflow asks of a push to the main line, or of a pull request for it. None if it never starts."""
    asked = triggers(text).get(event)
    if asked is None:
        return None
    if unknown := asked.keys() - {"branches", "paths", "tags"}:
        raise SystemExit(f"a workflow has the filters {unknown}, which I don't know")
    if "tags" in asked and "branches" not in asked or not fits(asked.get("branches", ["**"]), MAIN):
        return None
    return asked


def starts(text, event, files):
    """Whether GitHub starts this workflow for a change of these files."""
    asked = filters(text, event)
    return asked is not None and ("paths" not in asked or any(fits(asked["paths"], file) for file in files))


@cache
def workflows(commit):
    listed = git("ls-tree", "--name-only", commit, WORKFLOWS).splitlines()
    return {path: git("show", f"{commit}:{path}") + "\n" for path in listed if path.endswith((".yml", ".yaml"))}


@cache
def changed(before, after):
    return git("diff", "--name-only", "--no-renames", "-z", before, after).split("\0")[:-1]


# The judgement. It only sees what GitHub has said, so the controls can say something else.

def judge(commit, event, expected, runs, checks, record, verified=lambda commit: False, compare=lambda *ran: ()):
    """What is missing for a yes, as pairs of a kind and a text.

    `expected` are the workflows that have to be there. `record` gives what the job with an id has left
    out, and `verified` whether a commit is. `compare` says what is wrong with the lists of a run and its checks."""
    newest = {}
    for run in runs:
        if run["head_sha"] == commit and run["event"] in ("push", "pull_request"):
            key = run["path"], run["event"]
            newest[key] = max(run, newest.get(key, run), key=lambda run: run["id"])
    for path in sorted(expected):
        if (path, event) not in newest:
            yield "absent", f"{path.removeprefix(WORKFLOWS)} has not run"
    for (path, its_event), run in sorted(newest.items()):
        inside = [check for check in checks if check["check_suite"]["id"] == run["check_suite_id"]]
        name = path.removeprefix(WORKFLOWS)
        wrong = judge_run(name, its_event, run, inside, record, verified)
        # There are no lists before all jobs have ended, and they cost some questions.
        yield from wrong or (compare(run, inside) if name == LISTS else ())
    # What isn't from a workflow, such as the findings of CodeQL. A run that somebody starts by hand, or
    # that a clock starts, says nothing about the commit.
    suites = {run["check_suite_id"] for run in runs}
    for check in checks:
        if check["check_suite"]["id"] not in suites:
            yield from judge_end(check["name"], check, ("success", "neutral", "skipped"))


def judge_end(name, it, good=("success",)):
    if it["status"] != "completed":
        yield "waiting", f"{name} is {it['status']}"
    elif it["conclusion"] not in good:
        failed = it["conclusion"] not in ("cancelled", "skipped", "stale")
        how = "ended by its time limit" if it["conclusion"] == "timed_out" else it["conclusion"]
        yield "failed" if failed else "missing", f"{name}: {how}"


def spare(name, event):
    """The jobs of a workflow that nothing has to wait for."""
    publish = ({pattern for job in PUBLISHES[name] for pattern in (job, job.removesuffix(" (*)"))}
               if event == "push" and name in PUBLISHES else set())
    return publish | ({COMPARED} if name == LISTS else set())


def without(jobs, name, event, run, checks):
    """The run without these jobs, if all others are there and have ended. Otherwise the run as it is."""
    def spared(check_name):
        return any(fnmatchcase(check_name, job) for job in jobs)

    others = [check for check in checks if not spared(check["name"])]
    called = Counter(check["name"] for check in checks)
    unknown = [check for check in others if not any(fnmatchcase(check["name"], job) for job in COUNTS[name])
               and not may_skip(check, event)]
    if (any(count > 1 for check_name, count in called.items() if spared(check_name)) or unknown
            or not all(any(fnmatchcase(check["name"], job) for check in others) for job in COUNTS[name])
            or any(check["status"] != "completed" for check in others)):
        return run, checks
    return {**run, "status": "completed", "conclusion": "success"}, others


def may_skip(check, event):
    """Whether this job only does something for another event."""
    return check["conclusion"] == "skipped" and any(
        event in events for pattern, events in ELSEWHERE.items() if fnmatchcase(check["name"], pattern))


def judge_run(name, event, run, checks, record, verified):
    if jobs := spare(name, event):
        run, checks = without(jobs, name, event, run, checks)
    ended = list(judge_end(name, run))
    wrong = list(ended)
    if run["status"] != "completed":
        open_ones = sum(check["status"] != "completed" for check in checks)
        wrong = [("waiting", f"{name} is {run['status']}, with {open_ones} unfinished jobs")]
        return wrong + [(kind, text) for check in checks if check["status"] == "completed"
                        for kind, text in judge_end(f"{name}, {check['name']}", check) if kind == "failed"]
    if not checks:
        wrong.append(("missing", f"{name} has no jobs"))
    left_out = set()
    for check in checks:
        if check["name"] in DECIDERS and check["conclusion"] == "success":
            if said := record(check["id"]):
                left_out |= set(said[0]["jobs"])
                since = said[0]["since"]
                if event == "push" and (said[0]["jobs"] or said[0].get("without")) and not verified(since):
                    wrong.append(("missing", f"{name} leaves out what has not changed since {since[:9]}, "
                                             "and that is not verified"))
            elif event == "pull_request" and run["created_at"] < NOTICES_SINCE:
                left_out |= {check["name"] for check in checks}
            else:
                wrong.append(("missing", f"{name}, {check['name']}: does not say what it leaves out"))
    for check in checks:
        if check["conclusion"] == "skipped":
            if check["name"] not in left_out and not may_skip(check, event):
                wrong.append(("missing", f"{name}, {check['name']}: skipped, and nobody says why"))
        else:
            wrong += judge_end(f"{name}, {check['name']}", check)
    # A job says more than its workflow, if it is as bad.
    return wrong[1:] if wrong[0:1] == ended and any(kind == ended[0][0] for kind, _ in wrong[1:]) else wrong


def lists_of(checks, jobs, artifacts, missing=None):
    """The lists that count, as {job: artifact}, the tests that are left out, and what is missing."""
    lists, left_out, wrong = {}, [], []
    for name, job in jobs.items():
        check = next((check for check in checks if check["name"] == name), None)
        # Whether it may be skipped, or not be there, has been judged before.
        if not check or check["conclusion"] == "skipped":
            left_out += [LEFT_OUT[job]] if check and job in LEFT_OUT else []
            continue
        # The list of an older attempt is from before this one.
        started = check["execution"][1]
        found = [it for it in artifacts if it["name"] == f"ran-{job}" and it["created_at"] >= started]
        if not found and missing is not None:
            missing.add(job)
        if len(found) != 1 or found[0]["expired"]:
            why = ("has expired, so all jobs of this run have to run again" if found and found[0]["expired"] else
                   "is not there, so look at why this job has uploaded none, and run it again")
            wrong.append(("missing", f"{LISTS}, {name}: the list of the tests that it has run {why}"))
        else:
            lists[job] = found[0]["id"]
    return lists, left_out, wrong if lists or wrong else [("missing", f"{LISTS}: no job has a list of its tests")]


# All workflows and checks of a commit. A rerun takes the place of what was there before.
ABOUT = """query($owner: String!, $name: String!, $commit: GitObjectID!, $endCursor: String) {
  repository(owner: $owner, name: $name) { object(oid: $commit) { ... on Commit {
    checkSuites(first: 50, after: $endCursor) {
      pageInfo { hasNextPage endCursor }
      nodes {
        id databaseId status conclusion updatedAt
        workflowRun { databaseId event createdAt workflow { name } file { path } }
        checkRuns(first: 100, filterBy: {checkType: LATEST}) {
          totalCount nodes { id name status conclusion startedAt completedAt }
        }
      }
    }
  } } }
}"""
# All commits that can need a verdict, in one question: the heads of the open pull requests, and in `%s` the newest ones
# of the main line. GitHub hangs each run of verified.yml on the tip, so that one can have more suites than fit in here.
OVERVIEW = """query($owner: String!, $name: String!) {
  repository(owner: $owner, name: $name) {
    pullRequests(states: OPEN, first: 100) { totalCount nodes { commits(last: 1) { nodes { commit { ...State } } } } }
    %s
  }
}
fragment State on Commit {
  oid
  status { context(name: "verified") { state description targetUrl } }
  checkSuites(first: 100) {
    totalCount nodes { id status conclusion updatedAt workflowRun { event workflow { name } } }
  }
}"""
# So many commits of the main line.
NEWEST = 30
# Of all attempts. If somebody runs only the failed jobs again, GitHub makes new checks for the others, too: with the
# times of the old ones, but without their notices.
NOTICES = """query($suite: ID!, $endCursor: String) {
  node(id: $suite) { ... on CheckSuite {
    checkRuns(first: 100, after: $endCursor, filterBy: {checkType: ALL}) {
      pageInfo { hasNextPage endCursor }
      nodes { name startedAt completedAt annotations(first: 100) { nodes { title message } } }
    }
  } }
}"""


def execution(check):
    """What the checks have in common that GitHub makes when a job has run once."""
    return check["name"], check["startedAt"], check["completedAt"]


def read_suite(suite, commit):
    """The run of a workflow, if this is one, and its checks."""
    def ended(it):
        return {"status": it["status"].lower(), "conclusion": it["conclusion"] and it["conclusion"].lower()}

    checks = [{"id": check["id"], "name": check["name"], "execution": execution(check),
               "check_suite": {"id": suite["databaseId"]}, **ended(check)} for check in suite["checkRuns"]["nodes"]]
    if len(checks) != suite["checkRuns"]["totalCount"]:
        raise SystemExit(f"a workflow has {suite['checkRuns']['totalCount']} jobs, and I only see {len(checks)}")
    if not (run := suite["workflowRun"]):
        return [], checks
    return [{"id": run["databaseId"], "check_suite_id": suite["databaseId"], "head_sha": commit,
             "event": run["event"], "created_at": run["createdAt"], "name": run["workflow"]["name"],
             "path": (run["file"] or {}).get("path", ""), **ended(suite)}], checks


def its_own(suites):
    """Without the runs that somebody starts by hand, or that a clock or another run starts. They say nothing about
    the commit."""
    return [suite for suite in suites
            if not suite["workflowRun"] or suite["workflowRun"]["event"] in ("push", "pull_request")]


def state_seen(suites, in_the_middle, state):
    """A short name for what GitHub shows. Another run, or another end of one, makes another name, and so does the next
    commit of the main line: whatever was stopped on this one is no fault then."""
    said = sorted([suite["id"], suite["status"], suite["conclusion"] or "", suite["updatedAt"]]
                  for suite in its_own(suites))
    return sha256(json.dumps([said, in_the_middle, state]).encode()).hexdigest()[:16]


def reference(commit, passed):
    return commit + ("-ok" if passed else "-other")


class GitHub:
    """What it says about commits, each asked only once."""

    def __init__(self):
        self.known, self.records, self.suites, self.shown = {}, {}, {}, {}
        self.missing_lists = set()
        self.missing_details = False
        self.survey, self.references, self.expiries = set(), set(), []

    def overview(self, commits):
        """The status `verified` of these commits, and of the heads of all open pull requests."""
        owner, name = GITHUB.split("/")[1:]
        asked = " ".join(f'c{number}: object(oid: "{commit}") {{ ...State }}' for number, commit in enumerate(commits))
        said = answers("graphql", "-f", f"owner={owner}", "-f", f"name={name}", "-f",
                       f"query={OVERVIEW % asked}")[0]["data"]["repository"]
        pulls = said.pop("pullRequests")
        if len(pulls["nodes"]) != pulls["totalCount"]:
            raise SystemExit(f"there are {pulls['totalCount']} pull requests, and I only see {len(pulls['nodes'])}")
        found = {}
        for commit in [*said.values(), *(pull["commits"]["nodes"][0]["commit"] for pull in pulls["nodes"])]:
            suites = commit["checkSuites"] or {"nodes": [], "totalCount": 0}
            if len(suites["nodes"]) == suites["totalCount"]:
                self.shown[commit["oid"]] = suites["nodes"]
            found[commit["oid"]] = (commit["status"] or {}).get("context") or {}
        self.survey = {reference(commit, current.get("state") == "SUCCESS") for commit, current in found.items()}
        return found

    def glance(self, commit):
        """Its suites as the overview has them, without a question if they are all there."""
        return self.shown[commit] if commit in self.shown else self.look(commit)

    def look(self, commit):
        """Its suites as the judgement sees them."""
        self.about(commit)
        return self.suites[commit]

    def about(self, commit):
        if commit not in self.known:
            owner, name = GITHUB.split("/")[1:]
            runs, checks, self.suites[commit] = [], [], []
            for page in answers("graphql", "--paginate", "-f", f"owner={owner}", "-f", f"name={name}",
                                "-f", f"commit={commit}", "-f", f"query={ABOUT}"):
                # GitHub doesn't know a merge that isn't pushed yet.
                for suite in ((page["data"]["repository"]["object"] or {}).get("checkSuites") or {}).get("nodes", ()):
                    self.suites[commit].append(suite)
                    its_run, its_checks = read_suite(suite, commit)
                    self.read_notices(suite["id"], its_run, its_checks)
                    runs += its_run
                    checks += its_checks
            self.known[commit] = runs, checks
        return self.known[commit]

    def read_notices(self, suite, runs, checks):
        """What the jobs of one workflow have left out, and which of them its limit has ended. Those that this asks
        about have ended, so it can't change any more."""
        decided = [check for check in checks if check["name"] in DECIDERS and check["conclusion"] == "success"]
        cancelled = [check for check in checks if check["conclusion"] == "cancelled"]
        if not decided and not cancelled:
            return
        said = {}
        for page in answers("graphql", "--paginate", "-f", f"suite={suite}", "-f", f"query={NOTICES}"):
            for check in page["data"]["node"]["checkRuns"]["nodes"]:
                said.setdefault(execution(check), []).extend(check["annotations"]["nodes"])
        for check in decided:
            self.records[check["id"]] = [json.loads(note["message"]) for note in said.get(check["execution"], ())
                                         if note["title"] == RECORD]
        # GitHub calls it cancelled, as if somebody only had to ask again.
        late = [check for check in cancelled if any(note["message"].startswith(AT_ITS_LIMIT)
                                                    for note in said.get(check["execution"], ()))]
        for it in late and late + [run for run in runs if run["conclusion"] == "cancelled"]:
            it["conclusion"] = "timed_out"

    def record(self, check):
        if not self.records[check]:
            self.missing_details = True
        return self.records[check]

    def with_status(self, commits):
        """Those of at most 100 commits that have the status `verified`, in one question."""
        if not commits:
            return []
        owner, name = GITHUB.split("/")[1:]
        asked = " ".join(f'c{number}: object(oid: "{commit}") {{ ... on Commit {{ status {{ context(name: "{NAME}") '
                         "{ state } } } }" for number, commit in enumerate(commits))
        query = f'{{ repository(owner: "{owner}", name: "{name}") {{ {asked} }} }}'
        said = answers("graphql", "-f", f"query={query}")[0]["data"]["repository"]
        return [commit for number, commit in enumerate(commits)
                if (((said[f"c{number}"] or {}).get("status") or {}).get("context") or {}).get("state") == "SUCCESS"]

    def has_status(self, commit):
        passed = bool(self.with_status([commit]))
        self.references.add(reference(commit, passed))
        return passed

    def compare(self, commit, run, checks):
        """What is wrong with the lists of the tests that the jobs of this run have run."""
        # Then these lists were compared there, and they may have expired.
        if any(check["name"] == COMPARED and check["conclusion"] == "success" for check in checks):
            return []
        # What runs for a pull request is its merge with the main line, so a job can come from either.
        jobs = {name: job for at in (line()[0], commit)
                for name, job in with_lists(git("show", f"{at}:{WORKFLOWS}{LISTS}") + "\n").items()}
        said = github(f"actions/runs/{run['id']}/artifacts?per_page=100")[0]
        if len(said["artifacts"]) != said["total_count"]:
            raise SystemExit(f"a run has {said['total_count']} artifacts, and I only see {len(said['artifacts'])}")
        lists, left_out, wrong = lists_of(checks, jobs, said["artifacts"], self.missing_lists)
        for artifact in said["artifacts"]:
            if artifact["id"] in lists.values():
                # No expiry means another observation is needed at the next completion.
                try:
                    end = datetime.fromisoformat(artifact["expires_at"])
                    self.expiries.append(int(end.timestamp()) if end.tzinfo else 0)
                except (KeyError, ValueError, TypeError):
                    self.expiries.append(0)
        return wrong or everywhere({job: zipped(number) for job, number in lists.items()}, left_out)

    def judge(self, commit, event, expected, only=False):
        """All about this commit, or `only` about the expected workflows."""
        runs, checks = self.about(commit)
        if only:
            suites = {run["check_suite_id"] for run in runs if run["path"] in expected}
            runs = [run for run in runs if run["path"] in expected]
            checks = [check for check in checks if check["check_suite"]["id"] in suites]
        known = {check["check_suite"]["id"] for check in checks}
        if any(run["check_suite_id"] not in known for run in runs):
            self.missing_details = True
        return list(judge(commit, event, expected, runs, checks, self.record, self.has_status,
                          lambda run, checks: self.compare(commit, run, checks)))


def zipped(artifact):
    return subprocess.run(["gh", "api", f"{GITHUB}/actions/artifacts/{artifact}/zip"], check=True,
                          capture_output=True).stdout


def everywhere(lists, left_out):
    """What campaigns.py of the main line says about these lists, each a zip file."""
    with tempfile.TemporaryDirectory() as folder:
        for job, content in lists.items():
            with ZipFile(BytesIO(content)) as packed:
                packed.extractall(Path(folder, "ran", f"ran-{job}"))
        script = Path(folder, SCRIPTS, "campaigns.py")
        script.parent.mkdir(parents=True)
        script.write_text(git("show", f"{line()[0]}:{SCRIPTS}/campaigns.py"))
        ran = subprocess.run([sys.executable, "-I", script, "everywhere", Path(folder, "ran"), *left_out], cwd=folder,
                             env={"PATH": os.environ["PATH"]}, capture_output=True, text=True, check=False)
    if ran.returncode == 0:
        return []
    said = [text for text in ran.stdout.splitlines() if not text.startswith("SKIPPED")]
    return [("failed", f"{LISTS}: {text}") for text in said or ["campaigns.py can't compare the lists of the tests"]]


# A pull request

def line():
    """The commits of the main line, the newest first."""
    return git("rev-list", "--first-parent", f"--max-count={FAR}", f"origin/{MAIN}").split()


def started_from(commit):
    """The commit of the main line that a branch has last taken in, also if the branch is merged since."""
    commits = line()
    if not git_says("merge-base", "--is-ancestor", commit, commits[0]):
        return git("merge-base", commits[0], commit)
    has_it, has_not = 0, len(commits)
    while has_not - has_it > 1:
        middle = (has_it + has_not) // 2
        if git_says("merge-base", "--is-ancestor", commit, commits[middle]):
            has_it = middle
        else:
            has_not = middle
    if has_not == len(commits):
        raise SystemExit(f"{commit[:9]} is too old")
    return git("merge-base", commits[has_not], commit)


def expected_of(commit):
    """The workflows that a pull request with this head starts."""
    files = changed(started_from(commit), commit)
    return {path for path, text in workflows(commit).items() if starts(text, "pull_request", files)}


def before_clean_merge(commit):
    """The branch before this commit, if this only takes in the main line, and git does the same alone. PAGE, README and
    ROWS may differ."""
    parents = git("rev-list", "--parents", "-n1", commit).split()[1:]
    if len(parents) != 2 or parents[1] not in line():
        return None
    merged = subprocess.run(["git", "-C", str(ROOT), "-c", "merge.conflictStyle=diff3", "merge-tree", "--write-tree",
                             "--name-only", "--no-messages", "-z", *parents],
                            capture_output=True, text=True, check=False)
    # 1 says that there are conflicts, and more that it could not merge at all.
    if merged.returncode > 1:
        return None
    tree, *conflicts = merged.stdout.split("\0")
    by_hand = {*conflicts, *different(tree, commit)} - {""}
    if not by_hand:
        return parents[0]
    if not by_hand <= {PAGE, README, ROWS} or not page_is_made(commit, parents[1]):
        return None
    if ROWS in by_hand and not rows_are_merged(commit, *parents):
        return None
    if README in by_hand:
        before, after = (git("show", f"{at}:{README}") for at in (tree, commit))
        # Without marks in the text, the conflict is about the file itself.
        if README in conflicts and not CONFLICT.search(before) or not nothing_is_lost(before, after):
            return None
    return parents[0]


def different(before, after):
    return git("diff-tree", "-r", "--name-only", "-z", before, after).split("\0")


def page_is_made(commit, main):
    """Whether PAGE is, byte for byte, what assurance.py makes of the files of this commit.

    What runs is the script of `main`, a commit of the main line. Nobody may have read the one of this commit, and
    whoever starts this has more rights than its author. So if the commit has other scripts, the answer is no."""
    if any(name.startswith(f"{SCRIPTS}/") and name.endswith(".py") for name in different(main, commit)):
        return False
    # A link could lead out of the folder.
    if any(not entry.startswith("100") for entry in git("ls-tree", "-r", "-z", commit).split("\0") if entry):
        return False
    with tempfile.TemporaryDirectory() as folder:
        for name, tree in (("scripts", f"{main}:{SCRIPTS}"), ("files", commit)):
            index = {**os.environ, "GIT_INDEX_FILE": f"{folder}/{name}.index"}
            git("read-tree", tree, env=index)
            git("checkout-index", "--all", f"--prefix={folder}/{name}/", env=index)
        return subprocess.run([sys.executable, "-B", f"{folder}/scripts/assurance.py", "check"], cwd=folder,
                              env={"PATH": os.environ["PATH"], "REPOSITORY": f"{folder}/files"}, capture_output=True,
                              check=False).returncode == 0


def plain(text):
    """The lines that are not empty. The cells of a table count without the space that prettier fills them up with."""
    for line in text.splitlines():
        if line.startswith("|"):
            line = "|".join(re.sub("-{3,}", "---", cell.strip()) for cell in line.split("|"))
        if line.strip():
            yield line


def versions(ours, base, theirs):
    """What has to come out of a conflict: a set for each line, of which exactly one has to be there. Or None, if
    somebody has to look at it."""
    ours, base, theirs = sides = [list(plain(side)) for side in (ours, base, theirs)]
    if all(line.startswith("|") for side in sides for line in side):
        # A row is known by its first cell.
        sides = [{line.split("|")[1]: line for line in side} for side in sides]
        if [len(side) for side in sides] != [len(ours), len(base), len(theirs)]:
            return None
    elif not base:
        # Both have written something new at the same place.
        return [{line} for line in ours + theirs]
    elif len(ours) == len(base) == len(theirs) and not any(
            line != old and line in base for side in (ours, theirs) for line, old in zip(side, base)):
        # Each line is where it was.
        sides = [dict(enumerate(side)) for side in sides]
    else:
        return None
    found = []
    for name in dict.fromkeys(name for side in sides for name in side):
        ours, base, theirs = (side.get(name) for side in sides)
        if ours == base or theirs == base or ours == theirs:
            line = theirs if ours == base else ours
            found += [{line}] if line else []
        elif not ours or not theirs:
            return None
        else:
            # Both have changed the same line, or have a new one of this name.
            found += [{ours, theirs}] if base else [{ours}, {theirs}]
    return found


CONFLICT = re.compile(r"(?ms)^<{7} [^\n]*\n(.*?)^\|{7}[^\n]*\n(.*?)^={7}\n(.*?)^>{7} [^\n]*(?:\n|\Z)")


def nothing_is_lost(merged, text):
    """Whether `text` solves the conflicts that git has left in `merged`, and is the same everywhere else. The order
    of the lines doesn't count."""
    left, outside = Counter(plain(text)), Counter(plain(CONFLICT.sub("", merged)))
    if not outside <= left:
        return False
    left -= outside
    for conflict in CONFLICT.finditer(merged):
        if (found := versions(*conflict.groups())) is None:
            return False
        for lines in found:
            if len(there := [line for line in lines if left[line]]) != 1:
                return False
            left.subtract(there)
    return not +left


def rows(text):
    """All that ROWS says, by kind and name, and how often it has each comment."""
    found = dict(Counter(("#", line) for line in text.splitlines() if line.startswith("#")))
    for kind, listed in tomllib.loads(text).items():
        if isinstance(listed, list):
            listed = [(row["id"] if "id" in row else row["name"], row) for row in listed]
        else:
            listed = listed.items()
        for name, row in listed:
            if (kind, name) in found:
                raise ValueError(f"{kind} {name} is there twice")
            # Python calls 1, 1.0 and True equal.
            found[kind, name] = repr(row)
    return found


def rows_are_merged(commit, ours, theirs):
    """Whether each row is as the only side has it that has changed it, or both have it, and none is lost or new."""
    # With two of them, nobody knows what was there before.
    if len(bases := git("merge-base", "--all", ours, theirs).split()) != 1:
        return False
    try:
        base, ours, theirs, now = (rows(git("show", f"{at}:{ROWS}")) for at in (*bases, ours, theirs, commit))
    except (subprocess.CalledProcessError, ValueError, KeyError, TypeError, AttributeError):
        return False
    for name in {*base, *ours, *theirs, *now}:
        old, our, their = (side.get(name) for side in (base, ours, theirs))
        if our != old != their and our != their or now.get(name) != (their if our == old else our):
            return False
    return True


def judge_head(commit, judgement):
    """The commit that counts, how many clean merges came after it, and what is missing for a yes.

    Without a yes this is the newest one on which anything has run."""
    merges, tried = 0, []
    while True:
        wrong = judgement(commit)
        tried.append((commit, merges, wrong))
        kinds = {kind for kind, _ in wrong}
        if not wrong or "failed" in kinds:
            return tried[-1]
        if not (before := before_clean_merge(commit)):
            return next((it for it in tried if any(kind != "absent" for kind, _ in it[2])), tried[-1])
        commit, merges = before, merges + 1


# The main line

def needed_by(commit, commits):
    """The runs that say whether this commit of the main line is good: for each workflow the last commit that starts
    it. And the workflows without one."""
    listed = {path for path, text in workflows(commit).items() if filters(text, "push") is not None}
    needed, here = {}, commits.index(commit)
    for at, before in zip(commits[here:], commits[here + 1:]):
        if not (rest := listed - needed.keys()):
            break
        files = changed(before, at)
        for path in rest:
            text = subprocess.run(["git", "-C", str(ROOT), "show", f"{at}:{path}"], capture_output=True, text=True,
                                  check=False).stdout
            if text and starts(text, "push", files):
                needed[path] = at
    return needed, listed - needed.keys()


def judge_line(commit, commits, judgement):
    """`judgement` takes a commit, its workflows, and whether only these count."""
    needed, never = needed_by(commit, commits)
    wrong = [("missing", f"{path.removeprefix(WORKFLOWS)} has never run") for path in sorted(never)]
    for at in sorted({commit, *needed.values()}, key=commits.index):
        paths = {path for path, its in needed.items() if its == at}
        for kind, text in judgement(at, paths, at != commit):
            wrong.append((kind, text if at == commit else f"{text}, at {at[:9]}"))
    return wrong


def replaced(keep, commits, unfinished, verified):
    """The unfinished runs that no commit needs: not the tip, nor one of `keep`, unless a later one is `verified`."""
    last = min((commits.index(commit) for commit in verified), default=len(commits))
    wanted = {commits[0], *keep} & set(commits[:last])
    needed = {(path, at) for commit in wanted for path, at in needed_by(commit, commits)[0].items()}
    return [run for run in unfinished
            if run["head_sha"] in commits and (run["path"], run["head_sha"]) not in needed]


# The commands

def tell(yes, no, wrong):
    print(yes if not wrong else "\n".join([no, *(f"  {text}" for _, text in wrong)]))
    return 1 if wrong else 0


def head(commit):
    if commit in line():
        raise SystemExit(f"{commit[:9]} is on the main line already")
    said = GitHub()
    counts, merges, wrong = judge_head(
        commit, lambda commit: said.judge(commit, "pull_request", expected_of(commit)))
    after = f", and {merges} clean merges of the main line after it" if merges else ""
    return tell(f"verified: {counts[:9]}{after}", f"not verified: {counts[:9]}{after}", wrong)


def on_the_line(commit):
    commits = line()
    if commit not in commits:
        print(f"{commit[:9]} is not on the main line, so no complete run of GitHub's covers it. What counts there is "
              "the list of tests that its lane has run.")
        return 3
    said = GitHub()
    wrong = judge_line(commit, commits, lambda at, paths, only: said.judge(at, "push", paths, only))
    if wrong and (later := said.with_status(commits[:commits.index(commit)][-100:])):
        print(f"{commit[:9]} is covered by {later[-1][:9]}, which contains it and is verified. Take that one.")
    return tell(f"verified: {commit[:9]} of the main line", f"not verified: {commit[:9]} of the main line", wrong)


def waits_for(suites):
    if running := sorted({suite["workflowRun"]["workflow"]["name"] for suite in its_own(suites)
                          if suite["workflowRun"] and suite["status"] != "COMPLETED"}):
        return f"waits for {', '.join(running)}"[:140]
    return None


def needs(commit, commits):
    """The commits with the runs that count for this one."""
    return sorted({commit, *needed_by(commit, commits)[0].values()}) if commit in commits else [commit]


def last_seen(status):
    return (status.get("targetUrl") or "").rpartition("#")[2]


def write_status(said, commit, commits, previous=None):
    said.missing_lists.clear()
    said.missing_details = False
    said.references.clear()
    said.expiries.clear()
    if text := waits_for(said.look(commit)):
        return say(commit, "pending", text, previous=previous)
    if commit in commits:
        wrong = judge_line(commit, commits, lambda at, paths, only: said.judge(at, "push", paths, only))
    else:
        wrong = said.judge(commit, "pull_request", expected_of(commit))
    in_the_middle = commit in commits[1:]
    state = state_of(wrong, in_the_middle)
    # Bind the verdict to the suites this judgement saw. A previous status can have changed since then.
    suites = [suite for at in needs(commit, commits) for suite in said.look(at)]
    seen = state_seen(suites, in_the_middle, state.upper())
    # A job can still be waiting inside a completed suite. It and its list can arrive without a suite change.
    if said.missing_lists:
        seen += "-lists"
    elif any(kind == "waiting" or kind == "missing" and said.missing_details for kind, _ in wrong):
        seen += "-waiting"
    else:
        # A previous commit that justifies skipped jobs can lose its status. A test list can expire.
        seen += "".join("~" + ref for ref in sorted(said.references))
        if said.expiries:
            seen += "~" + str(min(said.expiries))
    # A workflow can be missing only because its turn hasn't come.
    order = [text for wanted in ("failed", "waiting", "missing", "absent") for kind, text in wrong if kind == wanted]
    if state == "pending" and in_the_middle:
        text = "has no complete run of its own, a later commit covers it"
    else:
        more = f" (and {len(order) - 1} more)" if len(order) > 1 else ""
        text = f"{order[0][:139 - len(more)]}{more}" if order else "all that it needs has passed"
    return say(commit, state, text, seen, previous)


def write_what_has_changed():
    """The status of each commit that has another state than the one that its status is about.

    GitHub drops most runs of verified.yml, and the next one judges for them. So this never asks which commit it was
    started for, and it doesn't go by the time of the status: something can end while a run judges. See
    verified_runs.spock."""
    said, commits, failed = GitHub(), line(), []
    found = said.overview(commits[:NEWEST])
    git("fetch", "--quiet", "origin", *(commit for commit in found if commit not in commits))
    for commit, status in found.items():
        try:
            write_if_changed(said, commit, commits, status)
        except (subprocess.CalledProcessError, SystemExit) as error:
            # After this one, each question would be another refusal.
            if "rate limit" in (why := getattr(error, "stderr", "") or str(error)).lower():
                raise
            failed.append(f"{commit[:9]}: can't tell, {why.strip()}")
    print(*failed, sep="\n", end="\n" if failed else "")
    return 2 if failed else 0


def write_if_changed(said, commit, commits, status):
    suites = [suite for at in needs(commit, commits) for suite in said.glance(at)]
    if not its_own(suites):
        return
    if text := waits_for(said.glance(commit)):
        return say(commit, "pending", text, previous=status)
    seen, *conditions = last_seen(status).split("~")
    if (seen != state_seen(suites, commit in commits[1:], status.get("state"))
            or any(not current(said, condition) for condition in conditions)):
        write_status(said, commit, commits, status)


def current(said, condition):
    # Outside the survey, ask again. An expired list also needs a fresh verdict.
    if condition.isdecimal() and len(condition) <= 12:
        return time.time() < int(condition)
    return condition in said.survey


def state_of(wrong, in_the_middle):
    """What GitHub shows. A commit in the middle of others has lost its runs to a later one, and that is no fault."""
    kinds = {kind for kind, _ in wrong}
    if not wrong:
        return "success"
    return "failure" if "failed" in kinds or not in_the_middle and "waiting" not in kinds else "pending"


def say(commit, state, text, seen="", previous=None):
    """`seen` is what this is about. It is empty as long as something runs."""
    if previous and (previous.get("state"), previous.get("description"), last_seen(previous)) == (
            state.upper(), text, seen):
        return 0
    link = f"https://github.com/{GITHUB.partition('/')[2]}/commit/{commit}/checks#{seen}"
    github(f"statuses/{commit}", "-f", f"state={state}", "-f", f"context={NAME}", "-f", f"description={text}",
           "-f", f"target_url={link}")
    print(f"{commit[:9]} {state}: {text}")
    return 0


def since(commit):
    commits = line()
    found = GitHub().with_status(commits[commits.index(commit) + 1:][:100])
    print(*found[:1])
    return 0 if found else 1


def print_replaced(keep):
    commits = line()
    said = GitHub()
    runs = [run for page in github(f"actions/runs?branch={MAIN}&event=push&per_page=100")
            for run in page["workflow_runs"] if run["status"] != "completed"]
    for run in replaced(keep, commits, runs, said.with_status(commits[:100])):
        print(run["id"], run["status"], run["head_sha"][:9], run["name"], sep="\t")
    return 0


def main(words):
    match words:
        case ["controls"]:
            sys.dont_write_bytecode = True
            from verified_controls import controls
            return controls()
        case ["status"]:
            return write_what_has_changed()
        case [("head" | "line" | "status" | "since" | "replaced") as command, *named] if named or command == "replaced":
            commits = [git("rev-parse", "--verify", f"{name}^{{commit}}") for name in named]
            if command == "replaced":
                return print_replaced(commits)
            does = {"head": head, "line": on_the_line, "since": since,
                    "status": lambda commit: write_status(GitHub(), commit, line())}[command]
            return max(does(commit) for commit in commits)
        case _:
            raise SystemExit(__doc__)


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except subprocess.CalledProcessError as error:
        print(f"can't tell, this has failed: {' '.join(error.cmd)}\n{error.stderr.strip()}")
        sys.exit(2)
