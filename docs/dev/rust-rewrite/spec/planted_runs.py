#!/usr/bin/env python3
"""When each list of planted bugs last ran on the main line, from what GitHub knows of planted-bugs.yml.

    planted_runs.py next     the lists whose turn it is tonight, at most a sixth of all, and none if many jobs wait
    planted_runs.py late     says which lists have had no good run in the last 14 days
    planted_runs.py fail     the same, and fails if there is one, or if GitHub gives no answer

planted-nightly.yml starts the first and ends with the last. The job of the matrix in rust.yml runs `late` for
each pull request, which only warns: that a list is late is no fault of the change.

Only runs on the main line count, because a branch can have other code. A list that is new has 14 days too.
"""

import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import planted_bugs

REPOSITORY = os.environ.get("GITHUB_REPOSITORY", "dashed/bitmagnet")
MAIN, WORKFLOW, TITLE = "alberto/my-fork", "planted-bugs.yml", "Planted bugs, "
# So each list has its turn within a week, however many there are. All of them share six machines.
NIGHTS = 6
# No list runs again before a week is over, and each has two chances before it is late.
AGAIN, LATE = timedelta(days=6, hours=12), timedelta(days=14)
# If more jobs than this wait for a machine, no list runs tonight. They wait for people, and a list can wait a day.
MANY = 40


def asked(*what):
    done = subprocess.run(["gh", "api", *what], capture_output=True, text=True)
    if done.returncode:
        raise SystemExit(f"GitHub gives no answer: {done.stderr.strip()}")
    return json.loads(done.stdout)


def when(text):
    return datetime.fromisoformat(text)


def lists():
    return sorted(path.stem for path in planted_bugs.LISTS.glob("*.toml"))


def runs(now):
    """{list: [(when it was started, how it ended)]} of the last weeks, the newest first."""
    since = (now - LATE - timedelta(days=1)).date().isoformat()
    pages = asked(f"repos/{REPOSITORY}/actions/workflows/{WORKFLOW}/runs?branch={MAIN}&created=>={since}"
                  "&per_page=100", "--paginate", "--slurp")
    found = {}
    for run in (run for page in pages for run in page["workflow_runs"]):
        if run["display_title"].startswith(TITLE):
            found.setdefault(run["display_title"].removeprefix(TITLE), []).append(
                (when(run["created_at"]), run["conclusion"]))
    return {name: sorted(each, reverse=True) for name, each in found.items()}


def waiting():
    """How many jobs of the repository wait for a machine. It stops counting when it's too many."""
    count = 0
    for status in ("in_progress", "queued"):
        for page in asked(f"repos/{REPOSITORY}/actions/runs?status={status}&per_page=100", "--paginate", "--slurp"):
            for run in page["workflow_runs"]:
                jobs = asked(f"repos/{REPOSITORY}/actions/runs/{run['id']}/jobs?per_page=100", "--paginate", "--slurp")
                count += sum(job["status"] == "queued" for one in jobs for job in one["jobs"])
                if count > MANY:
                    return count
    return count


def tonight(names, found, now):
    """Those whose last run is the longest ago, whatever it said: one that fails must not take each night. A run
    that somebody has cancelled is none."""
    last = {name: max((at for at, ended in found.get(name, []) if ended != "cancelled"), default=None)
            for name in names}
    due = [name for name in names if last[name] is None or now - last[name] > AGAIN]
    never = datetime.min.replace(tzinfo=timezone.utc)
    return sorted(due, key=lambda name: (last[name] or never, name))[:-(-len(names) // NIGHTS)]


def new_ones(names, now):
    """Those that have come to the main line in these 14 days, or are still in a pull request.

    One question for all of them: each pull request asks, and all jobs of the repository share a limit."""
    if not names:
        return set()
    folder = planted_bugs.LISTS.relative_to(planted_bugs.campaigns.WORKSPACE.parent)
    owner, _, repository = REPOSITORY.partition("/")
    before = " ".join(f'list{number}: history(path: "{folder}/{name}.toml", until: "{(now - LATE).isoformat()}", '
                      "first: 1) { totalCount }" for number, name in enumerate(names))
    said = asked("graphql", "-f", f'query=query {{ repository(owner: "{owner}", name: "{repository}") {{ '
                                  f'object(expression: "{MAIN}") {{ ... on Commit {{ {before} }} }} }} }}')
    commits = said["data"]["repository"]["object"]
    return {name for number, name in enumerate(names) if not commits[f"list{number}"]["totalCount"]}


def ago(days):
    return ("today", "yesterday")[days] if days < 2 else f"{days} days ago"


def standing(names, found, now):
    """(a row for each list, those that are late)"""
    rows, late = [], []
    last_good = {name: next((at for at, ended in found.get(name, []) if ended == "success"), None) for name in names}
    new = new_ones([name for name in names if not last_good[name]], now)
    for name in names:
        good = last_good[name]
        is_late = (now - good > LATE) if good else name not in new
        last = next(iter(found.get(name, [])), None)
        says = ago((now - good).days) if good else "none in 14 days" if is_late else "none yet, and it is new"
        rows.append((name, says, (last[1] or "it is running or waiting") if last else "", "**late**" if is_late else ""))
        late += [name] if is_late else []
    return rows, late


def main():
    command, now = (sys.argv[1:] + [""])[0], datetime.now(timezone.utc)
    if command not in ("next", "late", "fail") or len(sys.argv) != 2:
        sys.exit(__doc__)
    try:
        found = runs(now)
        if command == "next":
            due = tonight(lists(), found, now)
            if due and waiting() > MANY:
                # Whoever reads the lists from here gets none.
                print(f"::notice title=Planted bugs::More than {MANY} jobs wait for a machine, so no list runs "
                      "tonight.", file=sys.stderr)
                return 0
            print(*due, sep="\n")
            return 0
        rows, late = standing(lists(), found, now)
    except SystemExit as why:
        if command != "late":
            raise
        print(f"::warning title=Planted bugs::{why}")
        return 0
    table = "\n".join(["| list | last good run | last run | |", "| --- | --- | --- | --- |",
                       *(f"| {' | '.join(row)} |" for row in rows)])
    print(table)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as file:
            print("### Planted bugs on the main line", "", table, sep="\n", file=file)
    if late:
        print(f"::{'error' if command == 'fail' else 'warning'} title=Planted bugs::No good run in the last 14 days, so "
              f"nothing shows that the checks still notice these bugs: {', '.join(late)}")
    return 1 if late and command == "fail" else 0


if __name__ == "__main__":
    sys.exit(main())
