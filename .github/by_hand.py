#!/usr/bin/env python3
"""The jobs of rust.yml that by-hand.yml starts, for the names that somebody has given.

    by_hand.py "test-pg drive-pg"    prints `,drive-pg,test-pg,` with the jobs that these need, too

A job that runs by hand has `asked(its name)` as its condition, or as the first part of it. In any other run nobody
has named a job, and then that is true. verified_controls.py checks that no job forgets it.
"""

import re
import sys
from pathlib import Path

from limits import jobs_of

RUST = Path(__file__).resolve().parent / "workflows/rust.yml"


def asked(job):
    return f"(!inputs.jobs || contains(inputs.jobs, ',{job},'))"


def condition(text):
    """The `if:` of a job, in one line."""
    found = re.search(r"(?m)^    if:(.*(?:\n      .*)*)", text)
    return " ".join(found[1].removeprefix(" >-").split()) if found else ""


def is_asked(job, condition):
    """Whether the job only runs if it is asked for, whatever else has to be true."""
    own, _, more = condition.partition(" && ") if condition != asked(job) else (condition, "", "")
    return own == asked(job) and "||" not in more


def by_hand(text):
    """The jobs of this workflow that can run by hand, each with those that it needs."""
    def needs(lines):
        found = re.search(r"(?m)^    needs:((?: .*)?(?:\n      - .*)*)", lines)
        return re.findall(r"\w[\w-]*", found[1]) if found else []

    return {job: needs(lines) for job, lines in jobs_of(text) if job and is_asked(job, condition(lines))}


def chosen(names, jobs):
    """These jobs and all that they need, as rust.yml takes them."""
    if not names:
        raise SystemExit("Name at least one job of rust.yml, with spaces between them. There are:\n  "
                         + "\n  ".join(jobs))
    todo, found = list(names), set()
    while todo:
        if (job := todo.pop()) not in jobs:
            raise SystemExit(f"rust.yml has no job `{job}` that runs by hand. There are:\n  " + "\n  ".join(jobs))
        if job not in found:
            found.add(job)
            todo += jobs[job]
    return f",{','.join(sorted(found))},"


if __name__ == "__main__":
    print(chosen(" ".join(sys.argv[1:]).split(), by_hand(RUST.read_text())))
