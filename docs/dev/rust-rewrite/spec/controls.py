"""Plants bugs in copies of the Rust workspace, one at a time in each. `kani_controls.py` does that for the
proofs and `planted_bugs.py` for the tests. They say what the bugs are, and what counts as caught."""

import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from queue import SimpleQueue

import campaigns

# The rights of the programs in the database. A bug can be in them too.
ROLES = campaigns.WORKSPACE.parent / "testdata/roles"


def planted(text, edits):
    for old, new in edits:
        if text.count(old) != 1:
            raise SystemExit(f"`{old}` is {text.count(old)} times in the code, so this control needs a change")
        text = text.replace(old, new)
    return text


@contextmanager
def with_bug(path, edits):
    """The file has the bug for as long as this lasts."""
    original = path.read_text()
    try:
        path.write_text(planted(original, edits))
        yield
    finally:
        path.write_text(original)


@contextmanager
def copies(count, *builds):
    """Copies of the workspace, with these folders of `target`, and of the roles, beside links to all else
    that the repository has."""
    def other_builds(folder, names):
        return set(names) - set(builds) if Path(folder) == campaigns.WORKSPACE / "target" else ()

    with tempfile.TemporaryDirectory() as scratch:
        made = []
        for number in range(count):
            here = Path(scratch) / str(number)
            here.mkdir()
            for entry in campaigns.WORKSPACE.parent.iterdir():
                if entry != campaigns.WORKSPACE and entry.name != ROLES.parent.name:
                    (here / entry.name).symlink_to(entry)
            (here / ROLES.parent.name).mkdir()
            for entry in ROLES.parent.iterdir():
                if entry != ROLES:
                    (here / ROLES.parent.name / entry.name).symlink_to(entry)
            shutil.copytree(ROLES, here / ROLES.parent.name / ROLES.name)
            made.append(shutil.copytree(campaigns.WORKSPACE, here / campaigns.WORKSPACE.name,
                                        symlinks=True, ignore=other_builds))
        yield made


def part_of(bugs, part):
    """`part` is K/N: every Nth from the Kth on, so that each machine gets as many as the others."""
    first, step = map(int, part.split("/"))
    if not (mine := bugs[first - 1::step]):
        raise SystemExit("no bug is planted in this part")
    return mine


def each(bugs, refused, workspaces):
    """`refused(bug, workspace)` for each bug, as many at a time as there are copies."""
    free = SimpleQueue()
    for workspace in workspaces:
        free.put(workspace)

    def one(bug):
        workspace = free.get()
        try:
            return refused(bug, workspace)
        finally:
            free.put(workspace)

    with ThreadPoolExecutor(len(workspaces)) as pool:
        return list(pool.map(one, bugs))


def verdict(names, caught):
    """Prints which bugs were not caught. Returns the exit code."""
    wrong = [name for name, one in zip(names, caught, strict=True) if not one]
    print(*(["", "Not as predicted:", *wrong] if wrong else
            [f"Each of the {len(names)} was refused, for the reason that was predicted."]), sep="\n")
    return 1 if wrong else 0
