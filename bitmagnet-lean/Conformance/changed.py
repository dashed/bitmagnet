"""Compare complete changed-verdict schedules with the Lean functions, one input per line.

From bitmagnet-lean, run python3 -IB Conformance/changed.py MODE DIR lake env lean.
MODE is queue, mixed, split, or all. DIR is the fresh SPOCK_TRACE_DIR of the selected tests.
"""

import json
import subprocess
import sys
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate JSON key")
    return result


def decode(line):
    return json.loads(line, object_pairs_hook=unique)


def encode(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))


def read(path, size):
    lines = path.read_text().splitlines()
    require(len(lines) == size, f"{path.name} requires {size} observations")
    return [decode(line) for line in lines]


def schedules():
    """Only inputs to TestDeferredQueueObservations, independent of the states that came back."""
    pending = ["Pending", 0, False]
    retry = ["Retry", 1, False]
    changed = ["poll", "Changed", "Accepted"]
    current = ["poll", "Current", "Accepted"]
    error = ["poll", "Broken", "Accepted"]
    due = ["due"]
    for name, seed in (("pending", pending), ("retry", retry), ("retry-zero", ["Retry", 0, False])):
        yield name, seed, [changed, current, due, current]
    yield "expired", ["Retry", 1, True], [current]
    yield "expires", retry, [changed, ["expires"], current, due, current]
    yield "ordinary", pending, [error]
    yield "exhausted", retry, [error]
    yield "twice", retry, [changed, due, changed, due, current]
    for fate in ("LostBefore", "RolledBack", "LostAfter"):
        wait = [current, due] if fate == "LostAfter" else []
        yield fate, retry, [["poll", "Changed", fate], *wait, current]


def queue(folder):
    folder = folder / "deferred_jobs"
    require({p.stem for p in folder.glob("*.jsonl")} == {n for n, _, _ in schedules()}, "wrong queue runs")
    empty = dict(status="Vacant", retries=0, expired=False, pause="Ready", problem="Clear",
                 calls=0, ran=0, intact=True, child=False)
    for name, seed, actions in schedules():
        start, *rows = read(folder / f"{name}.jsonl", len(actions) + 2)
        require(encode(start) == encode({"state": empty}), f"bad initial queue in {name}")
        for row, step in zip(rows, [["seed", *seed], *actions], strict=True):
            state = row["state"]
            require(encode(row) == encode(dict(state=state, action=step[0], args=step[1:])),
                    f"wrong step in {name}")
        yield name, ["queue", *seed, actions], [row["state"] for row in rows]


def mixed(folder):
    fixed = [(True, "none"), (False, "queue_jobs"), (False, "torrent_contents"), (False, "none")]
    domain = {(stale, fault) for stale in (False, True) for fault in ("none", "queue_jobs", "torrent_contents")}
    for file, count in (("changed_batch", 4), ("changed_generated", 96)):
        inputs = []
        for n, row in enumerate(read(folder / f"{file}.jsonl", count), 1):
            stale, fault = row.pop("stale"), row.pop("fault")
            require(type(stale) is bool and (stale, fault) in domain, "invalid mixed input")
            inputs.append((stale, fault))
            yield f"{file}/{n}", ["mixed", stale, fault], row
        require(inputs == fixed if file == "changed_batch" else set(inputs) == domain,
                f"incomplete schedules in {file}")


def split(folder):
    """Project the first settlement. ChangedReply checks every action through the final empty poll."""
    ack, lost, undo = "Acknowledged", "ReplyLost", "RolledBack"
    restarts = [(ack, ack), (ack, lost), (ack, undo), (lost, ack), (undo, ack)] * 4
    handoffs = [(ack, lost), (ack, ack)]
    fields = "parent retries child shape other kind blocked audited report".split()
    schema = dict.fromkeys(fields, str) | dict(persist=str, seen=int, retries=int, version=int, notes=int,
                                            blocked=bool, audited=bool)
    for name, schedules_, suffix in (
        ("changed_rust", restarts, "Restart Ready Reclaim Rewrite Finish Empty"),
        ("changed_handoff", handoffs, "Future StandbyWait GoTakes Drained"),
    ):
        for n, (steps, ends) in enumerate(zip(read(folder / f"{name}.jsonl", len(schedules_)),
                                             schedules_, strict=True), 1):
            actions = [None, "Compared", "Persist", "Settle", *suffix.split()]
            label = f"{name}/{n}"
            require(type(steps) is list and len(steps) == len(actions), f"{label}: wrong schedule length")
            for i, (step, action) in enumerate(zip(steps, actions, strict=True)):
                place = f"{label} step {i}"
                keys = {"state"} if i == 0 else {"state", "action"}
                if i in (2, 3):
                    keys.add("params")
                require(type(step) is dict and step.keys() == keys, f"{place}: wrong step fields")
                if i:
                    require(step["action"] == action, f"{place}: wrong action")
                if i in (2, 3):
                    require(step["params"] == [ends[i - 2]], f"{place}: wrong commit fate")
                state = step["state"]
                require(type(state) is dict and state.keys() == schema.keys(), f"{place}: wrong state fields")
                for key, kind in schema.items():
                    require(type(state[key]) is kind, f"{place}: wrong type for {key}")
                require(state["seen"] == i, f"{place}: out of order")
            before, after = steps[2]["state"], steps[3]["state"]
            require(before["other"] == after["other"] and after["persist"] == ends[0], "persist drift")
            require(steps[-1]["state"]["report"] == "Empty", "missing final empty poll")
            yield label, ["split", *ends], {k: after[k] for k in fields}


def compare(cases, output):
    require(bool(cases) and len(output) == len(cases), "missing or extra Lean answers")
    for (name, _, actual), line in zip(cases, output, strict=True):
        require(encode(decode(line)) == encode(actual), f"Lean disagrees at {name}")


def controls(cases, output):
    """A missing or malformed answer cannot stand in for a disagreement on the chosen field."""
    for name in ("pending", "changed_batch/1", "changed_rust/1"):
        at, = [i for i, (label, _, _) in enumerate(cases) if label == name]
        _, request, observed = cases[at]
        altered = decode(encode(observed))
        if name == "pending":
            altered[1]["pause"] = "Ready"
        elif name == "changed_batch/1":
            altered["jobs"] = 1
        else:
            altered["child"] = "absent"
        probe = cases.copy()
        probe[at] = name, request, altered
        try:
            compare(probe, output)
        except ValueError as error:
            if str(error) != f"Lean disagrees at {name}":
                raise
            print(f"Refused an altered observation at {name}")
        else:
            raise ValueError(f"altered {name} passed")


def run(mode, folder, compiler):
    readers = {"queue": queue, "mixed": mixed, "split": split}
    chosen = readers.values() if mode == "all" else (readers[mode],)
    cases = [case for reader in chosen for case in reader(folder)]
    requests = "".join(encode(request) + "\n" for _, request, _ in cases)
    require(bool(compiler) and bool(requests), "compiler and observations required")
    command = [*compiler, "-DwarningAsError=true", "-DautoImplicit=false", "--run",
               "Conformance/ChangedVerdict.lean"]
    result = subprocess.run(command, text=True, input=requests, stdout=subprocess.PIPE, check=True, timeout=120)
    output = result.stdout.splitlines()
    compare(cases, output)
    if mode == "all":
        require(len(cases) == 133, "incomplete comparison")
        controls(cases, output)
    print(f"Changed verdict {mode} matches {len(cases)} complete comparisons")


if __name__ == "__main__":
    run(sys.argv[1], Path(sys.argv[2]), sys.argv[3:])
