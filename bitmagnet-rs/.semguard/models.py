#!/usr/bin/env python3
"""Runs three of Semguard's own rules for Spock over our models: none is empty, none has a hole `_`, and nothing that
a model states is just `true`.

Semguard 0.11 drops a file with a `test` block, and says nothing about it. So this works on copies without these
blocks. Each copy ends with one fault of each kind, and all of them have to be found: that shows for each file that it
was read to its end, and that the rules work.
"""

import re
import shutil
import sys
import tempfile
from pathlib import Path

sys.dont_write_bytecode = True
from check import ROOT, run

MODELS = ROOT.parent / "docs/dev/rust-rewrite/spec"
TEST = re.compile(r"^test \w+ \{.*?^\}$", re.M | re.S)
CONFIG = '[project]\nlanguages = ["spock"]\n\n[rules]\npacks = ["spock"]\n'
FAULTS = {
    "spock/no-empty-model": "model PlantedEmpty {}",
    "spock/no-trivially-true-invariant": "fn planted_true(state: Int) -> Bool { true }",
    "spock/no-hole": "fn planted_hole(state: Int) -> Bool { _ }",
}
# A model that only a driver uses shows this to spock, and it says `true` on purpose.
ON_PURPOSE = "is_only_for_tests"


def without_tests(text):
    """The same lines, but those of a `test` block are empty."""
    return TEST.sub(lambda block: "\n" * block[0].count("\n"), text)


def main():
    semguard = shutil.which(sys.argv[1] if len(sys.argv) > 1 else "semguard") or sys.exit("semguard is not here")
    models = {file.name: without_tests(file.read_text()) for file in sorted(MODELS.glob("*.spock"))}
    wrong = [] if models else ["there are no models"]
    wrong += [f"{name}: cannot take out all of its tests" for name, text in models.items()
              if re.search(r"^test\b", text, re.M)]
    with tempfile.TemporaryDirectory() as folder:
        copy = Path(folder)
        (copy / "semguard.toml").write_text(CONFIG)
        for name, text in models.items():
            (copy / name).write_text(text.rstrip("\n") + "\n" + "\n".join(FAULTS.values()) + "\n")
        report = run(semguard, copy)
    missed = {(name, rule) for name in models for rule in FAULTS}
    for violation in report["violations"]:
        rule, name, line = violation["rule"], violation["file"], violation["line"]
        if rule not in FAULTS or violation["bindings"].get("Name") == ON_PURPOSE:
            continue
        if line > len(models[name].rstrip("\n").splitlines()):
            missed.discard((name, rule))
        else:
            wrong.append(f"{rule}: {name}:{line}")
    wrong += [f"{rule}: doesn't find its fault at the end of {name}" for name, rule in sorted(missed)]
    if wrong:
        sys.exit("\n".join(wrong))
    print(f"{len(FAULTS)} rules hold in {len(models)} models, and find the faults that are planted in each.")


if __name__ == "__main__":
    main()
