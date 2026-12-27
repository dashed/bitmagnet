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
# Only indented lines and blank lines belong to a formatted top-level block.
# Never erase a following model when a test has no closing brace.
BLOCK = r" (\w+) \{\n(?:[ \t].*\n|\n)*\}$"
TEST = re.compile("^test" + BLOCK, re.M)
MODEL = re.compile("^model" + BLOCK, re.M)
IMPL = re.compile("^impl" + BLOCK, re.M)
CONFIG = '[project]\nlanguages = ["spock"]\n\n[rules]\npacks = ["spock"]\n'
TRUE = "spock/no-trivially-true-invariant"
FAULTS = {
    "spock/no-empty-model": ("model PlantedEmpty {}", {"Name": "PlantedEmpty"}),
    TRUE: ("fn planted_true(state: Int) -> Bool { true }", {"Name": "planted_true"}),
    "spock/no-hole": ("fn planted_hole(state: Int) -> Bool { _ }", {"Msg": "_"}),
}
VIEW = re.compile(r"^    view = (\w+)::is_only_for_tests;$", re.M)
METHOD = re.compile(r"^    fn is_only_for_tests\(self\) -> Bool \{\n        true\n    \}$", re.M)


def test_views(text):
    """Only the method whose owner a model names as its view."""
    owners = {owner for model in MODEL.finditer(text) for owner in VIEW.findall(model[0])}
    for block in IMPL.finditer(text):
        if block[1] in owners and (method := METHOD.search(block[0])):
            yield text.count("\n", 0, block.start() + method.start()) + 1


def without_tests(text):
    """The same lines, but those of a `test` block are empty."""
    return TEST.sub(lambda block: "\n" * block[0].count("\n"), text)


def problems(models, report, expected):
    read = report["files"]
    if read["total"] != len(models) or read["computed"] != len(models):
        yield f"expected Semguard to read all {len(models)} models"
    rules = {rule["name"] for rule in report["rules"]}
    for missing in sorted(FAULTS.keys() - rules):
        yield f"{missing}: rule is missing"
    for violation in report["violations"]:
        rule, name, line = violation["rule"], violation["file"], violation["line"]
        if rule in rules and rule not in FAULTS:
            continue
        bindings = violation["bindings"]
        key = (name, line, rule)
        if type(line) is not int or key not in expected or bindings != dict(expected[key], File=name, Line=line):
            yield f"{rule}: {name}:{line}"
        else:
            del expected[key]
    for name, line, rule in sorted(expected):
        yield f"{rule}: missing at {name}:{line}"


def main():
    semguard = shutil.which(sys.argv[1] if len(sys.argv) > 1 else "semguard") or sys.exit("semguard is not here")
    models = {file.name: without_tests(file.read_text()) for file in sorted(MODELS.glob("*.spock"))}
    wrong = [] if models else ["there are no models"]
    wrong += [f"{name}: cannot take out all of its tests" for name, text in models.items()
              if re.search(r"^test\b", text, re.M)]
    expected = {}
    with tempfile.TemporaryDirectory() as folder:
        copy = Path(folder)
        (copy / "semguard.toml").write_text(CONFIG)
        for name, text in models.items():
            if not MODEL.search(text):
                wrong.append(f"{name}: no model")
            for line in test_views(text):
                expected[name, line, TRUE] = {"Name": "is_only_for_tests"}
            body = text.rstrip("\n") + "\n"
            for rule, (fault, bindings) in FAULTS.items():
                expected[name, body.count("\n") + 1, rule] = bindings
                body += fault + "\n"
            (copy / name).write_text(body)
        report = run(semguard, copy)
    wrong.extend(problems(models, report, expected))
    if wrong:
        sys.exit("\n".join(wrong))
    print(f"{len(FAULTS)} rules hold in {len(models)} models, and find the faults that are planted in each.")


if __name__ == "__main__":
    main()
