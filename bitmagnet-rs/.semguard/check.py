#!/usr/bin/env python3
"""Runs the rules over a copy of the Rust code in which each guarded place has a bypass, and which has a new circle of
modules.

A rule whose place was renamed finds nothing, and looks the same as one that holds. So for each place, this wants to
see that its rule finds the bypass, and that the files that may use the place still do. In the same way it wants to see
the new circle found, and every circle on the list of the old ones still there.
"""

import json
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOOR = re.compile(r'^door\("([^"]+)", "([^"]+)"\)\.$', re.M)
NOBODY = "nobody"
# No such thing exists, so the check has to say so each time. If it doesn't, it wouldn't about the others either.
MISSING = ("bitmagnet_common::on_disk::no_such_place", "crates/bitmagnet-common/src/accept.rs")
MACRO = re.compile(r"^( *)macro_rules! \w+ \{\n.*?^\1\}$", re.M | re.S)
CIRCLES = "module-circles"
KNOWN = re.compile(r'^known\("([^"]+)", "([^"]+)"\)\.$', re.M)
ASKS = {
    "asks-uses": "asked(To), names(From, To, File, Line)",
    "asks-homes": "asked(To), defined_at(To, File, Line)",
    "asks-circles": "in_a_circle(From, To, File, Line)",
}
# One circle, through another name, a path and a type. The other two modules only need each other in a test.
CIRCLE_IN = "crates/bitmagnet-common/src/lib.rs"
CIRCLE = """
mod circle_1 {
    pub struct One;
    use super::circle_2::Two as Other;
    fn takes(_: Other) {}
}
mod circle_2 {
    pub struct Two;
    fn calls() { crate::circle_3::three() }
}
mod circle_3 {
    pub fn three() -> super::circle_1::One { todo!() }
}
mod no_circle_1 {
    pub struct One;
    #[cfg(test)]
    mod tests { use crate::no_circle_2::Two; }
}
mod no_circle_2 {
    pub struct Two(super::no_circle_1::One);
}
"""
STEPS = {tuple(f"bitmagnet_common::circle_{number}" for number in step) for step in ((1, 2), (2, 3), (3, 1))}


def doors():
    """The guarded places of each rule, with the files that may use them."""
    found = {}
    for rule in sorted((ROOT / ".semguard/rules").glob("*.dl")):
        if rule.stem == CIRCLES:
            continue
        text = rule.read_text()
        places = {}
        for place, file in DOOR.findall(text):
            places.setdefault(place, set()).add(file)
        if not places or len(re.findall(r"^\s*door\(", text, re.M)) != len(DOOR.findall(text)):
            sys.exit(f"{rule.name}: cannot read its doors, one on each line")
        found[rule.stem] = places
    return found or sys.exit("there are no rules")


def known_steps():
    """The steps of the circles that the rule lets pass."""
    text = (ROOT / f".semguard/rules/{CIRCLES}.dl").read_text()
    steps = KNOWN.findall(text)
    if len(set(steps)) != len(re.findall(r"^\s*known\(", text, re.M)):
        sys.exit(f"{CIRCLES}: cannot read its list, one step on each line and none of them twice")
    return set(steps)


def macro_problems(rules, sources):
    """Semguard doesn't look into the body of a `macro_rules!`, so this does, by the last part of a place's name."""
    for file, text in sources.items():
        for macro in MACRO.finditer(text):
            for rule, places in rules.items():
                for place, files in places.items():
                    parent, name = re.sub(r"^<(.+) as .+>(::\w+)$", r"\1\2", place).split("::")[-2:]
                    if not name[0].isupper():
                        name = rf"\b{parent}::{name}" if parent[0].isupper() else f"::{name}"
                    if file not in files and re.search(rf"{name}\b", macro[0]):
                        yield f"{rule}: a macro_rules! in {file} uses {place}, and it isn't one of its files"


def bypass(place, crate):
    """Code that gets to the place under another name."""
    trait = re.fullmatch(r"<(.+) as .+>::(\w+)", place)
    path = "::".join(trait.groups()) if trait else place
    path = re.sub(rf"^{crate}::", "crate::", path)
    parent, name = path.rsplit("::", 1)
    if parent.rsplit("::", 1)[-1][0].isupper():
        return f"use {parent} as Other;\n    fn bypass() {{ let _ = Other::{name}; }}"
    if name[0].isupper():
        return f"use {path} as Other;\n    type Another = Other;\n    fn bypass() {{ let _ = Another::new(); }}"
    return f"use {path} as other;\n    fn bypass() {{ let _ = other(); }}"


def plant(copy, rules):
    """Adds the circle, and a bypass for each place. Returns whose the bypasses are, by their module, and how long the
    files were before."""
    text = (copy / CIRCLE_IN).read_text()
    planted, before = {}, {CIRCLE_IN: text.count("\n")}
    (copy / CIRCLE_IN).write_text(text + CIRCLE)
    for rule, places in rules.items():
        for place, files in places.items():
            homes = [copy / "/".join(Path(file).parts[:2]) for file in sorted(files - {NOBODY})]
            homes = homes or [copy / "crates" / re.match(r"<?(\w+)", place)[1].replace("_", "-")]
            roots = [home / "src" / name for home in homes for name in ("lib.rs", "main.rs")]
            root = next((root for root in roots if root.exists() and str(root.relative_to(copy)) not in files), None)
            if not root:
                sys.exit(f"{rule}: no file to plant a bypass for {place} in")
            name = f"planted_{len(planted)}"
            planted[name] = (rule, place)
            text = root.read_text()
            before.setdefault(str(root.relative_to(copy)), text.count("\n"))
            crate = root.parts[-3].replace("-", "_")
            root.write_text(f"{text}\nmod {name} {{\n    {bypass(place, crate)}\n}}\n")
    return planted, before


def ask(copy, rules):
    """Rules of its own, that find every use of a place and where it is defined."""
    places = {place for places in rules.values() for place in places} | {MISSING[0]}
    facts = "".join(f'asked("{place}").\n' for place in sorted(places))
    for name, body in ASKS.items():
        (copy / f".semguard/rules/{name}.dl").write_text(f"% Asks.\n{facts}{body}\n")


def run(semguard, copy):
    done = subprocess.run([semguard, "check", "--no-server", "--format", "json"],
                          cwd=copy, capture_output=True, text=True, check=False)
    try:
        return json.loads(done.stdout)
    except json.JSONDecodeError:
        sys.exit(f"semguard ended with {done.returncode} and no report:\n{done.stdout[:2000]}{done.stderr[:2000]}")


def circle_problems(known, before, report):
    there, found = set(), set()
    for violation in report["violations"]:
        rule, file, line = violation["rule"], violation["file"], violation["line"]
        step = (violation["bindings"].get("From"), violation["bindings"].get("To"))
        if rule == "asks-circles":
            there.add(step)
        elif rule == CIRCLES and line > before.get(file, float("inf")):
            found.add(step)
        elif rule == CIRCLES:
            yield f"{rule}: {file}:{line} makes {step[0]} need {step[1]}, which needs it in turn"
    if found != STEPS:
        yield f"{CIRCLES}: of the planted circle, it finds {sorted(found) or 'nothing'}"
    for one, other in sorted(known - there):
        yield f"{CIRCLES}: the step from {one} to {other} is in no circle any more, so take it off the list"


def problems(rules, planted, before, report):
    found, uses, homes = set(), {}, {}
    for violation in report["violations"]:
        rule, file, line = violation["rule"], violation["file"], violation["line"]
        if rule in (CIRCLES, "asks-circles"):
            continue
        place, planted_here = violation["bindings"]["To"], line > before.get(file, float("inf"))
        if rule == "asks-homes":
            homes.setdefault(place, set()).add(file)
        elif rule == "asks-uses":
            if not planted_here:
                uses.setdefault(place, set()).add(file)
        elif not planted_here:
            yield f"{rule}: {file}:{line} uses {place}, and isn't one of its files"
        else:
            module = re.search(r"planted_\d+", violation["bindings"]["From"])
            found.add((module and module[0], rule, place))
    for name, (rule, place) in planted.items():
        if (name, rule, place) not in found:
            yield f"{rule}: doesn't find a bypass to {place}"
    for name, rule, place in sorted(found, key=str):
        if planted.get(name) != (rule, place):
            yield f"{rule}: finds {place} in {name}, where another place is planted"
    for rule, places in rules.items():
        for place, files in places.items():
            if files == {NOBODY} and not homes.get(place):
                yield f"{rule}: there is no {place}"
            for file in sorted(files - {NOBODY} - uses.get(place, set())):
                yield f"{rule}: {file} doesn't use {place} any more, so take it off the list"


def main():
    semguard = shutil.which(sys.argv[1] if len(sys.argv) > 1 else "semguard") or sys.exit("semguard is not here")
    rules, known = doors(), known_steps()
    files = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"],
                           cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    with tempfile.TemporaryDirectory() as folder:
        copy = Path(folder)
        for file in files:
            if (ROOT / file).is_file() and (file.endswith((".rs", ".toml")) or file.startswith(".semguard/")):
                (copy / file).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(ROOT / file, copy / file)
        sources = {str(file.relative_to(copy)): file.read_text() for file in copy.glob("crates/*/src/**/*.rs")}
        planted, before = plant(copy, rules)
        ask(copy, rules)
        report = run(semguard, copy)
    wrong = [*problems(rules, planted, before, report), *circle_problems(known, before, report),
             *macro_problems(rules, sources)]
    unread = sum(file.startswith("crates/") and file.endswith(".rs") for file in files) - report["files"]["total"]
    if unread > 0:
        wrong.append(f"semguard has read {report['files']['total']} files, {unread} fewer than there are")
    wrong += [f"{file} doesn't take the lints of the workspace" for file in files
              if re.fullmatch(r"crates/[^/]+/Cargo\.toml", file)
              and not re.search(r"(?m)^\[lints\]\nworkspace = true$", (ROOT / file).read_text())]
    missing = {"no-such-rule": {MISSING[0]: {MISSING[1]}}}
    if len(list(problems(missing, {}, {}, report | {"violations": [
            v for v in report["violations"] if v["rule"] in ASKS]}))) != 1:
        wrong.append("a place that doesn't exist isn't noticed, so this check says nothing")
    if not any(MISSING[0] in one for one in circle_problems({(MISSING[0], "crate")}, before, report)):
        wrong.append("a circle that doesn't exist isn't noticed, so the list of circles could be out of date")
    macros = sum(text.count("macro_rules! ") for text in sources.values())
    if macros != sum(len(MACRO.findall(text)) for text in sources.values()):
        wrong.append("cannot read the body of every macro_rules!")
    for rule, places in rules.items():
        for place in places:
            path = re.sub(r"^<(.+) as .+>(::\w+)$", r"\1\2", place)
            way = f"macro_rules! way {{\n    () => {{ {path}() }};\n}}"
            if not any(macro_problems({rule: {place: set()}}, {"way.rs": way})):
                wrong.append(f"{rule}: {place} isn't noticed in a macro_rules!")
    if wrong:
        sys.exit("\n".join(wrong))
    print(f"{len(rules)} rules about places hold in {report['files']['total']} files, and each finds the bypasses to "
          f"its places, {len(planted)} in all. There is no new circle of modules, and {len(known)} steps are in old "
          "ones.")


if __name__ == "__main__":
    main()
