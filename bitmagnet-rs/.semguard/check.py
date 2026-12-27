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
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOOR = re.compile(r'^door\("([^"]+)", "([^"]+)"\)\.$', re.M)
NOBODY = "nobody"
# No such thing exists, so the check has to say so each time. If it doesn't, it wouldn't about the others either.
MISSING = ("bitmagnet_common::on_disk::no_such_place", "crates/bitmagnet-common/src/accept.rs")
MISSING_ELSEWHERE = ("std::process::no_such_place", NOBODY)
MACRO = re.compile(r"^( *)macro_rules! \w+ \{\n.*?^\1\}$", re.M | re.S)
CIRCLES = "module-circles"
KNOWN = re.compile(r'^known\("([^"]+)", "([^"]+)"\)\.$', re.M)
ASKS = {
    "asks-uses": "asked(To), names(From, To, File, Line)",
    "asks-homes": "asked(To), defined_at(To, File, Line)",
    "asks-names": "asked(To), ref(From, To, _, File, Line)",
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


def owner(root, place):
    """The crate that defines a place, or nothing if it isn't one of ours."""
    crate = root / "crates" / re.match(r"<?(\w+)", place)[1].replace("_", "-")
    return crate if crate.is_dir() else None


def can_name(root, place):
    """A crate that can name the place: the one that defines it, or else one that depends on that."""
    outside = re.match(r"<?(\w+)", place)[1].replace("_", "[-_]")
    depends = re.compile(rf"^{outside}\b", re.M)
    manifests = sorted((root / "crates").glob("*/Cargo.toml"))
    users = (manifest.parent for manifest in manifests if depends.search(manifest.read_text()))
    return owner(root, place) or next(users, root / "crates/bitmagnet-common")


def bypass(place, crate):
    """Code that gets to the place under another name."""
    trait = re.fullmatch(r"<(.+) as .+>::(\w+)", place)
    path = "::".join(trait.groups()) if trait else place
    path = re.sub(rf"^{crate}::", "crate::", path)
    parent, name = path.rsplit("::", 1)
    if parent.rsplit("::", 1)[-1][0].isupper():
        return f"use {parent} as Other;\nfn bypass() {{ let _ = Other::{name}; }}"
    if name[0].isupper():
        return f"use {path} as Other;\ntype Another = Other;\nfn bypass() {{ let _ = Another::new(); }}"
    return f"use {path} as other;\nfn bypass() {{ let _ = other(); }}"


def plant(copy, rules):
    """Adds the circle, and a bypass for each place, in a file of its own. Returns whose the bypasses are, by their
    module, and how long the file with the circle was before."""
    text = (copy / CIRCLE_IN).read_text()
    before = text.count("\n")
    (copy / CIRCLE_IN).write_text(text + CIRCLE)
    planted = {}
    for rule, places in rules.items():
        for place, files in places.items():
            homes = [copy / "/".join(Path(file).parts[:2]) for file in sorted(files - {NOBODY})]
            homes += [can_name(copy, place)]
            roots = [home / "src" / name for home in homes for name in ("lib.rs", "main.rs")]
            root = next((root for root in roots if root.exists()), None)
            if not root:
                sys.exit(f"{rule}: no crate to plant a bypass for {place} in")
            name = f"planted_{len(planted)}"
            planted[name] = (rule, place)
            crate = root.parts[-3].replace("-", "_")
            root.write_text(f"{root.read_text()}\nmod {name};\n")
            root.with_name(f"{name}.rs").write_text(f"{bypass(place, crate)}\n")
    return planted, before


def ask(copy, rules):
    """Rules of its own, that find every use of a place and where it is defined."""
    places = {place for places in rules.values() for place in places} | {MISSING[0], MISSING_ELSEWHERE[0]}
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
        elif rule == CIRCLES and file == CIRCLE_IN and line > before:
            found.add(step)
        elif rule == CIRCLES:
            yield f"{rule}: {file}:{line} makes {step[0]} need {step[1]}, which needs it in turn"
    if found != STEPS:
        yield f"{CIRCLES}: of the planted circle, it finds {sorted(found) or 'nothing'}"
    for one, other in sorted(known - there):
        yield f"{CIRCLES}: the step from {one} to {other} is in no circle any more, so take it off the list"


def problems(rules, planted, report):
    found, uses, homes, named = set(), {}, {}, set()
    for violation in report["violations"]:
        rule, file, line = violation["rule"], violation["file"], violation["line"]
        if rule in (CIRCLES, "asks-circles"):
            continue
        place, planted_here = violation["bindings"]["To"], Path(file).stem in planted
        if rule == "asks-homes":
            homes.setdefault(place, set()).add(file)
        elif rule == "asks-names":
            if not planted_here:
                named.add(place)
        elif rule == "asks-uses":
            if not planted_here:
                uses.setdefault(place, set()).add(file)
        elif not planted_here:
            yield f"{rule}: {file}:{line} uses {place}, and isn't one of its files"
        else:
            found.add((Path(file).stem, rule, place))
    for name, (rule, place) in planted.items():
        if (name, rule, place) not in found:
            yield f"{rule}: doesn't find a bypass to {place}"
    for name, rule, place in sorted(found, key=str):
        if planted.get(name) != (rule, place):
            yield f"{rule}: finds {place} in {name}, where another place is planted"
    for rule, places in rules.items():
        for place, files in places.items():
            if files == {NOBODY} and owner(ROOT, place) and not homes.get(place):
                yield f"{rule}: there is no {place}"
            if files == {NOBODY} and not owner(ROOT, place) and place not in named:
                yield f"{rule}: no code here names {place}, not even a test, so nothing says that it exists"
            for file in sorted(files - {NOBODY} - uses.get(place, set())):
                yield f"{rule}: {file} doesn't use {place} any more, so take it off the list"


def lint_problems(files):
    workspace = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]
    manifests = {file for file in files if re.fullmatch(r"crates/[^/]+/Cargo\.toml", file)}
    for member in workspace["members"]:
        if f"{member}/Cargo.toml" not in manifests:
            yield f"{member}/Cargo.toml: missing workspace manifest"
    for file in sorted(manifests):
        try:
            lints = tomllib.loads((ROOT / file).read_text()).get("lints")
        except (OSError, tomllib.TOMLDecodeError):
            yield f"{file}: cannot read the manifest"
            continue
        if not isinstance(lints, dict) or lints.get("workspace") is not True:
            yield f"{file} doesn't take the lints of the workspace"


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
    wrong = [*problems(rules, planted, report), *circle_problems(known, before, report),
             *macro_problems(rules, sources)]
    read = report["files"]["total"] - len(planted)
    unread = sum(file.startswith("crates/") and file.endswith(".rs") for file in files) - read
    if unread > 0:
        wrong.append(f"semguard has read {read} files, {unread} fewer than there are")
    wrong.extend(lint_problems(files))
    answers = report | {"violations": [v for v in report["violations"] if v["rule"] in ASKS]}
    for place, file in (MISSING, MISSING_ELSEWHERE):
        if len(list(problems({"no-such-rule": {place: {file}}}, {}, answers))) != 1:
            wrong.append(f"{place} doesn't exist, and that isn't noticed, so this check says nothing")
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
    print(f"{len(rules)} rules about places hold in {read} files, and each finds the bypasses to its places, "
          f"{len(planted)} in all. There is no new circle of modules, and {len(known)} steps are in old ones.")


if __name__ == "__main__":
    main()
