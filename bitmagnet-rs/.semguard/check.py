#!/usr/bin/env python3
"""Runs the rules over a copy of the Rust code in which each guarded place has a bypass.

A rule whose place was renamed finds nothing, and looks the same as one that holds. So for each place, this wants to
see that its rule finds the bypass, and that the files that may use the place still do.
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
MISSING_ELSEWHERE = ("std::process::no_such_place", NOBODY)
ASKS = {
    "asks-uses": "names(From, To, File, Line)",
    "asks-homes": "defined_at(To, File, Line)",
    "asks-names": "ref(From, To, _, File, Line)",
}


def doors():
    """The guarded places of each rule, with the files that may use them."""
    found = {}
    for rule in sorted((ROOT / ".semguard/rules").glob("*.dl")):
        text = rule.read_text()
        places = {}
        for place, file in DOOR.findall(text):
            places.setdefault(place, set()).add(file)
        if not places or len(re.findall(r"^\s*door\(", text, re.M)) != len(DOOR.findall(text)):
            sys.exit(f"{rule.name}: cannot read its doors, one on each line")
        found[rule.stem] = places
    return found or sys.exit("there are no rules")


def owner(root, place):
    """The crate that defines a place, or nothing if it isn't one of ours."""
    crate = root / "crates" / re.match(r"<?(\w+)", place)[1].replace("_", "-")
    return crate if crate.is_dir() else None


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
    """Adds a bypass for each place. Returns whose they are, by their module, and how long the files were before."""
    planted, before = {}, {}
    for rule, places in rules.items():
        for place, files in places.items():
            homes = [copy / "/".join(Path(file).parts[:2]) for file in sorted(files - {NOBODY})]
            homes += [owner(copy, place) or copy / "crates/bitmagnet-common"]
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
    places = {place for places in rules.values() for place in places} | {MISSING[0], MISSING_ELSEWHERE[0]}
    facts = "".join(f'asked("{place}").\n' for place in sorted(places))
    for name, body in ASKS.items():
        (copy / f".semguard/rules/{name}.dl").write_text(f"% Asks.\n{facts}asked(To), {body}\n")


def run(semguard, copy):
    done = subprocess.run([semguard, "check", "--no-server", "--format", "json"],
                          cwd=copy, capture_output=True, text=True, check=False)
    try:
        return json.loads(done.stdout)
    except json.JSONDecodeError:
        sys.exit(f"semguard ended with {done.returncode} and no report:\n{done.stdout[:2000]}{done.stderr[:2000]}")


def problems(rules, planted, before, report):
    found, uses, homes, named = set(), {}, {}, set()
    for violation in report["violations"]:
        rule, file, line = violation["rule"], violation["file"], violation["line"]
        place, planted_here = violation["bindings"]["To"], line > before.get(file, float("inf"))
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
            if files == {NOBODY} and owner(ROOT, place) and not homes.get(place):
                yield f"{rule}: there is no {place}"
            if files == {NOBODY} and not owner(ROOT, place) and place not in named:
                yield f"{rule}: no code here names {place}, not even a test, so nothing says that it exists"
            for file in sorted(files - {NOBODY} - uses.get(place, set())):
                yield f"{rule}: {file} doesn't use {place} any more, so take it off the list"


def main():
    semguard = shutil.which(sys.argv[1] if len(sys.argv) > 1 else "semguard") or sys.exit("semguard is not here")
    rules = doors()
    files = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"],
                           cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    with tempfile.TemporaryDirectory() as folder:
        copy = Path(folder)
        for file in files:
            if (ROOT / file).is_file() and (file.endswith((".rs", ".toml")) or file.startswith(".semguard/")):
                (copy / file).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(ROOT / file, copy / file)
        planted, before = plant(copy, rules)
        ask(copy, rules)
        report = run(semguard, copy)
    wrong = list(problems(rules, planted, before, report))
    unread = sum(file.startswith("crates/") and file.endswith(".rs") for file in files) - report["files"]["total"]
    if unread > 0:
        wrong.append(f"semguard has read {report['files']['total']} files, {unread} fewer than there are")
    answers = report | {"violations": [v for v in report["violations"] if v["rule"] in ASKS]}
    for place, file in (MISSING, MISSING_ELSEWHERE):
        if len(list(problems({"no-such-rule": {place: {file}}}, {}, {}, answers))) != 1:
            wrong.append(f"{place} doesn't exist, and that isn't noticed, so this check says nothing")
    if wrong:
        sys.exit("\n".join(wrong))
    print(f"{len(rules)} rules hold in {report['files']['total']} files, and each finds the bypasses to its places, "
          f"{len(planted)} in all.")


if __name__ == "__main__":
    main()
