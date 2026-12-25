#!/usr/bin/env python3
"""Plants bugs in the Rust code that Aeneas translates, and checks that Lean refuses the proofs about it.

    proof_controls.py [FOLDER...]    those of these folders of bitmagnet-proofs, or of all

The bugs are those of planted/*.toml with a `proof` among what catches them. For each one the crate is
translated again, and Lean checks all proofs about it. The first theorem that it refuses has to be the one that
the list names, and each promise that the list names has to be without a proof then. The crate as it is goes the
same way first, and there every proof has to go through.

Nothing else counts as refused: no translation, one that is the same as before, one that Lean refuses by itself,
a name that is gone, or a proof that runs out of time or memory.

Needs what `campaigns.py proofs` needs, and what that builds.
"""

import functools
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import campaigns
import evidence
import planted_bugs
from controls import copies, each, verdict, with_bug
from planted_bugs import NotCaught, in_one_line, short

# How long Lean may take for one bug, in seconds, and how many are planted at a time.
LIMIT, AT_ONCE = 900, min(4, os.cpu_count() or 1)
USUAL = {"propext", "Classical.choice", "Quot.sound"}
DECLARATION = re.compile(r"(?:@\[[^\]]*\]\s*)*(?:(?:private|protected|public|noncomputable|local|scoped)\s+)*"
                         r"(theorem|lemma|def|abbrev|instance|structure|inductive|class|example)\b\s*([^\s:({\[]*)")
GAVE_UP = r"(?i)\(deterministic\) timeout|maximum recursion depth|out of memory|deep recursion|interrupted"
GONE = r"(?i)unknown (?:constant|identifier|namespace)"


def crates():
    """{folder with the proofs: crate}"""
    lines = (campaigns.PROOFS / "crates.txt").read_text().splitlines()
    return {folder: crate for crate, folder, *_ in map(str.split, lines) if crate and crate[0] != "#"}


def folder_of(bug):
    """The folder with the proofs about the crate that has the bug, which has to have what the bug names."""
    folder = next((folder for folder, crate in crates().items() if bug.file.startswith(f"crates/{crate}/")), None)
    if not folder:
        sys.exit(f"{bug.name}: Aeneas does not translate {bug.file}, so no proof is about it")
    [catch] = bug.unproven
    if not any(is_named(name, catch.proof) for name in theorems(folder)):
        sys.exit(f"{bug.name}: {folder} has no theorem {catch.proof}")
    if unknown := set(catch.loses) - set(promises(folder)):
        sys.exit(f"{bug.name}: {folder} has no promise {', '.join(sorted(unknown))}")
    return folder


@functools.cache
def planted():
    """{folder: the bugs that its proofs have to refuse}

    Only these have to fit the code. The others are for planted-bugs.yml, and no change waits for them."""
    found = {folder: [] for folder in crates()}
    for path in sorted(planted_bugs.LISTS.glob("*.toml")):
        for bug in planted_bugs.read(path.stem).bugs:
            if bug.unproven:
                planted_bugs.has_to_fit(bug)
                found[folder_of(bug)].append(bug)
    return found


# The proofs of a folder as one file. Lean goes on after a refused theorem and takes it as given, so it also
# says which of those behind it still have a proof. From one file to the next it would only say that the first
# doesn't compile.


def path_of(module):
    return campaigns.PROOFS / f"{module.replace('.', '/')}.lean"


def source(module):
    return path_of(module).read_text()


def imports(text):
    return re.findall(r"^(?:public )?(?:meta )?import (?:all )?(\S+)", text, re.M)


@functools.cache
def modules(folder):
    """The modules of a folder, each behind those that it imports."""
    found = []

    def add(module):
        if module in found or not module.startswith(f"{folder}."):
            return
        for needed in imports(source(module)):
            add(needed)
        found.append(module)

    for path in sorted((campaigns.PROOFS / folder).glob("**/*.lean")):
        add(".".join(path.relative_to(campaigns.PROOFS).with_suffix("").parts))
    return found


def promises(folder):
    """{name: its full name} of the theorems in Promises.lean."""
    names = evidence.theorems(path_of(f"{folder}.Promises").relative_to(evidence.ROOT))
    return {name.rpartition(".")[2]: name for name in sorted(names)}


@functools.cache
def theorems(folder):
    """All that the folder proves, as it is named in the files."""
    return {found[2] for module in modules(folder) for line in source(module).splitlines()
            if (found := DECLARATION.match(line)) and found[1] in ("theorem", "lemma")}


def is_named(written, name):
    """In the file it can have a part of its namespace in front."""
    return f".{written}".endswith(f".{name}")


def joined(folder, translation):
    """(the file, and for each of its lines the module and the declaration that it is in)"""
    # What does not depend on the translation stays compiled.
    inside = {f"{folder}.Translated"}
    for module in modules(folder):
        if inside & set(imports(source(module))):
            inside.add(module)
    needed, lines, where = [], [], []
    for module in (module for module in modules(folder) if module in inside):
        text = translation if module == f"{folder}.Translated" else source(module)
        needed += [name for name in imports(text) if name not in inside and name not in needed]
        body, name = text.splitlines(), None
        opens = sum(line.startswith("@[expose] public section") for line in body)
        for number, line in enumerate(body):
            # An attribute can have a line of its own, above what it is about.
            behind = next((later for later in body[number:] if not re.fullmatch(r"@\[.*\]\s*", later)), "")
            if found := DECLARATION.match(behind):
                name = found[2] or found[1]
            is_head = line == "module" or imports(line)
            lines.append("" if is_head else line)
            where.append((module, name))
        lines += ["end"] * opens
        where += [(module, name)] * opens
    head = ["module", *(f"public import {name}" for name in needed)]
    lines += [f"#print axioms {name}" for name in promises(folder).values()]
    return "\n".join(head + lines) + "\n", [(None, None)] * len(head) + where


def lean(folder, translation, scratch):
    """({promise: its axioms}, [(module, theorem, message)] of the errors)"""
    text, where = joined(folder, translation)
    file = Path(scratch) / f"{folder}.lean"
    file.write_text(text)
    # As `lake build` has it, but one thread for each, and all errors.
    printed = planted_bugs.output(
        [campaigns.LAKE, "env", "lean", "--json", "-j1", "-DautoImplicit=false", "-DmaxErrors=0", str(file)],
        LIMIT, cwd=campaigns.PROOFS)
    axioms, errors = {}, []
    for line in printed.splitlines():
        try:
            message = json.loads(line)
        except ValueError:
            raise NotCaught(f"Lean says: {short(line)}") from None
        if found := re.match(r"'([^']+)' (?:depends on axioms:\s*\[([^\]]*)\]|does not depend on any axioms)",
                             message["data"]):
            axioms[found[1]] = {name.strip() for name in (found[2] or "").split(",")} - {""}
        elif message["severity"] == "error":
            number = message["pos"]["line"] - 1
            module, name = where[number] if number < len(where) else (None, None)
            errors.append((number, module, name, message["data"]))
    return axioms, [error[1:] for error in sorted(errors, key=lambda error: error[0])]


def refused(folder, catch, axioms, errors):
    """What Lean said, and the promises without a proof, if that is as predicted."""
    if not errors:
        raise NotCaught("every proof goes through")
    module, name, said = errors[0]
    said = in_one_line(said)
    if module == f"{folder}.Translated":
        raise NotCaught(f"Lean refuses the translation itself: {short(said)}")
    if re.search(GAVE_UP, said) or re.match(GONE, said):
        raise NotCaught(f"at {name} Lean gives no verdict about the proof: {short(said)}")
    if not name or not is_named(name, catch.proof):
        raise NotCaught(f"Lean stops at {name}: {short(said)}")
    names = promises(folder)
    if silent := [one for one, full in names.items() if full not in axioms]:
        raise NotCaught(f"Lean says nothing about {', '.join(silent)}")
    lost = [one for one, full in names.items() if "sorryAx" in axioms[full]]
    if kept := [one for one in catch.loses if one not in lost]:
        raise NotCaught(f"still proven: {', '.join(kept)}")
    return short(said), lost


def translated(folder, workspace, scratch):
    file = Path(scratch) / f"{folder}.translated"
    done = subprocess.run([str(campaigns.PROOFS / "translate.sh"), "--of", str(workspace), folder, str(file)],
                          capture_output=True, text=True, cwd=campaigns.PROOFS)
    if done.returncode:
        print((done.stdout + done.stderr)[-4000:], flush=True)
        raise NotCaught("it has no translation")
    return file.read_text()


def without_a_bug(folder, workspace, scratch):
    """The crate as it is has to go through in the same way, or a refusal would say nothing."""
    try:
        translation = translated(folder, workspace, scratch)
        if translation != source(f"{folder}.Translated"):
            raise NotCaught("the translation is not the committed one")
        axioms, errors = lean(folder, translation, scratch)
        if errors:
            raise NotCaught("at {1} Lean says: {2}".format(*errors[0]))
        if bad := [name for name in promises(folder).values() if axioms.get(name, {"?"}) - USUAL]:
            raise NotCaught(f"no proof for {', '.join(bad)}")
    except NotCaught as why:
        sys.exit(f"Without a bug, {folder}: {why}")


def plant(folder, workspaces, rows):
    """Whether all bugs of the folder were refused as predicted."""
    bugs = planted()[folder]
    with tempfile.TemporaryDirectory() as scratch:
        began = time.monotonic()
        without_a_bug(folder, workspaces[0], scratch)
        print(f"{folder}: without a bug every proof goes through ({time.monotonic() - began:.0f} s)", flush=True)

    def one(bug, workspace):
        [catch], began = bug.unproven, time.monotonic()
        try:
            with tempfile.TemporaryDirectory() as scratch, with_bug(workspace / bug.file, bug.edits):
                translation = translated(folder, workspace, scratch)
                if translation == source(f"{folder}.Translated"):
                    raise NotCaught("the translation is the same as without this bug")
                said, lost = refused(folder, catch, *lean(folder, translation, scratch))
            caught = True
        except NotCaught as why:
            caught, said, lost = False, str(why), []
        seconds = time.monotonic() - began
        print(f"{'refused' if caught else 'NOT AS PREDICTED'}: {bug.name} ({seconds:.0f} s)\n  {catch.proof}: {said}\n"
              f"  without a proof: {', '.join(lost) or 'not known'}", flush=True)
        rows.append((bug.name, catch.proof, ("" if caught else "**not as predicted:** ") + said, ", ".join(lost)))
        return caught

    return [bug.name for bug in bugs], each(bugs, one, workspaces)


def main():
    known = crates()
    if unknown := set(sys.argv[1:]) - set(known):
        sys.exit(f"crates.txt has no {', '.join(sorted(unknown))}\n{__doc__}")
    folders = [folder for folder in sys.argv[1:] or known if planted()[folder]]
    if not folders:
        print("no list has a bug for these proofs")
        return 0
    os.environ.pop("CI", None)  # as in tools.sh there, or Lake compiles Aeneas's library again
    names, caught, rows = [], [], []
    with copies(AT_ONCE) as made:
        for folder in folders:
            for all_of_them, more in zip((names, caught), plant(folder, made, rows), strict=True):
                all_of_them += more
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as file:
            print("| bug | proof that stops | what Lean says | promises without a proof |", "| --- | --- | --- | --- |",
                  *("| " + " | ".join(cell.replace("|", "\\|").replace("<", "&lt;") for cell in row) + " |"
                    for row in sorted(rows)), sep="\n", file=file)
    return verdict(names, caught)


if __name__ == "__main__":
    sys.exit(main())
