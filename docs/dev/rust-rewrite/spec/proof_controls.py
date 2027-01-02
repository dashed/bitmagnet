#!/usr/bin/env python3
"""Plants bugs in the Rust code that Aeneas translates, and checks that Lean refuses the proofs about it.

    proof_controls.py [FOLDER...]    those of these folders of bitmagnet-proofs, or of all

The bugs are those of planted/*.toml with a `proof` among what catches them. For each one the crate is
translated again, and Lean checks all proofs about it. The first theorem that it refuses has to be the one that
the list names, and each promise that the list names has to be without a proof then. The crate as it is goes the
same way first, and there every proof has to go through.

Nothing else counts as refused: no translation, one that is the same as before, one that Lean refuses by itself,
a name that is gone, or a proof that runs out of time or memory. A folder without such a bug is named, because
nothing shows then that its proofs refuse one.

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
SCOPE = re.compile(r"(?:noncomputable )?(namespace|section|mutual|end)\b *(\S*)")
# What Lean says about a proof that it has not judged, by itself or in its kernel.
GAVE_UP = (r"(?i)deterministic\)? timeout|maximum recursion depth|deep recursion|out of memory|excessive memory|"
           r"interrupted")
GONE = r"(?i)unknown (?:constant|identifier|namespace)|invalid field"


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
    if len(meant := [name for name in sorted(theorems(folder)) if is_named(name, catch.proof)]) != 1:
        sys.exit(f"{bug.name}: {folder} has " + (f"more than one {catch.proof}: {', '.join(meant)}" if meant else
                                                 f"no theorem {catch.proof}"))
    if unknown := set(catch.loses) - set(targets(folder)):
        kind = "promise or refinement" if refinements(folder) else "promise"
        sys.exit(f"{bug.name}: {folder} has no {kind} {', '.join(sorted(unknown))}")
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


def refinements(folder):
    """{name: its full name} of the theorems in Refinement.lean, if present."""
    path = path_of(f"{folder}.Refinement")
    if not path.is_file():
        return {}
    names = evidence.theorems(path.relative_to(evidence.ROOT))
    return {name.rpartition(".")[2]: name for name in sorted(names)}


def targets(folder):
    """{name: (kind, full name)} of all theorems in Promises.lean and Refinement.lean."""
    found = {name: ("proof", full) for name, full in promises(folder).items()}
    for name, full in refinements(folder).items():
        if name in found:
            sys.exit(f"{folder}: `{name}` is in both Promises.lean and Refinement.lean")
        found[name] = ("refinement", full)
    return found


def declared(text):
    """For each line the declaration that it is in, as (its keyword, its full name)."""
    inside, found, lines = [], (None, None), text.splitlines()
    for number, line in enumerate(lines):
        # An attribute can have a line of its own, above what it is about.
        behind = next((later for later in lines[number:] if not re.fullmatch(r"@\[.*\]\s*", later)), "")
        if one := DECLARATION.match(behind):
            found = one[1], ".".join([*filter(None, inside), one[2]]) if one[2] else one[1]
        elif scope := SCOPE.match(line):
            inside = inside[:-1] if scope[1] == "end" else [*inside, scope[2] if scope[1] == "namespace" else ""]
        yield found


@functools.cache
def theorems(folder):
    """The full names of all that the folder proves."""
    return {name for module in modules(folder) for keyword, name in declared(source(module))
            if keyword in ("theorem", "lemma")}


def is_named(full, name):
    """A list may leave out namespaces in front."""
    return f".{full}".endswith(f".{name}")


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
        body = text.splitlines()
        opens = sum(line.startswith("@[expose] public section") for line in body)
        for line, (_, name) in zip(body, declared(text), strict=True):
            is_head = line == "module" or imports(line)
            lines.append("" if is_head else line)
            where.append((module, name))
        lines += ["end"] * opens
        where += [(module, None)] * opens
    head = ["module", *(f"public import {name}" for name in needed)]
    lines += [f"#print axioms {full}" for _, full in targets(folder).values()]
    return "\n".join(head + lines) + "\n", [(None, None)] * len(head) + where


def lean(folder, translation, scratch, *, lake=None, env=None):
    """({promise: its axioms}, [(module, theorem, message)] of the errors)"""
    text, where = joined(folder, translation)
    file = Path(scratch) / f"{folder}.lean"
    file.write_text(text)
    # As `lake build` has it, but one thread for each, and all errors.
    printed = planted_bugs.output(
        [lake or campaigns.LAKE, "env", "lean", "--json", "-j1", "-DautoImplicit=false", "-DmaxErrors=0", str(file)],
        LIMIT, cwd=campaigns.PROOFS, env=env)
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
    names = {name: full for name, (_, full) in targets(folder).items()}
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


def without_a_bug(folder, workspace, scratch, *, lake=None, env=None):
    """The crate as it is has to go through in the same way, or a refusal would say nothing."""
    try:
        translation = translated(folder, workspace, scratch)
        if translation != source(f"{folder}.Translated"):
            raise NotCaught("the translation is not the committed one")
        axioms, errors = lean(folder, translation, scratch, lake=lake, env=env)
        if errors:
            raise NotCaught("at {1} Lean says: {2}".format(*errors[0]))
        if bad := [full for _, full in targets(folder).values() if axioms.get(full, {"?"}) - USUAL]:
            raise NotCaught(f"no proof for {', '.join(bad)}")
    except NotCaught as why:
        sys.exit(f"Without a bug, {folder}: {why}")


def plant(folder, workspaces, rows, *, lake=None, env=None):
    """Whether all bugs of the folder were refused as predicted."""
    bugs = planted()[folder]
    with tempfile.TemporaryDirectory() as scratch:
        began = time.monotonic()
        without_a_bug(folder, workspaces[0], scratch, lake=lake, env=env)
        print(f"{folder}: without a bug every proof goes through ({time.monotonic() - began:.0f} s)", flush=True)

    def one(bug, workspace):
        [catch], began = bug.unproven, time.monotonic()
        try:
            with tempfile.TemporaryDirectory() as scratch, with_bug(workspace / bug.file, bug.edits):
                translation = translated(folder, workspace, scratch)
                if translation == source(f"{folder}.Translated"):
                    raise NotCaught("the translation is the same as without this bug")
                said, lost = refused(folder, catch, *lean(folder, translation, scratch, lake=lake, env=env))
            caught = True
        except NotCaught as why:
            caught, said, lost = False, str(why), []
        seconds = time.monotonic() - began
        print(f"{'refused' if caught else 'NOT AS PREDICTED'}: {bug.name} ({seconds:.0f} s)\n  {catch.proof}: {said}\n"
              f"  without a proof: {', '.join(lost) or 'not known'}", flush=True)
        rows.append((bug.name, catch.proof, ("" if caught else "**not as predicted:** ") + said, ", ".join(lost)))
        return caught

    return [bug.name for bug in bugs], each(bugs, one, workspaces)


def verify_toolchain():
    """Verify that the pinned slean toolchain is active for bitmagnet-proofs."""
    try:
        return campaigns.verified_slean(campaigns.PROOFS)
    except campaigns.NoVerdict as error:
        sys.exit(f"slean toolchain check failed: {error}")


def main():
    known = crates()
    if unknown := set(sys.argv[1:]) - set(known):
        sys.exit(f"crates.txt has no {', '.join(sorted(unknown))}\n{__doc__}")
    asked = sys.argv[1:] or list(known)
    folders = [folder for folder in asked if planted()[folder]]
    for folder in asked:
        if folder not in folders:
            print(f"{folder}: no list has a bug for these proofs", flush=True)
    if not folders:
        return 0
    os.environ.pop("CI", None)  # as in tools.sh there, or Lake compiles Aeneas's library again
    compiler = verify_toolchain()
    lake = str(compiler.lake) if compiler is not None else campaigns.LAKE
    env = compiler.env() if compiler is not None else None
    names, caught, rows = [], [], []
    with copies(AT_ONCE) as made:
        for folder in folders:
            for all_of_them, more in zip((names, caught), plant(folder, made, rows, lake=lake, env=env), strict=True):
                all_of_them += more
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as file:
            print("| bug | proof that stops | what Lean says | promises without a proof |", "| --- | --- | --- | --- |",
                  *("| " + " | ".join(cell.replace("|", "\\|").replace("<", "&lt;") for cell in row) + " |"
                    for row in sorted(rows)), sep="\n", file=file)
    return verdict(names, caught)


if __name__ == "__main__":
    sys.exit(main())
