"""What a line of campaigns.txt says, and for which guarantee. assurance.py asks.

A line counts for a guarantee only if it is about it: about its specification, or about the code of its
owner. The name of the line says that. For a test that has no such name, the guarantee says what of the
owner it runs, or what it asks a real server that has the owner in it. A line counts as a control only if
something ran and was refused.
"""

import json
import posixpath
import re
import tomllib
from fnmatch import fnmatchcase
from functools import cache
from pathlib import Path

import campaigns

SPEC = campaigns.SPEC
ROOT = SPEC.parents[3]
CRATES = campaigns.WORKSPACE / "crates"
# The web app counts like a crate that needs no other.
WEB = "webui-react"

SOME = r"[1-9]\d*"
AXIOM = r"(?:propext|Classical\.choice|Quot\.sound)"
AXIOMS = rf"no axioms|{AXIOM}(?:, {AXIOM})*"
# How a line ends if it holds, and if it was refused. Every other end says neither, such as that of a
# skipped test, of a model with hardly any states, or of a driver that never took a step.
ENDS = {
    "model": ("ok", r"(?:invariant|property|step_property) .+"),
    "chart": ("ok", r"(?:invariant|liveness|action-property) .+"),
    "inductive": (rf"proved {SOME} obligations", "refused .+"),
    "theorem": (AXIOMS, None),
    "proof": (AXIOMS, None),
    "refinement": (AXIOMS, None),
    "driver": (rf"ok in {SOME} runs, {SOME} of {SOME} actions(?:\nnever [^\n]+)*",
               r"(?:(?:diverges|refused_enabled) at (?!State::init\b)[^\n]+|invariant\(\S+\))"),
    "trace": (rf"matches all {SOME} lines", rf"diverges at line {SOME}"),
    "generated": (rf"passed {SOME} tests, seed \d+(?:\nreached [^\n]+)+",
                  r"failed \d+ tests, seed \d+\nbecause [^\n]+"),
    "test": ("ok", "FAILED"),
    "harness": (rf"{SOME} covers(?:, .+)?", "refuted: .+"),
}


def judged(campaign, ended):
    """True if the line holds, False if it was refused, and None if it says neither."""
    kind, _, name = campaign.partition(" ")
    holds, refused = ENDS.get(kind, (None, None))
    # That the rule can be broken in this way is known. So it doesn't show that a mistake is noticed.
    if "known_limit" in name:
        return None
    if holds and re.fullmatch(holds, ended, re.S):
        return True
    return False if refused and re.fullmatch(refused, ended, re.S) else None


# What a line is about.


@cache
def built_from(crate):
    """The crates of the workspace that end up in a program, with itself."""
    if crate == WEB:
        return {WEB}
    if not (CRATES / crate / "Cargo.toml").exists():
        return set()
    return {crate}.union(*map(built_from, needs(crate, "dependencies")))


def needs(crate, table):
    """The crates of the workspace that a table of its Cargo.toml names."""
    names = tomllib.loads((CRATES / crate / "Cargo.toml").read_text()).get(table, {})
    return [name for name in names if (CRATES / name).is_dir()]


def crates_of(owner):
    return ({path.split("/")[2] for path in owner if path.startswith("bitmagnet-rs/crates/")}
            | {WEB for path in owner if path.startswith(f"{WEB}/src/")})


@cache
def module_of(path):
    """The module that a Rust file is, as its tests and proofs name it. Nothing for any other file."""
    if not (found := re.fullmatch(r"bitmagnet-rs/crates/([\w-]+)/src/(.+)\.rs", str(path))):
        return None
    inside = [part for part in found[2].split("/") if part not in ("lib", "main", "mod")]
    return "::".join([found[1].replace("-", "_"), *inside])


@cache
def is_in(name, path):
    """Whether a test or a proof is in this Rust file, or in a file of its own that only it has."""
    module = module_of(path)
    if not module or not name.startswith(f"{module}::"):
        return False
    inner = name.removeprefix(f"{module}::").partition("::")[0]
    if not any(module_of(file.relative_to(ROOT)) == f"{module}::{inner}"
               for file in (CRATES / path.split("/")[2] / "src").glob("**/*.rs")):
        return True
    # Another module of the program is not this one, although its name begins in the same way.
    return bool(re.search(rf"#\[cfg\([^\n]*\b(?:test|kani)\b[^\n]*\n(?:#\[[^\n]*\n)*(?:pub(?:\([^)\n]*\))? )?"
                          rf"mod {inner};",
                          (ROOT / path).read_text()))


def starts_web(text):
    """Whether a script ends as the driver of the web app: in its folder, where drive.mjs loads its code."""
    code = [line for line in text.splitlines() if line.strip() and not line.lstrip().startswith("#")]
    return (any(re.fullmatch(rf'cd ".*/{WEB}"', line) for line in code)
            and bool(re.fullmatch(r'exec node (?:--\S+ )*scripts/drive\.mjs "\$@"', code[-1])))


def entry_of(spec, test):
    """The script that a driver of a spec starts: its own, or that of the test that it begins with (`..test`)."""
    block = re.search(rf"^test {re.escape(test)} \{{\n(.*?)^\}}", (SPEC / f"{spec}.spock").read_text(), re.M | re.S)
    if not block:
        return None
    if own := re.search(r'^ *entry = "([^"]+)"', block[1], re.M):
        return own[1]
    other = re.search(r"^ *\.\.(\w+);", block[1], re.M)
    return entry_of(spec, other[1]) if other else None


@cache
def driven(driver):
    """The crates that a driver, SPEC::TEST, is built from."""
    spec, _, test = driver.partition("::")
    if not (entry := entry_of(spec, test)):
        return set()
    packages = re.findall(r"-p (\S+)", " ".join(campaigns.cargo_builds(ROOT / entry)))
    web = [WEB] if starts_web((ROOT / entry).read_text()) else []
    return set().union(*map(built_from, packages + web))


@cache
def theorems(path):
    """The names of the theorems in a file of Lean."""
    inside, names = [], set()
    for line in (ROOT / path).read_text().splitlines():
        if found := re.match(r"(namespace|section|end)\b *(\S*)", line):
            if found[1] == "end":
                inside = inside[:-1]
            else:
                inside.append(found[2] if found[1] == "namespace" else "")
        elif found := re.match(r"(?:@\[[^\]]*\] *)?(?:protected )?theorem (\S+)", line):
            names.add(".".join([*filter(None, inside), found[1]]))
    return names


@cache
def translated():
    """{name: crate} of the crates with proofs about their translation. A proof has the name of the crate in
    it, or that of the folder with the proofs."""
    listed = (campaigns.PROOFS / "crates.txt").read_text().splitlines()
    pairs = [line.split()[:2] for line in listed if line.strip() and not line.startswith("#")]
    return {name: crate for crate, folder in pairs for name in (crate.replace("-", "_"), folder)}


@cache
def translated_folders():
    """{name: folder} of the crates with proofs about their translation."""
    listed = (campaigns.PROOFS / "crates.txt").read_text().splitlines()
    pairs = [line.split()[:2] for line in listed if line.strip() and not line.startswith("#")]
    return {name: folder for crate, folder in pairs for name in (crate.replace("-", "_"), folder)}


@cache
def test_programs():
    """{name: (its crate, its files)} of the Rust tests: the library of each crate, and what is in `tests`."""
    programs = {}
    for crate in sorted(CRATES.iterdir()):
        programs[crate.name.replace("-", "_")] = crate.name, sorted(crate.glob("src/**/*.rs"))
        for file in crate.glob("tests/*.rs"):
            programs[file.stem] = crate.name, [file, *sorted(file.with_suffix("").glob("**/*.rs"))]
        for file in crate.glob("tests/*/main.rs"):
            programs[file.parent.name] = crate.name, sorted(file.parent.glob("**/*.rs"))
    return programs


def test_module(file):
    """The module that a Rust file is, as its tests name it, also one in `tests`."""
    if found := re.fullmatch(r"[\w-]+/tests/(.+)\.rs", str(file.relative_to(CRATES))):
        return "::".join(part for part in found[1].split("/") if part not in ("main", "mod"))
    return module_of(file.relative_to(ROOT))


def having(campaign, files):
    """Those of the files that have this test or this property themselves."""
    kind, _, name = campaign.partition(" ")
    if kind == "test":
        return [file for file in files if test_module(file) == name.rpartition("::")[0]]
    # A property says its name to Ephyra, and `NAME::VARIANT` is the same one for other code.
    says = rf'(?:\.name|\bconfig)\(\s*"{re.escape(name.partition("::")[0])}"'
    return [file for file in files if re.search(says, file.read_text())]


@cache
def behind(campaign):
    """(program, crate, files) of a `test` or a `generated` line. In a library, only the file that has it."""
    kind, _, name = campaign.partition(" ")
    found = []
    for program, (crate, files) in test_programs().items():
        if kind == "test" and name.partition("::")[0] != program:
            continue
        here = having(campaign, files)
        is_library = crate.replace("-", "_") == program
        if here or (kind == "test" and not is_library):
            found.append((program, crate, here if is_library else files))
    # If two have the name, nobody can tell which one ran.
    return found[0] if len(found) == 1 else (None, None, [])


def code(files):
    """What Rust files say, without their comments."""
    text = "\n".join(re.sub(r"(?:^|\s)//.*", "", line) for file in files for line in file.read_text().splitlines())
    return re.sub(r"/\*.*?\*/", "", text, flags=re.S)


ITEM = re.compile(r"^pub(?:\([a-z]+\))? (?:const |async |unsafe )*"
                  r"(?:fn|struct|enum|trait|const|type|static) (\w+)", re.M)


def not_run(campaign, item, owner):
    """Why the test doesn't run this item of the owner: a public one of a Rust file, or a file that is no
    Rust, such as the rights of a role."""
    program, _, files = behind(campaign)
    if not files:
        return "no Rust test has this name, or more than one"
    if item in owner and not module_of(item):
        item = Path(item).name
    elif not any(item in ITEM.findall((ROOT / path).read_text()) for path in owner if module_of(path)):
        return f"no file of its `owner` offers `{item}`"
    # To name something in a `use` is not to use it.
    text = re.sub(r"^\s*(?:pub )?use [^;]*;", "", code(files), flags=re.M)
    return None if re.search(rf"\b{re.escape(item)}\b", text) else f"`{program}` does not use `{item}`"


@cache
def routes(crate):
    """What a server answers, such as `GET /api/version`. The tests of its crate compare this file with the
    routes of the program."""
    file = CRATES / crate / "openapi.json"
    paths = json.loads(file.read_text())["paths"] if file.is_file() else {}
    return {f"{method.upper()} {path}" for path, methods in paths.items() for method in methods}


def not_asked(campaign, asked, guarantee):
    """Why the test doesn't ask the real server for each of these routes, or why nothing shows that the owner
    answers there. Many files are behind a route, so that takes a bug in the owner that this very test has
    noticed."""
    program, crate, files = behind(campaign)
    if not files:
        return "no Rust test has this name, or more than one"
    if not asked:
        return "`asks` names no request"
    for route in asked:
        if route not in routes(crate):
            return f"{crate} has no `{route}`"
    # Cargo gives a test this only for a program of its own crate.
    if f'"CARGO_BIN_EXE_{crate}"' not in code(files):
        return f"`{program}` does not start the program {crate}"
    # What only the tests need is not in it.
    if without := sorted(crates_of(guarantee["owner"]) - built_from(crate)):
        return f"the program {crate} is built without {', '.join(without)}"
    # Another test of the program can ask for it, so the program as a whole says nothing.
    text = code(having(campaign, files))
    for path in (route.partition(" ")[2] for route in asked):
        if not re.search(rf'["}}]{re.escape(path)}"', text):
            return f"the file with this test does not ask for `{path}`"
    if not any(noticed(listed, guarantee["owner"], [campaign]) for listed in guarantee.get("planted", [])):
        return "no list in `planted` has a bug in its `owner` that this very line notices"
    return None


def source(campaign, guarantee):
    """(what the line is about, nothing), or (nothing, why it is not about this guarantee). A control has to
    be about the same as what it is a control for: a specification, a module, a crate, a test program or a route."""
    kind, _, name = campaign.partition(" ")
    owner, specs = guarantee["owner"], guarantee.get("spec", [])
    crates, top = crates_of(owner), re.split(r"::|/", name)[0]
    if kind == "chart":
        if top not in {Path(path).parent.name for path in specs if path.endswith(".tla")}:
            return None, f"no chart of {top} is in its `spec`"
        return f"{top}/", None
    if kind in ("model", "inductive", "trace", "driver"):
        if top not in {Path(path).stem for path in specs if path.endswith(".spock")}:
            return None, f"{top}.spock is not in its `spec`"
        if kind == "driver" and not crates & driven(name):
            return None, f"none of its owner's crates is in what {name} starts"
        return top, None
    if kind == "theorem":
        found = [path for path in specs if path.endswith(".lean") and name in theorems(path)]
        return (found[0], None) if found else (None, "no file of its `spec` has this theorem")
    if kind == "proof":
        crate = translated().get(name.partition(".")[0])
        if crate not in crates:
            return None, f"{crate or name} is not a translated crate of its `owner`"
        return crate, None
    if kind == "refinement":
        prefix = name.partition(".")[0]
        crate = translated().get(prefix)
        if crate not in crates:
            return None, f"{crate or name} is not a translated crate of its `owner`"
        folder = translated_folders()[prefix]
        refinement_file = campaigns.PROOFS / folder / "Refinement.lean"
        path = refinement_file.relative_to(ROOT) if refinement_file.is_relative_to(ROOT) else refinement_file
        if not refinement_file.is_file() or name not in theorems(path):
            return None, f"{folder}/Refinement.lean has no theorem {name}"
        return crate, None
    if kind in ("harness", "test"):
        if own := [module_of(path) for path in owner if is_in(name, path)]:
            return max(own, key=len), None
        if kind == "harness":
            return None, "it is not in a module of its `owner`"
    for pattern, item in guarantee.get("runs", {}).items():
        if fnmatchcase(campaign, pattern):
            why = not_run(campaign, item, owner)
            return (None, why) if why else (behind(campaign)[0], None)
    for pattern, asked in guarantee.get("asks", {}).items():
        if fnmatchcase(campaign, pattern):
            why = not_asked(campaign, asked, guarantee)
            return (None, why) if why else (", ".join(asked), None)
    return None, "neither `runs` nor `asks` says what of its `owner` this runs"


def crates_run(campaign):
    """The crates that the line says something about, if it ran real code."""
    kind, _, name = campaign.partition(" ")
    if kind == "driver":
        return driven(name)
    if kind not in ("generated", "test") or not (crate := behind(campaign)[1]):
        return set()
    # Cargo builds a test with what only the tests of its own crate need, and not with what those of the
    # crates below need.
    return built_from(crate).union(*map(built_from, needs(crate, "dev-dependencies")))


# Lists of planted bugs. A bug is (its file, the lines that notice it).


def all_planted_in_ci(crate):
    """Whether the jobs plant all of Kani's controls for a crate, which can be in parts."""
    named = [words.split() for file in campaigns.WORKFLOWS.glob("*.yml") for words in re.findall(
        r"kani_controls\.py((?: [\w/-]+)*)$", file.read_text(), re.M)]
    parts = {words[-1] if words and "/" in words[-1] else "1/1" for words in named
             if crate in words or not [word for word in words if "/" not in word]}
    return any({f"{part}/{of}" for part in range(1, int(of) + 1)} <= parts
               for of in {part.partition("/")[2] for part in parts})


def bugs_for_kani():
    import kani_controls
    for (crate, file, module), bugs in kani_controls.CONTROLS.items():
        path = f"bitmagnet-rs/crates/{crate}/{file}"
        if not all_planted_in_ci(crate):
            raise SystemExit(f"no job plants all the bugs of {crate}")
        for _, harness, _, *edits in bugs:
            kani_controls.planted((ROOT / path).read_text(), edits)
            yield path, {f"harness {crate.replace('-', '_')}::{module}::{harness}"}


def in_a_job(script):
    return any(re.search(rf"^[^#\n]*\b{re.escape(script)}", file.read_text(), re.M)
               for file in campaigns.WORKFLOWS.glob("*.yml"))


def runs_property(binary, test, name):
    """Whether this test of a program says this name to Ephyra."""
    program, _, files = behind(f"generated {name}")
    # The test itself, up to its last line.
    written = rf'(?ms)^( *)(?:async )?fn {test.rpartition("::")[2]}\(.*?^\1}}'
    return program == binary and any(re.search(f'"{re.escape(name)}"', body[0]) for file in files
                                     for body in re.finditer(written, file.read_text()))


def bugs_for_tests(name):
    """What notices each bug of a list: tests, drivers, and the promises that lose their proof."""
    import planted_bugs
    import proof_controls
    if not in_a_job("planted_bugs.py run"):
        raise SystemExit("no workflow plants its bugs")
    programs, bugs, _ = planted_bugs.that_fit(name)
    if any(bug.unproven for bug in bugs) and not in_a_job("proof_controls.py"):
        raise SystemExit("no workflow plants its bugs for the proofs")
    for bug in bugs:
        lines = set()
        for catch in bug.caught_by:
            program = programs[catch.program]
            if isinstance(catch, planted_bugs.Leaves):
                lines.add(f"driver {program.spec}::{catch.driver}")
            elif isinstance(catch, planted_bugs.Fails):
                named = re.search(r"--test (\S+)", program.cargo)
                binary = named[1] if named else re.search(r"-p (\S+)", program.cargo)[1].replace("-", "_")
                lines.add(f"test {binary}::{catch.test}")
                if catch.property:
                    if not runs_property(binary, catch.test, catch.property):
                        raise SystemExit(f"{catch.test} in {binary} does not run {catch.property}")
                    lines.add(f"generated {catch.property}")
        for catch in bug.unproven:
            folder = proof_controls.folder_of(bug)
            targets = proof_controls.targets(folder)
            lines |= {f"{targets[name][0]} {targets[name][1]}" for name in catch.loses}
        # Roles and migrations are beside the workspace.
        yield posixpath.normpath(f"bitmagnet-rs/{bug.file}"), lines


@cache
def planted(listed):
    """(the bugs of a list, nothing), or (none, why they don't count)."""
    try:
        if listed == "kani_controls.py":
            bugs = tuple(bugs_for_kani())
        elif found := re.fullmatch(r"planted/([a-z0-9-]+)\.toml", listed):
            bugs = tuple(bugs_for_tests(found[1]))
        else:
            return (), "it is no list of planted bugs"
    except SystemExit as why:
        return (), str(why)
    return (bugs, None) if bugs else ((), "it is empty")


@cache
def noticed_by_tests(listed):
    """The bugs of a list that a test notices."""
    import planted_bugs
    return {bug.name for bug in planted_bugs.read(Path(listed).stem).bugs if bug.caught_by}


@cache
def without_a_test():
    """[(its file, the bug, its list)] of those that no test notices yet, in any list."""
    import planted_bugs
    return [(f"bitmagnet-rs/{bug.file}", bug.name, f"planted/{path.name}")
            for path in sorted(planted_bugs.LISTS.glob("*.toml")) for bug in planted_bugs.read(path.stem).bugs
            if bug.no_test_yet]


def noticed(listed, files, lines):
    """How many bugs of a list are in one of these files, and noticed by one of these lines."""
    return sum(file in files and bool(by & set(lines)) for file, by in planted(listed)[0])
