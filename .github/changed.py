#!/usr/bin/env python3
"""What does a pull request have to run? CI leaves out what its changes cannot reach.

  changed.py images NAME...    of these images, a JSON list of the ones to build
  changed.py jobs WORKFLOW     the same for the jobs of checks.yml, or the languages of codeql.yml
  changed.py proofs            for proofs.yml: which of its proofs have nothing new to say
  changed.py controls          whether this script itself gives the right answers

A pull request is checked out as a merge, so its changes are those against the merge's first
parent. Everywhere else, and whenever something is unclear, everything runs.

JOBS has the paths that a job does not read. Any other path makes it run, a new one too.

The proofs are about a few files, so there it is the other way round: they run if one of these has
changed. That also holds on the main line, where a push is compared with what was there before it.
The answer only takes runs away. Without an answer, proofs.yml runs all of them. Of campaigns.py,
which also runs all models and drivers, only the part counts that a proof uses.

What an image is made of stands in its Dockerfile: the packages behind `cargo build -p`, and what
`COPY` takes from outside of `bitmagnet-rs`. Of the files that all images share, only the part
counts that this one uses: of `Cargo.toml` and `Cargo.lock` its dependencies, and of the workflow
the job that builds it. That the lock file fits to all manifests is checked by the clippy job.

Each answer also goes into a notice, and verified.py takes no other reason for a skipped job.
"""

import ast
import json
import os
import re
import subprocess
import sys
import tomllib
from fnmatch import fnmatchcase
from pathlib import Path

sys.dont_write_bytecode = True
from verified import RECORD, names, starts, triggers

ROOT = Path(__file__).resolve().parents[1]
RUST = ROOT / "bitmagnet-rs"
WORKFLOW = ".github/workflows/rust.yml"
MANIFEST = "bitmagnet-rs/Cargo.toml"
LOCK = "bitmagnet-rs/Cargo.lock"


def crates():
    """The crates of the workspace: their directory, and the packages that each needs."""
    found = {}
    for file in RUST.glob("crates/*/Cargo.toml"):
        manifest = tomllib.loads(file.read_text())
        # Dependencies of tests do not get into an image.
        tables = [manifest, *manifest.get("target", {}).values()]
        needs = {spec.get("package", name) if isinstance(spec, dict) else name
                 for table in tables for kind in ("dependencies", "build-dependencies")
                 for name, spec in table.get(kind, {}).items()}
        found[manifest["package"]["name"]] = file.parent.name, needs
    return found


class Image:
    def __init__(self, name, workspace):
        self.name = name
        text = (RUST / f"docker/Dockerfile.{name}").read_text()
        commands = re.sub(r"\\\n", " ", re.sub(r"(?m)^\s*#.*\n", "", text))
        todo = [package for line in re.findall(r"cargo build[^\n]*", commands)
                for package in re.findall(r"(?:-p|--package)[ =](\S+)", line)]
        if not todo:
            raise SystemExit(f"the Dockerfile of {name} names no package")
        # The crates of the workspace that are in it, and all packages that these name.
        self.crates, self.needs = {}, set()
        while todo:
            package = todo.pop()
            if package in workspace and package not in self.crates:
                self.crates[package], needs = workspace[package]
                self.needs |= needs
                todo += needs
        self.copied = {path.removeprefix("./").rstrip("/")
                       for line in re.findall(r"(?m)^COPY +(?!--from)(.*)$", commands)
                       for path in line.split()[:-1]} - {".", "", "bitmagnet-rs"}

    def manifest(self, text):
        """What the manifest of the workspace says for this image."""
        manifest = tomllib.loads(text)
        workspace = manifest["workspace"]
        workspace.pop("members")
        # An alias can stand for another package, so it stays.
        workspace["dependencies"] = {
            name: spec for name, spec in workspace.get("dependencies", {}).items()
            if name in self.needs or isinstance(spec, dict) and "package" in spec}
        return manifest

    def locked(self, text):
        """All packages from elsewhere that are in it, with their versions."""
        packages = {}
        for package in tomllib.loads(text)["package"]:
            packages.setdefault(package["name"], []).append(package)
        # An entry is a name, with the version if the file has more than one. For a crate of the
        # workspace it also lists what only the tests use.
        todo = [entry for crate in self.crates for package in packages.get(crate, [])
                for entry in package.get("dependencies", []) if entry.split()[0] in self.needs]
        seen, used = set(), set()
        while todo:
            entry = todo.pop()
            if entry in seen:
                continue
            seen.add(entry)
            name, *version = entry.split()
            for package in packages[name]:
                if "source" in package and version[:1] in ([], [package["version"]]):
                    used.add((name, package["version"], package["source"], package.get("checksum")))
                    todo += package.get("dependencies", [])
        return used

    def job(self, text):
        """The part of the workflow that builds it."""
        found = [job for job in re.split(r"(?m)^  (?=[a-z-]+:$)", text)
                 if f"docker/Dockerfile.{self.name}\n" in job]
        if len(found) != 1:
            raise SystemExit(f"{len(found)} jobs build the image {self.name}")
        return found[0]

    def is_changed_by(self, file, before, after):
        """`before` and `after` read a file as it was, and as it is now."""
        if any(file == path or file.startswith(path + "/") for path in self.copied):
            return True
        part = {WORKFLOW: self.job, MANIFEST: self.manifest, LOCK: self.locked}.get(file)
        if part:
            return part(before(file)) != part(after(file))
        parts = file.split("/")
        if parts[0] != "bitmagnet-rs" or file.endswith(".md"):
            return False
        if parts[1] in (".semguard", "semguard.toml"):
            return False
        if parts[1] == "docker":
            return parts[2] in (f"Dockerfile.{self.name}", f"Dockerfile.{self.name}.dockerignore")
        if parts[1] == "crates":
            return parts[2] in self.crates.values()
        return True


def to_build(images, files, before, after):
    workspace = crates()
    build = []
    for image in images:
        why = [file for file in files if Image(image, workspace).is_changed_by(file, before, after)]
        print(f"{image}: " + (f"build, because of {len(why)} files such as {why[0]}" if why
                              else "nothing that it is made of has changed"), file=sys.stderr)
        if why:
            build.append(image)
    return build


def record(workflow, jobs=(), without=(), since=None):
    """Says on GitHub which jobs are left out, by the names that they have there, and which parts of a job. And the
    commit that this is compared with. It also has to say that it leaves out nothing."""
    called = names((ROOT / workflow).read_text())
    said = json.dumps({"jobs": [called[job] for job in jobs], "without": list(without), "since": since})
    said = said.replace("%", "%25")
    print(f"::notice title={RECORD}::{said}", file=sys.stderr)


def git(*args):
    return subprocess.run(["git", "-C", str(ROOT), *args], check=True, capture_output=True,
                          text=True).stdout


def changes():
    """What a pull request starts from, and the files that it changes. None if this is none."""
    parents = git("rev-list", "--parents", "-n1", "HEAD").split()[1:]
    if os.environ.get("GITHUB_EVENT_NAME") != "pull_request" or len(parents) != 2:
        return None
    files = git("diff", "--name-only", "--no-renames", "-z", parents[0], "HEAD").split("\0")[:-1]
    return parents[0], files


def images_to_build(images):
    if not (changed := changes()):
        record(WORKFLOW)
        return images
    base, files = changed
    build = to_build(images, files, lambda file: git("show", f"{base}:{file}"),
                     lambda file: (ROOT / file).read_text())
    workspace, text = crates(), (ROOT / WORKFLOW).read_text()
    record(WORKFLOW, [Image(image, workspace).job(text).partition(":")[0] for image in images if image not in build],
           since=base)
    return build


# What the jobs for Go do not read. A `*` stands for slashes, too.
NO_GO = ["bitmagnet-rs/*", "bitmagnet-lean/*", "bitmagnet-proofs/*", "docs/*",
         ".github/workflows/*", "AGENTS.md", "CLAUDE.md", "FORK_WORKFLOW.md", "README.md"]
# What they do read there.
GO_ALL_THE_SAME = [
    "bitmagnet-rs/proto/*",  # `generated` makes Go code from it.
    "bitmagnet-rs/crates/bitmagnet-tmdb/src/go_status_text.tsv",  # internal/tmdb tests it.
    "bitmagnet-rs/fixtures/dht_runtime_lifecycle.json",  # tools/parity tests it.
]
# JavaScript and Ruby stand in none of these. CodeQL looks for JavaScript in workflows, too.
NO_SCRIPTS = ["bitmagnet-rs/*", "bitmagnet-lean/*", "bitmagnet-proofs/*", "docs/*", "internal/*",
              "cmd/*", "tools/*", "migrations/*", "testdata/*", "go.mod", "go.sum", "*.go", "*.md"]
GO = NO_GO, GO_ALL_THE_SAME
# For each workflow its jobs, with the paths that a job does not read, and exceptions from these.
# `lint` is not here, because Prettier reads everything.
JOBS = {
    "checks.yml": {"test": GO, "generated": GO, "golden-files": GO, "corpus": GO},
    "codeql.yml": {
        "go": GO,
        "javascript-typescript": (NO_SCRIPTS, []),
        "ruby": ([*NO_SCRIPTS, ".github/*", "graphql/*", "webui/*", "webui-react/*"], []),
    },
}


def is_read_by(workflow, job, file):
    if file in (f".github/workflows/{workflow}", ".github/changed.py"):
        return True
    unread, exceptions = JOBS[workflow][job]

    def is_one_of(patterns):
        return any(fnmatchcase(file, pattern) for pattern in patterns)

    return not is_one_of(unread) or is_one_of(exceptions)


def to_run(workflow, files):
    run = []
    for job in JOBS[workflow]:
        why = [file for file in files if is_read_by(workflow, job, file)]
        print(f"{job}: " + (f"runs, because of {len(why)} files such as {why[0]}" if why
                            else "reads nothing that has changed"), file=sys.stderr)
        if why:
            run.append(job)
    return run


def jobs_to_run(workflow):
    path = f".github/workflows/{workflow}"
    if not (changed := changes()):
        record(path)
        return list(JOBS[workflow])
    base, files = changed
    run = to_run(workflow, files)
    left = [job for job in JOBS[workflow] if job not in run]
    if workflow == "codeql.yml":
        # The languages share one job.
        record(path, [] if run else ["analyze"], left, base)
    else:
        record(path, left, since=base)
    return run


SPEC = "docs/dev/rust-rewrite/spec"
PROOFS = ".github/workflows/proofs.yml"
# This script is not one of these: its controls say whether it decides well, and no proof does.
CAMPAIGNS = f"{SPEC}/campaigns.py"
ABOUT_LEAN = ["bitmagnet-proofs/*", "bitmagnet-lean/Theorems.lean", "bitmagnet-lean/Bitmagnet/*",
              "bitmagnet-lean/lakefile.toml", MANIFEST, CAMPAIGNS, f"{CAMPAIGNS} proofs", PROOFS]
ABOUT_KANI = [CAMPAIGNS, PROOFS]
ABOUT_HARNESSES = [MANIFEST, f"{CAMPAIGNS} harnesses"]
PLANTED_BUGS = [f"{SPEC}/kani_controls.py", f"{SPEC}/controls.py"]
ABOUT_PLANTED_BUGS = [*PLANTED_BUGS, f"{CAMPAIGNS} planted bugs"]
# What campaigns.py does for other commands. proofs.yml uses none of these.
OTHER_COMMANDS = {"start", "ignored", "everywhere", "verdict", "no_longer_expected"}


def part_for(text, wanted, runs):
    """What these names of a Python file need of it, by name. `runs`: it is a program, and `wanted` its commands.

    A comment or a docstring is no part of anything. A statement that makes no name belongs to all."""
    made, todo, found = {}, list(wanted), {"": []}
    for node in ast.parse(text).body:
        targets = [name for target in getattr(node, "targets", None) or [getattr(node, "target", None)]
                   for name in (target.elts if isinstance(target, ast.Tuple) else [target])]
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            made.setdefault(node.name, []).append(node)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for name in node.names:
                one = ast.Import([name]) if isinstance(node, ast.Import) else ast.ImportFrom(
                    node.module, [name], node.level)
                made.setdefault((name.asname or name.name).partition(".")[0], []).append(one)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)) and all(isinstance(it, ast.Name) for it in targets):
            for target in targets:
                made.setdefault(target.id, []).append(node)
        elif isinstance(node, ast.If) and ast.unparse(node.test) == "__name__ == '__main__'":
            if runs:
                found[""].append(node)
        elif not (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)):
            found[""].append(node)

    def named_in(nodes):
        return [it.id for node in nodes for it in ast.walk(node) if isinstance(it, ast.Name)]

    todo += named_in(found[""])
    while todo:
        name = todo.pop()
        if name in found or name not in made or runs and name in OTHER_COMMANDS:
            continue
        found[name] = made[name]
        if name == "KINDS":
            # Of the commands only those that are asked for.
            table = made[name][0].value
            found[name] = [ast.Tuple([key, value]) for key, value in zip(table.keys, table.values)
                           if ast.literal_eval(key) in wanted]
        todo += named_in(found[name])

    def told(node):
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and ast.get_docstring(node) is not None:
            node.body = node.body[1:]
        return ast.dump(node)

    return {name: [told(node) for node in nodes] for name, nodes in found.items()}


def parts_of_campaigns(before, after, planted_bugs):
    """What of campaigns.py has changed for proofs.yml, out of these two texts. `planted_bugs` are those of the scripts
    that import it."""
    used = {name for text in planted_bugs for name in re.findall(r"\bcampaigns\.(\w+)", text)}
    for what, wanted, runs in (("proofs", {"proofs"}, True), ("harnesses", {"harnesses"}, True),
                               ("planted bugs", used, False)):
        if part_for(before, wanted, runs) != part_for(after, wanted, runs):
            yield f"{CAMPAIGNS} {what}"


def lean_has_to_run(files, sections):
    """`files` have changed, and so have these `sections` of campaigns.txt."""
    translated = [f"bitmagnet-rs/crates/{line.split()[0]}/*"
                  for line in (ROOT / "bitmagnet-proofs/crates.txt").read_text().splitlines()
                  if line.strip() and not line.startswith("#")]
    return "proofs" in sections or any(
        fnmatchcase(file, pattern) for file in files for pattern in ABOUT_LEAN + translated)


def kani_runs():
    """The runs that proofs.yml has, one for each machine."""
    return re.findall(r"(?m)^ +- ((?:campaigns|kani_controls)\.py .+)$", (ROOT / PROOFS).read_text())


def built_from(names, workspace):
    """The directories of these crates, and of all in the workspace that they need."""
    todo, found = list(names), {}
    while todo:
        name = todo.pop()
        if name in workspace and name not in found:
            found[name], needs = workspace[name]
            todo += needs
    return set(found.values())


def kani_has_to_run(run, files, sections, proven, workspace):
    """`proven` are the files with a harness, now or before: one that is gone has to be missed.

    The harnesses of a crate run if anything in it has changed, or in a crate with harnesses that it
    is built from. The planted bugs say something about the proofs, so there only files with a
    harness count."""
    script, *words = run.split()
    crates = {word.partition("::")[0] for word in words if word.startswith("bitmagnet-")}
    if "kani" in sections or not crates or not crates <= workspace.keys():
        return True
    inside = tuple(f"bitmagnet-rs/crates/{name}/" for name in built_from(crates, workspace))
    if script == "campaigns.py":
        others = ABOUT_KANI + ABOUT_HARNESSES
        of_crates = tuple({"/".join(file.split("/")[:3]) + "/" for file in proven if file.startswith(inside)})
        return any(file in others or file.startswith(of_crates) for file in files)
    others = ABOUT_KANI + ABOUT_PLANTED_BUGS
    return any(file in others or file in proven and file.startswith(inside) for file in files)


def before_this():
    """The commit to compare with for the proofs. None if there is none.

    On the main line this is the last one that is verified, and proofs.yml says which. The one just before may have
    lost its run to a newer one, and then nobody has looked at its changes."""
    if os.environ.get("GITHUB_EVENT_NAME") != "push":
        return (changes() or [None])[0]
    try:
        return git("rev-parse", "--verify", f"{os.environ.get('BEFORE', '')}^{{commit}}").strip()
    except subprocess.CalledProcessError:
        return None


def section(text, name):
    """The lines of campaigns.txt for one job."""
    return [line for part in re.split(r"(?m)^(?=\[)", text) if part.startswith(f"[{name}]\n")
            for line in part.splitlines()]


def with_harness(commit):
    found = subprocess.run(["git", "-C", str(ROOT), "grep", "-lE", r"(kani::proof|cfg\(kani\))", commit,
                            "--", "bitmagnet-rs/crates/*.rs"], capture_output=True, text=True, check=False)
    if found.returncode > 1:
        raise SystemExit(found.stderr)
    return {line.partition(":")[2] for line in found.stdout.splitlines()}


def proofs_to_run():
    """What proofs.yml asks for. A line that is missing there means that it all runs."""
    if not (base := before_this()):
        print("nothing to compare with, so all of it runs", file=sys.stderr)
        record(PROOFS)
        return
    files = git("diff", "--name-only", "--no-renames", "-z", base, "HEAD").split("\0")[:-1]
    how_many = len(files)
    if CAMPAIGNS in files:
        # What stands there for models and drivers says nothing about a proof.
        files.remove(CAMPAIGNS)
        files += parts_of_campaigns(git("show", f"{base}:{CAMPAIGNS}"), git("show", f"HEAD:{CAMPAIGNS}"),
                                    [git("show", f"HEAD:{file}") for file in PLANTED_BUGS])
    campaigns = [git("show", f"{commit}:{SPEC}/campaigns.txt") for commit in (base, "HEAD")]
    sections = {name for name in ("proofs", "kani")
                if section(campaigns[0], name) != section(campaigns[1], name)}
    proven, workspace = with_harness(base) | with_harness("HEAD"), crates()
    runs = kani_runs()
    without = [run for run in runs if not kani_has_to_run(run, files, sections, proven, workspace)]
    print(f"{how_many} files have changed, and {len(without)} of {len(runs)} runs of Kani are left out",
          file=sys.stderr)
    left = []
    if not lean_has_to_run(files, sections):
        left.append("proofs")
        yield "lean=unchanged"
    if runs and without == runs:
        left.append("kani")
        yield "kani=unchanged"
    record(PROOFS, left, without, base)
    yield "without=" + json.dumps([{"run": run} for run in without])


ALL = ["search", "filesearch", "graphql", "process-torrent-batch", "process-torrent-worker",
       "dht-observe"]
WORKERS = ["process-torrent-batch", "process-torrent-worker"]
RELEASED = '[profile.release]\nlto = "thin"\n'
# A file, what is replaced in it, and the images that this changes. Written by hand, from what each
# program does.
CONTROLS = [
    ("bitmagnet-rs/crates/bitmagnet-common/src/lib.rs", None, ALL),
    ("bitmagnet-rs/crates/bitmagnet-parquet/src/seal.rs", None, ["filesearch"]),
    # The GraphQL API reprocesses torrents with it.
    ("bitmagnet-rs/crates/bitmagnet-processor/src/persist.rs", None, ["graphql", *WORKERS]),
    ("bitmagnet-rs/crates/bitmagnet-dht-observe/src/main.rs", None, ["dht-observe"]),
    ("bitmagnet-rs/crates/bitmagnet-live-parity/Cargo.toml", None, []),
    ("bitmagnet-rs/proto/any.proto", None, ALL),
    ("bitmagnet-rs/rust-toolchain.toml", None, ALL),
    ("bitmagnet-rs/docker/Dockerfile.search", None, ["search"]),
    ("bitmagnet-rs/docker/Dockerfile.graphql.dockerignore", None, ["graphql"]),
    ("bitmagnet-rs/README.md", None, []),
    ("bitmagnet-rs/semguard.toml", None, []),
    ("bitmagnet-rs/.semguard/check.py", None, []),
    ("internal/classifier/classifier.core.yml", None, ["graphql", *WORKERS]),
    ("internal/importer/importer.go", None, []),
    ("docs/dev/rust-rewrite/spec/batch_queue.spock", None, []),
    (MANIFEST, ("members = [", 'members = [\n    "crates/new",'), []),
    (MANIFEST, ("[workspace]\n", RELEASED + "[workspace]\n"), ALL),
    # DuckDB is in one image. Serde is in all of them, below other packages.
    (LOCK, ('name = "libduckdb-sys"\nversion = "', 'name = "libduckdb-sys"\nversion = "9'),
     ["filesearch"]),
    (LOCK, ('name = "serde_core"\nversion = "', 'name = "serde_core"\nversion = "9'), ALL),
    # Property tests use it, and no program does.
    (LOCK, ('name = "ephyra"\nversion = "', 'name = "ephyra"\nversion = "9'), []),
    (WORKFLOW, ("  clippy:\n", "  clippy:\n    timeout-minutes: 9\n"), []),
    (WORKFLOW, ("  docker-dht-observe:\n", "  docker-dht-observe:\n    timeout-minutes: 9\n"),
     ["dht-observe"]),
]

GO_JOBS = ["test", "generated", "golden-files", "corpus"]
SCRIPTS = ["javascript-typescript", "ruby"]
# Changed files, and what runs then of checks.yml and of codeql.yml.
PATHS = [
    (["bitmagnet-rs/crates/bitmagnet-queue/src/lib.rs", "bitmagnet-rs/Cargo.lock"], [], []),
    (["docs/dev/rust-rewrite/spec/batch_queue.spock", "bitmagnet-lean/lakefile.toml",
      "bitmagnet-proofs/tools.sh"], [], []),
    (["README.md"], [], []),
    (["internal/importer/importer.go"], GO_JOBS, ["go"]),
    (["bitmagnet-rs/README.md", "go.sum"], GO_JOBS, ["go"]),
    (["migrations/00001_init.sql"], GO_JOBS, ["go"]),
    (["testdata/parity/dht/health.jsonl"], GO_JOBS, ["go"]),
    # Go reads these three, although they are the Rust port's.
    (["bitmagnet-rs/proto/bitmagnet/search.proto"], GO_JOBS, ["go"]),
    (["bitmagnet-rs/crates/bitmagnet-tmdb/src/go_status_text.tsv"], GO_JOBS, ["go"]),
    (["bitmagnet-rs/fixtures/dht_runtime_lifecycle.json"], GO_JOBS, ["go"]),
    (["bitmagnet-rs/fixtures/another.json"], [], []),
    (["webui/src/app/app.component.ts"], GO_JOBS, ["go", "javascript-typescript"]),
    (["bitmagnet.io/_plugins/schemas.rb"], GO_JOBS, ["go", *SCRIPTS]),
    # `generated` writes this one, so an edit by hand has to start it.
    (["bitmagnet.io/schemas/classifier-0.1.json"], GO_JOBS, ["go", *SCRIPTS]),
    (["a-new-folder/file"], GO_JOBS, ["go", *SCRIPTS]),
    ([".github/actions/postgres-without-disk/action.yml"], GO_JOBS,
     ["go", "javascript-typescript"]),
    # A workflow runs all of itself if it has changed, and this script decides for both.
    ([".github/workflows/rust.yml"], [], ["javascript-typescript"]),
    ([".github/workflows/checks.yml"], GO_JOBS, ["javascript-typescript"]),
    ([".github/workflows/codeql.yml"], [], ["go", *SCRIPTS]),
    ([".github/changed.py"], GO_JOBS, ["go", *SCRIPTS]),
    ([], [], []),
]
CRATES = "bitmagnet-rs/crates"
# Changed files, changed sections of campaigns.txt, whether the proofs of Lean run then, and which
# runs of Kani do: all, or those that have one of these words.
PROOF_PATHS = [
    (["README.md", f"{CRATES}/bitmagnet-graphql/src/lib.rs", "docs/dev/rust-rewrite/spec/README.md"],
     [], False, []),
    ([".github/workflows/rust.yml", ".github/changed.py", LOCK, f"{SPEC}/batch_queue.spock"], [], False, []),
    ([], ["drive-pg"], False, []),
    ([], ["proofs"], True, []),
    ([], ["kani"], False, ["bitmagnet"]),
    ([PROOFS], [], True, ["bitmagnet"]),
    ([CAMPAIGNS], [], True, ["bitmagnet"]),
    ([f"{CAMPAIGNS} proofs"], [], True, []),
    ([f"{CAMPAIGNS} harnesses"], [], False, ["harnesses"]),
    ([f"{CAMPAIGNS} planted bugs"], [], False, ["kani_controls.py"]),
    ([MANIFEST], [], True, ["harnesses"]),
    ([f"{SPEC}/kani_controls.py"], [], False, ["kani_controls.py"]),
    ([f"{SPEC}/controls.py"], [], False, ["kani_controls.py"]),
    # A file without a harness, and one with.
    ([f"{CRATES}/bitmagnet-dht/src/receive.rs"], [], False, ["harnesses bitmagnet-dht"]),
    ([f"{CRATES}/bitmagnet-dht/src/inbound.rs"], [], False, ["bitmagnet-dht"]),
    # The DHT is built from this one, and not from the next.
    ([f"{CRATES}/bitmagnet-common/src/backoff.rs"], [], False, ["bitmagnet"]),
    ([f"{CRATES}/bitmagnet-queue/src/backoff.rs"], [], False, ["bitmagnet-queue"]),
    ([f"{CRATES}/bitmagnet-queue/src/worker.rs"], [], False, ["harnesses bitmagnet-bloom"]),
    ([f"{CRATES}/bitmagnet-routing-tree/src/lib.rs"], [], True, []),
    (["bitmagnet-proofs/Theorems.lean"], [], True, []),
    (["bitmagnet-lean/README.md"], [], False, []),
]
# What is replaced in campaigns.py, and which of its parts for proofs.yml that changes.
PARTS = [
    ("def drivers():\n", 'def drivers():\n    print("")\n', []),
    ("def from_spock_test(", "def from_spock_tests(", []),
    ("def start(directory):\n", 'def start(directory):\n    print("")\n', []),
    ("def main():\n", "# A comment.\ndef main():\n", []),
    ('    """Kani\'s report on', '    """The report on', []),
    ('    "models": (models, ', '    "others": (models, "other"),\n    "models": (models, ', []),
    ("import shutil\n", "import shutil\nimport calendar\n", []),
    ("def from_proofs(text):\n", 'def from_proofs(text):\n    print("")\n', ["proofs"]),
    ('    "proofs": (proofs, ', '    "proofs": (theorems, ', ["proofs"]),
    ("def from_kani(text, modules=()):\n", 'def from_kani(text, modules=()):\n    print("")\n', ["harnesses"]),
    ('"--harness-timeout", "4m"', '"--harness-timeout", "5m"', ["harnesses", "planted bugs"]),
    ("WORKS, WAITS = ", "WAITS, WORKS = ", ["proofs", "harnesses"]),
    ("import resource\n", "import other as resource\n", ["harnesses", "planted bugs"]),
    ('SPEC.parents[3] / "bitmagnet-rs"', 'SPEC.parents[3] / "rust"', ["harnesses", "planted bugs"]),
    # Both compare what ran with the list.
    ("def compare(", "def compare(more, ", ["proofs", "harnesses"]),
    ("def main():\n", 'def main():\n    print("")\n', ["proofs", "harnesses"]),
    ("def main():\n", 'print("")\n\n\ndef main():\n', ["proofs", "harnesses", "planted bugs"]),
]
# What each language of CodeQL is written in, and every such file has to make it run.
WRITTEN_IN = {
    "go": ("*.go",),
    "javascript-typescript": ("*.js", "*.jsx", "*.mjs", "*.cjs", "*.ts", "*.tsx", "*.html"),
    "ruby": ("*.rb", "*Gemfile"),
}


def control_paths():
    """What is wrong with JOBS."""
    for files, *expected in PATHS:
        found = [to_run(workflow, files) for workflow in JOBS]
        if found != expected:
            yield f"{files}: expected {expected}, found {found}"

    tracked = git("ls-files", "-z").split("\0")[:-1]
    for language, patterns in WRITTEN_IN.items():
        missed = [file for file in tracked if any(fnmatchcase(file, p) for p in patterns)
                  and not is_read_by("codeql.yml", language, file)]
        if missed:
            yield f"{len(missed)} files such as {missed[0]} do not make CodeQL run for {language}"
    for pattern in GO_ALL_THE_SAME:
        if not any(fnmatchcase(file, pattern) for file in tracked):
            yield f"{pattern} names no file"

    # A test with a build tag runs in rust.yml. Any other may only name a file that makes it run.
    for file in tracked:
        text = (ROOT / file).read_text() if file.endswith(".go") else ""
        if not re.search(r"(?m)^//go:build ", text):
            for named in set(re.findall(r'"((?:[\w.-]+/)+[\w.-]+)"', text)) & set(tracked):
                if not is_read_by("checks.yml", "test", named):
                    yield f"{file} names {named}, which does not make its test run"

    for workflow, jobs in JOBS.items():
        text = (ROOT / ".github/workflows" / workflow).read_text()
        for job in jobs:
            asks = f"if: contains(fromJSON(needs.changes.outputs.run), '{job}')\n"
            if workflow == "codeql.yml":
                asks = "if: needs.changes.outputs.run != '[]'\n"
            if asks not in text:
                yield f"{workflow} does not ask whether {job} has to run"


def control_proofs():
    """What is wrong with the choice of the proofs, or with how proofs.yml takes it."""
    runs, workspace, proven = kani_runs(), crates(), with_harness("HEAD")
    for files, sections, lean, words in PROOF_PATHS:
        if lean_has_to_run(files, sections) != lean:
            yield f"{files} {sections}: the proofs of Lean " + ("do not run" if lean else "run")
        expected = [run for run in runs if any(word in run for word in words)]
        found = [run for run in runs if kani_has_to_run(run, files, sections, proven, workspace)]
        if found != expected or words and not found:
            yield f"{files} {sections}: expected {expected}, found {found}"
    # A harness that is gone, and a crate that is.
    gone = f"{CRATES}/bitmagnet-bloom/src/old.rs"
    if not kani_has_to_run("campaigns.py harnesses bitmagnet-dht", [gone], [], {gone}, workspace):
        yield "a harness that is gone starts nothing"
    if not kani_has_to_run("campaigns.py harnesses bitmagnet-gone", [], [], set(), workspace):
        yield "a crate that is gone starts nothing"

    campaigns = (ROOT / CAMPAIGNS).read_text()
    planted_bugs = [(ROOT / file).read_text() for file in PLANTED_BUGS]
    for old, new, expected in PARTS:
        if campaigns.count(old) != 1:
            yield f"campaigns.py has not one {old!r}"
        found = list(parts_of_campaigns(campaigns, campaigns.replace(old, new), planted_bugs))
        if found != [f"{CAMPAIGNS} {part}" for part in expected]:
            yield f"campaigns.py with {new!r}: expected {expected}, found {found}"

    # Only `campaigns.name` shows what they need of it.
    for file, text in zip(PLANTED_BUGS, planted_bugs):
        if re.findall(r"(?m)^.*\bimport\b.*\bcampaigns\b.*$|^.*\bcampaigns import\b.*$", text) != ["import campaigns"]:
            yield f"{file} imports campaigns.py in another way"

    text = (ROOT / PROOFS).read_text()
    if called := OTHER_COMMANDS & set(re.findall(r"campaigns\.py (\w+)", text)):
        yield f"proofs.yml calls {called}, and a change of that starts nothing"
    # An output is empty if the first job has failed, and a job that needs that one then only runs with
    # `!cancelled()`.
    for asks in ("if: ${{ !cancelled() && needs.changes.outputs.lean != 'unchanged' }}\n",
                 "if: ${{ !cancelled() && needs.changes.outputs.kani != 'unchanged' }}\n",
                 "exclude: ${{ fromJSON(needs.changes.outputs.without || '[]') }}\n"):
        if text.count(asks) != 1:
            yield f"proofs.yml has no line {asks!r}"


# Changed files, and whether rust.yml starts for them. Semguard has a workflow of its own.
STARTS_RUST = [
    (["bitmagnet-rs/semguard.toml", "bitmagnet-rs/.semguard/check.py",
      "bitmagnet-rs/.semguard/rules/dht-loop.dl", ".github/workflows/semguard.yml"], False),
    (["bitmagnet-rs/.semguard/rules/dht-loop.dl", f"{CRATES}/bitmagnet-dht/src/lib.rs"], True),
    (["bitmagnet-rs/Cargo.lock"], True),
    (["bitmagnet-rs/README.md"], True),
    ([f"{SPEC}/assurance.toml"], True),
    (["internal/importer/importer.go"], True),
    (["webui/src/app/app.component.ts"], False),
]


def control_starts():
    """What is wrong with the `paths` of rust.yml."""
    text = (ROOT / WORKFLOW).read_text()
    events = triggers(text)
    if events["push"]["paths"] != events["pull_request"]["paths"]:
        yield "rust.yml has not the same paths for a push and for a pull request"
    for files, expected in STARTS_RUST:
        if any(starts(text, event, files) != expected for event in events):
            yield f"{files}: rust.yml " + ("does not start" if expected else "starts")


def controls():
    wrong = 0
    for why in (*control_paths(), *control_proofs(), *control_starts()):
        wrong += 1
        print(why)
    for file, change, expected in CONTROLS:
        def before(path):
            return (ROOT / path).read_text()

        def after(path, change=change):
            text = before(path)
            if change[0] not in text:
                raise SystemExit(f"{path} has no {change[0]!r}")
            return text.replace(*change, 1)

        found = to_build(ALL, [file], before, after)
        if found != expected:
            wrong += 1
            print(f"{file} {change or ''}: expected {expected}, found {found}")
    print(f"{len(CONTROLS) + len(PATHS) + len(PROOF_PATHS) + len(PARTS) + len(STARTS_RUST)} controls, {wrong} wrong")
    return wrong


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["controls"]:
            sys.exit(1 if controls() else 0)
        case ["images", *images] if images:
            print(json.dumps(images_to_build(images)))
        case ["proofs"]:
            print("\n".join(proofs_to_run()))
        case ["jobs", workflow] if workflow in JOBS:
            print(json.dumps(jobs_to_run(workflow)))
        case _:
            sys.exit(__doc__)
