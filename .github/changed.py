#!/usr/bin/env python3
"""What does a pull request have to run? CI leaves out what its changes cannot reach.

  changed.py images NAME...    of these images, a JSON list of the ones to build
  changed.py jobs WORKFLOW     the same for the jobs of checks.yml, or the languages of codeql.yml
  changed.py proofs            for proofs.yml: which of its proofs have nothing new to say
  changed.py storage-opt       for rust.yml: whether storage-opt files are affected ("true" or "false")
  changed.py controls          whether this script itself gives the right answers

A pull request is checked out as a merge, so its changes are those against the merge's first
parent. Everywhere else, and whenever something is unclear, everything runs.

JOBS has the paths that a job does not read. Any other path makes it run, a new one too.

The proofs are about a few files, so there it is the other way round: they run if one of these has
changed. That also holds on the main line, where a push is compared with what was there before it.
The answer only takes runs away. Without an answer, proofs.yml runs all of them.

What an image is made of stands in its Dockerfile: the packages behind `cargo build -p`, and what
`COPY` takes from outside of `bitmagnet-rs`. Of the files that all images share, only the part
counts that this one uses: of `Cargo.toml` and `Cargo.lock` its dependencies, and of the workflow
the job that builds it. That the lock file fits to all manifests is checked by the clippy job.

Each answer also goes into a notice, and verified.py takes no other reason for a skipped job.
"""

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
        self.workflow = (ROOT / WORKFLOW).read_text()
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
        """The part of the workflow that builds it. None if there is none, as before an image is new."""
        found = [job for job in re.split(r"(?m)^  (?=[a-z-]+:$)", text)
                 if f"docker/Dockerfile.{self.name}\n" in job]
        if len(found) > 1:
            raise SystemExit(f"{len(found)} jobs build the image {self.name}")
        return found[0] if found else None

    def is_changed_by(self, file, before, after):
        """`before` and `after` read a file as it was, and as it is now."""
        if any(file == path or file.startswith(path + "/") for path in self.copied):
            return True
        part = {WORKFLOW: self.job, MANIFEST: self.manifest, LOCK: self.locked}.get(file)
        if part:
            now = part(after(file))
            if now is None:
                raise SystemExit(f"no job builds the image {self.name}")
            return part(before(file)) != now
        parts = file.split("/")
        if parts[0] != "bitmagnet-rs" or file.endswith(".md"):
            return False
        if parts[1] in (".semguard", "semguard.toml"):
            return False
        if parts[1] == "docker":
            return (parts[2] in (f"Dockerfile.{self.name}", f"Dockerfile.{self.name}.dockerignore")
                    or f"docker/{parts[2]} " in self.job(self.workflow))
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
    "docs/dev/rust-rewrite/torrent-writers.md",  # internal/queue checks the inventory.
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
ABOUT_LEAN = ["bitmagnet-proofs/*", "bitmagnet-lean/Theorems.lean", "bitmagnet-lean/Bitmagnet/*",
              "bitmagnet-lean/lakefile.toml", "bitmagnet-lean/lean-toolchain",
              "bitmagnet-lean/slean-toolchain.json", "bitmagnet-lean/toolchain.py",
              ".github/actions/lean/*", MANIFEST, f"{SPEC}/campaigns.py", PROOFS]
# Their planted bugs also need these.
ABOUT_LEAN_BUGS = [f"{SPEC}/proof_controls.py", f"{SPEC}/planted_bugs.py", f"{SPEC}/controls.py",
                   f"{SPEC}/evidence.py", LOCK]
ABOUT_KANI = [f"{SPEC}/campaigns.py", PROOFS]
ABOUT_HARNESSES = [MANIFEST]
ABOUT_PLANTED_BUGS = [f"{SPEC}/kani_controls.py", f"{SPEC}/controls.py"]
# Files that affect the fast storage-opt proofs, oracle, bounded enumeration, and planted controls (#809).
ABOUT_STORAGE_OPT = [
    "bitmagnet-rs/crates/bitmagnet-storage-opt/*",
    "bitmagnet-rs/crates/bitmagnet-storage-bench/*",
    "bitmagnet-lean/Bitmagnet/StorageOpt/*",
    "bitmagnet-lean/Conformance/FileFilter.lean",
    "bitmagnet-lean/Theorems.lean",
    "bitmagnet-lean/lakefile.toml",
    "bitmagnet-lean/lean-toolchain",
    "bitmagnet-lean/slean-toolchain.json",
    "bitmagnet-lean/toolchain.py",
    ".github/actions/lean/*",
    f"{SPEC}/planted/storage-opt.toml",
    f"{SPEC}/campaigns.py",
    f"{SPEC}/campaigns.txt",
    f"{SPEC}/planted_bugs.py",
    f"{SPEC}/controls.py",
    MANIFEST,
    LOCK,
    WORKFLOW,
    ".github/changed.py",
]


def storage_opt_affected(files):
    """Whether `files` touch storage-opt crates, Lean StorageOpt specs, pinned slean, or planted controls."""
    return any(
        not file.endswith(".md") and any(fnmatchcase(file, pattern) for pattern in ABOUT_STORAGE_OPT)
        for file in files
    )


def storage_opt_to_run():
    """Returns 'true' when storage-opt affected checks (including planted controls) should run."""
    if not (changed := changes()):
        return "true"
    _, files = changed
    return "true" if storage_opt_affected(files) else "false"


def translated():
    """{the folder in bitmagnet-proofs: the crate} of the crates that Lean has proofs about."""
    return {line.split()[1]: line.split()[0]
            for line in (ROOT / "bitmagnet-proofs/crates.txt").read_text().splitlines()
            if line.strip() and not line.startswith("#")}


def refuse_again(files):
    """The folders whose planted bugs have to be refused again.

    Those are the ones with a change in the crate, in the proofs or in a list with bugs for them. A change in
    what all proofs are made with is one for all of them."""
    folders, found = translated(), set()
    for file in files:
        name = file.removeprefix("bitmagnet-proofs/").partition("/")[0]
        if file.endswith(".md"):
            continue
        if file.startswith("bitmagnet-lean/Bitmagnet/"):
            found |= {folder for folder in folders if any(
                re.search(r"(?m)^(?:public )?import Bitmagnet\.", path.read_text())
                for path in (ROOT / "bitmagnet-proofs" / folder).rglob("*.lean"))}
        elif name in folders and file.startswith("bitmagnet-proofs/"):
            found.add(name)
        elif file.startswith(f"{SPEC}/planted/") and (ROOT / file).exists():
            bugs = tomllib.loads((ROOT / file).read_text())["bugs"]
            found |= {folder for folder, crate in folders.items() for bug in bugs
                      if bug["file"].startswith(f"crates/{crate}/")
                      and any("proof" in catch for catch in bug["caught_by"])}
        elif any(fnmatchcase(file, pattern) for pattern in ABOUT_LEAN + ABOUT_LEAN_BUGS):
            return sorted(folders)
        found |= {folder for folder, crate in folders.items() if file.startswith(f"bitmagnet-rs/crates/{crate}/")}
    return sorted(found)


def lean_has_to_run(files, sections):
    """`files` have changed, and so have these `sections` of campaigns.txt."""
    crates_of_proofs = [f"bitmagnet-rs/crates/{crate}/*" for crate in translated().values()]
    return "proofs" in sections or bool(refuse_again(files)) or any(
        fnmatchcase(file, pattern) for file in files for pattern in ABOUT_LEAN + crates_of_proofs)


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
    campaigns = [git("show", f"{commit}:{SPEC}/campaigns.txt") for commit in (base, "HEAD")]
    sections = {name for name in ("proofs", "kani")
                if section(campaigns[0], name) != section(campaigns[1], name)}
    proven, workspace = with_harness(base) | with_harness("HEAD"), crates()
    runs = kani_runs()
    without = [run for run in runs if not kani_has_to_run(run, files, sections, proven, workspace)]
    print(f"{len(files)} files have changed, and {len(without)} of {len(runs)} runs of Kani are left out",
          file=sys.stderr)
    left = []
    if not lean_has_to_run(files, sections):
        left.append("proofs")
        yield "lean=unchanged"
    # Without a name it plants for all of them.
    yield "refuse=" + (" ".join(refuse_again(files)) or "nothing")
    if runs and without == runs:
        left.append("kani")
        yield "kani=unchanged"
    record(PROOFS, left, without, base)
    yield "without=" + json.dumps([{"run": run} for run in without])


ALL = ["search", "filesearch", "api", "graphql", "process-torrent-batch", "process-torrent-worker",
       "dht-observe", "dht-crawler", "torznab"]
WORKERS = ["process-torrent-batch", "process-torrent-worker"]
RELEASED = '[profile.release]\nlto = "thin"\n'
# A file, what is replaced in it, and the images that this changes. Written by hand, from what each
# program does.
CONTROLS = [
    ("bitmagnet-rs/crates/bitmagnet-common/src/lib.rs", None, ALL),
    ("bitmagnet-rs/crates/bitmagnet-parquet/src/seal.rs", None, ["filesearch"]),
    # The importer and processor both decode the stored hint. Only the API takes uploads.
    ("bitmagnet-rs/crates/bitmagnet-hint/src/lib.rs", None, ["api", "graphql", *WORKERS]),
    ("bitmagnet-rs/crates/bitmagnet-importer/src/record.rs", None, ["api"]),
    # The GraphQL API reprocesses torrents with it.
    ("bitmagnet-rs/crates/bitmagnet-processor/src/persist.rs", None, ["graphql", *WORKERS]),
    ("bitmagnet-rs/crates/bitmagnet-dht-observe/src/main.rs", None, ["dht-observe"]),
    ("bitmagnet-rs/crates/bitmagnet-dht-crawler-app/src/main.rs", None, ["dht-crawler"]),
    ("bitmagnet-rs/crates/bitmagnet-torznab/src/service.rs", None, ["torznab"]),
    # The GraphQL API searches with it, too.
    ("bitmagnet-rs/crates/bitmagnet-service/src/lib.rs", None, ["api", "graphql"]),
    ("bitmagnet-rs/crates/bitmagnet-live-parity/Cargo.toml", None, []),
    ("bitmagnet-rs/proto/any.proto", None, ALL),
    ("bitmagnet-rs/rust-toolchain.toml", None, ALL),
    ("bitmagnet-rs/docker/Dockerfile.search", None, ["search"]),
    ("bitmagnet-rs/docker/Dockerfile.graphql.dockerignore", None, ["graphql"]),
    ("bitmagnet-rs/docker/process-torrent-worker-memory.py", None, ["process-torrent-worker"]),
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
    # Go also reads these files of the Rust port.
    (["docs/dev/rust-rewrite/torrent-writers.md"], GO_JOBS, ["go"]),
    (["docs/dev/rust-rewrite/assurance.md"], [], []),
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
    ([".github/workflows/rust.yml", ".github/changed.py", f"{SPEC}/batch_queue.spock"], [], False, []),
    # The translator compiles a crate with it.
    ([LOCK], [], True, []),
    ([], ["drive-pg"], False, []),
    ([], ["proofs"], True, []),
    ([], ["kani"], False, ["bitmagnet"]),
    ([PROOFS], [], True, ["bitmagnet"]),
    ([f"{SPEC}/campaigns.py"], [], True, ["bitmagnet"]),
    ([MANIFEST], [], True, ["harnesses"]),
    ([f"{SPEC}/kani_controls.py"], [], False, ["kani_controls.py"]),
    # This one plants for Kani and for Lean.
    ([f"{SPEC}/controls.py"], [], True, ["kani_controls.py"]),
    # A file without a harness, and one with. The crawler is built from the DHT, and its proofs are in the
    # first run.
    ([f"{CRATES}/bitmagnet-dht/src/receive.rs"], [], False, ["harnesses bitmagnet-dht", "harnesses bitmagnet-bloom"]),
    ([f"{CRATES}/bitmagnet-dht/src/inbound.rs"], [], False, ["bitmagnet-dht"]),
    # The DHT is built from this one, and not from the next.
    ([f"{CRATES}/bitmagnet-common/src/backoff.rs"], [], False, ["bitmagnet"]),
    ([f"{CRATES}/bitmagnet-queue/src/backoff.rs"], [], False, ["bitmagnet-queue"]),
    ([f"{CRATES}/bitmagnet-queue/src/worker.rs"], [], False, ["harnesses bitmagnet-bloom"]),
    ([f"{CRATES}/bitmagnet-routing-tree/src/lib.rs"], [], True, []),
    ([f"{CRATES}/bitmagnet-storage-opt/src/file_filter.rs"], [], False, ["bitmagnet-storage-opt"]),
    (["bitmagnet-proofs/Theorems.lean"], [], True, []),
    (["bitmagnet-lean/slean-toolchain.json"], [], True, []),
    (["bitmagnet-lean/lean-toolchain"], [], True, []),
    (["bitmagnet-lean/toolchain.py"], [], True, []),
    ([".github/actions/lean/action.yml"], [], True, []),
    (["bitmagnet-lean/README.md"], [], False, []),
]
# Changed files, and the proofs that have to refuse their planted bugs again. "all" is each of them.
REFUSED_AGAIN = [
    ([f"{CRATES}/bitmagnet-routing-tree/src/lib.rs"], ["RoutingTree"]),
    ([f"{CRATES}/bitmagnet-batch-plan/Cargo.toml", "bitmagnet-proofs/StageLedger/Proof/Stage.lean"],
     ["BatchPlan", "StageLedger"]),
    ([f"{SPEC}/planted/routing-tree.toml"], ["RoutingTree"]),
    # The bugs of this one are in another crate.
    ([f"{SPEC}/planted/batch-planner.toml", f"{SPEC}/kani_controls.py", "bitmagnet-proofs/README.md"], []),
    # The specification of one is there.
    (["bitmagnet-lean/Bitmagnet/Queue/BatchPlan.lean"], ["BatchPlan"]),
    (["bitmagnet-lean/Conformance/Versions.lean", f"{CRATES}/bitmagnet-queue/src/batch.rs"], []),
    ([f"{SPEC}/proof_controls.py"], "all"),
    ([f"{SPEC}/evidence.py"], "all"),
    ([LOCK], "all"),
    (["bitmagnet-proofs/tools.sh"], "all"),
    (["bitmagnet-lean/slean-toolchain.json"], "all"),
    (["bitmagnet-lean/lean-toolchain"], "all"),
    (["bitmagnet-lean/toolchain.py"], "all"),
    ([".github/actions/lean/action.yml"], "all"),
    ([PROOFS], "all"),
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
    for files, expected in REFUSED_AGAIN:
        if (found := refuse_again(files)) != (sorted(translated()) if expected == "all" else expected):
            yield f"{files}: expected the planted bugs of {expected}, found {found}"
    # A harness that is gone, and a crate that is.
    gone = f"{CRATES}/bitmagnet-bloom/src/old.rs"
    if not kani_has_to_run("campaigns.py harnesses bitmagnet-dht", [gone], [], {gone}, workspace):
        yield "a harness that is gone starts nothing"
    if not kani_has_to_run("campaigns.py harnesses bitmagnet-gone", [], [], set(), workspace):
        yield "a crate that is gone starts nothing"

    text = (ROOT / PROOFS).read_text()
    # An output is empty if the first job has failed, and a job that needs that one then only runs with
    # `!cancelled()`.
    for asks in ("if: ${{ !cancelled() && needs.changes.outputs.lean != 'unchanged' }}\n",
                 "if: ${{ !cancelled() && needs.changes.outputs.kani != 'unchanged' }}\n",
                 "if: ${{ needs.changes.outputs.refuse != 'nothing' }}\n",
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
    (["bitmagnet-lean/slean-toolchain.json"], True),
    (["bitmagnet-lean/Bitmagnet/StorageOpt/ParetoMinimax.lean"], True),
    ([f"{CRATES}/bitmagnet-storage-opt/src/repro.rs"], True),
    ([f"{CRATES}/bitmagnet-storage-bench/src/summary_bench.rs"], True),
    ([f"{SPEC}/planted/storage-opt.toml"], True),
    ([".github/actions/lean/action.yml"], True),
    ([f"{SPEC}/assurance.toml"], True),
    (["internal/importer/importer.go"], True),
    (["webui/src/app/app.component.ts"], False),
]

STORAGE_OPT_PATHS = [
    ([f"{CRATES}/bitmagnet-storage-opt/src/repro.rs"], True),
    ([f"{CRATES}/bitmagnet-storage-bench/src/summary_bench.rs"], True),
    (["bitmagnet-lean/Bitmagnet/StorageOpt/FileFilter.lean"], True),
    (["bitmagnet-lean/Bitmagnet/StorageOpt/ParetoMinimax.lean"], True),
    (["bitmagnet-lean/slean-toolchain.json"], True),
    ([f"{SPEC}/planted/storage-opt.toml"], True),
    ([f"{CRATES}/bitmagnet-dht/src/receive.rs"], False),
    (["docs/dev/storage-opt-ci-809.md"], False),
    (["webui/src/app/app.component.ts"], False),
]


def control_storage_opt():
    """What is wrong with ABOUT_STORAGE_OPT."""
    for files, expected in STORAGE_OPT_PATHS:
        if storage_opt_affected(files) != expected:
            yield f"{files}: storage_opt_affected expected {expected}, found {not expected}"


def control_starts():
    """What is wrong with the `paths` of rust.yml."""
    text = (ROOT / WORKFLOW).read_text()
    events = triggers(text)
    if events["push"]["paths"] != events["pull_request"]["paths"]:
        yield "rust.yml has not the same paths for a push and for a pull request"
    for files, expected in STARTS_RUST:
        if any(starts(text, event, files) != expected for event in ("push", "pull_request")):
            yield f"{files}: rust.yml " + ("does not start" if expected else "starts")


def control_new_image():
    """An image is built in the pull request that adds its job, and it has to have one."""
    text = (ROOT / WORKFLOW).read_text()
    without = text.replace("  " + Image("api", crates()).job(text), "")
    found = to_build(ALL, [WORKFLOW], lambda _: without, lambda _: text)
    if found != ["api"]:
        yield f"the job of the image api is new: expected only this image, found {found}"
    try:
        found = to_build(["api"], [WORKFLOW], lambda _: text, lambda _: without)
        yield f"no job builds the image api: expected a refusal, found {found}"
    except SystemExit:
        pass


def controls():
    wrong = 0
    for why in (*control_paths(), *control_proofs(), *control_starts(), *control_storage_opt(), *control_new_image()):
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
    print(f"{len(CONTROLS) + len(PATHS) + len(PROOF_PATHS) + len(STARTS_RUST) + len(STORAGE_OPT_PATHS) + 2} controls, {wrong} wrong")
    return wrong


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["controls"]:
            sys.exit(1 if controls() else 0)
        case ["images", *images] if images:
            print(json.dumps(images_to_build(images)))
        case ["proofs"]:
            print("\n".join(proofs_to_run()))
        case ["storage-opt"]:
            print(storage_opt_to_run())
        case ["jobs", workflow] if workflow in JOBS:
            print(json.dumps(jobs_to_run(workflow)))
        case _:
            sys.exit(__doc__)
