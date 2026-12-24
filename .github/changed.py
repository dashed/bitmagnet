#!/usr/bin/env python3
"""What does a pull request have to run? CI leaves out what its changes cannot reach.

  changed.py images NAME...    of these images, a JSON list of the ones to build
  changed.py jobs WORKFLOW     the same for jobs of rust.yml or checks.yml, or the languages of
                               codeql.yml
  changed.py report [COMMIT]   what the last merge, or each one since COMMIT, would leave out
  changed.py controls          whether this script itself gives the right answers

A pull request is checked out as a merge, so its changes are those against the merge's first
parent. Everywhere else, and whenever something is unclear, everything runs.

JOBS has the paths that a job does not read. Any other path makes it run, a new one too.

What an image is made of stands in its Dockerfile: the packages behind `cargo build -p`, and what
`COPY` takes from outside of `bitmagnet-rs`. Of the files that all images share, only the part
counts that this one uses: of `Cargo.toml` and `Cargo.lock` its dependencies, and of the workflow
the job that builds it. That the lock file fits to all manifests is checked by the clippy job.
The long tests are treated alike. Their packages stand behind `cargo test -p` in their job.
"""

import contextlib
import io
import json
import os
import re
import subprocess
import sys
import tomllib
from fnmatch import fnmatchcase
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUST = ROOT / "bitmagnet-rs"
WORKFLOW = ".github/workflows/rust.yml"
MANIFEST = "bitmagnet-rs/Cargo.toml"
LOCK = "bitmagnet-rs/Cargo.lock"


def crates():
    """The crates of the workspace: their directory, the packages that each needs, and those that
    only its tests need."""
    found = {}
    for file in RUST.glob("crates/*/Cargo.toml"):
        manifest = tomllib.loads(file.read_text())
        tables = [manifest, *manifest.get("target", {}).values()]
        named = [{spec.get("package", name) if isinstance(spec, dict) else name
                  for table in tables for kind in kinds for name, spec in table.get(kind, {}).items()}
                 for kinds in (("dependencies", "build-dependencies"), ("dev-dependencies",))]
        found[manifest["package"]["name"]] = file.parent.name, *named
    return found


def everything_in(packages, workspace):
    """The crates of the workspace that these packages are made of, and all packages that they name."""
    found, needs, todo = {}, set(), list(packages)
    while todo:
        package = todo.pop()
        if package in workspace and package not in found:
            found[package], named, _ = workspace[package]
            needs |= named
            todo += named
    return found, needs


class Image:
    def __init__(self, name, workspace):
        self.name = name
        text = (RUST / f"docker/Dockerfile.{name}").read_text()
        commands = re.sub(r"\\\n", " ", re.sub(r"(?m)^\s*#.*\n", "", text))
        todo = [package for line in re.findall(r"cargo build[^\n]*", commands)
                for package in re.findall(r"(?:-p|--package)[ =](\S+)", line)]
        if not todo:
            raise SystemExit(f"the Dockerfile of {name} names no package")
        self.crates, self.needs = everything_in(todo, workspace)
        self.copied = {path.removeprefix("./").rstrip("/")
                       for line in re.findall(r"(?m)^COPY +(?!--from)(.*)$", commands)
                       for path in line.split()[:-1]} - {".", "", "bitmagnet-rs"}
        self.has_go = bool(re.search(r"\bgo build", commands))  # and not only `cargo build`

    def reads(self, file):
        """Whether it is made of a file that is not in bitmagnet-rs, or only for Go."""
        return (any(file == path or file.startswith(path + "/") for path in self.copied)
                or self.has_go and is_read_by("checks.yml", "test", file))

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
        if self.reads(file):
            return True
        part = {WORKFLOW: self.job, MANIFEST: self.manifest, LOCK: self.locked}.get(file)
        if part:
            return part(before(file)) != part(after(file))
        parts = file.split("/")
        if parts[0] != "bitmagnet-rs" or file.endswith(".md"):
            return False
        if parts[1] == "docker":
            return parts[2] in (f"Dockerfile.{self.name}", f"Dockerfile.{self.name}.dockerignore")
        if parts[1] == "crates":
            return parts[2] in self.crates.values()
        return True


class Tests(Image):
    """A job of the workflow that only runs tests."""

    def __init__(self, name, workspace):
        self.name = name
        packages = re.findall(r"cargo test[^\n]* -p (\S+)", self.job((ROOT / WORKFLOW).read_text()))
        if not packages:
            raise SystemExit(f"the job {name} names no package")
        # The tests of these packages need more, but those of what they need do not run.
        for_tests = set().union(*(workspace[package][2] for package in packages))
        self.crates, self.needs = everything_in([*packages, *for_tests], workspace)
        self.needs |= for_tests

    def job(self, text):
        found = re.findall(rf"(?ms)^  {self.name}:\n.*?(?=^  [a-z-]+:$|\Z)", text)
        if len(found) != 1:
            raise SystemExit(f"{len(found)} jobs are called {self.name}")
        return found[0]

    def reads(self, file):
        return (not file.startswith("bitmagnet-rs/") and file != WORKFLOW
                and is_read_by("rust.yml", self.name, file))


def to_build(names, files, before, after):
    workspace = crates()
    build = []
    for name in names:
        part = (Tests if name in JOBS["rust.yml"] else Image)(name, workspace)
        why = [file for file in files if part.is_changed_by(file, before, after)]
        print(f"{name}: " + (f"runs, because of {len(why)} files such as {why[0]}" if why
                             else "nothing that it is made of has changed"), file=sys.stderr)
        if why:
            build.append(name)
    return build


def git(*args):
    return subprocess.run(["git", "-C", str(ROOT), *args], check=True, capture_output=True,
                          text=True).stdout


def is_pull_request():
    parents = git("rev-list", "--parents", "-n1", "HEAD").split()[1:]
    return os.environ.get("GITHUB_EVENT_NAME") == "pull_request" and len(parents) == 2


def changed_by(merge):
    """The files that a merge changes on the line that it is merged into."""
    return git("diff", "--name-only", "--no-renames", "-z", f"{merge}^1", merge).split("\0")[:-1]


def built_for(merge, names):
    return to_build(names, changed_by(merge), lambda file: git("show", f"{merge}^1:{file}"),
                    lambda file: git("show", f"{merge}:{file}"))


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
# What the long tests do not read, outside of bitmagnet-rs. These two scripts start them.
NO_LONG_TESTS = (["bitmagnet-lean/*", "bitmagnet-proofs/*", "docs/*", "webui/*", "webui-react/*",
                  "bitmagnet.io/*", ".github/*", "*.go", "*.md"],
                 ["docs/dev/rust-rewrite/spec/campaigns.py", "docs/dev/rust-rewrite/spec/ran.sh"])
# For each workflow its jobs, with the paths that a job does not read, and exceptions from these.
# `lint` is not here, because Prettier reads everything. Of rust.yml, the images and the job here are
# all that a pull request may leave out.
JOBS = {
    "rust.yml": {"test-long": NO_LONG_TESTS},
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


def run_for(merge, workflow):
    if workflow == "rust.yml":
        return built_for(merge, list(JOBS[workflow]))
    return to_run(workflow, changed_by(merge))


def report(since=None):
    """What merges would leave out as pull requests, by the rules and manifests of now."""
    commits = [f"{since}..HEAD"] if since else ["-n1", "HEAD"]
    for line in git("log", "--first-parent", "--merges", "--format=%H %s", *commits).splitlines():
        merge, subject = line.split(" ", 1)
        with contextlib.redirect_stderr(io.StringIO()):
            run = {*built_for(merge, IMAGES), *(job for file in JOBS for job in run_for(merge, file))}
        names = [*IMAGES, *(job for jobs in JOBS.values() for job in jobs)]
        print(f"- {subject} ({merge[:8]}): {', '.join(n for n in names if n not in run) or 'nothing'}")


IMAGES = ["search", "filesearch", "graphql", "process-torrent-batch", "process-torrent-worker",
          "dht-observe", "writeset-replay"]
ALL = [*IMAGES, "test-long"]
WORKERS = ["process-torrent-batch", "process-torrent-worker"]
# These run the classifier and the processor, too.
REPLAYS = ["writeset-replay", "test-long"]
RELEASED = '[profile.release]\nlto = "thin"\n'
# A file, what is replaced in it, and the images and tests that this changes. Written by hand, from
# what each program does.
CONTROLS = [
    ("bitmagnet-rs/crates/bitmagnet-common/src/lib.rs", None, ALL),
    ("bitmagnet-rs/crates/bitmagnet-parquet/src/seal.rs", None, ["filesearch"]),
    # The GraphQL API reprocesses torrents with it.
    ("bitmagnet-rs/crates/bitmagnet-processor/src/persist.rs", None,
     ["graphql", *WORKERS, *REPLAYS]),
    ("bitmagnet-rs/crates/bitmagnet-dht-observe/src/main.rs", None, ["dht-observe"]),
    ("bitmagnet-rs/crates/bitmagnet-live-parity/Cargo.toml", None, []),
    ("bitmagnet-rs/proto/any.proto", None, ALL),
    ("bitmagnet-rs/rust-toolchain.toml", None, ALL),
    ("bitmagnet-rs/docker/Dockerfile.search", None, ["search"]),
    ("bitmagnet-rs/docker/Dockerfile.graphql.dockerignore", None, ["graphql"]),
    ("bitmagnet-rs/README.md", None, []),
    ("internal/classifier/classifier.core.yml", None, ["graphql", *WORKERS, *REPLAYS]),
    # One image has the Go program in it.
    ("internal/importer/importer.go", None, ["writeset-replay"]),
    ("testdata/parity/classifier-replay/oracle.golden.jsonl", None, REPLAYS),
    ("docs/dev/rust-rewrite/spec/ran.sh", None, ["test-long"]),
    ("bitmagnet-rs/crates/bitmagnet-diff/tests/classifier_replay.rs", None, ["test-long"]),
    # The processor's tests use it, and no program does.
    ("bitmagnet-rs/crates/bitmagnet-commit-trace/src/lib.rs", None, ["test-long"]),
    ("docs/dev/rust-rewrite/spec/batch_queue.spock", None, []),
    (MANIFEST, ("members = [", 'members = [\n    "crates/new",'), []),
    (MANIFEST, ("[workspace]\n", RELEASED + "[workspace]\n"), ALL),
    # DuckDB is in one image. Serde is in all of them, below other packages.
    (LOCK, ('name = "libduckdb-sys"\nversion = "', 'name = "libduckdb-sys"\nversion = "9'),
     ["filesearch"]),
    (LOCK, ('name = "serde_core"\nversion = "', 'name = "serde_core"\nversion = "9'), ALL),
    # Property tests use it, some of the processor too, and no program does.
    (LOCK, ('name = "ephyra"\nversion = "', 'name = "ephyra"\nversion = "9'), ["test-long"]),
    (WORKFLOW, ("  clippy:\n", "  clippy:\n    timeout-minutes: 9\n"), []),
    (WORKFLOW, ("  docker-dht-observe:\n", "  docker-dht-observe:\n    timeout-minutes: 9\n"),
     ["dht-observe"]),
    (WORKFLOW, ("  test-long:\n", "  test-long:\n    timeout-minutes: 9\n"), ["test-long"]),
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
# What each language of CodeQL is written in, and every such file has to make it run.
WRITTEN_IN = {
    "go": ("*.go",),
    "javascript-typescript": ("*.js", "*.jsx", "*.mjs", "*.cjs", "*.ts", "*.tsx", "*.html"),
    "ruby": ("*.rb", "*Gemfile"),
}


def control_paths():
    """What is wrong with JOBS."""
    for files, *expected in PATHS:
        found = [to_run(workflow, files) for workflow in ("checks.yml", "codeql.yml")]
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
            decides = "images" if workflow == "rust.yml" else "changes"
            asks = f"if: contains(fromJSON(needs.{decides}.outputs.run), '{job}')\n"
            if workflow == "codeql.yml":
                asks = "if: needs.changes.outputs.run != '[]'\n"
            if asks not in text:
                yield f"{workflow} does not ask whether {job} has to run"


def controls():
    wrong = 0
    for why in control_paths():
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
    print(f"{len(CONTROLS) + len(PATHS)} controls, {wrong} wrong")
    return wrong


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["controls"]:
            sys.exit(1 if controls() else 0)
        case ["images", *images] if images:
            print(json.dumps(built_for("HEAD", images) if is_pull_request() else images))
        case ["jobs", workflow] if workflow in JOBS:
            print(json.dumps(run_for("HEAD", workflow) if is_pull_request()
                             else list(JOBS[workflow])))
        case ["report", *since] if len(since) < 2:
            report(*since)
        case _:
            sys.exit(__doc__)
