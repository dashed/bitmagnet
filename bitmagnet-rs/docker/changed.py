#!/usr/bin/env python3
"""Which images can a pull request change? CI builds only those.

  changed.py images NAME...    of these, a JSON list of the ones to build
  changed.py controls          whether this script itself gives the right answers

A pull request is checked out as a merge, so its changes are those against the merge's first
parent. Everywhere else, and whenever something is unclear, every image is built.

What an image is made of stands in its Dockerfile: the packages that layers.py builds, and what
`COPY` takes from outside of `bitmagnet-rs`. Of the files that all images share, only the part
counts that this one uses: of `Cargo.toml` and `Cargo.lock` its dependencies, and of the workflow
the job that builds it. That the lock file fits to all manifests is checked by the clippy job.
"""

import json
import os
import re
import subprocess
import sys

from workspace import RUST, Parts, named

ROOT = RUST.parent
WORKFLOW = ".github/workflows/rust.yml"
MANIFEST = "bitmagnet-rs/Cargo.toml"
LOCK = "bitmagnet-rs/Cargo.lock"


class Image:
    def __init__(self, name):
        self.name = name
        text = (RUST / f"docker/Dockerfile.{name}").read_text()
        commands = re.sub(r"\\\n", " ", re.sub(r"(?m)^\s*#.*\n", "", text))
        packages = [package for line in re.findall(r"layers\.py skeleton[^\n]*", commands)
                    for package in named(line)]
        if not packages:
            raise SystemExit(f"the Dockerfile of {name} names no package")
        self.parts = Parts(packages)
        self.directories = {directory for directory, _ in self.parts.crates.values()}
        self.copied = {path.removeprefix("./").rstrip("/")
                       for line in re.findall(r"(?m)^COPY +(?!--from)(.*)$", commands)
                       for path in line.split()[:-1]} - {".", "", "bitmagnet-rs"}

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
        part = {WORKFLOW: self.job, MANIFEST: self.parts.manifest,
                LOCK: self.parts.locked}.get(file)
        if part:
            return part(before(file)) != part(after(file))
        parts = file.split("/")
        if parts[0] != "bitmagnet-rs" or file.endswith(".md"):
            return False
        if parts[1] == "docker":
            return parts[2] in (f"Dockerfile.{self.name}", f"Dockerfile.{self.name}.dockerignore",
                                "layers.py", "workspace.py")
        if parts[1] == "crates":
            return parts[2] in self.directories
        return True


def to_build(images, files, before, after):
    build = []
    for image in images:
        why = [file for file in files if Image(image).is_changed_by(file, before, after)]
        print(f"{image}: " + (f"build, because of {len(why)} files such as {why[0]}" if why
                              else "nothing that it is made of has changed"), file=sys.stderr)
        if why:
            build.append(image)
    return build


def git(*args):
    return subprocess.run(["git", "-C", str(ROOT), *args], check=True, capture_output=True,
                          text=True).stdout


def images_to_build(images):
    parents = git("rev-list", "--parents", "-n1", "HEAD").split()[1:]
    if os.environ.get("GITHUB_EVENT_NAME") != "pull_request" or len(parents) != 2:
        return images
    files = git("diff", "--name-only", "--no-renames", "-z", parents[0], "HEAD").split("\0")[:-1]
    return to_build(images, files, lambda file: git("show", f"{parents[0]}:{file}"),
                    lambda file: (ROOT / file).read_text())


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
    ("bitmagnet-rs/docker/layers.py", None, ALL),
    ("bitmagnet-rs/docker/changed.py", None, []),
    ("bitmagnet-rs/README.md", None, []),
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


def controls():
    wrong = 0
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
    print(f"{len(CONTROLS)} controls, {wrong} wrong")
    return wrong


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["controls"]:
            sys.exit(1 if controls() else 0)
        case ["images", *images] if images:
            print(json.dumps(images_to_build(images)))
        case _:
            sys.exit(__doc__)
