#!/usr/bin/env python3
"""Compiles the dependencies of an image in a layer of their own, which only they can change.

Every Dockerfile with Rust programs does this in three stages:

  layers.py skeleton DIR ARGUMENT...   what decides the dependencies of `cargo build ARGUMENT...`
  layers.py dependencies               compiles them, with nothing but the skeleton
  layers.py build DIR PROGRAM...       compiles these programs, with all sources, into DIR

  layers.py controls                   whether a program can get wrong parts from this

Docker compares the content of the skeleton. It has no source, no test and no crate that the image
does not use, so the layer with the dependencies stays as long as these stay.

A skeleton needs a library in each crate, or cargo refuses it, so it has empty ones. Cargo looks
only at the times of files, and these are often newer than the real sources. It would take the empty
library for the real one. So nothing of our own crates leaves the stage of the dependencies, and
`build` refuses to start if something did. A skeleton has no program, so none can get into an image.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import tomllib
from pathlib import Path

from workspace import RUST, Parts, crates, named, tables

TARGET = RUST / "target"
# With what `build` has to call cargo, so that both calls compile the same dependencies.
ARGUMENTS = TARGET / "arguments.json"


def toml(value):
    match value:
        case dict():
            return "{" + ", ".join(f"{json.dumps(key)} = {toml(of)}" for key, of in value.items()) + "}"
        case list():
            return "[" + ", ".join(map(toml, value)) + "]"
        case _:
            return json.dumps(value)


def write(file, content):
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(content if isinstance(content, str) else
                    "".join(f"{key} = {toml(value)}\n" for key, value in content.items()))


def dependencies_of(manifest):
    return {kind: manifest[kind] for kind in ("dependencies", "build-dependencies")
            if kind in manifest}


def skeleton(directory, arguments):
    parts = Parts(named(" ".join(arguments)))
    if not parts.crates:
        sys.exit(f"no package of the workspace in {arguments}")
    manifest = parts.manifest((RUST / "Cargo.toml").read_text())
    manifest["workspace"].pop("lints", None)
    manifest["workspace"]["members"] = sorted(f"crates/{name}" for name, _ in parts.crates.values())
    write(directory / "Cargo.toml", manifest)
    write(directory / "Cargo.lock", parts.locked((RUST / "Cargo.lock").read_text()))
    for crate in manifest["workspace"]["members"]:
        manifest = tomllib.loads((RUST / crate / "Cargo.toml").read_text())
        stub = dependencies_of(manifest)
        stub["package"] = {key: manifest["package"][key]
                           for key in ("name", "version", "edition", "rust-version", "links")
                           if key in manifest["package"]}
        stub["features"] = manifest.get("features", {})
        stub["target"] = {platform: dependencies_of(of)
                          for platform, of in manifest.get("target", {}).items()}
        if manifest.get("lib", {}).get("proc-macro"):
            stub["lib"] = {"proc-macro": True}
        write(directory / crate / "Cargo.toml", stub)
        write(directory / crate / "src/lib.rs", "")
        # Cargo compiles what a build script needs only if there is one.
        if "build" in manifest["package"] or (RUST / crate / "build.rs").exists():
            write(directory / crate / "build.rs", "fn main() {}\n")
    for file in ("rust-toolchain.toml", "docker/layers.py", "docker/workspace.py"):
        if (RUST / file).exists():
            (directory / file).parent.mkdir(exist_ok=True)
            shutil.copy(RUST / file, directory / file)
    write(directory / ARGUMENTS.relative_to(RUST), json.dumps(arguments))


def cargo(*arguments):
    """Returns the packages from elsewhere that it compiled."""
    process = subprocess.Popen(["cargo", *arguments], cwd=RUST, stderr=subprocess.PIPE, text=True,
                               env={**os.environ, "CARGO_TARGET_DIR": str(TARGET)})
    compiled = []
    for line in process.stderr:
        print(line, end="", file=sys.stderr, flush=True)
        # A crate of the workspace has its path behind the version.
        compiled += re.findall(r"^ *Compiling (\S+ v\S+)$", line)
    if process.wait():
        sys.exit(process.returncode)
    return compiled


def ours():
    """What there is of our own crates in the build folder."""
    names = {name.replace("-", "_") for name in crates()}
    return [path for path in TARGET.rglob("*")
            if re.sub("^lib|[-_][0-9a-f]{16}$", "", path.name.split(".")[0].replace("-", "_")) in names]


def forget(packages):
    cargo("clean", "--release", "--offline", *(f"--package={name}" for name in packages))


def dependencies():
    cargo("build", "--release", *json.loads(ARGUMENTS.read_text()))
    forget(crates())
    # The empty libraries themselves, too. The next stage copies the real sources to this place.
    for path in set(RUST.iterdir()) - {TARGET}:
        shutil.rmtree(path) if path.is_dir() else path.unlink()


def build(directory, programs):
    if left := ours():
        sys.exit(f"Our own crates have been compiled without their sources: {left[0]}, and "
                 f"{len(left) - 1} more files. `layers.py dependencies` has to delete them.")
    again = cargo("build", "--locked", "--release", *json.loads(ARGUMENTS.read_text()),
                  *(f"--bin={program}" for program in programs))
    if again:
        print(f"WARNING: compiled again, although they have a layer: {', '.join(again)}",
              file=sys.stderr)
    directory.mkdir(parents=True, exist_ok=True)
    for program in programs:
        shutil.copy(TARGET / "release" / program, directory / program)
        (directory / program).chmod(0o755)
    # A builder that copies whole layers would copy gigabytes.
    shutil.rmtree(TARGET)


# A workspace with one program, for the controls. `app` calls `helper`, and hex is from elsewhere.
TOY = {
    "Cargo.toml": """
        [workspace]
        resolver = "2"
        members = ["crates/app", "crates/helper", "crates/other"]
        [workspace.dependencies]
        hex = "0.4.3"
        """,
    "crates/app/Cargo.toml": """
        [package]
        name = "app"
        version = "0.1.0"
        edition = "2021"
        [dependencies]
        helper = { path = "../helper" }
        hex.workspace = true
        """,
    "crates/app/src/main.rs": """
        fn main() { println!("{}", hex::encode(helper::text())) }
        """,
    "crates/helper/Cargo.toml": """
        [package]
        name = "helper"
        version = "0.1.0"
        edition = "2021"
        """,
    "crates/helper/build.rs": """
        fn main() { println!("cargo::rustc-env=TEXT=real") }
        """,
    "crates/helper/src/lib.rs": """
        pub fn text() -> &'static str { env!("TEXT") }
        """,
    "crates/other/Cargo.toml": """
        [package]
        name = "other"
        version = "0.1.0"
        edition = "2021"
        """,
    "crates/other/src/lib.rs": "",
}
TO_FORGET = "    forget(crates())\n"
TO_CHECK = "    if left := ours():\n"
# What is changed in this script, and how the build of the program then has to end: with this output
# of the program, or with this message and no program.
BUILDS = [
    ({}, "7265616c"),
    # Cargo finds libraries that look newer than their sources.
    ({TO_FORGET: ""}, "have been compiled without their sources"),
    # Without the check too, it takes the empty build script for the real one, which sets TEXT.
    ({TO_FORGET: "", TO_CHECK: "    if left := []:\n"}, "environment variable `TEXT` not defined"),
]
# What is changed in the workspace, and whether that may change the skeleton.
SKELETONS = [
    ("crates/app/src/main.rs", "println!", "print!", False),
    ("crates/app/src/new.rs", "", "// new", False),
    ("crates/app/tests/new.rs", "", "// new", False),
    ("crates/app/Cargo.toml", "[package]", "[dev-dependencies]\nitoa = '1'\n[package]", False),
    ("crates/app/Cargo.toml", "[package]", "[package]\ndescription = 'new'", False),
    ("crates/other/Cargo.toml", "[package]", "[dependencies]\nitoa = '1'\n[package]", False),
    ("crates/helper/Cargo.toml", "[package]", "[dependencies]\nitoa = '1'\n[package]", True),
    ("Cargo.toml", '"0.4.3"', '{ version = "0.4.3", features = ["serde"] }', True),
    ("Cargo.lock", 'name = "hex"\nversion = "0.4.3"', 'name = "hex"\nversion = "0.4.9"', True),
    ("docker/layers.py", "TOY", "TOYS", True),
]


def controls():
    wrong = []
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        for file, content in TOY.items():
            write(root / "sources" / file, textwrap.dedent(content))
        for file in ("layers.py", "workspace.py"):
            (root / "sources/docker").mkdir(exist_ok=True)
            shutil.copy(RUST / "docker" / file, root / "sources/docker" / file)
        subprocess.run(["cargo", "generate-lockfile"], cwd=root / "sources", check=True)

        def run(where, *arguments):
            return subprocess.run([sys.executable, root / where / "docker/layers.py", *arguments],
                                  capture_output=True, text=True)

        def change(file, old, new):
            text = file.read_text() if file.exists() else ""
            if old not in text:
                sys.exit(f"{file} has no {old!r}")
            write(file, text.replace(old, new))

        def skeleton_of(sources):
            shutil.rmtree(root / "skeleton", ignore_errors=True)
            run(sources, "skeleton", root / "skeleton", "-p", "app").check_returncode()
            return {file.relative_to(root / "skeleton"): file.read_bytes()
                    for file in (root / "skeleton").rglob("*") if file.is_file()}

        for number, (changes, expected) in enumerate(BUILDS):
            sources, stage, out = f"sources-{number}", f"stage-{number}", root / f"out-{number}"
            shutil.copytree(root / "sources", root / sources)
            for old, new in changes.items():
                change(root / sources / "docker/layers.py", old, new)
            # Sources are often older than the layer with the dependencies.
            for file in (root / sources).rglob("*"):
                os.utime(file, (0, 0))
            skeleton_of(sources)
            shutil.copytree(root / "skeleton", root / stage)
            run(stage, "dependencies").check_returncode()
            shutil.copytree(root / sources, root / stage, dirs_exist_ok=True)
            ended = run(stage, "build", out, "app")
            programs = [file.name for file in out.glob("*")]
            if programs:
                said = subprocess.run([out / "app"], capture_output=True, text=True).stdout
            else:
                said = ended.stderr
            fine = expected in said and programs == ([] if changes else ["app"])
            if not changes and "WARNING" in ended.stderr:
                fine = False
            print(f"{'ok   ' if fine else 'WRONG'} build with {changes or 'nothing changed'}: "
                  f"exit code {ended.returncode}, programs {programs}")
            if not fine:
                wrong.append(number)
                print(ended.stderr)

        before = skeleton_of("sources")
        for file, old, new, expected in SKELETONS:
            shutil.rmtree(root / "changed", ignore_errors=True)
            shutil.copytree(root / "sources", root / "changed")
            change(root / "changed" / file, old, new)
            differs = skeleton_of("changed") != before
            fine = differs == expected
            print(f"{'ok   ' if fine else 'WRONG'} {file}, {old!r} -> {new!r}: "
                  f"{'another' if differs else 'the same'} skeleton")
            if not fine:
                wrong.append(file)
    print(f"{len(BUILDS) + len(SKELETONS)} controls, {len(wrong)} wrong")
    return wrong


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["skeleton", directory, *arguments] if arguments:
            skeleton(Path(directory), arguments)
        case ["dependencies"]:
            dependencies()
        case ["build", directory, *programs] if programs:
            build(Path(directory), programs)
        case ["controls"]:
            sys.exit(1 if controls() else 0)
        case _:
            sys.exit(__doc__)
