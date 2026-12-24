"""What packages of this workspace are made of. changed.py and layers.py both ask here."""

import re
import tomllib
from pathlib import Path

RUST = Path(__file__).resolve().parents[1]


def named(command):
    """The packages that a `cargo build` names."""
    return re.findall(r"(?:-p|--package)[ =]([\w-]+)", command)


def tables(manifest):
    """The parts of a manifest that have dependencies: for all platforms, and for each one."""
    return [manifest, *manifest.get("target", {}).values()]


def crates():
    """The crates of the workspace: their directory, and the packages that each needs."""
    found = {}
    for file in sorted(RUST.glob("crates/*/Cargo.toml")):
        manifest = tomllib.loads(file.read_text())
        # Dependencies of tests do not get into an image.
        needs = {spec.get("package", name) if isinstance(spec, dict) else name
                 for table in tables(manifest) for kind in ("dependencies", "build-dependencies")
                 for name, spec in table.get(kind, {}).items()}
        found[manifest["package"]["name"]] = file.parent.name, needs
    return found


class Parts:
    """All that some packages are made of."""

    def __init__(self, packages):
        # The crates of the workspace that are in it, and all packages that these name.
        self.crates, self.needs = {}, set()
        workspace, todo = crates(), list(packages)
        while todo:
            package = todo.pop()
            if package in workspace and package not in self.crates:
                self.crates[package] = workspace[package]
                self.needs |= workspace[package][1]
                todo += workspace[package][1]

    def manifest(self, text):
        """What the manifest of the workspace says for them."""
        manifest = tomllib.loads(text)
        workspace = manifest["workspace"]
        workspace.pop("members")
        # An alias can stand for another package, so it stays.
        workspace["dependencies"] = {
            name: spec for name, spec in workspace.get("dependencies", {}).items()
            if name in self.needs or isinstance(spec, dict) and "package" in spec}
        return manifest

    def locked(self, text):
        """What the lock file says for them: these crates, and all packages from elsewhere."""
        lock = tomllib.loads(text)
        packages = {}
        for package in lock["package"]:
            packages.setdefault(package["name"], []).append(package)
        # For a crate of the workspace it also lists what only the tests use.
        for name, (_, needs) in self.crates.items():
            for package in packages.get(name, []):
                package["dependencies"] = [entry for entry in package.get("dependencies", [])
                                           if entry.split()[0] in needs]
        # An entry is a name, with the version if the file has more than one.
        todo, seen, used = list(self.crates), set(), set()
        while todo:
            entry = todo.pop()
            if entry in seen:
                continue
            seen.add(entry)
            name, *version = entry.split()
            for package in packages.get(name, []):
                if version[:1] in ([], [package["version"]]):
                    used.add((name, package["version"]))
                    todo += package.get("dependencies", [])
        lock["package"] = [package for package in lock["package"]
                           if (package["name"], package["version"]) in used]
        return lock
