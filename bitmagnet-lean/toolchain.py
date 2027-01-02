#!/usr/bin/env python3
"""Single authoritative owner of the pinned slean Lean 4 toolchain for local development and CI.

Reads `bitmagnet-lean/slean-toolchain.json`, downloads and verifies the pinned release archive by
SHA-256, verifies that both `bitmagnet-lean` and `bitmagnet-proofs` name the same toolchain, and
verifies that `lake` and nested `lake env lean` invocations use that exact slean installation with
no silent fallback to official Lean, ambient PATH entries, or elan proxies.

Usage:
    toolchain.py install [--prefix DIR] [--download-dir DIR] [--platform KEY] [--github-env]
    toolchain.py check [--project DIR] [--lake PATH]
    toolchain.py pin-env [--platform KEY]
    toolchain.py print-env [--prefix DIR]
"""

import argparse
import hashlib
import json
import os
import platform as platform_mod
import shlex
import shutil
import subprocess
import sys
import tempfile
import urllib.request
from dataclasses import dataclass
from pathlib import Path

sys.dont_write_bytecode = True

DEFAULT_ROOT = Path(__file__).resolve().parents[1]
PIN_REL = Path("bitmagnet-lean/slean-toolchain.json")
TOOLCHAIN_FILES = (
    Path("bitmagnet-lean/lean-toolchain"),
    Path("bitmagnet-proofs/lean-toolchain"),
)


class ToolchainError(Exception):
    """The pinned slean toolchain is missing, mismatched, or fell back to another compiler."""


@dataclass(frozen=True)
class VerifiedToolchain:
    compiler: str
    tag: str
    toolchain: str
    lean_version: str
    commit: str
    prefix: Path
    lake: Path
    lean: Path
    nested_lean: Path
    lean_version_line: str
    lake_version_line: str
    revision: str

    def env(self, base: dict[str, str] | None = None) -> dict[str, str]:
        """Environment pinned to this exact slean installation, ahead of ambient PATH."""
        env = dict(os.environ if base is None else base)
        bin_dir = str(self.prefix / "bin")
        parts = [part for part in env.get("PATH", "").split(os.pathsep) if part and part != bin_dir]
        env["PATH"] = os.pathsep.join([bin_dir, *parts])
        env["SLEAN_PREFIX"] = str(self.prefix)
        env["LAKE"] = str(self.prefix / "bin" / "lake")
        env["LEAN"] = str(self.prefix / "bin" / "lean")
        env["SLEAN_TAG"] = self.tag
        env["SLEAN_LEAN_VERSION"] = self.lean_version
        env["SLEAN_COMMIT"] = self.commit
        env["ELAN_TOOLCHAIN"] = self.toolchain
        return env

    def summary_lines(self) -> list[str]:
        return [
            f"slean release:  {self.tag} (commit {self.commit})",
            f"lean version:   {self.lean_version_line}",
            f"lake version:   {self.lake_version_line}",
            f"prefix:         {self.prefix}",
            f"lake binary:    {self.lake}",
            f"nested lean:    {self.nested_lean}",
            f"revision:       {self.revision}",
        ]


def pin_path(root: Path | None = None) -> Path:
    return (Path(root) if root is not None else DEFAULT_ROOT) / PIN_REL


def load_pin(root: Path | None = None) -> dict:
    path = pin_path(root)
    if not path.is_file():
        raise ToolchainError(f"missing authoritative slean pin file: {path}")
    try:
        pin = json.loads(path.read_text(encoding="utf-8"))
    except ValueError as error:
        raise ToolchainError(f"malformed slean pin file {path}: {error}") from error
    required = ("compiler", "repo", "tag", "toolchain", "lean_version", "lean_toolchain", "commit", "archives")
    if missing := [key for key in required if not pin.get(key)]:
        raise ToolchainError(f"{path} is missing required fields: {', '.join(missing)}")
    if pin["compiler"] != "slean":
        raise ToolchainError(f"{path} must pin compiler 'slean', not {pin['compiler']!r}")
    if pin["toolchain"] != f"{pin['repo']}:{pin['tag']}":
        raise ToolchainError(
            f"{path} toolchain {pin['toolchain']!r} does not match {pin['repo']}:{pin['tag']}"
        )
    if pin["lean_toolchain"] != f"leanprover/lean4:v{pin['lean_version']}":
        raise ToolchainError(
            f"{path} lean_toolchain {pin['lean_toolchain']!r} does not match lean_version {pin['lean_version']!r}"
        )
    return pin


def host_platform() -> str:
    system = sys.platform
    os_name = "linux" if system.startswith("linux") else "darwin" if system == "darwin" else system
    machine = platform_mod.machine().lower()
    arch = {
        "x86_64": "x86_64",
        "amd64": "x86_64",
        "aarch64": "aarch64",
        "arm64": "aarch64",
    }.get(machine, machine)
    return f"{os_name}-{arch}"


def archive_for(pin: dict, platform_key: str | None = None) -> tuple[str, dict]:
    key = platform_key or host_platform()
    archives = pin.get("archives", {})
    if key not in archives:
        raise ToolchainError(
            f"unsupported platform {key!r} in slean-toolchain.json (known: {', '.join(sorted(archives))})"
        )
    return key, archives[key]


def check_toolchain_files(pin: dict, root: Path | None = None) -> None:
    """Verify both workspaces declare the compatible Lean version (required by Mathlib cache)."""
    base = Path(root) if root is not None else DEFAULT_ROOT
    expected = pin["lean_toolchain"]
    for rel in TOOLCHAIN_FILES:
        file = base / rel
        if not file.is_file():
            raise ToolchainError(f"missing {rel}; expected {expected!r}")
        actual = file.read_text(encoding="utf-8").strip()
        if actual != expected:
            raise ToolchainError(
                f"{rel} names {actual!r}, not the compatible Lean toolchain {expected!r}"
            )


def git_revision(root: Path) -> str:
    if sha := os.environ.get("GITHUB_SHA"):
        return sha
    done = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    )
    return done.stdout.strip() if done.returncode == 0 and done.stdout.strip() else "unknown"


def _resolve_executable(candidate: str, label: str, expected_toolchain: str) -> Path:
    if os.sep in candidate or (os.altsep and os.altsep in candidate):
        path = Path(candidate)
        if not (path.is_file() and os.access(path, os.X_OK)):
            raise ToolchainError(
                f"{label} executable {candidate!r} does not exist or is not executable; "
                f"install {expected_toolchain} via bitmagnet-lean/toolchain.py install"
            )
        return path
    found = shutil.which(candidate)
    if not found:
        raise ToolchainError(
            f"{label} executable {candidate!r} not found on PATH; "
            f"install {expected_toolchain} via bitmagnet-lean/toolchain.py install"
        )
    return Path(found)


def verify(
    project: Path | None = None,
    lake: str | Path | None = None,
    *,
    root: Path | None = None,
    check_files: bool = True,
) -> VerifiedToolchain:
    """Strictly verify that `lake` and nested `lake env lean` belong to the pinned slean release."""
    base = (Path(root) if root is not None else DEFAULT_ROOT).resolve()
    pin = load_pin(base)
    if check_files:
        check_toolchain_files(pin, base)

    workdir = (Path(project) if project is not None else base / "bitmagnet-lean").resolve()
    lake_candidate = str(lake) if lake is not None else (os.environ.get("LAKE") or "lake")
    lake_path = _resolve_executable(lake_candidate, "lake", pin["toolchain"])
    lake_real = lake_path.resolve()

    probe = (
        'printf "%s\\n%s\\n%s\\n%s\\n" '
        '"$(command -v lean || true)" '
        '"$(lean --print-prefix)" '
        '"$(lean --short-version)" '
        '"$(lean --version)"'
    )
    try:
        probed = subprocess.run(
            [str(lake_path), "env", "sh", "-c", probe],
            cwd=workdir,
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise ToolchainError(f"failed to probe slean via `{lake_path} env`: {error}") from error
    if probed.returncode != 0:
        detail = (probed.stderr or probed.stdout).strip()
        raise ToolchainError(f"`{lake_path} env` failed (exit {probed.returncode}): {detail}")

    lines = probed.stdout.splitlines()
    if len(lines) < 4:
        raise ToolchainError(
            f"unexpected probe output from `{lake_path} env`: {probed.stdout!r}"
        )
    nested_lean_str, prefix_str, short_version, lean_version_line = (line.strip() for line in lines[:4])
    if not nested_lean_str:
        raise ToolchainError("nested `lake env lean` could not resolve `lean`")
    if not prefix_str:
        raise ToolchainError("nested `lake env lean --print-prefix` returned an empty prefix")

    prefix = Path(prefix_str).resolve()
    expected_bin = (prefix / "bin").resolve()
    expected_lean = (expected_bin / "lean").resolve()
    nested_lean_path = Path(nested_lean_str)
    nested_lean_real = nested_lean_path.resolve()

    if lake_real.parent != expected_bin:
        raise ToolchainError(
            f"lake executable {lake_path} (resolves to {lake_real}) is outside selected slean prefix "
            f"{prefix}; elan shims and ambient PATH fallbacks are disallowed"
        )
    if nested_lean_real != expected_lean:
        raise ToolchainError(
            f"nested `lake env lean` resolved to {nested_lean_path} ({nested_lean_real}), "
            f"expected {expected_lean}"
        )

    if env_prefix := os.environ.get("SLEAN_PREFIX"):
        if Path(env_prefix).resolve() != prefix:
            raise ToolchainError(
                f"SLEAN_PREFIX={env_prefix} disagrees with `lake env lean --print-prefix`={prefix}"
            )
    if env_lean := os.environ.get("LEAN"):
        env_lean_path = _resolve_executable(env_lean, "LEAN", pin["toolchain"])
        if env_lean_path.resolve() != expected_lean:
            raise ToolchainError(
                f"LEAN={env_lean} ({env_lean_path.resolve()}) disagrees with selected slean binary {expected_lean}"
            )

    release_file = prefix / "slean-release.json"
    if not release_file.is_file():
        raise ToolchainError(
            f"compiler at {prefix} is not slean (missing {release_file.name}); "
            f"official Lean fallback is disallowed. Install {pin['toolchain']}"
        )
    try:
        release = json.loads(release_file.read_text(encoding="utf-8"))
    except ValueError as error:
        raise ToolchainError(f"malformed {release_file}: {error}") from error

    actual_tag = release.get("tag")
    actual_lean_version = release.get("lean_version")
    actual_commit = release.get("commit")
    if actual_tag != pin["tag"]:
        raise ToolchainError(
            f"wrong slean release at {prefix}: found {actual_tag!r}, expected {pin['tag']!r}"
        )
    if actual_lean_version != pin["lean_version"]:
        raise ToolchainError(
            f"incompatible slean Lean version at {prefix}: found {actual_lean_version!r}, expected {pin['lean_version']!r}"
        )
    if actual_commit != pin["commit"]:
        raise ToolchainError(
            f"wrong slean commit at {prefix}: found {actual_commit!r}, expected {pin['commit']!r}"
        )
    if short_version != pin["lean_version"]:
        raise ToolchainError(
            f"`lean --short-version` reported {short_version!r}, expected {pin['lean_version']!r}"
        )

    lake_ver = subprocess.run(
        [str(lake_path), "--version"],
        cwd=workdir,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    if lake_ver.returncode != 0 or not lake_ver.stdout.strip():
        raise ToolchainError(f"`{lake_path} --version` failed (exit {lake_ver.returncode})")

    return VerifiedToolchain(
        compiler=pin["compiler"],
        tag=pin["tag"],
        toolchain=pin["toolchain"],
        lean_version=pin["lean_version"],
        commit=pin["commit"],
        prefix=prefix,
        lake=lake_path,
        lean=expected_bin / "lean",
        nested_lean=nested_lean_path,
        lean_version_line=lean_version_line,
        lake_version_line=lake_ver.stdout.strip().splitlines()[0],
        revision=git_revision(base),
    )


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def download_verified(url: str, destination: Path, expected_sha256: str) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.is_file():
        actual = sha256_file(destination)
        if actual == expected_sha256:
            return destination
        raise ToolchainError(
            f"checksum mismatch for cached {destination}: got {actual}, expected {expected_sha256}. "
            "Remove the corrupted download and retry."
        )
    part = destination.with_suffix(destination.suffix + f".part.{os.getpid()}")
    try:
        if shutil.which("curl"):
            subprocess.run(
                [
                    "curl",
                    "--fail",
                    "--silent",
                    "--show-error",
                    "--location",
                    "--retry",
                    "3",
                    "--output",
                    str(part),
                    url,
                ],
                check=True,
            )
        else:
            with urllib.request.urlopen(url, timeout=120) as response, part.open("wb") as out:
                shutil.copyfileobj(response, out)
        actual = sha256_file(part)
        if actual != expected_sha256:
            raise ToolchainError(
                f"checksum mismatch for downloaded {url}: got {actual}, expected {expected_sha256}"
            )
        part.replace(destination)
    finally:
        part.unlink(missing_ok=True)
    return destination


def default_cache_root() -> Path:
    xdg = os.environ.get("XDG_CACHE_HOME")
    base = Path(xdg) if xdg else Path.home() / ".cache"
    return base / "bitmagnet-slean"


def default_prefix(pin: dict, platform_key: str) -> Path:
    return default_cache_root() / "toolchains" / f"{pin['tag']}-{platform_key}"


def _prefix_matches_pin(prefix: Path, pin: dict) -> bool:
    release_file = prefix / "slean-release.json"
    if not (release_file.is_file() and (prefix / "bin" / "lake").is_file() and (prefix / "bin" / "lean").is_file()):
        return False
    try:
        release = json.loads(release_file.read_text(encoding="utf-8"))
    except ValueError:
        return False
    return (
        release.get("tag") == pin["tag"]
        and release.get("lean_version") == pin["lean_version"]
        and release.get("commit") == pin["commit"]
    )


def _extract_archive(pin: dict, platform_key: str, archive_path: Path, download_dir: Path, prefix: Path) -> None:
    prefix.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{prefix.name}.", dir=prefix.parent))
    try:
        if shutil.which("zstd"):
            subprocess.run(
                [
                    "tar",
                    "--zstd",
                    "--extract",
                    "--file",
                    str(archive_path),
                    "--directory",
                    str(staging),
                    "--strip-components",
                    "1",
                ],
                check=True,
            )
            extracted = staging
        else:
            installers = pin.get("installers", {})
            if platform_key not in installers:
                raise ToolchainError(
                    "zstd is not installed and no fallback slean-install binary is pinned for "
                    f"{platform_key}"
                )
            installer_spec = installers[platform_key]
            base_url = f"https://github.com/{pin['repo']}/releases/download/{pin['tag']}"
            installer_path = download_verified(
                f"{base_url}/{installer_spec['file']}",
                download_dir / installer_spec["file"],
                installer_spec["sha256"],
            )
            installer_path.chmod(0o755)
            sums_dir = Path(tempfile.mkdtemp(prefix=".slean-sums.", dir=staging))
            try:
                os.symlink(archive_path.resolve(), sums_dir / archive_path.name)
                (sums_dir / "SHA256SUMS").write_text(
                    f"{pin['archives'][platform_key]['sha256']}  {archive_path.name}\n",
                    encoding="utf-8",
                )
                elan_home = staging / "elan-home"
                subprocess.run(
                    [
                        str(installer_path),
                        "--tag",
                        pin["tag"],
                        "--repo",
                        pin["repo"],
                        "--from",
                        f"file://{sums_dir}",
                        "--elan-home",
                        str(elan_home),
                        "--force",
                    ],
                    check=True,
                )
                toolchain_dir_name = f"{pin['repo'].replace('/', '--')}---{pin['tag']}"
                extracted = elan_home / "toolchains" / toolchain_dir_name
                if not extracted.is_dir():
                    raise ToolchainError(f"installer did not produce expected directory {extracted}")
            finally:
                shutil.rmtree(sums_dir, ignore_errors=True)

        if prefix.exists():
            shutil.rmtree(prefix)
        extracted.rename(prefix)
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def install(
    *,
    prefix: Path | None = None,
    download_dir: Path | None = None,
    platform_key: str | None = None,
    github_env: bool = False,
    root: Path | None = None,
) -> VerifiedToolchain:
    base = (Path(root) if root is not None else DEFAULT_ROOT).resolve()
    pin = load_pin(base)
    check_toolchain_files(pin, base)
    key, archive = archive_for(pin, platform_key)
    dl_dir = (Path(download_dir) if download_dir is not None else default_cache_root() / "downloads").resolve()
    target = (Path(prefix) if prefix is not None else default_prefix(pin, key)).resolve()

    if not _prefix_matches_pin(target, pin):
        url = f"https://github.com/{pin['repo']}/releases/download/{pin['tag']}/{archive['file']}"
        archive_path = download_verified(url, dl_dir / archive["file"], archive["sha256"])
        _extract_archive(pin, key, archive_path, dl_dir, target)

    # Clear any inherited compiler env vars before verifying the newly installed prefix.
    saved = {var: os.environ.pop(var, None) for var in ("SLEAN_PREFIX", "LAKE", "LEAN")}
    try:
        verified = verify(project=base / "bitmagnet-lean", lake=target / "bin" / "lake", root=base)
    finally:
        for var, val in saved.items():
            if val is not None:
                os.environ[var] = val

    if github_env:
        if path_file := os.environ.get("GITHUB_PATH"):
            with open(path_file, "a", encoding="utf-8") as handle:
                handle.write(f"{verified.prefix / 'bin'}\n")
        if env_file := os.environ.get("GITHUB_ENV"):
            with open(env_file, "a", encoding="utf-8") as handle:
                for name, value in (
                    ("SLEAN_PREFIX", str(verified.prefix)),
                    ("LAKE", str(verified.prefix / "bin" / "lake")),
                    ("LEAN", str(verified.prefix / "bin" / "lean")),
                    ("SLEAN_TAG", verified.tag),
                    ("SLEAN_LEAN_VERSION", verified.lean_version),
                    ("SLEAN_COMMIT", verified.commit),
                    ("SLEAN_PLATFORM", key),
                    ("SLEAN_ARCHIVE_SHA256", archive["sha256"]),
                    ("ELAN_TOOLCHAIN", verified.toolchain),
                ):
                    handle.write(f"{name}={value}\n")
        if out_file := os.environ.get("GITHUB_OUTPUT"):
            with open(out_file, "a", encoding="utf-8") as handle:
                for name, value in (
                    ("prefix", str(verified.prefix)),
                    ("lake", str(verified.prefix / "bin" / "lake")),
                    ("lean", str(verified.prefix / "bin" / "lean")),
                    ("tag", verified.tag),
                    ("lean_version", verified.lean_version),
                    ("commit", verified.commit),
                    ("platform", key),
                    ("sha256", archive["sha256"]),
                ):
                    handle.write(f"{name}={value}\n")
    return verified


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)

    p_install = sub.add_parser("install", help="Download, verify, and install the pinned slean toolchain")
    p_install.add_argument("--prefix", type=Path, help="Installation prefix directory")
    p_install.add_argument("--download-dir", type=Path, help="Archive download cache directory")
    p_install.add_argument("--platform", help="Target platform key (default: host)")
    p_install.add_argument("--github-env", action="store_true", help="Write GITHUB_PATH/GITHUB_ENV/GITHUB_OUTPUT")

    p_check = sub.add_parser("check", help="Verify the active slean toolchain strictly against the pin")
    p_check.add_argument("--project", type=Path, help="Lean workspace directory (default: bitmagnet-lean)")
    p_check.add_argument("--lake", help="Explicit lake binary path")

    p_pin = sub.add_parser("pin-env", help="Print key=value pin metadata for CI steps")
    p_pin.add_argument("--platform", help="Target platform key (default: host)")

    p_env = sub.add_parser("print-env", help="Print shell exports for the installed slean toolchain")
    p_env.add_argument("--prefix", type=Path, help="Installation prefix directory")
    p_env.add_argument("--platform", help="Target platform key (default: host)")

    args = parser.parse_args(argv)
    try:
        if args.command == "install":
            verified = install(
                prefix=args.prefix,
                download_dir=args.download_dir,
                platform_key=args.platform,
                github_env=args.github_env,
            )
            print(*verified.summary_lines(), sep="\n")
        elif args.command == "check":
            verified = verify(project=args.project, lake=args.lake)
            print(*verified.summary_lines(), sep="\n")
        elif args.command == "pin-env":
            pin = load_pin()
            check_toolchain_files(pin)
            key, archive = archive_for(pin, args.platform)
            for name, value in (
                ("compiler", pin["compiler"]),
                ("repo", pin["repo"]),
                ("tag", pin["tag"]),
                ("toolchain", pin["toolchain"]),
                ("lean_version", pin["lean_version"]),
                ("commit", pin["commit"]),
                ("platform", key),
                ("archive", archive["file"]),
                ("sha256", archive["sha256"]),
                ("cache_key", f"slean-{pin['tag']}-{key}-{archive['sha256']}"),
            ):
                print(f"{name}={value}")
        elif args.command == "print-env":
            pin = load_pin()
            key, _ = archive_for(pin, args.platform)
            target = (args.prefix or default_prefix(pin, key)).resolve()
            verified = verify(lake=target / "bin" / "lake")
            bin_dir = shlex.quote(str(verified.prefix / "bin"))
            print(f"export SLEAN_PREFIX={shlex.quote(str(verified.prefix))}")
            print(f"export LAKE={shlex.quote(str(verified.prefix / 'bin' / 'lake'))}")
            print(f"export LEAN={shlex.quote(str(verified.prefix / 'bin' / 'lean'))}")
            print(f"export ELAN_TOOLCHAIN={shlex.quote(verified.toolchain)}")
            print(f"export PATH={bin_dir}:$PATH")
    except ToolchainError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
