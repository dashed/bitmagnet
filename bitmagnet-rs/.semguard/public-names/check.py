#!/usr/bin/env python3
"""Finds the public names of each library that nobody outside of it uses, and lets their number only go down.

    check.py              fails if there is one that isn't in unused.txt
    check.py write        takes the names off unused.txt that are used now, or gone
    check.py show [CRATE] prints all of them with their places, and those that only tests use

Whoever reads a public name has to expect that somebody relies on it. So a name is private, or `pub(crate)`, until
another crate needs it. unused.txt has the names from before this check, and nobody adds one. A name on it is without
its module, so a move changes nothing. The one exception is a crate whose user comes later. It gets a line with the
issue that brings the user, `bitmagnet-new-crate *  # 123`, which counts until a program uses anything of the crate.

needed.dl says what counts as a use. If in doubt it says "used": a method counts as used wherever one of that name is
called. Fields, variants and modules aren't counted. The check runs over a copy of the code with two more crates,
where it is known which names are used and which aren't. It wants to find exactly those.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
LIST = HERE / "unused.txt"
NO_USER_YET = "*"
RULES = {
    "public": "public_in(Name, Crate, File, Line)",
    "unused": "public_in(Name, Crate, File, Line), !needed(Name, _)",
    "only-tests": 'public_in(Name, Crate, File, Line), needed(Name, "test"), !needed(Name, "program")',
}
PLANTED = "bitmagnet-planted"
LIBRARY = """
pub mod open {
    pub fn nobody() {}
    pub fn only_inside() {}
    fn calls() { only_inside(); crate::closed::Kind::nobody_calls_it(); }
    /// A comment that says planted_user::called::by_nobody() isn't a use.
    pub fn in_a_comment() {}
    pub const NOBODY: u32 = 1;
    pub fn by_another_name() {}
    pub fn by_its_path() -> Shown { Shown(None) }
    pub struct Shown(pub Option<ShownByAField>);
    pub struct ShownByAField;
    pub struct InABody;
    pub trait Bound { type Item; }
    pub fn bounded<T: Bound>(_: T) { let _ = InABody; }
    pub trait BoundOfAnImpl {}
    pub struct Holder<T>(T);
    impl<T: BoundOfAnImpl> Holder<T> {
        pub fn of(held: T) -> Self { Self(held) }
    }
    pub enum Failure { Of(ShownByAVariant) }
    pub struct ShownByAVariant;
    pub struct Parsed;
    impl std::str::FromStr for Parsed {
        type Err = Failure;
        fn from_str(_: &str) -> Result<Self, Failure> { todo!() }
    }
    pub struct Defaulted<T = ShownByADefault>(T);
    pub struct ShownByADefault;
    pub fn converts<T: Into<ShownByABound>, U>(_: T, _: U) where U: From<ShownByAWhere> {}
    pub struct ShownByABound;
    pub struct ShownByAWhere;
    /// ```no_run
    /// use bitmagnet_planted::open::{in_an_example};
    /// in_an_example();
    /// ```
    /// ```text
    /// bitmagnet_planted::open::in_a_picture()
    /// ```
    pub fn in_an_example() {}
    pub fn in_a_picture() {}
    pub fn in_an_attribute() -> u32 { 1 }
    pub fn in_a_macro_rules() {}
    #[cfg(unix)]
    pub fn in_two_versions() {}
    #[cfg(not(unix))]
    pub fn in_two_versions() {}
    #[cfg(unix)]
    pub fn nobody_in_two_versions() {}
    #[cfg(not(unix))]
    pub fn nobody_in_two_versions() {}
    #[cfg(test)]
    pub fn for_our_tests() {}
}
mod closed {
    pub struct Kind;
    impl Kind {
        pub const IN_AN_ATTRIBUTE: Kind = Kind;
        pub fn new() -> Self { Self }
        pub fn nobody_calls_it() {}
        pub fn in_a_guard(&self) -> bool { true }
        pub fn by_a_test(&self) {}
        pub fn in_a_macro_rules(&self) {}
        pub(crate) fn inside(&self) {}
    }
    pub struct NobodyNamesIt;
}
pub use closed::{Kind, NobodyNamesIt};
"""
PROGRAM = """
use bitmagnet_planted::open::{bounded, by_another_name as other, converts, in_two_versions, Defaulted, Holder, Parsed};
use bitmagnet_planted::Kind as Sort;
macro_rules! calls { () => { bitmagnet_planted::open::in_a_macro_rules() }; }
#[derive(clap::Parser)]
struct Args {
    #[arg(default_value_t = bitmagnet_planted::open::in_an_attribute())]
    number: u32,
    #[arg(default_value_t = Kind::IN_AN_ATTRIBUTE)]
    kind: Sort,
}
fn main() {
    other();
    in_two_versions();
    converts(1, 2);
    let _: Defaulted;
    calls!();
    let _ = (bitmagnet_planted::open::by_its_path(), "".parse::<Parsed>(), bounded(1), Holder::of(1));
    let _ = matches!(Some(Sort::new()), Some(kind) if kind.in_a_guard());
}
"""
TEST = "#[test]\nfn uses() { bitmagnet_planted::Kind::new().by_a_test(); }\n"
UNUSED = {"nobody", "only_inside", "in_a_comment", "NOBODY", "InABody", "Kind::nobody_calls_it",
          "Kind::in_a_macro_rules", "NobodyNamesIt", "nobody_in_two_versions", "in_a_picture"}
ONLY_TESTS = {"Kind::by_a_test", "in_an_example"}
USED = {"by_another_name", "by_its_path", "Shown", "ShownByAField", "Bound", "bounded", "BoundOfAnImpl", "Holder",
        "Holder::of", "Failure", "ShownByAVariant", "Parsed", "in_an_attribute", "in_a_macro_rules",
        "in_two_versions", "Defaulted", "ShownByADefault", "converts", "ShownByABound", "ShownByAWhere", "Kind",
        "Kind::IN_AN_ATTRIBUTE", "Kind::new", "Kind::in_a_guard"}


def copy_code(copy):
    """The Rust code as it is now, also what isn't committed yet. Returns how many of its files Semguard has to read."""
    files = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"],
                           cwd=ROOT, capture_output=True, text=True, check=True).stdout.splitlines()
    files = [file for file in files if file.endswith((".rs", ".toml")) and (ROOT / file).is_file()]
    for file in [*files, ".semguard/lib/doors.dl"]:
        (copy / file).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / file, copy / file)
    return sum(file.startswith("crates/") and file.endswith(".rs") for file in files)


def plant(copy):
    crate = copy / "crates" / PLANTED
    for file, text in {"src/lib.rs": LIBRARY, "src/main.rs": PROGRAM, "tests/uses.rs": TEST}.items():
        (crate / file).parent.mkdir(parents=True, exist_ok=True)
        (crate / file).write_text(text)
    (crate / "Cargo.toml").write_text(f'[package]\nname = "{PLANTED}"\nversion = "0.1.0"\nedition = "2021"\n')
    workspace = (copy / "Cargo.toml").read_text()
    if workspace.count("members = [\n") != 1:
        sys.exit("cannot add a crate to the workspace")
    (copy / "Cargo.toml").write_text(workspace.replace("members = [\n", f'members = [\n    "crates/{PLANTED}",\n'))


def examples(text):
    """The code in comments that `cargo test` compiles. It sees its crate from outside."""
    comments = "\n".join(re.findall(r"^\s*//[/!] ?(.*)$", text, flags=re.M))
    for kind, code in re.findall(r"^ *```([^\n]*)\n(.*?)^ *```", comments, flags=re.M | re.S):
        if re.fullmatch(r"(rust|no_run|should_panic|compile_fail|edition\d+|E\d+|,)*", kind.strip()):
            yield code


def headers(text):
    """Each item with what is written before its body, without the fields of a struct: (item, that)."""
    for item in re.finditer(r"\b(fn|struct|enum|union|trait|type)\s+(\w+)", text):
        depth, header = 0, ""
        for at in range(item.end(), len(text)):
            depth -= text[at] in ")]"
            if text[at] in "{;" and not depth:
                break
            if not depth or item[1] != "struct":
                header += text[at]
            depth += text[at] in "(["
        yield item[2], header


def said(file, text):
    for method in re.findall(r"\.\s*([a-z_]\w*)\s*(?:::\s*<|\()", text):
        yield f'called("{file}", "{method}").'
    for names in re.findall(r"\w+(?:::\w+)+", text):
        first, *rest = names.split("::")
        for pair in [*zip([first, *rest], rest), *((first, name) for name in rest)]:
            yield f'said("{file}", "{pair[0]}", "{pair[1]}").'


def facts(copy):
    """What the text says, for the places that Semguard doesn't resolve or doesn't tell apart. See needed.dl."""
    for path in copy.glob("crates/*/**/*.rs"):
        file = path.relative_to(copy).as_posix()
        text = path.read_text()
        for code in examples(text):
            yield f'example("example in {file}").'
            yield from said(f"example in {file}", code)
            for crate, names in re.findall(r"\buse (\w+)::([^;]*);", code):
                yield from (f'said("example in {file}", "{crate}", "{name}").' for name in re.findall(r"\w+", names))
        text = re.sub(r"^\s*//.*$", "", text, flags=re.M)
        yield from said(file, text)
        for item, header in headers(text):
            yield from (f'header("{file}", "{item}", "{name}").' for name in re.findall(r"\b[A-Z]\w+", header))


def add_rules(copy):
    # Semguard reads these by name, and each may only use those before it.
    library, rules = copy / ".semguard/lib", copy / ".semguard/rules"
    (library / "code-text.dl").write_text("\n".join(sorted(set(facts(copy)))) + "\n")
    shutil.copy(HERE / "needed.dl", library / "needed.dl")
    rules.mkdir()
    for name, body in RULES.items():
        (rules / f"{name}.dl").write_text(f"% Asks.\n{body}\n")


def ask(semguard):
    """The names that each rule finds, by crate: {rule: {crate: {name: place}}}."""
    with tempfile.TemporaryDirectory() as folder:
        copy = Path(folder)
        written = copy_code(copy)
        plant(copy)
        add_rules(copy)
        done = subprocess.run([semguard, "check", "--no-server", "--format", "json"],
                              cwd=copy, capture_output=True, text=True, check=False)
    try:
        report = json.loads(done.stdout)
    except json.JSONDecodeError:
        sys.exit(f"semguard ended with {done.returncode} and no report:\n{done.stdout[:2000]}{done.stderr[:2000]}")
    if report["files"]["total"] < written:
        sys.exit(f"semguard has read {report['files']['total']} files, and there are {written}")
    found = {rule: defaultdict(lambda: defaultdict(list)) for rule in RULES}
    for violation in report["violations"]:
        # The second item of a name, for example for another platform, is called `name #2`.
        *_, before, name = ("", *re.sub(r" #\d+", "", violation["bindings"]["Name"]).split("::"))
        name = f"{before}::{name}" if before[:1].isupper() else name
        crate = violation["bindings"]["Crate"].replace("_", "-")
        found[violation["rule"]][crate][name].append(f"{violation['file']}:{violation['line']}")
    return found


def entry(line):
    """What a line of the list names: a crate and a name, or None."""
    return tuple(line.split("#")[0].split()) or None


def read_list():
    known = defaultdict(Counter)
    for crate, name in filter(None, map(entry, LIST.read_text().splitlines())):
        known[crate][name] += 1
    return known


def write_list(kept):
    left = Counter((crate, name) for crate, names in kept.items() for name in names.elements())
    lines = []
    for line in LIST.read_text().splitlines(keepends=True):
        named = entry(line)
        if named is None or left[named] > 0:
            lines.append(line)
            left[named] -= 1
    LIST.write_text("".join(lines))


def compare(known, found):
    """The names that aren't on the list, and the list without the lines that needn't be on it any more."""
    new, kept = {}, {}
    for crate in {*known, *found["unused"]}:
        listed = known.get(crate, Counter())
        now = Counter({name: len(places) for name, places in found["unused"].get(crate, {}).items()})
        used = {*found["public"].get(crate, {})} - {*now, *found["only-tests"].get(crate, {})}
        kept[crate] = listed & now
        # A method can look used because of another one with its name.
        if listed[NO_USER_YET] and now and all("::" in name for name in used):
            kept[crate][NO_USER_YET] = 1
        elif now - listed:
            new[crate] = now - listed
    return new, kept


def blind(found, known):
    """What the check doesn't see in the planted crate, or sees there and shouldn't. Takes that crate out."""
    planted = {rule: crates.pop(PLANTED, {}) for rule, crates in found.items()}
    waits = {**known, PLANTED: Counter([NO_USER_YET])}
    alone = {**planted, "public": {name for name in planted["public"] if "::" in name or name not in USED}}
    for case, listed, names in (("not on the list", known, planted), ("has a user", waits, planted),
                                ("has no user yet", waits, alone)):
        planted[case] = compare(listed, {rule: {PLANTED: found} for rule, found in names.items()})[0].get(PLANTED, {})
    wanted = {"public": UNUSED | ONLY_TESTS | USED, "unused": UNUSED, "only-tests": ONLY_TESTS,
              "not on the list": UNUSED, "has a user": UNUSED, "has no user yet": set()}
    for rule, names in wanted.items():
        for name in sorted(names ^ set(planted[rule])):
            yield f"{rule}: {'misses' if name in names else 'has'} {name} of the planted crate"


def count(names):
    return sum(map(len, names.values()))


def show(found, only):
    for crate in sorted(found["public"]):
        if only in (None, crate):
            unused, tests = found["unused"][crate], found["only-tests"][crate]
            print(f"{crate}: of {count(found['public'][crate])} public names, nobody outside uses {count(unused)}, "
                  f"and only tests use {count(tests)}")
            for names, why in ((unused, "nobody"), (tests, "only tests")):
                for name, places in sorted(names.items() if only else []):
                    print(f"  {why}: {name}  {' '.join(places)}")


def fail(new, known, unused):
    for crate, names in sorted(new.items()):
        before = known.get(crate, Counter()).total()
        print(f"{crate} has new public names that nobody outside of it uses. Make them private or `pub(crate)`. If "
              f"nothing uses them then, delete them. ({before} old ones are on the list.)")
        for name in sorted(names):
            for place in unused[crate][name]:
                print(f"  {name}  {place}")
                if os.environ.get("GITHUB_ACTIONS"):
                    file, line = place.rsplit(":", 1)
                    print(f"::error file=bitmagnet-rs/{file},line={line}::Nobody outside of {crate} uses {name}, so "
                          "it needn't be public")
    sys.exit(1)


def main():
    command = sys.argv[1] if len(sys.argv) > 1 else "check"
    only = sys.argv[2] if len(sys.argv) > 2 else None
    if command not in ("check", "write", "show") or len(sys.argv) > 3 or (only and command != "show"):
        sys.exit(__doc__)
    semguard = shutil.which(os.environ.get("SEMGUARD", "semguard")) or sys.exit("semguard is not here")
    known = read_list()
    found = ask(semguard)
    if wrong := list(blind(found, known)):
        sys.exit("\n".join(wrong))
    if command == "show":
        return show(found, only)
    new, kept = compare(known, found)
    if new:
        fail(new, known, found["unused"])
    left = sum(names.total() for names in kept.values())
    gone = sum(names.total() for names in known.values()) - left
    waiting = sorted(crate for crate, names in kept.items() if names[NO_USER_YET])
    if command == "write":
        write_list(kept)
    elif gone:
        print(f"{gone} names on the list are used now, or gone. `check.py write` takes them off.")
    if waiting:
        print(f"No program uses anything of {', '.join(waiting)} yet.")
    print(f"No new public name without a user. {left - len(waiting)} old ones are left, of "
          f"{sum(map(count, found['public'].values()))} public names.")


if __name__ == "__main__":
    main()
