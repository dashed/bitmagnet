# Guarded places

Some things in the Rust code may only be done in one place: open a stage's ledger, give a file its final name, answer
a query from the DHT. The proofs, the models and the limits are about that place. [Semguard] checks that nobody goes
around it. It reads the whole workspace and resolves each name, so it also finds a way around under another name, which
a text search doesn't.

Each file in [`rules/`](rules) but one has the ID of a guarantee in
[the assurance matrix](../../docs/dev/rust-rewrite/assurance.md), and that names the rule. The file says why the place is guarded, and lists the files
that may use it:

```prolog
door("bitmagnet_stage_ledger::Ledger", "crates/bitmagnet-dht-crawler/src/stage/books.rs").
names(From, To, File, Line), door(To, _), !door(To, File), !at_home(To, File)
```

Tests, benchmarks, examples and the proofs for Kani may do more. What the rules share is in
[`lib/doors.dl`](lib/doors.dl).

## Run it

In `bitmagnet-rs`, with Semguard 0.11 as in [the workflow](../../.github/workflows/semguard.yml):

```sh
semguard check          # do the rules hold?
.semguard/check.py      # and would they find a way around?
```

`check.py` copies the code and plants a bypass for each place, under another name and in a file of its own. Each rule has
to find those to its own places. It also fails if a place no longer exists, if a file on a list doesn't use its place any
more, or if Semguard has read fewer files than there are. A rule alone would stay silent in all these cases.

A place that nobody may use and that isn't ours, such as `std::process::exit`, has no definition here. So for that
`check.py` wants to see that some code of ours names it, for example a test. That code compiles, so the name is real.

## Circles of modules

[`module-circles.dl`](rules/module-circles.dl) guards no place. It wants two modules side by side not to need each
other, also not through others. The circles that were there before are on a list in that file, which only gets
shorter: `check.py` fails if a step on it is in no circle any more, so whoever breaks a circle also takes it off. It
plants a new circle as well, and wants to see it found.

## Add a place

Name the type if only its owner needs it, and not its `new`: `type Mine = Ledger; Mine::new()` gets past a rule about
`Ledger::new`. Give the rule to its guarantee in
[`assurance.toml`](../../docs/dev/rust-rewrite/spec/assurance.toml) under `rules`. Then run `check.py`, and
`assurance.py write`. A comment in the code can't switch a rule off, and apart from the old circles there is no list of
accepted violations.

## What it doesn't see

- a method that is called on a value, such as `listener.accept()`: only the name of the method is known. Where the
  type matters the compiler has to say it, as in [`checks/pool_calls.py`](../checks/pool_calls.py),
- some calls inside `tokio::select!`,
- a name from `use outside::*`, if `outside` isn't one of our crates,
- SQL.

The matrix still looks for these with patterns over the text. Semguard doesn't look into the body of a `macro_rules!`
either, but `check.py` does.

[Semguard]: https://github.com/leostera/semguard

## Public names

Whoever reads a public name has to expect that somebody relies on it.
[`public-names/check.py`](public-names/check.py) finds the public names of our libraries that nobody outside of their
crate uses, and fails if there is one that isn't on the list of old ones, `unused.txt`. That list only gets shorter.
What counts as a use is in [`needed.dl`](public-names/needed.dl), and if in doubt a name counts as used.

A new crate whose user comes in a later pull request gets one line in `unused.txt`, with the issue that brings the user:
`bitmagnet-new-crate *  # 123`. The line counts until a program uses anything of the crate. Then each name needs a user.

```sh
.semguard/public-names/check.py                         # is there a new one?
.semguard/public-names/check.py show bitmagnet-search   # which are there in this crate, and what do only tests use?
.semguard/public-names/check.py write                   # take those off the list that are used now, or gone
```
