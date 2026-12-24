# Proofs about translated Rust code

The theorems here are about the Rust code itself. [Charon and Aeneas](https://github.com/AeneasVerif/aeneas) turn
a crate of `bitmagnet-rs` into Lean, and official Lean checks what is proven about the result. In
[`bitmagnet-lean`](../bitmagnet-lean) it is different: there the definitions are written by hand, and tests
compare them with the code.

| Crate                    | Promise                                                                                      | Folder                                                                |
| ------------------------ | -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| `bitmagnet-routing-tree` | The tree is the set of the IDs that were admitted and not dropped, and answers like that set | [`RoutingTree`](RoutingTree) ([below](#the-routing-tree))             |
| `bitmagnet-stage-ledger` | The books of a crawler stage show what became of each item and each result                   | [`StageLedger`](StageLedger) ([below](#the-books-of-a-crawler-stage)) |

Each folder has the same files:

- `Translated.lean`: the translation. Never edit it. CI translates again and compares.
- `Spec.lean`: what the code should do, written without the code.
- `Proof/`: lemmas.
- `Promises.lean`: the theorems to read. Each has a line in
  [`campaigns.txt`](../docs/dev/rust-rewrite/spec/campaigns.txt).

## Running it

```sh
./tools.sh translator   # Charon, Aeneas and their Rust compiler
./translate.sh          # writes Translated.lean, or compares with --check
./tools.sh libraries    # the compiled libraries of Aeneas and Mathlib
../docs/dev/rust-rewrite/spec/campaigns.py proofs
```

Lean is 4.36.0. The last command builds the proofs and compares each promise, with the axioms that it rests on,
with the list. It fails on any axiom besides `propext`, `Classical.choice` and `Quot.sound`, in a promise, a
lemma or the translation. So it fails on `sorry`, on `native_decide`, and on a function that Aeneas could only
name and not translate.

### Adding a crate

1. The code goes into a small crate of its own, without dependencies, I/O or a clock. Other crates wrap it. See
   `bitmagnet-routing-tree`.
2. `crates.txt` gets a line with the crate and a folder, and `lakefile.toml` a `lean_lib` for the folder.
3. `./translate.sh` writes `Translated.lean`. If Aeneas can't translate something, write it more plainly in Rust.
   Never edit the translation. The script fails if a function of the crate is not in it. One public function that
   Aeneas can't translate may be named in `crates.txt`, if all it does is call another one that is translated.
4. `Spec.lean`, `Proof/` and `Promises.lean` are written by hand. Each file is a Lean module: `module`,
   `public import`, `@[expose] public section`. A plain `import Aeneas` needs several times the memory.
5. Each theorem of `Promises.lean` that is not `private` gets a line in `campaigns.txt`, under `[proofs]`.
   `campaigns.py proofs` prints the lines that are missing.
6. The section below, for the new crate: what is promised, what is left out, and every bound.

## What is trusted

- **The translation.** That Charon and Aeneas give Lean the meaning that the Rust code has. Nothing proves this.
  The recorded answers of Go run against the compiled crate, not against the translation.
- **Aeneas's Lean library**, which says what `usize`, arrays, `Vec` and the functions of the standard library do.
- **Lean's kernel**, and `rustc` for the program that runs.
- **The downloads**, which are pinned in `tools.sh`: Aeneas, its library, and the compiled files of Mathlib by
  checksum. The sources are pinned by revision, in `lake-manifest.json`. Nothing here checks the
  proofs of Mathlib again, and the axioms of its theorems are those that Lean noted when it compiled them.

## What is not covered

- Everything around a translated crate: locks, tasks, sockets, the database, and the code that calls it.
- Time and memory. Lean's model of Rust has no stack and no allocator.
- Whether `Spec.lean` says the right thing. It is short, so that a person can read it.

## The routing tree

`Spec.lean` has a finite set of IDs, the rule that says which ID may join it, and the order of `closest`. It
knows of no tree. `every_history` ties the crate to it: after `RoutingTree::new` with any origin and capacity,
with or without splitting, and any calls of `put` and `drop`, no call has panicked or overflowed, each has
answered like the set, and the tree stands for that set (`Stands`). The code has 20 bytes for an ID and
the specification a number of 160 bits: `each_id_has_its_bytes` says that these are the same. The other theorems
are about each tree that stands for a set:

| Promise                                            | Theorems                                                                        |
| -------------------------------------------------- | ------------------------------------------------------------------------------- |
| 1. It is a set.                                    | `contains_is_membership`, `put_adds_or_changes_nothing`, `drop_removes_exactly` |
| 2. The cached counts are true.                     | `count_is_true`, `branch_counts_are_true`, `bucket_counts_are_true`             |
| 3. Nothing panics, and a leaf is at most 160 deep. | `every_history`, `at_most_160_levels`, and `⦃ ⦄` in each of the others          |
| 4. `closest` is right.                             | `closest_is_distinct_members`, `closest_is_the_first`                           |
| 5. The rule of admission is the written one.       | `admission_rule`, `origin_never_gets_in`, `gets_in_while_there_is_room`         |

**Left out of the translation:** the derived `Debug` of the crate's types. The one of a type that contains itself
does not compile in Lean. No function that is translated calls it: Aeneas refuses to translate a call of
something that is missing.

**Bounds and assumptions:**

- At most `usize::MAX` calls after `new`. With more, a count could overflow, on paper.
- `bitmagnet-dht` wraps the crate and converts its own type for an ID. That is not translated. Tests with the
  recorded answers of Go go through it.

## The books of a crawler stage

`Spec.lean` has each item that a stage took and each result that it found there by itself, with one fate at a
time: in the batch that fills up, at work in a certain batch, worked, given up, dropped, and so on. The code has
only numbers. `every_history` ties them together: after `Ledger::with_limit` with any limit and any calls, no
call has panicked or overflowed, each has answered like the specification, and each of the 15 numbers is how many
items or results have that fate. The other theorems are about books that are those of such a stage (`Shows`):

| Promise                                                                  | Theorems                                                            |
| ------------------------------------------------------------------------ | ------------------------------------------------------------------- |
| 1. No item and no result is lost or counted twice.                       | `no_item_is_lost`, `no_result_is_lost`                              |
| 2. No more batches work than the limit, and one starts if there is room. | `the_limit_holds`, `starts_while_there_is_room`, `has_room_is_true` |
| 3. After the end nothing starts, and in the end nothing is left.         | `nothing_starts_after_the_end`, `nothing_is_left`                   |

**Left out of the translation:** the derived `Debug`, and `Ledger::new`. It is one line, which gives the number in
its `NonZeroU64` to `with_limit`: the translator does not know that type. Nothing is proven about that line. The
driver of `stage_ledger.spock` goes through `new`, with the limits 1 and 2. `crates.txt` names it, and
`complete.py` fails if any other function is missing.

**Bounds and assumptions:**

- At most `u64::MAX` calls after `new`. A stage that takes a million items a second needs 584,000 years for that.
- An entry goes back to the ledger that made it, and is not copied. Rust sees to the second: an `Entry` can't be
  cloned or made elsewhere, and `end` takes it. In the crawler `Held` keeps an entry and its ledger together.
- The crawler's loop, which calls all this, is not translated. `crawler_stages.spock` drives it.
