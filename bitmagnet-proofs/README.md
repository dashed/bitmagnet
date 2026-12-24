# Proofs about translated Rust code

The theorems here are about the Rust code itself. [Charon and Aeneas](https://github.com/AeneasVerif/aeneas) turn
a crate of `bitmagnet-rs` into Lean, and official Lean checks what is proven about the result. In
[`bitmagnet-lean`](../bitmagnet-lean) it is different: there the definitions are written by hand, and tests
compare them with the code. `BatchPlan` uses one of those definitions as its specification.

| Crate                    | Promise                                                                                      | Folder                                                    |
| ------------------------ | -------------------------------------------------------------------------------------------- | --------------------------------------------------------- |
| `bitmagnet-batch-plan`   | Each torrent of a batch is planned once, a chunk is bounded, and a batch ends                | [`BatchPlan`](BatchPlan) ([below](#the-batch-planner))    |
| `bitmagnet-routing-tree` | The tree is the set of the IDs that were admitted and not dropped, and answers like that set | [`RoutingTree`](RoutingTree) ([below](#the-routing-tree)) |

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
   Never edit the translation. A function of the standard library needs a theorem in Aeneas's library: that
   Lean accepts the translation is not enough.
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

## The batch planner

The specification is [`BatchPlan.lean`](../bitmagnet-lean/Bitmagnet/Queue/BatchPlan.lean) of `bitmagnet-lean`:
what one page does to a chunk. `Spec.lean` adds the loops around it, which ask a database for one page after the
other. The database is a function that may give any answer to any question.

The translated functions do what these definitions do, for every input and without a panic: `new`,
`wants_a_page`, `page` and `finish` each by itself, and `every_history` for the whole loop, from any state of a
chunk. _B_ is the page size and _C_ the chunk size.

| Promise                                                                                                         | Theorems                                                      |
| --------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| 1. A page is taken exactly if it has at most _B_ torrents and ascends from the chunk's last one.                | `page_is_taken_iff`                                           |
| 2. A page that is taken becomes one plan with exactly its torrents, at priority 4 without the APIs and 10 else. | `page_becomes_one_plan`                                       |
| 3. A chunk ends after at most max(1, _C_) pages, whatever the database answers, for sizes of 0 too.             | `chunk_ends`                                                  |
| 4. No torrent is planned twice, and the next chunk starts right after the last one.                             | `chunk_ascends`, `next_chunk_starts_after_the_last_torrent`   |
| 5. A chunk has at most _C + B − 1_ torrents, and its count is true.                                             | `chunk_is_bounded`, `chunk_counts_its_torrents`               |
| 6. A selection that doesn't change goes through as a whole: the batch ends, each torrent once, in order.        | `batch_goes_through`, `a_database_can_answer_so`              |
| 7. Hashes are compared by their first different byte, as numbers from 0 to 255.                                 | `the_first_different_byte_decides`, `each_hash_has_its_bytes` |

1 and 6 are there so that a planner that refuses everything would not pass. 4 and 5 need both sizes above 0. The
handler refuses a message with a size of 0.

**Left out of the translation:** the derived `Debug` of the crate's types. No function that is translated calls
it.

**Bounds and assumptions:**

- **The loops are written by hand**, `runChunk` and `runBatch` in `Proof/Run.lean`. In Rust they are in
  `batch_handler.rs`, with the database between two pages, and in the queue. Only the functions of the crate are
  translated.
- **`BatchPlanner` is not translated.** It turns a plan into a job, with its JSON, and adds the job for the next
  chunk. `tests/lean_batch_planner.rs` compares it with the definition, and `drive-batch-worker.sh` drives the
  real worker.
- **PostgreSQL orders `bytea` as in 7.** That is tested, not proven: `tests/batch_selection_pg.rs` gives the real
  planner pages of the real function, with hashes that differ in each of the 20 places.
- The assumptions about the table are in [`bitmagnet-lean`](../bitmagnet-lean/README.md#the-batch-planner): a
  table that changes meanwhile, and a hash of zeros.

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
