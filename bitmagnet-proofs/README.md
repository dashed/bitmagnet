# Proofs about translated Rust code

The theorems here are about the Rust code itself. [Charon and Aeneas](https://github.com/AeneasVerif/aeneas) turn
a crate of `bitmagnet-rs` into Lean, and official Lean checks what is proven about the result. In
[`bitmagnet-lean`](../bitmagnet-lean) it is different: there the definitions are written by hand, and tests
compare them with the code. `BatchPlan` uses one of those definitions as its specification.

| Crate                    | Promise                                                                                      | Folder                                                                |
| ------------------------ | -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| `bitmagnet-batch-plan`   | Each torrent of a batch is planned once, a chunk is bounded, and a batch ends                | [`BatchPlan`](BatchPlan) ([below](#the-batch-planner))                |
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
   A translation counts only once Lean has compiled it: Aeneas can report success for code that Lean refuses.
   It did so for `ended: self.ended || count < page_size` in a struct literal. A small function of its own for
   the expression helped.
   A function of the standard library also needs a theorem in Aeneas's library, or nothing can be proven about
   its result.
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

**Planted bugs:** three mistakes in the definition, with the right Rust code, each stop a proof. One takes a hash
that is equal to the last one (`ascend_spec`), one ends a chunk at a full page (`page_spec`), and one wants a page
too many (`wants_a_page_spec`). Bugs in the Rust code have not been tried yet, so the matrix doesn't count these
proofs.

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

### Planted bugs

Proofs that accept any code would be worth nothing. So each of these bugs was put into `src/lib.rs`, one at a
time. The crate was translated again, and Lean checked all proofs against that translation. An unmodified copy
went the same way, and all of it passes.

A proof that breaks says where, and not which promise is false: another way to write the same function can
break a proof too. So each crate also ran 20,000 random histories against `Spec.lean` written out in Rust. The
unmodified copy gave no wrong answer. Of the others, the last column has the first one.

| Bug in the Rust code                                             | Proof that stops, at the changed step | Promises without a proof      | First wrong answer                    |
| ---------------------------------------------------------------- | ------------------------------------- | ----------------------------- | ------------------------------------- |
| A drop leaves the cached count of a branch as it was             | `remove_spec`                         | drop                          | the count is wrong                    |
| A branch whose last member is in the second child stays a branch | `remove_spec`                         | drop                          | the rule of admission                 |
| A drop leaves the count of the bucket as it was                  | `drop_spec`                           | drop                          | an ID with room is refused            |
| `put` doesn't look whether the ID is a member                    | `put_spec`                            | put                           | it is not called a member, or a panic |
| The origin is not refused, and goes into the last bucket         | `put_spec`                            | put                           | the origin gets in                    |
| A bucket takes one more than its capacity                        | `put_spec`                            | put                           | the rule of admission                 |
| A refused ID still raises the count of its bucket                | `put_spec`                            | put                           | an ID with room is refused            |
| `put` refuses every ID that is not a member                      | `put_spec`                            | put                           | an ID with room is refused            |
| A leaf counts by its distance, and not by the rule of Go         | `leaf_closer_spec`                    | put                           | the rule of admission                 |
| The comparison with a leaf starts one bit too late               | `closer_spec`                         | put                           | the rule of admission                 |
| `contains` stays one level behind after the first branch         | `contains_spec`                       | put, `contains_is_membership` | a member is not found                 |
| `closest` asks the second child for the whole limit              | `closest_spec`                        | `closest`                     | more than the limit                   |
| `closest` starts with the branch away from the target            | `closest_spec`                        | `closest`                     | not the first ones                    |

- **put** stands for `every_history`, `put_adds_or_changes_nothing`, `admission_rule`, `origin_never_gets_in` and
  `gets_in_while_there_is_room`. All five rest on one lemma, `put_spec`, and fall together. Only the histories
  say which of them is false.
- **drop** stands for `every_history` and `drop_removes_exactly`. `count_is_true` keeps its proof even if a drop
  leaves a wrong count: it speaks of a tree that stands for a set, and after such a drop nothing says any more
  that the tree does.
- **`closest`** stands for `closest_is_distinct_members` and `closest_is_the_first`.

A call of the derived `Debug` in `put` tests no promise: Aeneas already refuses to translate it.

Two mistakes in `Spec.lean`, with the right code, stop `put_spec` too: a bucket that never has room, and one with
room for one more than its capacity.

CI doesn't run these again. For another crate do both, the proofs and the histories. If a planted bug makes a
function disappear, Lean only complains about a missing name. Plant it in another way then.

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
| 2. A batch can say how many of its items are not done yet.               | `items_is_what_is_left`                                             |
| 3. After the end nothing starts, and in the end nothing is left.         | `nothing_starts_after_the_end`, `nothing_is_left`                   |

**Left out of the translation:** the derived `Debug`, and `Ledger::new`. It is one line, which gives the number in
its `NonZeroU64` to `with_limit`: the translator does not know that type. Nothing is proven about that line. The
driver of `stage_ledger.spock` goes through `new`, with the limits 1 and 2. `crates.txt` names it, and
`complete.py` fails if any other function is missing.

**Bounds and assumptions:**

- At most `u64::MAX` calls after `new`. A stage that takes a million items a second needs 584,000 years for that.
- An entry goes back to the ledger that made it, and is not copied. Rust sees to the second: an `Entry` can't be
  cloned or made elsewhere, and `end` takes it. In the crawler nobody outside `stage/books.rs` can
  reach either of them, and there `Held` keeps the two together.
- The crawler's loop, which calls all this, is not translated. `crawler_stages.spock` drives it.
