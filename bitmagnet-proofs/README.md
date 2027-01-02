# Proofs about translated Rust code

The theorems here are about the Rust code itself. [Charon and Aeneas](https://github.com/AeneasVerif/aeneas) turn
a crate of `bitmagnet-rs` into Lean, and the pinned [slean](https://github.com/vjeux/slean) Lean 4.36.0
toolchain checks what is proven about the result. In
[`bitmagnet-lean`](../bitmagnet-lean) it is different: there the definitions are written by hand, and tests
compare them with the code. `BatchPlan` uses one of those definitions as its specification.

| Crate                         | Promise                                                                                                    | Folder                                                                     |
| ----------------------------- | ---------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- |
| `bitmagnet-batch-plan`        | Each torrent of a batch is planned once, a chunk is bounded, and a batch ends                              | [`BatchPlan`](BatchPlan) ([below](#the-batch-planner))                     |
| `bitmagnet-effects-core`      | Effects run only with granted capabilities, bounded permits/dispatches, phase fences, and exact accounting | [`EffectsCore`](EffectsCore) ([below](#the-effects-kernel))                |
| `bitmagnet-hash-rest`         | A hash that wasn't found rests, for a reason and for six hours at most, and no other hash does             | [`HashRest`](HashRest) ([below](#hashes-that-rest))                        |
| `bitmagnet-import-lines`      | The bytes of an import become its lines, however they arrive, and no more is held than the limit of a line | [`ImportLines`](ImportLines) ([below](#the-lines-of-an-import))            |
| `bitmagnet-job-plan`          | Each torrent of a job is done or in one job that follows, and splitting a job ends                         | [`JobPlan`](JobPlan) ([below](#what-becomes-of-a-job))                     |
| `bitmagnet-lock-order`        | Transactions that take their locks in this order never wait for each other in a circle                     | [`LockOrder`](LockOrder) ([below](#the-order-of-the-locks))                |
| `bitmagnet-metadata-exchange` | Metadata from a peer is the pieces that it sent, in order, for the torrent that it was asked for           | [`MetadataExchange`](MetadataExchange) ([below](#metadata-from-a-peer))    |
| `bitmagnet-metadata-rules`    | A torrent is saved exactly if it keeps the rules, and each peer is asked once, until one has the metadata  | [`MetadataRules`](MetadataRules) ([below](#which-metadata-is-saved))       |
| `bitmagnet-node-answers`      | The plan for a node reply keeps the recursive nodes in order and chooses one outcome for the hash          | [`NodeAnswers`](NodeAnswers) ([below](#what-follows-from-an-answer))       |
| `bitmagnet-query-ids`         | An ID belongs to one open query at a time, and only the first answer to it counts                          | [`QueryIds`](QueryIds) ([below](#the-ids-of-the-open-queries))             |
| `bitmagnet-routing-tree`      | The tree is the set of the IDs that were admitted and not dropped, and answers like that set               | [`RoutingTree`](RoutingTree) ([below](#the-routing-tree))                  |
| `bitmagnet-save-plan`         | Which finds of a batch are saved: each torrent once, under its own name, and none is lost                  | [`SavePlan`](SavePlan) ([below](#which-finds-of-a-batch-are-saved))        |
| `bitmagnet-stage-ledger`      | The books of a crawler stage show what became of each item and each result                                 | [`StageLedger`](StageLedger) ([below](#the-books-of-a-crawler-stage))      |
| `bitmagnet-stage-places`      | The places of the crawler's stages stay within a budget, and no split of it is faster                      | [`StagePlaces`](StagePlaces) ([below](#the-places-of-the-crawlers-stages)) |
| `bitmagnet-unchanged`         | A torrent is written only if it is locked and still what was read, and each one has an answer              | [`Unchanged`](Unchanged) ([below](#torrents-that-are-still-what-was-read)) |

Each folder has the same files:

- `Translated.lean`: the translation. Never edit it. CI translates again and compares.
- `Spec.lean`: what the code should do, written without the code.
- `Proof/`: lemmas.
- `Promises.lean`: the theorems to read (L5 `proof` lines in
  [`campaigns.txt`](../docs/dev/rust-rewrite/spec/campaigns.txt)).
- `Refinement.lean` (optional, for L6): refinement theorems proving that the translated crate simulates an
  independent abstract specification (L6 `refinement` lines in
  [`campaigns.txt`](../docs/dev/rust-rewrite/spec/campaigns.txt)).

## Running it

Both local development and required CI use the pinned [slean](https://github.com/vjeux/slean) release for
Lean 4.36.0 declared in [`../bitmagnet-lean/slean-toolchain.json`](../bitmagnet-lean/slean-toolchain.json)
(`vjeux/slean:v4.36.0-slean.1.31.0`). Each workspace's `lean-toolchain` keeps the compatible upstream Lean
version (`leanprover/lean4:v4.36.0`) because Mathlib's `lake exe cache` requires it to match Mathlib's own
`lean-toolchain`, while `toolchain.py` exports `ELAN_TOOLCHAIN=vjeux/slean:v4.36.0-slean.1.31.0` and strictly
enforces that `lake` and nested `lake env lean` come from the pinned `slean` release. Official Lean's prebuilt
Aeneas archive is not compatible with `slean`, so `./tools.sh libraries` fetches the pinned Mathlib cache and
builds Aeneas from its pinned source with `slean`, caching the result under `.tools/slean-aeneas-build` keyed
by compiler pin, platform, and dependency pins.

```sh
../bitmagnet-lean/toolchain.py install                # downloads, verifies SHA-256, and checks pinned slean
eval "$(../bitmagnet-lean/toolchain.py print-env)"    # puts pinned slean on PATH and exports LAKE, LEAN, SLEAN_PREFIX
./tools.sh translator                                 # Charon, Aeneas and their Rust compiler
./translate.sh                                        # writes Translated.lean, or compares with --check
./tools.sh libraries                                  # Mathlib's pinned cache and slean-built Aeneas
../docs/dev/rust-rewrite/spec/campaigns.py proofs
```

The last command verifies the active `slean` installation (with no silent fallback to official Lean, ambient
`PATH`, or `elan`), builds the proofs, and compares each promise, with the axioms that it rests on, with the
list. It fails on any axiom besides `propext`, `Classical.choice` and `Quot.sound`, in a promise, a lemma or
the translation. So it fails on `sorry`, on `native_decide`, and on a function that Aeneas could only name
and not translate.

### Optional manual cross-check with official Lean

Required CI uses the pinned `slean` toolchain as the authoritative Lean 4.36.0 compiler. In a historical
comparison on [the revision in #531](https://github.com/dashed/bitmagnet/commit/6175a89e9d030e87c4c114283dc95f15082f0f95),
[SLean](https://github.com/dashed/bitmagnet/actions/runs/52089241283/job/161063843300) and
[official Lean](https://github.com/dashed/bitmagnet/actions/runs/52087752420/job/161059151436) agreed on all
168 promise names, axiom lists, and 228 planted Rust mutations after rebuilding Aeneas.

To run an optional manual cross-check against official Lean 4.36.0 outside required CI, use a separate fresh
copy of the repository so official Lean and `slean` `.lake` artifacts never mix. Keep any official Lean
cross-check separate from required CI and never weaken proofs or fall back silently if `slean` rejects a file.

### Adding a crate

1. The code goes into a small crate of its own, without dependencies, I/O or a clock. Other crates wrap it. See
   `bitmagnet-routing-tree`.
2. `crates.txt` gets a line with the crate and a folder, and `lakefile.toml` a `lean_lib` for the folder.
3. `./translate.sh` writes `Translated.lean`. If Aeneas can't translate something, write it more plainly in Rust.
   Never edit the translation. The script fails if a function of the crate is not in it. One public function that
   Aeneas can't translate may be named in `crates.txt`, if all it does is call another one that is translated.
   A translation counts only once Lean has compiled it: Aeneas can report success for code that Lean refuses. A method that is
   called `done` is one: Lean takes it for the end of a loop.
   It did so for `ended: self.ended || count < page_size` in a struct literal. A small function of its own for
   the expression helped.
   A function of the standard library also needs a theorem in Aeneas's library, or nothing can be proven about
   its result.
4. `Spec.lean`, `Proof/`, `Promises.lean`, and optionally `Refinement.lean` (for L6 refinement proofs) are written by
   hand. Each file is a Lean module: `module`, `public import`, `@[expose] public section`. A plain `import Aeneas`
   needs several times the memory.
5. Each theorem of `Promises.lean` (as `proof`) and `Refinement.lean` (as `refinement`) that is not `private` gets a
   line in `campaigns.txt`, under `[proofs]`. `campaigns.py proofs` prints the lines that are missing.
6. The section below, for the new crate: what is promised, what is left out, and every bound.
7. Planted bugs, or the proofs count for nothing in the [matrix](../docs/dev/rust-rewrite/assurance.md).

## Planted bugs

Proofs that accept any code would be worth nothing. So CI plants bugs in the Rust code, one at a time, translates the
crate again, and Lean has to refuse the proofs about it. The crate as it is goes the same way first, and there every
proof has to go through.

```sh
../docs/dev/rust-rewrite/spec/proof_controls.py            # all, after `campaigns.py proofs` has built them
../docs/dev/rust-rewrite/spec/proof_controls.py BatchPlan  # those of one folder
```

The bugs are in the lists in [`planted`](../docs/dev/rust-rewrite/spec/planted), such as `routing-tree.toml`. Each says,
from before the first run, at which theorem Lean stops first, and which promises have no proof then:

```toml
caught_by = [
  { proof = "remove_spec", loses = ["every_history", "drop_removes_exactly"] },
  { program = "specification", test = "each_answer_is_that_of_the_specification", message = "not as count_is_true says" },
]
```

- **Each bug needs a test too, and that test has to notice it.** A proof also stops at right code that is written in
  another way, because its steps no longer fit there. So a stop shows that a change doesn't get past the proofs. It
  doesn't show that the change is a bug: only a wrong answer does. Without this rule, a list of harmless changes would
  look like a list of bugs that were caught. `planted-bugs.yml` runs the tests. If no test notices a bug yet, the list
  says why with `no_test_yet`, and then no file with such a bug has level 5 in the matrix.
- **Only a refused proof counts.** These don't: no translation, the same translation as without the bug, a translation
  that Lean itself refuses, a name that is gone, and a proof that runs out of time or memory, in the kernel too. If a
  planted bug makes a function disappear, plant it in another way.
- **More promises lose their proof than are false.** They rest on the same lemmas and fall together.
- **If two theorems have the same name,** the list says which one, such as `TrieNode.get_spec`.

CI does this for the crates whose code, proofs or list has changed, and for all of them if the tools have.

## What is trusted

- **The translation.** That Charon and Aeneas give Lean the meaning that the Rust code has. Nothing proves this.
  The recorded answers of Go run against the compiled crate, not against the translation.
- **Aeneas's Lean library**, which says what `usize`, arrays, `Vec` and the functions of the standard library do.
- **The `slean` kernel** (pinned by release tag, commit, and SHA-256 in
  [`../bitmagnet-lean/slean-toolchain.json`](../bitmagnet-lean/slean-toolchain.json), targeting Lean 4.36.0),
  and `rustc` for the program that runs.
- **The downloads**, which are pinned by checksum: `slean` in `bitmagnet-lean/slean-toolchain.json`, and
  Charon/Aeneas and the compiled files of Mathlib in `tools.sh`. Aeneas's Lean library is built from its
  pinned source (`lake-manifest.json`) with `slean`. Nothing here checks the proofs of Mathlib again, and the
  axioms of its theorems are those that Lean noted when it compiled them.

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

### Planted bugs in the batch planner

These are the bugs of [`batch-plan.toml`](../docs/dev/rust-rewrite/spec/planted/batch-plan.toml), see
[above](#planted-bugs). For most of them the comparison of the planner with the definition is the test.

Before they were a list, each also ran by hand in two programs, which have the rules written out in Rust. One gives
20,000 random histories to a chunk and prints the first wrong answer. The other checks each promise by itself, 20,000
times. The last two columns are from there, and the numbers are those of the promises above.

| Bug in the Rust code                                              | Proof that stops      | Promises that are false | First wrong answer                                 |
| ----------------------------------------------------------------- | --------------------- | ----------------------- | -------------------------------------------------- |
| A hash counts as above an equal one                               | `is_below_spec`       | 1, 4, 7                 | a page that doesn't ascend is taken                |
| Bytes are compared as signed numbers                              | `is_below_spec`\*     | 1, 4, 6, 7              | a page in order is refused                         |
| The last byte that differs decides                                | `is_below_spec`\*     | 1, 4, 6, 7              | a page in order is refused                         |
| The last byte is not compared                                     | `is_below_spec`\*     | 1, 6, 7                 | a page in order is refused                         |
| Each hash is compared with the cursor, not with the one before it | `ascend_spec`         | 1, 4                    | a page that doesn't ascend is taken                |
| The first hash of a page is not checked                           | `ascend_spec`         | 1, 4                    | a page that doesn't ascend is taken                |
| A page may have one torrent more than its size                    | `page_spec`\*         | 1, 5                    | a page that is too large is taken                  |
| A full page is refused                                            | `page_spec`\*         | 1, 6                    | a page in order is refused                         |
| With a page size of 0, every page with torrents is refused        | `page_spec`\*         | 1                       | a page in order is refused                         |
| The next page starts after the first torrent of this one          | `page_spec`\*         | 2, 4, 6                 | the next page doesn't start after the last torrent |
| A full page ends the batch                                        | `ends_after_spec`     | 2, 6                    | it ends too early                                  |
| A page that is not full does not end the batch                    | `ends_after_spec`\*   | 2                       | the end is missed                                  |
| An empty page does not end the batch                              | `page_spec`           | 2, 3, 6                 | the end is missed                                  |
| A full page after the end starts the batch again                  | `ends_after_spec`\*   | 2                       | the end is missed                                  |
| The count starts again at 0 after 2<sup>64</sup> torrents         | `add_spec`\*          | none found              | none                                               |
| The count overflows after 2<sup>64</sup> torrents                 | `add_spec`\*          | none found              | none                                               |
| A chunk counts its pages, not its torrents                        | `page_spec`\*         | 5                       | the count is wrong                                 |
| A chunk that has reached its size asks for one page more          | `wants_a_page_spec`   | 3, 5, 6                 | it wants a page too many                           |
| With a chunk size of 0 no page is asked for                       | `wants_a_page_spec`\* | none                    | it wants a page too few                            |
| The two priorities are swapped                                    | `page_spec`\*         | 2                       | the priority                                       |
| Every page with torrents is refused                               | `page_spec`\*         | 1, 6                    | a page in order is refused                         |
| The plan of a page has no torrents                                | `page_spec`\*         | 2, 4, 5, 6              | the plan has other torrents                        |

\* The proof stops at the changed code, but only because its next step doesn't fit there any more. Right code in
another form would stop it too. This is so for 16 of the 22. For 14 of them the programs are the evidence, and not the
stop. The other two are those near 2<sup>64</sup>.

- **The histories can't find the two bugs near 2<sup>64</sup>**, because it takes that many torrents. There Lean
  proves instead that `add_spec` is false for the planted code: the largest count and one more torrent refute it.
  The same proof fails for the right code.
- **`every_history`** has no number. It is false for each of the others but one, and with a chunk size of 0 it is the
  only one that is false.
- **The one exception shows why `page_becomes_one_plan` is needed.** A chunk that has ended asks for no page, so no
  loop gets to "A full page after the end starts the batch again". Only promise 2 says what a
  page does to such a chunk.
- **More promises lose their proof than are false.** All of 1 to 6 rest on `page_spec`, which rests on the other
  lemmas. Only a bug that stops `wants_a_page_spec` leaves the proofs of 1 and 2 alone.

Three mistakes in the definition, with the right code, stop a proof too: it takes a hash that is equal to the last
one (`ascend_spec`), it ends a chunk at a full page (`page_spec`), it wants a page too many (`wants_a_page_spec`).

CI doesn't run these three.

## Hashes that rest

Nodes name the same hashes again and again. If the crawler is set so, a hash that wasn't found rests before its next
lookup. `known` in the crate says whether it does, and `ended` is told how each lookup ends. What they remember is in
buckets of a fixed size, eight bytes for each hash. If a bucket is full, one hash has to go.

`Spec.lean` says what a memory without any limit would know of a hash, which is `remembered`. The theorems are about
`afterCalls`, which is any number of lookups of any hashes, one after the other, in a bucket that was free at first.

| Promise                                                                                                                                                                        | Theorem                                           |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------- |
| 1. A hash rests only for a reason: less than six hours ago a lookup of it failed, or its metadata couldn't be read, or its peers were too busy, and no later one has found it. | `a_rest_has_a_reason`                             |
| 2. If there is a place for each hash, the code knows exactly what the specification does.                                                                                      | `with_a_place_for_each_hash_nothing_is_forgotten` |
| 3. No rest is longer than six hours, whatever minutes the code was told.                                                                                                       | `no_rest_is_longer_than_six_hours`                |
| 4. The end of a lookup changes nothing for any other hash. Or no place was free, and it takes the place of one whose rest is over first.                                       | `whose_rest_is_over_first_makes_room`             |
| 5. How a hash rests is up to the setting and its last two bits.                                                                                                                | `the_last_two_bits_decide`                        |

That each call ends, without a panic and without an overflow, is part of the first four.

**Bounds.** Promises 1, 2 and 4 are about the first two years of a process, less a few hours, because the minutes begin
again after 2<sup>20</sup> of them. A hash could then rest once more, for six hours at most, which is promise 3. A
bucket has any number of places but none at all.

**What this doesn't say:**

- **That two hashes are never taken for one.** The code sees a mark of each hash, and compares its first 41 bits. That
  the mark comes from the hash, and that the bucket belongs to it, is up to `DhtTriedInfoHashes`, which calls the crate.
- **That the clock is right**, and that the calls come in the order of the lookups. A lock and a clock that never goes
  back see to that.
- **That these times are good ones**, or how many lookups they save.
- **How a lookup really ended.** The stages of the crawler say that, and tests cover it.

## The lines of an import

`Spec.lean` says what the lines of a text are, for a text of any length: `IsCut` holds if the text is these lines,
each with a newline after it, and then a rest without one. The code gets the text one byte at a time.

| Promise                                                                                                                                  | Theorems                                                    |
| ---------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- |
| 1. Each line comes out once and in order: as it is, or as too long. What comes after the last newline is a line too, unless it is empty. | `the_lines_are_those_of_the_text`, `every_text_has_one_cut` |
| 2. A line comes out with its newline, not later and not before.                                                                          | `a_line_comes_out_with_its_newline`                         |
| 3. No more bytes are held than the limit of a line, even while a longer one comes in.                                                    | `no_more_is_held_than_the_limit`                            |
| 4. Where a piece of the text ends makes no difference.                                                                                   | `where_a_piece_ends_does_not_matter`                        |

`Spec/Fates.lean` has what can become of a line: nothing to save, waits, saved, refused or unknown. The code keeps
only counts, the numbers of the lines that wait, and the first unknown one. A history reads lines, and ends the first
ones of those that wait.

| Promise                                                                                              | Theorems                            |
| ---------------------------------------------------------------------------------------------------- | ----------------------------------- |
| 5. The counts of saved, refused and unknown lines are those of the lines, and so is the next number. | `the_counts_are_those_of_the_lines` |
| 6. Whoever goes on from the line that the books name leaves none out: each one before it has ended.  | `going_on_leaves_no_line_out`       |
| 7. That line is as late as it can be: it waits, is unknown, or has not been read.                    | `going_on_begins_as_late_as_it_can` |

**Left out of the translation:** the derived `Debug`.

**Bounds and assumptions:**

- None for the text, for its lines or for the limit.
- A history has at most `usize::MAX - 2` steps. No more lines end than wait, which the importer has to see to: it ends
  only what it has read as waiting, in the order in which it read it.
- `pushAll` and `cutAll`, the loop over the bytes, are written by hand in Lean. In Rust that loop is around the
  crate, with the read of the next piece in it. A test starts the real command for that.
- The `Vec` may take more memory than it holds bytes: up to twice as much, as it grows.

**Planted bugs:** three in how lines are cut, in [`import-check.toml`](../docs/dev/rust-rewrite/spec/planted/import-check.toml),
and two in the books, in [`import-saves.toml`](../docs/dev/rust-rewrite/spec/planted/import-saves.toml). Promise 4 is about
the loop in Lean, and holds for any code that takes one byte at a time. So no bug in the crate breaks it.

## What becomes of a job

A `process_torrent` job names torrents, and the worker saves, deletes or fails each. The crate says how the job ends
and which jobs do the rest. Only the crate can make such a `Plan`.

`Spec.lean` says it twice. `Plan.Accounts` is what must hold for any plan. `afterWrite` and `stopped` say which plan it
is. The code gives exactly that plan, for a job of any length and with any answers of the worker
(`every_plan_after_a_write`, `every_plan_without_a_write`).

| Promise                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | Theorems                                                                                                                                                                                                                                                                                                               |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1. Each name in a job has one fate, and it is true. If a child is to do the rest, that one has the torrent once, and no other has. No child has a torrent that the job doesn't name. A torrent about which the worker says nothing counts as failed.                                                                                                                                                                                                                                | `nothing_is_lost_after_a_write`, `nothing_is_lost_without_a_write`, `done_leaves_nothing`, `each_torrent_is_there_once`, `what_nobody_mentions_is_not_done`                                                                                                                                                            |
| 2. The children of a split have exactly the torrents of the job in first-occurrence order, duplicate occurrences coalesce to identical fates, and each child has fewer distinct torrents than the job. Splitting is well-founded and ends after at most _n_ − 1 splits in a row; empty, singleton, repeated-identical-hash, and all-refused jobs fail terminally without splitting.                                                                                                 | `a_split_is_smaller`, `splitting_ends`, `splitting_is_well_founded`, `split_preserves_order_and_coalescing`, `after_write_preserves_coalescing`, `singleton_and_repeated_hashes_fail_without_splitting`, `all_refused_fails_without_splitting`, `mixed_refusal_splits_into_refused_and_rest`, `what_failed_is_smaller` |
| 3. It doesn't refuse too much. If all is saved, deleted or gone, the job is done. If A is saved, B has failed and C had changed, there are two jobs, for B and for C. A job fails for good only if nothing is left to split. Whole-job transient, unknown-commit, `NotNow`, and shared-consumer stops stay in parent and never split.                                                                                                                                               | `what_is_fine_goes_through`, `a_saved_b_failed_c_changed`, `again_only_if_all_failed`, `fails_only_if_nothing_is_left`, `whole_job_stops_never_split`                                                                                                                                                                  |
| 4. If nobody knows whether the commit went through, the job runs again.                                                                                                                                                                                                                                                                                                                                                                                                             | `an_unknown_commit_runs_again`                                                                                                                                                                                                                                                                                         |
| 5. All children take over the options of the job. Why there is a child decides its workflow, its priority and its pause.                                                                                                                                                                                                                                                                                                                                                            | `every_plan_after_a_write`, `every_plan_without_a_write`, `a_child_runs_as_its_reason_says`                                                                                                                                                                                                                            |
| 6. (L6 refinement) The translated crate functionally refines `Bitmagnet.JobPlan` and `absChildPolicy`, multi-step deterministic splitting simulates `AbsSplitStep` with global well-founded termination (`≤ 2 * n - 1` steps for `n ≥ 1`, `≤ 1` for `n = 0`), work conservation, and option/priority preservation, and multi-step `after_write`/`stopped` executions simulate the abstract outcome-accounting queue transition system while preserving global torrent conservation. | `job_plan_refines_spec`, `deterministic_split_refines_spec`, `outcome_accounting_refines_spec`                                                                                                                                                                                                                         |

**What this doesn't say:**

- **That the worker saw what it says.** `Saved` stands for a commit that PostgreSQL has confirmed, and `Changed` for a
  torrent that somebody has written since it was read. Whether that is so is decided elsewhere.
- **That a job which runs again ends.** `Again` uses up an attempt, and after the last one the job has failed. The queue
  counts them.
- **That the job for torrents that had changed ends.** It can be as large as the job before it, and it comes back for
  as long as somebody keeps writing them.
- **Anything about a deadline, a timeout or a panic.** Then there is no plan, and the queue decides.
- **How long it takes.** Each name is compared with the torrents before it, and each torrent with the answers.

## The order of the locks

`bitmagnet_db::Write` takes its locks in steps, each of one kind, and a step for a kind that comes too early doesn't
compile. The crate has the order of the kinds and one question, `may_wait_for`. `Spec.lean` has any number of
programs that keep to such an order, and says what each may do:

- **Ask:** a statement asks for locks of one kind, sorted by their keys. The kind comes after all that the program has
  got to.
- **Get** what it asks for, **or leave it out.** Nothing is assumed about who gets a lock, or when.
- **Take** something without waiting. That may be of any kind, and counts as held from then on.
- **Give up** some of its locks, or all. Its place may go back as far as what it still holds.

A program is all connections of one process that wait for each other. So a claim that is held on one of them counts
for the others.

| Promise                                                                                                               | Theorems                                            |
| --------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------- |
| 1. No program waits for itself, not through any number of others.                                                     | `no_circle`                                         |
| 2. Of finitely many programs, one waits for nobody.                                                                   | `somebody_waits_for_nobody`                         |
| 3. The code always answers, and its answers are one strict order.                                                     | `may_wait_for_answers`, `one_comes_first`           |
| 4. `Lock::ALL` has every kind, in that order.                                                                         | `all_is_the_order`                                  |
| 5. (L6 refinement) `Lock::may_wait_for`, `Lock::ALL`, and reachable states refine abstract `Nat`-ordered `LockOrder`. | `lock_order_refines_spec`, `reachable_refines_spec` |

`somebody_can_wait` is there so that 1 and 2 are not about programs that never wait. `Refinement.lean` proves item 5
via the state abstraction `absState`, showing both exact functional refinement and bidirectional preservation of
`Waits` with deadlock-freedom reflected from the abstract specification.

**Bounds and assumptions:**

- **That a program does nothing else is not proven.** The compiler keeps the kinds in order, by the types of `Write`.
  That a statement locks only what its step says, and sorted, is up to whoever writes it.
- **All of them have to keep to it.** Go's transactions don't, nor does a statement that somebody types in.
- **It is about locks of the database.** A program that waits for a free connection, or for a queue in its memory,
  waits outside of this.

## Metadata from a peer

The crawler asks a peer for the metadata of a torrent. Both greet each other, the peer says how large the metadata is,
and then it sends each piece of 16 KiB in a message of its own. The crate decides everything between the first bytes to
the peer and the comparison with the hash. `Spec.lean` says which messages bring a piece that is wanted, and what has
arrived after them. It doesn't mention the order in which the code keeps the pieces, or how it puts them together.

`exchange` in `Proof/Exchange.lean` calls the translated functions as the crawler does. What the peer says is an input
of the theorems, so they hold for any bytes, any numbers and any messages.

| Promise                                                                                                                            | Theorems                                                          |
| ---------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| 1. No step panics or overflows, and the outcome is the one of the specification.                                                   | `every_exchange`, `every_message`, `an_offer_begins_with_nothing` |
| 2. Metadata comes only from a peer that answered about the torrent it was asked for, and it goes on with the hash of that one.     | `metadata_is_for_the_hash_that_was_asked_for`                     |
| 3. It has the size that the peer offered, below 10 MiB, and each piece of it is what a message brought under that number.          | `metadata_is_the_pieces_in_order`                                 |
| 4. A peer that sends each piece once, in any order and with other messages between them, is heard: exactly its metadata comes out. | `a_peer_that_has_the_metadata_is_heard`                           |
| 5. The pieces that are kept never have more bytes than the metadata.                                                               | `never_more_than_the_metadata`                                    |
| 6. The code waits only while a piece is missing. So it ends at the latest with as many pieces as there are.                        | `it_waits_only_while_a_piece_is_missing`                          |
| 7. Our greeting is the one of the protocol, with the hash that we want.                                                            | `we_greet_as_the_protocol_says`                                   |

4 is there so that code that refuses everything would not pass. For 2, 3 and 4 the peer's answers are the whole
exchange. 5 and 6 are about any state that the code can reach (`Stands`), and `every_message` says that it reaches no
other.

**Left out of the translation:** the derived `Debug`.

**Bounds and assumptions:**

- **Reading a message is not in the crate:** the socket, how long a message is, and bencode. The crate gets a header
  with the numbers that the peer wrote there, and the bytes behind it. `metadata_exchange.spock` drives the real
  requester with all of that.
- **The time limits** are outside of it too. 6 counts only the messages that bring a piece.
- **The comparison with the hash** comes after it, in `bitmagnet-metainfo`.
- **How many peers are asked for one hash** is decided in `request_meta_info.rs`, and nothing here is about it.
- **Whether a peer that breaks a rule should be given up** is no question for a proof. The specification says that it
  is: after a piece that comes twice, for example.

The planted bugs are those of [`metadata-exchange.toml`](../docs/dev/rust-rewrite/spec/planted/metadata-exchange.toml),
see [above](#planted-bugs). The promises that the list names are false for the bug, and not only without a proof.

## Which metadata is saved

A peer has sent the metadata of a torrent, and it has the hash that was asked for. The crate decides from eight facts
about it whether the torrent is saved, and what becomes of the hash if it isn't. `Spec.lean` says when a torrent can be
saved and when we want it. It doesn't mention the order in which the code asks, or the names of its reasons.

`outcome` in `Promises.lean` is the check and then, if there is a reason against the torrent, what follows from it.

The crate also says whom to ask for the metadata and when to stop: its answer to each failure is the place of the next
peer, or that it is over. `lookupOf` in `Proof/Lookup.lean` is the loop around that. What the peers give is an input of
the theorems, and so is the number of turns for which there is time. So they hold for any number of peers, whatever each
of them does and however long it takes.

A lookup is a list of turns. First all peers have theirs, in their order. Then those whose address was busy get another
one, in the same order.

| Promise                                                                                                               | Theorems                                                 |
| --------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| 1. For any facts, nothing panics or overflows, and the hash ends as the specification says.                           | `every_metadata_ends_as_it_should`                       |
| 2. A torrent is saved if and only if it can be saved and we want it.                                                  | `saved_iff`                                              |
| 3. A hash is blocked only because we don't want its torrent, whatever the reason is and wherever it comes from.       | `blocked_iff`                                            |
| 4. Then the name has fewer than 8 bytes, or the files have fewer than 1,024, or a text is none that PostgreSQL takes. | `a_blocked_hash_breaks_one_of_the_three_rules`           |
| 5. Another peer is asked only if we have no metadata with this hash.                                                  | `asks_another_iff`                                       |
| 6. Every lookup ends, without a panic, and goes the one way that the specification allows.                            | `every_lookup_goes_as_it_should`, `a_lookup_has_one_way` |
| 7. No peer is asked twice, and none once the time is up. One whose address was busy has not been asked.               | `no_peer_is_asked_twice`                                 |
| 8. A peer gets a second turn only if it was busy in its first one, and nobody gets a third turn.                      | `no_peer_gets_a_third_turn`                              |
| 9. If nobody had the metadata, there were all turns for which there was time, and it is said what was in the way.     | `without_metadata_all_have_had_their_turns`              |
| 10. A torrent that keeps the rules is saved if a peer has it in a turn for which there is time.                       | `what_one_peer_has_is_saved`                             |
| 11. So is one that only a busy peer has, in its second turn, if there is time for two turns of each peer.             | `what_a_busy_peer_has_is_saved`                          |
| 12. A lookup blocks a hash only if a peer has sent its metadata, and only for that.                                   | `a_lookup_blocks_only_for_the_metadata`                  |

2, 10 and 11 are there so that code that refuses everything, or gives up early, would not pass. `Spec.lean` also shows
that the specification itself gives each torrent exactly one end, and that some torrent of each version is saved.

**Left out of the translation:** the derived `Debug`.

**Bounds and assumptions:**

- **That the facts are true of the metadata** is not proven here: its version, the length of the name, whether all names
  are UTF-8 without a zero byte, the size of all files and their number.
- **What the crawler does with the answer** is not in the crate: that it saves, asks the next peer or writes the block.
- **The loop is written by hand** in Lean, with one answer of each peer for each of its turns. In Rust it is in the
  crawler, with the network in it. When the time is up, and that a lookup breaks off when the crawler stops, belongs
  there.
- 10 and 11 take for granted that all who have the hash have the same metadata.
- **That these are the right rules** is no question for a proof. The three that block a hash are those of the Go app.

The planted bugs are those of [`metadata-rules.toml`](../docs/dev/rust-rewrite/spec/planted/metadata-rules.toml), see
[above](#planted-bugs). The promises that the list names are false for the bug here too.

## What follows from an answer

The crawler asks who has a torrent (get-peers) or how many have it (scrape).
`bitmagnet-node-answers` takes the question and one outcome, including a refusal to send or a stop.
`Spec.lean` lists the planned table response to the node, the recursive nodes to offer and one outcome
for the hash. It specifies that order independently of the Rust code. The hash and node ID have distinct
type parameters. The crawler wraps the responding ID in `Respondent` on entry to these decisions.

`Promises.lean` reads the results of `learns` and the stage decision as a single plan.
The theorems quantify over the question and outcome.

| Promise                                                                                                    | Theorem                                                   |
| ---------------------------------------------------------------------------------------------------------- | --------------------------------------------------------- |
| 1. The decisions return the specified plan without a panic.                                                | `get_peers_does_exactly_this`, `scrape_does_exactly_this` |
| 2. It is about the hash and the node of the question.                                                      | `it_is_about_what_was_asked`                              |
| 3. The hash ends once: it goes on, leaves for a reason, or is given up because of a stop. That comes last. | `a_hash_ends_once_and_last`                               |
| 4. The plan offers exactly the named nodes, in order and with duplicates.                                  | `each_named_node_goes_back`                               |
| 5. A hash goes on only with an answer, and with what the answer said. Get-peers needs a peer.              | `only_an_answer_goes_on`                                  |
| 6. A node counts as silent exactly if it was asked and didn't answer.                                      | `only_silence_is_held_against_a_node`                     |

In `bitmagnet-dht-crawler`, `node_query.rs` uses `learns` on the same reply it passes on for
`get_peers.rs` or `scrape.rs` to decide. A successful get-peers result carries peer values.
Scrape carries the two bloom filters and a count of the ignored values. It cannot pass on their addresses.

The caller still has to supply the right question, translate replies and carry out the plan. For example,
it records a find before waiting for room to return nodes, and submits `PutHash` only after that wait
on the get-peers path. These effects, queue delivery, cancellation during a wait and the limits on fan-out
are outside these proofs. The recursive send uses one deadline for the whole answer. Quiescence also needs
a finite supply of new work, the clock to advance and the tasks to run or be dropped.

The planted bugs are those of [`node-answers.toml`](../docs/dev/rust-rewrite/spec/planted/node-answers.toml), see
[above](#planted-bugs).

## The routing tree

`Spec.lean` has a finite set of IDs with a value for each, the rule that says which ID may join it, and the order
of `closest`. It knows of no tree. `every_history` ties the crate to it: after `RoutingTree::new` with any origin
and capacity, with or without splitting, and any calls of `put`, `get_mut` and `drop`, no call has panicked or
overflowed, each has answered like the set, and the tree stands for that set (`Stands`). The code has 20 bytes for
an ID and the specification a number of 160 bits: `each_id_has_its_bytes` says that these are the same. The other
theorems are about each tree that stands for a set:

| Promise                                             | Theorems                                                                        |
| --------------------------------------------------- | ------------------------------------------------------------------------------- |
| 1. It is a set.                                     | `contains_is_membership`, `put_adds_or_changes_nothing`, `drop_removes_exactly` |
| 2. Each member has its own value.                   | `get_is_the_value`, `get_mut_changes_one_value`, and those of 1                 |
| 3. The cached counts are true.                      | `count_is_true`, `branch_counts_are_true`, `bucket_counts_are_true`             |
| 4. Nothing panics, and a leaf is at most 160 deep.  | `every_history`, `at_most_160_levels`, and `⦃ ⦄` in each of the others          |
| 5. `closest` is right, and `all` leaves nobody out. | `closest_is_distinct_members`, `closest_is_the_first`, `all_is_every_member`    |
| 6. The rule of admission is the written one.        | `admission_rule`, `origin_never_gets_in`, `gets_in_while_there_is_room`         |

**Left out of the translation:** the derived `Debug` of the crate's types. The one of a type that contains itself
does not compile in Lean. No function that is translated calls it: Aeneas refuses to translate a call of
something that is missing.

**Bounds and assumptions:**

- At most `usize::MAX` calls after `new`. With more, a count could overflow, on paper.
- `bitmagnet-dht` wraps the crate and converts its own type for an ID. That is not translated. Tests with the
  recorded answers of Go go through it.

### Planted bugs in the routing tree

These are the bugs of [`routing-tree.toml`](../docs/dev/rust-rewrite/spec/planted/routing-tree.toml), see
[above](#planted-bugs). Their test is `tests/specification.rs` of the crate: random histories against `Spec.lean`,
written out in Rust. The last column has the first wrong answer.

| Bug in the Rust code                                             | Proof that stops, at the changed step | Promises without a proof                     | First wrong answer         |
| ---------------------------------------------------------------- | ------------------------------------- | -------------------------------------------- | -------------------------- |
| A drop leaves the cached count of a branch as it was             | `remove_spec`                         | drop                                         | the count is wrong         |
| A branch whose last member is in the second child stays a branch | `remove_spec`                         | drop                                         | a member is not found      |
| A drop leaves the count of the bucket as it was                  | `drop_spec`                           | drop                                         | an ID with room is refused |
| `put` doesn't look whether the ID is a member                    | `put_spec`                            | put                                          | a panic                    |
| The origin is not refused, and goes into the last bucket         | `put_spec`                            | put                                          | the origin gets in         |
| A bucket takes one more than its capacity                        | `put_spec`                            | put                                          | the rule of admission      |
| A refused ID still raises the count of its bucket                | `put_spec`                            | put                                          | an ID with room is refused |
| `put` refuses every ID that is not a member                      | `put_spec`                            | put                                          | an ID with room is refused |
| A leaf counts by its distance, and not by the rule of Go         | `leaf_closer_spec`                    | put                                          | the rule of admission      |
| The comparison with a leaf starts one bit too late               | `closer_spec`                         | put                                          | the rule of admission      |
| `contains` stays one level behind after the first branch         | `contains_spec`                       | put, `contains_is_membership`                | a member is not found      |
| `closest` asks the second child for the whole limit              | `closest_spec`                        | `closest`                                    | more than the limit        |
| `closest` starts with the branch away from the target            | `closest_spec`                        | `closest`                                    | not the first ones         |
| `get` gives the value of whatever leaf it ends at                | `get_spec`                            | `get_is_the_value`                           | the value of another ID    |
| `closest` gives the distance to the origin in place of the ID    | `closest_spec`                        | `closest`                                    | an ID that is no member    |
| `get_mut` gives the value of whatever leaf it ends at            | `get_mut_spec`                        | `every_history`, `get_mut_changes_one_value` | the value of another ID    |
| The count of a branch is that of its second child, twice         | `count_spec`                          | put, drop, `count_is_true`                   | the count is wrong         |

- **put** stands for `every_history`, `put_adds_or_changes_nothing`, `admission_rule`, `origin_never_gets_in` and
  `gets_in_while_there_is_room`. All five rest on one lemma, `put_spec`, and fall together. Only the histories
  say which of them is false.
- **drop** stands for `every_history` and `drop_removes_exactly`. `count_is_true` keeps its proof even if a drop
  leaves a wrong count: it speaks of a tree that stands for a set, and after such a drop nothing says any more
  that the tree does.
- **`closest`** stands for `closest_is_distinct_members` and `closest_is_the_first`, and for
  `all_is_every_member` where the answer names a wrong ID.
- **No bug takes the proof of `branch_counts_are_true`, `bucket_counts_are_true` or `at_most_160_levels`.** They say
  what is part of the definition of a tree that stands for a set. What shows that the code keeps to it is
  `every_history`, which falls with each planted bug that leaves a wrong count.
- **No bug can take the proof of `each_id_has_its_bytes`.** It is about the specification alone.

Two mistakes in `Spec.lean`, with the right code, stop `put_spec` too: a bucket that never has room, and one with
room for one more than its capacity. CI doesn't run these two.

## The IDs of the open queries

A query to another node of the DHT gets an ID of two bytes, and the answer brings it back. All that is known of an
answer is that ID and where it comes from. `QueryIds` in the crate has a slot for each ID, and nothing else.

`Spec.lean` has every query that ever got an ID by itself: its ID, the node that was asked, the way to whoever waits,
whether its answer has come, and until when its ID rests after its end. It says which replies to a call are right.
`every_history` ties the two together: new IDs from 0 to any `last`, and any calls after that. None panics or
overflows, and each gets a right reply. From that follow the others:

| Promise                                                                                      | Theorems                                                                          |
| -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| 1. Two open queries never have the same ID, and an ID that rests is not given out.           | `no_two_open_queries_share_an_id`, `an_id_is_given_out_again_only_after_its_rest` |
| 2. The first answer of the node that was asked reaches its own query. No other answer does.  | `the_first_answer_reaches_its_own_query`, `no_query_is_answered_twice`            |
| 3. A query is refused only if each ID is open or rests. So the search ends, and misses none. | `a_query_is_refused_only_if_each_id_is_taken`                                     |
| 4. After a query has ended, its ID is taken for as long as it rests, and free after that.    | `an_id_is_free_after_its_rest`                                                    |
| 5. What the crate says about its slots is true.                                              | `is_open_is_true`, `count_open_is_true`, `each_open_query_has_its_ticket`         |

**Bounds and assumptions:**

- `last` is any number of two bytes. The program has all 65,536 IDs.
- Comparing two nodes says whether they are the same one (`Lawful`). In the program a node is a `SocketAddr`, after
  `normalize_socket_addr`, and the comparison is that of the standard library.
- For the second theorem of 1: `now` never goes back from one call to the next (`Clock`). The registry reads it from a
  clock that doesn't, while it holds the lock around the call.
- A ticket goes back to where it is from, and is not copied. Rust sees to the second: a `Ticket` can't be cloned or
  made elsewhere, and `end` takes it.
- How long an ID rests is up to the registry, and how long an answer takes is up to the network. An answer that comes
  after the rest can still meet the next query with that ID, if that asks the same node.
- The lock, the channels and the timeout around all this are not translated. `dht_transactions.spock` drives them.

## The tries of a batch

`SavesInParts::save` in `bitmagnet-db` has the database save a batch, in parts if it must. `Trying` in
`bitmagnet-save-tries` tells it after each try what follows: the same part again, half of it, or the end. `Spec.lean`
has each item by itself, and for each part all tries that its items went through. The code has only the number of items
of each part, whether it may be saved, and two counts. `it_follows_the_rule` ties them together, for a batch of any
size below 2<sup>64</sup> and any tries.

| Promise                                                                                                   | Theorems                                                         |
| --------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| 1. Each item has ended once, or is in a part that will be tried.                                          | `each_item_is_there_once`                                        |
| 2. An item that a try has saved ends as saved or as unknown, never as given up.                           | `what_it_says_is_true`, `what_it_says_agrees_with_the_answers`   |
| 3. An item that is not saved was tried alone, and was refused, or the database could save something else. | `who_is_not_saved_was_tried_alone`                               |
| 4. So one bad item costs no other, also after a lost reply, if saving twice makes no difference.          | `one_refused_item_costs_no_other`, `a_lost_reply_costs_no_other` |
| 5. If it does make a difference, no item is saved twice.                                                  | `nothing_is_saved_twice`, `it_is_not_tried_again`                |
| 6. After at most 3 × (2 _n_ − 1) tries that count, a batch of _n_ items has ended.                        | `it_ends`                                                        |
| 7. An item that no try has saved, or may have, is given up in the end.                                    | `what_no_try_saves_is_given_up`                                  |
| 8. No call panics, and each try is made and answered once.                                                | `nothing_panics`, `the_log_has_every_try`                        |
| 9. Some pending item had a lost reply exactly when the caller’s pending width is nonzero.                 | `a_pending_item_was_in_an_unheard_try`                           |
| 10. A position is eligible exactly when its own part succeeded and the reply did not omit it.             | `only_confirmed_items`                                           |
| 11. One initial part plus the number of splits equals the number of finished and waiting parts.           | `the_parts_balance`                                              |
| 12. With distinct inputs, a waiting item is in the prefix exactly if a try with it came back unknown.     | `the_pending_prefix_is_exact`                                    |
| 13. The live retry stack gives one flag per waiting item, true exactly within the pending prefix.         | `the_retry_stack_marks_each_position`                            |
| 14. While waiting for an availability answer, the retry flags already include the last reply.             | `while_checking_availability`                                    |
| 15. With distinct keys, a key is confirmed exactly when its own part succeeds without omitting it.        | `the_keys_each_reply_confirms`                                   |

The width in 9 is a count at the front of the unfinished items. A lost reply can extend it. Ending a
part removes its items from the count. The proof compares this arithmetic in Lean with the log and
ended items of the translated decisions, for distinct inputs. The arithmetic in the crawler is checked
separately by Kani. This says nothing about whether an unanswered attempt committed.

Promise 10 labels items by their positions in the input, so equal values can have distinct positions.
After any number of replies, the positions eligible for further work occur in input order, at most
once per distinct position. Erasing the distinction between confirmed and omitted items recovers
the part outcomes in `Writing.lean`. The remaining positions agree with the current and deferred
parts. This holds for both choices about retrying a part after a lost reply.

Promise 10 takes the omitted positions as given. Promise 15 derives them from the keys on
each reply. When the batch keys are distinct, remove the keys named by a successful reply
one at a time from its part. The remaining keys are eligible, observed in input order.
Subtract their count from the number of keys submitted in that part to count the omitted
positions. Repeated names and keys outside that part cost no extra positions. This assumes
faithful keys, set operations and replies. The proofs do not establish which rows committed
or which scrapes run.

Promise 11 counts decisions returned by the translated code. A retry leaves the count unchanged.
A split replaces one part with two. A final answer removes one part. The parts still waiting agree
in order with the specification, including after a split and before the next write. A single write
can have several parts waiting behind it. The number of parts counts neither items nor calls.

Promise 12 identifies each position in the prefix from promise 9 by its item. Suppose a batch of five
distinct items splits into two and three. If only the first two have an unknown outcome, only those
two are in doubt. If an earlier attempt with all five also returned unknown, all five remain in doubt
until a part ends. An unknown outcome leaves open whether the transaction committed.

Promise 13 reads the current part and the used array entries in the translated Rust state. The last
entry in use comes next. It checks each part's length and flag even for an empty batch. Repeating each
flag once per item gives the same prefix even when values repeat. For instance, if two equal items
split and the first has an unknown outcome, the first can be in doubt while the second is clear.
The caller model supplies the width, the items and the log.

Promise 14 stops one step earlier. The writer has replied, and the worker is asking whether the
database can save something else. All parts stay in place. Each waiting position keeps its previous
flag or gains one if it belonged to the current part and the outcome was unknown. Equal items can
have different flags. With distinct inputs the log also identifies the tries that put an item in
doubt. This proof assumes the worker records the reply before starting the availability check.

**Bounds and assumptions:**

- **The writer reports the outcome of the whole part.** Promises 2 and 5 assume `Honest` in `Promises.lean`.
  A "saved" answer means the operation took effect. If it did, the answer is "saved" or "unknown".
  Here "saved" applies to every item in a successful part. The crawler separately records blocked torrents
  and sources without a torrent as left out. A successful part can therefore write no rows. The caller needs
  the writer's list of omissions to tell which items were saved. The proof covers the loop. The database
  tests check the omissions and the error classification in `save_error.rs`.
- **The loop around it is written by hand**, in `Writing.lean`, whose head says what is assumed of the real one. The
  tests of `save_in_parts.rs` run that one.
- **A database that is busy, or can't save anything, for ever holds the batch for ever.** Such tries don't count in
  promise 6. That is on purpose: giving up would lose every batch until somebody looks.
- Both writers of the crawler use this loop. What their database does with a batch is not proven, see `crawler-save` in
  the matrix.

## Which finds of a batch are saved

`Batch::find` in `bitmagnet-save-plan` gets one find after the other and says what becomes of it. It has the names so
far, and each hash of version 2 with its name. `Spec.lean` looks at all finds before instead. `chunk` says which rows go
into the next statement.

| Promise                                                                                        | Theorems                                           |
| ---------------------------------------------------------------------------------------------- | -------------------------------------------------- |
| 1. Each find gets one verdict, which is that of the rule.                                      | `each_find_has_one_verdict`, `it_follows_the_rule` |
| 2. No torrent is saved twice, neither under one name nor under two.                            | `no_torrent_is_saved_twice`                        |
| 3. What is saved has the metadata of its name, and the database has it under no other name.    | `what_is_saved_is_right`                           |
| 4. If all metadata is right, no find is lost: it is saved, or something that stands for it is. | `nothing_is_lost`                                  |
| 5. Each row is in one chunk, in its place, and no chunk is empty or larger than the limit.     | `each_row_is_in_one_chunk`                         |
| 6. The chunks keep the chosen names in order with the payload of each selected occurrence.     | `selected_rows_keep_their_payloads`                |
| 7. A misplaced row rejects the reply. Otherwise each full hash gets its least returned name.   | `a_lookup_is_whole_and_keeps_the_least_names`      |

**Bounds and assumptions:**

- **The caller loops are written by hand** in `Batch.lean`. They follow `persist_torrent.rs`, `chunks.rs`,
  `persist_source.rs` and `persist_torrent_worker.rs`.
- `Lookup` asks about distinct full hashes. Each row has a position, supplied by the caller. A missing position,
  an index out of bounds or a different full hash there costs the whole reply. For a complete reply, the least
  name in byte order counts for each hash that has one. The proof covers one reply. The worker tests cover search,
  retries and which earlier replies are kept.
- **What the database has under another name is only as true as the question before.** Someone else can save the
  same torrent under its other name between that question and the save. The database has no rule against it, see
  `torrent-two-names` in the matrix.
- The first 20 bytes of two hashes of version 2 can be the same. Then both have the same name, and the one that came
  first is saved.
- "Metadata of its name" compares hashes. That the hash was computed from the metadata is `crawler-metadata`.
- `selected_rows_keep_their_payloads` composes the find and chunk decisions for a whole batch. A payload can
  distinguish different occurrences of the same find. The caller must pass each chosen occurrence in order.
  The theorem covers the plan before any exclusions by the writer. Making file and piece rows, binding
  them to names, encoding job payloads and committing them need separate checks.
- For scrapes, `keeps_the_first_scrape` uses the translated `Names::is_new`. For each 20-byte name, the selected
  observations are exactly the first matching input, if any, with its payload. The caller must pass each observation
  in order and keep both counts from the same one. Bloom filter estimates, conversion to SQL integers, binding
  the arrays and writing the rows need their own checks. See `save_pg::sources` for the PostgreSQL comparison.

The planted bugs are those of [`save-plan.toml`](../docs/dev/rust-rewrite/spec/planted/save-plan.toml), see
[above](#planted-bugs).

## The books of a crawler stage

`Spec.lean` has each item that a stage took and each result that it found there by itself, with one fate at a
time: in the batch that fills up, at work in a certain batch, worked, given up, dropped, and so on. The code has
only numbers. `every_history` ties them together: after `Ledger::with_limit` with any limit, any size of a batch and
any calls, no call has panicked or overflowed, each has answered like the specification, and each of the 30 numbers is
how many items, results or places have that fate, or how many items left for which reason. The other theorems are
about books that are those of such a stage (`Shows`):

| Promise                                                          | Theorems                                                                 |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------ |
| 1. No item and no result is lost or counted twice.               | `no_item_is_lost`, `no_result_is_lost`                                   |
| 1. What was worked on went on, or left for one reason.           | `each_item_has_one_reason`, `each_reason_is_true`                        |
| 1. A panic or drop counts the rest if no effect is in doubt.     | `an_interrupted_remainder`                                               |
| 1. A pending action counts as abandoned except on panic.         | `an_outstanding_action`                                                  |
| 1. Each stage keeps its counts of how items ended.               | `items_between_readings`                                                 |
| 2. Each place does one thing at a time, so the limit holds.      | `each_place_does_one_thing`, `no_work_is_lost`                           |
| 2. A batch starts if it is ready and there is room.              | `starts_while_there_is_room`, `next_is_true`                             |
| 2. A batch can say how many of its items are not done yet.       | `items_is_what_is_left`                                                  |
| 3. After the end nothing starts, and in the end nothing is left. | `nothing_starts_after_the_end`, `nothing_is_left`, `every_place_is_free` |

**Left out of the translation:** the derived `Debug`, and `Ledger::new`. It is one line, which gives the number in
its `NonZeroU64` to `with_limit`: the translator does not know that type. Nothing is proven about that line. The
driver of `stage_ledger.spock` goes through `new`, with the limits 1 and 2. `crates.txt` names it, and
`complete.py` fails if any other function is missing.

**Bounds and assumptions:**

- `every_history` covers at most `u64::MAX` calls after `new`. The loop theorems below need fewer than `u64::MAX`
  calls. To leave room for a path to the end after `n` calls, `there_is_a_way_to_the_end` assumes
  `6 * n + 2 <= u64::MAX`.
- `an_outstanding_action` applies when the entry still marks a side effect as possible. A panic
  counts the remaining items as failed and leaves the abandoned action count unchanged. Every
  other ending counts them as unsure and adds one abandoned action even when no items remain.
  All endings drop the waiting results and preserve earlier reasons. The marker may outlast the
  call. These counts do not say whether a write committed.
- `items_between_readings` reads each stage after a prefix of calls and again after more calls, at most
  `u64::MAX` calls in all per stage. Earlier unfinished items plus new arrivals equal later unfinished
  items plus new ends. A take refused after close counts as both an arrival and an end. The equation
  holds for each stage and for the sum over the readings. The same hash can visit several stages.
- An entry goes back to the ledger that made it, and is not copied. Rust sees to the second: an `Entry` can't be
  cloned or made elsewhere, and `end` takes it. In the crawler nobody outside `stage/books.rs` can
  reach either of them, and there `Held` keeps the two together.
- The code that calls the ledger is not translated. For the loop of a stage, the next section says what the theorems
  assume of it.

### The loop of a stage

A stage has one loop. It asks `turn` for `next` and the deadline guard together. The task of each batch can call the
books between turns. `Office.Goes` in `Loop.lean` describes these histories. The theorems hold for every such history,
for any positive limit and size of a batch:

| Promise                                                                                                                      | Theorem                              |
| ---------------------------------------------------------------------------------------------------------------------------- | ------------------------------------ |
| 4. `next` always has an answer, and the books agree to the call that belongs to it.                                          | `nothing_panics`                     |
| 5. Until the stage ends, the loop can go on at once, or it waits for something that is still to come.                        | `it_is_never_stuck`                  |
| 5. While it waits, it hears of all that can happen. It takes items exactly while a place is free, or after its end.          | `it_waits_for_all_that_can_happen`   |
| 5. On each wait the deadline is enabled until first heard. No history admits a second notification.                          | `it_hears_its_deadline_at_most_once` |
| 5. There is a way to the end from everywhere, without a new item.                                                            | `there_is_a_way_to_the_end`          |
| 6. For `n` items it needs at most `4 n + 3` turns, whatever the tasks do.                                                    | `it_ends`                            |
| 6. After the loop hears of a timeout or panic, no batch starts. It allows at most one turn per task and queued item, plus 3. | `it_stops_soon`                      |
| 7. At the end no batch is at work, all places are free, and each item and each result is in one counter.                     | `nothing_is_left_at_the_end`         |
| 7. It says truly whether it is done, its time was up or a task has panicked.                                                 | `it_says_how_it_ended`               |
| 8. No batch has more items than it may have.                                                                                 | `no_batch_is_too_large`              |
| 8. At every prefix, the books account for every take. Items filling a batch and items at work fit in the available capacity. | `unfinished_items_fit`               |

For the second bound in 8, take any prefix with fewer than `U64.max` calls. Add the items
filling a batch to those at work. Together they occupy at most the number of places times
the batch size, even if this product would not fit in a machine word. Add all six exit
counts, including items taken from the queue after close, and the sum equals the number
of takes. The wait mask matters. A partial batch can grow only while a place is free.

This bound excludes items waiting in the input queue, results, and bytes of storage. It
counts visits to one stage. Equal totals alone cannot identify the items that move between stages.

So a stage only stands still if a batch never ends, or if somebody who can send neither sends nor goes. No theorem
says how long a batch takes.

**What this assumes of the loop**, which is `run` in `stage.rs` of `bitmagnet-dht-crawler`. It is not translated, and
`crawler_stages.spock` drives it:

- It makes the call that belongs to the answer, and no other. While it waits, it makes the call for what has happened.
- It hears that a task has ended only after the batch of that task has gone back to `end`. If a task panics or is
  aborted, that happens when its future is dropped, and Tokio has to drop it before `join_next` answers. No proof shows
  that. A test on several threads checks it, with futures that take a while to go away.
- It polls its deadline only on a wait with the guard set and reports it when ready.

What watches over each of the three stands under `stage-loop` in [the matrix](../docs/dev/rust-rewrite/assurance.md#stage-loop).

A loop that is dropped before its end closes the books and counts what is still in the queue. That is no history of a
loop which does what `next` says, so only the promises 1 to 3 are about it.

Each [planted bug](../docs/dev/rust-rewrite/spec/planted/stage-ledger.toml) has both a proof and a driver that
must catch it. In particular, `real_ledger_ends_with_hashes` catches a dropped batch whose items go uncounted and a
side effect whose outcome the books claim to know after it was dropped.

## The places of the crawler's stages

The crawler asks nodes for hashes, looks up peers, and fetches metadata. Each of these stages has a fixed number of
places, and a piece of work holds one until it is done. How many should each have? `places` in the crate answers
that for any number of stages, from three numbers for each: what a place costs, in bytes or whatever the budget is in,
for how long one saved torrent holds places there (`held`), and the most places that it can use, if a rate limit sets
one (`most`). `held` is the average time of a piece of work, times the number of pieces that a saved torrent takes. Only
the product matters.

`Spec.lean` knows no rates. A run is a list of pieces of work for each stage, each with its first tick and its
length, and there are never more of them at work than the stage has places. The bounds below follow from counting them.
Promises 3 to 6 are about the translated code. The others are about any places, whoever chose them.

| Promise                                                                                                                                                                          | Theorems                                                                                                                            |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| 1. No run saves more than its tightest stage lets through, `places / held`. And that much can be reached.                                                                        | `no_run_saves_more_than_a_stage_lets_through`, `what_the_places_let_through_is_reached`                                             |
| 2. No split saves more than the budget allows. Places in proportion to `held` get there.                                                                                         | `no_split_saves_more_than_the_budget_allows`, `places_in_proportion_are_the_best`                                                   |
| 3. `places` stays within the budget, gives each stage a place, and none more than its limit. There is an answer exactly if one is possible.                                      | `the_places_stay_within_the_budget`, `places_has_an_answer_iff_there_is_one`                                                        |
| 4. **Its split is the best in whole places.** No other one that there is to choose is faster, and none that is as fast costs less.                                               | `no_split_within_the_budget_is_faster`, `none_as_fast_costs_less`                                                                   |
| 5. A larger budget is never worse, and whole numbers cost no more than one place in each stage.                                                                                  | `a_larger_budget_is_never_worse`, `the_places_save_what_the_budget_allows`                                                          |
| 6. With rate limits, the best rate is the lower one of the best rate without them and of what each limit lets through.                                                           | `a_rate_limit_caps_the_best_rate`                                                                                                   |
| 7. A rate limit is as good as a number of places: `starts` in each period, times the periods that a piece of work takes.                                                         | `a_rate_limit_is_a_number_of_places`                                                                                                |
| 8. More places for a stage change nothing, exactly if another one is at least as tight. For the only tightest stage they help in full up to the second tightest, and no further. | `more_places_change_nothing_iff_another_is_as_tight`, `more_places_for_the_tightest_help`, `more_places_help_only_up_to_the_second` |

That a call of `places` ends, without a panic and without an overflow, is part of each theorem about it, for every
budget up to 2<sup>64</sup> − 1 and all numbers of 32 bits.

**How it finds the split.** A split is as fast as its tightest stage, and that one has a whole number of places. So the
best rate is `n / held` for some stage and some whole `n`. For each stage, `places` halves the range of `n` until it has
the last one whose rate fits into the budget, and then takes the fastest of these rates. `needs_is_best` in
`Proof/Best.lean` says that this is enough. Rates are compared as fractions, so nothing is rounded on the way.

**Rounding down is not enough.** With a budget of 3, places that cost 1 and 2, and `held` 4 and 1, the second stage
would get no place. An earlier version gave each stage one place first, and divided the rest in proportion, rounded
down. For 7 places and `held` 1 : 2 : 4 that made 1, 2 and 3. The best is 1, 2 and 4.

**What this doesn't say:**

- **That the network behaves so.** `held` is measured, and an average. Whoever asks more nodes finds more hashes that
  are known already, so one saved torrent may cost more at a higher rate. The theorems are about the averages of the
  same run. With numbers from an earlier one, the answer is an estimate.
- **How to measure `held`.** Only time that would be the same with more places counts, such as a round trip. Time
  that grows with the places, such as the wait for room in the next stage (`stage.rs`), doesn't. If it counted, a stage
  would get about as many places as it had when somebody measured.
- **How many places are taken although nothing is being done with them.** Whoever calls `places` takes their cost off the
  budget first and adds them to the answer, so the theorems are about the others. Their number depends on the answer
  too, and no theorem says how.
- **That the budget is a limit**, unless `cost` is the most that a place can take, and not the average.
- **Anything about bandwidth or the database.** Promise 7 needs the longest time that a piece of work takes. With an
  average, `most` is an estimate as well.
- **That the crawler reaches it.** The run that does so has steady work of equal length, and nothing goes wrong.

**In the crawler**, `stage_places.rs` divides `DHT_CRAWLER_PLACES`. Each place costs 1 there, no stage has a `most`, and
`held` is `2,784 : 236 : 1,569` slot-seconds per saved torrent, measured as steady-state
`work_seconds / torrents_persisted` over a 12.1-hour run (`25,109` persisted torrents, excluding hand-on and held-back
wait time). Without a budget, `without_budget` retains Go's `1 : 2 : 4` proportions for scaling-factor parity. Numbers
for single stages are possible only without a budget.

## Torrents that are still what was read

A torrent is classified from rows that were read earlier. The transaction that saves or deletes it locks what it can,
reads the versions of the rows again, and asks the crate which torrents it may write. If one has changed, it gives all
its locks back and asks again for the others, so that nobody waits for a torrent that is left alone.

`Spec.lean` says when a torrent is unchanged, changed or gone (`verdict`), and what follows for the locks (`after`). The
code does exactly that, for any number of torrents, in every state that a transaction can come to, and whatever is
locked and read (`every_round`, `it_asks_for_those_that_are_left`).

| Promise                                                                                                                                                                            | Theorems                                            |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------- |
| 1. A torrent that may be written was read with the version that it has now. Its own row and those of its contents are locked with that version, and its hint too if it is deleted. | `only_what_was_read_is_written`                     |
| 2. In the end each torrent has one answer: it is held, it had changed, or it is gone. If nothing is left to ask for, nothing is held.                                              | `nothing_is_lost`, `nothing_is_lost_without_a_lock` |
| 3. Each round is about fewer torrents, so there are at most as many as torrents, whatever others do.                                                                               | `fewer_each_time`                                   |
| 4. It doesn't refuse too much. If nobody has touched the torrents, all of them are held at once.                                                                                   | `what_is_fine_goes_through`                         |

**What this doesn't say:**

- **That what the transaction says is true.** It names the rows that it has locked and the versions that it read.
  Whether a locked row stays as it is, and what PostgreSQL shows to whom, is up to the statements. For a definition of
  those, [`bitmagnet-lean`](../bitmagnet-lean) proves that a torrent which is held stays as it was read, and a test
  compares that definition with the statements on PostgreSQL.
- **That a version is another one after each write.** It is made of transaction numbers, and they come back after 2^32
  transactions.
- **That anything is written or committed.**
- **How long it takes.** Each torrent is looked up in the lists, one entry after the other.

## The effects kernel

`bitmagnet-effects-core` is the pure, `no_std`-compatible effect kernel beneath `bitmagnet-effects` (`EffectRuntime`)
and `bitmagnet-queue` (`batch_effects`). It owns capability masks (`CapMask`), resource budgets (`EffectBudget`),
lifecycle phases (`Running -> Draining(reason) -> Stopped(reason)`), active effect tracking, retry authority
revalidation, and exact conservation accounting (`EffectLedger`).

`Spec.lean` defines an independent abstract transition system (`AbsKernel`, `AbsOp`, `AbsDecision`, `Spec.init`,
`Spec.step`, `Spec.run`) over unbounded `Nat` counters and bit-predicate capability masks (`Nat -> Bool`), together
with `Spec.Invariant`. `Promises.lean` proves L5 properties directly over the Aeneas-translated Rust code, and
`Refinement.lean` proves L6 forward-simulation and trace-refinement theorems for arbitrary finite operation histories.

| Promise                                                                                                                                                                                | Theorems                                                                                                     |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| 1. `EffectKernel::new` starts `Running`, empty, with exact granted capabilities and zeroed ledger.                                                                                     | `new_initializes_running_and_empty`                                                                          |
| 2. `attenuate_caps` narrows capabilities monotonically (`granted' <= granted & allowed`) and never escalates.                                                                          | `attenuate_caps_monotonic`                                                                                   |
| 3. `submit` preserves exact conservation (`submitted = in_flight + succeeded + failed + cancelled + denied + uncertain`) without panic/overflow.                                       | `submit_preserves_conservation`                                                                              |
| 4. `submit` dispatches only when `granted.contains(spec.required_cap)`, enforces phase fences (`Draining`/`Stopped`), and enforces budget limits.                                      | `submit_requires_capability`, `submit_enforces_phase_fence`, `submit_enforces_budget_bounds`                 |
| 5. `settle` preserves conservation and permit/dispatch bounds, revalidates retry authority (`Running`, retryable, ceiling, cap, budget), and never turns `Uncertain` into `Succeeded`. | `settle_preserves_conservation_and_bounds`, `retry_revalidates_authority`, `settle_uncertain_never_succeeds` |
| 6. `begin_drain` latches the first stop reason; `abort_in_flight` releases all active effects/permits and charges them as `uncertain` and `abandoned`.                                 | `begin_drain_first_reason_wins`, `abort_in_flight_marks_all_uncertain`                                       |
| 7. `finish` returns `Clean` if and only if stopped by `ExternalStop` with zero active, permits, abandoned, uncertain, and failed effects.                                              | `clean_exit_sound`                                                                                           |
| 8. Non-vacuity: a valid submission settles cleanly to `ExitVerdict::Clean`.                                                                                                            | `some_effect_completes_cleanly`                                                                              |
| 9. (L6 refinement) `new`, every single step, and every finite operation history refine `EffectsCore.Spec` with identical observable decisions.                                         | `effects_init_refines_spec`, `effects_step_refines_spec`, `effects_every_history_refines_spec`               |

**Left out of the translation:** derived `Debug`/`Clone`/`Copy`/`PartialEq`/`Eq` impls and the `#[cfg(kani)]`
`kani_proofs` module (checked separately by Kani).

**Bounds and assumptions:**

- **Word-width headroom (`HasRoom`):** history refinement assumes total submissions, dispatches, retries, and `next_id`
  stay below `u64::MAX`, and active permit sums fit in `u64` (enforced on admission by `fits_add` and `u64::MAX` guards).
- **Runtime wrapper (`bitmagnet-effects/src/runtime.rs`):** handler I/O, bracket execution, and `async` scheduling sit
  outside the pure kernel and are checked by Spock drivers (`effects_runtime.spock`), Everystate trace conformance,
  Ephyra randomized histories (`effects_ephyra`), and Semguard's `effects-chokepoint` rule.

**Planted bugs:** eight mutations in [`effects-core.toml`](../docs/dev/rust-rewrite/spec/planted/effects-core.toml),
each breaking both L5 (`Promises.lean`) and L6 (`Refinement.lean`) theorems under `proof_controls.py EffectsCore` as
well as real unit and Ephyra tests under `planted_bugs.py run effects-core`, plus six bounded symbolic controls in
[`kani_controls.py`](../docs/dev/rust-rewrite/spec/kani_controls.py).
