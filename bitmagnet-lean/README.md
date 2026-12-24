# Proofs about the Rust code

[Lean 4](https://lean-lang.org) proofs of the rules that the Rust port rests on
([#101](https://github.com/dashed/bitmagnet/issues/101)). Spock and Everystate check every case of a small
size, and these hold for every size.

A proof is about a definition in Lean, not about the Rust code. So each definition here also runs as a
program, and a test compares it with the real code, step by step. The proof says what the definition does,
and the test says that the code does the same on the inputs that it tried.

| Rule              | Definitions and theorems                                                 | Rust code                                                                    | Comparison                                                                                            |
| ----------------- | ------------------------------------------------------------------------ | ---------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| The batch planner | [`Bitmagnet/Queue/BatchPlanner.lean`](Bitmagnet/Queue/BatchPlanner.lean) | `bitmagnet-queue`: `batch.rs`, and parts of `batch_handler.rs`, `message.rs` | [`Conformance/BatchPlanner.lean`](Conformance/BatchPlanner.lean) beside `tests/lean_batch_planner.rs` |

## Running it

Lean 4.36.0, and nothing else: there is no Mathlib. Official Lean decides, and CI builds with it from
nothing. Another implementation is fine for quick work, but not in the same `.lake` folder.

```sh
docs/dev/rust-rewrite/spec/campaigns.py theorems   # lake build, then each theorem and its axioms against the list
cd bitmagnet-rs
BITMAGNET_LEAN_BATCH_PLANNER=$PWD/../bitmagnet-lean/.lake/build/bin/batch-planner \
  cargo test -p bitmagnet-queue --test lean_batch_planner -- --ignored
```

Every theorem that is not `private` is a promise and has a line in
[`campaigns.txt`](../docs/dev/rust-rewrite/spec/campaigns.txt) with the axioms that it rests on. CI fails if a
theorem has no line or a line has no theorem. It also fails, whatever the list says, on any axiom besides
`propext`, `Classical.choice` and `Quot.sound`, so on `sorry` and `native_decide`, and on a definition for which
the compiler is told to run other code. The list has the names, not the statements: a theorem that got weaker
under its old name shows only in the diff.

## The batch planner

| Lean                                                             | Rust                                                                             |
| ---------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| `Planner.new`, `selection`, `shouldQuery`, `addPage`, `finalize` | the methods of `BatchPlanner`                                                    |
| `BatchMessage`, `apisDisabled`                                   | `ProcessTorrentBatchParams`                                                      |
| `torrentsJob`, `batchJob`                                        | `process_torrent_job`, `process_torrent_batch_job`, and the fields of `QueueJob` |
| `Planner.fill`, `handle`                                         | the loop and the two checks in `handle_process_torrent_batch_payload_with_clock` |
| `Table.page`                                                     | `process_torrent_batch_select_page` of migration 31                              |
| `run`                                                            | the queue, which gives each batch job to the handler                             |

**Proven**, for every page size, chunk size and message, and for every answer of the database unless a line
says otherwise. _B_ is the page size, _C_ the chunk size, both above 0:

- A page is taken exactly if its hashes ascend from the cursor and it has at most _B_ of them. A refused one
  changes nothing.
- The torrents of a chunk stand in its jobs in ascending order, and so do those of a whole batch, across all
  chunks. So none is planned twice.
- The cursor never goes back, and the next chunk starts right after the last torrent of this one.
- A chunk has at most _C + B − 1_ torrents, and at least _C_ unless it is the last.
- Each job has the mode, workflow and flags of its batch, and the priority: 4 if the flag `apis_enabled` is the
  boolean `false`, else 10. The job for the next chunk has the same message but for the cursor.
- If each answer is a page of a table, a torrent that matches at every question, and is above the first cursor,
  is in exactly one job. In a batch from the beginning, that is each one whose hash is not all zeros. The other
  torrents may come, go or change between any two questions.
- If all that ever matches is among _N_ torrents, the batch ends without an error, after at most
  _N / C + 1_ chunks.
- If the table doesn't change, the jobs name exactly what matches above the first cursor.

**Not true**, each shown by a `known_limit_` theorem:

- A batch from the beginning leaves out a torrent whose hash is all zeros, because the cursor is exclusive and
  starts there.
- With a page size of 0 the planner would find nothing and say that it is done. With a chunk size of 0 it still
  reads one page. The handler refuses both sizes, and the constructor of the job never writes them.
- `finalize` before any page leaves a batch job with the same message, and `add_page` still takes a page after
  the last one. The handler does neither.

**Assumed, or left out:**

- **No torrent has a hash of zeros.** The importer refuses one, and the crawler checks the metadata of a torrent
  against its hash. A batch from the beginning would leave it out, see above.
- **The theorems are about planned jobs.** The handler skips a planned job if an equal one is waiting or
  running, so "in exactly one job" holds for the plan and not for the queue. Whether the torrent is then read
  again is a question for `batch_queue.spock`.
- **What a changing table means.** A torrent that starts or stops matching in the middle of a batch may be in a
  job or not, depending on where the cursor is. Only one that matches at every question is promised a job. One
  that is updated after `UpdatedBefore` stops matching, on purpose.
- **An error of the database.** Every question has an answer here. In the code an error ends the job before it
  inserts anything, and the queue runs it again.
- **The JSON of a job, and its fingerprint.** `fingerprint_backoff_parity.rs` and `batch_plan_parity.rs`
  compare them with Go.
- **`usize` has 64 bits.**

**The comparison** makes 10,000 sequences of calls with Ephyra: pages that must be taken and pages that must be
refused, calls after the last page and after the plan, sizes of 0 and near 2^64. After each call the result, the
selection, `should_query`, the cursor and the plan that `finalize` would make must be equal. Each kind of step
has to come up in one of a hundred sequences, or the test fails. 10,000 whole batches follow, over tables that
change between the questions.

It does not reach the saturation of `chunk_size`, which takes 2^64 torrents. And its loop around the planner is a
copy of the handler's, because the real one asks PostgreSQL. `drive-batch-worker.sh` drives the real handler.
