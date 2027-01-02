# Proofs about the Rust code

[Lean 4](https://lean-lang.org) proofs of the rules that the Rust port rests on
([#101](https://github.com/dashed/bitmagnet/issues/101)). Spock and Everystate check every case of a small
size, and these hold for every size.

A proof here is about a definition in Lean, not about the code. (For the crate `bitmagnet-batch-plan`,
[`bitmagnet-proofs`](../bitmagnet-proofs/README.md#the-batch-planner) proves that the code does what the definition
does.) So the definitions also run as programs, and a
test compares them with the real code. The proof says what the definition does, and the test says that the
code does the same on the inputs that it tried. Where nothing compares the two, it says so below.

| Rule                                     | Definitions and theorems                                                                                     | Code                                                                                                   | Comparison                                                                                                                    |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------- |
| The batch planner                        | [`BatchPlan.lean`](Bitmagnet/Queue/BatchPlan.lean), [`BatchPlanner.lean`](Bitmagnet/Queue/BatchPlanner.lean) | `bitmagnet-batch-plan`. In `bitmagnet-queue`: `batch.rs`, parts of `batch_handler.rs`, `message.rs`    | [`Conformance/BatchPlanner.lean`](Conformance/BatchPlanner.lean) beside `tests/lean_batch_planner.rs`                         |
| A job reads each change                  | [`Bitmagnet/Queue/EnsureJob.lean`](Bitmagnet/Queue/EnsureJob.lean)                                           | `ensure_process_torrent_jobs` of migration 45, and what `claim.rs` and Go's queue server do with a job | [`Conformance/EnsureJob.lean`](Conformance/EnsureJob.lean) beside `tests/lean_ensure_job.rs`, for a call that nobody disturbs |
| A changed plan gives way                 | [`ChangedVerdict.lean`](Bitmagnet/Queue/ChangedVerdict.lean)                                                 | Go’s processor and queue server and the Rust classification worker                                     | [`Conformance/ChangedVerdict.lean`](Conformance/ChangedVerdict.lean) beside `Conformance/changed.py`                          |
| Two jobs due together                    | [`Competing.lean`](Bitmagnet/Queue/Competing.lean)                                                           | the first Rust lock beside Go or alone in `job_parity::handoff::competition`                           | [`Conformance/Competing.lean`](Conformance/Competing.lean) on the recorded polls                                              |
| A torrent is written only as it was read | [`Bitmagnet/Blocking/Versions.lean`](Bitmagnet/Blocking/Versions.lean)                                       | `hold_unchanged` in `versions.rs` of `bitmagnet-blocking`, beside any other transactions               | [`Conformance/Versions.lean`](Conformance/Versions.lean) beside `versions/beside_lean.rs`, step by step                       |
| When the crawler asks for new counts     | [`Rescrape.lean`](Bitmagnet/Crawler/Rescrape.lean)                                                           | The crawler's command and `info_hash_triage.rs`                                                        | [`Conformance/Rescrape.lean`](Conformance/Rescrape.lean) beside `rescrape_histories.rs`                                       |
| Counting inputs across crawler stages    | [`Flow.lean`](Bitmagnet/Crawler/Flow.lean)                                                                   | Six stages in `bitmagnet-dht-crawler`                                                                  | [`Conformance/Flow.lean`](Conformance/Flow.lean) on the observations of `crawler_flow.rs`                                     |
| Paths through forward crawler queues     | [`Queues.lean`](Bitmagnet/Crawler/Queues.lean)                                                               | `QUEUES` and `Position::rank` in `bitmagnet-dht`                                                       | `stage::tests::forward_queue_histories_have_no_circle` in `bitmagnet-dht-crawler`                                             |
| One hash between changes to its filter   | [`SingleHit.lean`](Bitmagnet/Crawler/SingleHit.lean)                                                         | `DhtTriedInfoHashes::goes_on` for a hash that can rest                                                 | `a_stable_hit_can_outlast_the_rest` and Lean check the same nine reasons in `bitmagnet-dht/tests/fixtures/single_hit.txt`.    |

## Running it

Both local development and required CI use the pinned [slean](https://github.com/vjeux/slean) release for
Lean 4.36.0 declared in [`slean-toolchain.json`](slean-toolchain.json) (`vjeux/slean:v4.36.0-slean.1.31.0`),
with no Mathlib. There is no silent fallback to official Lean, ambient `PATH`, or `elan`. Keep builds from
other Lean implementations out of this `.lake` folder.

```sh
bitmagnet-lean/toolchain.py install                # downloads, verifies SHA-256, and checks the pinned slean
eval "$(bitmagnet-lean/toolchain.py print-env)"    # puts pinned slean on PATH and exports LAKE, LEAN, SLEAN_PREFIX
bitmagnet-lean/toolchain.py check                  # prints exact slean release, prefix, lake, nested lean, and revision
docs/dev/rust-rewrite/spec/campaigns.py theorems   # lake build, then each theorem and its axioms against the list
cd bitmagnet-rs
BITMAGNET_LEAN_BATCH_PLANNER=$PWD/../bitmagnet-lean/.lake/build/bin/batch-planner \
  cargo test -p bitmagnet-queue --test lean_batch_planner -- --ignored
BITMAGNET_LEAN_ENSURE_JOB=$PWD/../bitmagnet-lean/.lake/build/bin/ensure-job \
BITMAGNET_QUEUE_TEST_DATABASE_URL=postgres://... \
  cargo test -p bitmagnet-queue --test lean_ensure_job -- --ignored   # copies that database, which must be migrated
BITMAGNET_LEAN_VERSIONS=$PWD/../bitmagnet-lean/.lake/build/bin/versions \
BITMAGNET_BLOCKING_TEST_DATABASE_URL=postgres://... \
  cargo test -p bitmagnet-blocking --lib beside_lean -- --ignored     # the same
```

The full PostgreSQL job gives the `competing` reader the output of one test in isolation.
The remaining parity tests run separately against the same disposable database.
To repeat the comparison, use a disposable PostgreSQL instance.
It needs `POSTGRES_DSN`, Go, Rust, Spock and Everystate. Run from the repository root with
the pinned `slean` toolchain active (`eval "$(bitmagnet-lean/toolchain.py print-env)"`).

```sh
set -eu
polls=$(mktemp)
(cd bitmagnet-lean && "$LAKE" build competing)
(cd bitmagnet-rs && cargo test --locked -p bitmagnet-live-parity --test job_parity -- \
  handoff::competition::two_due_jobs_compete_through_a_handoff \
  --exact --ignored --show-output --test-threads=1 --color never) >"$polls"
bitmagnet-lean/.lake/build/bin/competing <"$polls"
```

The reader requires all 64 numbered polls. It compares each lock with the original and
ranked Lean choices. Inputs may repeat. The proof assumes two distinct ranks with one
priority below the bound and the other at or above it. The database test checks settlement.

For an optional manual cross-check with official Lean 4.36.0 (kept separate from required CI),
set `OFFICIAL_LEAN` to the absolute path of an official Lean 4.36.0 binary and run in a fresh
scratch directory, separate from the slean `.lake` build.

```sh
(
  cd bitmagnet-lean
  scratch=$(mktemp -d)
  mkdir -p "$scratch/Bitmagnet/Queue"
  export LEAN_PATH="$scratch"
  "${OFFICIAL_LEAN:?}" -DautoImplicit=false -o "$scratch/Bitmagnet/Queue/Competing.olean" \
    Bitmagnet/Queue/Competing.lean
  "$OFFICIAL_LEAN" -DautoImplicit=false --run Conformance/Competing.lean <"$polls"
)
```

Every theorem that is not `private` is a promise and has a line in
[`campaigns.txt`](../docs/dev/rust-rewrite/spec/campaigns.txt) with the axioms that it rests on. CI fails if a
theorem has no line or a line has no theorem. It also fails, whatever the list says, on any axiom besides
`propext`, `Classical.choice` and `Quot.sound`, so on `sorry` and `native_decide`, and on a definition for which
the compiler is told to run other code. The list has the names, not the statements: a theorem that got weaker
under its old name shows only in the diff.

## Paths through forward crawler queues

Each stage has a rank. Following any nonempty path of forward queues raises it, by induction
on the path. So no such path can end where it began. The test passes Lean each pair of
endpoints from Rust's compiled `QUEUES`, each endpoint with its position number and rank.
Lean checks the premise for this entire list and applies the theorem to it.

The same test runs the get-peers and scrape workers with a paused clock, four nodes
in an answer and one slot on the way back. After the first node, it makes room once at
750 ms. It checks the ordered pair returned, two deadline drops, one result sent forward
and both closed queues. Only then does the worker's stage identify a tested return.

Lean checks that every edge in `WAYS_BACK` has such a test. In any subset of the declared
edges, a cycle needs a tested return. Its source is reachable from the start by forward
steps alone, possibly none. The proof places no bound on the number of steps.

With Lean on the path, from `bitmagnet-rs`, run

```sh
cargo test -p bitmagnet-dht-crawler --lib stage::tests::forward_queue_histories_have_no_circle -- --ignored --exact
```

This assumes that waits between stages follow that list. Nodes on their way back to
maintenance have a separate deadline. The proof leaves that deadline, scheduling,
other kinds of waits and channels inside maintenance to other checks.

## Counting inputs across crawler stages

An input occurrence either remains in a queue or stage, ends for a recorded reason,
is dropped, or leaves with an uncertain write outcome. Lean proves this count by
induction over a list of stages. It assumes that each handoff is counted once on
both sides, so internal transfers cancel in the sum.

The test checks the same 64 generated histories as Spock, with eight possible inputs.
Triage starts with accepted offers. Later arrivals are inferred from the previous
stages' send counters. Scrape has two routes, from Triage directly or after saving
a torrent. The receivers report what they took, including queued items discarded
at shutdown. Pending requests at the scripted database, nodes and peers independently
give a lower bound on what each stage still holds.

Each confirmed torrent in these histories produces one result for Scrape.
Lean checks whether that count can cover every handoff and still leave room
for pending writes. A result may also have been dropped or still be waiting
to be handed on. Once the pipeline is empty, the only results that did not
go on are among the drops.

Lean checks the settled steps in order. A take, handoff or exit cannot disappear.
The confirmed torrent count cannot decrease, even if a handoff to Scrape is dropped.
The two routes into Scrape are checked separately. For example, replacing
a previously saved source with a drop balances the last observation alone.
It must fail when compared with the earlier one. The reader also compares all
fourteen exit counts in order. Reducing the saved source count and adding
one unanswered write leaves the same total at that stage. The reader
rejects this change.

Each accepted occurrence costs at most twelve moves, one take and one handoff
or exit per stage. A direct scrape skips six moves. An early exit skips the
remaining stages. The proof counts repeated occurrences separately. After
intake closes, suppose that whenever work remains, a take, handoff or exit
eventually occurs. The bound then implies that every occurrence eventually
leaves and the pipeline stays empty. This permits arbitrary waits between moves.
A stalled worker or a stop deadline that never runs can violate the assumption.

On a fresh read after the supervisor exits, no
occurrences may remain at any stage, even after an interruption. This permits
reported drops and uncertain writes. A successful drain needs the crawler's
separate exit checks. Moving one saved source to an earlier stage's exit count
keeps the total unchanged and must still fail.

The counts alone leave identity open. In 21 fixed scripts the driver also
sends the original offer to [the single-item check](Bitmagnet/Crawler/Single.lean).
After the empty initial reading, every occupied stage in these scripts has
a visible question. Lean proves that an accepted history has one question
for that item or one counted reason, drop or uncertain write. A drain needs
the second outcome. Its slot cannot change. The same progress assumption
as above gives eventual completion. The simulated torrent and source tables
start empty. A saved or unheard answer adds the offered label to its table.
A refusal or interruption adds nothing. Together with the identity check,
the two counts determine the contents of both tables at each reading.
A lost reply from PostgreSQL could also mean that the transaction rolled back.

The scripts exercise all fourteen named exits. Three more cases stop with
a question still pending. On the first cutoff reading a lookup must count
as dropped and a write as uncertain at the stage that asked. This relies
on seeing every step between commands and the cutoff flag supplied by
the driver. Spock checks the route and replies. The worker tests use a
paused clock, scripted replies and a bounded drain. The single-item proof
assumes faithful observations. It does not cover hidden work, concurrent
offers or database commits.

From the repository root, run

```sh
(cd bitmagnet-lean && lake build --wfail crawler-flow)
export BITMAGNET_LEAN_FLOW="$PWD/bitmagnet-lean/.lake/build/bin/crawler-flow"
cd bitmagnet-rs
cargo test --release -p bitmagnet-dht-crawler --lib histories::flow:: -- --ignored --show-output
```

## When the crawler asks for new counts

For an unblocked hash with complete file information, a missing count or timestamp means that the
crawler asks for counts. With both counts present, even when zero, it asks only if they are **older**
than the configured age. The proof covers all signed Unix microseconds for the clock and timestamp
and every nonnegative number of nanoseconds for the age. Comparing elapsed nanoseconds gives the same
answer as subtracting the age in whole microseconds from the clock and testing strictly before that
cutoff. In particular, zero keeps counts from now or later.

The Rust comparison takes 512 generated cases from the command line through the worker's output
channels. It checks the exact projected duration too. Rounding the option down to whole microseconds
would leave every route unchanged. Each of 18 cases has to be seen at least six times, including
the two sides of the cutoff, negative timestamps and the largest option, 2⁶³ − 1 nanoseconds.

The clock is fixed and the lookup scripted. PostgreSQL supplies microseconds through `EXTRACT(EPOCH)`
times a million, and the worker's clock also gives whole microseconds. The signed limits and a missing
time with both counts present exercise the worker's input types beyond ordinary lookup results.
The comparison leaves submicrosecond clock readings outside its scope. The crawler stage histories
cover delivery and cancellation, and `whole_crawler::visits` checks repeated visits on PostgreSQL.

```sh
(cd bitmagnet-lean && lake build --wfail rescrape)
cd bitmagnet-rs
BITMAGNET_LEAN_RESCRAPE=$PWD/../bitmagnet-lean/.lake/build/bin/rescrape \
  cargo test -p bitmagnet-dht-crawler --lib rescrape_histories -- --ignored --nocapture
```

## The batch planner

| Lean                                                             | Rust                                                                                        |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `BatchPlan.Request`, `Plan`, `Chunk` and its functions           | the same names in the crate `bitmagnet-batch-plan`: every decision about a page             |
| `Planner.new`, `selection`, `shouldQuery`, `addPage`, `finalize` | the methods of `BatchPlanner`, which holds a `Chunk`                                        |
| `BatchMessage`, `apisDisabled`                                   | `ProcessTorrentBatchParams`                                                                 |
| `jobFor`, `torrentsJob`, `batchJob`                              | `job_for`, `process_torrent_job`, `process_torrent_batch_job`, and the fields of `QueueJob` |
| `Planner.fill`, `handle`                                         | the loop and the two checks in `plan_process_torrent_batch_with_clock`                      |
| `Table.page`                                                     | `process_torrent_batch_select_page` of migration 31                                         |
| `run`                                                            | the queue, which gives each batch job to the handler                                        |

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

## A job reads each change

Whoever changes a torrent calls `ensure_process_torrent_jobs` in the same transaction. When it commits, a job
for each requested payload must be waiting. A worker can claim that job only after the commit. The model
covers a call both on its own and alongside other transactions.

- `Step` is one statement of any transaction, or a part of one: a call, a worker, or the cleanup. A `Run` is any
  number of steps, by any number of transactions, in any order that the rules of PostgreSQL allow.
- `alone` is a small function: what a call does if nobody else does anything meanwhile. This one runs beside the
  real function.

**Proven**, for any number of transactions, payloads and jobs, and for any limits:

- **`a_job_reads_what_was_committed`.** When a call has committed, each payload that it asked for has a job that
  waits. At any later moment, that job still waits, or a worker has claimed it since, or its worker has ended it:
  as `processed`, after a read that saw this transaction, or as `failed`. If the call asked with `due_now`, the job
  has at the commit what a new one would have: it is pending with all its tries, and due no later and with no
  worse priority than the call said. That stays so until a worker claims it. If the call names the job that its own
  worker has claimed, the one that waits is another.
- **`only_a_retry_or_due_now_moves_a_job`.** In this model, a worker that returns a claimed job or
  a call with `due_now` may change an existing turn. The return is `retry` in Lean. It supplies the next
  turn, which can include a delay with the same status and retry count. A call without `due_now` leaves
  the turn as the worker set it. A call with it never makes a waiting job later.
- **It isn't empty.** `a_call_adds_the_job`, `a_call_locks_a_job_that_waits`, `a_call_pulls_a_job_that_waits` and
  `a_call_adds_a_copy` each show a call that commits. In `a_worker_names_its_job_and_adds_a_copy` a worker puts its
  own job back: it adds number 2, and then ends the one that it has claimed.
- **Each rule is needed.** Without it there is a run that loses a change: a call commits, in the end no job is
  active and none has failed, and whoever has read the torrents did so before the commit.

  | Theorem                                           | The rule that is off                                 |
  | ------------------------------------------------- | ---------------------------------------------------- |
  | `without_a_look_a_change_is_lost`                 | a job that runs is not enough                        |
  | `without_a_lock_a_change_is_lost`                 | the look locks the job that waits                    |
  | `without_the_lock_until_the_end_a_change_is_lost` | the lock stays until the commit                      |
  | `without_a_claim_first_a_change_is_lost`          | a worker claims the job before it reads the torrents |
  | `without_the_name_a_change_is_lost`               | a worker that has not settled its job names it       |

- **`a_copy_is_added_beside_jobs_that_run`.** A call adds a second job only after a look that saw all lower
  numbers active, and that passed over every job it saw. It passes over a job only while another transaction runs
  it or gives it another turn, or when it has ended, or if the call names it. With `due_now`, also while another call
  holds it.
- **`a_call_alone`.** Suppose only this call takes steps. No open transaction has added a job or changed a turn.
  The caller has either claimed no job or named its one unsettled claim. With `due_now`, no other transaction
  holds a job `FOR SHARE`. If the call returns or raises an error, `alone` predicts the jobs it adds or the error
  it raises. The comparison also checks the turns.
- **`a_refused_call_cannot_commit_and_rollback_leaves_queue_unchanged` and `a_call_reaches_the_round_limit`.**
  A call that hits either limit (`copies` or `rounds`, including production 100 copies and 1,000 rounds) cannot
  commit; rolling back is enabled, leaves committed rows and turns untouched, and drops all uncommitted inserts,
  locks and turn updates. Any positive round limit is reachable from an empty queue.
- **`a_running_job_alone_cannot_cover_a_call`.** Any row claimed by another worker (or named by the caller)
  cannot be the waiting job covering a committed call: a distinct waiting job must exist at commit.
- **`due_now_pull_preserves_earlier_time_and_better_priority` and `a_normal_producer_racing_a_due_now_request`.**
  `due_now` resets status to `pending` and retries to `0` while keeping earlier `runAfter` and better `priority`,
  whereas a normal call reusing a waiting job leaves every turn untouched. When a normal producer holds a waiting
  retry job `FOR SHARE` and races a `due_now` request, the user request adds a fresh due copy while the retry
  row keeps its original turn after both commit.

**Not true**, each shown by a `known_limit_` theorem:

- The number of a copy doesn't say how many jobs run. A call can reach the limit of copies though no two jobs
  have ever run at the same time: it is enough that a worker claims each job just when the look comes to it, and
  gives it back. `due_now` doesn't change that.
- Number 1 is added without a look, also if a copy waits. Then two jobs read the same torrents.

**A read isn't yet a result.** The theorem ends where a worker has read the change. If another worker has read the
torrent before it and writes after it, the older answer can win, or both rows stay. A copy makes such a pair:
it runs beside the job that was there. `known_limit_the_older_answer_can_win` in
[`same_torrent.spock`](../docs/dev/rust-rewrite/spec/same_torrent.spock) shows it, and #48 is about the fix.
One worker that runs one job at a time doesn't have the problem.

**When a job is due.** The bound with `due_now` is the requested `run_after`. The job is due by the commit
if that time has passed on the database clock. No theorem says that a worker ever claims or reads the job.
Without `due_now`, a job that has failed may wait for hours. One that has used up its tries ends as `failed`.

### What it assumes

| Of PostgreSQL                                                                                                                                                                | From                                                                                                  |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| A statement sees what had committed when it began                                                                                                                            | [13.2.1, Read Committed](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-READ-COMMITTED) |
| A row lock holds until the transaction ends, or goes back to a savepoint from before it. `FOR UPDATE` keeps out `FOR SHARE`, and two `FOR SHARE` can stand beside each other | [13.3.2, Row-Level Locks](https://www.postgresql.org/docs/16/explicit-locking.html#LOCKING-ROWS)      |
| A statement that locks a row goes by the newest version of it, not by its snapshot                                                                                           | 13.2.1, and tried, see below                                                                          |
| A transaction commits all that it did at one moment, or nothing                                                                                                              | [3.4, Transactions](https://www.postgresql.org/docs/16/tutorial-transactions.html)                    |

The third one decides whether a look can hold a job that has ended. So it was tried with the function of migration
43 on PostgreSQL 16.16, with a stop between the snapshot of the look and its locks. A worker runs the job when the
look begins, and then:

| The job meanwhile                    | The look       | The call     | With `due_now`                                   |
| ------------------------------------ | -------------- | ------------ | ------------------------------------------------ |
| ends as `processed`, committed       | passes it over | adds a job   | the same                                         |
| goes to `retry`, committed           | locks it       | adds nothing | it is pending and due, as the worker has left it |
| is given back by a rollback          | locks it       | adds nothing | it is pending and due                            |
| is marked `processed`, not committed | passes it over | adds a copy  | the same                                         |
| still runs                           | passes it over | adds a copy  | the same                                         |

"As the worker has left it" means that the update starts from the newest version of the row: a better priority that
came with the `retry` stays. `a_job_that_fails_during_the_look_becomes_due` in `tests/ensure_job/due_now.rs` tests the
second line.

In the first case PostgreSQL keeps the lock on the ended row until the call commits. The model has no such lock.
Only the cleanup could meet it, and it skips rows that are locked.

Of our code. No theorem covers any of it:

| Of our code                                                                                                                    | Checked by                                                                                                                                                                                                                                                                                                                                                                                      |
| ------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A worker claims a job before it reads the torrents                                                                             | Two tests with each real worker: `claims_first.rs` in `bitmagnet-processor`, and `claims_first_integration_test.go` in `internal/queue/server`. One stops the worker at its first read of a torrent, and by then the job must be locked. In the other a torrent changes while the worker waits to claim the job, and what it writes must follow from the change                                 |
| Only the worker that has claimed a job ends it                                                                                 | The driver of [`both_workers.spock`](../docs/dev/rust-rewrite/spec/both_workers.spock), with Go's queue server and the Rust worker on one queue. After each step, the state of each job must be as in the model, in which only the worker that holds a job ends it                                                                                                                              |
| The cleanup deletes only jobs that have ended, and skips locked rows                                                           | `TestCleanupDeletesOverdueJobs` and `TestCleanupLeavesALockedJob`, for Go's cleanup                                                                                                                                                                                                                                                                                                             |
| A caller claims no job after a call. Of the jobs that it asks for, it has settled each one that it has claimed, or it names it | Read. Go's crawler and importer claim no job at all. The batch job has claimed one of another queue, and calls it in a transaction of its own. The Rust worker calls it to split the job that it has claimed. Only the type `Held` has that transaction. It names the job in the one call that it makes, and settles it after that. `cases::a_job_that_puts_itself_back_waits_again` tests that |
| A caller rolls back after an error of the function, and doesn't go back to a savepoint from before a call                      | Read, for all four                                                                                                                                                                                                                                                                                                                                                                              |
| A fingerprint belongs to one payload and one number                                                                            | Taken for granted. It is a SHA-256 of the payload, and of `#` and the number for a copy. A payload is JSON, so it never ends like that                                                                                                                                                                                                                                                          |

A purge, and a reprocess that empties the queue first, delete jobs that wait as well. That is what they are for,
and then the change is not read. A caller may call as often as it likes.

### Which step is which

Nothing compares `Step` with the code. [`ensure_job.spock`](../docs/dev/rust-rewrite/spec/ensure_job.spock) has
the same steps, and its driver takes them with the real function on PostgreSQL:

| Step in `ensure_job.spock`                | Steps in Lean                                                                                                     |
| ----------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `calls`                                   | `asks`, and the first insert: `adds`, `isRefused`, or none as long as it is blocked                               |
| `goes_on`, after an insert that was taken | the insert for the next payload                                                                                   |
| `goes_on`, after one that was refused     | `looks`. With `LOOKS_AT_ONCE`, as in all tests with the driver, also the rest of the look and the insert after it |
| `tries`                                   | `locks` or `passes`                                                                                               |
| `adds_a_copy`                             | `seesNone`, and the insert                                                                                        |
| `commit`, `roll_back`                     | `commits`, `rollsBack`                                                                                            |
| `claim`                                   | `claims`, `reads`                                                                                                 |
| `finish`                                  | `marks` as `processed`, `commits`. If it puts torrents back, the steps of a call that names the job come first    |
| `fail`                                    | `marks` as `retry` and `commits`, or `rollsBack`                                                                  |

The gaps:

- **The parts of one look** are steps in both models, but the driver takes a look as a whole. Two tests in
  `tests/ensure_job/cases.rs` stop the real function in between.
- **The end as `failed`, and the cleanup** are only in Lean.
- **`pulls`**, the step that makes a waiting job due, isn't in `ensure_job.spock`. In
  [`job_due_now.spock`](../docs/dev/rust-rewrite/spec/job_due_now.spock) it is the part of `looks` with `due_now`, and
  its driver takes that with the real function too.
- That the models have the same steps is from reading them.

### Left out

- **Deadlocks.** An insert also waits for a worker that has settled the same job and not committed yet. So a call
  for jobs A and B, and a worker that has settled B and then asks for A, can wait for each other. PostgreSQL then ends
  one of the two with `40P01`. That was tried. No change is saved without a job, as that transaction is rolled
  back as a whole. The Rust worker names its job and settles it last, and
  [`job_splits.spock`](../docs/dev/rust-rewrite/spec/job_splits.spock) is about that. In Lean, a step that would wait
  can't be taken, and no theorem says that a call comes to its end.
- **Which of several jobs that wait is taken.** The function takes the one that is due first. In `Step` it is any of
  them. The comparison gives copies of a payload distinct times. On a tie for first place, `pull` in `alone`
  updates every tied job and PostgreSQL updates just one.
  The PostgreSQL test `a_user_makes_one_of_two_tied_copies_due` accepts either winner and
  requires exactly one reset after commit.
- **Rights, the most tries that a job may have**, and the count that the function returns.
- **A deadline.** A job that is past its own ends as `failed` when a worker claims it, and `due_now` doesn't move a
  deadline. No producer sets one, so the theorems are about jobs without. The comparison checks that the function sets
  none, and `only_in` in the matrix keeps other Rust code from adding jobs.
- **An insert that is dropped without an error**, such as by a trigger. The limit of 1,000 rounds is for that.
- **Stricter isolation levels.** There, a job that has changed since the snapshot is an error.

**The comparison** makes 3,000 queues with Ephyra: up to five copies of four payloads, some of them waiting, some
claimed by a worker, some held by another caller, some in `retry`, some ended, and now and then the full hundred.
Half of the calls ask with `due_now`, and some name a job that their own transaction has claimed. For such a call,
the comparison locks the active row and passes its fingerprint. Among active rows the fingerprint identifies
one row. The caller keeps its lock and settles the job only after the call. The comparison also tries
`due_now` while a different caller holds a job `FOR SHARE`, outside the assumptions of `a_call_alone`.
In both cases the program is told that the look passes over the job.

Most cases lower the two limits in the function, its only change. The comparison checks the added jobs or
the error, then the state, tries, time in hours and priority of each job after commit or rollback. Before a
successful commit it also checks that each requested payload has a newly added job or one held against
another session's claim.

## When a classification changes

[ChangedVerdict](Bitmagnet/Queue/ChangedVerdict.lean) starts with a
[version verdict](Bitmagnet/Blocking/Versions.lean) for each intended write. A Go plan has at least one
save. A hash missing at the initial read may need another job but has no classified write to guard.

- **Go** defers the whole plan on one changed or gone target. No edit or job for the failed subset commits.
  With current targets, a confirmed rollback of the write transaction also leaves neither. The old rule and
  a rule that queues failures before checking the plan each have a counterexample.
- **Go's queue** settles separately. A direct deferral sets the due time to five seconds after the
  decision and leaves the other fields unchanged. A lost reply can leave either due time. At a due
  poll with a live deadline, a fresh successful answer finishes
  the same job. A retry then counts once, even at the limit. Expiry prevents the call. Ordinary errors
  follow the retry limit.
- **Rust** can save a current movie while declining a changed deletion. In the two-commit scenario from
  [ChangedReply](../docs/dev/rust-rewrite/spec/changed_reply/ChangedReply.tla), losing the persist reply
  leaves the parent for retry if settlement commits. Losing the reply to a committed split leaves the child
  waiting.

Two theorems connect this rule to the existing models. In the version model, an admitted edit keeps
its classified torrent and associations under its hold. A save can still admit a new hint. In
[EnsureJob](Bitmagnet/Queue/EnsureJob.lean), returning an exclusive claim with the delayed turn leaves
that payload waiting on the same row, absent a concurrent insertion or pull.

The proof assumes complete, correct verdicts and the stated transaction boundaries. It does not derive those
facts from Go, Rust or PostgreSQL. Progress needs another eligible poll, stable inputs and successful commits.
The exact backoff, standby lag, concurrent pulls of the job and uncertain rollbacks of domain writes are outside
this model.

[The comparison](Conformance/changed.py) gives [the Lean program](Conformance/ChangedVerdict.lean)
only the test inputs. The full PostgreSQL job in CI uses the pinned `slean` toolchain. A selection
of individual crates by hand can omit the programs that record the runs, so it leaves this comparison out.

To repeat it, use the same disposable PostgreSQL 16 setup and migrations as
[the Rust workflow](../.github/workflows/rust.yml). The worker fixtures clear the database named
`bitmagnet_processor_writer_load_test`. Start in the repository root with Go, Cargo, Everystate
and the pinned `slean` toolchain active (`eval "$(bitmagnet-lean/toolchain.py print-env)"`). Use
separate build directories if you also run an optional manual cross-check with official Lean 4.36.0.

```sh
set -eu
export SPOCK_TRACE_DIR=$(mktemp -d)
export BITMAGNET_QUEUE_SERVER_TEST="$SPOCK_TRACE_DIR/queue"
go test -tags integration -c -o "$BITMAGNET_QUEUE_SERVER_TEST" ./internal/queue/server
go test -tags integration -count=1 -run '^(TestDeferredQueueObservations|TestAChangedSaveWaitsToQueueTheFailedSubset)$' ./internal/queue/server
(
  cd bitmagnet-rs
  cargo test -p bitmagnet-live-parity --test job_parity -- --ignored --exact \
    changed_batch::changes_and_insert_failures_leave_no_partial_classification
  cargo test -p bitmagnet-processor --test worker_pg -- --ignored --test-threads=1 --exact \
    lost_replies::the_changed_torrent_survives_a_lost_reply \
    lost_replies::changed::go::go_finishes_the_delayed_child
)
cd bitmagnet-lean
lake build --wfail Bitmagnet.Queue.ChangedVerdict
python3 -IB Conformance/changed.py all "$SPOCK_TRACE_DIR" lake env lean
```

Expect 133 comparisons and three refused alterations. The eleven Go queue histories include a
connection cut on each side of commit. A test handler supplies the decision. Four fixed and 96
generated calls use the real Go handler, with one present torrent and one or more missing occurrences.
The test checks the full subset request in SQL. For twenty Rust restarts and two handoffs to Go, Lean
compares the first settlement. The statechart checks every step through the last empty poll.

## A torrent is written only as it was read

A torrent is classified from rows that were read earlier. Whoever saves or deletes the result calls
`hold_unchanged` with the versions that were read, and writes only the torrents that it says are unchanged. The
promise is that these are still what was read, until the transaction ends, whatever others do meanwhile.

Which torrents a round keeps is decided by the crate `bitmagnet-unchanged`, and
[`bitmagnet-proofs`](../bitmagnet-proofs/README.md#torrents-that-are-still-what-was-read) has the proofs about that Rust
code. Here it is a part of the definition, next to the statements and the other transactions.

`World.step` is one step of any transaction: of ours, or of any number of others, which lock, write, add and delete
rows, commit and roll back whenever they like. Nothing says who they are, so they stand for the crawler, the
importer, the other workers and a user.

**Proven**, for any number of transactions, torrents, associations and rounds, in any order of steps:

- **`a_held_torrent_is_as_it_was_read`.** As long as our transaction is open, a torrent that it holds is there, and
  its row and its associations are those that it was classified from. If it is held to delete it, that goes for the
  hint too.
- **`nobody_adds_to_a_torrent_to_delete`.** Nobody can add a row that refers to it, of whatever table. So the delete
  takes nothing with it that came later.
- **`a_version_never_comes_back`.** A row that somebody has written never has an old version again. So equal versions
  mean that nobody has written the row in between.
- **`each_torrent_gets_one_answer`**, and only one: unchanged, changed or gone. **`each_round_has_fewer_torrents`**, so
  the rounds come to an end.
- **`a_torrent_that_nobody_touches_is_unchanged`.** Whatever happens to all others, a torrent that nobody else has
  touched since it was read is held. So it is no solution to call everything changed.
- **Each rule is needed.** Without it, there is a run in which our transaction holds a torrent that isn't what was
  read any more:

  | Theorem                                                 | The rule that is off                                                       |
  | ------------------------------------------------------- | -------------------------------------------------------------------------- |
  | `without_the_locks_first_a_change_is_missed`            | the second read comes after the locks                                      |
  | `without_a_second_read_a_change_is_missed`              | there is a second read                                                     |
  | `without_comparing_the_locks_a_change_is_missed`        | what was locked has to be what the second read finds                       |
  | `without_a_lock_on_the_associations_a_change_is_missed` | the associations are locked, not only the torrent                          |
  | `without_for_update_a_hint_gets_in`                     | a torrent to delete is locked `FOR UPDATE`, not `FOR NO KEY UPDATE`        |
  | `without_one_snapshot_a_change_is_missed`               | the versions are read in the same snapshot as the rows that are classified |
  | `known_limit_go_adds_an_association`                    | whoever adds an association must first lock the torrent                    |

**Not true**, each shown by a `known_limit_` theorem:

- **A writer that skips the torrent lock can add an association during a save.** Its foreign key takes
  `FOR KEY SHARE`, which a save permits. Whoever adds a row to `torrent_contents` must hold the torrent
  at least `FOR NO KEY UPDATE`. The old Go worker is the counterexample. The mixed driver in
  [`same_torrent.spock`](../docs/dev/rust-rewrite/spec/same_torrent.spock) checks the observable result
  when either worker reads stale input. It cannot prove the SQL locks. A deletion takes `FOR UPDATE`,
  which also makes an insert wait.
- A hint can get into a save. Whoever adds one asks for a job that reads it.
- A row that refers to a torrent and was there already, such as a source, can still be written before the torrent is
  deleted.
- A row that comes and goes between the read and the comparison isn't noticed. Then all is as it was read.

**A torrent that has changed is classified again.** That isn't proven here, but above: it has a job that reads the
change.

### What this one assumes

| Of the code around it                                                    | Who holds it                                                                                                                                                                                            |
| ------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The versions come from the same snapshot as the rows that are classified | `load_writer_torrents`, in a `REPEATABLE READ` transaction. `the_version_is_that_of_the_rows_that_were_loaded` in `writer_load_pg.rs` lets somebody add an association and commit between the two reads |
| Whoever adds an association has locked the torrent                       | Among Rust programs, only `persist.rs` adds associations. Go's worker has to take the same lock. See above                                                                                              |
| Fewer than 2^32 transactions begin between the read and the comparison   | Nobody, see below                                                                                                                                                                                       |

| Of PostgreSQL                                                                                                                              | From                                                                                                          |
| ------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------- |
| Which row locks keep each other out, and that they last until the transaction ends or goes back to a savepoint from before them            | [13.3.2, Row-Level Locks](https://www.postgresql.org/docs/16/explicit-locking.html#LOCKING-ROWS)              |
| A row that refers to another one locks it `FOR KEY SHARE` when it is added, and `ON DELETE CASCADE` locks and deletes what refers to a row | 13.3.2, and [5.4.5, Foreign Keys](https://www.postgresql.org/docs/16/ddl-constraints.html#DDL-CONSTRAINTS-FK) |
| `READ COMMITTED`: a statement sees what had committed when it began, but locks the newest version of a row                                 | [13.2.1, Read Committed](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-READ-COMMITTED)         |
| `REPEATABLE READ`: all statements of the read see one snapshot                                                                             | 13.2.2                                                                                                        |
| `xmin` is the number of the transaction that wrote the row, and no other transaction gets that number                                      | [5.5, System Columns](https://www.postgresql.org/docs/16/ddl-system-columns.html), but see below              |

**The numbers of transactions do come back**, after 2^32 of them. If that many begin between the read and the
comparison, and the one that wrote the row last has the same number as before, a change is missed. Nothing here
rules that out.

A step that would have to wait can't be taken, so nothing is said about how long anybody waits, or about deadlocks.
An association that moves from one torrent to another is one that is deleted and one that is added.

### Beside the real code

`Conformance/Versions.lean` takes histories with `World.step`, the step that the theorems are about.
`versions/beside_lean.rs` takes the same histories with the real `UnchangedTorrents::begin` on
PostgreSQL. Between the code and the server stands a gate, which stops each statement that locks or reads. Then other
connections do what the history says, and the statement goes on. A policy on the tables can also stop a statement
after its snapshot and before its first lock.

After each step both must agree whether it could be done or had to wait, which statement comes next, how many rows the
last one has locked, and which transaction wrote each committed row, as a connection of its own reads them. In the end
they must agree which torrents are held, changed and gone.

The definition lets a statement pass over a row that is no longer the one of its snapshot, because it can't tell an
updated row from one that was deleted and added again. The comparison is stricter. The program knows which it was, and
says in advance whether the statement gets the row, passes over it or has to wait. It isn't told what PostgreSQL did.
So a `hold_unchanged` that passes over a row that nobody has locked disagrees, also where the answer would be the same.

A transaction that writes an association, a hint or a source twice locks the torrent `FOR KEY SHARE` the second time,
although the key is the same: the version of the row is its own then, and PostgreSQL checks the foreign key again.
`World.step` has a write and a lock as two steps, and the program takes both for such a write. The theorems hold for
both, in any order.

- **1,500 generated histories**, with three torrents and up to three open transactions beside ours. Each kind of step
  and each answer has to come up in at least one of a hundred, or the test fails. In four of ten, others may add
  associations without a lock on the torrent, as the old Go worker did.
- **19 fixed runs**, each with the answer that the real rule has to give. Ten are those of the theorems about weaker
  rules and known limits. In two, somebody holds the torrent `FOR SHARE`, or `FOR KEY SHARE` because of a second write.
  The other seven are for what the code must not do and no theorem says: leave something unlocked that it holds, keep a
  lock on a torrent that it leaves alone, end after the first round, or pass over a torrent that nobody has locked.
- **A freeze is no change.** `VACUUM FREEZE` and `VACUUM FULL` leave `xmin` as it was, and an `UPDATE` that changes no
  value gives a new one.
- **Planted bugs** in the real SQL and Rust, one at a time (`planted_bugs.py run versioned-mutation`). Each fails the
  test, with the message, that was written down before. One is for the loader's test, the others for the fixed runs.

What it doesn't try: somebody who acts between two row locks of one statement. And the versions are read by the test,
not by the worker. For that there is the loader's test, see the assumptions below.

## The filter after a wait

Two writers can change different cells on the same page. One deletes a torrent and commits while
the other waits for the filter lock. The waiter needs the page as it stands **after** that commit.
[`AfterWait.lean`](Bitmagnet/Blocking/AfterWait.lean) proves the resulting row and mark for every
sequence of commits and refusals under that rule. A stale snapshot can leave the torrent gone and
its mark absent. The theorem assumes the mark neither ages to zero nor aliases another hash.

The generated `classified_filter` test runs Go's ordinary manager and Go's classified deletion in
separate processes. The latter takes the immediate role called `rust` in `shared_filter.spock`.
The original `ours_and_go` campaign continues to run both languages. In both tests Rust reads
committed rows and the filter on PostgreSQL. The generated run tries both orders after a refusal
and retry. Each history has three disjoint hashes whose five cells lie on the same five pages.
A two-bit cell set to three survives the two later additions. Spock and Everystate check the
observations through commit. The final separate read must match.

Run from the repository root with `POSTGRES_DSN` pointing to a disposable server, Go, jq and
Everystate available. The Go test creates a migrated template of its own. The Rust observer
works in a copy. Both are dropped before the runner reports success.

```sh
set -eo pipefail
out=$(mktemp)
trap 'rm -f "$out"' EXIT
(cd bitmagnet-rs && cargo test -p bitmagnet-live-parity --test job_parity -- \
  --ignored --show-output --test-threads=1 --exact classified_filter::the_classified_writer_and_the_manager_keep_each_others_marks) | tee "$out"
test "$(grep -c '^filter observations ' "$out")" = 8
cd bitmagnet-lean
lake build Bitmagnet.Blocking.AfterWait
sed -n 's/^filter observations //p' "$out" | lake env lean --run Conformance/AfterWait.lean
```

Expect eight accepted histories. The comparison covers visible rows and marks. It leaves lock
acquisition to the PostgreSQL waiter test and the replayed state machines. It assumes the caller
has already authorized its classified deletion.
