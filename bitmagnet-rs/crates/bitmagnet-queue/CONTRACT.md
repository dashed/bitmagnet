# Lane Q — PG job-queue substrate

Owns the queue-job wire/DB contract: the job fingerprint, the three job types
and their payload JSON, the `QueueJob` row + status enum, and dequeue
ordering / retry-backoff / GC / poll semantics. This is the substrate the
Phase-4 producer seam and the Lane P processor build on.

Contract: [`docs/dev/rust-rewrite/phase3-contracts.md`](../../../docs/dev/rust-rewrite/phase3-contracts.md) §1 (Queue-job wire/DB contract).

## Live PostgreSQL runtime milestone

The crate now owns the transactional `FOR UPDATE SKIP LOCKED` claim and
settlement path, preserving the frozen pending-before-retry ordering and Go
retry/deadline semantics while retaining the row lock through handler
execution. The serial poll-only consumer self-chains after a claimed job and
sleeps only when the queue is empty; handler timeouts cancel the Rust future.

The scratch queue `process_torrent_shadow` belonged to the ingest shadow, which
copied settled jobs into it and compared Rust's result with Go's rows. That
program, its mirror and its consumer are gone. What is left of it:

- Migration 28's `queue_mirror_cursors`, which nothing writes any more.
- Migration 29's seven `SECURITY DEFINER` functions, and the roles that deployment
  gave them to. The functions hardcode `process_torrent_shadow` for enqueue, claim
  and settle and the single `(process_torrent,process_torrent_shadow)` cursor
  identity, qualify every database object, run with `search_path=pg_catalog,pg_temp`,
  and revoke `PUBLIC` execution. No Rust program calls them. The PostgreSQL gate
  calls them directly, and proves that such a role can write neither queue nor any
  cursor by itself, and cannot settle a live job.

Rust deliberately uses PostgreSQL `clock_timestamp()` for eligibility,
deadline, settlement, and retry scheduling instead of binding the application
clock as Go does. This keeps every decision on the database clock while still
preserving the frozen ordering and retry-count semantics. The batch worker outlives
database errors: see [The worker loop](#the-worker-loop).

The migration-backed PostgreSQL gate covers frozen dequeue ordering,
`SKIP LOCKED` concurrency, retry and deadline settlement, handler panic
recovery, and delay.

Migrations 31 and 32 bound the batch handler's database access behind fixed
`SECURITY DEFINER` capabilities. Selection hardcodes the `torrents` and
`torrent_contents` query, strict info-hash cursor, snapshot cutoff, nullable
content filter, orphan exclusion, ascending order, and page limit. Plan enqueue
accepts no queue name or fingerprint: it hardcodes `process_torrent` children
and at most one final `process_torrent_batch` continuation, computes each
fingerprint from the exact raw JSON text before casting it to JSONB, and fixes
pending status, retry count, maximum retries, archival duration, and null
settlement fields. Both functions qualify database objects, pin
`search_path=pg_catalog,pg_temp`, and revoke `PUBLIC` execution. The batch
runtime therefore needs explicit `EXECUTE` on these functions but no direct
`SELECT` on source tables or `INSERT` on `queue_jobs`. As with migration 29,
deployment remains blocked until automation transfers function ownership to a
reviewed least-privilege NOLOGIN owner and proves the runtime grants in-cluster.

Planning the returned ordered hashes into child and continuation queue jobs is
byte/fingerprint-gated against Go. Callers materialize each logical job's
absolute `run_after` when the job is planned; one application-clock
`created_at` is shared by the atomic multi-row insert, matching GORM
slice-create behavior. Since migration 39 the capability passes all pages to
`ensure_process_torrent_jobs` in one call. A page that has a waiting job gets
none, and that row stays as it is. A page whose jobs all run gets one more, since
a running job may have read its torrents before this batch asked. The job for the
next chunk is skipped if it is active. The return value is the number of rows
added. Go's batch handler does the same with the same function
(`docs/dev/rust-rewrite/spec/batch_queue.spock`). A processed or failed row does
not block the same fingerprint from being queued again. The general strict producer still fails on a collision. It remains
available for non-batch callers and tests, but the batch handler uses only the
fixed capability.

The handler adds none of these jobs. It gives them to the claim
(`JobVerdict::Enqueue`), which adds them in its own transaction and then settles
the batch job there, so either all of it is there or nothing. The insert has a
savepoint: if PostgreSQL refuses a job, none is there, and the batch job has had a
try, so one that is refused every time ends as failed. In Go the jobs still have a
transaction of their own, which commits before the settle. A batch job whose
process dies in between runs again there, meets its own jobs, skips them, and
settles as processed. The pool needs a second connection, on which the handler
selects while the claim keeps the batch job's row, and each child is materialized
immediately after its page instead of all with the same `run_after` at the end.

The crate now exposes that selecting and planning as a callable batch
handler without registering any runtime consumer. It decodes one constructor-
normalized payload, selects and plans each page, captures each child timestamp
at that page boundary, and captures the continuation timestamp after finalization.
Zero `BatchSize` or `ChunkSize` is
rejected fail-closed because every supported producer injects those defaults
before persistence. A `BatchSize` above 100, which is also the default, counts as
100. Both handlers limit the page before selecting torrents. A parent already
in the queue can still ask for a larger page. Go's `batch.NewPlanner` and the
Rust batch handler use the smaller limit for the query, the end of a page and
the continuation. For example, 101 matching torrents with a requested page
size of 101 and the default chunk size give two jobs of 100 and 1. This does
not change classifier jobs that have already been published. Migration-backed tests pin chunk overshoot, job order,
timestamps, a parent that runs again, a leftover job from an earlier batch, and
the empty-result no-op. An
activated production consumer remains deliberately absent, so this milestone
cannot compete with the live Go `process_torrent_batch` worker.

A standalone `bitmagnet-process-torrent-batch` binary composes the callable
handler with the serial queue consumer for offline/runtime testing. A dedicated
`Dockerfile.process-torrent-batch` now builds only that executable from the
repository-root context required by the compile-time classifier-core embed,
runs it as UID/GID 65532, and binds exact commit/tree provenance plus a versioned
`process_torrent_batch/v1` consumer contract into validated OCI labels and
environment variables. CI builds the Linux/amd64 production-shaped image,
asserts its identity, non-root user, queue-consumer label, and entrypoint, then
executes `--help` through the image's default entrypoint in a read-only,
networkless, capability-free container without requiring a database. The image
has no default arguments and does not by itself claim queue ownership or
concurrency exclusion; those remain deployment concerns. The binary pins the Go
handler's defaults of a 30-second idle poll and 10-minute job timeout, bounds
PostgreSQL pool acquisition, and refuses a configured connection maximum below
two because the retained parent transaction and the handler's independent
selection/insertion need separate connections. The binary is not copied into a
shared serving image or wired into deployment automation. On a stop it takes no
other job, and gives the one in flight `--shutdown-grace-seconds` (default 20) to
settle. Then it drops the job, whose row stays as it was, and exits with 0. The
next run of a dropped job starts at the same page. The 10-minute handler timeout
cancels work at its deadline. If a child committed first, it survives both
independently, and the next run skips the jobs that are still active. After a
timeout the parent settles to retry. The loop's test of this boundary uses the
general strict producer, whose retry fails with SQLSTATE 23505.

Migration 33 bounds the batch worker's async queue-depth snapshot behind a
no-argument `SECURITY DEFINER` capability. It hardcodes both the selected queue
and returned `process_torrent_batch` label, returns only nonempty status groups,
qualifies `queue_jobs`, pins `search_path=pg_catalog,pg_temp`, and revokes
`PUBLIC` execution. The runtime needs explicit `EXECUTE` but no direct table
read; owner transfer and runtime grants remain deployment-gated. The queue
adapter builds a fresh, unregistered
`bitmagnet_queue_jobs_total{queue,status}` gauge family from each awaited
batch-only snapshot and emits no family when that queue is empty. Other queues
and synthetic zero groups never appear. The common metrics server can await
such families per scrape. When explicitly configured with
`BITMAGNET_METRICS_ADDR`, the still-non-deployed batch worker now awaits that
fresh family per scrape; query failures omit only the queue family and leave the
rest of the HTTP 200 metrics response intact. At the minimum two-connection pool
size a scrape can contend with a retained parent transaction plus handler query;
the bounded acquisition failure degrades only that scrape's queue family.

`Claim::ProcessTorrent` is the claim of the persisting Rust `process_torrent`
worker. It is Go's generic claim, ordering,
deadline, retry-count, backoff, and settlement path with a fixed, hardcoded
admission predicate (explicit `default` workflow, all three attach flags
JSON `false`, and no top-level payload key beyond `MessageParams`' four exact
names, because Go's decoder also binds case-insensitive key matches; written as
one jsonb containment with the key check nested in a `CASE`) and a
caller-supplied exclusion list. Migration 00035's partial
`queue_jobs_admitted_process_torrent_claim_idx` repeats that predicate verbatim
and keys Go's claim order, so a claim reads only admitted rows however deep the
organic backlog is; on Go's `queue_jobs_claim_idx` an empty admitted set read
the whole backlog on every poll. The planner uses the index only while the
claim provably implies its predicate, so the two change together; the
`worker_pg` gate `EXPLAIN`s the claim's custom and generic plans against a
20,000-row organic backlog. Rows outside the predicate are never locked, so the
Go worker keeps processing them.

With `ProcessTorrentAdmission::FlagsOffOrOn` it is the same claim with a wider
admission: the containment is two OR'd
containments, explicit flags-off and explicit flags-on (all three attach flags
JSON `true`), still nested in the `CASE` with the same key allow-list, so both
subsets are claimed in one Go order. The worker uses it only with
`--admit-flags-on`. Migration 00036's partial
`queue_jobs_admitted_flags_on_process_torrent_claim_idx` repeats that predicate
verbatim, under the same rule; `FlagsOff` keeps the 00035 claim and index
byte-identical. A handler may return
`JobVerdict::Abstain` before causing any side effect; the claim transaction
then rolls back and the row is left byte-identical and unlocked. A panic is
always a failure, never an abstention.

Every claim is made and settled in one place, `claim.rs`, whatever claims it: a
queue by its name, `process_torrent_batch`, whose role only has functions, and
each `process_torrent` admission. The order of the steps is in the types.
`Claimed` owns the open transaction in `Held`, which gives it to nobody. Its only way
out is `Held::end`. That takes it by value, together with a settlement, so a job
cannot be settled twice, or after it was given back. Dropping it rolls back.

What the settlement is, `settlement.rs` decides alone, without I/O and without a
clock. From the row that the claim has read, a job either runs or ends at once, and
only a run of the handler takes an answer. Kani proves for every row, answer and draw:

- a job ends as `failed` without a run, and with its count as it was, if its deadline
  has passed, or if a count in its row is negative or can't be counted up. Every other
  job runs
- a claim of a `retry` counts one up, a claim of a `pending` job doesn't
- a job that is done is `processed`. One that can never succeed is `failed`. One that
  failed gets another try as long as the count is below `max_retries`, and waits by
  `backoff.rs`. One that is given back keeps its row
- each new try leaves one less, so a job that always fails runs at most once more than
  it has retries

Nothing in the table keeps a count from being negative or full. Without the second half
of the first rule, no claim could settle such a job, and it would come first again each
time.

For `process_torrent_batch`, migration 47 enforces these exact retry-count transitions
against the locked `queue_jobs` row inside `process_torrent_batch_settle_processed`,
`process_torrent_batch_settle_retry`, and `process_torrent_batch_settle_failed`:

- a `pending` row keeps `retries` unchanged (never increments on its first run);
- a `retry` row increments `retries` by 1 on `processed` and `retry` (and on `failed`
  after a run), requiring `0 <= retries < 2^31 - 1` and `0 <= max_retries <= 2^31 - 1`;
- `settle_retry` also requires the resulting `retries < max_retries`;
- `settle_failed` also allows leaving `retries` unchanged on a `retry` row so expired or
  miscounted rows (negative or saturated stored counts) can terminate as `failed`;
- any illegal transition (reset to 0, decrement, jump by more than 1, negative/NULL
  count, or status/bound mismatch) fails with SQLSTATE `22023` leaving the row unchanged.

The transaction starts with `SET LOCAL` statements of its own, so the claim SQL is
unchanged. A claim takes at most 45 s, with the wait for its connection, and so does a
settle with its commit, whether PostgreSQL answers or not. While the handler runs, the
transaction has no limit but the `idle_in_transaction_session_timeout` of the worker's
role. `silent_claims.spock` has what that is for.

The lock timeout is 30 s. A claim or settle that waits on a lock
longer, as behind `queue_jobs` held `ACCESS EXCLUSIVE`, fails as a database error
(SQLSTATE `55P03`) and rolls back, instead of waiting for as long as the lock is
held. Go's claim sets no lock timeout. The setting ends with the transaction, so
the handler's own statements, on other connections, are unaffected.

`ProcessTorrentAdmission::Sole` (`SOLE_PROCESS_TORRENT_CLAIM_SQL`) is for a worker
that is the queue's only consumer: Go's claim, with no payload predicate and no bound
for the priority, so it takes every due row in Go's order on `queue_jobs_claim_idx`.
In that order a retry comes after every new job that is due, whatever their
priorities are. Its handler
may return `JobVerdict::FailNow`, which settles the row `failed` with its
text whatever retries it has left; the claim's retry increment still applies.
It may also return `JobVerdict::Split(jobs)`: the claim transaction makes sure of
each job (`ensure_jobs_beside_claim`, below), and then settles the row
`processed`. All of it commits together (`AdmittedConsumeOutcome::Split`), so a crash
in between leaves the row to be claimed again and no job behind; a failed insert
is a database error and rolls the claim back. Go has neither verdict, and no other
admission's worker returns them. The processor's Milestone 14 says when the
worker uses them.

## What an error of a job shows

`queue_jobs.error` is written together with the job's new status. If PostgreSQL refused the text, the
job would stay as it was and come first again at the next claim, in front of all others. So a claim
can only write an `ErrorText`, and there is one way to make one, whatever the handler said and also for
a panic:

- An error of a job shows a URL without its query, and without a user and a password:
  `https://u:p@h/3/x?a=1` becomes `https://…@h/3/x?…`.
- A zero byte, which PostgreSQL's `text` can't hold, becomes `U+FFFD`.
- A text of more than 8 KiB is cut between two characters and ends in `…`.

`ConsumeOutcome::Failed` and `AdmittedConsumeOutcome::Abstained` have the same text, so a log line
shows what the row does. `without_url_queries` is the first of these rules alone, for whoever reads a
row that is older than this.

## Making sure that a job runs

The queue takes no second active job with the same fingerprint. An insert that skips the
conflict, as Go's `ON CONFLICT DO NOTHING` and `insert_job_idempotent`, is not enough for
whoever has changed a torrent: the active job may be running, and have read the torrent
before. `ensure_jobs_after_commit(transaction, jobs)` is for them. After the commit, a job
reads the torrents of each of `jobs`:

- a job that waits is locked until the commit, so no worker claims it before
- beside a job that runs, it adds a copy. That has the same payload and a fingerprint of its
  own, `hex(sha256(queue || payload || "#2"))`, then `"#3"`, up to 100. It is the only thing
  that makes copies, and every other producer insists on `hex(sha256(queue || payload))`.
  Nobody who claims a job, in Go or here, compares its fingerprint with its payload.

Two `process_torrent` jobs for the same torrents are the same only if both name them in the same
order and as often. In Rust a job names each once: `ProcessTorrentParams::info_hashes` is a
`JobTorrents`, which drops repeats, also those of a job that Go queued. The order stays.

The rule is one function in PostgreSQL, `ensure_process_torrent_jobs` of migrations 38, 43 and 45,
which Go and the functions of the batch queue can call too. It is only for the queue
`process_torrent`, and takes the payload as text, since the fingerprint comes from the text. It
runs with the rights of its caller, who needs `SELECT`, `INSERT` and `UPDATE` on at least one
column of `queue_jobs`. Everyone may execute it. `queue_pg` takes these rights away one at a time.

`QueueStore::ensure_jobs(jobs)` does the same in a transaction of its own, for changes that
are committed.

How many copies there can be depends on the workers, and not on how often a torrent changes, as a
copy that waits serves every later change. The function looks at the job and its copies in one
statement, which reads the queue first and then locks the rows one by one, while workers go on. It
adds a copy only if each of them ran at some moment of that statement. If N workers run the same
torrents at once, the next number is at most N + 1. Each number above that needs a job to end and
another one to be claimed within the statement (`State::a_number_needs_workers` in the model): one
worker that ends number 1 and claims number 2 just then gets the caller to add number 3.

So the 100 copies are used up only if the jobs that run together and those that are claimed during
one look are 100 in all. That takes about as many workers that run the same torrents, each on a
connection of its own, or a look that takes very long. If it ever happens, the function raises
`53400` with the fingerprint of the job, and the caller's transaction fails with all that it wants
to write. Then look for claims that hang: sessions that stay `idle in transaction` with a lock on
the rows of `queue_jobs` that have this payload.

A call always ends. If others keep adding the copy that it is about to add, it looks again, and
after 1,000 such rounds for one job it raises `QJ001`. Contention does not get there. A trigger on
`queue_jobs` that drops the insert without an error does.

What it does not promise: when the job runs, since a job that has failed waits for its next
try (see [below](#a-job-that-is-due-now)), and that only one job has a torrent. If number 1 has
ended while a copy waits, the next caller adds number 1 once more, which costs a run and nothing
else.

Calls don't deadlock with each other, nor with a worker of this crate. An insert waits for a
transaction that has added the same job, or has settled it, and is still open. Every call takes its
jobs in the order of their fingerprints, and the copies of each in the order of their numbers. And a
worker settles its job last, right before the commit, so it waits for nobody once others can wait for
it. A worker from before migration 45 settles first. Two such workers that split their jobs into
each other's can wait for each other, as can one such worker and a call that has added one of its
new jobs (`docs/dev/rust-rewrite/spec/job_splits.spock`). A split that includes the worker's own job
can still deadlock with a worker that settles first. PostgreSQL aborts one transaction and that job
can run again. A purge in Go or in `bitmagnet-graphql` can deadlock too:
its `DELETE` waits for the job that a worker has claimed, and that worker may want to add one that the
purge has just deleted, so PostgreSQL ends one of the two, and nothing is lost (`purge.rs` passes over
locked rows).

A transaction that has claimed one of the jobs itself has to say so, as the queue can't tell its own
lock from none. That is the last argument of the function, `claimed_fingerprint`: the job with this
fingerprint counts as one that runs, so a new one that is the same is a copy. Only `Held::end` passes
it, for the row that it holds. Whoever leaves it out loses the new job without an error. A claim on
another connection counts as a job that runs in any case.

The model is `docs/dev/rust-rewrite/spec/ensure_job.spock`. `tests/ensure_job` and
`tests/queue_pg/splits.rs` check each sentence above on PostgreSQL. The first also drives the code
through the steps of the model, with this queue or Go's as the one that runs the jobs.

### A job that is due now

Somebody who waits for the result, such as a user who asks for a new classification, doesn't mean
the next try in six hours. `ensure_jobs_due_now(transaction, jobs)` promises what
`ensure_jobs_after_commit` does, and that each job is due once the transaction has committed. It is
the same function in PostgreSQL with its last argument, `due_now`. Whoever leaves that out changes
nothing in a job that waits.

- A job that waits becomes what a new one would be: `pending`, with no retries, due now and with the
  priority of the caller's. An earlier time and a priority that comes first stay. It has to be
  `pending`, because a claim takes each of those before the first `retry`.
- A job that runs is left alone, and gets a copy, as without `due_now`.
- If another transaction holds the job that waits, there is a copy that is due. The other one may
  only want the job to be there, and leave it due in hours. That costs a run now and then, and such a
  lock counts towards the 100 copies, unlike in a call without `due_now`.
- Whoever asks for the same job meanwhile waits until the transaction ends. So it has to be short.

**It is only for what a person asks for.** New tries are right because somebody wants to know the
result now. A program that asked for them with each change would keep a job that always fails from ever
ending. It needs `UPDATE` on `status`, `retries`, `run_after` and `priority`, and a role that lacks one
of them gets `permission denied for table queue_jobs`. That holds for a crawler with the three rights
above, and for the worker's role in `testdata/roles`, which may not change `priority`. The owner of the
batch queue's functions may update the whole table, so there only the code says it: `assurance.toml`
names the one file that may have the call. It doesn't promise that the job
starts at once: those that come first are in front of it, and a worker has to be free. No program
calls it yet.

A statement of its own can't do this, neither before the function nor after it: if the crawler holds
the job, that statement passes it over, and the function takes it as it is. The model is
`docs/dev/rust-rewrite/spec/job_due_now.spock`, and `tests/ensure_job/due_now.rs` has a case for each
sentence.

Still outstanding before Go queue retirement: guarded single-consumer deployment
wiring for the batch image, bounded multi-worker orchestration for queues that
require concurrency greater than one, and deployment metrics plumbing. Go still
[cleans up](#cleaning-up-finished-jobs).

## The worker loop

`worker::work` decides when a worker claims, waits, cleans up and stops. A queue supplies
what differs, as a `QueueWork`: which job to claim, what the handler does with it, and
whether a refused job is remembered. The batch worker and the `process_torrent` worker
run on it.

- There is one claim, and it asks for the stop first. A stop drops a claim that is
  on its way, so no job starts after it.
- After a poll that found nothing, a database error, or a refusal that the queue
  could not remember, the next poll waits for the check interval. No database error
  ends the worker. Each is logged and counted in
  `bitmagnet_queue_worker_database_errors_total{queue}`, which is what shows an
  outage now that the program no longer restarts. A program that cannot connect when
  it starts still exits with 1.
- When PostgreSQL refuses a settle, the claim rolls back, and the job is back as it was,
  in front of the others. The loop asks the queue to remember it, as after an abstention
  (`QueueWork::refused`), and goes on with the next one at once. No try is counted. It
  does not ask if PostgreSQL gave no answer, ended the session (`FATAL`) or lacks
  something itself (SQLSTATE class 53, but for 53400): the next job would fare no
  better, so the loop pauses. Its log line has the job's ID and the SQLSTATE.
- Before a handler runs, the worker commits a note about it on a second connection
  (`queue_job_starts`, migration 46), and the settle removes it. If a claim finds the
  note of another claim, that one is gone, as it would still hold the row: its process
  has died. The job then pauses, for ten minutes the first time and twice as long each
  time after that, up to a day. It stays as it was, and no try is counted. The loop
  goes on with the next job at once. It logs an error with the job's ID, and
  `bitmagnet_queue_worker_job_lost_claims{queue,job_id}` shows how many claims of the job
  were lost since its last settle. The number is from the table, as each new process would
  count from one. A worker shows it until it settles the job itself, so with several of
  them one can show a job that another has done. Such a job never fails by itself, so
  somebody has to look at one whose number grows. Asking for the job once more ends its
  pause, and the next one is longer all the same.
- A worker that is alive takes its note back when it gives a job up. At a stop, and when the
  handler leaves the job, that is one commit with the claim. After a settle that failed it
  uses another connection, and removes only its own note, as another may have the job by
  then. It has half a second for that. If it can't, the job pauses once
  for nothing, and the log says so. If the note can't be written, the handler doesn't run,
  and the poll counts as failed.
- After a stop a job has the grace left, for its handler and its settle. A settle that
  has begun by then gets half a second more, so a stop takes up to a second longer than
  the grace. Then the
  claim rolls back. The worker logs a warning with the job's ID, counts it in
  `bitmagnet_queue_worker_dropped_jobs_total{queue}`, and exits with 0. The process
  ends soon after, so a scrape can miss that count. If the job's `COMMIT` was on its
  way, it may still get through, and the job is settled.

A claim that the database never answers still hangs until a stop. The batch worker
has no health check that would show it.

## Cleaning up finished jobs

A finished job stays for its `archival_duration`, and is then deleted. One cleaner does that for all
queues. Go's queue server has always done so, whatever queues it is given. A Rust worker does it if
its program passes a `Cleanup` to `worker::work`: the batch worker does with `--cleanup`
(`BITMAGNET_QUEUE_CLEANUP=true`), which is off by default. The program decides nothing else.

**Which jobs.** `processed` and `failed` ones whose time is up: `now() - ran_at > archival_duration`,
with PostgreSQL's clock. At the exact moment a job stays. One without a `ran_at`, which was finished by
hand, counts from the later of `run_after` and `created_at`. A job that somebody has locked is left
for a later sweep. Go has the same rule in a statement of its own.

**Who still needs one.** No worker. They claim `pending` and `retry` jobs only, and only those keep
a second job with the same fingerprint out. So a worker that did not hear whether its job was
settled loses nothing here ([#52](https://github.com/dashed/bitmagnet/issues/52)): the job is either
waiting, and stays, or finished. Finished jobs are read by the queue's pages and metrics, and by
`bitmagnet-writeset-replay`, which can go back as far as they are kept.

**Who may.** Rust's rule is in `public.queue_delete_overdue_jobs()`, which takes no arguments and
deletes at most 1,000 jobs. So the worker's role needs `EXECUTE` on it, and no `DELETE`. The tests run
it with the rights in `testdata/roles/process_torrent_batch.sql`.

**When.** A sweep starts with the worker, and then ten minutes after the last one has ended. It deletes
batch after batch, each in a transaction of its own, until one is not full. Between two batches the
worker takes a job, if there is one. An idle worker sweeps in its pause. A long job makes a sweep
wait, for up to the job timeout.

**What goes wrong.** A batch may take half of the shutdown grace, and at least a second. If it fails or
takes longer, the next sweep is ten minutes later. Nothing has to be repaired, also if it is unknown
whether a batch was committed: the next sweep finds what is left. A stop drops the batch. The worker
does not wait for it, and PostgreSQL rolls it back.

**What shows it.**

| Metric | |
| --- | --- |
| `bitmagnet_queue_cleanup_last_success_timestamp_seconds` | When a sweep last got through, also if there was nothing to delete. 0 until one has. Go has it too |
| `bitmagnet_queue_cleanup_oldest_overdue_seconds` | By how much the most overdue job was late when that sweep deleted it. Up to ten minutes is normal |
| `bitmagnet_queue_cleanup_deleted_jobs_total` | |
| `bitmagnet_queue_cleanup_failures_total{outcome}` | Batches that were `rolled_back`, that `timed_out`, or whose outcome is `unknown` |

The first one is what to alert on: no success for half an hour means that nobody cleans up. It has to
cover a series that is missing or 0 as well.

**If `timed_out` goes up every ten minutes**, the worker may well clean up, but the table is too large for
one look, or PostgreSQL is too slow. The last batch of a sweep looks through all of `queue_jobs`, as no
index fits a rule in which each job has its own duration. With 2 million finished jobs (580 MB, in
memory) that took 2.3 to 3.5 s on a busy machine, and the limit is 10 s with the default grace. Beyond
it, full batches still go, some sweeps later than they should, but no sweep gets through and
`last_success` stays where it was. Raise `--shutdown-grace-seconds`, or delete finished jobs by hand.
There is no index for this because it would cost every settle a write, and it is far off: a job has up
to 100 torrents by default, so 2 million jobs are up to 200 million torrents within the 7 days.

### From Go to Rust, and back

Go stays the cleaner until a Rust worker is deployed that has the setting on. **While that worker is not
running, nobody cleans up.** Two cleaners at once do no harm, as each leaves what the other has. So
turn the next one on first, and the last one off once the next one has swept:

1. Apply the migration `queue_delete_overdue_jobs`, and give the worker's role `EXECUTE` on the function.
2. Start the worker with the setting on. Go still cleans up.
3. Wait until the worker's `last_success` is over 0 and has moved on once more, ten minutes later. An
   image without this setting never gets there. **If `failures_total` went up meanwhile, leave Go's on**,
   above all with `timed_out`: a batch of Go's may take a minute, so it gets through a larger table than
   Rust's does with the default grace.
4. Turn Go's queue server off. It has no setting for the cleanup alone, so its queues must have moved
   before.

The way back is the same: start Go's queue server, wait until its `last_success` is over 0, and then
turn the setting off. A Go image from before this metric does not show it. Its first sweep is at the
start.

`docs/dev/rust-rewrite/spec/queue_cleanup.spock` is the model of this, and drives both real cleaners.

## Role-to-operation mapping and deployment drift detection

Every queue worker, ordinary producer, and authorized `due_now` caller has a minimal PostgreSQL role
definition in `testdata/roles/`:

| Role file | Principal | Queue / capability privileges | Mapped paths | Refused operations (PostgreSQL) |
| --- | --- | --- | --- | --- |
| `testdata/roles/process_torrent_batch.sql` (`{runtime}`) | `bitmagnet-process-torrent-batch` | `USAGE ON SCHEMA public`; `EXECUTE` on 13 `SECURITY DEFINER` functions (`process_torrent_batch_claim_job`, `process_torrent_batch_settle_{processed,retry,failed}`, `process_torrent_batch_select_page`, `process_torrent_batch_enqueue_plan`, `process_torrent_batch_status_counts`, `queue_delete_overdue_jobs`, and 5 `process_torrent_batch_queue_job_*` note calls). Zero direct table privileges. | Claim, settlement (migration 47 retry-transition checks), page selection, child/continuation enqueue, lost-claim notes, overdue cleanup (`--cleanup`), queue-depth metrics scrape | All direct `SELECT`/`INSERT`/`UPDATE`/`DELETE`/`TRUNCATE` on `queue_jobs`, `queue_job_starts`, `torrents`, `torrent_contents`, `bloom_filters`, `deleted_torrents` (`42501`); direct `ensure_process_torrent_jobs` (`42501`); cross-queue claim/settle/notes (`P0002`); illegal retry resets/jumps (`22023`); non-canonical page/plan parameters (`22023`); `SET ROLE {owner}` (`42501`); DDL (`42501`) |
| `testdata/roles/process_torrent_batch.sql` (`{owner}`, `NOLOGIN`) | Owner of all 24 batch/cleanup/note functions | `USAGE` on `public` and `public.queue_job_status`; `SELECT` on `torrents`, `torrent_contents`; `SELECT, INSERT, UPDATE, DELETE` on `queue_jobs`, `queue_job_starts` | Executes `SECURITY DEFINER` bodies for batch claim/settle/select/enqueue/metrics, `queue_delete_overdue_jobs()`, and both queues' migration-46 note functions | `NOLOGIN`; runtime roles cannot `SET ROLE {owner}` (`42501`); all `SECURITY DEFINER` functions pin `search_path = pg_catalog, pg_temp` and revoke `PUBLIC` `EXECUTE` |
| `testdata/roles/process_torrent.sql` (`{runtime}`) | `bitmagnet-process-torrent-worker` | `SELECT, INSERT, UPDATE (status, retries, ran_at, error, run_after)` on `queue_jobs`; `EXECUTE` on 5 `queue_job_*` note functions; table/column grants for classification & blocking (see `bitmagnet-processor/CONTRACT.md`) | Claim, settlement, split enqueue (`ensure_process_torrent_jobs` with `due_now => false`), lost-claim notes, classification persistence, stale `torrent_contents` delete, torrent delete + bloom-filter blocking; metrics are in-process | `DELETE`/`TRUNCATE` on `queue_jobs`, `UPDATE` on `queue`/`payload`/`fingerprint`/`priority`/`max_retries`, `due_now => true` retry reset, all `process_torrent_batch_*` / `queue_delete_overdue_jobs` / `ingest_shadow_*` / `queue_job_*_for` functions, direct `queue_job_starts` access, `torrent_tags` / `reprocess_batch_requests` writes, DDL (`42501`); cross-queue note calls (`P0002`) |
| `testdata/roles/dht_crawler.sql`, `dht_crawler_blob_only.sql` (`{runtime}`) | `bitmagnet-dht-crawler-app` (ordinary producer) | `SELECT, INSERT, UPDATE (run_after)` on `queue_jobs` (plus torrent/source/blocking grants) | Ordinary `ensure_process_torrent_jobs(..., due_now => false)` in save transaction (locks waiting job via `UPDATE (run_after)`, adds copy if running) | `ensure_process_torrent_jobs(..., due_now => true)` retry reset (`42501`); `UPDATE` on `status`/`retries`/`priority`/`queue`, `DELETE`/`TRUNCATE` on `queue_jobs`; all worker/batch/cleanup/note/shadow functions; `queue_job_starts`; DDL (`42501`) |
| `testdata/roles/api_import.sql` (`{runtime}`) | `bitmagnet-api` `/import` & CLI importer (ordinary producer) | Column-scoped `SELECT (fingerprint, status, run_after)`, `INSERT (...)`, `UPDATE (run_after)` on `queue_jobs` (plus import table grants) | Ordinary `ensure_process_torrent_jobs(..., due_now => false)` in import transaction | Same as crawler ordinary producer, plus `DELETE ON torrents` (`42501`) |
| `testdata/roles/api_changes.sql` (`{runtime}`) | `bitmagnet-api` mutation & reprocess pool (authorized `due_now` caller) | `SELECT, INSERT, DELETE, UPDATE (status, retries, run_after, priority)` on `queue_jobs`; `SELECT, INSERT` on `reprocess_batch_requests`; `EXECUTE` on `ensure_process_torrent_jobs(...)` | User-requested `ensure_jobs_due_now` (resets waiting retry job to `pending`, `retries = 0`), queue purge (`DELETE`), durable batch reprocess receipt insert | Settlement tampering (`UPDATE` on `ran_at`/`error`/`queue`/`payload`), receipt mutation/deletion (`UPDATE`/`DELETE` on `reprocess_batch_requests`), prohibited deletions (`torrent_contents`, `torrent_hints`, `torrents_torrent_sources`, `deleted_torrents`, `bloom_filters`), all worker/batch/cleanup/note/shadow functions, `queue_job_starts`, DDL (`42501`) |
| `bitmagnet-rs/crates/bitmagnet-api/rights.sql` (`bitmagnet_api`) | `bitmagnet-api` read-only pool | `SELECT` on `queue_jobs` (and read tables) | Queue inspection reads only | Direct `INSERT`/`UPDATE`/`DELETE` on `queue_jobs`, `ensure_process_torrent_jobs` (`due_now` false or true), all worker/batch/cleanup/note/shadow functions, DDL (`42501`) |

Note on sequencing with [#295](https://github.com/dashed/bitmagnet/issues/295): while Go's
`process_torrent` handler still coexists, `process_torrent.sql` and the ordinary producer roles
retain `INSERT` (and for `process_torrent.sql`, `UPDATE` on claim/settle columns) on `queue_jobs`
because `ensure_process_torrent_jobs` runs `SECURITY INVOKER` and `process_torrent` claims/settles
directly. #295 tracks replacing direct `queue_jobs` writes with queue-scoped `SECURITY DEFINER`
capabilities once Go's handler is retired.

### Detecting grant drift in deployment (read-only)

Inspect a live deployment without issuing any `GRANT`, `REVOKE`, or `ALTER` by running these
read-only catalog queries and comparing the result against a freshly migrated disposable database
initialized with the `testdata/roles/*.sql` files:

```sql
-- 1. Effective table, column, and function privileges for all deployed worker/producer roles
--    (same catalog query as testdata/roles/rights.sql). Replace the array with deployed role names.
SELECT rights.what, quote_ident(roles.rolname) AS whose
FROM (
  SELECT format('%s ON %s', acl.privilege_type, class.oid::regclass) AS what, acl.grantee
  FROM pg_class AS class, aclexplode(class.relacl) AS acl
  UNION ALL
  SELECT format('%s (%I) ON %s', acl.privilege_type, attribute.attname, attribute.attrelid::regclass),
         acl.grantee
  FROM pg_attribute AS attribute, aclexplode(attribute.attacl) AS acl
  UNION ALL
  SELECT format('EXECUTE ON FUNCTION %s', function.oid::regprocedure), acl.grantee
  FROM pg_proc AS function, aclexplode(function.proacl) AS acl
  WHERE acl.grantee <> function.proowner
) AS rights
JOIN pg_roles AS roles ON roles.oid = rights.grantee
WHERE roles.rolname = ANY(ARRAY[
  'BATCH_OWNER', 'BATCH_WORKER', 'TORRENT_WORKER',
  'DHT_CRAWLER', 'API_IMPORT', 'API_CHANGES', 'API_READER'
])
ORDER BY rights.what, whose;

-- 2. Verify SECURITY DEFINER hardening and PUBLIC revocations (must return 0 rows).
SELECT p.oid::regprocedure::text AS unsafe_definer
FROM pg_proc AS p
WHERE p.prosecdef AND p.pronamespace = 'public'::regnamespace
  AND (NOT coalesce('search_path=pg_catalog, pg_temp' = ANY(p.proconfig), false)
       OR has_function_privilege('public', p.oid, 'EXECUTE'))
ORDER BY 1;

-- 3. Verify internal queue-parameterized helpers and queue tables are not open to PUBLIC
--    (must return 0 rows).
SELECT p.oid::regprocedure::text AS exposed_helper
FROM pg_proc AS p
WHERE p.pronamespace = 'public'::regnamespace
  AND (p.proname = 'queue_job_note_queue' OR p.proname LIKE 'queue_job_%_for')
  AND has_function_privilege('public', p.oid, 'EXECUTE')
UNION ALL
SELECT format('%s ON %s (PUBLIC)', acl.privilege_type, c.oid::regclass)
FROM pg_class AS c, aclexplode(c.relacl) AS acl
WHERE c.relnamespace = 'public'::regnamespace
  AND c.relname IN ('queue_jobs', 'queue_job_starts', 'reprocess_batch_requests')
  AND acl.grantee = 0
ORDER BY 1;

-- 4. Verify function ownership of batch/cleanup/note capabilities matches the NOLOGIN owner role.
SELECT p.oid::regprocedure::text AS function_sig, p.proowner::regrole::text AS owner
FROM pg_proc AS p
WHERE p.pronamespace = 'public'::regnamespace
  AND (p.proname LIKE 'process_torrent_batch_%'
       OR p.proname LIKE 'queue_job_%'
       OR p.proname = 'queue_delete_overdue_jobs')
ORDER BY 1;

-- 5. Verify no deployed runtime/owner role is superuser, inherits unexpectedly, or belongs to
--    unexpected parent roles (must return 0 rows for privileged flags / unexpected memberships).
SELECT r.rolname, r.rolsuper, r.rolcreaterole, r.rolcreatedb, r.rolreplication, r.rolbypassrls,
       r.rolcanlogin, r.rolinherit,
       array_remove(array_agg(m.roleid::regrole::text ORDER BY m.roleid), NULL) AS member_of
FROM pg_roles AS r
LEFT JOIN pg_auth_members AS m ON m.member = r.oid
WHERE r.rolname = ANY(ARRAY[
  'BATCH_OWNER', 'BATCH_WORKER', 'TORRENT_WORKER',
  'DHT_CRAWLER', 'API_IMPORT', 'API_CHANGES', 'API_READER'
])
GROUP BY r.oid, r.rolname, r.rolsuper, r.rolcreaterole, r.rolcreatedb, r.rolreplication,
         r.rolbypassrls, r.rolcanlogin, r.rolinherit
ORDER BY r.rolname;
```
