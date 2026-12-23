# Models of the Rust rewrite

Models of the parts of the `process_torrent` handoff ([#16](https://github.com/dashed/bitmagnet/issues/16))
where the order of steps matters. Most are written in [Spock](https://github.com/leostera/spock) 0.18.
[The worker's own loop](#the-workers-loop) is in TLA+, checked by
[Everystate](https://github.com/mattzcarey/everystate) 0.4.6.

```sh
spock check docs/dev/rust-rewrite/spec
```

Every model is graded against its `expect`. A `bug_` model breaks the design on purpose and must
fail, which shows that the rule can catch it. A `known_limit_` model reproduces a documented limit.

| Spec | Question | Answer in the model |
| --- | --- | --- |
| `queue_ownership.spock` | Does some consumer settle every kind of job through the rollout and back, in any order the guards allow? | Yes, once a rejected TMDB key is replaced |
| `sole_settlement.spock` | Can carving, splitting, a retry or a crash lose a torrent, or fail a good one? | No, with 3 torrents and up to 2 crashes |
| `queue_standby.spock` | Does Go on standby leave the worker its jobs until the lag has passed, and settle every job if the worker is gone? | Yes, with a lag of 3 ticks |
| `both_workers.spock` | With Go and the worker on one queue, does each job settle once, written, whoever fails, disconnects or dies? | Yes, while both skip locked rows |
| `same_torrent.spock` | With two jobs for one torrent, one in each worker, does the torrent keep one content row? | **No.** See [below](#two-jobs-for-one-torrent) |
| `batch_queue.spock` | Does a `process_torrent_batch` job queue every torrent it selected, and end? | Yes in Rust. **No in Go,** if one of its jobs is already waiting. See [below](#a-batch-that-meets-a-waiting-job) |

## What CI has to run

A tool can pass although it checked less than it should: `spock test` passes without a `test` block,
Cargo and Go pass when a filter matches nothing, and `spock trace` accepts a recording that stops
early. So `campaigns.txt` lists each model, chart, driver, recorded run and generated campaign, and
how it must end. The last step of a job compares that with what the tools reported, and fails if

- a line did not run, or ended in another way: another rule, another step, fewer runs
- something ran that has no line, or ran twice
- a tool or a recording was missing or broken

**To add a model, a `test` block, a chart or an Ephyra property, add its line to `campaigns.txt`.**
Without it the job fails, and prints the line and the section that it goes in. A `drive-*.sh` that no
`test` block starts fails the job too, and so does a `traces_...` model that no `trace` line names. A
pull request that takes a line out, or changes one, gets a warning that shows it.

```sh
docs/dev/rust-rewrite/spec/campaigns.py models    # the same check for one kind; also charts, traces, drivers
docs/dev/rust-rewrite/spec/campaigns_test.py      # the verdict on real reports with one thing wrong
```

In these two jobs, Cargo and Go start each test binary through `ran.sh`, which fails if no test ran.

| Contract | Code it is about | Model or generator | Driver or reader | What runs it |
| --- | --- | --- | --- | --- |
| Go on standby | `internal/queue/server` | `queue_standby.spock` | `drive-go-queue.sh`, `spock_drive_integration_test.go` | `campaigns.py drivers` |
| Both workers, and one torrent | `internal/queue/server`, `internal/processor`, `bitmagnet-queue`, `bitmagnet-processor` | `both_workers.spock`, `same_torrent.spock` | `drive-both-workers.sh`, `spock_both_drive_integration_test.go`, `worker_pg/beside_go.rs` | `campaigns.py drivers` |
| A sole worker | `bitmagnet-processor` | `sole_settlement.spock` | `SpecTrace` in `worker_pg.rs` | `cargo test --test worker_pg`, then `campaigns.py traces` |
| The worker's loop | `bitmagnet-processor` | `worker_loop/`, schedules in `worker_pg/worker_loop.rs` | `worker_pg/worker_loop.rs` | `campaigns.py charts`, `cargo test --test worker_pg` |
| Whole jobs | `internal/processor`, `bitmagnet-processor` | `job_parity/scenario.rs` | `job_parity/main.rs`, `internal/processor/processortest` | `cargo test --test job_parity` |
| Parsers and classifier | `internal/classifier`, `bitmagnet-classifier` | `bitmagnet-live-parity/src` | `live_parity.rs` | `cargo test --test live_parity`, in the job `live-go-parity` |
| Batches | `internal/processor/batch/queue`, `bitmagnet-queue`, migration 37 | `batch_queue.spock` | no driver yet; one fixed case each in Go and in `queue_pg.rs` | `campaigns.py models`, `go test`, `cargo test --test queue_pg` |
| Who owns the queue | none: design only | `queue_ownership.spock` | none | `campaigns.py models` |

A change to any of these files, or to a migration, starts both jobs whole. There is no selection
within a job.

What this does not show:

- A test that no step runs. A new Ephyra test needs its step in the workflow before it can be missed.
- Where a driver that must diverge does so. `spock test` 0.18 reports only that it did, and after how
  many steps, which the job prints. It must have taken at least one step first.
- That a recorded run is complete, beyond its number of lines.

## What the broken variants show

- **Go off before sole, or sole off before Go is back:** the queue has no full consumer.
- **A worker image that ignores the sole switch:** a guard that reads only the setting passes, and
  the queue is still not served. Check the worker's startup line.
- **Split jobs inserted outside the settling transaction:** a crash between the two loses every torrent.
- **Splitting a job of one torrent:** the new job has the fingerprint of the row being settled, so
  `ON CONFLICT DO NOTHING` skips the insert and the torrent is lost. Such a job must fail instead.
- **A standby that ignores the lag, or a claim that ignores row locks:** Go takes jobs the worker
  should have, or is working on.
- **Either side claiming a row the other has locked:** both work on the job, and it settles twice.
- **Publishing the retry job after the settle:** a crash between the two loses the carved torrents.

## Checking the real worker

With `SPOCK_TRACE_DIR` set, the sole-mode tests in `worker_pg.rs` record what the database holds
after each poll: the active jobs and their failed runs, the torrents that failed jobs name, and the
torrents whose associations changed. `campaigns.py traces` then asks whether `sole_settlement.spock`
allows each run.

```sh
SPOCK_TRACE_DIR=/tmp/traces cargo test -p bitmagnet-processor --test worker_pg -- \
  --ignored --test-threads=1
docs/dev/rust-rewrite/spec/campaigns.py traces /tmp/traces
```

It also checks that models of broken workers refuse some of the runs, and that the model of the
worker refuses a run in which one fact was changed. Without that, a recording too partial to show a
rule would pass unnoticed. CI runs both in the PostgreSQL job. A run is recorded once: the tests fail
if the folder already holds it, so an old recording cannot stand in for a new one.

## Driving the real Go queue server

`spock test` picks steps from `queue_standby.spock`, such as a tick, a poll or a restart. For each
one, `drive-go-queue.sh` runs Go's own `handleJob` on PostgreSQL and reports the rows and the
claims counter, which must be what the model allows. It needs a server it can create a database on:

```sh
POSTGRES_DSN='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable' \
  spock test docs/dev/rust-rewrite/spec
```

The driver moves `run_after` back instead of waiting, and a tick is 5 minutes, so the default lag of
15 minutes is 3 ticks. The `bug_` tests break the lag and the worker's lock on purpose and must fail.
CI runs this in the PostgreSQL job.

## Driving both real workers together

`both_workers.spock` is the queue as production runs it. For each step that `spock test` picks,
`drive-both-workers.sh` has one of the two real workers take it, on the same PostgreSQL database:

- **Go:** `handleJob` with the real `process_torrent` handler, processor and classifier.
- **Rust:** `ProcessTorrentWorker::run_once` in a process of its own
  (`tests/worker_pg/beside_go.rs`).

Neither worker's code is changed for this. Go waits before its handler starts, and Rust waits where
the classifier first asks for content, so both can be in the middle of a job at once. From there a
step can let the job end, let it fail, cut the claim's connection, or kill the Rust process with
SIGKILL.

After every step the database must match the model. The driver asks PostgreSQL which rows are locked,
which torrents have their content row, and each job's status, retries and `run_after`. Only two
things come from the workers: which of them settled a job, and which jobs the worker has refused.

The `bug_` tests misconfigure one side and must fail. They mean something only when `both_workers`
passes in the same run, because a broken worker fails all four.

### Two jobs for one torrent

Each worker reads a torrent and its rows in `torrent_contents`, classifies it, and then writes: it
deletes the rows it saw and inserts its own. The claim locks the job, and nothing locks the torrent.
So if the torrent changes between the two reads, it can end with two rows:

1. One worker claims a job and reads the torrent.
2. An import adds a hint to the torrent, and queues a job for it.
3. The other worker claims that job, reads the hint, and writes its row.
4. The first worker writes the row for what it read. It has not seen the new row, so both stay.

One Go process alone is safe, because it runs one `process_torrent` job at a time. So is one worker.
The torrent keeps both rows until it is processed again. If both rows have a content match, the
worker cannot tell which one Go would reuse, and can refuse that job.

`drive-both-workers.sh same-torrent` takes the steps of `same_torrent.spock` with the real workers,
which stop at their first request to TMDB, between the read and the write. They match the model, two
rows included, and `known_limit_the_real_workers_leave_two_rows` keeps that on record. The model
also says what a fix needs:

- **Both workers have to change.** With one of them, there are still two rows.
- **To keep one row,** a write has to lock the torrent and delete all its other rows, not only those
  it saw. The older answer can still win.
- **To keep the newer answer too,** a worker has to lock the torrent before it reads, until it has
  written.

## A batch that meets a waiting job

A batch job queues one `process_torrent` job for each page of torrents, and one job for the next
chunk. One statement inserts them all, before the batch job settles. `queue_jobs` allows one active
row per fingerprint, and a page's fingerprint does not say which batch asked for it. So one job left
over from an earlier batch, such as one that waits for its retry, fails the whole statement:

1. A batch queues its pages. All of them run, but one fails and waits for its retry.
2. Someone asks for the same torrents again.
3. The new batch job meets the waiting job, and none of its pages are queued.
4. It runs three times in all. If the job still waits, the batch job fails, and the pages of this
   chunk and of every later one are never queued.

Go does this, and `TestKnownLimitALeftoverJobDropsTheRestOfABatch` runs it with Go's handler. One
batch alone loses nothing there, even if its process is killed. But if that happens between the
insert and the settle, its job runs again, meets its own jobs, and can end as `failed` with all its
work queued.

Rust differs on purpose. Since migration 37 its insert skips a job that is already active, as the
insert of a retry job for failed torrents does in both. `skips_active` is that design: nothing is
dropped and no batch job fails, with two batches of four pages and up to two crashes.
`a_leftover_job_does_not_stop_the_rest_of_a_batch` in `queue_pg.rs` is the same history with the real
handler and consumer.

What skipping gives up is in `known_limit_a_running_job_is_enough`. A page whose job is running when
the request comes is not run again, so a change made after that job read its torrents waits for the
next request.

The model leaves out changed flags and pages that overlap only in part. Those give different
fingerprints, so they don't conflict. A torrent that arrives between the two batches shifts the pages
after it, so Go's limit matters most when a request is repeated soon.

## The worker's loop

`worker_loop/WorkerLoop.tla` models what the worker does between and around jobs: polls, the
exclusion list, the timed flush of blocked hashes, shutdown, a kill and a restart. Its header lists
who writes each variable in the code.

```sh
docs/dev/rust-rewrite/spec/campaigns.py charts
```

| Rule | In the model |
| --- | --- |
| A deleted torrent's hash is in the filter or on its way there | Holds, unless the process is killed or its last flush fails, as in Go |
| An exit that reports success leaves no hash in memory | Holds |
| The loop sleeps before it takes a job that it has just refused | Holds |
| No poll after a stop, and a stop always ends the loop | Holds |
| A blocked hash reaches the filter while the worker runs | Holds |
| A good job is settled | Holds until refused jobs fill the exclusion list (1,024) |

```mermaid
stateDiagram-v2
  state "The process is alive" as s0 {
    s1: The worker looks for the next job
    s2: The worker makes its last flush
    s3: The worker saves the blocked hashes
    s4: The worker sleeps until the next check
    s5: A job is running
  }
  s6: The process was killed, and the hashes in memory are gone
  s7: The worker stopped, and reported that its last flush failed
  s8: The worker stopped, and every blocked hash is saved
  [*] --> s1
  s1 --> s2: it is told to stop
  s1 --> s3: a flush is due
  s1 --> s4: no job is due
  s1 --> s5: a job is due
  s2 --> s7: the flush fails
  s2 --> s8: the flush commits, or nothing was pending
  s3 --> s1: the flush ends
  s3 --> s2: the flush ends, and it was told to stop
  s3 --> s4: the flush ends
  s4 --> s1: the check interval ends
  s4 --> s2: it is told to stop
  s4 --> s3: a flush is due
  s5 --> s1: the worker refuses the job, and excludes it or the job fails, and is retried later or the job is processed
  s5 --> s2: the grace of a stop ends, and the job stays queued
  s5 --> s4: the worker refuses the job, and its exclusion list is full
  s6 --> s1: it starts again
  s7 --> s1: it starts again
  s8 --> s1: it starts again
  s0 --> s6: the process is killed
  classDef blue fill:#c3e0ff
  classDef orange fill:#f0d3bf
  classDef pink fill:#ffcbe6
  class s1 blue
  class s2 orange
  class s3 blue
  class s4 blue
  class s5 blue
  class s6 pink
  class s7 pink
  class s8 pink
```

The chart is `blocked_then_full_list.cfg` through `view.py`. Steps inside a job are not drawn.

### Driving the real worker

`worker_pg/worker_loop.rs` runs the real worker on PostgreSQL, stops it, starts it again, and asks
Everystate whether `WorkerLoopTrace.tla` allows what was recorded. [Ephyra](https://github.com/datadog-labs/ephyra)
picks the jobs, which flushes fail and when SIGTERM arrives, and shrinks a schedule that is refused.
The rows, the torrents and the filter are read back from the database after each run.

```sh
cargo test -p bitmagnet-processor --test worker_pg -- --ignored --test-threads=1 worker_loop
```

- `the_workers_loop_follows_its_model` runs 60 generated schedules. `EPHYRA_SEED` picks others, and
  a failure prints an `EPHYRA_REPLAY` token.
- `the_hard_cases_follow_the_model` runs six fixed ones, and fails if a run misses its hard case.
- `an_altered_run_is_refused` changes four recorded runs. Each must be refused at the altered step.

It found that the worker beside Go forgot the oldest entry of a full exclusion list and polled at
once, so with more refused jobs than the list holds it claimed them in a loop. The shortest case is
two refused jobs and a list of one.

## Comparing whole jobs with Go

The models say who runs a job and when. What a job writes has no model, because there Go's own code
is the specification. `bitmagnet-live-parity/tests/job_parity` compares the two directly. For each
job that [Ephyra](https://github.com/datadog-labs/ephyra) generates, Go's real handler runs it on one
database and the real worker on another with the same rows. Both ask the same stand-in for TMDB. Then
these must be the same:

- every row in the tables that a job can touch, read back from PostgreSQL
- the job's error, and the retry job
- what each side asked TMDB

A job has up to three torrents, with importer hints, earlier rows, files and tags. It can ask for a
rematch, turn each classifier flag on or off, name torrents that are gone or name one twice, and
have an importer's priority. TMDB can fail or send a bad date. In 40% of the jobs the worker runs
with `--sole`.

The worker may refuse a job only where its contract gives a reason, and then nothing may change.
With `--sole`, each torrent must be as Go leaves it, or untouched and waiting in a job. A worker that
refuses too much fails the test, and so does a run that misses one of the situations it is for.

```sh
go test -tags integration -c -o /tmp/joboracle ./internal/processor/processortest
cd bitmagnet-rs
BITMAGNET_JOB_ORACLE=/tmp/joboracle \
  POSTGRES_DSN='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable' \
  cargo test -p bitmagnet-live-parity --test job_parity -- --ignored --nocapture
```

`EPHYRA_TESTS` sets the number of jobs and `EPHYRA_SEED` picks others. CI runs 1,500 of them in the
PostgreSQL job.

One difference is left as it is: Go cuts a film's runtime to 16 bits, and the worker stores what TMDB
says, so they differ above 65,535 minutes.

Production runs an older Go release line (`go-queue-handoff-p0-342b86e0`). With `databasetest` and
`processortest` copied there, its oracle builds unchanged and commits the same as the worker, checked
by hand on 16,000 jobs. The exception is the word positions in `tsv` for a title that is already
stored: that line reads the title's attributes in no fixed order, which `509daebb` fixed here.

## Reading the standby counter

Rollout step 5 ends when `bitmagnet_queue_jobs_claimed_total{mode="standby"}` shows that Go is no
longer needed. The model has two limits to keep in mind:

- **It restarts at zero with the process.** Look at its increase over the 7 days, not at its value.
- **A standby claim doesn't show that the worker skipped the job.** Go also takes a backlog that the
  worker hasn't reached.

## What the models leave out

- `spock check` checks the design, not the code. The recorded runs check the Rust worker, but only
  on the cases those tests set up. In `queue_standby.spock` the worker beside Go is a stand-in that
  takes the same row locks.
- `both_workers.spock` has three jobs of one torrent each, and `same_torrent.spock` one torrent, whose
  jobs all succeed. Their driven runs interleave whole steps: a claim, the work and a settle. TMDB knows no title there, and "down"
  is an error that the driver returns. In the model, a worker that hangs keeps its job locked. Its
  10-minute job timeout, which the model leaves out, ends that.
- Only `queue_standby.spock` and `both_workers.spock` have time, in whole ticks. Whether 15 minutes is the right lag is not
  modelled.
- `queue_ownership.spock` treats each switch as one step. In `sole_settlement.spock` a persist never
  fails, and there is one worker and no Go beside it.
- `WorkerLoop.tla` has at most four jobs, a list of one and one retry. It assumes that the cool-off
  outlasts a poll, and it has no second consumer. The driven runs use an exclusion that never
  expires, stop the worker with a signal's future rather than a signal, and do not kill it.
- The whole-job comparison runs one job at a time, on the default workflow, and its TMDB answers are
  made up. It generates no job of more than three torrents, and only short file lists.
