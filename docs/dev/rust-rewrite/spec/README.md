# Spock models of the Rust rewrite

Models of the parts of the `process_torrent` handoff ([#16](https://github.com/dashed/bitmagnet/issues/16))
where the order of steps matters. They are written in [Spock](https://github.com/leostera/spock) 0.18.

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

## What the broken variants show

- **Go off before sole, or sole off before Go is back:** the queue has no full consumer.
- **A worker image that ignores the sole switch:** a guard that reads only the setting passes, and
  the queue is still not served. Check the worker's startup line.
- **Split jobs inserted outside the settling transaction:** a crash between the two loses every torrent.
- **Splitting a job of one torrent:** the new job has the fingerprint of the row being settled, so
  `ON CONFLICT DO NOTHING` skips the insert and the torrent is lost. Such a job must fail instead.
- **A standby that ignores the lag, or a claim that ignores row locks:** Go takes jobs the worker
  should have, or is working on.
- **Publishing the retry job after the settle:** a crash between the two loses the carved torrents.

## Checking the real worker

With `SPOCK_TRACE_DIR` set, the sole-mode tests in `worker_pg.rs` record what the database holds
after each poll: the active jobs and their failed runs, the torrents that failed jobs name, and the
torrents whose associations changed. `check-traces.sh` then asks whether `sole_settlement.spock`
allows each run.

```sh
SPOCK_TRACE_DIR=/tmp/traces cargo test -p bitmagnet-processor --test worker_pg -- \
  --ignored --test-threads=1
docs/dev/rust-rewrite/spec/check-traces.sh /tmp/traces
```

The script also checks that models of broken workers refuse some of the runs. Without that, a
recording too partial to show a rule would pass unnoticed. CI runs both in the PostgreSQL job.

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

## Reading the standby counter

Rollout step 5 ends when `bitmagnet_queue_jobs_claimed_total{mode="standby"}` shows that Go is no
longer needed. The model has two limits to keep in mind:

- **It restarts at zero with the process.** Look at its increase over the 7 days, not at its value.
- **A standby claim doesn't show that the worker skipped the job.** Go also takes a backlog that the
  worker hasn't reached.

## What the models leave out

- `spock check` checks the design, not the code. The recorded runs check the Rust worker, but only
  on the cases those tests set up. The driven runs check how Go claims and settles jobs, not what
  its handlers do, and the worker beside it is a stand-in that takes the same row locks.
- Only `queue_standby.spock` has time, in whole ticks. Whether 15 minutes is the right lag is not
  modelled.
- `queue_ownership.spock` treats each switch as one step. In `sole_settlement.spock` a persist never
  fails, and there is one worker and no Go beside it.
