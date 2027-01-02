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
| `sole_settlement.spock` | Can splitting, a retry or a crash lose a torrent, fail a good one, fail one twice, skip a deletion or delete a torrent that changed? | No, with 3 torrents, up to 2 crashes and 1 change |
| `queue_standby.spock` | Does Go on standby leave the worker its jobs until the lag has passed, and settle every job if the worker is gone? | Yes, with a lag of 3 ticks |
| `both_workers.spock` | With Go and the worker on one queue, does each job settle once, written, whoever fails, disconnects or dies? And with Go off? | Yes, while both skip locked rows, and with Go off only if the worker is sole. That holds through the handoff and back, if the installs keep their guards |
| `same_torrent.spock` | With two jobs for one torrent, one in each worker, does the torrent keep one content row? And with both in Rust? | Yes, when both compare under lock and a changed job runs again. See [below](#two-jobs-for-one-torrent) |
| `deferred_jobs.spock` | If the Go handler reports a changed input, can the queue keep the whole job without spending a retry? | Yes, for a pending job or either retry, with up to four handler calls. See [below](#a-job-that-has-to-read-again) |
| `expired_jobs.spock` | A job is past its deadline, and has retries left. Does it end, without running? | Yes, at the next claim. Beside a Go from before [#249](https://github.com/dashed/bitmagnet/issues/249), once Rust claims it. See [below](#a-job-past-its-deadline) |
| `stale_results.spock` | Two Rust workers have jobs that share torrents. Does each torrent end with the row for what it is now, without running the others again? | Yes, with 2 torrents, up to 3 jobs from outside and a crash. See [below](#two-jobs-for-one-torrent). |
| `batch_queue.spock` | Does a `process_torrent_batch` job queue every torrent it selected, so that a job reads it after the request? | Yes, unless its insert fails three times in a row. See [below](#a-batch-that-meets-an-active-job) |
| `job_due_now.spock` | If a user asks for a job, is one due after the commit, also if the crawler or a worker holds the one that waits for its next try? | Yes, with 2 users beside the crawler. In two statements, no. See [below](#a-job-that-is-due-now) |
| `job_splits.spock` | Two workers replace their jobs by others while somebody adds the same ones. Can they wait for each other, or lose one? | No, since a worker settles its job last and names it, with 3 transactions and 2 jobs, or 2 and 3. Until migration 45 they waited for each other. See [below](#a-job-that-is-replaced-by-others) |
| `ensure_job.spock` | If a transaction changes a torrent and asks for a job, does a job read the change, also if one for the same torrents waits, runs or ends just then? | Yes, with 2 torrents, 2 transactions at a time and 3 in all. See [below](#a-job-for-a-change) |
| `metadata_admission.spock` | A peer has sent metadata with the right hash. Is the torrent saved, left for another time, or is its hash blocked for good? | It is saved exactly if it keeps the rules, and blocked only if we don't want it. Each peer gets a turn, and one that was busy gets another. See [below](#which-metadata-is-saved) |
| `crawler_save.spock` | Are the torrents that the crawler takes saved with a job that reads them, whatever happens to the save, and does one that can't be saved cost no other? | Yes, with 2 crawlers and 2 torrents. See [below](#what-the-crawler-saves) |
| `source_commits.spock` | Can a missing reply make the crawler count a sighting twice? | No, in four successive scrapes of two saved torrents and one absent torrent. See [below](#what-the-crawler-saves) |
| `torrent_two_names.spock` | A torrent of versions 1 and 2 at once has two info hashes. Is it asked for again once we have it, and does it come back under one of them after somebody has deleted it under the other? | No, neither, since the crawler looks for both hashes. See [below](#a-torrent-with-two-info-hashes) |
| `blocked_while_saving.spock` | Can a torrent come back that somebody deletes and blocks while a crawler saves it? | Not with the Rust crawler and the Rust deletion. **After a deletion by Go it can.** See [below](#deleted-while-it-is-saved) |
| `lost_replies.spock` | If a commit of a job fails, or its reply is lost, does each torrent end up written, deleted or named by a job? | Yes, with 3 torrents and up to 3 faults. See [below](#a-commit-whose-reply-is-lost) |
| `delete_jobs.spock` | Does each torrent that the classifier deletes go away, and no other? | Yes in Rust. **No in Go.** See [below](#driving-the-real-worker-through-deletions) |
| `blocked_hashes.spock` | Is the hash of a deleted torrent safe from the moment of the deletion, and who hears of it when? | Yes in Rust, where the transaction that deletes the torrent also writes the hash. **No in Go.** See [below](#where-a-blocked-hash-is-kept) |
| `deletion_locks.spock` | Can transactions that delete torrents wait for each other? | Not ours: they take the torrents in the order of their hashes, and the filter last. Nor for an importer that has its torrents before their hints. Go's flush can still take two torrents in another order, and Go's importer a hint before a torrent. See [below](#where-a-blocked-hash-is-kept) |
| `lock_order.spock` | Can transactions wait for each other in a circle? | Not if each waits only for kinds of locks that come later than all it holds, takes several of one kind sorted and in one go, and counts what it took without waiting, and the claim on its other connection, as held. Without any one of these they can |
| `two_statements.spock` | If PostgreSQL may take a bad plan for a read and a second statement is tried beside the first, does the read get the first answer that comes, and do slow reads not take the connections from each other? | Yes, with 3 reads and up to 3 connections, one of which is kept for second statements. The search of the JSON API and Torznab have it. See [below](#a-read-with-two-statements) |
| `silent_connections.spock` | If PostgreSQL falls silent on some connections of a pool, does each soon lose its place, and does whoever waits for one get on or hear that there is none? | Yes, with up to 3 connections and 3 callers. See [below](#connections-that-fall-silent) |
| `shared_filter.spock` | Can real processes, ours and Go's, delete and block side by side without undoing each other's work or waiting for each other? | Yes, also if they are killed. Nobody deletes later what it reported as failed. See [below](#where-a-blocked-hash-is-kept) |
| `stable_filter.spock` | Is a blocked hash found in the filter from then on? | **No.** The filter has a fixed size and forgets. See [below](#where-a-blocked-hash-is-kept) |
| `queue_worker.spock` | Does a queue worker outlive a database error, wait before it polls again, take nothing after a stop, and stop in time? | Yes, both programs do. See [below](#one-loop-for-the-queue-workers) |
| `silent_claims.spock` | If PostgreSQL falls silent on the connections of a queue worker in the middle of a job, does the worker get on, and does every job still get done? | Yes, with three connections and three jobs, however often it happens. See [below](#a-worker-whose-connections-fall-silent) |
| `refused_settles.spock` | PostgreSQL never lets a worker settle a job, and that job comes first. Do the others get done, and this one after the repair? | Yes, while the worker has a place for each such job, and has tried them all before the first one is back |
| `lost_claims.spock` | A process dies during a job, and the row is as it was. Do the others get their turn, and does nothing else make a job pause? | Yes, with a note that is committed before the handler runs, and a pause that doubles. A process that dies after its session has ended goes unseen |
| `queue_cleanup.spock` | Do exactly the finished jobs go whose time is up, whoever cleans up, and is there always somebody who does? | Yes. **Before #33 not in every part.** See [below](#cleaning-up-finished-jobs) |
| `cleanup_owner.spock` | Does the worker that cleans up get to it, with jobs all the time and with none, and do its jobs get their turn? | Yes, if every job ends. See [below](#cleaning-up-finished-jobs) |
| `import_saves.spock` | Does our own importer say of each line what has become of it, and does a line that is saved again undo nothing? | Yes, with 2 importers and 2 torrents. It says so of a lost reply as well, and doesn't save those lines again. See [below](#what-our-own-importer-saves) |
| `test_lists.spock` | Did every ignored test run in a job of `rust.yml`, although GitHub shows a list late, or that of an older attempt? | Yes, if `verified.py` compares the lists of the last attempts and wants one from each job. See [below](#what-ci-has-to-run) |
| `verified_runs.spock` | Does each commit get its status `verified`, although GitHub drops most of the runs that would write it? | Each completion checks the queue. Recovery from a failed run needs another completion. See [below](#when-a-commit-is-verified) |
| `import_stream.spock` | Is every item that Go's `POST /import` takes saved or reported, and does a group fail only for a reason of its own? | Yes, since each group creates its own sources. See [below](#an-import-stream) |
| `index_follow.spock` | Does a search index have every change up to its follower's watermark, and catch up with a backlog of any size? | Yes, if no commit is later than the lag. See [below](#the-followers-of-the-search-indexes) |
| `path_pages.spock` | Does a client that reads the path index or the main index page by page see each torrent once, although the index writes torrents again and merges its files in between? | Yes, as far as an offset can promise it. **Before #134 no,** and for the main index longer. See [below](#pages-of-the-path-index) |
| `search_route.spock` | With an index that is behind, stalls or breaks, does each search for torrents or files get one answer in time, and is an error never shown as "no results"? | Yes in Rust. A path index that falls behind can still hide a new torrent until the next health check, and an index of files that is behind says nothing. See [below](#driving-the-real-searches-for-torrents-and-files) |
| `health.spock` | Does a server say `up` only if that was so a short time ago, and does it answer in time, whatever PostgreSQL and the other servers do? | Yes. **Before, neither.** See [below](#driving-the-real-health-check) |
| `user_changes.spock` | A user deletes a torrent, tags it, has it classified again or purges the queue, while a worker is in the middle of its job. Is each answer true, and does a deleted torrent stay away? | Yes for the changes to come (#36). Today a purge waits for the worker. See [below](#what-a-user-changes) |
| `reprocess_batch_receipt.spock` | Does a bulk reprocess `requestId` stay deduplicated with its original `updated_before` cutoff after overdue cleanup (`queue_delete_overdue_jobs()`) or operator purge (`POST /api/queue/purge`)? | Yes, via durable receipts in `public.reprocess_batch_requests` (`migrations/00048_reprocess_batch_requests.sql`) |
| `blob_cleanup_gate.spock` / `blob_cleanup_gate/BlobCleanupGate.tla` | Does `blob-migration cleanup` require a current, durable, full-corpus parity verification record revalidated under a writer fence (rejecting sampled/strict-e diagnostics, intervening saves/repairs, stale/future/mismatched records) while allowing valid `single` and `over_threshold` torrents without blobs to progress? | Yes, via `VerificationRecord`, `CheckFullParity`, `CheckEligibility`, and `AcquireCleanupWriterFence` (`#799`), checked with Spock and Everystate |
| `torrent_files_retirement.spock` / `torrent_files_retirement/TorrentFilesRetirement.tla` | Does the 7-stage `torrent_files` retirement lifecycle (`dual_write -> backfill -> full_comparison -> shadow_reads -> blob_only -> final_validation -> retired`) enforce database-visible compatibility generations, writer drain, peak-overlap checks, verified backups, old-binary refusal, and the rollback boundary? | Yes, via `schema_compatibility:torrent_files_generation` in Go and Rust (`#801`), checked with Spock, native Everystate, Ephyra, and disposable PostgreSQL rehearsals |
| `blob_rewrite_placement.spock` / `blob_rewrite_placement/BlobRewritePlacement.tla` | Do adaptive file-list blob rewrites and alternative placements (inline PG vs separate payload table vs Parquet read-sidecar) preserve mixed-version reader compatibility, dictionary lifetime / fallback safety, transactional `compressed_bytes`, path-follower notification (`ChangeSource::Torrents`), crash recovery, and clean rollback? | Yes, checked with Spock, native Everystate (exact state-count parity), Lean 4 (`Bitmagnet.StorageOpt.AdaptiveEncoding`), and Ephyra (`#807`) |
| `parquet_publish.spock` | Is every Parquet file on disk before a name leads to it, and does the watermark only cover what is on disk? | Yes, since only one module names files. See [below](#the-files-of-the-parquet-store) |
| `parquet_fold.spock` | Does a backlog of sealed segments shrink, although a fold that needs too much memory is killed? | Yes, since a fold takes only what fits. See [below](#the-files-of-the-parquet-store) |
| `torznab_feed.spock` | Is each page of the Torznab feed right or an error, and does a client that reads page by page see each torrent once? | Yes, as far as an offset can promise it. See [below](#the-torznab-feed) |
| `torznab_newest.spock` | If a word is in more torrents than are ranked, are all pages of the search from the same newest ones, and does a client hear that something is missing? | Yes. See [below](#a-word-in-very-many-torrents) |
| `dht_loop.spock` | Does the loop that takes every datagram of the DHT go on whatever a peer does, and end if its socket is gone? | Yes. See [below](#the-loop-that-takes-every-datagram) |
| `dht_memory_budget.spock` | Do the infos that all peers together have sent stay within one limit until they are saved, also if peers are slow or the database is? | Yes, and the requests never all wait for each other. See [below](#the-memory-for-what-peers-send) |
| `dht_transactions.spock` | Does each query to another node end once, with that node's answer or error or because its time is up? | Yes, with one known limit. See [below](#the-open-queries-of-the-dht) |
| `dht_addresses.spock` | Do our own queries and connections go to public addresses only, whatever others name, and does whoever asks us get a reply? | Yes. See [below](#whom-the-dht-programs-send-something-to) |
| `dht_limits.spock` | Does one address get no more than its share of what we answer and ask, and do all together have a limit? | Yes. See [below](#how-often-the-dht-programs-answer-and-ask-an-address) |
| `dht_busy_address.spock` | Do requests for a busy address leave the places of the workers to the others? | Yes, since a request that would wait for longer than the limiter allows is refused at once. See [below](#how-often-the-dht-programs-answer-and-ask-an-address) |
| `one_question.spock` / `one_question/OneQuestion.tla` | Does each DHT crawler lane ask at most one question per canonical IP address at a time, release permits cleanly, skip gone nodes, and exclude occupied addresses from `KTable` selection? | Yes, via `OneEach` / `NodeLanes` (`one_each.rs`, `node_lanes.rs`) and `KTable` `leave_out`, verified with Spock, Everystate, Lean 4 (`Bitmagnet/Crawler/OneEach.lean`), and Ephyra |
| `dht_table.spock` | Is every node and hash that the map by address names there, after every change, and does a hash keep the last 50 peers? | Yes. See [below](#the-table-of-the-dht) |
| `hash_rest.spock` | Does a hash that wasn't found rest before the next lookup, never too long, and no other hash? | Yes, if the crawler is set so. See [below](#a-hash-that-wasnt-found-rests) |
| `maintenance_stop.spock` | Does the crawler's maintenance tell a stop from a child that ended by itself, whoever hears the stop first? | Yes. See [below](#the-end-of-the-crawlers-maintenance) |
| `crawler_stages.spock` | Does each hash get through the stages of the crawler, or leave for a reason that is counted, also at a stop? | Yes, also if the stop takes too long. See [below](#the-stages-of-the-crawler) |
| `node_handover.spock` | Does handing discovered nodes back to maintenance avoid blocking worker slots while bounding concurrent tasks, conserving every offered node, and draining on stop? | Yes, bounded to `MAX_HANDOVERS`, checked with Spock, Everystate (`node_handover/NodeHandover.tla`), Lean (`Bitmagnet.Crawler.NodeHandover`), and Ephyra |
| `cached_block_filter.spock` | Does the in-memory cached triage block filter enforce capture-time TTL across slow reads (discarding reads already past TTL), preserve locally committed blocks across concurrent stale refreshes and cap evictions, never pollute on failed writes, and fail closed on refresh errors? | Yes, checked with Spock, Everystate (`cached_block_filter/CachedBlockFilter.tla`), Lean (`Bitmagnet.Crawler.CachedBlockFilter`), and Ephyra |
| `metadata_exchange.spock` | Does the crawler take metadata from a peer only if it is what it asked for, and does it hear every peer that has it? | Yes. The code between the greeting and the comparison is proven for every size, the rest is driven. See [below](#metadata-from-one-peer) |
| `stage_ledger.spock` | Do the numbers of one stage add up after every step, and does its loop do the right thing next, whatever its limit and however many hashes it takes? | Yes. Proven for every size, but for what is [below](#the-books-of-one-stage) |
| `stage_gate.spock` | If one stage of the crawler gets places that another one gives up, does the budget hold meanwhile, and does each work keep its place? | Yes. A design, not built. See [below](#a-split-that-follows-the-measurements) |
| `stage_tuner.spock` | If the split of the places follows what was measured, does it change only for a reason, keep only what is better, and never swing? | Yes, proven for every size. A design, not built. See [below](#a-split-that-follows-the-measurements) |
| `program_frame.spock` | Does a program hear every signal, close things in order, and end within its limit whatever its work, a client or a closer does? | Yes, for the two DHT programs and the JSON API. See [below](#how-a-program-starts-runs-and-ends) |
| `program_settings.spock` | Does a program start only with good settings, and otherwise name a bad one without showing its value? | Yes, for `bitmagnet-parquet`. The other programs come one by one. See [below](#how-a-program-reads-its-settings) |
| `webui_question.spock` | Does a page of the web app ever show an old answer as if it were the one to its question, or wait forever, whatever the server and the person do? | No. **Before #41 it could, after a change, and said that a change had failed when only its answer was lost.** See [below](#what-the-web-app-asks) |

## What is established, and what isn't

[assurance.md](../assurance.md) lists each guarantee with its owner, the ways around it, its level of
assurance now and its target. It is written from `assurance.toml`, which CI compares with the code and
with `campaigns.txt`. It fails if

- a level has no check about this guarantee that establishes it. A proof about another crate or a model of
  something else is none
- nothing shows that such a check can fail. That takes a campaign that must be refused, or a list of planted
  bugs. A sentence, a known limit and a skipped test show nothing
- another file does what only the owner may do, for example `INSERT INTO queue_jobs`
- a guarantee names a rule of [Semguard](../../../../bitmagnet-rs/.semguard/README.md) that doesn't exist, or no guarantee names one that does
- a module is used by no program and isn't on the list of those
- the crawler can decide something in a module that has no row and is not under `[decisions]` with an issue, or with
  the reason why there is nothing to prove

**To move a guarantee up, or to close a way around its owner, change its block in `assurance.toml` and
run `assurance.py write`.** Guard the place with a rule of Semguard if you can: that resolves names, so it
also finds a way around under another name. The patterns under `only_in` are searches in the text of the
code: they find a new way around that looks like the old ones, not every one that can be written. The fields
are explained at the top of that file, and `evidence.py` says what a campaign is about.

**What it can't see:** whether a theorem or a model says what the promise means, and whether a driver gets to
the owner's code or only has it built in. For level 5 a row says in words what each proof states, so that a
reviewer can compare. The rest is up to the reviewer too. Nor can it see a new decision in a module that has a row
already. The row says what its proofs are about, and `assurance.py decisions` prints the functions beside it.

The crawler inventory uses names and workspace dependencies to estimate which modules the program uses.
It looks for branches such as `if`, `match`, `select!` and `filter` in named functions. It can miss decisions,
including the order of two calls, or list a module used only by another program. Review each match against
the actual callers. The table leaves callers blank for crate roots. A module can have a row for one
decision and an issue for another. CI checks the form of the issue link. A reviewer checks what the issue covers.

```sh
docs/dev/rust-rewrite/spec/assurance.py check
docs/dev/rust-rewrite/spec/assurance.py controls    # plants one wrong thing of each kind
docs/dev/rust-rewrite/spec/assurance.py decisions   # each module and function in which the crawler decides something
```

## What CI has to run

A tool can pass although it checked less than it should: `spock test` passes without a `test` block,
Cargo and Go pass when a filter matches nothing, and `spock trace` accepts a recording that stops
early. So `campaigns.txt` lists each model, chart, driver, recorded run and generated campaign, and
how it must end. The last step of a job compares that with what the tools reported, and fails if

- a line did not run, or ended in another way: another rule, another step, fewer runs
- something ran that has no line, or ran twice
- a tool or a recording was missing or broken
- a driver took another number of actions than its line says, or none. One that fails for want of a
  database refuses every action too. So a driver that has to fail before its first step needs a line that
  says where, such as `refused_enabled at State::take`
- an action that a driver doesn't reach has no reason in the list: `never STEP: WHY`, below the line
- a generated campaign had another seed or didn't get to a label: `reached LABEL; LABEL`, below the line

The drivers don't even start if one of their tests takes `disabled_every` over from a test whose model has another
`next`. That number makes spock offer steps that `next` refuses, and the program has to refuse them too. If a `next` has
a `require` only to keep to its path, the program rightly takes such a step, and the driver "diverges". So a test for a
path says its number itself: 0 if the path has such a condition.

**Generated campaigns run through `bitmagnet-campaign`.** No other crate may depend on Ephyra, and what this
one passes on can generate, but not run. The function that judges a case returns either what the code was
seen to do, which are the labels, or a refusal with a reason. **A label comes from the code's answer, from
what it wrote or from what it asked for.** One that counts what was generated is there too if the code does
nothing. A smaller case is taken only if it is refused for the same reason as the first one. Ephyra alone
takes each that fails, so that a rare bug can end as a common one.

`campaigns.txt` covers the models and what is tested against them. For all other tests: `cargo test` leaves the
`#[ignore]`d ones out and passes. So the job `test` lists them all, each job that runs some uploads which ones as
`ran-JOB`, and `.github/verified.py` says no if one of them passed in no job, or if a list is missing. A test that
needs a database gets `#[ignore]` and fails without it. It never returns early.

**To add a model, a `test` block, a chart or an Ephyra property, add its line to `campaigns.txt`.**
Without it the job fails, and prints the line and the section that it goes in. A `drive-*.sh` that no
`test` block starts fails the job too, and so does a model for recorded runs (one that ends with 0
states) that no `trace` line names. A pull request that takes a line out, or changes one, gets a
warning that shows it.

`campaigns.py drivers` runs as many `test` blocks at once as there are processors. So a driver needs a
database of its own, and should wait for what it has to see, not for a time. If it does depend on a
limit of less than 30 seconds, name it in `REAL_TIME` in `campaigns.py`, with the reason. Of those that
keep a processor busy, three at most run at once.

The line of a driver also says how it spends its time, as in `driver SPEC::TEST  works  END`. One that
`waits` uses less than half a processor, for example because its program polls once a second. Two of
those run beside the others, and more when no others are left. The limit of three doesn't count them,
also if `REAL_TIME` names them: they take little from the others. They can still get a processor late
themselves, but in four runs of the job on GitHub none missed its limit. A line that says neither fails
the job at its start. If you aren't sure, write `works`: a driver that works among those that wait takes
time from all others, and the opposite only costs a place.

Before the first driver, `campaigns.py drivers` builds what their scripts build with `cargo test ...
--no-run`, because a compiler takes all processors. A script that calls cargo in another way fails the
job. A driver refuses a step that would change nothing: otherwise a run can be long and still go
nowhere. In CI, a job leaves out the drivers that the list gives to another job. Each section of the
list has to be of a job that compares it, or every verdict fails.

```sh
docs/dev/rust-rewrite/spec/campaigns.py models    # the same check for one kind; also charts, traces, drivers
docs/dev/rust-rewrite/spec/campaigns_test.py      # the verdict on real reports with one thing wrong
```

### Local PostgreSQL 16 without a container

CI runs every PostgreSQL job on stock `postgres:16-alpine`. For local driver, migration, and schema
runs without Docker or root, use a **stock PostgreSQL 16** that ships `btree_gin` and `pg_trgm`:

- **Nix (`nix develop`)**: `flake.nix` provides stock upstream `postgresql_16` (with `btree_gin`
  and `pg_trgm` built in). Start an unprivileged cluster with `initdb` and `pg_ctl`:

  ```sh
  PGDATA="$(mktemp -d)"
  initdb -D "$PGDATA" -U postgres --auth=trust
  pg_ctl -D "$PGDATA" -o "-k $PGDATA -h 127.0.0.1 -p 5433" -l "$PGDATA/postgres.log" start
  createdb -h 127.0.0.1 -p 5433 -U postgres bitmagnet_test
  export POSTGRES_DSN="postgres://postgres@127.0.0.1:5433/bitmagnet_test?sslmode=disable"
  ```

- **System packages (no container/root)**: Debian/Ubuntu PGDG `postgresql-16`
  (`/usr/lib/postgresql/16/bin/{initdb,pg_ctl}`) or macOS Homebrew `postgresql@16` also ship stock
  PostgreSQL 16 with `btree_gin` and `pg_trgm`.
- **Avoid third-party embedded binaries**: prefer official upstream PostgreSQL 16 (Nix
  `postgresql_16`, PGDG/Homebrew, or `postgres:16-alpine`) over packages such as
  `@embedded-postgres/linux-x64`. `internal/database/databasetest` and `bitmagnet-db` test checks
  verify `btree_gin`/`pg_trgm`, reject unknown non-stock `attoptions`, and log server provenance.
- **PostgreSQL 16.16 `pg_attver` & server provenance**: empirical CI runs on official
  `postgres:16-alpine` (PostgreSQL `16.16`) show that PostgreSQL `16.16` itself emits volatile
  per-database `pg_attver=<num>` entries in `pg_attribute.attoptions` and
  `ALTER COLUMN ... SET (pg_attver=...)` in `pg_dump --schema-only`. Always record
  `SHOW server_version` and `SELECT version()` when measuring plans or comparing schemas locally,
  and strip volatile `pg_attver=<num>` (e.g. via `databasetest.NormalizeSchemaDump` or filtering
  `pg_attver=%` in catalog queries) before comparing schemas across databases or minor versions.

`NO VERDICT … Out of available memory` says nothing about a model, only that all of them together need
more memory than Spock may use. Check that file alone, with `spock check FILE`. CI has enough for all
of them.

Both the command for a kind and the last step of the job print the lines that are missing, ready to
paste, with the section they go in. First check that each ended as you meant it to. One line has to be
written by hand: a recorded run against a broken model, `trace SPEC/RUN::MODEL  END`. If the end is a
guess, the output shows the real one. A test needs a line if its module or Go package has one in the
list, and an Ephyra property always does. When a branch changes a number, its line changes too.

In these jobs, Cargo and Go start each test binary through `ran.sh`, which fails if no test ran.

**To see whether the tests notice a bug,** write a list like `planted/worker-loop.toml`: for each bug the
edit and what catches it, all of it before the first run. That is a test with a part of its message, a
driver with how it ends and at which action, or the compiler with a part of its errors. The head of
`planted_bugs.py` shows each. The bug can be in the Rust code or in a role of `testdata/roles`. Plant a bug so that it happens each time. If it needs a certain moment, the
test can pass, and nobody knows why. Push the list, start
`gh workflow run planted-bugs.yml --ref BRANCH -f list=NAME`, and paste the table from the summary of that
run into the pull request. Everybody can read both, so a list says nothing about a weakness that is still
open. If a test starts a program that is not Rust, such as Go's server, the list asks for it by its name in
`HELPERS` in `planted_bugs.py`. A bug in a function of the database has the migration as its `file`, see
[`ensure-job`](planted/ensure-job.toml).

`planted_bugs.py fit` compares all lists with the code and builds nothing. It runs in each pull request that changes
Rust code or a list, so whoever changes the line of a planted bug changes its list too. A bug that fits may still be
one that nothing catches any more: only a run of its list says that. So after you have given a bug its new line, start
one.

After it is merged, a list runs by itself in its turn, but not more than once a week: `planted-nightly.yml` starts a
sixth of all lists each evening, those whose last run is the longest ago. `planted_runs.py late` says how each one
stands. A list without a good run in 14 days makes that workflow red, and the matrix's job warns in each pull request.

In a crate that Aeneas translates, a bug can also name the proof that has to stop. `proof_controls.py` plants those
in the job for the Lean proofs, see [`bitmagnet-proofs`](../../../../bitmagnet-proofs/README.md#planted-bugs). The
same bug still needs a test that notices it: a proof also stops at right code that is written in another way.

A driver has to notice the bug within the first tenth of its runs, or in the first one if there are few, and
the table says in which run it did. Later is luck: the seeds are always the same, but with any change of the
model they pick other steps. Then give the bug a path of its own, a `test` in the spec whose model takes only
the steps that lead to it. If only numbers make it late, such as a limit that few runs reach, the list says so
in `late_because`. For the broken models in `campaigns.txt`, CI only shows which of them are refused late.

| Contract | Code it is about | Model or generator | Driver or reader | What runs it |
| --- | --- | --- | --- | --- |
| Go on standby | `internal/queue/server` | `queue_standby.spock` | `drive-go-queue.sh`, `spock_drive_integration_test.go` | `campaigns.py drivers` |
| Both workers, the worker alone, the handoff, one torrent, and expired jobs | `internal/queue/server`, `internal/processor`, `bitmagnet-queue`, `bitmagnet-processor` | `both_workers.spock`, `same_torrent.spock`, `expired_jobs.spock` | `drive-both-workers.sh`, `spock_both_drive_integration_test.go`, `worker_pg/beside_go.rs` | `campaigns.py drivers` |
| Torrents that change while a job runs | `bitmagnet-processor`, `bitmagnet-queue`, `bitmagnet-blocking` | `stale_results.spock` | `drive-two-rust-workers.sh`, `stale_drive.rs`, `worker_pg/stale.rs` | `campaigns.py drivers`, `cargo test --test worker_pg` |
| A sole worker, after each poll and commit by commit | `bitmagnet-processor` | `sole_settlement.spock` | `SpecTrace` in `worker_pg.rs`, `worker_pg/committed_effects.rs`, `bitmagnet-commit-trace` | `cargo test --test worker_pg`, then `campaigns.py traces` and `cargo test -p bitmagnet-commit-trace` |
| The worker's loop | `bitmagnet-processor` | `worker_loop/`, schedules in `worker_pg/worker_loop.rs` | `worker_pg/worker_loop.rs` | `campaigns.py charts`, `cargo test --test worker_pg` |
| Whole jobs | `internal/processor`, `bitmagnet-processor` | `job_parity/scenario.rs` | `job_parity/main.rs`, `internal/processor/processortest` | `cargo test --test job_parity` |
| The Torznab feed, read page by page | `bitmagnet-torznab`, `bitmagnet-search-query`, `Snapshot` in `bitmagnet-db` | `torznab_feed.spock` | `drive-torznab-feed.sh`, `feed_drive.rs` | `campaigns.py drivers` |
| A word in very many torrents | `search_newest` in `bitmagnet-search-query` | `torznab_newest.spock` | `drive-torznab-newest.sh`, `newest_drive.rs`, `newest/tests.rs` | `campaigns.py drivers`, `cargo test --lib newest::tests` |
| Torznab requests | `internal/torznab`, `bitmagnet-torznab` | `feed_parity/request.rs`, `feed_parity/store.rs` | `feed_parity/main.rs`, `feed_oracle_test.go` | `cargo test --test feed_parity` |
| Parsers and classifier | `internal/classifier`, `bitmagnet-classifier` | `bitmagnet-live-parity/src` | `live_parity.rs` | `cargo test --test live_parity`, in the job `live-go-parity` |
| Two limits of the crawler, the peers of a reply and the wait for a turn, and the nodes that are due for a sample | `internal/dhtcrawler`, `bitmagnet-dht` | `crawler_limits.rs` | `crawler_limits.rs`, `limits_oracle_test.go` | `cargo test --test crawler_limits`, in the job `live-go-parity` |
| A line of an import | `internal/importer`, `bitmagnet-importer` | `import_parity.rs` | `import_parity.rs`, `live_import_test.go` | `cargo test --test import_parity`, in the job `live-go-parity` |
| Deletions | `bitmagnet-processor` | `delete_jobs.spock`, jobs in `worker_pg/deletes.rs` | `drive-delete-worker.sh`, `delete_drive.rs`, `worker_pg/deletes.rs` | `campaigns.py drivers`, `cargo test --test worker_pg` |
| Blocked hashes | `bitmagnet-blocking`, `bitmagnet-bloom`, and Go's `internal/blocking` | `shared_filter.spock`, filters in `bitmagnet-bloom` | `drive-shared-filter.sh`, `shared_filter_drive.rs`, `filter_pg.rs`, `partial.rs` | `campaigns.py drivers`, `cargo test --test filter_pg`, `cargo test -p bitmagnet-bloom` |
| A job that PostgreSQL doesn't let a worker settle | `bitmagnet-queue`, `bitmagnet-processor` | `refused_settles.spock` | `drive-refused-settles.sh`, `refused_drive.rs`, `worker_pg/refused_settles.rs` | `campaigns.py drivers`, `cargo test --test worker_pg` |
| A job whose process dies | `bitmagnet-queue` and migration 46, `bitmagnet-processor` | `lost_claims.spock` | `drive-lost-claims.sh`, `queue_worker_drive/lost_claims.rs`, `queue_pg/lost_claims.rs` | `campaigns.py drivers`, `cargo test --test queue_pg` |
| When a queue worker claims, waits and stops | `bitmagnet-queue`, `bitmagnet-processor` and its two programs | `queue_worker.spock` | `drive-queue-worker.sh`, `queue_worker_drive.rs` | `campaigns.py drivers` |
| The cleanup of finished jobs, and its switch from Go to Rust | `internal/queue/server`, `bitmagnet-queue`, `queue_delete_overdue_jobs()` | `queue_cleanup.spock`, `cleanup_owner.spock`, jobs in `cleanup_parity.rs` | `drive-queue-cleanup.sh`, `spock_cleanup_drive_integration_test.go`, `cleanup_drive.rs`, `cleanup_parity.rs`, `queue_pg.rs` | `campaigns.py drivers`, `cargo test --test cleanup_parity`, `--test queue_pg` |
| Batches | `bitmagnet-queue`, migrations 37 to 39, and `internal/processor/batch/queue` | `batch_queue.spock` | `drive-batch-worker.sh`, `batch_drive.rs`, `handler_integration_test.go`, `queue_pg/batch_settles.rs` | `campaigns.py drivers`, `go test`, [`queue_pg` with Go's command](../../../../bitmagnet-rs/crates/bitmagnet-queue/tests/queue_pg.rs) |
| A job for each change | `bitmagnet-queue` and migration 38, beside itself and beside `internal/queue/server` | `ensure_job.spock` | `drive-ensure-job.sh`, `bitmagnet-queue/tests/ensure_job/`, `ensure_job_worker_integration_test.go` | `campaigns.py drivers`, `cargo test --test ensure_job` |
| A job that is replaced by others, beside another one and the crawler's call | `bitmagnet-queue` and migration 45 | `job_splits.spock` | `drive-job-splits.sh`, `bitmagnet-queue/tests/ensure_job/splits_drive.rs`, `queue_pg/splits.rs` | `campaigns.py drivers`, `cargo test --test queue_pg` |
| A job that is due now | `bitmagnet-queue` and migration 43, beside the crawler's call in Rust or Go | `job_due_now.spock` | `drive-job-due-now.sh`, `bitmagnet-queue/tests/ensure_job/due_now.rs`, `ensure_jobs_integration_test.go` | `campaigns.py drivers`, `cargo test --test ensure_job` |
| A job for each change, with any number of callers and workers | migration 38 | theorems in Lean, see [`bitmagnet-lean`](../../../../bitmagnet-lean/README.md) | `lean_ensure_job.rs`, for a call that nobody disturbs; for the steps in between, `drive-ensure-job.sh` | `campaigns.py theorems`, `cargo test --test lean_ensure_job`, in the job `lean` |
| What the crawler saves | `bitmagnet-dht-crawler`, beside itself and beside the worker of `bitmagnet-queue` | `crawler_save.spock`, histories and rows in `save_pg/` | `drive-crawler-save.sh`, `save_pg/`, `persist_rows_integration_test.go` | `campaigns.py drivers`, `cargo test --test save_pg` |
| [An HTTP upload](#an-http-upload) | `bitmagnet-api`, `bitmagnet-importer` | Fixed requests, stops and commit replies | `changes_pg/imports.rs` | `cargo test -p bitmagnet-api --test changes_pg -- imports:: --ignored` |
| What our own importer saves | `bitmagnet-importer`, beside itself | `import_saves.spock` | `drive-import-saves.sh`, `import_pg/` | `campaigns.py drivers`, `cargo test --test import_pg` |
| Torrents with two info hashes | `internal/dhtcrawler`, `internal/blocking`, `bitmagnet-dht-crawler`, `bitmagnet-blocking` | `torrent_two_names.spock` | `drive-two-names.sh`, `spock_two_names_drive_integration_test.go`, `other_hash_integration_test.go`, `drive-two-names-rust.sh`, `save_pg/two_names.rs` | `campaigns.py drivers`, `go test`, `cargo test --test save_pg` |
| Deleted while it is saved | `bitmagnet-dht-crawler`, `bitmagnet-blocking` | `blocked_while_saving.spock` | `drive-blocked-while-saving.sh`, `save_pg/blocked.rs` | `campaigns.py drivers`, `cargo test --test save_pg` |
| How a batch is planned, at any size | `bitmagnet-queue` | theorems in Lean, see [`bitmagnet-lean`](../../../../bitmagnet-lean/README.md); calls in `lean_batch_planner.rs` | `lean_batch_planner.rs`, beside the definition that the theorems are about | `campaigns.py theorems`, `cargo test --test lean_batch_planner`, in the job `lean` |
| That a torrent is written only as it was read, with any number of writers | `bitmagnet-blocking` | theorems in Lean, see [`bitmagnet-lean`](../../../../bitmagnet-lean/README.md); histories in `versions/beside_lean.rs` | `versions/beside_lean.rs`: the definition that the theorems are about, and the code on PostgreSQL, step by step | `campaigns.py theorems`, `cargo test -p bitmagnet-blocking beside_lean`, in the job `lean` |
| The routing tree of the DHT, for every history | `bitmagnet-routing-tree` | theorems in Lean about the translated code, see [`bitmagnet-proofs`](../../../../bitmagnet-proofs/README.md) | none: it is the code | `campaigns.py proofs`, in `proofs.yml` |
| The IDs of the open queries of the DHT, for every history | `bitmagnet-query-ids` | theorems in Lean about the translated code, see [`bitmagnet-proofs`](../../../../bitmagnet-proofs/README.md) | none: it is the code | `campaigns.py proofs`, in `proofs.yml` |
| The books of a crawler stage, for every history | `bitmagnet-stage-ledger` | theorems in Lean about the translated code, see [`bitmagnet-proofs`](../../../../bitmagnet-proofs/README.md) | none: it is the code | `campaigns.py proofs`, in `proofs.yml` |
| How long a hash rests after a lookup, and what is remembered of it, for every history | `bitmagnet-hash-rest` | theorems in Lean about the translated code, see [`bitmagnet-proofs`](../../../../bitmagnet-proofs/README.md) | none: it is the code | `campaigns.py proofs`, in `proofs.yml` |
| The places of the crawler's stages, for every budget | `bitmagnet-stage-places` | theorems in Lean about the translated code, see [`bitmagnet-proofs`](../../../../bitmagnet-proofs/README.md) | none: it is the code | `campaigns.py proofs`, in `proofs.yml` |
| The cells of the Bloom filter and of the scrape filter, compact addresses, nodes and IDs, both waits after a failure, the time of a stop, and the hash of metadata, for every value | `bitmagnet-bloom`, `bitmagnet-common`, `bitmagnet-dht`, `bitmagnet-metainfo`, `bitmagnet-program`, `bitmagnet-queue` | none: the harnesses in `proofs.rs` are about [the code itself](#proofs-about-the-rust-code-itself) | none: it is the code | `campaigns.py harnesses`, in `proofs.yml` |
| Go's import stream | `internal/importer` | `import_stream.spock`, `import_close/`, streams in `importer_integration_test.go` | `drive-go-importer.sh`, `spock_drive_integration_test.go`, `importer_integration_test.go` | `campaigns.py drivers` and `charts`, `go test ./internal/importer/...` |
| The followers of the search indexes | `bitmagnet-search`, `bitmagnet-db` | `index_follow.spock`, `index_follow/`, histories and schedules in `follow_pg/` | `drive-index-follower.sh`, `follow_drive.rs`, `follow_pg/` | `campaigns.py drivers` and `charts`, `cargo test --test follow_pg` |
| The order of the path index and of the main index | `bitmagnet-search` | `path_pages.spock` | `drive-path-pages.sh`, `pages_drive.rs`, `pathsearch_order.rs`, `index_order.rs` | `campaigns.py drivers`, `cargo test --test pathsearch_order --test index_order` |
| The open queries of the DHT | `bitmagnet-dht` | `dht_transactions.spock` | `drive-dht-transactions.sh`, `bitmagnet-dht/src/transaction/drive.rs` | `campaigns.py drivers` |
| The memory for what peers send | `internal/protocol/untrusted`, `bitmagnet-dht-crawler` | `dht_memory_budget.spock` | `drive-memory-budget.sh`, `spock_budget_drive_integration_test.go`; `drive-memory-budget-rust.sh`, `bitmagnet-dht-crawler/src/budget/drive.rs` | `campaigns.py drivers` |
| Whom the DHT programs send something to | `bitmagnet-dht` | `dht_addresses.spock` | `drive-dht-addresses.sh`, `bitmagnet-dht/src/outbound_drive.rs` | `campaigns.py drivers`, and Semguard for the ways around it |
| How often the DHT programs answer and ask an address | `bitmagnet-dht` | `dht_limits.spock` | `drive-dht.sh`, `bitmagnet-dht/tests/dht_drive.rs` | `campaigns.py drivers` |
| The table of the DHT | `bitmagnet-dht` | `dht_table.spock` | `drive-dht-table.sh`, `bitmagnet-dht/src/ktable_core_drive.rs` | `campaigns.py drivers` |
| Hashes that rest | `bitmagnet-hash-rest`, `bitmagnet-dht` | `hash_rest.spock` | `drive-hash-rest-rust.sh`, `bitmagnet-dht/src/dht_tried_info_hashes_drive.rs` | `campaigns.py models` and `drivers` |
| The stages of the crawler | `bitmagnet-dht-crawler` | `crawler_stages.spock`, histories in `crawler_stages_histories.rs` | `drive-crawler-stages.sh`, `crawler_stages_drive.rs`, `crawler_stages_histories.rs` | `campaigns.py drivers`, [the generated histories](#driving-the-real-stages) |
| Metadata from one peer | `bitmagnet-metadata-exchange`, `bitmagnet-dht-crawler` | `metadata_exchange.spock`, histories in `peer_wire_meta_info_requester/histories.rs` | `drive-metadata-exchange.sh`, `peer_wire_meta_info_requester/drive.rs` | `campaigns.py drivers`, [the generated histories](#driving-the-real-stages) |
| Which metadata is saved | `bitmagnet-metadata-rules`, `bitmagnet-metainfo`, `bitmagnet-dht-crawler` | `metadata_admission.spock`, histories in `request_meta_info/histories.rs` | `drive-metadata-admission.sh`, `request_meta_info/drive.rs` | `campaigns.py drivers`, [the generated histories](#driving-the-real-stages) |
| What whole crawlers find and save | `internal/dhtcrawler`, `bitmagnet-dht-crawler-app` and all that they are made of | worlds of `bitmagnet-crawler-network` | `bitmagnet-dht-crawler-app/tests/whole_crawler/`, which starts both programs | `cargo test --test whole_crawler`, in `crawler-network` and `crawler-silence` |
| The books of one stage | `bitmagnet-stage-ledger` | `stage_ledger.spock` | `drive-stage-ledger.sh`, `bitmagnet-stage-ledger/src/drive.rs` | `campaigns.py models` and `drivers` |
| How a search for torrents or files picks its backend | `bitmagnet-service`, `bitmagnet-search-serve`, `bitmagnet-search-query` | `search_route.spock` | `drive-search.sh`, `bitmagnet-service/src/search_drive` | `campaigns.py drivers` |
| A read with two statements | `Racer` in `bitmagnet-db` | `two_statements.spock` | `drive-two-statements.sh`, `racer_drive.rs`; `racer_pg.rs` for what is left behind | `campaigns.py drivers`, `cargo test --test racer_pg` |
| A worker whose connections fall silent | the claim in `bitmagnet-queue`, `Resting` in `bitmagnet-db` | `silent_claims.spock` | `drive-silent-claims.sh`, `silent_drive.rs`; `worker_pg/resting.rs` for the limit of its role | `campaigns.py drivers`, `cargo test --test worker_pg` |
| Connections that fall silent | `Connection` in `bitmagnet-db`, below everything that has a limit | `silent_connections.spock` | `drive-silent-connections.sh`, `connections_drive.rs`; `connections_pg.rs` with ten connections | `campaigns.py drivers`, `cargo test --test connections_pg` |
| What a server says about its health | `bitmagnet-service` | `health.spock` | `drive-health.sh`, `bitmagnet-service/src/health/drive.rs` | `campaigns.py drivers` |
| What a user changes, beside a worker | the changes in `bitmagnet-graphql`, `bitmagnet-processor`, `bitmagnet-queue`, `bitmagnet-blocking` | `user_changes.spock` | `drive-changes.sh`, `bitmagnet-graphql/tests/changes_drive/` | `campaigns.py drivers` also checks the three final reports |
| What a torrent search finds, over JSON and in Go | `bitmagnet-api`, `bitmagnet-service`, `bitmagnet-search-query`, `internal/gql` | `bitmagnet-api/tests/go_parity/` | `go_parity/main.rs`, which starts both servers | `cargo test --test go_parity` |
| What the web app asks, and what it shows meanwhile | `webui-react/src/api` | `webui_question.spock` | `drive-webui-question.sh`, `webui-react/src/test/drive.tsx` | `campaigns.py drivers`, in the job `drive-webui` of `webui-react-client.yml` |
| What the web app makes of the answers, over GraphQL and over JSON | `webui-react/src/api/graphql.ts` and `json.ts`, beside both servers | the requests of the app's own client, in `webui-react/src/test/recorded/requests.json` | `go_parity/recorded.rs`, which compares the answers of both servers with `answers.json`, and `sameAnswers.test.ts`, which reads them | `cargo test --test go_parity`, and `pnpm test` |
| What the web app changes over JSON | `webui-react/src/api/json.ts` | the requests of the app's own client, in `webui-react/src/test/recorded/changes.json` | `changes_pg.rs`, which sends them to the API and looks into the database, and `changes.test.ts`, which writes them | `cargo test --test changes_pg`, and `pnpm test` |
| The files of the Parquet store | `bitmagnet-parquet`, `bitmagnet-common/src/on_disk.rs` | `parquet_publish.spock`, `parquet_fold.spock`, histories in `publish_pg/` | `drive-parquet-publish.sh`, `publish_drive.rs`, `publish_pg/`, `merge_memory.rs` | `campaigns.py drivers`, `cargo test --test publish_pg`, and `--test merge_memory` in the job `docker-filesearch` |
| A split of the places that follows the measurements | none: design only | `stage_tuner/`, `stage_gate.spock`, `stage_tuner.spock` | none | `campaigns.py models` and `charts` |
| Who owns the queue | none: design only | `queue_ownership.spock` | none | `campaigns.py models` |

A change to any of these files, or to a migration, starts the jobs whole. There is no selection
within a job.

What this does not show:

- A test that no step runs. A new Ephyra test needs its step in the workflow before it can be missed.
- A single test that is gone from a module or a Go package of which `campaigns.txt` lists none.
- Where a driver that must diverge does so, unless its line says it, such as
  `diverges at State::commit in contents`. `spock test` 0.18 reports the place only of a test that was
  not to diverge. So `campaigns.py` runs a test with such a line without its `expect`. Any other must
  have taken at least one step first, and the job prints how many.
- That a recorded run is complete, beyond its number of lines.

### When a commit is verified

A commit is verified if every check that it needs has run on it and passed. `.github/verified.py` says so, and the
workflow `Verified` writes it down as the status `verified`. It has one queue for all commits, and each run judges
the heads of open pull requests and the latest 30 commits of the main line whose checks have changed.
If a completed job's test list is missing, the verdict stays visible. The next completion checks again even if
the job itself has not changed. It writes another status only when the verdict, its explanation or its evidence
changes. After a failed run or a late list, recovery requires another tracked workflow to complete while the
commit is still in that set, and a run that can read the results and write the status.

These prevent verification:

- a workflow that should have started and didn't, or that is cancelled or still runs
- a skipped job without a reason. `changed.py` leaves a notice with what it leaves out, and nothing else counts
- a run on another commit. Only a merge that takes in the main line can go without one, if git makes the same merge
  without help and nothing has failed on it

Several merges in a row get one complete run, on the last of them. A commit in the middle is covered by a later one
that contains it and is verified, so nothing has to run for it. It isn't verified itself, because the later one can
repair what this one breaks. So deploy the later one.

On the main line GitHub doesn't drop a run by itself because a newer one waits. The proofs there leave out what hasn't changed since the last verified
commit, and not since the one before, which may have lost its run.

```sh
.github/verified.py head COMMIT    # may this head of a pull request be merged?
.github/verified.py line COMMIT    # has this commit of the main line had its complete run?
.github/verified.py controls       # takes a check away, cancels one, leaves out its reason, and so on
```

## The rights of each program

A superuser may do everything, so a driver that connects as one can't notice a right that the
deployed program lacks. These drivers give the program a role that has the rights it needs and no
others, from a file in `testdata/roles`:

| Program | Role | Drivers |
| --- | --- | --- |
| The batch worker | `process_torrent_batch.sql`: calls functions, and reaches no table | `drive-batch-worker.sh`, `drive-queue-worker.sh`, `drive-queue-cleanup.sh` |
| The `process_torrent` worker | `process_torrent.sql`: tables, by column | `drive-queue-worker.sh`, `drive-both-workers.sh`, `drive-lost-replies.sh`, `drive-two-rust-workers.sh`, `drive-changes.sh`, `drive-delete-worker.sh`, and `each_commit_can_fail_or_go_unheard` in `worker_pg/lost_replies.rs` |

The last one is the test that needs all rights of its role: it finds content, deletes, and splits a
job. `the_worker_needs_all_its_rights_and_no_more` in `worker_pg/rights.rs` keeps the statements that
the real worker sends for that job and at its start. It takes each right away, one at a time, and asks
PostgreSQL about these statements again. So it fails for a right that is missing, and for one too many.

No driver needs all rights of the batch worker: none of its jobs fails for good, and none asks for
a type of content. So `the_batch_worker_needs_all_its_rights_and_no_more` in `queue_pg/rights.rs` calls
each of its functions, and again without one right after the other.

The crawler has a role too, `dht_crawler.sql`, and all tests of `save_pg` run it with that. Its
`the_crawler_needs_all_its_rights_and_no_more` does all that the crawler asks of PostgreSQL, and again
without one right after the other.

**The `process_torrent` worker and the crawler compare their role with their file when they start**, and
end if something is missing (`check_rights` of `bitmagnet-db`). So the file is the only list: what a
deployment has to grant, what the tests grant, and what the program asks for. `planted/rights.toml` has
the faults that this has to notice, in the check and in the file.

`CONTRACT.md` of `bitmagnet-processor` has the same list for whoever deploys the `process_torrent`
worker. The drivers themselves, and the Go worker beside a Rust one, stay superusers.

## What the broken variants show

- **Go off before sole, or sole off before Go is back:** the queue has no full consumer.
- **A worker image that ignores the sole switch:** a guard that reads only the setting passes, and
  the queue is still not served. Check the worker's startup line.
- **A sole worker with a priority bound:** once Go is off, a job above the bound is never claimed. It
  never fails either, so nothing reports it.
- **Split jobs inserted outside the settling transaction:** a crash between the two loses every torrent.
- **Splitting a job of one torrent:** the new job has the fingerprint of the row being settled, so
  `ON CONFLICT DO NOTHING` skips the insert and the torrent is lost. Such a job must fail instead.
- **A standby that ignores the lag, or a claim that ignores row locks:** Go takes jobs the worker
  should have, or is working on.
- **Either side claiming a row the other has locked:** both work on the job, and it settles twice.
- **Publishing the retry job after the settle:** a crash between the two loses the torrents that failed.
- **Publishing it before the write, as in Go:** if the settle fails, the job runs again beside the new
  one, and a torrent can end in two failed jobs.
- **A sole worker while Go still runs:** it fails jobs that Go could do.
- **A deletion that needs a classified neighbour, as in Go:** a job that only deletes ends as
  processed with nothing done. Beside a torrent that fails, the deletion fails too.
- **Deleting without a second look:** a torrent that was renamed since it was read is deleted.

## Checking the real worker

With `SPOCK_TRACE_DIR` set, the sole-mode tests in `worker_pg.rs` record what the database holds
after each poll: the active jobs and their failed runs, the torrents that failed jobs name, the
torrents that are gone, and those whose associations changed. `campaigns.py traces` then asks whether
`sole_settlement.spock` allows each run.

```sh
SPOCK_TRACE_DIR=/tmp/traces cargo test -p bitmagnet-processor --test worker_pg -- \
  --ignored --test-threads=1
docs/dev/rust-rewrite/spec/campaigns.py traces /tmp/traces
```

It also checks that models of broken workers refuse some of the runs, and that the model of the
worker refuses a run in which one fact was changed. Without that, a recording too partial to show a
rule would pass unnoticed. CI runs both in the PostgreSQL job. A run is recorded once: the tests fail
if the folder already holds it, so an old recording cannot stand in for a new one. The runs whose
name starts with `generated` come from [job_parity](#comparing-whole-jobs-with-go), and are reported
as missing until it has run with the same folder.

## Checking each commit of the worker

Those recordings show what is in the database between two polls. They leave out processed rows, and
one poll can commit several times, so a job whose row is gone looks like one that was settled.
`worker_pg/committed_effects.rs` records the same worker commit by commit, and asks the model
`commits` in `sole_settlement.spock`, in which every step that writes is a line of the trace. One
split succeeds. The `COMMIT` of another fails, and it succeeds at the next poll, beside a child that
is queued already. In three more, the worker's own loop is told to stop in the middle of the split.
The queue then holds all of it or nothing, and the next worker goes on from there.

For a job of two torrents, Ephyra gives one of them 1,023, 1,024 or 1,025 sources. Only the
last job should split. A new connection reads the parent and any children before the worker
runs again. The same run in Spock includes the final state after the children have finished.

Ephyra also stops the worker during a split caused by the loader's limit on sources. It varies the
order and number of hashes, whether a hash occurs twice, and when the worker is stopped. Before
another worker can take a job, a new connection reads the parent and every child. Everystate
checks the parent through the stop against `WorkerLoopTrace`. The same run in Spock includes the
children and the next worker's commits. A smaller request must still hit the limit beside a good
torrent.

For one poll with a deletion, a failed lookup and sometimes a local movie, Ephyra varies the
order and repeats hashes. The deletion and any movie are saved together. Then the worker settles
the parent with one retry for the failed lookup, or that transaction rolls back and the parent
still waits. In both cases the test reads the deletion audit and asks the filter about the hash.
The run ends before another poll.

The commands above run this too. Afterwards come the tests of the parts it is made of. One compares
the reader with what `campaigns.txt` expects of the older runs in `/tmp/traces`:

```sh
SPOCK_TRACE_DIR=/tmp/traces cargo test -p bitmagnet-commit-trace \
  --test reader --test observer_pg --test recorded -- --include-ignored --test-threads=1
```

The parts are in `bitmagnet-commit-trace`, which only tests use:

- **`observer`** knows no queue. Triggers in the test database copy each write inside its own
  transaction, so a rollback leaves no copy. The last thing a transaction does is to take the next
  number from a row that stays locked until it has committed, so the numbers are the commit order. A
  sequence, which a rollback does not turn back, counts the writes that were undone. While a
  transaction is still open, its outcome is reported as unknown.
- **`process_torrent`** puts rows in the model's terms: which torrents a job names from its payload,
  what became of each row by its id, and whether a torrent has the content that the test expects. No row
  shows whether a hash is blocked. The filter is asked at the end of each poll, and the last line of the
  poll has the answer.
- **`reader`** gives the trace to `spock_trace`, and compares its last state with what a new
  connection reads. A run can conform, be refused at a line for a reason, end before the database
  does, or be no trace at all, and these are different answers.

| Spoilt on purpose | Answer |
| --- | --- |
| The settle deletes the job's row | Refused at the split: `rows` |
| One child is not inserted | Refused at the split: `active`, `rows` |
| A torrent gets another film | Refused at the persist: `misfiled`, `persisted` |
| A deleted torrent's hash is not blocked | Refused at the end of the poll: `blocked` |
| The last commit is cut off | The model allows it. The database ends elsewhere |
| A field is missing or has a bad value | Malformed, not refused |

The first four are done by a trigger beneath the real worker, which reports success each time. To
check another program, write its projection and use the other two parts as they are.

What this does not show:

- The worker's own state, such as a claim that is held. No line gives it, so Spock fills it in, and
  the test lists these fields. A commit that failed a job could be two steps and is not named.
- Columns that the model does not have, such as `error`, `priority` or the content's title. The test
  compares the new jobs' rows with Go's itself.
- A race between two commits: the observer lets only one through at a time.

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

After a kill the driver checks that the same job is free and unchanged, then removes only the
killed claim's start so the job can run again at once. `lost_claims.spock` separately drives the
pause that a real worker gives the job after a kill.

After every step the database must match the model. The driver asks PostgreSQL which rows are locked,
which torrents have their content row, and each job's status, retries and `run_after`. Only two
things come from the workers: which of them settled a job, and which jobs the worker has refused.

The `bug_` tests misconfigure one side and must fail. They mean something only when `both_workers`
and `sole_worker` pass in the same run, because a broken worker fails them all.

### The worker alone

`sole_worker` is the end of the rollout: Go is off, and the real worker runs in its sole mode. It
must take a due job at any priority, and fail and retry a job where beside Go it would refuse it.
`bug_not_sole` runs the same steps with the settings it has beside Go, and must fail: that worker
leaves the jobs above its bound, and the ones it refuses, to a Go that is no longer there.

### The handoff

`handoff` moves the queue from one to the other. In any order that the install guards allow, Spock
puts Go on standby, turns it off or turns it on again, and makes the worker sole or puts it back
beside Go, up to six times in a run. Jobs keep arriving meanwhile, and the worker can be replaced
while it has a job. Each side gets its own setting: `QUEUE_SERVER_STANDBY_QUEUES` and
`QUEUE_SERVER_DISABLED_QUEUES`, read by the code that starts Go's handlers, and the worker's `sole`.

There are two guards: Go goes off only when the worker is sole, and the worker leaves sole only when
Go is not off. Without them the model leaves a job that nobody takes, after one move.

The driver says which settings it asked for, so it is the queue that shows whether they took effect.
After Go is turned off, Spock still has it poll, and it must take nothing. Two tests get a side that
ignores its setting, and must fail: `bug_go_ignores_off` and `bug_worker_ignores_sole`.

The generated `priority_handoff` campaign in `job_parity` runs both workers on one queue with a
bound of 20 beside Go. Go tries a delayed job first. Rust takes the retry when due through 20
and waits until sole above 20. Then a high priority job arrives after the first has settled.
Go must leave it alone while disabled, even after the standby lag. Rust takes it and fails.
On the way back, Go takes the retry either after the full lag or once active again.

The test checks the signed priorities on every read, including the final read after both
workers poll an empty queue. It maps them to below, at or above the bound for `driven_handoff`.
At most one job is waiting, so this preserves every choice of job in these runs. It cannot
check ordering among competitors or eventual service for retries under continuous arrivals.

Everystate checks the very same observations against
[`PriorityHandoff.tla`](priority_handoff/PriorityHandoff.tla), with no hidden steps.
This is replay only. The chart follows the latest job by ID, its lock and its final writer,
and counts settlements and writes across both jobs. It takes up to 40 steps. The test
requires 36 to 38 lines including the initial state, depending on the two choices above.
The final read must agree with the last line and adds no step.

Ten controls alter a single observation in a recorded run at 20 or 21. These include
taking a retry early, crossing the bound in either direction, leaving a job above the
bound while sole and reporting the wrong worker at settlement. Both models must refuse
at the changed line. Spock must identify the field and Everystate the action.

The `competing_jobs` campaign makes two jobs due together. One priority is below 20 and
the other is at least 20. With two pending jobs the smaller signed number wins. If that
job is a retry, an eligible pending job takes precedence. Beside Go, Rust first excludes
jobs above the bound. The test observes the first lock before letting the handler run,
changes which worker may take the remaining job and checks both committed queue rows
and both content rows.

Spock reads the whole run. [Everystate](competing_jobs/Competing.tla) follows every step from
the two due jobs to the two empty polls. Both readers must refuse a different first lock or
no first lock at that poll. The chart allows four switches, fair polls and successful finishes.
[Lean](../../../../bitmagnet-lean/Bitmagnet/Queue/Competing.lean) proves that for this pair
the three ranks preserve the model's first choice at any signed bound. The proof does not cover
SQL execution, ties or different priorities within one rank.

### A job that has to read again

[`deferred_jobs.spock`](deferred_jobs.spock) starts with one pending job or a retry with a limit
of two. The handler can succeed, fail or say that an input changed before it wrote anything. In
the last case the Go server postpones the whole request for five seconds. The claim bound of
`expired_jobs.spock` covers ordinary attempts. A deferral can add a claim without using a retry.

[`DeferredReply.tla`](deferred_reply/DeferredReply.tla) follows the locked row when one or both
of two inputs changed. A rollback leaves it due. If the reply is lost, only the database can say
which happened. The delay starts at the decision, so a slow commit can use it up. With no other
writer, a live deadline and stable inputs, the next successful run finishes the same job. This
assumes a handler that detects the change and asks for another run before writing.

### A job past its deadline

A job can have a deadline. A worker that claims it later doesn't run it, and since a deadline doesn't
move, no later try could run it either. So the job fails for good at once, whatever retries it has left.

Until [#249](https://github.com/dashed/bitmagnet/issues/249) Go and Rust both gave it another try, and
didn't count the one that it had just had. The job came back after each pause, for ever.
`bug_an_expired_job_is_tried_for_ever` is that design. Nothing in Go, Rust or SQL sets a deadline today.

`drive-both-workers.sh expired` takes the steps of `expired_jobs.spock` with the real workers. A poll is
one step there: claim, work and settle. The driver ends the pause after a failure, and lets a deadline
pass, by changing the row. Rust runs in its sole mode, because beside Go it leaves a job to Go when TMDB
is down, and here a job has to fail. Three tests must fail: in their models, Go or Rust does what it did
before, or both fail every job.

While an old Go still runs beside a new Rust worker, Go can put an expired job off as before. The job
ends when Rust claims it (`every_job_ends_beside_an_old_go`).

### Two jobs for one torrent

Two workers can read the same torrent before either writes. Each deletes the content rows it
saw, except for the one it saves. The old Go worker could leave two rows
(`known_limit_two_rows_for_one_torrent`).

1. Go reads a movie and sees no rows.
2. An import changes the hint to a show and queues a second job.
3. Rust runs that job and saves a show.
4. The old Go worker saves a movie. It never saw the show, so it leaves both rows.

`drive-both-workers.sh same-torrent` runs the two real handlers. They pause at the first request
to TMDB, after the read and before the save. Each worker has to compare versions and give way
if the input changed, even if a rewrite left the hint's value alone. `go_compares` and
`rust_compares` remove one comparison at a time from the model. Neither model may match.

For this one-torrent fixture the jobs have distinct fingerprints. Go postpones the original
job. Rust settles it and queues a replacement. The driver checks the committed rows, advances
the waiting job's due time and gives a replacement the original name. [SameTorrent.tla](same_torrent/SameTorrent.tla)
keeps the two settlements distinct. The other job can finish on either side of the refusal.
Once it has finished and the waiting job is due, either worker can read again on stable inputs.
The chart assumes progress of the workers and clock. The driver interleaves whole steps, so
it cannot establish that the comparison and write hold the right locks.

#### Two Rust workers

A Rust worker compares before it writes ([#48](https://github.com/dashed/bitmagnet/issues/48)). It
saves or deletes a torrent only if nobody has written it since the worker read it. The others go into
a new job, which takes the old one's place in the transaction that settles it. That is not a failure,
and the job's other torrents are not run again. In `same_torrent.spock` this is
`a_changed_torrent_runs_again`: the torrent keeps one row, the current one. If the job counted such a
run as a failure, it could fail for good. If it just ended, the torrent could be left without its row.

`stale_results.spock` has this for jobs of several torrents. Comparing before the write is not enough
there, because the queue refuses a job if an identical one is active:

1. The first worker has a job for one torrent. It has compared the torrent, and is about to write.
2. An import changes this torrent and another one, and queues a job for both.
3. The second worker runs that job. It can't save the first torrent, and puts it back. The queue
   refuses the new job, because the first worker's is identical and still active.
4. The first worker writes what it read, and its job ends. Nobody classifies the torrent again.

So whoever queues a job makes sure that one will run after the change is visible
(`ensure_jobs_after_commit`, see [below](#a-job-for-a-change)). If an identical job waits, that one
does the work. If a worker has it, the queue gets a copy with another fingerprint. In step 3 that is the job for the
first torrent, so it is classified again. Nobody has to look for changes when a job ends, and it does
not matter how the job ends.

This holds because each change of a torrent comes with a job of its own. If an importer can't queue
its job, its transaction fails, and nothing has changed.

`drive-two-rust-workers.sh` takes the steps of that model with two real workers. PostgreSQL stops them
in the middle of their own statements and commits, so imports, new sources and the other worker have
to get past the locks that they hold there. Spock compares every state with the model.
`a_job_beside_a_running_one` goes straight to the history above, and `is_not_refused_in_silence` must
fail: in its model the queue refuses the job of step 3. `a_worker_that_is_stopped_before_it_ends` ends
the connection that holds the job, after the worker has written and before the job is done.
`a_worker_that_is_stopped_beside_a_failure` does that when TMDB has failed for the other torrent of
the job. No job of its own names that torrent yet, so the old job has to come back. In
`a_job_that_runs_out_of_time` TMDB does not answer, and the worker drops the run. In
`a_job_with_a_refused_value` PostgreSQL refuses a value in the middle of a save, and doesn't say whose it
is. Nothing is saved then, and each torrent gets a job of its own.

Three tests have only one way through, because chance seldom finds what they do, or not at once. In
`a_torrent_that_fails_twice` the torrent that failed fails in the second run too, and gets a job of
its own. In `a_changed_torrent_beside_a_good_one` something writes one of two torrents after the worker
has read them. The other one is saved, and the first is put back. In `a_split_and_then_each_torrent` a job
is split, and then each torrent is saved on its own. On the first two ways the real worker
must not fit the models of a worker that forgets what failed, saves everything or puts everything back.

```sh
export BITMAGNET_PROCESSOR_TEST_DATABASE_URL=...   # migrated, and used by nothing else
spock test docs/dev/rust-rewrite/spec/stale_results.spock
```

## A batch that meets an active job

A batch job queues one `process_torrent` job for each page of torrents and, if there is another
chunk, one job for that chunk. Rust commits them together with the settlement of the batch job.
Go commits them first. `queue_jobs` allows one active row per fingerprint, and a page's fingerprint
does not say which batch asked for it. So a batch can meet a job of an earlier one. What it does
then has changed twice:

1. **It failed.** One job left over, such as one that waits for its retry, failed the whole insert,
   and none of the pages were queued. After three tries the batch job failed, and the pages of its
   chunk and of every later one were never queued. `bug_a_leftover_drops_the_rest` is that design. Rust
   did this until migration 37, and Go until migration 39.
2. **It skipped the page.** An active job was enough, even one that was already running. Such a job
   may have read its torrents before the request, so a change made in between waited for the next
   request. `bug_a_running_job_is_enough` is that design.
3. **It makes sure that a job reads the page after the request.** A job that waits is enough, and its
   row stays locked until the batch has committed. If all jobs of the page run, it gets one more.
   `ensure_process_torrent_jobs` does this, [for the crawlers too](#a-job-for-a-change).

Go and Rust both do the last one now. The next chunk's job is still skipped if it is active, running
or not: it belongs to the same batch and asks for the same.

One limit stays, `known_limit_failing_every_time_drops_the_rest`: a batch job whose insert fails on
every try ends as `failed`, and its chunk and the later ones are not queued. The job then says so
itself, and can be queued again. To try without end would hide the error.

The model leaves out changed flags and pages that overlap only in part. Those give different
fingerprints, so they don't meet.

### Driving the real batch worker

For each step that `spock test` picks from the `driven` models, `drive-batch-worker.sh` has the real
code take it, on a copy of the migrated database:

- **The batch jobs:** the program `bitmagnet-process-torrent-batch`, in a process of its own. A
  trigger in the copy holds it between its insert and its settle. From there a step lets it settle, or
  kills it with SIGKILL.
- **The page jobs:** the queue's own claim and settle. The handler is a stand-in that only reads the
  torrents, so the driver can see whether a job started after a request.
- **A failed insert:** a trigger raises an error, and the worker's own retry follows.

The program connects as a role that may only execute the batch functions, and those belong to a role
without a login. Both come from `testdata/roles/process_torrent_batch.sql`, so a right that is
missing there fails the run.

The driver decides which job is due, by moving `run_after`. After every step it reads the state back:
each batch job with its failures, each page's jobs with their payload, flags and priority, which rows
are locked, and whether an insert changed a job that was waiting. Every state must also satisfy
`every_page_is_read_again`.

A test passes the model's bounds to the driver (`kills=1 failures=1 runners=2`), because the real worker has
none. Spock also asks for steps that the model forbids, one in ten, and the worker must refuse them.

Four broken inserts must fail. `bug_strict_insert` is the function as it was before migration 37, and
`bug_skips_running` as it was before migration 39, both taken from the migrations. `bug_resets_active`
starts a waiting job over, and `bug_queues_nothing` settles its batch jobs without a page.

```sh
export BITMAGNET_QUEUE_TEST_DATABASE_URL=...   # migrated, and used by nothing else
spock test docs/dev/rust-rewrite/spec/batch_queue.spock
```

The worker polls once a second, so a run takes about 7 seconds. Groups of seeds can run at the same
time, each on its own copy: `--test batch_worker --seed-start 10 --seeds 10`.

`worker_pg::batch_restart::a_settled_page_survives_a_restart` runs two requests for the same
four pages. When the second request arrives, page zero either waits or has a reader holding
the old version. Each case runs uninterrupted and with the process killed after the first
chunk commits. A new process handles the second request after a stop.

With page zero waiting, a fifth run sends SIGTERM while PostgreSQL holds the first parent's
update. The driver waits for the program to acknowledge the signal. Before sending it and
again before releasing the update, another connection must still see only the pending
parent. The program must exit successfully and the commit observer must see both page jobs,
the continuation and the parent settlement in one transaction.

All runs must refuse an early poll, preserve a retry across the second request, recover from
one failed insert and read the changed torrents on all four pages. The driver selects the
next due job. The page handler only reads version markers. The observer compares the commits
with a fresh read after the last poll.

The `driven` model checks 15 actions with page zero waiting and 17 with its first reader
already running. The signal, process exits and empty polls are checked separately. Neither
stop is the model's in-flight kill, which rolls back the chunk.
Run it on the migrated disposable `bitmagnet_processor_writer_load_test` in
`BITMAGNET_PROCESSOR_TEST_DATABASE_URL`, with no other connections to that database.

```sh
cargo test --manifest-path bitmagnet-rs/Cargo.toml -p bitmagnet-processor --test worker_pg -- \
  --ignored --exact batch_restart::a_settled_page_survives_a_restart --test-threads=1
```

## A job for a change

Whoever changes a torrent needs a job that reads it afterwards. The queue takes no second active job
with the same fingerprint, and an insert that skips the conflict is not enough: the job that is there
may be running, and have read the torrent before the change. `ensure_process_torrent_jobs` of
migration 38 is for all of them. In Rust `ensure_jobs_after_commit` in `bitmagnet-queue` calls it, and
in Go the crawler, importer, blob migration and extension backfill call `EnsureJobsAfterCommit` in `internal/queue`.
It runs in the transaction that makes the change:

1. Insert the job. If the queue takes it, that is all.
2. Otherwise look at the job and its copies. If one waits, lock its row until the commit. No worker
   can claim it before, so it reads the change.
3. Otherwise each of them runs, or did so during the look. Insert the next copy, which has the same
   payload and a fingerprint of its own, and start at 2 again if someone else was faster. After 1,000
   rounds that is an error, so a call always ends.

`ensure_job.spock` takes these steps one after the other, with two transactions that also fail, and
with jobs that are claimed, end, fail, and put back what they did not do. The look is one statement,
but PostgreSQL reads the queue first and locks the rows afterwards, one by one. So it is several steps
too, and workers go on in between. Each `bug_` model leaves out one thing: the look, the lock, the
fixed order of the jobs, or saying which job is its own when a job asks for the same one again.
`bug_all_before_a_copy_run_at_once` is a rule that asks too much instead. One worker that ends number 1
and claims number 2 during a look gets the caller to add number 3.

### Driving the real operation

For each step that `spock test` picks, `drive-ensure-job.sh` has the real code take it, on a copy of
the migrated database:

- **The transactions** call `ensure_jobs_after_commit`, or Go's `EnsureJobsAfterCommit` in a process of
  its own (`real_ensure_job_called_by_go`, `real_ensure_job_for_each_torrent_called_by_go`). A trigger
  in the copy holds each after every insert, whether the queue took the job or not, so a job can end
  or be claimed between two statements. One transaction hands in its jobs in the opposite order.
- **The jobs** are claimed and settled by the Rust queue, or by Go's real queue server in a process
  of its own (`real_ensure_job_beside_go`). The handler does nothing until a step ends it.

The code is not held inside a look, so the tests use models in which the look is one step. Two cases in
`tests/ensure_job` hold it there, in a copy of the function that waits after it has read the queue.

After every step the driver reads from PostgreSQL which jobs are active, who has locked their rows,
which jobs an open transaction has added, and which changes are committed. It knows itself what a job
has read, since it reads the changes when the job is claimed.

`bug_real_ensure_job_only_inserts` is the insert that skips active jobs, beside each of the two
workers. It must fail.

```sh
export BITMAGNET_QUEUE_TEST_DATABASE_URL=...   # migrated, and used by nothing else
spock test docs/dev/rust-rewrite/spec/ensure_job.spock
```

### A job that is replaced by others

A worker that can't do its job in one go asks for others in its place, in the transaction that ends
it. An insert waits for a transaction that has ended the same job and is still open. The worker used to
end its job first, because the look would have found the job itself, which seems to wait: a transaction
doesn't notice its own lock. So two workers that replaced their jobs by each other's waited for each
other, until PostgreSQL ended one of them with a deadlock.

Now the new jobs come first and the end of the job last, and the worker says which job is its own
(migration 45). `job_splits.spock` has the statements one by one, and its two `bug_` models are the old
order, and the new one without the name of the job. `tests/queue_pg/splits.rs` in `bitmagnet-queue`
brings the real worker into both circles that were possible, beside another worker and beside a save of
the crawler: a third transaction holds a job that both want, until both wait for it.

`spock test` also picks each statement of two real workers and of the crawler's call. PostgreSQL stops them
before every insert, before the end of a job and before the commit, and says who has added, claimed, ended
or held which job. An insert that would wait for somebody is one that the model doesn't allow. So before
one goes on, the driver tries the same insert in another session. If that one has to wait for a third, the
driver refuses the step. `before_with_the_settle_first` takes the old order through the same steps:
somebody waits exactly where the model says so, and `before_two_wait_for_each_other_for_real` gets two
workers into the circle.

### A job that is due now

A job that has failed waits for its next try, for hours in the end. That is enough for the crawler,
and not for a user who asks for a new classification. With its last argument, `due_now`, the function
makes the job that it finds due (migration 43, and `ensure_jobs_due_now` in Rust).

The obvious way is a statement of its own that makes the job due, before the function or after it.
`bug_a_pull_before_the_look` and `bug_a_pull_after_the_look` show why that isn't enough. The crawler
holds the job, the statement passes over it, and the function takes it, as it can share the crawler's
lock. The user hears that it is done, and nothing is due for hours. So it is one step: the lock that
finds the job is the one under which it changes, and if somebody else holds the job, there is a copy.

That has a price, which `limit_one_copy_for_a_lock` shows: the lock of a transaction can cost a copy,
and not only a job that runs.

`drive-job-due-now.sh` has the real functions and the real worker take the steps. Three transactions
are open at once, two users and the crawler, in Rust or in Go. The worker claims a job only if it is
due, so the driver doesn't have to believe the row. A call that has to wait for another is taken back,
because the model doesn't take that step then. The two ways above are driven too, and must fail.

## What the crawler saves

The crawler collects up to 1,000 torrents, and saves them with their jobs in one transaction. An active
job for the same torrents used to roll back all of them, in Go and in Rust. Now the writer asks for its
jobs as [above](#a-job-for-a-change).

One name that PostgreSQL refuses, or a restart of PostgreSQL, used to cost the Rust crawler the whole
batch too. Now it asks of each error what that says about the batch:

| Error | What the crawler does |
| --- | --- |
| A lock that somebody keeps, a deadlock, no connection, no right, a full disk | It saves the same batch again, for as long as it takes |
| A value that is refused, too much time or memory | It halves the batch, down to one torrent |
| Anything else, such as a connection that breaks | It saves the same batch again. After three times it halves it |

A torrent that is not refused is given up only if PostgreSQL can save something else at that moment. If
a commit got no reply, the batch may be saved. It is tried again and halved like any other, as it makes no
difference whether a torrent is saved twice. But no later error can say that one of its torrents is not
saved: it ends as saved, or as unknown.

Before it saves, it asks which torrents of the batch are blocked, and which are there under another hash.
A question has a minute for its answer. Without one it asks again, for as long as it takes, as nobody can
say whether the batch may be saved. The triage asks in the same way before it drops a hash or asks peers
for its torrent. Go drops the whole batch there.

`crawler_save.spock` has two crawlers whose batches overlap, and jobs that wait, run and fail. A
statement can fail for each of these reasons, PostgreSQL can be unable to save anything for a while, a
commit can fail, its reply can get lost, and a crawler can be killed. The rules:

- Each torrent that is new or has changed has a job that will read it as it is now, or has been read.
- A batch is saved whole, or nothing of it is. If it was halved, that goes for each half.
- What a crawler counts as saved is saved, and what it counts as refused or given up is not.
- An active job costs no torrent, and neither does one error that may pass.
- No torrent is lost because of another one in its batch.
- No torrent is given up while PostgreSQL can save nothing.
- Nothing is saved as long as the question about it has no answer.

Recording peer counts increments a sighting count. Repeating an unanswered scrape could count the
same sighting twice. In `source_commits.spock` a new scrape can follow an unanswered one. A connection
can break before the commit reaches PostgreSQL or after the commit takes effect. In both cases the
worker reports the whole batch as unknown. The same holds if the worker gives up waiting while the
proxy still has the commit. An acknowledgement accounts for two saved sources and one missing torrent.

`save_pg::sources::a_batch_counts_as_saved_only_if_postgresql_says_so` takes these four paths in one
order. It compares the worker's counts with the model and reads both rows independently while the
proxy holds the commit, after each attempt and once more at the end. There is no competing writer.

[SourceCommit.tla](source_commits/SourceCommit.tla) checks one more observation per scrape. When
the proxy releases a commit, the test waits for PostgreSQL and checks whether the sightings changed.
On expiry the worker has given up and the proxy still holds the commit. This distinguishes the order
of events even when the worker reports the same counts. There are four rounds. At each round the
model allows all four outcomes and requires progress under weak fairness. The test checks that
Everystate refuses a missing increment after a lost reply and an early release on expiry.
The two checkers support partial readings. The test requires all the fields for each step and checks
that the two traces agree on their shared observations.

`as_before` is what Go and Rust did, and loses a batch to an active job. The `bug_` models show why a job
can't be skipped if one is active, or added after the commit: a job that runs may have read the torrents
before they changed, and a crawler can be killed in between. Three more are about the last two rules: a
crawler that doesn't halve, one that doesn't ask whether anything can be saved, and one that asks before
the try and not after it. And without an answer a crawler can neither go on nor give up.

`drive-crawler-save.sh` has the real worker and the real writer take each step on PostgreSQL. All their
connections go through a proxy that holds each `BEGIN` and `COMMIT` until a step decides what becomes of
it. What it asks goes through another one, which can hold every answer. The jobs are claimed and settled
by the Rust queue, with a handler that only reads the torrents. What is saved is read over other
connections. Five `bug_` tests must fail: a crawler that loses its batch to an active job, one that saves
nothing, one each that takes a missing reply for success and success for a missing reply, and one that
saves without an answer.

Two `bug_` models are about a batch that may be saved: one forgets that when it is halved, and the other
gives it up as a whole, so that one refused torrent costs the rest.

Two generated campaigns are beside it. In `crawler_saves` two crawlers, two workers and others who ask
for jobs run at once on real batches of up to 180 torrents, with failing statements, lost replies, kills,
up to two torrents that PostgreSQL refuses and up to three blocks under either hash. Each try must
end as in the table, and at the end the last
change of each torrent must have been read. `crawler_rows` gives generated
info dictionaries to the crawlers in Go and in Rust, and compares all rows that they write.

Not in the model, but as cases in `save_pg/`: a real lock, a torrent that really takes too long, a commit
that is never answered, and one that PostgreSQL refuses. `sources` has them for the crawler's other writer,
which counts how often a torrent was seen. It doesn't save again what may be saved.

```sh
export BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL=...   # migrated, and used by nothing else
spock test docs/dev/rust-rewrite/spec/crawler_save.spock

go test -tags integration -c -o /tmp/crawlerrows ./internal/dhtcrawler
cd bitmagnet-rs
BITMAGNET_CRAWLER_ROWS_GO=/tmp/crawlerrows cargo test -p bitmagnet-dht-crawler --test save_pg -- --ignored
```

## A torrent with two info hashes

A torrent of versions 1 and 2 at once (a hybrid) has a hash of each version, and the DHT knows it under
both. The crawler saves it once, under the hash that comes first. It used to look only for that one. So
whenever a node named the other hash, it asked for the peers and the metadata again, and dropped them at
the end as `v2_duplicate`. And if somebody had deleted and blocked the torrent, it came back under the
hash that nobody had blocked.

Now the triage also looks for torrents that have the hash as one of their two, and the save asks for all
hashes of a torrent whether they are blocked. The rules of `torrent_two_names.spock`:

- Of a torrent there is one row at most.
- A torrent that is saved is not asked for, under neither hash. If its files are missing, it still is,
  but only under the hash that it has here: what comes for the other one would not be saved.
- Until it is saved, both hashes can be asked for. That is once at most for each of them, start and
  deletion.
- A torrent that we don't have is asked for, also after somebody has deleted it without blocking it.
- One that was deleted and blocked doesn't come back, under neither hash.
- A row goes only if somebody deletes it, also if the filter of the blocked hashes is wrong. It takes
  about 1 of 1,000 for a blocked one that isn't. Such a torrent is left out if we don't have it.

`drive-two-names.sh` has the real triage, the real save and the real list of blocked hashes in Go take
each step on PostgreSQL, and `drive-two-names-rust.sh` those of the Rust crawler. Each driver plays the
nodes, the peers and whoever deletes a torrent. Four `bug_`
tests must fail: the triage as it was, the save as it was, a save that blocks a torrent which we have,
and a crawler that refuses everything.

Random steps rarely lead to a save of a torrent that we have already and that seems to be blocked: we estimate
1 of 400 runs. So `wrong_about_a_row` only has the steps that lead there, and about half of its
runs do.

```sh
POSTGRES_DSN=postgres://.. BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL=postgres://.. \
  spock test docs/dev/rust-rewrite/spec/torrent_two_names.spock
```

## Deleted while it is saved

A batch of the crawler can wait for the database for as long as that is away. Somebody can delete and
block one of its torrents meanwhile. The crawler used to ask only once whether its torrents are blocked,
before its first try, so such a torrent came back. A deletion had a hole too: `DELETE` doesn't see a row
that another transaction has written and not committed. So it blocked the hash, and the torrent was there
a moment later.

Now both look once more, and the lock of the filter says who comes first:

- **The save** writes the torrents, takes the lock together with other saves, and then asks. If one is
  blocked, it rolls back and saves the others in a new transaction.
- **A direct deletion by hash** deletes in hash order, takes the lock for itself, writes the filter
  and checks for the torrents again. If one is there, it rolls back and begins anew. After four
  crossings it returns an error. None of those attempts has deleted or blocked anything.
  Deletions by version and by what a user saw keep their own torrent and source checks.

`blocked_while_saving.spock` has the rules, and what goes wrong otherwise. The question can't come before
the torrents are written: then a save has the filter and waits for the row, while a deletion has the row
and waits for the filter. The lock and the question can't be one statement, because that wouldn't see what
has changed while it waited. And a save can't delete again what it has written, since a scrape can hold the
torrent and wait for the save.

`drive-blocked-while-saving.sh` has two real saves and two real deletions take each step on PostgreSQL. A
proxy holds each of them before its next statement. There are two tests of 200 runs, since one order hides
half of it. If everybody may begin at once, the deletions are nearly always done before a save asks, and
hardly a run saves the torrent. In `real_deletions_after_a_save` they begin once a save has written it, and
only replies get lost. Then in most runs a save commits, and in many a deletion begins anew.

Four `bug_` tests must fail: a save without the lock, one that doesn't ask, a deletion that doesn't look
again, and programs that refuse everything. The proxy makes the first three out of the right programs, as it
changes what the server gets.

Each refusal by the filter rolls the batch back. The remaining torrents are written again, so
another block during the retry can cost another write. The filter can also give a false positive
for about 1 of 1,000 hashes.

**Go's deletion doesn't look again.** If it runs while the Rust crawler saves the torrent, the torrent
stays (`known_limit_go_does_not_look_again`). Go's crawler asks once before it saves, so there a blocked
one can come back too.

```sh
BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL=postgres://.. \
  spock test docs/dev/rust-rewrite/spec/blocked_while_saving.spock
```

## One loop for the queue workers

Two Rust programs take jobs from `queue_jobs`, and both run on the same loop (`worker::work` in
`bitmagnet-queue`). `queue_worker.spock` says what it has to do, in `one_loop`. This is what the
programs do:

| | Batch worker | `process_torrent` worker |
| --- | --- | --- |
| No database at the start | exits with 1 | the same |
| Nothing is due | polls again after the interval | the same, give or take a jitter if one is set |
| A job is done | polls again at once | the same |
| The claim fails, or PostgreSQL gives no answer | logs it, and polls again after the interval | the same |
| PostgreSQL refuses the settle | the same | logs it, skips the job for a while, and polls again at once |
| The handler fails or takes too long | the job is tried again later | the same |
| It cannot take a job | takes every job of its queue | leaves it, and skips it for a while |
| `SIGTERM` while it waits | exits with 0 | the same |
| `SIGTERM` during a claim | drops the claim, and exits with 0 | the same |
| `SIGTERM` during a job | waits for up to 20 seconds, and exits with 0 | the same |
| `SIGTERM` during a `COMMIT` | waits for up to 20 seconds, and exits with 0 | the same |
| Health check | none | `/livez` |

What differs belongs to the queues.

### Driving the real queue workers

For each step that `spock test` picks, `drive-queue-worker.sh` has one of the real programs take it,
in a process of its own, with a real `SIGTERM` or `SIGKILL`. The driver treats the two alike. It
stops them only from outside:

- Both handlers read `torrents`, which the driver has locked until the job may go on.
- The program reaches PostgreSQL through a proxy. It can break a connection, leave a claim without an
  answer, hold the `COMMIT` of a job, and lose the answer to it.
- Only the job that Spock named is due. After a stop every job is, so a worker that still claims is
  caught.

The rows, who has them locked, and the exit status are read from PostgreSQL and the process. After
each database error the worker's `/metrics` must have counted it.

| Test | Result |
| --- | --- |
| `batch_worker` | It does what one loop has to |
| `batch_worker_with_hanging_commits` | The same for a job that it drops during its `COMMIT`, which then gets through or does not |
| `batch_worker_told_twice` | It has a job at two stops, and an hour for it each time. A second signal ends that at once |
| `process_torrent_worker` | The same |
| `process_torrent_worker_with_a_stalled_claim` | The same for a stop while the claim has no answer. Until [#53](https://github.com/dashed/bitmagnet/issues/53) it waited for the claim, and ran its job |
| `bug_process_torrent_waits_for_its_claim` | If it hears of the stop only when the claim has an answer: refused at the stop, as it still runs |
| `bug_batch_waits_for_its_job` | With a grace of an hour: refused when the time that a stop gives is over, as the worker still runs |
| `bug_batch_is_restarted_at_once` | With a supervisor that ends it at an error and starts it again: refused at the error, as it polls without a pause |
| `bug_process_torrent_refuses_everything` | Refused at the first job that it does not take |

### Driving a worker that can't settle a job

`drive-refused-settles.sh` takes the steps of `refused_settles.spock` with the real `process_torrent`
worker, one poll at a time. A trigger refuses to settle two of the three jobs, until the step `repair`. The
worker has the rights of its role and its usual ten minutes for such a job, and the driver moves the clock on
by four minutes before each poll. So a job is left alone for two polls, as in the model.

A job counts as waiting only if its whole row is as it was. What a refused settle has tried is gone with
the rollback, so the trigger also counts the tries in a sequence, which keeps them.

| Test | Result |
| --- | --- |
| `process_torrent_worker` | The jobs behind the two are done, and these as well after the repair |
| `before_the_repair` | The same without a repair, so that every run has polls in which both are refused |
| `with_one_place` | With room for one job only, the other one is tried again and again, as the model says |
| `bug_forgets_it_at_once` | If it leaves no job alone: refused at the next poll, which tries the same job |
| `bug_leaves_it_alone_for_ever` | Refused at the poll at which the job should have been tried again |
| `bug_gives_it_up` | If the job ends as failed: refused at that poll |

```sh
export BITMAGNET_QUEUE_TEST_DATABASE_URL=...   # migrated, and used by nothing else
spock test docs/dev/rust-rewrite/spec/queue_worker.spock
```

In the runs the interval is 1 second, and a stop gives a job 8 seconds.

The batch worker refuses no job. The tests in `worker.rs` and `queue_pg.rs` of `bitmagnet-queue` check
what the shared loop does with a refused one: it is not polled again at once. They also check the limit
of a job, and the count of dropped jobs.

## Cleaning up finished jobs

A finished job stays in `queue_jobs` for its `archival_duration` after it ran, 7 days by default. Then a
cleaner deletes it. Go's queue server has one, and so has the worker loop in Rust if its program asks
for it. `queue_cleanup.spock` has both, the switch from one to the other, and the way back. In `cleanup`

- only finished jobs whose time is up are deleted, and a sweep that succeeds leaves none of them, but
  for what somebody else has locked
- a cleaner is turned off only while the other one is asked for, and has said that it has swept
- a sweep waits for nobody, and a stop does not wait for a sweep
- a cleaner says that it has swept only if it has, also when there was nothing to delete. If the answer
  to its commit is lost, it says nothing, and the next sweep finds what is left

The `before_` models are how the cleaners differed from that before #33, one thing at a time:

| Model | Before |
| --- | --- |
| `before_one_statement_deletes_everything` | One statement deleted all there was. If that was more than it got done in its time, nothing was ever deleted again |
| `before_a_cleaner_waits_for_the_other` | A sweep waited for a row that somebody had locked |
| `before_a_job_without_a_time_stays` | A finished job without `ran_at` was kept for ever |
| `before_a_stop_waits_for_the_sweep` | Rust's loop waited for its sweep, however long that took |
| `before_a_cleaner_says_nothing` | A sweep that deleted nothing and no sweep looked the same |
| `before_no_program_cleans_up` | With Go turned off, nobody would have cleaned up |

`cleanup_owner.spock` is the loop of the worker that cleans up: a batch of jobs to delete is a step
between two polls, or in a pause. Its `bug_` models sweep only after a job, only in a pause, delete
everything before the next poll, or try again at once after an error.

`drive-queue-cleanup.sh` has both real cleaners take the steps that `spock test` picks, on one
PostgreSQL. Go's runs in the driver, and Rust's in a process of its own, as a step of the shared loop
with the batch worker's queue. `cleaners` gives that worker no job, and `cleaners_beside_jobs` always
one. In both a cleaner is seldom told to stop or killed while its sweep is open, so
`cleaners_interrupted` picks its steps so that it often is. The Rust process has the rights of the
batch worker and no others (`testdata/roles/process_torrent_batch.sql`): it calls functions, and
reaches no table. The driver sets the clock that both ask, and nothing else in them is changed. It
holds a sweep in the middle of its statement, cancels one, cuts a connection once PostgreSQL has
committed, and kills either side. After every step it reads the jobs, their locks and the committed
sweeps from PostgreSQL, and from each cleaner the metric that it shows.

```sh
POSTGRES_DSN=postgres://... spock test docs/dev/rust-rewrite/spec/queue_cleanup.spock
```

The four `bug_real_cleaners_` and `bug_nobody_` tests must fail: both cleaners ignore the status, delete
nothing, or delete a job at the moment it is due, or the Rust worker never starts.

`cleanup_parity.rs` has Go and Rust sweep the same generated jobs, with every kind of time and duration
that PostgreSQL has. What must go is worked out beside them. It also breaks Rust's function in eleven
ways, each of which the same jobs must show, and changes jobs in the middle of a sweep.

What is not in the models: how long a statement takes, and how many jobs fit in a batch. The tests in
`queue_pg.rs` and `cleanup_integration_test.go` have a backlog of several batches, and a table that
stays locked. A job that takes long makes a sweep wait, for up to the job timeout.

### Who deletes old jobs through a restart?

[CleanupRestart](cleanup_restart/CleanupRestart.tla) checks one cleanup handoff and
rollback for #59. The Go queue registry starts with both job handlers disabled.
A successful batch job alone cannot release Go. An old binary ignoring the cleanup
setting could do that much. Each new cleaner must commit the deletion of a freshly
overdue job. With Rust the deletion has to precede the batch settlement.

The controller can kill Rust once, before or after stopping Go. The latter order
leaves cleanup unattended until Rust restarts. On the way back the Go registry
has to sweep again before Rust stops. The chart assumes successful starts,
a responsive database and fair scheduling of the remaining steps.
`bug_credits_a_poll` leaves no cleaner after the default worker settles a batch.
`bug_never_restarts` prevents recovery.

Run the rehearsal from the repository root with Everystate on PATH and
`BITMAGNET_PROCESSOR_TEST_DATABASE_URL` set to a migrated, **disposable**
`bitmagnet_processor_writer_load_test`. It empties the worker tables.

```sh
tmp=$(mktemp -d)
go test -tags integration -c -o "$tmp/queue.test" ./internal/queue/server
BITMAGNET_QUEUE_SERVER_TEST="$tmp/queue.test" cargo test --manifest-path bitmagnet-rs/Cargo.toml \
  -p bitmagnet-processor --test worker_pg -- --ignored --exact cleanup_restart::startup_and_recovery
```

Ephyra varies the stop order, the optional poll with cleanup off and the time
left before expiry. The test starts the batch executable, checks each writer
in the commit log and reads the final queue independently. Everystate replays
the controller steps, including the number of deletions and settled jobs.
`queue_cleanup::driven` in Spock replays the marker through each sweep, kill and
restart. Each checker has to refuse a trace with a missing deletion.

The rehearsal uses an empty batch page and a pending single job that must stay
untouched. It covers the startup sweep, assumes no second scheduled sweep and
uses a Go test process with the real registry. Full application startup, queue
ownership for ordinary work and schema changes remain separate.

### Can Go finish the next child from the Rust batch worker?

The second #59 rehearsal uses the same server binary, disposable database and
prerequisites as the cleanup test above. Run this one with

```sh
BITMAGNET_QUEUE_SERVER_TEST="$tmp/queue.test" cargo test --manifest-path bitmagnet-rs/Cargo.toml \
  -p bitmagnet-processor --test worker_pg -- --ignored --exact \
  cleanup_restart::owners::rust_handles_one_child_and_go_handles_the_next
```

The Go registry first has its single handler enabled. Rust starts the batch
executable with cleanup enabled. The single worker uses the real
`ProcessTorrentWorker::run_once` with an in-process resolver that must receive
no calls. The controller selects sole admission before Go stops.

With **Go absent**, two one-torrent pages settle. Each page must create exactly
one child in its settlement transaction. External lookups are off. Both children
are produced at priority 4. To exercise previously stored jobs in #50 the test
explicitly varies priority after checking the payload and fingerprint.

* Rust settles the first child, including examples stored at 21 and the largest
  signed 32-bit priority. Sole admission must ignore the old bound of 20.
* Go returns on standby and removes an overdue job. After the last page
  settles, the Rust batch worker stops. The Rust single worker respects the
  shared priority limit again and must leave the second child for Go.
* Before the standby lag elapses Go returns to active service and settles that
  same child. Its handling must preserve the first job and content row versions.

A lock on the torrents table exposes each claim before the worker can write.
The test records the waiting session, whether another connection can lock the
job and the visible content and job rows. Both
[`both_workers::driven_handoff`](both_workers.spock) and
[PriorityHandoff](priority_handoff/PriorityHandoff.tla) check the same single-job
steps. Removing the observed Rust claim must fail both checks. A separate commit
observer checks cleanup, parent and child commits, and settled job identities.

These finite histories assume a responsive database and no other producers.
They do not measure service under sustained arrivals, API availability,
deployment settings or recovery of an interrupted write.

## Driving the real worker through deletions

In `delete_jobs.spock`, jobs name torrents that the classifier deletes, classifies or fails on, in
any mix. A torrent can be renamed, deleted or brought back while a job runs, and also between jobs. A
deletion and a settle can fail. The transaction that deletes a torrent also blocks its hash, so a job
that runs again knows what became of a torrent that is gone.

`drive-delete-worker.sh` has the real sole worker take the steps that `spock test` picks, on
PostgreSQL. The driver stops the worker from outside, with a table lock and a trigger, once it has
read a job's torrents and once it wants to settle. After every step it reads the torrents, the jobs,
the audit rows and the blocking filter from the database. TMDB is a stand-in that always fails.

```sh
BITMAGNET_PROCESSOR_TEST_DATABASE_URL=postgres://... \
  spock test docs/dev/rust-rewrite/spec/delete_jobs.spock
```

The URL names a migrated database that nothing else is connected to. The driver works in a copy.

- `delete_worker` must match the model. 27 seeds give the three torrents every mix of kinds.
- `a_change` must match too. It aims at steps that random runs seldom take in this order: a job reads a
  torrent to delete it, the torrent is renamed or written again, and then the job goes on.
- `a_second_run` must match too, and has only one way through: a job deletes its torrent, the settle
  fails, and the job runs again. The models that block nothing or miss what they have deleted take the
  same way.
- `bug_deletes_nothing` and `bug_needs_a_neighbour` break the deletion in the database, and must
  fail. The second is Go's rule, and the worker's before
  [#47](https://github.com/dashed/bitmagnet/issues/47).
- The other tests hold the unbroken worker against models that it must not fit. They delete only beside
  a classified torrent, publish the retry job before the write, don't look twice, block a torrent that
  they leave alone, block nothing, or miss a torrent that they have deleted.

## Where a blocked hash is kept

When the classifier deletes a torrent, its hash goes into a filter, so that the crawler does not save
the torrent again. Go and Rust share the filter, which is one large object of 25 MB.

The filter ages slowly, and so it forgets. It has a fixed size, and each hash that is added lowers a few
cells of others. Three later additions that hit the same cell of a hash are enough, as
`stable_filter.spock` shows, and tests with the real filters of Go and Rust. By calculation, a filter of
this size no longer finds one hash in fifteen after a million others. Time alone changes nothing. No
design below changes the ageing. They differ in whether a hash gets to the filter, and whether another
writer undoes it there.

`blocked_hashes.spock` compares where the hash can be until then
([#34](https://github.com/dashed/bitmagnet/issues/34)):

| | In memory, as in Go | In a row, moved by a flush | In the filter at once, as in Rust |
| --- | --- | --- | --- |
| A killed worker forgets hashes | **Yes** | No | No |
| A job that runs again fails over a torrent that it deleted | **Yes** | No, if it asks | No, if it asks |
| A crawler that asks the database hears of a hash | After the flush | At once | At once |
| Go's crawler hears of it | After the flush, and up to 5 minutes | the same | After up to 5 minutes |
| Needs a flush, and something that starts it | Yes | Yes | No |

The row can be in a table of its own, or be a job in `queue_jobs`: the steps are the same. The models
have two processes that work on two torrents. One transaction can be open while the other process, an
import or the crawler does something. Any of them can fail, commit unheard, or be killed.

What each needs is shown by a `bug_` model:

- The hash is written in the transaction that deletes. Before it, a rollback leaves a good torrent
  blocked. After it, a kill forgets the hash.
- Whoever writes the filter takes its lock first, and reads it in a later statement. A statement
  that does both sees the filter as it was before the wait, and drops what was written meanwhile.
  Go does it right too.
- The filter's lock comes last, after the torrents, because Go's flush takes them in that order. The
  other way round, the two can wait for each other. `deletion_locks.spock` checks the order for
  several torrents, which ours take in the order of their hashes. Hints come after the torrents: a
  deletion that locked them first could wait for an importer that waited for it.
- A flush removes only the rows that it has read, in the transaction that writes the filter. It
  leaves out what has come back, and something has to start it.
- Whoever has waited too long for the filter leaves the job as it was, and takes it again after a
  while. If it left the job alone for good, nobody would do it.

`shared_filter.spock` takes the design that was chosen, the filter at once, to real processes: two of
ours, or one of ours and Go's manager. `drive-shared-filter.sh` starts them, stops each transaction in
its commit, and kills processes with `SIGKILL`. After each step it compares who waits for what, which
torrents there are and what is blocked, as PostgreSQL has them. Ours is broken on purpose in four
tests: it reads the filter before it waits, takes the filter before the torrents, deletes later what
it has reported as failed, or refuses.

The generated `classified_filter` test uses the same driver with **two Go writers**. The ordinary
manager commits one deletion. The other process uses `WithClassifiedDeletion` for a row it already
holds, in the immediate role called `rust` by the model. A trigger refuses its first deletion. After
the trigger is cleared the test runs both commit orders. In each, the waiter must keep the mark
that the first writer just published. Rust reads the committed rows, filter and waits independently.

Spock and the [13-state chart](classified_filter/SharedFilter.tla) check the same observations.
The final read must agree with the last commit. [Replay these histories in Lean](../../../../bitmagnet-lean/README.md#the-filter-after-a-wait)
to compare the rows and marks after every step. This test begins after the caller has decided
which torrent it may delete.

Go's manager also keeps hashes that can wait, until a buffer is full or five minutes have passed. In the
model that is `can_wait` and `interval_ends`. Nothing is written if nothing was blocked. The filter is read
all the same, because others add to it. A deletion that failed is still owed, also if nobody blocks
anything more: `bug_skips_the_write_after_a_failure` only looks for new hashes, and never blocks the old
ones. Ours has nothing that can wait.

In Rust, `deletion.rs` in `bitmagnet-blocking` owns the statement that deletes a torrent.
`delete_and_block` takes the reason a hash should be blocked even if the torrent has changed.
A job uses `UnchangedTorrents` to compare its input versions. The API uses `delete_seen` to check
the torrent the user saw. Both take the source locks before deleting the rows they have checked.
Each path writes the filter last through `block` in the same transaction. The Rust worker has
nothing to flush at shutdown. A worker that does not
find a torrent of its job asks the filter: a blocked one is done, and only the others have failed.

Go keeps its buffer. Its own deletions can still be forgotten, and a job that Go takes over after Rust
has deleted its torrent still fails.

A torrent that is saved in the moment in which its hash is blocked stays, though it is blocked. Whoever
saves a torrent does not ask the filter in the same transaction.

## The worker's loop

`worker_loop/WorkerLoop.tla` models what the worker does between and around jobs: polls, the
exclusion list, a filter that someone else has locked, shutdown, a kill and a restart. Its header lists
who writes each variable in the code.

```sh
docs/dev/rust-rewrite/spec/campaigns.py charts
```

| Rule | In the model |
| --- | --- |
| A job that deletes a torrent is processed only once the torrent is gone, and its hash blocked | Holds |
| The loop sleeps before it takes a job that it has just refused | Holds |
| No poll or job starts after a stop | Holds |
| A stop always ends the loop, also if the database never answers again | Holds |
| The loop sleeps before it claims a job again that it lost with its connection | Holds |
| A good job is settled | Holds until refused jobs fill the exclusion list (1,024). A job that waited too long for the filter is refused for a while only, not until the worker's restart (`bug_filter_lasts`) |

```mermaid
stateDiagram-v2
  state "The process is alive" as s0 {
    s1: The worker looks for the next job
    s2: The worker sleeps until the next check
    s3: A job is running
  }
  s4: The process was killed
  s5: The worker stopped
  [*] --> s1
  s4 --> s1: it starts again
  s1 --> s2: no job is due
  s1 --> s3: a job is due
  s1 --> s5: it is told to stop
  s5 --> s1: it starts again
  s2 --> s1: the check interval ends
  s3 --> s1: the worker refuses the job, and excludes it or the grace of a stop ends or the job fails, and is retried later or the job is processed
  s2 --> s5: it is told to stop
  s3 --> s2: the worker refuses the job, and its exclusion list is full
  s0 --> s4: the process is killed
  classDef blue fill:#c3e0ff
  classDef pink fill:#ffcbe6
  class s1 blue
  class s2 blue
  class s3 blue
  class s4 pink
  class s5 pink
```

The chart is `full_list.cfg` through `view.py`. Steps inside a job are not drawn, and neither are an
outage and a locked filter, which that configuration does not have.

A stop waits only for what the loop is doing, and that has a time limit. A job that is dropped at the end of its time rolls back, unless its `COMMIT` was on the way:
then the row may still end as processed, and the worker cannot know.

### Driving the real worker

`worker_pg/worker_loop.rs` runs the real worker on PostgreSQL, stops it, starts it again, and asks
Everystate whether `WorkerLoopTrace.tla` allows what was recorded. [Ephyra](https://github.com/datadog-labs/ephyra)
picks the jobs, when the filter is locked and when SIGTERM arrives, and shrinks a schedule that is
refused.
The rows, the torrents and the filter are read back from the database after each run.

```sh
cargo test -p bitmagnet-processor --test worker_pg -- --ignored --test-threads=1 worker_loop
```

- `the_workers_loop_follows_its_model` runs 60 generated schedules. `EPHYRA_SEED` picks others, and
  a failure prints an `EPHYRA_REPLAY` token.
- `the_hard_cases_follow_the_model` runs eight fixed ones, and fails if a run misses its hard case.
- `an_altered_run_is_refused` changes four recorded runs. Each must be refused at the altered step.

It found that the worker beside Go forgot the oldest entry of a full exclusion list and polled at
once, so with more refused jobs than the list holds it claimed them in a loop. The shortest case is
two refused jobs and a list of one.

## A commit whose reply is lost

A `process_torrent` job in the Rust worker has up to two commits, each on its own. If the
connection breaks at one of them, the worker can't know whether PostgreSQL committed. It treats
both cases as a failure, so the job runs again, or its claim ends as PostgreSQL left it. Each commit
can be repeated, so every torrent of the job is still written, deleted or named by a job:

| Commit | If it failed | If it succeeded and the reply was lost |
| --- | --- | --- |
| Write the job's torrents: delete and block, or classify | The job runs again and writes them | The job runs again. It writes the same, and finds the deleted ones in the filter |
| Settle the job, and queue one for missing torrents | The claim rolls back, and the job runs again | The job has settled, and the new one is there |

What can be left over:

- **A second retry job.** If the first one has ended when the job runs again, another is published.
- **Used-up runs.** A fault before the settle costs the job one of its three runs. After three, a good
  job is `failed`. Its row names the torrents until the queue deletes it, after 7 days.
- **A blocked hash for a torrent that is there.** An import can bring back a torrent that was deleted.
  The filter can't forget the hash at will, so the crawler goes on passing it over.

Go deletes in its first commit too, but a run after that finds the torrent missing and fails.
`bug_misses_what_it_deleted` is that case, and `knows_what_it_deleted` shows that the real worker does
not do it.

`drive-lost-replies.sh` has the real sole worker take the steps that `spock test` picks. A proxy
between it and PostgreSQL holds each commit and lets it succeed, roll back or succeed unheard. A step
can also drop the worker and start another. After each step the database must be as the model says.
Each end of each commit is an action of its own, so the test fails if one was never taken.

```sh
BITMAGNET_PROCESSOR_TEST_DATABASE_URL=postgres://… \
  spock test docs/dev/rust-rewrite/spec/lost_replies.spock
```

The `bug_` tests have the proxy make a sound worker look broken: one that takes silence for success,
and one that takes every success for silence. `each_commit_can_fail_or_go_unheard` in
`worker_pg/lost_replies.rs` does each case once with TMDB content and a tag, and compares all rows
with a run in which nothing went wrong. There, the `observer` of
[the commit recorder](#checking-each-commit-of-the-worker) says which transactions really committed,
and it must agree with the proxy.

The test combines this proxy with the snapshot barrier from `stale` in
`the_changed_torrent_survives_a_lost_reply`. A second writer renames the deletion candidate
after the handler's read. Another torrent in the job is unchanged. For each of four generated
lists with a repeated hash, run five schedules. In the first both commits succeed. Then each
commit in turn rolls back or succeeds without a reply. The test checks the parent, the exact
follow-up request and which job the replacement worker finishes. The commit recorder must
agree with the rows read over a separate connection.

[`ChangedReply.tla`](changed_reply/ChangedReply.tla) checks ten observations per schedule
with no hidden steps, ending in an empty poll. The test changes individual observations and
requires refusal at the changed action. This combines two cases that the separate Spock drivers
check in isolation. `stale_results` varies the competing writes and `lost_replies` varies the
commit outcomes. Here only one rename can happen. The input then stays stable, the test
advances the outstanding job's due time, and the replacement worker gets both replies.

`go_finishes_the_delayed_child` hands the queue to Go after the committed split.
Go gets no job ID to look for. The test moves the child's due time after checking
the initial delay. Active Go leaves a future job alone. Standby leaves a recently
due job alone. After a lost reply active Go finishes that job. In the acknowledged
case standby finishes it once overdue. The handler must see just the child, update
the renamed torrent and leave the parent and movie untouched. One more poll must
find nothing. `GoNext` checks eight observations, including the rows after each Go
poll. This checks a handoff without concurrent writers.

To run this case from the repository root with the worker test database and
Everystate ready, build the queue server tests in a temporary directory.

```sh
tmp=$(mktemp -d)
go test -tags integration -c -o "$tmp/queue.test" ./internal/queue/server
BITMAGNET_QUEUE_SERVER_TEST="$tmp/queue.test" cargo test --manifest-path bitmagnet-rs/Cargo.toml \
  -p bitmagnet-processor --test worker_pg -- --ignored --exact lost_replies::changed::go::go_finishes_the_delayed_child
```

## What our own importer saves

`bitmagnet-import save` and the [HTTP endpoint](#an-http-upload) call the same
[`import`](../../../../bitmagnet-rs/crates/bitmagnet-importer/src/import.rs) to read lines and save
them in groups. [`import_saves.spock`](import_saves.spock) has two importers at once, each with a
source of its own, and torrents that both have. It checks these rules.

- What an importer says of a line is true: saved, refused, or unknown because no reply came to the commit.
- A line is refused for what it is, and never for its neighbours.
- Whoever goes on from the line that the last word names has all lines in the end.
- What an importer saves doesn't replace what somebody has saved since it first tried.
- Each change asks for a job, and what changes nothing asks for none.

The fourth rule is why unknown lines are not saved again: in `bug_tries_again_blindly` the first try was
saved, the other importer then saved a newer hint, and the second try replaces it. `asks_first` shows that
trying again is safe once the database has said what became of the transaction.

`drive-import-saves.sh` has two real importers take each step on PostgreSQL. As for the crawler, a proxy
holds each `BEGIN` and `COMMIT` until a step decides what becomes of it. What is saved is read over other
connections. Three `bug_` tests must fail: an importer that saves nothing, and one each that takes a
missing reply for success and success for a missing reply.

The `breaks` step cuts the input in the middle of a line. In `real_importer` a read fails. In
`real_importer_when_client_leaves` the client drops the receiver of the answer and leaves the input
open. The owner still joins the import. Complete lines waiting for a save count. The unfinished line
counts only on a clean end. Separate cases in `import_pg/` let a client leave during a commit and
check what the owner learns both with and without a reply from PostgreSQL. These clients are in the
test program. No HTTP connection is involved.

A line that PostgreSQL refuses is one that a trigger of the test refuses, since the importer checks before
what it can. A pause of the sender, larger groups, several lines of one torrent, a file that goes on from a
line, a database out of reach, a commit on its way when the import gives up, and each column are cases in
`import_pg/`. A worker that runs beside is not in this model: `ensure_job.spock` has it, with the same function
of the database.

```sh
export BITMAGNET_IMPORTER_TEST_DATABASE_URL=...   # migrated, and used by nothing else
spock test docs/dev/rust-rewrite/spec/import_saves.spock
```

## An HTTP upload

The Rust [`POST /import`](../json-api.md#importing-a-file) takes one upload at a time
([#40](https://github.com/dashed/bitmagnet/issues/40)). A client can leave before the writer finishes.
The [owner](../../../../bitmagnet-rs/crates/bitmagnet-api/src/import/owner.rs) can admit another
upload once the writer has finished and the response stream has yielded its final line or been
dropped. At shutdown the owner stops taking uploads and waits for the writer within the time left
to the program.

Spock drives the [saves](#what-our-own-importer-saves) and the
[program's shutdown](#how-a-program-starts-runs-and-ends) separately.
The [Everystate model](import_close/ImportClose.tla) follows Go's sender and lock.
These models stop short of the HTTP exchange.

Ephyra compares [one line at a time](../../../../bitmagnet-rs/crates/bitmagnet-live-parity/tests/import_parity.rs)
and also runs [whole uploads](../../../../bitmagnet-rs/crates/bitmagnet-api/tests/go_parity/imports.rs)
on both servers. The 100 generated files include broken JSON, changed hints and sizes around 100
records. The 24 early ends stop at a line boundary or inside the next record. A separate example
ends on the last closing brace, once with the promised byte count and once a byte short.
Look at the answer and check the committed rows and jobs on another connection. A pause can
split a group, so the record count alone cannot tell how many transactions committed.

[The service tests](../../../../bitmagnet-rs/crates/bitmagnet-api/tests/changes_pg/imports.rs) start
the API executable, hold a commit and let its reply through or lose it. They read the torrents, source
links and pending jobs over another connection. They also stop the server, disconnect a client and
read progress before the upload ends. These tests use fixed requests and separate database logins
for reads and imports. The [planted bugs](planted/import-http.toml) include admitting a second writer
and reporting success after a lost reply.

```sh
cd bitmagnet-rs
export BITMAGNET_PROCESSOR_TEST_DATABASE_URL=...   # migrated, and used by nothing else
cargo test --locked -p bitmagnet-api --test changes_pg -- imports:: --ignored --test-threads=1

# To compare with Go, point BITMAGNET_GO_SERVER at the compiled Go executable.
export BITMAGNET_SEARCH_TEST_DATABASE_URL="$BITMAGNET_PROCESSOR_TEST_DATABASE_URL"
cargo test --locked -p bitmagnet-api --test go_parity -- imports:: --ignored --test-threads=1
```

## An import stream

Go's `POST /import` reads items and saves them in groups of up to 100, each with one job.

[`import_stream.spock`](import_stream.spock) has what a group writes and what the caller is told. Its broken variant
`bug_notes_before_the_commit` is the code before
[#55](https://github.com/dashed/bitmagnet/issues/55): the stream remembered a new source before the
commit, so after a rollback the next group didn't create it, and failed too.

`import_close/ImportClose.tla` has the lock, the sender, a cancel, the pause that saves a partly
filled group, and `Close`. `Owner = FALSE` is the code before
[#54](https://github.com/dashed/bitmagnet/issues/54). There, the sender held the lock and handed each
item to a loop. The shortest way to block it:

1. A sender takes the lock.
2. The context ends, and the loop turns to `Close`, which waits for the lock.
3. The sender waits for the loop to take its item.

Now whoever holds the lock takes items in, saves a group or closes the import, and waits only for the
database.

```sh
docs/dev/rust-rewrite/spec/campaigns.py charts
```

| Rule | Before | Now |
| --- | --- | --- |
| Every call returns, also after a cancel | **No** | Holds |
| When `Close` returns, each accepted item is saved or reported | Only after `Drain` | Holds |
| Nothing of an import keeps running after its caller | **No,** after a bad line | Holds |
| An item is saved or reported without another call | Holds without a cancel | Holds |
| Without a cancel or a fault, everything is saved | Holds after `Drain` | Holds |

`bug_patched_sender_close_without_drain` is a smaller patch, where a cancel only frees the sender.
It still needs `Drain`.

`drive-go-importer.sh` takes the steps of `import_stream.spock` with the real importer, and the
database must match after each. It calls what the timer calls, instead of waiting for it. For
`cancel_during_a_save` it holds a group in PostgreSQL, lets a second sender wait for the lock, and
then ends the context.

```sh
POSTGRES_DSN='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable' \
  spock test docs/dev/rust-rewrite/spec --filter import_stream
```

Four `bug_` tests must fail:

- `bug_hands_over_with_the_lock` has the old way of taking items in, kept in
  `hand_over_integration_test.go`. The second sender never returns.
- `bug_notes_before_the_commit` skips a source whose group was rolled back.
- `bug_refuses_everything` breaks none of the rules, and is caught because the model allows the step.
- `bug_drops_the_last_group` closes without saving what is in memory.

The importer's code from before both fixes was driven once in the same way, and the model rejects it
for each of the two.

Neither model sees that the timer fires, that a group may meet an active job, or that the database
leaves the caller's context alone once the import is closed. The Go tests check these.

`TestGeneratedImports` runs seeded streams with up to three senders, faults, a cancel and a `Close`
at any moment. Ephyra has no Go side, so this uses a small generator of its own, which does not
shrink. `IMPORT_SEED` picks the streams and `IMPORT_TESTS` their number.

```sh
POSTGRES_DSN='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable' \
  go test -race -tags integration ./internal/importer/...
```

A stream may be sent again while its first jobs are active. Such a group failed on the job that was
there. Now it makes sure of its job like everyone else ([see above](#a-job-for-a-change)).

One thing is left as it was: **a disconnect doesn't cancel an import.** The server doesn't pass the
end of a request on to its handlers, so what has arrived is saved.

## The followers of the search indexes

The two Tantivy servers, `bitmagnet-search` and `bitmagnet-pathsearch`, follow PostgreSQL with one
loop (`bitmagnet-search/src/follow.rs`). Its watermark is a time in a file, and promises that the
index has every change up to then. Only `Follower::follow_window` moves it: it reads the rows of a
window that name changed torrents, in pages by time and hash, and has the index rebuild those
torrents, a batch at a time, from what PostgreSQL holds now. When no page is left, the watermark moves.

Before, a window with more deletions than the read limit was refused and tried again, forever. The
path server had a loop of its own, which did so at exactly the limit.

A watermark on disk also means that its commits are on disk, whatever the filesystem does. Tantivy
commits with a rename and does not sync the directory after it, so a power cut or a kernel crash
could take back the last commit and leave the watermark. `writer::commit` in `bitmagnet-search` syncs
before it returns. The servers and both backfills use it, and a backfill cannot seed a watermark
without what it returns. A sync that fails is a commit that failed: the watermark stays, and the next
tick does the work again. A killed process loses nothing either way.

To do the work again must also be possible. A commit that ends before its last step, by a kill, a
power cut or a full disk, leaves files of deletions. The same work can need the same names again, and
Tantivy refuses to write a file that exists. Before, every retry could fail that way, even after a
restart. Now the writer deletes what is left after each rollback and at each start, and the next tick
does the work. Some ticks can fail before that:

- one for each such file that Tantivy no longer lists, which a power cut can cause
- those while the disk deletes nothing, or while a merge from before the rollback runs, and one more

`index_follow.spock` has the changes, the windows and the pages. Its `bug_` models show why the parts
are needed:

| Design | What breaks |
| --- | --- |
| A window with more deletions than a page is refused | The index never catches up |
| Such a window is cut to its first page | The other deletions are never applied |
| Only the first batch of a page is refreshed | The others are never applied |
| The next page starts after a time, not after a row | Deletions with the same time are skipped |
| A deletion row removes documents without a look at PostgreSQL | A torrent that came back is not found |
| The watermark moves before the pages are in the index | An error or a kill in between loses them |
| A new row in `torrent_contents` is not a change | A late classification never reaches the index |
| No sync after a commit | A power cut takes back a commit that the watermark covers |
| Nobody looks whether deletions were pruned | An index that was behind keeps torrents that are gone |
| The follower looks only before it reads a window | What is pruned while it reads is missed |
| It compares its watermark with the oldest deletion that is left | If all were pruned, it misses them. If none was, the first deletion of all stops it |
| The time of a prune is written in a transaction of its own | A prune that is rolled back stops a follower that has missed nothing |

Old rows of `deleted_torrents` are pruned, by `merge-base` or by hand, and nobody asks the followers.
So PostgreSQL remembers the time of the newest row that was pruned. Triggers write it, in the same
transaction (migration 44). A follower whose watermark is earlier has missed a deletion. It looks
before it moves the watermark, and stops there. The models let a prune come at any moment, also
while a backfill builds a new index, and check both sides: the watermark is true, and no follower
stops that has missed nothing.

`index_follow/IndexFollow.tla` has the loop: errors, lost answers, a kill at any step, a restart, a
watermark file that cannot be read, an operator who sets it back, and what an interrupted commit
leaves. If that stays, as before, the backlog may never end. Its header lists who writes each
variable in the code.

```sh
docs/dev/rust-rewrite/spec/campaigns.py charts
```

### Driving the real followers

The `test` blocks in `index_follow.spock` have Spock pick the steps, and the real follower take
them: torrents are written, classified and deleted, all at once or one by one; time passes; a tick
starts, and asks its index to refresh a batch; that fails, loses its answer, or the process is
killed. It can also be killed between two ticks, and the power can go at any step. After each step
the driver (`bitmagnet-search/tests/follow_drive.rs`) reads back the rows from PostgreSQL, the
watermark from its file, and the documents with the server's own search, both the ones in the index
now and the ones that a power cut would leave. Each must be what the model says.

The follower runs in a process of its own, with pages of one or two rows. A kill is a `SIGKILL`, and
the next process opens the same files. PostgreSQL fails because a table is missing, and a commit or
the watermark because the file cannot be written. Not real are the clock, which the driver sets, a
lost answer, a commit that fails in its last step or in its sync, and a power cut. For the last three
the index lies on a directory (`tests/support/disk.rs`) that keeps the names of its last sync. After
a power cut the next process gets only those, with the watermark as it was. This is the outcome that
loses the most names. The contents of a file, which Tantivy syncs itself, are never lost here.

The drive found two more bugs. One is the retry that could never work, above: a sync that failed, a
power cut, and the next tick failed too. The other was in the writer. Tantivy's writer stops its indexing threads for a commit, and starts
none again when one of them failed. After one commit on a full disk, the main server answered every
write with success, applied the deletions and dropped the documents, and its watermark moved on.
Both servers now write through `bitmagnet-search/src/writer.rs`, which rolls back whatever is not
committed, as only the path server did.

| Test | The follower | Must |
| --- | --- | --- |
| `main_follower`, `main_follower_longer`, `path_follower` | As it is | Agree at every step |
| `main_follower_prunes`, `path_follower_prunes` | As it is. Deletions are pruned at any moment, or a prune is rolled back | Agree at every step |
| `main_follower_prunes_what_it_read_last` | As it is. Each deletion is read in a window that ends at its very time, and pruned right after | Agree at every step |
| `main_follower_power_cuts`, `path_follower_power_cuts` | As it is, with two failures or power cuts in a run | Agree at every step |
| `main_follower_retries_a_sync`, `path_follower_retries_a_sync` | A sync fails, the row changes, then the next rename fails | Keep the first commit on disk and advance the watermark only on a successful retry |
| `before_a_large_window_is_refused` | Fails a window with more deletions than a page, as before | Be caught |
| `before_a_classification_is_ignored` | Does not read `torrent_contents`, as before | Be caught |
| `before_the_sync_is_skipped` | Does not sync after a commit, as before | Be caught |
| `before_prunes_are_noticed` | Has a database without migration 44 | Be caught |
| `bug_trusts_the_oldest` | Gets the time of the oldest deletion that is left | Be caught |
| `bug_marks_what_was_rolled_back` | As it is, but a prune that is rolled back leaves its time | Be caught |
| `bug_saves_first` | Moves the watermark before the pages | Be caught |
| `bug_keeps_dead_documents` | Refreshes only the torrents that PostgreSQL still has | Be caught |
| `bug_short_lag` | Reads up to a time that is closer to now | Be caught |
| `known_limit_a_late_commit_for_real` | As it is, with a commit as late as the lag | Break the promise |

```sh
export BITMAGNET_SEARCH_TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/bitmagnet_search_follow_test?sslmode=disable'
spock test docs/dev/rust-rewrite/spec/index_follow.spock
```

Tantivy syncs the directory before it renames a new metadata file. If that rename fails,
the sync has already made the previous visible commit durable. The two retry cases change a
row between attempts so publishing the failed write and forgetting the previous commit give
different wrong answers. The last attempt must publish the changed row and move the watermark.

The database must be migrated. Each driver works in a copy of its own, so the tests can run at the
same time. A driver must not run as root, who can write to any file.

`bitmagnet-search/tests/follow_pg` runs the real loop on PostgreSQL, with an index on disk:

- `loop_pg` runs the loop as the servers do, with a limit of two, over two ticks and a restart.
- `histories` has Ephyra pick changes with equal times, prunes, errors, lost answers, kills, restarts
  and power cuts. After each of them, a search must find what PostgreSQL has for every torrent that
  the watermark covers. At the end, both indexes must equal the ones that the real backfills build
  from nothing. An index that has missed a deletion must have stopped instead.
- `merge_base` has the real `bitmagnet-parquet` make a base, a segment and a new base, and prune. A
  follower that had read the deletion goes on, and one that had not stops.
- `loop_model` records what the loop does with a generated backlog, and asks Everystate whether
  `IndexFollowTrace.tla` allows it. Four altered runs must be refused at the altered step.
- `cases` has the power cut, a sync that fails, what an interrupted commit leaves, the limits below,
  and what an operator does about them.

```sh
cargo test -p bitmagnet-search --test follow_pg -- --ignored --test-threads=1
```

`EPHYRA_SEED` picks other histories, and `BITMAGNET_SEARCH_HISTORIES` sets how many.

### Driving the real searches for torrents and files

The `test` blocks in `search_route.spock` have Spock pick what happens, and the real search answer:
the path index falls behind, a backend breaks or recovers; a health check starts and ends; someone
searches, leaves or reads the answer; a backend replies or fails; time passes. A backend stalls when
Spock doesn't pick its reply.

Real are the search service with its clients, the health check, and PostgreSQL with its rows and its
text search. The path index and the index of files are small gRPC servers that answer when Spock says
so. Between the
service and PostgreSQL, a relay holds each statement of a search until Spock lets it go or cuts its
connection. The service's clock stands still but for the steps in which time passes.

After each step the driver (`bitmagnet-service/src/search_drive`) reads from the networks which
backend has a question of which search, and how many it got. An answer must have the torrents, the
files and the facets that the driver wrote. When a search is over, no backend may still work on it.

One kind of torrent has 18,000 files, and what people search for is in the path of the last one. The
real writer cuts PostgreSQL's text of a torrent at a size limit, so only the index finds it.

| Test | The search | Must |
| --- | --- | --- |
| `one_search_at_a_time`, `two_searches_at_once`, `two_searches_that_do_not_wait` | As it is | Agree at every step |
| `one_file_search_at_a_time`, `two_searches_of_both_kinds` | As it is, for files, and for torrents and files at once | Agree at every step |
| `before_an_overload_is_empty`, `before_late_rows_are_empty` | With no turn or no time to read a row, gives an empty page and no error, as before | Be caught |
| `before_postgresql_has_no_limit` | Lets PostgreSQL search for as long as it likes, as before | Be caught |
| `bug_a_failure_is_empty`, `bug_a_failure_of_the_file_index_is_empty` | Gives an empty page when the path index fails, or the index of files | Be caught |
| `bug_always_falls_back`, `bug_never_trusts_again` | Never asks the index, or not after it has recovered | Be caught |
| `bug_always_refuses` | Answers every search with an error | Be caught |
| `bug_hides_the_fallback`, `bug_hides_lost_facets` | Does not say that PostgreSQL stood in, or that the facets are missing | Be caught |

```sh
export BITMAGNET_SEARCH_TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/bitmagnet_search_follow_test?sslmode=disable'
spock test docs/dev/rust-rewrite/spec/search_route.spock
```

### Limits, and a lagging index

- **A commit later than the lag** (30 seconds) is missed until the torrent changes again. A row has
  the time at which its transaction began, so this includes a deletion that takes longer than that.
- **A deletion that is pruned before a follower reads it** can't be followed. Then the follower
  stops: its watermark stays and ages, and its log says that a new index is needed. Until
  migration 44 is there, it can't tell. It goes on, says so in its log once, and the index may keep
  torrents that are gone.
- **The role of a follower needs SELECT on `deleted_torrents_pruned`,** which migration 44 creates
  and gives to nobody. Without that right, the follower stops too, with "permission denied" in its
  log. It does not go on as it would before migration 44: a forgotten grant would switch this off.
- **A prune that keeps too little** stops a new index as well. The watermark of a backfill lies an
  hour before its start. So whoever prunes has to keep the deletions of that hour, and of the time
  that a backfill takes. `merge-base` keeps a day.
- **A change to `content` alone,** such as a new title, is not followed.
- **An index whose rollback fails too** takes no more changes until its server is restarted. Searches
  go on, so the main server still reports that it serves. Its gauge `search_writable` is 0, its
  watermark ages, and Go turns to PostgreSQL after `SEARCH_MAX_STALENESS`. The path server's health
  check has `writable`.
- **A main index written by an older image** may lack documents. If a commit ever failed there and the
  server kept running, rebuild the index with the backfill. The error is in the server's log if the
  follower made the commit, and in Go's if Go did.
  After a power cut under an older image, set the watermark back to before it.

`search_follow_watermark_age_seconds` shows the main index's lag, and both health checks have the
watermark. A backlog drains by itself. To apply changes again, stop the server and write an older
time into the watermark file: that costs a read and a commit per page. If deletions since then have
been pruned, or the watermark is lost, run the backfill into an empty directory. It also writes the
watermark from which the server goes on.

### A read with two statements

For some questions nobody can say beforehand which statement is fast. A word in three torrents and
one in a million look the same to PostgreSQL's planner. To sort hits by date, it can follow the dates
until it has a page, which is right for the frequent word. Or it can collect all hits and sort them,
which is right for the rare one. The wrong choice takes minutes.

`Racer` in `bitmagnet-db` runs the first statement alone for a while, and then the second one beside it.
The first answer counts, and the other statement is ended in PostgreSQL before the reader gets it. An
error of one is no answer as long as the other one may still have one. The JSON API finds the pages of
a search with it, see `json-api.md`.

A read with two statements needs two connections, and a pool has few. So one connection is kept for
second statements, and all others are for reads. The model shows why:

| Design | What goes wrong |
| --- | --- |
| A second statement starts only if a connection is free (`bug_only_if_one_is_free`) | As many slow reads as there are connections, and none of them gets its second statement |
| It also waits for one, in front of later reads (`bug_waits_in_front_of_others`) | Two slow reads take four connections, and a third one waits although only two are under way |
| One is kept, but a second statement that failed holds it (`bug_keeps_the_place_of_a_failed_one`) | The next slow read has no help until that read is over |

With one connection there is no second statement. The kept one is shared, so of several slow reads one
has its second statement at a time. They get on one after the other, and not all at once.

In the `test` blocks, Spock picks who asks, who gets late, which statement answers or fails, and who
leaves. The driver has a real `Racer` do it on PostgreSQL. The statements wait for locks that the driver
holds. After each step it reads from `pg_stat_activity` what runs, and compares that with the model.
Two of the blocks only have the few steps that lead to a second statement that loses or fails.
`racer_pg.rs` has what the model leaves out: the time limit, a statement that ignores the request to
end, and that the next read finds the connections as they were.

```sh
export BITMAGNET_SEARCH_TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable'
spock test docs/dev/rust-rewrite/spec/two_statements.spock
```

### Connections that fall silent

A firewall can forget a connection, or a server goes away without a word. Then nobody says that the
connection is over: whoever asks on it waits. sqlx asks PostgreSQL on every connection that comes back
to the pool, and again before somebody gets it. The first question had no limit, so a connection that
fell silent just then kept its place in the pool for good. The second one ended only with the caller's
time, and the next caller had the next silent connection.

`Connection` in `bitmagnet-db` gives each such question two seconds. After that the connection is closed,
its place is free, and `bitmagnet_postgres_silent_connections_total` counts it. The model shows why it
does what it does:

| Design | What goes wrong |
| --- | --- |
| No limit on the way back (`bug_waits_on_the_way_back`), or before the use (`bug_waits_before_the_use`) | The place is lost for as long as the connection is silent |
| Silent ones are asked one after the other (`bug_asks_one_after_the_other`) | Each costs a caller two seconds, and ten of them take longer than most callers have |
| After one that is silent, all others are closed unasked (`bug_closes_the_others_unasked`) | One lost connection costs the pool those that work |
| Whoever finds no connection isn't told (`bug_tells_nobody_that_there_is_none`) | It waits for as long as PostgreSQL is away |

So a caller asks one connection, and if that one is silent, all others at once. It gets the first that
answers, or a new one. If there is none within its time, the error is `BoundedError::NoConnection`, and
nothing of its work has begun.

In the `test` blocks, Spock picks who asks, commits or leaves, and when PostgreSQL falls silent, goes
away and is back. The driver has real transactions do it, with a proxy in front of PostgreSQL that stops
to answer. The clock of the pool stands still but for a step of the model. After each step the driver
compares who has a connection, who waits, who was refused, how many are open and idle, and how many were
counted. `the_pool_after_a_silence` goes one path: all connections are unused and fall silent, and one
caller asks. Without the limit before the use, or if they are asked one after the other, it always fails.

```sh
export BITMAGNET_SEARCH_TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable'
spock test docs/dev/rust-rewrite/spec/silent_connections.spock
```

### A worker whose connections fall silent

A claim is a transaction that stays open while its job runs, for up to ten minutes. sqlx waits for each
answer for as long as it takes. So when PostgreSQL fell silent on the claim's connection, the worker waited
for ever, or lost the connection's place in its pool when the job was done.

Now each side of a claim has a limit. The claim itself has 45 seconds, with the wait for a connection, and
so has the settle with its commit. In between, the transaction rests: `BoundedTransaction::rest` gives out a
`Resting`, on which nobody can send a statement until `go_on` gives it a limit again. While it rests,
PostgreSQL ends it after the `idle_in_transaction_session_timeout` of the worker's role. If a `Resting` is
dropped and PostgreSQL doesn't answer to its rollback, its connection is closed.

| Design | What goes wrong |
| --- | --- |
| No limit for the claim (`bug_claims_without_a_limit`) or for the settle (`bug_settles_without_a_limit`) | The poll never ends, and the worker takes no job again |
| No limit when the connection comes back (`bug_gives_back_without_a_limit`) | Two silences leave one connection of three, and a job needs two |
| A dropped claim keeps its connection (`bug_keeps_a_dropped_claim`) | Its job stays locked, and nobody can claim it |

`drive-silent-claims.sh` takes the steps with the real `process_torrent` worker, one poll at a time. A proxy
in front of PostgreSQL falls silent on all connections of the worker when it sees the claim, the first
question of the job, the settle, the `COMMIT`, or the first request after it. The worker's clock stands
still, and the driver moves it on while a poll waits. A poll that is still not over when `/livez` fails counts
as one that never ends. After each step it compares which jobs wait, which are settled and which are still locked, how many
connections are held although nobody works, and whether the worker says that it has done a job.

If the answer to the `COMMIT` is lost, the worker can't know whether the job is settled, and says that the poll
has failed. It keeps nothing in mind for that job, and pauses. If PostgreSQL has committed, the job is settled
and nobody takes it again (`three_silences_at_the_commit`). If it hasn't, the job waits as before, and the next
claim does it again (`lost_replies.spock` drives both).

**`/livez` stays green for as long as PostgreSQL is silent.** Each claim fails in time and the loop goes on, so
a restart would bring nothing back. What shows such a silence is `bitmagnet_process_torrent_worker_jobs_total`
with `outcome="error"`, and `bitmagnet_queue_worker_database_errors_total` for any queue. A poll takes 45
seconds at most and is followed by a pause of 30, so both grow by at least three in five minutes, and nothing
else becomes of any attempt. The time of the last poll is no sign: a poll that failed counts there too.

| What the loop does | Takes at most | `/livez` fails after |
| --- | --- | --- |
| A claim, with the wait for its connection: 2 s for one that is unused, 2 s for all others, then a new one | 45 s | 105 s |
| A job | 600 s | 660 s |
| A settle with its commit, or the settle of a job that is past its deadline | 45 s | 105 s |
| The rollback of a job that is given back | 2 s | 105 s |
| The pause | 30 s, and what the jitter adds | 60 s more |

```sh
export BITMAGNET_PROCESSOR_TEST_DATABASE_URL=...   # migrated, and used by nothing else
spock test docs/dev/rust-rewrite/spec/silent_claims.spock
```

### Driving the real health check

The `test` blocks in `health.spock` have Spock pick what happens, and the real health check answer:
PostgreSQL or another server goes down, stalls or comes back; a check gets its reply; somebody asks how
the server is; a second passes; the task that checks ends.

Real are the check with its task, its HTTP client, and PostgreSQL. A relay stands between them and holds
or cuts a statement. The two other servers are small HTTP servers that answer when Spock says so. The
clock stands still but for the steps in which time passes. After each step the driver compares what the
health check says, for how long, and who still waits.

| Test | The task that checks | Must |
| --- | --- | --- |
| `the_real_health_check` | Can end | Agree at every step |
| `the_real_health_check_without_an_end` | Goes on | Agree at every step |
| `the_real_health_check_of_a_silent_database` | Goes on, and PostgreSQL falls silent for good | Agree at every step |
| `the_real_health_check_after_its_task` | Ends, and all else is up | Agree at every step |

What the driver must catch is planted into the real code: [`planted/health.toml`](planted/health.toml).

```sh
export BITMAGNET_SEARCH_TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/bitmagnet_search_follow_test?sslmode=disable'
spock test docs/dev/rust-rewrite/spec/health.spock
```

## Pages of the path index

For page 3 the server asks the path index for the best three pages and shows the last. Many torrents
fit a text equally well, and Tantivy lists those by their place in its files. A torrent gets another
place whenever it is written again, for example because its row was updated, and merges move many.
So a client could miss torrents, and see others twice. The main index, which gives a page by its
offset, did the same.

Now the order never depends on the place, and both indexes get it from one function
(`bitmagnet-search/src/best.rs`). Of torrents that are equal by relevance or by the chosen field, the
newest comes first, then the largest, then the one with the smallest ID. That is the info hash in the
path index, and `torrent_contents.id` in the main index. The time is the one when the database got the
torrent, and in the main index `torrent_contents.published_at`. The time of the last update would
bring the bug back, since a torrent that is written again would come to the front.

Time and size are there because an index has the ID only in its stored documents, and a text such as
`mkv` can fit very many torrents equally well. Few of them are equal in time and size too, and only
the IDs of those are read that can be on the page.

| Test | The index | Must |
| --- | --- | --- |
| `by_relevance`, `by_relevance_two_at_a_time`, `by_seeders`, `by_size`, `by_time` | As it is | Agree at every step |
| `by_a_word_that_all_have` | As it is, with 400 more torrents that have the word in a longer text | Agree at every step |
| `main_by_…` | The same six for the main index | Agree at every step |
| `before_by_place`, `before_main_by_place` | Asked through Tantivy's own collector, as before | Be caught |
| `bug_real_index_by_last_update` | Has the time of the last update | Be caught |

```sh
spock test docs/dev/rust-rewrite/spec/path_pages.spock
```

Five limits remain:

- A torrent that comes, goes or gets another text moves those behind it, as in every list that is read
  by offset.
- Relevance counts how often a word is in the whole index. Torrents that fit nearly equally well can
  change places as it grows.
- Scores that differ by less than about a thousandth count as equal, because the same text can get
  another last bit in another file. Tantivy adds up the parts of a score from the rarest one in a file to
  the most frequent one, and the last bit of such a sum depends on the order. `path_scores` in
  `pathsearch_order.rs` generates indexes in which that happens. The scores are rounded for it, and two
  that differ only there can still lie on both sides of a step. For a difference of one bit, that is about
  one text in 8,000.
- **Very many torrents that are equal in time and size too make a search slow.** It fetches as many
  stored documents as before, plus all that are equal to its last candidate in score, time and size. Of
  2,000 such torrents it reads all 2,000 info hashes for a page of 100. A unit test in `best.rs` counts
  that. There is no cap, because then the place would decide again which of them are found.
- Go's worker can write a torrent to the main index itself. It takes the earliest time of all sources,
  also when the row keeps a later one. So a new source with an earlier time can move a torrent. That is
  read in the code, not tried.

## What a user changes

`user_changes.spock` has one torrent, two requests of users, and a worker. A user can delete the
torrent, tag it, take the tag away, have it classified again, or purge the queue. A client can lose the
answer and send its request again. Meanwhile the worker reads the torrent, writes what it found and
ends its job, fails or is killed; the crawler finds the torrent; and someone imports it on purpose.

| Rule | What breaks it |
| --- | --- |
| Only an import brings a deleted torrent back | `bug_a_worker_writes_blindly`, `bug_a_crawler_asked_too_early`, `bug_a_deletion_does_not_block` |
| A deletion that is sent again leaves alone what was imported since | `before_a_repeated_deletion_undoes_an_import` |
| A deletion makes no job fail | `before_a_deletion_fails_a_job` |
| An answer is true: what it says is committed, a refused request changed nothing, and a purge says what is left | `bug_answers_before_the_commit`, `bug_a_refused_request_leaves_something`, `bug_a_purge_hides_the_rest`, `bug_a_deletion_does_nothing` |
| No purge takes the job of a worker, and none waits for it | `bug_a_purge_takes_a_running_job`, `before_a_purge_waits_for_the_worker` |
| A torrent has one row of content | `before_the_server_classifies_itself`, with the worker as it was before [#85](https://github.com/dashed/bitmagnet/pull/85) |
| After a reprocess, a job reads the torrent, and soon | `bug_a_running_job_is_enough`, `bug_a_failed_job_is_soon_enough` |
| Requests that are sent again don't fill the queue | `bug_each_reprocess_adds_a_job` |
| Every request gets done or hears why not, unless the database fails | `bug_refuses_everything` |

`changes` is what [#36](https://github.com/dashed/bitmagnet/issues/36) asks for, and `endpoints` is the same
for what the driver can do. The filter of deleted torrents is exact in both. The real one forgets with age,
and says "blocked" of a few hashes that nobody deleted.

### Driving the changes

`drive-changes.sh` has the changes of `bitmagnet-graphql`, as they are, take the steps that `spock test`
picks, beside the real sole worker on PostgreSQL. With `--endpoints` it sends the requests of the JSON API
instead. Each request and the worker reach PostgreSQL through a
gate, which holds a request before its first statement, and the worker after it has read the torrent and
before it ends its job. A request that fails does so in a trigger, or loses its connection. A job fails
because the search for films does, or because the connection breaks that the worker reads with. If all
of them break, the worker can't say so, and the job is there for the next one. The search for films is a
stand-in, and so is the importer. The crawler isn't there, and a rematch is not driven: without one, a
film that was found before stays.

| Test | The model | Must |
| --- | --- | --- |
| `as_before` | The changes as they are: a purge waits for the worker, and the server classifies a torrent itself | Agree at every step |
| `a_purge_waits` | A purge skips the job that a worker has | Refuse a step that the model allows, the commit of a purge. If any other request has to wait, the test ends with an error |
| `a_server_classifies` | A reprocess only queues a job | Be left at the commit of a reprocess, in `contents` |
| `real_endpoints` | `endpoints`: nobody waits for the worker, a reprocess queues a job that is due, a deletion leaves an import alone that its user has not seen, and an answer is true | Agree at every step |
| `the_endpoints_beside_an_import` | `an_import_meets_a_job`: after the worker's read, a user deletes the torrent and someone imports it | Agree at every step |
| `bug_real_endpoints_only_read` | The same, with a server that has no role for changes | Be left when a request is sent, in `requests`: it has its answer before it gets to PostgreSQL |

`spock test` doesn't mind if a driver ends with an error. So `as_before` and `real_endpoints` each write a
file, only if each of these came up: every change but the purge between the worker's read and its write, every
change a second time, a torrent that is gone, a database that fails, a deletion that meets an import, a
reprocess with a job that waits for its next try, and a job that fails for each of the two reasons. CI looks
for both files. That a purge has to wait is what `a_purge_waits` shows. For the endpoints, a purge has to come
between the worker's read and its write as well.

A worker also puts a torrent back that somebody has written since its read. A mutation that classifies does
that often, so `as_before` has to come across it too. With the endpoints only an import after a deletion does.
Chance seldom puts both between a read and a write, so `the_endpoints_beside_an_import` goes there directly,
and has a file of its own.

After checking what happened and dropping its database, each of these three drivers writes one line,
`user_changes NAME ok`, ending in a newline. NAME is also the suffix of its file, `Mutations`, `Endpoints`
or `PutsBack`. For a full run or a selection that includes `user_changes`, `campaigns.py drivers` in
`search-service-pg` clears the old files first and checks all three lines.
A manual selection of a model needs every driver listed for it in that job. When the verdict passes,
`tests/drivers.json` keeps those results in the job's artifact even if no test binary was selected.
A full job still needs its ordinary test output.

The purge in parts is not driven, as one request deletes more jobs than there are here. `changes_pg.rs`
of `bitmagnet-api` has it, with everything that one request does alone.

```sh
export BITMAGNET_PROCESSOR_TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/bitmagnet_processor_writer_load_test?sslmode=disable'
SPOCK_DRIVE_HAPPENED=/tmp/happened spock test docs/dev/rust-rewrite/spec/user_changes.spock
```

## The files of the Parquet store

`bitmagnet-parquet` writes the files that the file search reads. Four names lead to them:
`base/current`, `delta/current`, the `manifest` with its segments, and the `watermark`, up to which
the base and the segments have every change. A power cut can take back a rename that was not synced,
and what was written to a file that was not synced. So after each command every name must lead to
files that are whole, and the watermark must be true, whatever a power cut takes back.

None of that held. No command synced its files. A sync of a directory that failed was ignored. After a
power cut the names led to empty files, and the next command went on from them.

`bitmagnet-parquet/src/publish.rs` is now the only code that names or deletes a file, and
`clippy.toml` forbids the calls that do so everywhere else in the crate. A command writes to a
`Draft`. `finish` checks that its files are whole and syncs them, and only a `Finished` draft can go
into a `Change`. `publish` takes that, and decides the order. It writes the watermark itself, from
the manifest. Commands take turns while they publish or prune, and not while they write, so a long
merge does not stop the others. `bitmagnet-common/src/on_disk.rs` has the syncs, and the search
servers write their watermark with it too.

The `test` blocks in `parquet_publish.spock` have Spock pick the steps, and the real program take
them, on PostgreSQL. The program is not changed for that. The driver runs it under `ptrace`, and stops
it before each sync, rename, link and deletion. There it can go on, be killed, or be told that the
call failed. The driver keeps what each sync has put on disk, and makes the tree that a power cut
would leave out of that: a file that was not synced is empty, cut short or full of zeros. After each
step a reader of its own compares all of it with the model.

Not shown: a disk that says it has synced and has not, a power cut in the middle of a sync, renames
that reach the disk in another order than one directory after another, and damage to a file later.

| Test | The program | Must |
| --- | --- | --- |
| `one_after_another`, `sealed_folded_and_merged` | As it is, with two failures or power cuts in a run | Agree at every step |
| `two_at_the_same_time` | As it is, two commands at once | Agree at every step |
| `bug_syncs_no_files`, `bug_syncs_no_directories` | Its syncs do nothing | Be caught |
| `bug_ignores_failures` | Is told that a sync went well when it failed | Be caught |
| `bug_names_nothing` | Its renames do nothing | Be caught |

`bitmagnet-parquet/tests/publish_pg` runs the same program without the model:

- `cases` has each bug that was found, one by one.
- `histories` has Ephyra pick changes, commands, two at once, failures, kills and power cuts. In the
  end one seal and one delta must be enough for the files to have what PostgreSQL has.
- `versions` has Ephyra pick which commands the version before this one runs, on the same tree. See
  [below](#the-version-before-this-one).

```sh
export BITMAGNET_PARQUET_TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/a_migrated_database?sslmode=disable'
spock test docs/dev/rust-rewrite/spec/parquet_publish.spock
cargo test -p bitmagnet-parquet --test publish_pg -- --ignored --test-threads=1 --show-output
```

`histories` and `versions` print how often each kind of trouble and each change of version happened,
and fail if one of them never did. `BITMAGNET_PARQUET_HISTORIES` sets how many `histories` there are.

`fold` and `merge-base` use DuckDB, which was told to take 8 GB whatever the process may use, and a
fold took every segment there was. Where that is too much the kernel kills it, and the next fold has
even more to do.

- **DuckDB's memory** is what `BITMAGNET_SORT_MEMORY` says, but at most half of what the process may
  use: the limit of its container, or the machine's memory. Without the setting it is that half.
- **Its threads** are what `BITMAGNET_SORT_THREADS` says, or as many as there are processors, but at
  most one for each GB of that memory. If a setting is lowered, the log says so.
- **A fold** takes the oldest segments that fit in a quarter of that memory, one group after another.
  A segment that is too large to be merged with the next one gets the next tier as it is.
  `parquet_fold.spock` says why that is enough.
- **A command that has too little** fails and says what to change. The tree stays as it was, and the
  next `prune` deletes what it has written, DuckDB's own files too.

DuckDB takes long to compile, so the tests above merge without it. The job `docker-filesearch` runs
the real one: a `fold` in a container with 1 GB, and a `merge-base` in one with 2 GB. For that
`merge-base` 1 GB was not enough.

### Damaged files

Every command and the file search check, before they use the store, that each file with a name has a
whole Parquet footer. They stop with the name of the file if not. The file search goes on with what
it had loaded. Damage between the first and the last bytes of a file is not noticed.

- **A delta or the watermark:** the next command makes it again, from PostgreSQL and the manifest.
- **A base, a segment or the manifest:** `bitmagnet-parquet compact` builds everything again. An older
  copy of the base is no way back once `merge-base` has pruned deletions that it does not have: it
  would keep those torrents for ever.

### The version before this one

The files and the names have kept their format. After an upgrade a command or the file search finds
a tree of the version before, and after going back, that version finds a tree of this one. In
`publish_pg/versions.rs`, both versions run commands on one tree, in turns and at the same time.

- **An upgrade needs nothing.** The first command repairs what a power cut or a kill has left.
- **Going back needs nothing** for `seal`, `fold`, `merge-base`, `delta`, `follow` and `prune`. The
  version before refuses to fold if a newer segment has a higher tier than an older one, so no
  command makes such a manifest.
- **Its `compact` does not know the manifest.** It would leave the old segments on top of the new
  base, and its next `seal` refuses to go on. Stop everything and delete `manifest` before it. This
  version's `compact` always writes a manifest.
- **What it writes is not synced**, by anyone.
- **At the same time:** `seal`, `fold`, `merge-base`, `delta` and `follow` can run beside commands of
  this version. A `delta` that began before a `seal` can end after it, and then hide what the segment
  has, until the next `delta`. That was so between two commands of the version before, too.
- **Not at the same time:** `prune`. That of the version before can delete a segment in the moment
  between its rename and the new manifest. That of this version can delete what the version before is
  writing, if `--gc-grace-secs` is shorter than that takes.

## The Torznab feed

A client such as Sonarr reads the newest torrents of a category a page at a time, until a page is
short. An empty page means to it that there is nothing. The server keeps nothing between two
requests, but the torrents change between them, and while one is answered.

`torznab_feed.spock` has a client that reads, a writer that adds, reclassifies and deletes torrents,
and a PostgreSQL that is slow or fails. Its rules:

- A page is what the feed was at one moment of the request, from the offset on, or the answer is an
  error. An error needs a reason, so a server that always fails breaks a rule, as does one whose feed
  is always empty.
- A torrent that matches and does not change is on one page, as far as an offset can promise it.
- A request ends, and its query with it, also if the client leaves.
- No page has more than the maximum.

An offset can't promise more, which two `known_limit_` models show. If a torrent in front of the next
page goes away, one that did not change is on no page. If one arrives in front, one that did not
change is on two pages. A client that reads again sees both right. This limit stays: a Torznab request
names a page only by its offset, and the server can't tell which requests belong together.

### A word in very many torrents

The feed lists the torrents with a word by how well they match. To know that of a torrent, PostgreSQL has
to read it, and with a word in millions of torrents that takes longer than a client waits. So if a search
matches more than 10,000 torrents, the best matches are chosen among the 10,000 newest, and older ones are
left out. Up to 10,000, nothing is different.

`torznab_newest.spock` has a client that asks for the pages of a search in any order, with and without a
filter, and torrents that change between two searches. Its rules:

- All pages of a search are from the same torrents: the newest that match the words and the filter. None
  comes twice, none of them is missing, and a better one is listed before.
- Of torrents with one date, those with the greater id count as newer. Without this, two pages could come
  from two different sets.
- A page behind the last torrent that is ranked is an error, if there are more. A client takes an empty
  page for the end. If nothing was left out, it is empty.
- The server counts each search that left something out.

Of the designs that the rules refuse, one is dangerous: to take the newest torrents with the word first,
and to filter them after that. Then films go missing, and nothing shows it.

There are two ways to find the newest torrents with a word. PostgreSQL can read all of them and sort them,
or follow the dates and stop at the last one that it needs. The first takes minutes for a frequent word, and
the second does for a rare one. With a filter, PostgreSQL's own guess can be wrong by a factor of a thousand.
So the server begins with the first way, and after half a second it tries the second one beside it. Both find
the same torrents, and the first answer counts.

`newest_drive` in `bitmagnet-torznab` has the real server take these steps, with three torrents that count
instead of 10,000. `newest_pg` compares the pages of both ways with those of a search that ranks everything,
for 400 generated sets of torrents. `newest_pg_large` does so for 12 sets with exactly 9,999, 10,000 or
10,001 hits.

### Driving the real Torznab server

The `test` blocks in `torznab_feed.spock` have Spock pick the steps, and the real server take them, in
a process of its own and with a database role that may only read. `feed_drive` in `bitmagnet-torznab`
is the client, and it makes the trouble for real: a lock that a query waits for, a table that the role
may not read, rows with a value that makes no sense, a connection that PostgreSQL ends, a client that
closes its own. It reads every state back from PostgreSQL, from the XML and from `pg_stat_activity`.

```sh
BITMAGNET_SEARCH_TEST_DATABASE_URL=postgres://.. spock test docs/dev/rust-rewrite/spec/torznab_feed.spock
```

The URL names a migrated database, which the driver copies.

`a_failure_is_an_error` passes today: with any one table that it may not read, with rows that it can't
make sense of, or with a connection that ends during a query, the server answers with an error and
never with an empty or shorter page. An answer has its length in front of it, so a client can tell one
that is cut off.

`the_feed_changes` passes too. The crawler gives up to 1,000 torrents one date, and the feed sorts
those by their id. Without that last key, after an update of one row, the next page had the updated
torrent again, and one that did not change was on no page.

Three more have little else to do than what the server once did wrong:

- `a_page_is_of_one_moment`: a torrent that was reclassified or deleted between the query for a page
  and the one for its rows was on the page with an empty title. All queries of a page now read one
  snapshot of the database. A row that is missing within it means that the database is damaged. The
  answer is then an error, and the log has the torrent's id. `a_torrent_goes_away_under_way` is the
  same with nothing left to chance, so that every run gets there.
- `a_query_ends_with_its_client`: when the client left, the query went on, and kept its connection.
- `a_request_ends_at_its_limit`: a slow search had no end. `SEARCH_TIME_LIMIT` is 20 seconds unless it
  is set, and at most an hour. Waiting for a connection counts too. The client then gets an error, and
  never a shorter feed.

### Comparing the feed with Go

The model says what a client can rely on. What a request means, Go decides: which parameters count,
what an odd number is, which category a torrent has, and each byte of the XML.
`bitmagnet-live-parity/tests/feed_parity` starts the real Go server and the real Rust router on one
database, sends both the same 5000 requests over HTTP, and compares status, content type and body.

- `store.rs` fills the database with 700 torrents from a fixed seed. Among them are names with all
  that XML escapes or refuses, dates that differ in a microsecond or not at all, torrents with two
  rows or no file list, and IMDb ids of a wrong form.
- `request.rs` generates the requests: each search function, profiles that exist or don't, several
  categories, seasons and episodes in odd forms, limits and offsets out of range, parameters that
  come twice, broken escapes, and bytes that are no UTF-8. Ephyra shrinks a request that fails.
- The smallest requests on which the two once differed are always sent (`DIFFERED` in `main.rs`).

Go is right here by definition, with these exceptions (`Answer::allows` and `Servers::ask`):

- If both fail because of the database, the words after `failed to search:` may differ. They come from
  each language's driver.
- For an `imdbid` that is no UTF-8, Rust answers that there is nothing. Go hands the bytes to
  PostgreSQL, which refuses them, and answers with status 500. No torrent has such an id.
- For a torrent with a video codec that has no name in Go, Go answers with status 500, and Rust passes
  the codec on. One of the torrents has such a codec.
- A request with a broken escape in its path never reaches Go's feed: Go's HTTP server answers with
  status 400. To Rust it is a profile that does not exist, so 404.
- Go sends a client from `/torznab` to `/torznab/`. Rust answers at once, as Go does after that.

The characters are compared once more without Go. A strict XML parser reads back every character that
Rust has, and 5000 generated feeds with a text in each place that can have one (`bitmagnet-torznab`,
`xml.rs` and `xml/writer.rs`). No other module can reach the output of the writer, so that a text gets
into a feed only through its `escape`.

```sh
go test -tags integration -c -o /tmp/feedoracle ./internal/torznab
cd bitmagnet-rs
BITMAGNET_FEED_ORACLE=/tmp/feedoracle \
  POSTGRES_DSN='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable' \
  cargo test -p bitmagnet-live-parity --test feed_parity -- --ignored --nocapture
```

## The stages of the crawler

Issue [#38](https://github.com/dashed/bitmagnet/issues/38). The DHT crawler in Rust is a chain of six
stages. Each has a queue with a limit, and a sender waits for room in it.

```text
maintenance -> triage -> get-peers -> meta-info -> save-torrent -> scrape -> save-source
     ^            '------------------------------------------------^  |
     |                        |                                       |
     '------ way back --------'---------------------------------------'
```

| Stage | Queue | Works on | Asks | Waits for |
| --- | --- | --- | --- | --- |
| triage | 100 | a batch of up to 1,000, or what came in 20 s | the blocking filter, the database | room at get-peers or scrape, for one hash after the other |
| get-peers | 100 | 200 hashes at once | one node, up to 4 s | up to 1 s for room on the way back, then room at meta-info |
| meta-info | 100 | 400 hashes at once | its peers, one after the other, each up to 3 s to connect and 6 s to answer | room at save-torrent |
| save-torrent | 1,000 | a batch of up to 1,000, or what came in 60 s | the database | room at scrape, for one torrent after the other |
| scrape | 100 | 200 hashes at once | one node, up to 4 s | as get-peers, then room at save-source |
| save-source | 1,000 | a batch of up to 1,000, or what came in 60 s | the database | |

The queues and the numbers of hashes at once of triage, get-peers, meta-info and scrape are for a
scaling factor of 10, the default. **The maintenance** is nine tasks that find nodes and hashes. The
nodes that get-peers and scrape are told of go back to it over a queue of 1,000. That is the only loop.
The wait for room there ends after a second, so the loop can't lock up.

**What a stop does.** From then on no node and no peer is asked, and those that are being asked are not
heard out. Everything else goes on. The maintenance ends first, and the first queue closes. Each stage
then works off its queue and what it has, and closes the next queue behind it. A hash that a node or a
peer would have to be asked about is given up and counted, and what they gave before the stop is saved.
So the database is all that a stop waits for. With every queue full it answers for four batches in a row
until the crawler ends. At a second for each that is 4 s, of the 15 that the process gives a stop.

The crawler also stops by itself, if its network, its maintenance or a stage ends. If a stage does, all
others are told to end at once: they drop their queues and what they work on, and count it. The same
happens if a stop is not over after 15 of the 20 seconds that the process has, or at a second signal. The
crawler starts that clock itself, whoever has stopped it. A batch that the database is writing then is
counted apart, as nobody knows whether it was saved. A torrent that is saved and still waits for room at
scrape counts as saved, and only its scrape as dropped.

The way back makes the pipeline a loop: the maintenance gives the stages hashes, and they give it nodes.
A stop opens the loop there, as the maintenance does not wait for the stages. All that comes after the
maintenance is no loop.

`crawler_stages.spock` follows each hash. It is in a queue, being worked on, waiting for room in the
next queue, or it has left for a reason that a counter has. The steps are what happens to the crawler:
an answer, a timer, a stop. In between it does all it can. `one_move_at_a_time` checks that the order
of its own moves makes no difference.

If no reply comes about several torrents, the crawler halves them and asks about each half by itself. That
is the step `halves`, and only a single torrent ends as unheard (`only_one_torrent_ends_unheard`). Before,
the whole batch ended so (`before_several_in_doubt_were_halved`). A batch of sources still does, since
sources are not saved twice.

The stages and their driver assume the database saved the batch before the reply was lost.
`crawler_save.spock` checks both orders. In `commit_fails` the connection breaks before the server
gets the commit. In `commit_goes_unheard` the server commits first. Both leave the crawler unsure.
The regression `a_lost_reply_leaves_two_halves_to_ask_about` replays the shortened history 62
from seed 20261224 with the real stages and with a writer that gives up the whole batch.

**Four things were wrong with the stop:**

| Model | What happened |
| --- | --- |
| `before_a_stop_waited_for_peers` | After a stop, nodes and peers were still asked about every hash that was in the crawler. The last peer of a hash can take minutes to fail |
| `before_a_torrent_waited_for_a_timer` | Meanwhile, a torrent that a peer gave waited up to a minute for the timer of its batch. The process gives a stop 15 seconds, and then the torrent was lost |
| `before_a_cut_lost_hashes_silently` | The process dropped the crawler then, and nothing said how many hashes it still had |
| `before_a_stop_from_inside_had_no_clock` | The process started that clock when it told the crawler to stop. If the network or the maintenance ended by itself and the database was silent, nobody did. The crawler stayed there, without a network, and `/livez` said that all was well |

Go loses all of that at once: it cancels everything when it stops.

A hash has five minutes for all its peers, as in Go. In the model that is the step `five_minutes_pass`,
and the driver lets as much time pass at once.

### Driving the real stages

The `test` blocks run the real stages, queues and supervisor in memory
(`bitmagnet-dht-crawler/src/crawler_stages_drive.rs`). The driver plays the nodes, the peers, the
database and the maintenance, and only a step moves the clock. After each step it waits until no stage
moves any more. Then it compares who is asked about what, what is saved, and the stages' own counters.
A stop comes from a signal, or because the network or the maintenance has ended. A stage that ends by
itself is only in the tests of `pipeline_supervisor.rs`.

`real_crawler` and `real_crawler_with_room_for_two` have eight hashes and can stop at any time.
The three `busy_crawler` tests have 24 hashes. They let at least half enter before a stop so that
the queues fill. In `busy_crawler_in_doubt`, replies about torrents get lost too. Each of these five
tests runs 60 histories. Another 20 in `real_crawler_out_of_time` let the clock run out while the
crawler asks peers.
What needs a certain order, chance finds rarely. So these also have
tests of their own beside the driver, step by step and without the model: the second fault above, the
limits, a maintenance that waits for the way back, and a stop with every queue full, at the sizes of the
real crawler.

Ephyra comes at the same crawler from the other side (`crawler_stages_histories.rs`). It picks a whole
history first: who gives, lies, vanishes or never says a word, which batches the database saves, refuses,
or saves without being heard, and when the stop comes. The model then judges what the crawler did. Two
things are checked without the model: every hash gets through if nobody stops the crawler, and after a
stop the crawler waits only for the database and counts every hash. A history that fails is shrunk to a
short one. `histories_find_each_broken_crawler` breaks the crawler in each way that the driver knows.

A stop can interrupt both writers at once. In `crawler_drain.rs`, two torrents reach the source
writer before a second pair loses its save reply. A fifth torrent queues. A due rescrape has
counts but a node from get-peers fills the way back. Triage can still finish a known hash and a
blocked hash. Taking a node, running the return timer or stopping maintenance lets the rescrape
queue its counts. Ephyra varies which happens, the stop trigger, the order and answers of the
retries, and how many replies arrive before the deadline. Spock checks every step.
[Everystate](crawler_drain/Drain.tla) checks the routes after each pair, the blocked handoff,
the two writers and the application's `check_exit` result. An immediate cutoff leaves one
definite drop and two uncertain writes on each side.
A saved half can lose its pending scrape without becoming an unsaved torrent.

This check uses Everystate 0.4.6. It assumes the stop arrives and the deadline eventually fires
if a writer stays silent. The database in these histories saves the pair before its reply is lost.
A refused retry of either half therefore ends as unknown, separately from work interrupted at
shutdown. An internal stop fails even if the writers drain.

In `crawler_lifecycle.rs` the supervisor starts with confirmation from maintenance still pending.
Ephyra picks a stop before readiness or at any step of a serial run. The four sample hashes are
blocked, known, due for a scrape and new. Each is offered at most once, with room for one item per stage.
Spock checks the stages from readiness on. [Everystate](crawler_lifecycle/Lifecycle.tla) also
checks the initial wait, the first trigger, the closing stages, the fate of each occurrence and the
result of `check_exit`. No offer succeeds after a stop.

If a database request is pending at the stop, the test sends another input and checks that the
original deadline still works. A late save can succeed even when the next search cannot run.
The model assumes a stop, that later input when needed and an eventual deadline if the answer
never comes. The test drives real channels and stages with a paused clock, scripted maintenance,
network and database replies. The hashes enter at the triage queue, after sampling.

The generated histories also [compare scrape ages with Lean](../../../../bitmagnet-lean/README.md#when-the-crawler-asks-for-new-counts).
Build that program first.

```sh
spock test docs/dev/rust-rewrite/spec/crawler_stages.spock     # needs no database
(cd bitmagnet-lean && lake build --wfail rescrape)
cd bitmagnet-rs
BITMAGNET_LEAN_RESCRAPE=$PWD/../bitmagnet-lean/.lake/build/bin/rescrape \
  cargo test --release -p bitmagnet-dht-crawler --lib histories -- --include-ignored --show-output
```

### The books of one stage

What a stage takes, holds, hands on and drops is counted in one place, the crate
`bitmagnet-stage-ledger`. It also says what the loop of the stage does next. It is arithmetic, without
I/O, tasks or a clock. In `stage_ledger.spock` each of its functions is a step.

`spock check` explores all states of a few hashes. The model `any_size` has no size: the number of
batches and the limit are left open. `spock prove` shows by induction that no step breaks a rule, so
these hold for any number of hashes, results and batches and for every limit:

- Every hash that was taken fills a batch, is at work, or is in one counter. The same goes for results.
- Every hash that was worked on until the end went on, or it left for a reason of its stage.
- Each place is free, works, waits for a limit of the crawler, or is through with its work and hands on. So
  no more batches are at work than the limit allows, and a stage that is held up doesn't look like one
  that works.
- Each work that began goes on, waits for a limit or has ended.
- Once the stage is closed, no hash is taken and no batch goes to work.
- No counter goes down.
- What a dropped side effect was about, such as a write, is never counted as done or as undone.

The loop decides nothing by itself. It tells the ledger what has happened: a hash came, nobody sends any
more, a batch has waited long enough, a task has ended, the time is up. It asks `Ledger::turn` for the
next step and whether to poll the deadline on a wait. The step says to wait, to start a batch, to close
the stage or to end. The following holds for every size:

- A batch that is ready goes to work whenever a place is free and nobody has ended the stage. A batch is
  ready if it is full, has waited long enough, or nobody sends any more.
- The loop takes hashes while a place is free. While none is, whoever sends has to wait. Once the stage is
  closed, it empties the queue.
- It never waits for something that can't happen, and it hears of every task that ends.
- The books enable the deadline until the loop first reports it, even if a task has panicked.
- It ends as soon as nothing is left, and never before.

**What the proof leaves out**, and `spock check` shows only for two batches with up to three hashes:

- that the numbers for what is at work are the sums over the batches that are
- that a stage ends. `obedient_loop` is a loop that does what the ledger says. It gets three hashes, and
  ends, whatever comes in between, if the work on each batch does

In `campaigns.txt` a proof is a line of the kind `inductive`. It says something about the model, for
every size. It says nothing about the Rust code: that is what the `test` blocks are for. They take the
same steps with the real ledger and compare every number. `any_size~DropsUncounted` is the same proof of a
model with that flaw. `campaigns.py` puts the flaw in, and the proof has to fail at the step that the line
names.

**By chance, a batch seldom has hashes when it ends.** The stage closes early, and then only empty steps are
left. So the driver `real_ledger_ends_with_hashes` takes only the steps that lead there. It counts such batches for
each way to end, and refuses a run if there were too few before it. Two planted bugs that lose or misjudge these
hashes got through before.

The same goes for what the loop does next. A stage that nobody ends runs in `real_ledger_undisturbed`, and
`real_ledger_closes_at_work` closes one while batches are at work. Without them, 200 random runs missed five planted
bugs in that decision.

## Metadata from one peer

A hash says nothing about a torrent. Its name and its files are in the metadata, which the crawler gets from a peer
that has the torrent, in pieces of 16 KiB. The peer may be anybody, and may send anything.

In `metadata_exchange.spock` a peer greets, makes an offer, and sends messages in any order: any piece, whole, too
short or too long, true or false, with the right size, another one or none, a rejection, or something that has nothing
to do with it. These hold in every state, for metadata with one, two and three pieces:

- What comes out is what was asked for.
- A peer that sends each piece once is heard, in whatever order and whatever else it says.
- The first thing that is wrong ends the exchange, and after its end nothing changes any more.
- The crawler asks for pieces only after an offer that it can take: 1 byte up to 10 MiB less one, and a number for
  the messages that fits into a byte and is neither 0 nor 255.
- It keeps no more bytes than the metadata has.

Each `bug_` model breaks one of these rules, among them one that takes the short piece only if it comes last, and one
that refuses everything.

The `test` blocks play the steps to the real requester (`peer_wire_meta_info_requester/drive.rs`), over TCP on
127.0.0.1. Each step plays the whole conversation again with one message more, and then the peer closes its side.
A requester that wants to hear more finds the end of the stream. So no step has to guess how long to wait for it.
Three kinds of peers play: one that greets and offers anything, one that begins well and then lies about the pieces,
and one that has the metadata. With the last two every kind of message has to come up, or the test fails.

The model knows no bytes. `peer_wire_meta_info_requester/histories.rs` has 1,000 conversations of Ephyra with torrents
of other sizes, messages that are cut anywhere, numbers out of range, a peer that falls silent, and a request that
somebody gives up. The connection has to end with the request each time. The test fails if one of the 15 ways to end
never came up.

The decisions are in a crate of their own, `bitmagnet-metadata-exchange`, and
[proven](../../../../bitmagnet-proofs/README.md#metadata-from-a-peer) for every size and every message. The driver and
the histories are for the code around it, which reads the socket.

```sh
spock test docs/dev/rust-rewrite/spec/metadata_exchange.spock     # needs no database
```

## Which metadata is saved

The hash says that metadata is the real one. It doesn't say that we want it, or that it can be saved. If we don't take
it, no other peer has anything else to send, since the same bytes have the same hash. But it matters why:

| Why                                                                                                                             | What becomes of the hash               |
| ------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------- |
| The peer or the connection failed                                                                                               | The next peer is asked                 |
| There was no room for what it sent                                                                                              | The same. It is counted apart          |
| Its address was busy, so it was not asked                                                                                       | The same. It gets one more turn        |
| Our parser can't read the metadata, or it is of a version that we don't know                                                    | The lookup ends. It may be found again |
| We can read it, and it can't be saved: it has the hash of its other version, or more bytes or files than fit into their columns | The same. It is counted apart          |
| We don't want it: the name has fewer than 8 bytes, the files have fewer than 1,024, or a text is no UTF-8 or has a zero byte    | It is blocked for good                 |

So metadata that our parser can't read is asked for once, since every other peer has the same bytes, and a mistake in
the parser loses no torrent for good. Only what Go blocks is blocked, and only if nothing else is wrong with it.

`metadata_admission.spock` has one hash, metadata with any of these defects, and lookups with up to three peers that
have the metadata, fail, are busy, or send more than there is room for. The rules are that only what keeps all rules is
saved, that nothing else is blocked than what we don't want, that nobody is asked for the same bytes again, that no peer
is asked twice, that a failed peer isn't the end while others are left and there is time, that nobody is asked once it
is too late, and that each lookup is counted under what became of it. A peer that was busy has not been asked. It gets
one more turn after all others, and no third one. As long as the hash is found again and somebody has the metadata, a
good torrent is saved at last, also if a later version of the parser has to mend a mistake first.

Each `bug_` model breaks one of them, among them one that refuses everything, one that overlooks a name that is one
byte too short, one where one reason more blocks a hash, one that makes one attempt too many, one that asks on when it is
too late, and one that asks a busy peer again before the others.

The decision is in a crate of its own, `bitmagnet-metadata-rules`, and
[proven](../../../../bitmagnet-proofs/README.md#which-metadata-is-saved) for all facts. So is the order in which the
peers are asked, and when that ends, for any number of peers.

The proof takes the facts as they are. Whether the parser reads them out of the metadata as they are, and whether the
crawler does what the decision says, is for the driver and the histories. `CheckedInfo::admit` is the only way from the
bytes of a peer to an `Admitted`, and only an `Admitted` can be handed to the save.

`drive-metadata-admission.sh` takes the model's steps with the real stage, requester, parser, rules and memory budget.
The peers, the database and the clock are the driver's, and it says which address is busy. `drive.rs` makes real metadata for each defect, in both
versions. Two defects stay in the model alone: a mistake of our parser, since we know of none, and files that are too
large together. The parser refuses those itself, before the rules see them. A separate run, `real_lookups_check_texts`,
saves one valid torrent and then blocks three. Two have a path with invalid UTF-8 and one has a zero byte in its
name. The driver always reaches all three cases in the same order.

`request_meta_info/histories.rs` has 1,000 lookups of Ephyra, with up to five hashes at once and peers on 127.0.0.1. The
names, sizes and texts are at the limits, one step to either side. What each hash deserves is worked out from its
torrent, in other words than those of the rules. The test fails if one of the nine ends never came up.

```sh
spock test docs/dev/rust-rewrite/spec/metadata_admission.spock     # needs no database
```

### A split that follows the measurements

**This is a design, and no program does it.** Each stage has as many places as its settings say. Step 5 of
[#235](https://github.com/dashed/bitmagnet/issues/235) asks whether the crawler should move places from one
stage to another by what it measures. `stage_tuner/` is that as a statechart, and two smaller models have one
part each:

- `stage_gate.spock`: who may use how many places. The limit of a stage's ledger never changes, so what is
  proven about the ledger stays true. Below it is a second number, `allowed`. Lowering it takes nothing from
  a work that runs: the stage only starts no other one until enough have ended. What another stage gets is
  only what has been given back.
- `stage_tuner.spock`: the decision, a function of what it knows, what was measured and the time. Its answer
  is a split of the budget and nothing else. The model `any_size` is proven by induction, for any number of
  splits, any rates, any noise and any times.

It goes: warming up, measuring, evaluating, and then either stable, or changing and all of that again. The
change stays if the rate is higher than before by more than two measurements of one rate can differ.
Otherwise it goes back. A stop leads from everywhere to draining and stopped.

| Rule | Broken by | It ends in |
| --- | --- | --- |
| What works stays within the budget, also during a change | a stage that looks for a place first and books it later | `WithinTheBudget` |
| A place with work goes when the work ends | a change that drops the works that are too many | `NoWorkIsCut` |
| A stage gets only a place that nobody has | places that are given out before they are given back | `OnlyFreePlacesAreGiven` |
| No decision on old numbers | no warm-up, or one that begins while old work still has places | `NumbersAreFresh` |
| No decision on a short window | a window that ends one tick early | `NumbersAreEnough` |
| A least time between two changes | a change as soon as the numbers are there | `TimeBetweenChanges` |
| What made it slower is taken back | a change that always stays | `SlowerIsTakenBack` |
| It isn't tried again at once | no longer pause after a failure | `NotAgainAtOnce` |
| No swinging between two splits | a change that stays if it is better by _exactly_ the margin | `NoSwinging` |
| A stop ends each change where it is | a change that goes on | `NothingChangesInAStop` |
| A stop waits for nothing here | a stop that is seen when the window ends | `StopDoesNotWait` |
| A change needs work that waits for a place | a change because all places are taken | `OnlyForWantOfPlaces` |
| A split that is better by more than four times the noise is reached | today's fixed split, a tuner that refuses every change, one that waits until no stage works | `GetsThere` |

The stage that books late also breaks `NumbersAreFresh`, since work turns up that the warm-up didn't wait for.
Its configuration therefore asks only for the rules about places.

Four configurations named `reaches_…` show that the model gets to a change that stays, one that is taken
back, a wait for old work, and a stop in the middle of a change.

**What the checker found in the design itself:** after a change was taken back, the first draft measured
again without a warm-up, and so on numbers from before. Now it warms up after each change.

**What it assumes.** A measured rate is off by no more than the noise. The network stays the same between the
two measurements that are compared: if it doesn't, a slower split can stay until the next comparison. For
the last rule also: time goes on, each work ends, and the allocator
([#225](https://github.com/dashed/bitmagnet/issues/225)) is asked with the right numbers. All other rules hold
for any answer of the allocator, as long as it is within the budget.

**What it leaves out:** what the measured numbers are made of, a crash (the process starts again with the split
of its settings), and splits of more than three stages or with other prices than 1 and 2.

#### Does it pay?

**Not now.** A fixed split that somebody measures, with a few places to spare, gains the same or more. These
are numbers of the model, from `stage_tuner/gain.py` and `stage_tuner/brake.py`, and none was measured.

**More places instead of better ones.** If what a torrent needs in each stage wanders by 20 % (one standard
deviation, each stage by itself), a split that was measured once saves 86 % of what the best split would save
at each moment. The rest is the most that following can gain. With 25 % more places the same fixed split
saves 107 %. And where the places of one stage cost ten times as much as the others, it is enough to give
the cheap stages twice what they need: 94 %, without measuring again.

**Following gets only a part of it.** Over 90 days with that spread, in % of the best split at each moment:

| Torrents saved an hour | What is needed wanders within | Measured once | By hand every week | Following |
| --- | --- | --- | --- | --- |
| 1,000 | a day | 86 | 84 | 88 |
| 1,000 | 30 days | 88 | 91 | 92 |
| 10,000 | a day | 86 | 84 | 90 |
| 10,000 | 30 days | 88 | 91 | 96 |

About half of its tries are taken back. To be sure of a gain of 10 %, a window has to have 14,400 saved
torrents, and 57,600 for a gain of 5 %, even if only chance makes the numbers go up and down. The table assumes
that, and so it is kind to following. If the numbers of ten minutes vary by 10 % (one standard deviation),
a gain of 10 % needs a window of 24 hours before the change and one after it, and a gain of 5 % needs four days
for each.

**All places taken doesn't mean that places are missing.** `brake.py` has two stages, lookups and
downloads. In the first case the lookups wait because each address may be asked only once a second, and nine
of ten places for downloads are taken. In the second case places really are missing:

| Torrents saved an hour | Own limit | Places are missing |
| --- | --- | --- |
| Fixed: 150 and 85 places | 10,175 | 11,514 |
| Fixed: 150 and 127 places | 10,193 | 17,170 |
| The best fixed split of 235 places | 10,175 | 24,209 |
| More places wherever nearly all are taken | 10,658, with 706 places | 41,640, with 940 places |
| Tries the best split, without looking who waits | 9,598, 4 changes | 22,599, 1 change |
| The statechart | 10,175, no change | 22,599, 1 change |

So whoever decides, a program or a person, has to see three things:

1. **Who waits for whom,** and not how many places are taken. A stage is the brake if none of its places is
   free, they work, and the stage before is handing on
   ([#204](https://github.com/dashed/bitmagnet/pull/204)). If the stage before has places left or is held
   back, more places for this one change nothing.
2. **Whether the last change brought anything,** over a time in which the usual ups and downs even out.
3. **Which limits are not its business.** Held back means that the crawler keeps to one of its own limits,
   such as one question a second for each address. The answer to that is never a change of the limit. It can
   be that a work that only waits for its turn needs no place (step 4 of #235).

**When to look at it again.** If all of these hold:

- one stage is the brake as in 1. most of the time, and not always the same one
- there is no room for more places
- on a network of our own ([#39](https://github.com/dashed/bitmagnet/issues/39)) the best split at each moment
  saves over 10 % more than the one that was measured once

**The last one needs no controller:** the same generated network runs with the fixed split, and again with the
split changed by a schedule that knows what comes. No controller can gain more than that. If that is less than
10 %, the question is answered.

## The loop that takes every datagram

All that the DHT hears comes through one loop, `DhtConcurrentSupervisor::run`. Until now any reply that
could not be sent ended it, and with it the program. Who asks has a say in where the reply goes and how
long it gets: a query from port 0 was enough.

`dht_loop.spock` is the model of that loop. A step is something that happens to it: a query arrives, a
receive fails or the socket goes, a send ends, time passes, somebody asks for the stop. These hold in all
of the 149,351 states of `dht`, with 5 queries, room for 2 replies and 2 refusals, and 3 receives that fail
although the socket is fine:

- Only a socket that is gone ends the loop by itself, and it always does, in a time that is known.
- After a failed receive the loop waits before it tries again, whatever else happens. It never tries twice
  in a tick, and never later than it should.
- A stop ends it at once, also in such a wait.
- Each query is answered, refused or dropped, and each of these is counted. A reply that fails takes no
  other with it, and its place is free again.
- No send goes on after the end.

The first three `bug_` models are what the loop did: it ended at a failed reply, at a failed refusal and at
one failed receive. The others break one of these rules each. `real_limit` has the numbers of the code, for
fewer queries: five failures in a row, after waits of 1, 2, 4 and 8 ticks of 100 ms.

The `test` blocks run the real loop (`bitmagnet-dht/src/dht_loop_drive.rs`) with a scripted socket and a
clock that only a step moves. The driver reads the state from what the loop asks of the socket, from its
counters and from its free places. The real socket is not in here; the tests in
`bitmagnet-dht/tests/no_peer_ends_the_loop.rs` have that.

Five failed receives in a row hardly ever come up by chance, and a second refusal after one that failed
seldom does. So three of the blocks have a history of their own: four failures in a row, then a query, and
all of it once more; exactly five; and one reply and one refusal that fail beside one that does not.

```sh
spock test docs/dev/rust-rewrite/spec/dht_loop.spock     # needs no database
```

## What the web app asks

A person types faster than a server answers. So a page of the web app (`webui-react`) can have a question,
the answer to the one before, and a request that nobody waits for any more. `webui_question.spock` is the
model of one page and its requests. A step is something that happens to it: the page asks another question,
an answer, an error or nothing comes, somebody changes something, the page closes. These hold in all of the
95,499 states of `question`, with 3 questions and 4 requests:

- The page waits for one request at most, and only for one about its question.
- Unless it says that it is busy or has an error, it shows the answer to its own question, and one that the
  server gave to a request from after the end of the last change, whatever that end was.
- The app says that a change is done, or that it isn't, only if that is so. If no answer comes, it says that it
  doesn't know: the server may have done it, or may still do it.
- A late answer changes nothing. One that the page waits for is shown.
- Each question goes the way that was chosen when the page was loaded, over GraphQL or over JSON, also after
  an error. A change is sent once, so never both ways. `both_ways` looks at this with every list that a server
  can deliver the page with, and with 3 requests, in 120,432 states. The way changes nothing about the rest.
- Over JSON, the server can do a change in parts, and says each time how much is left. That is how it purges
  the queue, 10,000 jobs at a time. Only then the app sends the same request again, and it stops if there isn't less
  left than before, as others can add jobs meanwhile. After the first part it no longer says that nothing was
  done, but that a part was.
- Each question and each change ends, also if the server never answers (`every_question_ends`, with 2
  questions and 4 requests).

`before_a_change_keeps_the_old_request` is what the app did until #41: if it had no answer yet when
somebody changed something, the request from before the change was good enough. React Query does that by
itself. `before_silence_was_a_no` and `before_only_a_yes_asks_again` came after it: a change without an
answer counted as an error, and the page didn't ask again. So it went on showing a torrent that was gone.

The `test` blocks run the real code, `useQuestion`, `useChange` and the client in `webui-react/src/api`,
with the real React Query and React, in a page without a browser (`webui-react/src/test/drive.tsx`). The
server behind `fetch`, with both APIs, and the time are the driver's. It reads the state from the page, from what the server
got and from what React Query remembers. The broken versions are edits in the real source, which
`webui-react/scripts/drive.mjs` makes while it loads, but for `bug_the_last_answer_wins`: that is a page
that asks by itself.

A history can begin with a list. The driver's page asks for the jobs of a queue, and its change is the purge, as
that is the one that can come in parts. Chance seldom picks the steps for that one after the other, so
`real_client_in_parts` and its two broken versions have no others.

Not in here: two pages that ask the same, two changes at once, the pages themselves, and what an answer says.
If the server makes a change after the app has given up on it and asked again, the page doesn't learn of it.
That is why it says that the server may still do it.

```sh
(cd webui-react && pnpm install)
spock test docs/dev/rust-rewrite/spec/webui_question.spock     # needs no database and no Rust
```

## The memory for what peers send

The crawler asks many peers at once for the info of a torrent. It holds what they send until the torrent is
saved. All of it comes out of one budget (`untrusted.Budget` in Go, `budget.rs` in Rust):

- 1 GiB for all requests together, and 256 MiB for one.
- A request over 8 MiB only gets more while no more than half of the budget is taken.
- A request takes its part before it reads on, and before it decodes the info. What the decoded info needs is worked
  out from its bytes. The part goes back when the torrent is saved, or when the request fails.
- If there is no room, a request that has nothing yet waits, at most until its own time is up. Of those that have
  something already, one small and one large one can wait. The others fail at once and give back what they have. The
  hash of such a torrent is looked up again when it comes with another sample.
- When a quarter of the budget is taken, torrents are saved within a second, and don't wait for a full batch.

Outside of the budget are the message that a request reads at the moment, which has 64 KiB at most, and what the
driver of the database copies for a statement, which has up to 100 torrents. An error has next to nothing of what a
peer has sent: in Rust, that goes into a `ShortText`, which is cut after 80 bytes.

`cost_test.go` and `persist_torrent_cost.rs` measure what infos of many kinds take until they are saved. In Go that
has to stay below the estimate. In Rust it may be 256 KiB above it, for what doesn't grow with the info.

`dht_memory_budget.spock` is the model of the first four. A unit is a piece there, and saving can take any time. In
all states of `budget`, with 4 requests, no more is held than the limit, and nothing is taken for what has not come.
Whoever waits can go on, or somebody else has room who isn't waiting: so they never all wait for each other. No
request ends for the sake of another one, and none takes longer than its time. The `bug_` models break one of these
rules each.

Kani checks the resize decision itself, `State::take` in `budget.rs`, followed by leaving the wait and releasing the
share. The caller must report its actual charge and use its own live ID. The proof considers any request size,
both waiting places and any valid held total. The limits are ordered from small through share and large-growth
ceiling to total. The total plus one maximum share must fit in `usize`. The test
`cancelling_one_waiter_leaves_the_other_one_in_place` checks that bound even for 32-bit sizes with the crawler's
actual budget. It cancels just the small waiter, checks the large place is still occupied and returns exactly the
byte the next small waiter needs.

The decision preserves the other shares' total. A holder can wait behind a full budget only in its own class and
only while no other holder has that place. An empty share can wait without taking a place. A place gives no
right to future bytes. The proof assumes the lock serializes decisions. It does not show that a waiter is scheduled,
that a caller keeps its share for the right lifetime, or that the estimate covers all allocations.

The `test` blocks run both budgets. The peers and the time are in the drivers. In Rust, a request that waits only
looks for room again if it was woken up, so a lost wake-up would show.

```sh
spock test docs/dev/rust-rewrite/spec/dht_memory_budget.spock     # needs no database
```

## The open queries of the DHT

A query to another node gets an ID of two bytes, and the answer brings it back. `TransactionRegistry` has the
open queries by their ID. All that it knows of an answer is that ID and where it comes from.

`dht_transactions.spock` is the model of that. A step is a call of the registry, or a look of the task that waits
for an answer. Calls come from many tasks, so the model takes them in any order. That a task sees that its time is
up, and that its query ends, are two steps, and an answer can come between them. These hold in all of the 100,309
states of `transactions`, with 2 queries, 2 messages, 2 nodes and 2 IDs, and in all of the 266,147 of
`none_is_free`, with 3 queries and 1 message:

- A query ends once: with an answer or an error of the node that was asked, because its time is up, because
  nobody waits for it any more, or because the registry was closed.
- The first answer counts. A second one, one from another node and one after the end change nothing.
- An answer that comes before the end is never overlooked, also if the time was up already. Whoever sent it is told
  that it was delivered, so whoever asked gets it.
- Nobody waits longer than the timeout.
- No two open queries have the same ID. When a query that was sent has ended, its ID rests until twice the timeout
  after the send, and is free again after that. An answer that comes meanwhile is late and ends nothing.
- A new query gets an ID that nobody else may have. If each one belongs to an open query or still rests, the new
  query is refused, and only then. `every_id_rests` shows how that comes about, and how it ends.

Before, an ID was free as soon as its query had ended. If the same node was asked again and got the same ID by
chance, a late answer to the first query ended the second one. `bug_frees_the_id_at_once` is that. After that came a
registry that gave an ID out early if none was free, with the same result: that is
`bug_takes_an_id_that_rests_if_none_is_free`. The other `bug_` models break one of these rules each. One of them
overlooks every answer, and one refuses a query while an ID is free.

**How many queries that allows.** With a timeout of 4 seconds an ID is in use for about 8 seconds. So 65,536 IDs are
enough for 8,192 queries a second, for as long as anybody asks that many. Above that, some are refused.

**One limit is known.** The network has the last word on how long an answer takes. One that takes twice the timeout or
longer can still end the next query to the same node, if that has the same ID by chance.
`known_limit_a_slower_answer_on_the_real_registry` shows it in the real registry, with a chosen ID.

The `test` blocks run the real registry (`bitmagnet-dht/src/transaction/drive.rs`) on a clock that only a step
moves. A step says which ID comes up next. The registry has two IDs there, and in one of the blocks all 65,536, of
which all but two are taken. The driver runs in one thread.

Which ID a query gets, and what an answer does, is decided in the crate `bitmagnet-query-ids`, without a lock, a
channel or a clock. That is [proven](../../../../bitmagnet-proofs/README.md#the-ids-of-the-open-queries) for every
number of IDs and every history of calls.

```sh
spock test docs/dev/rust-rewrite/spec/dht_transactions.spock     # needs no database
```

## Whom the DHT programs send something to

Other nodes name the nodes and peers that we ask. Go and Rust send a query, or open a connection, only to an
address that somebody on the public network can have. IPv6 addresses and port 0 are out as well, as there is no
socket for them. Whoever is refused gets nothing, and a refused node leaves the table like one that doesn't answer.
A reply is no request of our own: it goes to where the query came from.

A node can get another address after somebody has named it. So the address is checked right before something is
sent, by a `Door`: in Rust in `bitmagnet-dht/src/outbound.rs`, in Go in `outbound.Door`. It counts the refused
ones, and both programs show them as `refused_addresses_total`. In Rust there are two ways on from there.
`QueryWayOut` gives out the sender for a query together with the address that has passed, and only an address that
has `Passed` can be connected to.

`dht_addresses.spock` is the model of that, and each `bug_` model breaks it in one way. In
`bug_checks_an_address_when_it_is_named`, a node moves after the check. The `test` blocks run the real runtime,
the worker that asks nodes, the table and the connections (`outbound_drive.rs`). Somebody listens at each address
on this machine that a step names, and must hear nothing. All sockets are bound to this machine, so that no packet
of the driver leaves it, and the system's error shows that a public address got as far as the socket.

Which addresses are public is a list of ranges. The unit tests go through both edges of each. That nobody goes
around the two ways out is a [Semguard rule](../../../../bitmagnet-rs/.semguard/rules/dht-addresses.dl). It sees the
sockets of tokio, and not those of the standard library.

```sh
spock test docs/dev/rust-rewrite/spec/dht_addresses.spock     # needs no database
```

## How often the DHT programs answer and ask an address

An address gets a few answers or queries at once, and then one for each interval:

| What | At once | Then | Longest wait |
| --- | --- | --- | --- |
| Queries that we answer, for each address | 10 | one a second | none: refused at once |
| Queries that we answer, for all together | 20 | 50 a second | none: refused at once |
| Queries that we send, for each address | 4 | one a second | 20 seconds |
| Requests for metadata, for each address | 4 | two a second | one second |

The address key ignores the port and IPv6 flow information. It keeps IPv6 scope IDs and
distinguishes IPv4 from mapped IPv6. `DhtInboundRateLimiter::admit` requires both buckets
to be ready. A refusal spends neither token. In `DhtRuntimeClient`, `admit` and
`admit_with` reserve before query registration. The lower-level `query_send.rs` handles
a query after that decision. The separate `DhtRateLimitedMetaInfoRequester` reserves
before delegating to the peer-wire requester.

The monotonic clock is sampled under the lock. The assigned turn must fall within the
maximum wait in the table and the caller's deadline. Equality is allowed.
Cancellation wins a tie. Success spends the token even if a later send fails. A full
bucket can be discarded. At each successful reservation, every
retained bucket was last used less than the longest wait plus twice the refill time
for a whole burst ago. With these settings the bounds are 20 seconds for inbound addresses,
28 seconds for outbound queries, and 5 seconds for metadata requests.

A waiting request holds a worker place. Refusing a late turn leaves the node in the
table. Both Go and Rust count waiting and refused requests with `limiter_waiting`
and `limiter_refused_total` for each caller. Giving up an existing wait releases
its waiting count without adding a refusal.

- **`dht_limits.spock`** has two addresses that ask, a crowd of others, and the queries that wait. The rules hold
  from any moment on: an address gets a burst, and one for each interval since. The `test` blocks run both limiters
  of Rust on a clock that only the driver moves.
- **`dht_busy_address.spock`** has the places of the workers. A busy address never has more of them than may wait
  for it, and the one that asks it. All others are for the rest, whenever time goes on. In Go,
  `TestBusyAddressTakesNoPlacesFromOthers` runs 400 workers for half an hour on a clock of its own.

In `dht_rate_limit_parity.rs` Rust must agree with the recorded Go decisions and
waiting times, including 1,000 random uses. None of those waits is cancelled. Go
spends the token on cancellation. Rust returns it when there is no later reservation.

```sh
spock test docs/dev/rust-rewrite/spec/dht_limits.spock     # needs no database
```

## The table of the DHT

`KTableCore` holds the nodes that we know, and the peers that we have heard of for each hash. Nodes and hashes
each have a routing tree, which decides who gets in and keeps what belongs to an ID. A map beside them says for
each IP address which node is there, and which hashes have a peer there.

`dht_table.spock` is the model of that. A tree is a map in it, with the rule of admission that is
[proven](../../../../bitmagnet-proofs/README.md) for the code of the tree. These hold after every step:

- Who is known at an address is there, and a hash that is known at an address has a peer there.
- A hash has no more peers than the limit, and one for each IP address. A new peer takes the place of the one
  that we haven't heard of for the longest. One that is named again counts as new.
- An address leaves the map with the last thing that is known there.

Each `bug_` model breaks one of these. The limit is 1 or 2 peers in the model and 50 in the program, as many as
a reply names. With IPv6 addresses such a reply has less than 1,280 bytes, so it is never sent in pieces.

The `test` blocks run the real `KTableCore` (`bitmagnet-dht/src/ktable_core_drive.rs`) with the limit of the
model. Other IDs fill one bucket of each tree up to the last place, so the real rule of admission counts. The
driver has the core alone. The lock around it, and what others do meanwhile, is in no test here.

A list of peers is read from its end, so only those that stay are put into the maps. A test gives generated
lists to the real core, and compares each result with putting one peer after the other.

```sh
spock test docs/dev/rust-rewrite/spec/dht_table.spock     # needs no database
```

## A hash that wasn't found rests

Nodes name the same hashes again and again. If a lookup of one fails, the next one at once would hardly do
better. With `DHT_CRAWLER_REST_FAILED_HASHES` such a hash rests: 1 hour after the first failure, then 2, 4 and
6 hours, and 6 hours at once if its metadata can't be read. If its peers were too busy, it rests for 10 minutes.
It is off by default. `half` rests only half of the hashes, chosen by their last two bits, to compare them with
the others.

`hash_rest.spock` is the model of that, with the memory of failures, the filter of hashes that went on lately,
and the time at which a node is asked again. These hold after every step:

- A hash rests only after a lookup that didn't get its torrent, and never for longer than the longest rest.
- Only the end of a lookup changes what is remembered. Another sample of a hash that rests doesn't.
- Each end counts as it should. If a node doesn't answer, that says nothing about the hash.
- The memory has a fixed size. If it is full, the hash whose rest is over first makes room.
- As many hashes of a sample go on as may. One that rests takes no place of another.

In the `progress` model a hash that keeps turning up is looked up again and again until it is found.
That model makes the filter forget after a fixed time. The real filter ages only on additions.
Its cells can stay nonzero, even after a timed rest ends. Each `bug_` model breaks one of the model's rules.

The `test` blocks run the real `DhtTriedInfoHashes`, and the code that goes through a sample, with a clock that
the driver sets (`bitmagnet-dht/src/dht_tried_info_hashes_drive.rs`). The filter in it forgets after a time and
not at random, and the memory has two places. How long a hash rests, and what is remembered of it, is also
[proven](../../../../bitmagnet-proofs/README.md) for the real code. What calls it in the stages of the crawler
has tests alone.

`dht_tried_info_hashes_stable.rs` also drives `choose` with the real process-local filters and fixed
decrement starts. It checks which hash passed, the untouched suffix, one packed cell and retry membership.
A repeated hit refreshes the ordinary filter. In the second filter a hit without a retry leaves the cell
alone. A retry is consumed even if the filter has already forgotten the hash. These checks cover one
sample slot and no active rest. The later persistent filter of blocked hashes is separate.

One thing differs from the model on purpose: the Rust crawler asks a node again soon if any of its hashes goes
on, also one that failed before. In the model that is the flaw `SoonForTheSame`, and the driven model has it.

```sh
spock test docs/dev/rust-rewrite/spec/hash_rest.spock     # needs no database
```

## The end of the crawler's maintenance

Nine tasks keep the DHT crawler's routing table fresh and find hashes. They share queues, and one that ends
closes its end of them. At a stop, one of them hears it first and ends. A sibling may see the closed queue
before it hears the stop, and then says that its input was closed. Until now that counted as a task that had
ended by itself. So a good stop of the DHT observer ended with exit code 1 in 93 of 1,600 tries. Now it is
none of 800.

What a task says can't tell the two apart. The order can: the supervisor first takes every task that has
already ended, and only then tells the others. `maintenance_stop.spock` is the model of that. A step is
something that happens to the supervisor or to one of its children. These hold in all of the 1,993 states of
`maintenance`, with 4 children:

- A stop from outside is a good end, in whatever order the children hear it and whatever they see of each
  other.
- A child that ended before the stop is named, and makes the end a bad one. So does a target that failed. A
  panic is passed on. This is also so if the stop comes in the same moment.
- If one child ends, the others are told. The supervisor ends after all of them.
- After a stop, no child begins.

`bug_takes_a_closed_queue_for_an_own_end` is what it did. The others break one of these rules each, among them
one that takes every end after a signal for a good one.

The `test` blocks run the real supervisor (`bitmagnet-dht/src/dht_crawler_maintenance_drive.rs`) with nine
children that end when a step says so. Which of the real children sees a closed queue first is a race. A test
in `bitmagnet-dht-crawler/src/observe_only_supervisor.rs` tries that 400 times on several threads.

```sh
spock test docs/dev/rust-rewrite/spec/maintenance_stop.spock     # needs no database
```

## How a program starts, runs and ends

The two DHT programs had a copy each of the same 680 lines: signals, an HTTP server, a metrics server and
the order in which all of that ends. The copies had drifted apart. Now `bitmagnet-program` has it once,
and a program brings only its start, its work and what has to be closed.

`program_frame.spock` is the model of that crate. A step is something that happens to the program: time
passes, a signal comes, the start or the work ends, a client asks or reads. After each step the frame
does all it can. These hold in all of the 243,279 states of `program`, with 3 signals, 2 closers and
2 stops that the work asks for:

- The first reason to stop starts the only clock. Nothing starts it again, and a second signal ends the
  time to finish at once.
- The work hears that its time is up before it is dropped, and has time in between to count what it leaves.
- The HTTP server answers as long as the work runs. A client that does not end its request is dropped after
  a part of the time, and that alone is no failure.
- A client also counts while its answer is still being written. If the server says that it was closed in
  time, every client that it had taken has its whole answer.
- Nothing is closed while the work or a request still uses it. What was opened last is closed first, and
  the metrics server ends after everything else.
- What is left open is left because the time was over. Nothing else is an excuse, also not a handler that
  has panicked.
- The program ends within its limit. It says that all went well if that is true, and only then.

A program such as the JSON API has no other work than its clients. After a stop it takes no new request, and
those that are under way get the time to finish that other work has. If one of them is cut then, the program
does not say that all went well. A handler that panics costs only its own connection. The model
`clients_are_the_work` has these rules, and a part of the driver's runs takes it.

Such a program says how long a request may take, and the frame doesn't start it if a stop leaves less.
The model leaves that out. The crate's tests have it.

A program without an HTTP server of its own, such as the batch worker, has `()` for its address, and can't
bring a router. For the model that is a server which nobody asks.

A search service answers gRPC clients instead. For the model that is work, so a client that is cut is a
loss. Beside it a follower keeps the index up to date. When such a part ends, that is a reason to stop.
For the model it is the same as work that asks for a stop, and the driver does both: at an even time the
work asks, and at an odd time the part ends.

Chance finds some ends seldom or never. So the driver has a path of its own to each of these:

| Test | The end |
| --- | --- |
| `frame_cuts_a_client` | A client that only asks how the work is gets cut, and all else is good. That is a good end |
| `frame_waits_for_who_still_reads` | The handler is done during the stop, and its client reads only after that. It gets the whole answer, and that is a good end |
| `frame_waits_for_who_already_reads` | The same, but the handler was done before the stop. `…_and_stays` has a client that would like to ask again |
| `frame_fails_to_start` | The start fails after something was opened, and that is closed |
| `frame_stops_during_the_start` | A signal comes before the work begins, and what was opened is closed. That is a good end |
| `frame_drops_the_work` | The time is up, and the work is dropped. Two closers wait until it has gone |
| `frame_loses_its_http_server` | A handler panics. What was opened is closed all the same |
| `frame_leaves_the_metrics` | The work asks for a stop, and the metrics server never ends |

Each `bug_` model breaks one of these in one way, and is refused by the rule that it names. For example, in
`bug_only_a_signal_starts_the_clock` a program whose work asks for a stop itself never ends.

`bug_closes_nothing_after_http_broke` was the real frame until its first run through the model. After a
panic of a handler it took the HTTP server for one that still runs, and closed nothing.

The `test` blocks run the real frame (`bitmagnet-program/src/drive.rs`). Its HTTP server has real sockets
and clients. The clock stands still until a step moves it. What the driver plays is the rest: the start, the
work, the closers and the metrics server do what a step says, and say when the frame calls or drops them.

A short answer is with the kernel as soon as its handler is done. With only such answers nobody would see a
server that waits for its handlers and not for its clients. So the answer of the driver is longer than all that
the kernel takes for a connection, and the server can't get rid of it before the client reads.

The first run with that found a fault. If a client had asked for `connection: close` and still read when the stop
came, the server closed the connection at once. The end of the answer was missing, and the program said that all
went well. That was hyper before 1.11, which forgot what was still in its own buffer (hyperium/hyper#4018).

Three of four runs by chance end before the work has begun, because the start fails or a signal comes. So
`frame_once_it_works` has a start that succeeds, and it has to take every step that is left.

The metrics server is the exception. It ends last and waits for nobody, so whoever asks for the metrics at
that moment may get a closed connection.

Two things are not in here. If the work blocks every thread of the process, no signal is heard and no time
passes. And a start that blocks its own thread cannot be given up.

```sh
spock test docs/dev/rust-rewrite/spec/program_frame.spock     # needs no database
```


## How a program reads its settings

`bitmagnet_common::settings::read` is the one way in: `main` calls it once, before anything else. A program
takes all its settings there, or it ends with exit code 2 and says which one is bad and what is allowed. It
leaves out what was there, because that can be a password in the wrong variable.

In `program_settings.spock` somebody sets variables and flags and starts the program. A flag counts before its
variable, and an empty value is the same as none. In `parquet` the real program gets them: a size or a number,
nothing, a word that is no size, and bytes that are no text. The driver looks for that word in all that the
program says.

- **Before,** `bitmagnet-parquet` read `BITMAGNET_SORT_MEMORY` and `BITMAGNET_SORT_THREADS` each time it merged
  or sorted. A bad one ended that command in the middle, and no other command noticed.
- **What the model leaves out:** which value the program takes in the end. `publish_pg` folds with two sizes of
  memory, and the tests of `duck.rs` have the arithmetic.

```sh
spock test docs/dev/rust-rewrite/spec/program_settings.spock     # needs no database
```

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

Go has no answer for a job that the worker leaves alone or splits. There the contract
says what must happen, and the test works it out from the request, before the worker runs:

- **Left to Go:** the job's row and every other table are as they were.
- **Split:** the job is processed, and there is one new job for each torrent. If the worker refuses
  some of them by themselves, there is one for these and one for the others. The new jobs have exactly
  the request's mode, flags and priority. One that was queued already is not queued twice. Then the
  worker runs the new jobs, and the result must be what Go commits for the torrents that are not
  refused.
- **Failed for good:** only where each torrent is refused by itself.

In these runs, no other producer updates the queue or changes a torrent during a poll.
A job for a split or for just the torrents that failed must be due when the worker returns.
If a child already waits, the worker leaves its scheduled time alone. A first retry of
the whole job must wait for the backoff. The model has no clock, so the test checks these
times in PostgreSQL.

The rows are read on a new connection, not taken from the worker's answer. A tenth of the jobs
get two torrents that can't be saved together, since chance makes almost none, and a few only delete,
beside a torrent that is gone. In some, a child is already waiting, or the first `COMMIT` fails.

The same run is also recorded [commit by commit](#checking-each-commit-of-the-worker) and must be a
run of the model `generated`, or of `generated_beside_go`. A job is left out only if a torrent of a
split job fares otherwise after its neighbours than alone, for which the model has no words. Its rows
are compared all the same. The test prints how many jobs were replayed, and how many were not. It
fails if any kind of ending is rarer than one job in a hundred.

After each job the test also asks the filter whether every torrent that is gone is blocked. The replay
does that too, but not for a job that is left out.

`job_parity/controls.rs` has one fixed job for each ending, and one for a deletion beside each kind
of neighbour. With `SPOCK_TRACE_DIR` set, those of the endings are recorded by name, and
`campaigns.py traces` gives them to the `spock` binary too. All others go to a folder that it does
not read. There are also workers that are wrong on purpose, and each must be rejected for what it
does:

| Worker | Rejected by |
| --- | --- |
| Loses a child of a split | The expected jobs, and the model: `active`, `rows` |
| Loses the flags of the new jobs | The expected jobs. The model has no flags |
| Settles the job before it adds the children | The model. The end is the same |
| Fails a job that it should leave to Go | The reply, the job's row, and the model |
| Gives every job back | The reply, and the model: `leave` had no reason |
| Deletes nothing and reports success, as Go does | The expected rows, and the model |

```sh
go test -tags integration -c -o /tmp/joboracle ./internal/processor/processortest
cd bitmagnet-rs
BITMAGNET_JOB_ORACLE=/tmp/joboracle \
  POSTGRES_DSN='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable' \
  cargo test -p bitmagnet-live-parity --test job_parity -- --ignored --nocapture
```

`EPHYRA_TESTS` sets the number of jobs and `EPHYRA_SEED` picks others. CI runs 1,500 of them in the
PostgreSQL job.

One difference is intended. If a job classifies no torrent, Go ignores its deletions, and the worker
does not. When Go has done that, `undo_go_skips_lone_deletes` runs Go again with one more torrent
that it classifies, and the worker must match that. The same goes for a child of a split, and for
what is left of a job without its refused torrents. Nothing else about such a job is excepted.

One more difference is left as it is: Go cuts a film's runtime to 16 bits, and the worker stores what TMDB
says, so they differ above 65,535 minutes.

Production runs an older Go release line (`go-queue-handoff-p0-342b86e0`). With `databasetest` and
`processortest` copied there, its oracle builds unchanged and commits the same as the worker, checked
by hand on 16,000 jobs. The exception is the word positions in `tsv` for a title that is already
stored: that line reads the title's attributes in no fixed order, which `509daebb` fixed here.

## Whole crawlers on a made-up DHT

The other checks of the crawler hold a part of it. `bitmagnet-dht-crawler-app/tests/whole_crawler`
starts Go's program and ours as they are released. Each crawls a DHT that is made up, saves into a
database of its own, and has to do the same with every torrent.

**Neither can reach anybody else.** Each of `crawler-network` and `crawler-silence` makes a network
namespace with PostgreSQL and only the loopback device in it. All addresses of a public range
belong to that namespace, so each node and peer has its own address. The crawlers need no switch
that allows private addresses. Before a crawler starts, the test looks for other devices, and tries to reach
public and private addresses. If one of them can be reached, or if the kernel doesn't count those
that can't, no crawler starts. At the end the kernel must have counted no more attempts without a
route. When all crawlers live to the end it must also have counted no datagrams to a port where
nobody listens. A crawler that ends early can still get a late reply. Without a node to begin with, both
programs would ask those of the real network, so a test can't leave that setting out.

A **world** says who is there and what they do, as plain data (`bitmagnet-crawler-network`). `network.rs`
plays it on real sockets and writes down each question. What no crawler may send, such as a hash that
nobody named, fails the run. The crate shares no code with the crawler, because a mistake in how one
reads or writes a message would otherwise be on both sides.

`both_crawlers_save_the_same_torrents` has a small world with one torrent of each sort: versions 1, 2
and both, with one file and with many, private, and with metadata in more than one part. Half of the
peers close, lie or refuse. Four torrents must not be saved: one that nobody gives, and three that
break the rules for names and sizes. What must be saved is worked out from the world, and written by hand as well. These must be the same,
read in a new session:

- every row of each torrent, with its counts. Of a time only whether there is one
- its one job, without the torrents that share it, because the two save in different batches

A torrent of both versions has two hashes, and both crawlers save it under the one that comes first.
So torrents are compared by their place in the world, not by their hash.

A run takes about four minutes, because both programs wait up to 20 and 60 seconds for a full batch,
and no setting changes that.

The network alone can be tried on any Linux machine, where a small client asks it and no crawler runs:

```sh
cargo test -p bitmagnet-crawler-network
cargo test -p bitmagnet-dht-crawler-app --test whole_crawler
```

### Worlds that Ephyra makes up

`generated.rs` has a campaign, `whole_crawler`. Each of its worlds is drawn from the seed, down to the
hashes, so the same seed gives the same network:

- nodes that never answer, answer late, with an error or with something else, that forget the peers
  they know of, have no counts, or leave on the way
- peers that refuse, close, say nothing, lie, or break off
- torrents that the database has already, has with old counts, or has blocked. Names that are no text,
  and more files than are saved
- a database whose commits take seconds, one that rolls the first save back, and one whose reply to it
  gets lost

What a crawler must do with each torrent follows from the world. Some of it is luck, such as which of
two nodes is asked first. Then only the rest is compared. The campaign fails for each kind of trouble
that one of the programs never met.

The checks of a pull request always use the same seed, so a failure there comes from the change. Each
week `new-seeds.yml` runs this campaign and the next one with a seed of its own, and shows it in the
summary. It doesn't ask for every kind of trouble. If it fails, the same worlds come again with
`gh workflow run new-seeds.yml -f seed=SEED`. Once the bug is fixed, write that seed's world into
`generated.rs` as a case of its own, so that every pull request runs it.

A rollback or a lost reply must hit a batch with torrents. The first trial runs also took a batch of
counts for one. So they prove nothing about these two kinds for our crawler.

**Each network has 70 nodes more than its world.** They answer in time and know of no torrent. Both crawlers ask a
node for hashes only if it has answered nothing for five seconds. By the same rule they ask for its neighbours, ten
nodes a second, those first that have answered nothing for the longest time. Among ten nodes, that question can
come first every time, and then nodes are not asked for hashes any more: in one run of Go, nine of ten for almost
15 minutes. With 80 nodes, their turn for that question comes only every seven or eight seconds, so there is time
for the other one. What the 70 are asked is not written down. With them, a world still notices a crawler that keeps its
places, see `planted/crawler-places.toml`.

Both crawlers leave a node alone for five minutes longer after an answer without a new hash, and what appears
then would be found late, or after the end of the test. So each answer has a hash that the node made up, and that
no peer has. It names up to 19 others, each time the next ones.

`crowded.rs` is a world with more silent peers than a crawler has places. The good ones appear after
those, so a crawler that doesn't get its places back saves none of them.

### Crawlers that are stopped and killed

A crawler says in its metrics how many torrents it has saved. In the campaign `crawler_lives` the test
reads that all the time, and then the rows in a new session. The database must never have fewer than
all lives together said, and each torrent must have its job. Saves take two seconds here, so one that
is counted before its commit is noticed. All lives of a crawler have the same database:

- It is asked to stop. Ours must save all that peers gave it. Go gives that up.
- It is killed while it has torrents that are not saved.
- It is killed during a save, before the server gets the commit, and after it.
- The database refuses connections for about a minute. Go gives up a batch, and the test wants to see that:
  it must be missing after Go's next save. Ours must lose nothing.
- It does so until ours has said for 70 seconds that it can't save, and has failed three times by then. It
  must still lose nothing.

A last life goes on until every torrent of the world is saved.

Every transaction is recorded with [the observer](#checking-each-commit-of-the-worker), over all lives.
Each must be a step of the model `whole_crawler` in `crawler_save.spock`: a whole batch, with a job
that names all of it. In the model one torrent stands for all those that the same commits wrote and
the same jobs name. So a torrent without a job, or with one that came later, is a torrent of its own,
and no step fits.

### A database that falls silent

The job `crawler-silence` runs each program with a database that accepts connections but stops
answering. In `silence.rs` that happens during triage, during a batch and just after the first
`COMMIT`. Rust also loses the answer to the pool's check when it returns that connection. Go
doesn't make this check. Two more cases drop packets during a batch or after the client's send
queues have emptied. Empty queues alone say nothing about replies still on their way.

Each silence lasts at least 450 seconds. When packets are dropped, the test waits up to 1,300
seconds in total to see a connection close. It restores traffic even if it saw none close.
During a batch there must be torrents at risk. After a `COMMIT` a new session must see saved
torrents before recovery. In the pool case the test must also see the connection close and
the pool count a closure.

Both programs must answer other nodes during the silence and save again by themselves afterwards.
Rust must save every valid torrent that peers had already given it. It may retry a commit whose
reply never arrived. After recovery the test checks Rust's totals. If fewer torrents count as
saved than the database had, a batch must count as unknown in the lost reply case. The database
must have at least as many torrents as Rust counts as saved. Go can give up a batch after three
tries. The test reads no metrics from Go because it asks its database for them.

`lost_client.rs` asks PostgreSQL alone how long it keeps the locks of a client that it can't reach any more. Which
of its settings ends that depends on what it was doing.

### What this doesn't show

- Anything about the real network: who is there, what they send, and how many of them answer.
- Load, and how fast a crawler is. The worlds are small.
- How often a crawler asks one node the same. `questions.rs` checks that, but it is switched off: it
  needs a change that comes later.
- How long a crawler takes. In a network of a few nodes, both can take minutes until they ask a node for
  hashes again: only a node that hasn't answered for five seconds is asked, and an answer about its
  neighbours counts too. The campaign waits for that, and prints who was late and what it asked
  in that time.

## Reading the standby counter

Rollout step 5 ends when `bitmagnet_queue_jobs_claimed_total{mode="standby"}` shows that Go is no
longer needed. The model has two limits to keep in mind:

- **It restarts at zero with the process.** Look at its increase over the 7 days, not at its value.
- **A standby claim doesn't show that the worker skipped the job.** Go also takes a backlog that the
  worker hasn't reached.

## Proofs about the Rust code itself

[Kani](https://github.com/model-checking/kani) 0.69.0 compiles the real Rust code and decides, for all inputs at
once, whether an assertion can fail, a panic can be reached, an addition can overflow or an access can go out of
range. The harnesses are in `proofs.rs` beside the code, and only Kani compiles them.

```sh
cargo install --locked kani-verifier@0.69.0 && cargo kani setup
docs/dev/rust-rewrite/spec/campaigns.py harnesses                                # all, compared with campaigns.txt
docs/dev/rust-rewrite/spec/kani_controls.py                                      # planted bugs, one at a time
cd bitmagnet-rs && cargo kani -p bitmagnet-bloom --exact --harness proofs::NAME  # one
```

The line of a harness in `campaigns.txt` ends with the number of its covers and with what it takes on trust, as in
`held for get_cell`: a function of the code, and what stands for it. A cover is a situation that the proof has to
reach. Without one, an assumption that nothing satisfies would make every assertion hold. So these fail the job,
whatever the list says: a harness without a cover, a cover that is not reached, an assertion of a harness that is not
reached, and a run without one of Kani's checks. The list has names and not statements, so a proof can get weaker under
its old name. For that there are the planted bugs: `kani_controls.py` changes the code in one place at a time, and
names for each the proof and the check in it that has to fail. A proof that runs out of time or memory has not refused
anything. CI runs them again if a proof or the code that it is about changes. It divides the modules with harnesses among
several jobs, and a module that none of them names fails them. The planted bugs are divided too, and
`campaigns_test.py` checks that the jobs plant each one once. Each bug gets a copy of the workspace for itself, so a
machine can try four at a time.

### The filter of the blocked torrents

`bitmagnet-bloom`, for every content of the cells and every geometry that the constructor accepts, so also for the
two filters of production with 10 and 100 million cells:

- A cell is made of its own bits, in the order that Go uses. Writing one changes no other bit.
- An index is always the index of a cell.
- The constructor accepts a geometry if and only if it keeps the documented limits, and then all cells fit.
- A decrement takes one from each cell of its run and nothing from the others, and stops at zero.
- `add` fills the cells of its entry and decrements one run. `test_and_add` leaves the same, and answers what `test`
  says before. `test` finds an entry if and only if none of its cells is zero.
- Right after `add`, `test` finds the entry, wherever the decrement starts. With two bits a cell, as in production, it
  still does after two more entries.
- A stream of a wrong length is an error, and nothing of it is read. One of the right length is accepted if and only if
  its header is right.
- A filter is written byte by byte as Go writes it. With the line above: what was written is read back unchanged.

**Not true: once added, always found.** The filter forgets on purpose: other entries age it. After three more an entry
can be gone, if each decrement hits one of its cells. The proof reaches that case, and the test
`the_production_filter_can_forget_an_entry_after_three_more` runs it with ten million cells. How likely it is, is not a
question for Kani.

What this rests on:

- The proofs about single cells are about the code as it is. Those about a run replace `get_cell` and `set_cell` by a
  few cells that hold what was written to them last. Those about an entry replace the decrement of a run too, by what
  its own proof says. Each stand-in refuses the calls that the proof about the real function leaves out.
- An entry stands for any five cells. That leaves out no entry, since its cells depend only on its bytes and the
  geometry. That its hash is the one of Go is for the recorded cases.
- What is about whole entries and about the bytes of a stream is for five hash functions, as in production.
- The loop of a decrement has an invariant and no bound. That it ends is plain: it is a `for` over a range.
- They are about a filter in one piece. The worker reads and writes only the pages of the shared filter that it needs
  (`partial.rs`), with the same functions. That each byte is then looked for in the right page is not proven. Generated
  cases compare it, byte by byte, with the filter in one piece.

### Compact addresses, nodes and IDs

`compact.rs` in `bitmagnet-dht`, for every value, and for strings of any length:

- An address and a node are written byte by byte as BEP 5 and BEP 32 say, and read back unchanged.
- Only strings of 6 or 18 bytes are addresses, only those of 26 or 38 are nodes, and only those of 20 are IDs. Any
  other is an error with its length.
- An ID is written as 40 lowercase hexadecimal digits, and read back unchanged. No other text is an ID. The proofs are
  about the digits as an array. That `to_hex` makes a `String` of them is left to the tests.
- In a list of up to 65,535 bytes, which is more than a datagram can carry, entry `n` is what stands `n` widths from its
  start, and only whole entries make a list.
- As a whole, lists of up to 8 nodes or IDs are read and written entry by entry. The most that an answer of this node has
  is 40 nodes with IPv4, or 20 IDs. Those are read as a whole too, and the 20 IDs are also written so. A node of the
  other family is an error, proven for lists of three.
- For every other length, up to what fits in a datagram, one step is proven. The next entry is read from its place, and
  put behind the others. An ID, a node of IPv4 and the address of a node of IPv6 are written behind whatever is there.
  Nothing before that changes, and no step needs more room than was taken at the start.
- By hand is that many right steps make a right list: the loops do nothing but take the next one until no entry is left.
  So is that a node of IPv6 in a longer list is its ID and then its address.

`scrape.rs`, for every content: only 256 bytes are a scrape filter, and an index sets the bit that BEP 33 names and no
other. Which indexes an address has comes from SHA-1, and is compared with Go for recorded cases.

`inbound.rs`, the decoder of the messages from strangers, in its smallest parts:

- A container starts with its letter, down to the eighth level and not deeper. It ends at its `e` and nowhere else. This
  holds at every place of every datagram that is let in, so for up to 65,507 bytes.
- A string is exactly what follows its length, or an error if less than that is left. For lengths of up to 5 digits this
  holds at every place of every datagram. Longer ones, of up to 21 digits, are proven at the start of 26 bytes. A leading
  zero is an error, except in the raw values of BEP 44, where Go's library allows it as well.
- A number is read if BEP 3 writes it that way (`0`, `-1`, but not `01` or `-0`). For texts of up to 21 bytes it is what
  the standard library reads between the `i` and the `e`. That library is taken on trust for this, both for its parser
  and for ASCII being UTF-8. With its real parser, numbers of up to 5 digits come out as they are written.
- An ID is a string of 20 bytes.
- No string and no number makes the decoder panic, and it reads nothing beyond the message for one, however long the
  message is and whatever is in it. The same goes for a yes or no, an ID, and any of these in lists with only that.
- One loop reads the entries of every container. After each entry less of the message is left, and the place never leaves
  the message: that is proven for every message. So the loop ends, since a length can't fall for ever. As a whole it is
  proven for up to 6 bytes.
- A value that nobody asked for is skipped without leaving the input: that ends inside it and behind the place where it
  began, or is an error. This holds for up to 12 bytes, at every place in them and at every depth. Each function has a
  proof of its own, with stand-ins for those that it calls. A stand-in may do anything that the proof of the real one
  allows. How many values there are is not part of this.

Of the messages themselves, this much is proven, with any content in strings of fixed lengths:

- From a list of up to three `values`, each address comes out, in order. An entry that is no address costs no other one.
- An `ip` without a port costs nothing: the message comes out as if it had none.
- `ping`, `find_node`, `get_peers`, `sample_infohashes` and `announce_peer` bring exactly what was in them: `t`, who asks,
  the target or the hash, and the token. An announcement is proven only for the port 6881. With any digits in the port,
  Kani doesn't know where the number ends, nor where anything behind it is, and needs more than 4 GB.
- Answers bring exactly what was in them: only the ID, one or two nodes, two nodes with IPv6, a token and an address of
  either family, two samples with the interval 300 and the number 1234, both scrape filters, or the error 203 with its
  text.

Messages with other keys or in another order are not proven yet.

### Arithmetic of a rate limit

The Kani harnesses for `bitmagnet-dht/src/rate_limit/rate.rs` check a single bucket.
A token moves its full time forward by one interval from the later of the previous full
time and the current time. Subtract the time to refill a whole burst, saturating at zero,
and take the later of this result and the current time. This gives the earliest eligible
time. All quantities are integer nanoseconds. The three DHT defaults are checked at
their actual rates, including an entire burst after a pause.

The general steps allow any positive interval up to one second. A stub stands for the
time to fill a burst, choosing a fixed value from one interval to a minute for a proof.
The elapsed times and initial full times range up to 2^62 ns (about 146 years). This
leaves room for intermediate sums in `u64`. A reservation can be returned only while
it is the latest. An older cancellation leaves a later turn unchanged. The burst bound
extends by induction while the input times, initial full time and cumulative charge
stay in range. One step can leave that range. The retention proof assumes a bound on
the wait. Given the global token budget and the retention window, the harness checks
the arithmetic at a possible first excess over 1,019 inbound entries. It considers
counts up to 10,000. Each admission adds at most one entry.

The map, mutex, monotonic clock, conversion to Tokio deadlines and waiting futures are
outside these proofs. The tests and [paused-clock driver](#how-often-the-dht-programs-answer-and-ask-an-address)
check observable decisions. The driver cancels only the newest waiting query. Tests also
exercise giving up an older place, cancellation at the exact turn, and the shared counts.
A deadline limits the assigned turn. Timer resolution and task scheduling can delay a
caller after that time. The bound concerns admission, without timing the network.

### The start and the stop of the crawler

`course.rs` in `bitmagnet-dht-crawler`, for every history of what can happen, in any order and of any length:

- It is ready if and only if all seven parts have started and nothing has ended it. It goes only forward: once it ends,
  it is never ready again, and once it has ended, it stays so.
- The first thing that ends it, from outside or inside, begins the stop. That starts the clock, ends the search and tells
  the maintenance to end, once. Whatever comes later changes neither the reason nor the clock.
- The first queue is closed exactly when the maintenance has ended, and the network is told to end exactly when all parts
  have.
- The stages are told to drop what they have only if the time is up, or if one of them has ended too early or badly. The
  maintenance is dropped only if the time is up.
- Whatever still runs has been told all that it needs to end. It is over exactly when everything has ended.
- The end is clean if and only if somebody outside asked for it and everything has ended well. A failure is not forgotten,
  whatever ends well after it.

A proof begins with any state that keeps an invariant. Two more say that the machine begins in such a state, and that
each step leads to one. So nothing here has a bound.

What this rests on: the supervisor says what has happened, and does what it is told. That is one loop in
`pipeline_supervisor.rs`, and the driver of `crawler_stages.spock` and the tests there are about it. Time is not in the
proofs. That a part ends once it was told to is a promise of its own, see `crawler-stop` in `assurance.md`.

### What the end of the maintenance says

`ends.rs` in `bitmagnet-dht` decides whether the crawler's maintenance came to a good end. For its nine tasks, in any
order, whatever becomes of each, and with a stop from outside or none:

- The end is good if and only if the stop came from outside, no task had ended before the others were told, and none
  failed.
- It names exactly those that had ended by themselves, and the one that stopped the others.
- If a task panicked, there is no end that anybody could take for a good one.

The supervisor says what it sees, and in that order. That it sees each end once and waits for all of them comes from
tokio. That it passes on a panic, and that it looks who has ended before it tells the others, is for
[its model and driver](#the-end-of-the-crawlers-maintenance).

### The hash of a torrent's metadata

`verified.rs` in `bitmagnet-metainfo`, for metadata of any length and any hash: it is taken if and only if its SHA-1 is
the hash that was asked for, or the first 20 bytes of its SHA-256 are. The digests are about all of it, and what
comes out are the same bytes with their own digests. Only this comparison makes a `VerifiedInfo`, a `CheckedInfo` needs
one, and nothing else makes a `ParsedInfo`.

`CheckedInfo` in `lib.rs` is the only door to both. It compares with the hash that its caller asks for, and says that
the hash is wrong before anybody reads the rest. Then it says how much memory the info takes, and decodes it when it is
told to. A second proof is about that: what is decoded is all that was compared. In both, a stand-in takes the place of
what reads the bytes.

In place of the two digests stand any 20 and any 32 bytes. That `sha1` and `sha2` compute what they say is for the
recorded cases, and that nobody finds other metadata with the same digest is an assumption.

### The wait before a job runs again

`backoff.rs` in `bitmagnet-queue`, for every number of retries and every draw: the wait is `retries^4 + 16` seconds and
the random part, up to the longest wait of 9,223,372,036 seconds. Nothing overflows. From 310 retries on this differs
from Go on purpose: there Go's nanoseconds overflow, and after 310 retries the wait is negative. No job gets there
today, because every producer allows two retries.

`backoff.rs` in `bitmagnet-common`, for every interval, every number of failures and every longest wait: the first
failure waits the first wait, each further one twice as long, and none more than the longest. Nothing overflows. A loop
never runs without a pause, and after a failure it waits for at most five minutes. That a loop counts its failures and
sleeps that long is not part of this.

`failed_receive.rs` in `bitmagnet-dht`, for every number of failures in a row: the loop that takes every datagram waits
100 milliseconds after the first, then twice as long each time, and ends after the fifth. That is one and a half seconds
after the first, if a receive itself takes no time.

`step.rs` in `dht_concurrent_supervisor` decides what that loop does about each thing that happens to it. For everything
that can happen, whatever has happened before:

- A datagram never ends the loop, and neither does a reply that could not be sent. Only a stop, a bug in this program
  and a socket that is gone do. The loop gives the cause back unchanged.
- The socket is gone exactly if the last five receives have failed. A reply between them changes nothing, and a datagram
  starts the count again. That is proven for each history of 11 events, and the step alone for any count.
- A query is answered if there is a place for it and it is admitted. The answer keeps the place until its end. Any other
  query gives the place back once, and nobody asks whether a query without a place is admitted.

Outside of these proofs are the tasks and the sockets: that the loop hears of everything that happens, that a task ends
its answer, and that all tasks have ended when the loop has. The model `dht_loop.spock` and its driver cover that.

### What follows from a batch of the cleanup

`cleanup/sweep.rs` in `bitmagnet-queue` decides what the cleanup of finished jobs does after each batch. For every state
of a sweep, every answer of the database and every kind of failure:

- A sweep got through if and only if its last batch was committed and was not a full one. An error never counts as that,
  and neither does a commit without an answer.
- The next batch follows at once only after a full one that has deleted something. After anything else there are ten
  minutes, so the cleanup never spins.
- The most overdue job that is shown is that of all batches of this sweep, and of no earlier one.
- An answer that contradicts itself is an error: fewer than no jobs, or a full batch without a job.
- A batch is over at half of the time that a stop leaves, if that is two seconds or more.

In `cleanup.rs`, for each kind of error: a failure is called unknown if and only if the batch can have been committed. It
is called timed out only if its time was up.

Which jobs are deleted is decided in SQL, so [the drivers](#cleaning-up-finished-jobs) show that and no proof. That the
loop waits as long as this says, and that a batch without a commit has deleted nothing, is outside too.

### Which jobs a worker claims

`admission.rs` in `bitmagnet-queue`, for all settings of a `process_torrent` worker and every priority:

- The only consumer has no bound, also if one is set. Nobody else would do the jobs above it.
- Beside Go, a job is left out for its priority exactly if that is above the bound that is set.
- A worker claims every payload only as the only consumer, and one that needs TMDB or the search only if its classifier
  can ask them.

Which payloads a statement takes is SQL, which the tests on PostgreSQL compare with what the worker accepts. A job that
waits for a retry is claimed only when no new one is due. So nothing here says that it gets its turn while new ones keep
coming.

### What becomes of a claimed job

`settlement.rs` in `bitmagnet-queue`, for every row that a claim can read, every answer of a handler and every draw:

- A job runs, unless its deadline has passed, or a count in its row is negative or can't be counted up. Those fail
  without a run, and their count stays.
- A job that is done is processed, one that can never succeed fails, and one that is given back keeps its row. One that
  failed is tried again if it has tries left, and waits as `backoff.rs` says. Each count that is written fits into its
  column.
- Each new try leaves one less. So a job that always fails comes to its end.

That `claim.rs` reads the right row, and writes what comes out, is not part of this. The drivers of `both_workers.spock`
and `expired_jobs.spock` check that, and so do the tests on PostgreSQL. Nor is it proven that the commit arrives, or that
a handler ends: a job whose worker dies keeps its row, and no try is counted.

### How the time of a stop is shared out

`stop.rs` in `bitmagnet-program`, for every limit, to the nanosecond:

- The parts of a stop add up to exactly its limit, or to a day if that is less. Nothing overflows.
- The work has three quarters of it, or all but five seconds if that is more. A program that gives its work a time of
  its own gets all of that, up to a day, and five seconds for the rest.
- The grace period that the log asks for is the smallest number of whole seconds that is enough. There is none exactly
  if the 30 seconds of Kubernetes are.
- A second signal can only shorten the time to finish.
- `StopLimit::for_requests_within` leaves each request its time and a second to send the answer, for every limit up to a
  second less than a day. With a longer one the program refuses to start.

That the frame keeps to these times is for [its model and driver](#how-a-program-starts-runs-and-ends).

### What a program does after what

`order.rs` in `bitmagnet-program`, for every way in which the work, the HTTP server and a closer can end:

- What was registered last is closed first, and each one once. A panic of one keeps none of the others from closing. If
  the time is over, the rest stays as it is.
- Nothing is closed while the work, a part beside it or a handler may still use it.
- A program whose start fails closes what it had registered until then.
- A program is clean if and only if a signal stopped it, its work ended well or never began, nothing of it was left, no
  request was lost, all closers ended well and the metrics server too. This one is proven for up to four closers, the
  others for any number.
- Nothing that ends later hides how the work or the server ended.

Each step can be answered once, and only its answer leads to the next. So a frame that leaves one out does not compile.
What the frame answers, for example that a closer has panicked, is for its model and driver.

### What is trusted

Kani with its models of the standard library, CBMC with its SAT solver, and the compiler. Kani translates what its own
version of rustc makes of the code, not the program that is deployed, and it has no optimizer. It says nothing about
time or memory.

## What the models leave out

- `spock check` checks the design, not the code. The recorded runs check the Rust worker, but only
  on the cases those tests set up. In `queue_standby.spock` the worker beside Go is a stand-in that
  takes the same row locks.
- `both_workers.spock` has three jobs of one torrent each, and `same_torrent.spock` one torrent, whose
  jobs all succeed. Their driven runs interleave whole steps: a claim, the work and a settle. TMDB knows no title there, and "down"
  is an error that the driver returns. In the model, a worker that hangs keeps its job locked. Its
  10-minute job timeout, which the model leaves out, ends that.
- `expired_jobs.spock` has two jobs, and a poll is one step. A deadline passes only while no worker has
  the job. If it passes during the work, the job ends as it would have without one: neither worker looks
  again. Whether a job counts as expired at the very instant of its deadline is not tested.
- `refused_settles.spock` has two jobs that can't be settled and one that can, and one worker. It counts all time
  in polls. The driver takes single polls, so that the loop doesn't pause in between is only tested, in
  `worker_pg::refused_settles`. So is a server that is in trouble itself.
- `lost_claims.spock` has three jobs and two workers, and counts a pause in claims of others. A note that is
  on its way when a stop comes arrives before it is taken back. In reality it can arrive afterwards, and
  then its job pauses once for nothing. The driver has two real workers, and moves `run_after` instead of
  the clock. It does no other step while a worker waits for its note, and it has no worker in Go.
- `batch_queue.spock` has two batches over the same four pages, one batch worker, and at most two page
  jobs that run at once. Its driven runs kill the worker between its insert and its settle, not in the
  middle of a statement.
- `ensure_job.spock` has two torrents and no time. A job that waits for its next try counts as one that
  waits, however long that takes. When a job puts torrents back, that and its end are one step, with
  the look in it. The limits of 100 copies and 1,000 rounds are not in the model, but in the cases of
  `tests/ensure_job`.
- `job_splits.spock` lets each transaction run once, from any set of jobs that wait at the start, with up to
  two copies of each. The look is one step with the insert before it. In the driven runs, what a worker
  does with its job takes no time: they are about the statements from its claim to its commit.
- `job_due_now.spock` has one torrent, one crawler, two users and one failure. A look is one step. Due
  is yes or no, so priorities and the order of the claims are not in it, but in a case of
  `tests/ensure_job/due_now.rs`.
- `queue_worker.spock` has two jobs, two stops, one kill, two errors and one claim that hangs. A pause
  is a step without a length, and the driver measures the real one. The driven programs run one at a
  time. The health check is not in it, and the programs are not
  process 1 of a container, where a signal that nothing handles is ignored. When a program ends while
  a query of it waits for a lock, the driver ends that query. PostgreSQL alone notices it only when
  the query ends, and the job stays locked until then.
- Only `queue_standby.spock` and `both_workers.spock` have time, in whole ticks. Whether 15 minutes is the right lag is not
  modelled.
- In `both_workers.spock` a move is one step, and Go moves only between its jobs. The guards are the
  model's: no run asks the real installs to refuse a move.
- `queue_ownership.spock` treats each switch as one step. In `sole_settlement.spock` only a torrent to
  delete can change, and only before the persist, which never fails. There is one worker and no Go
  beside it.
- `stale_results.spock` has two torrents, two workers, and at most three jobs from outside, one write
  by something else, one new source, one failure of TMDB, one timeout, one split and one crash, not
  all of them in one model. Two models have two failures, and only the steps around a crash. It has no
  pause before a new job, no priorities and no flags, and each commit is one step. `worker_pg/stale.rs`
  has the pause, the priority and the flags. The driver splits a job only for a value that PostgreSQL
  refuses. For the loader, which can refuse any job as a whole, there are tests in `worker_pg.rs`.
  The end of a job is one step, with the new jobs before it. `job_splits.spock` has the statements one
  by one, so the two belong together.
- `delete_jobs.spock` has three torrents and one job at a time. A write is one step, so it can't see
  what another writer commits while it runs. `worker_pg` has a test for that:
  `a_torrent_that_someone_is_writing_is_not_deleted`. The model has no rule for a torrent that comes
  back after its hash is in the filter: the crawler goes on passing it over, until the filter happens
  to forget the hash. No model has that.
- `WorkerLoop.tla` has at most four jobs, a list of one, one retry and one outage. A `COMMIT` that is
  dropped has its result at once, not later. No driven run has an outage. It assumes that the cool-off
  outlasts a poll, and it has no second consumer. The driven runs use an exclusion that never
  expires, stop the worker with a signal's future rather than a signal, and do not kill it.
- `lost_replies.spock` has one worker, and one job that a producer queued. Its connections break at a
  commit, and the server notices at once. If the network fails without closing them, PostgreSQL keeps
  the locks until it notices, which isn't tested. No torrent changes while a job runs, so the
  comparison before a write never finds a difference here. `delete_jobs.spock` has that.
- `import_saves.spock` has two importers with two lines each, or one with five, groups of two, and one lost
  reply. The tests on the real importer go up to six lines each and four lost replies, and that far only
  their random runs have looked. A worker does all jobs at once, while no transaction is open.
- `import_stream.spock` has two sources with two torrents each and groups of two, and one fault, which
  strikes after the sources are written. It leaves out a commit whose answer is lost
  ([#52](https://github.com/dashed/bitmagnet/issues/52)): such a group is reported as failed and may be
  saved. `ImportClose.tla` has one caller, four items, groups of two and calls of up to three items.
  Both assume that a transaction ends.
- `index_follow.spock` has three torrents with three changes and one failure, or one torrent with five
  changes and two failures, on a clock of six ticks. PostgreSQL can change between two pages
  of a window, as in the code. The power cut has two torrents, three changes and two failures. It keeps
  or loses the whole last commit, and may set the watermark back to any earlier one. `IndexFollow.tla`
  has three windows of up to two pages, or one window of four. A power cut there leaves up to two
  files that are not listed, and takes back nothing: that is for the Spock model. It assumes that a
  merge ends.
- `path_pages.spock` has four torrents with one text, up to six changes and one client. No torrent comes, goes
  or gets another text between two pages. The driven indexes are in memory and are written by the driver. That
  the real follower and the backfill give it the time of the creation is a test in `follow_pg/cases.rs`.
- `crawler_save.spock` has two torrents, and up to three batches with one fault or two with three. The
  tests on the real crawler go up to four batches with six faults, so that every step is common, and that
  far only their random runs have looked. A worker reads the torrents once, at the claim. A batch has at
  most two torrents, so it is halved once. Larger ones are in the generated runs. Where 100 torrents stand
  for one, the only error is a lock.
- `torrent_two_names.spock` has two torrents, or one if the filter is wrong. All that waits is saved in
  one batch, and a torrent that is asked for always comes. It leaves out two crawlers at once: then both
  can save the same torrent, each under another hash. The Go driver's list of blocked hashes is
  smaller than the crawler's own, which takes 25 MB.
- `blocked_while_saving.spock` has one hash, two crawlers, two deletions and two faults. Each crawler has
  another torrent in its batch, which nobody deletes. A deletion of several hashes can begin anew once for
  each of them, which only a fixed case tries, with four. The scrape is only in the model. The filter
  forgets nothing there, and it only is wrong about a hash in one model.
- `torznab_feed.spock` has one client, four torrents with two dates, pages of two and two changes, or
  five torrents and three changes without trouble. A client that begins again is not promised
  anything about its last time. Orders other than by date are left out.
- `torznab_newest.spock` has four torrents with two dates and two ranks, of which two or three count.
  A torrent that changes ends the search, as nobody promises anything across a change.
- `crawler_stages.spock` has three hashes and room for one or two of everything, or up to 24 hashes in
  the driven runs, or eight in the generated histories. A hash comes only once, a batch is refused or
  saved as a whole, and no stage panics. At most two torrents are halved. The nine tasks of the maintenance are one object there, and
  so are the routing table and the blocking filter, which never fail.
- `dht_limits.spock` has two addresses, and a share is for one address.
- `dht_busy_address.spock` has seven places and two busy addresses, and each request takes one tick. The limit is
  for each address.
- `stage_ledger.spock` has integers without a largest value, and the code has 64 bits. It assumes fewer
  than 2^64 hashes and results, and that a batch goes back to the ledger that it came from. The driven
  runs have two batches and 60 steps.
- The whole-job comparison runs one job at a time, on the default workflow, and its TMDB answers are
  made up. It generates no job of more than three torrents, and only short file lists.
