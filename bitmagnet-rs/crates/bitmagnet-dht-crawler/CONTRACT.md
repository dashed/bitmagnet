# DHT crawler policy parity contract

This crate owns database- and policy-dependent crawler behavior above the
protocol, runtime, scheduler, route, and maintenance primitives in
`bitmagnet-dht`. Go remains the production implementation and source of truth.
The bounded current checkpoint contains owned Rust info-hash-triage,
get-peers, scrape, request-metainfo, and scraped-source-persistence workers;
strict differential consumers for all five stages; concrete PostgreSQL triage
and torrent full-v2 lookup adapters; one concrete PostgreSQL scraped-source
writer; one concrete atomic six-collection PostgreSQL torrent writer; and a
thin adapter for the filter of blocked torrents, plus one offline concrete
triage composition test and taskless typed metainfo-request, scraped-source,
and torrent-persistence handoffs, a pure torrent-persistence planner, and an
owned torrent-persistence worker behind injected lookup and atomic-writer
boundaries.
The get-peers worker publishes successful nonempty peer vectors through the
metainfo-request handoff. The scrape worker publishes successful raw BEP-33
Bloom filters through the scraped-source handoff. The request-metainfo worker
publishes allowed verified metainfo through the torrent-persistence handoff.
`DhtCrawlerPipelineSupervisor::start` now revalidates one mutable application
projection, reads and asserts its exact already-applied Goose head, generates
one process-stable peer-wire identity, binds the DHT runtime, and constructs the
maintenance supervisor plus all six downstream workers around a caller-owned
PostgreSQL pool. That graph includes the bounded peer-wire requester, one shared
`PgBlockedTorrents`, and the concrete lookup and writer adapters. Construction
starts only the already-owned DHT runtime task; downstream workers remain
taskless until `run` owns them.

The exact Goose assertion is read-only and happens before peer entropy or UDP
bind. It neither creates the version table nor applies or rolls back a
migration. A returned error after UDP bind contains the bound address and the
awaited runtime-shutdown result. Cancelling the start future during that cleanup
instead falls back to the runtime's aborting `Drop` behavior and carries no
joined-cleanup proof. The source-only `bitmagnet-dht-crawler` executable invokes
this constructor behind an overall startup deadline; deadline cancellation
therefore also carries no joined-cleanup proof. The adapters and full graph have
only the bounded migration-backed admission and transaction evidence described
below: the gate does not poll the full worker graph or establish production
readiness.

How the executable starts, hears signals and ends in time is the frame of every
program, `bitmagnet-program`, which has a model and a driver of its own. The
executable brings its start and its work to it. A signal during the start ends the
program, and a crawler that gets one before its first poll starts no worker. The
pool is closed after the work and the HTTP server are over. If the crawler had to be
dropped, or did not end in order, the program fails. The compatible DSN boundary
rejects unknown query keys
before SQLx parsing can log their values and redacts all remaining parse
failures.

The crate boundary is intentional. `bitmagnet-dht` owns the typed
`DhtInfoHashTriageRequest`, its bounded input route, and the bounded get-peers
and scrape output routes. `bitmagnet-model` supplies the shared `FilesStatus`
domain enum. `bitmagnet-metainfo` owns verified v1/v2 info-dictionary parsing,
the parsed metainfo domain and normalized file projection. `bitmagnet-metadata-rules`
owns which metadata is taken, and which peer is asked next.
This crate owns the higher-level batching and
routing decision, the owned get-peers, scrape, request-metainfo, and
scraped-source-persistence stages, their taskless downstream handoffs, the
blocking-policy and database-projection seams, and the concrete SQLx lookup,
scraped-source writer, atomic torrent writer, and blocked-torrents
adapters. It does not make the protocol or metainfo crate depend on PostgreSQL,
the filter of blocked torrents, crawler application state, or deployment
configuration.

The implementation checkpoint is
`102f290e9d50d779c4b5ad05adf0f02f7d825d45`. The strict-consumer checkpoint is
`3099790291597d4aed4888601d5b184f173f9bdf`. The PostgreSQL lookup checkpoint is
`18cc4ac47cb4b6186494dde2c244884d105ab749`. The offline concrete
composition checkpoint is `846c4c0f813da949db02a34ce20a78d73eb72a3b`.
The Go get-peers oracle checkpoint is
`19f568e01c637a8ae1b94f38e3db2c9f95734d8c`, and the request-metainfo route
checkpoint is `73a4d867b41f4a4e7933d527c633b044736300c6`. The owned get-peers
worker checkpoint is `b52c174eec3a58cc02d09a18435abf5e3f31f64b`, and its strict
Rust-consumer checkpoint is `7c49c4be0a5d8465d234b4c63d2ac5bf190572ca`.
The scraped-source route checkpoint is
`a76591e92430ceb65fc7eb62af4ffbbaa791dad7`. The frozen Go scrape-oracle
checkpoint is `c6b365ab0a62000351baf76ec78cfca38506b5ee`, and its fixture SHA-256
is `6f0cb31dc46acb3b47d50c0d751e1a29bf9bc4d07435c9547a021c7f10d99029`.
The owned scrape-worker checkpoint is
`c9921be38a9d68a9812d4647bf1c33b74812ad5f`, and its strict Rust-consumer
checkpoint is `6f45f7b6eeb29b0c3d41c327246d9a27df0f5ac5`.
The frozen Go request-metainfo oracle checkpoint is
`2f1f7c7292b749b8ef8af3aae6bf1214d2d26651`, and its fixture SHA-256 is
`89e490e0939cd6750be735590cd47a2eb796ba031677e3f873845a942f8a3edf`.
The executable Go peer-wire requester oracle checkpoint is
`7fa9c4ad6da0aa2188b185a0f02c2501b73facee`, and
`testdata/parity/dht/metainfo_requester.jsonl` has SHA-256
`759df1c66a6501a09f8e3bda9879ecbe7c2a88cfa9d7e2d077bc263d640a51ff`.
The frozen Go source-persistence oracle checkpoint is
`445385c62be25e221dfb8b8f3efe9a25abd0b364`, and its fixture SHA-256 is
`ca4b89cfa7737c5875b3ed41f6eb9c694be1e31ad859e8330255e9158362d9db`.
Its recorded contract checkpoint is
`ad4b62c4d699fb6cd601f69fe289d00c2574f2da`. The owned source-persistence
worker checkpoint is `600e8e7e4eeff4c8427130c8bd1f1566834ad883`, and its strict
Rust-consumer checkpoint is `4773e57aa8c0e7ea451dd932b7937aca3ee40cb6`.
The initial honest outcome-contract clarification is
`e711650c3af1d75ae08cda0c33f1419e2bcd8821`, the typed rejection-versus-unknown
outcome checkpoint is `12ce96b3802cd0baf883c5e0a7aacbce4d547681`, and the PostgreSQL
source-writer checkpoint is `f5a00d2f0bc1d19ce3cb852f498e519c8558da19`.
The transaction-neutral PostgreSQL queue-value preparation consumed by the
atomic torrent writer is checkpoint `3e91974b`.
The Rust metainfo parser, normalized-file projection, and default banning
policy checkpoints are respectively
`96b0fcafd846ac6458e01407d50de7487eea2bff`,
`2409898e398107a2372bab62feae80ce6d200877`, and
`73d72c9c0bcb001b7aacfbdc7b5c9ea6fc51ae40`. The torrent-persistence route
checkpoint is `53d020c5c338c28f2a573e2bcad7e99cb902bf3a`, the owned
request-metainfo worker checkpoint is
`918fa935274fa72ad2207f586f34f6858187152d`, and its strict Rust-consumer
checkpoint is `d73de2fca1a39aca0d61fc7685b0aa41c6b3a041`.
Together they publish the API and evidence below.

## Public Rust boundary

`DhtInfoHashTriageWorker::new` consumes the unique
`DhtInfoHashTriageReceiver`, consumes cloneable `DhtGetPeersInput` and
`DhtScrapeInput` capabilities, and accepts shared
`Arc<dyn DhtInfoHashBlockFilter>` and
`Arc<dyn DhtTorrentTriageLookup>` collaborators. It returns the owned worker
and a cloneable, sender-free `DhtInfoHashTriageStatsHandle`. The production
constructor uses `SystemDhtInfoHashTriageClock` and the default policy.

`DhtInfoHashTriageWorker::with_config` additionally accepts an injected
`Arc<dyn DhtInfoHashTriageClock>` and `DhtInfoHashTriageConfig`. The public
configuration fixes these defaults:

- `DHT_INFO_HASH_TRIAGE_BATCH_LIMIT = 1_000`;
- `DHT_INFO_HASH_TRIAGE_BATCH_INTERVAL = 20s`;
- `DHT_INFO_HASH_TRIAGE_SAVE_FILES_THRESHOLD = 100`; and
- `DHT_INFO_HASH_TRIAGE_RESCRAPE_THRESHOLD = 30 days`.

The batch limit is a `NonZeroUsize`; the other values can be overridden by an
explicit Rust composition. Custom values are a Rust capability, not evidence
that arbitrary configurations reproduce Go production.

`DhtInfoHashBlockFilter::filter` receives the first-occurrence-ordered unique
input hashes and returns eligible hashes. It may preserve collaborator-defined
order and duplicate behavior, but every returned hash must occur in the input.
Any foreign returned hash is a contract violation and fails the whole batch
closed before lookup or routing.

`DhtTorrentTriageLookup::lookup` receives the complete filtered vector, so
filter-produced duplicates remain visible to the lookup. It returns
`DhtTorrentTriageRow` values containing the info hash, `FilesStatus`, optional
file count, optional DHT seeder and leecher counts, and an optional DHT update
timestamp in Unix microseconds. Duplicate rows are accepted and the final row
for a hash wins.

**An error of either says which of two things it is** (`DhtLookupError`):

- `NoAnswer`: the database is silent, out of reach, too slow, lacks a right, or its
  filter is damaged. That says nothing about the question. The worker asks the same
  again (`questions.rs`), after a pause of one second that doubles up to 30, for as
  long as it takes. The batch waits, the queues before it fill up, and `no_answer_for`
  says for how long. Nothing is dropped. Go drops the batch.
- `Unusable`: the answer would be the same the next time, such as a row that can't be
  read. The batch is dropped and counted, as in Go.

A torrent of versions 1 and 2 at once has two info hashes, and the DHT knows it
under both. `DhtTorrentTriageLookup::saved_under_other_hash` is asked once for each
batch, about the hashes that `lookup` has found no row for. The torrents that it
names are neither asked for nor scraped, also if their files are missing: what
comes for the other hash would not be saved. They count as `known_other_name`.
After an unusable answer nothing is left out, and `other_hash_lookup_failures` counts
it. The
rules are in `docs/dev/rust-rewrite/spec/torrent_two_names.spock`, and
`drive-two-names-rust.sh` holds the triage and the save against them.

`DhtInfoHashTriageClock::now_unix_micros` is read lazily only for a candidate
that reaches the timestamp-staleness predicate. The system implementation
projects wall time into a signed Unix-microsecond value; deterministic callers
can inject an alternate clock.

### Blocked torrents

`PgBlockedTorrents` implements `DhtInfoHashBlockFilter` and `DhtInfoHashBlocker`
on the filter that Go and the `process_torrent` worker write
([#34](https://github.com/dashed/bitmagnet/issues/34)). It keeps nothing in
memory.

- To filter a batch it asks PostgreSQL each time (`bitmagnet_blocking::blocked`),
  and returns the hashes that are not blocked, in their order. So it knows a hash
  as soon as the transaction that blocked it is committed. Go's crawler reads the
  whole filter every five minutes and learns of it then.
- To block a torrent that we don't want, it calls `delete_and_block`, which
  has committed when it returns. Go hands the hash to its manager, which keeps it
  in memory until the next flush. So a stop has nothing to save, and a kill loses
  nothing.

The question has one time limit, for a connection and the answer: 60 seconds. After any
error of the filter nobody can say which hashes are blocked, so it is always `NoAnswer`.
An error of the deletion goes to the worker as it is.

### Offline concrete composition proof

The integration test at the concrete-composition checkpoint uses only public
APIs to construct a lazy caller-owned `PgPool`, one
`Arc<PgBlockedTorrents>` shared through `Arc<dyn DhtInfoHashBlockFilter>`, one
`Arc<PgDhtTorrentTriageLookup>` shared through
`Arc<dyn DhtTorrentTriageLookup>`, the concrete triage/get-peers/scrape routes,
and one real `DhtInfoHashTriageWorker`. The route, filter, lookup, and worker
constructors start no application worker, and the lazy pool opens no
connection. SQLx may own an internal pool-maintenance task.

The test queues three triage requests and gives `run` an already-ready shutdown
future. The worker's biased shutdown branch wins before intake, so it returns
exactly `Shutdown { queued_dropped: 3, batch_dropped: 0 }`; its stats are the
default value except for three `shutdown_queued_dropped`. This proves that the
concrete filter and lookup collaborators were not polled. It also proves that
the worker drops its sole output capabilities, closes and drains the unique
triage receiver, and releases its collaborator clones. A subsequent input send
recovers its exact rejected request.

The test drops the remaining collaborators, closes the pool last, and observes
the closed state. This is a bounded ownership and shutdown-order proof only: it does not
exercise PostgreSQL, a nonempty persistent Bloom write, UDP, an application
pipeline task, downstream processing, a supervisor, or a production
application.

At the concrete-composition checkpoint, the 34 crawler unit tests, the one
integration test, and doctests passed in release mode. All-target checking,
Clippy with warnings denied, rustdoc with warnings denied, formatting, and diff
checks also passed. These gates used no database service or live network.

### Request-metainfo handoff route

`dht_request_meta_info_channel` constructs one taskless bounded Tokio MPSC
queue with fixed capacity `DHT_REQUEST_META_INFO_ROUTE_CAPACITY = 100`, matching
the Go request-metainfo input capacity at default scaling. Its cloneable
`DhtRequestMetaInfoInput` and unique `DhtRequestMetaInfoReceiver` own the queue;
the final input clone controls drain-then-EOF.

Each `DhtMetaInfoRequest` owns the original `info_hash`, the queried DHT
`source_node_addr`, and the complete ordered `peers` vector. IPv4 and scoped
IPv6 addresses, order, and duplicates are preserved. A pending send owns that
payload outside the queue and is cancellation-safe. Explicit receiver close or
receiver destruction returns the exact unsent request through
`DhtRequestMetaInfoInputClosed::into_request`; explicit close retains the
already committed prefix for draining.

Seven focused route tests freeze the public constant and type traits, payload
identity, exact hundred-item FIFO and the blocked 101st send, pending-send
cancellation, clone-controlled EOF, close-and-drain behavior, and receiver-drop
recovery. At the route checkpoint, all 41 crawler unit tests, the concrete
composition integration test, and doctests passed in release mode. All-target
checking, strict Clippy, rustdoc, formatting, and diff checks also passed.

At this route-only checkpoint, the queue did not reproduce Go's 400 concurrent
request-metainfo callbacks or claim a total-retention bound. It constructed no
get-peers or metainfo worker and performed no DHT query, TCP request, parsing,
banning, blocking, persistence, database, classifier, supervisor, or
application work. Later checkpoints add owned producer and consumer workers;
the route itself remains taskless and retains exactly the ownership contract
above.

### Torrent-persistence handoff route

`dht_persist_torrent_channel` constructs one taskless bounded Tokio MPSC queue
with fixed capacity `DHT_PERSIST_TORRENT_ROUTE_CAPACITY = 1_000`, matching the
Go persist-torrents input capacity at default scaling. Its cloneable
`DhtPersistTorrentInput` and unique `DhtPersistTorrentReceiver` own the queue;
the final input clone controls drain-then-EOF.

Each `DhtPersistTorrentRequest` owns the original requested `info_hash`, the
supplying DHT `source_node_addr`, and one shared `Arc<ParsedInfo>` containing
the decoded info domain and verified v1 and optional v2 identities; normalized
files can be projected fallibly from `Info`. IPv4 and scoped IPv6 source
addresses are retained. The route does not recompute identity, copy parsed
metainfo per input clone, or replace the original requested hash with an
identity parsed from the payload.

A pending `send` owns its exact request outside the queue and is
cancellation-safe. A successful send is an irrevocable FIFO commit. Explicit
receiver close or destruction rejects later and pending sends and returns the
exact unsent request through `DhtPersistTorrentInputClosed::into_request`;
explicit close retains the committed prefix for draining. Receiver EOF occurs
only after explicit close or the final input clone is dropped and that prefix
has drained.

Seven focused tests freeze the public constant and type traits, exact parsed
payload sharing and route identity, exact thousand-item FIFO and the blocked
1,001st send, pending-send cancellation, clone-controlled EOF,
close-and-drain behavior, and receiver-drop recovery. At the route checkpoint,
all 101 then-registered crawler unit tests, the concrete composition
integration test, and doctests passed in release mode. Release all-target
checking, strict Clippy, rustdoc, formatting, and diff checks also passed.

Construction starts no task. The route does not implement Go's maximum-1,000,
60-second persist-torrents batcher, its output-capacity-one writer boundary,
database writes, retries, metrics, supervision, or application ownership. The
separate pure planner implements the bounded deduplication and model projection
described below without owning this route.

### Pure torrent-persistence planner

`DhtTorrentPlanner` accepts one ordered request slice and an already-resolved
full-v2-to-primary snapshot. It returns inert writer-eligible rows, exact
classifier groups and queue-job values, deterministic scrape candidates,
the requests whose metadata has another hash, availability diagnostics, and
conservation counters. `v2_lookup_keys` supplies the sorted unique full-v2 keys that a later
lookup adapter must resolve.

The metadata of a request is an `Admitted`, which only `CheckedInfo::admit` makes.
So nothing is checked here again, and nothing in it can make a projection fail. A
negative piece length is saved, as Go does.

Planning preserves Go's v2-cross-primary filter before exact-primary
first-wins collapse. An identity-invalid request is never allowed to reserve a
full-v2 key, but it still reserves its exact requested primary and scrape
candidate before it counts as `projection_failed`. Successful projections preserve
the default limit of 100 files, optional pieces policy, nullable blob and file
extension semantics, DHT source association, and 100-hash classifier jobs with
a 60-second delay. Blob encoding failure retains the relational projection and
classifier group while leaving blob, file extensions, and compressed byte
count null.

A list of files is saved whole or not at all. A torrent with more files than
`save_files_threshold` has the status `over_threshold` and its number of files, but
no rows in `torrent_files`, no blob, no extensions and no summary. The search and the
classifier take a torrent with this status to have no list. It gets its job and its
scrape like any other. `keeps_file_list` is the rule, for the triage as well: it asks
for the torrent again only if the limit is at least its number of files.

A list that is saved already stays. If a torrent has the status `multi` and the
crawler now finds it over the limit, the update keeps `files_status`, `files_data`
and `file_extensions`, and only fills in a missing `files_count`. The status decides,
as for whoever reads the torrent: a list from before `files_data` is in
`torrent_files` alone. So a torrent that says `multi` and has no list anywhere stays
like that.

The classifier jobs go to `process_torrent`, as Go's do. There was a second queue
for a comparison with Go. The program that took its jobs is gone, and so is the
option that chose between the two.

The planner performs no lookup, route receive, clock read, database transaction,
queue insertion, scrape send, retry, metric, logging, lifecycle, or shutdown
work. Its deterministic scrape order is a Rust hardening over Go's unspecified
map iteration. The owned worker described next coordinates injected lookup,
batching, typed writer outcomes, fanout, and shutdown accounting; the concrete
PostgreSQL writer described below separately owns timestamps and atomic
transaction execution.

### Owned torrent-persistence worker

`DhtPersistTorrentWorker` is a stage of the crawler like the others: `stage.rs`
owns its queue, its batches, its stop and the counts of requests and scrapes. A
batch goes to work at 1,000 requests, 60 seconds after its first one, or when
nobody can send any more. One batch is at work at a time. Unlike Go's generic
batcher, there is no separate output buffer.

The stage itself has four steps:

1. **Blocked torrents.** Somebody may have deleted and blocked a torrent under its
   other hash, which the triage couldn't know. `DhtSaveFilter` asks the filter
   for all hashes of each torrent and leaves out those of which one is blocked. The
   hash that was asked for is blocked too, unless the database has the torrent: then
   the filter is wrong, and blocking would delete it. If the filter can't be read,
   nothing is left out.
2. **Lookup.** It asks which v2 hashes of the batch the database has, in calls
   of up to 1,000 sorted hashes without repeats. The v2 index of the database is
   not unique, so one hash can have several rows. The smallest info hash counts
   then, while Go takes the row that happens to come last. After an unusable answer,
   or one with a hash that nobody asked for, that answer is thrown away and the
   remaining calls are left out. What is not known counts as new.
   While there is no answer at all, it asks the same again and the batch waits, as in
   [triage](#public-rust-boundary). That goes for the filter of blocked torrents too:
   nothing is saved of which nobody knows whether it is blocked.
3. **Write.** The writer tries to save the batch, also when no torrent of it can
   be saved. If that fails, the batch is tried again or halved, as below.
4. **Scrape.** Once the writer has said that a part is saved, its torrents go
   on to the next stage, in the order in which they came. After any other answer
   none does. Torrents that could not be planned go with the first part that is
   saved. If the next stage has ended, that is counted, and the batches after it
   are saved all the same.

Whether a batch is saved again, halved or given up is the business of
`SavesInParts` in `bitmagnet-db`. `batch_write.rs` has the crawler's side of it, for
this stage and the one that saves sources: the books and the counters. The writer
tries once, and says why that has failed (`SaveError`):

| Answer           | What it means                             | What the stage does                                                                            |
| ---------------- | ----------------------------------------- | ---------------------------------------------------------------------------------------------- |
| `Busy`           | the batch is not to blame                 | tries the same again, without end                                                              |
| `Rejected`       | it has something that can't be saved      | halves it. One item by itself is rejected                                                      |
| `TooMuch`        | it needs more time or memory than it gets | halves it. One item by itself is given up                                                      |
| `Failed`         | says little about the batch               | tries the same again. After the third time it is halved, or rejected if it is one item         |
| `Unknown`        | all of it is saved, or nothing            | as after `Failed`, but no torrent of it is rejected or given up any more: it ends as unknown   |

- **Before a torrent is given up that the database hasn't refused, the database
  has to save something else** (`can_save`). If it can't, the failure doesn't
  count, and the batch waits as after `Busy`. This is asked after the try, so a
  database that has just got stuck is noticed.
- **Meanwhile the stage takes no new batch.** Its queue fills up, and
  `not_saving_for` says for how long nothing could be saved, or no answer came.
- **Sources are not saved again after `Unknown`.** Each time counts as
  one more time that the torrent was seen.
- The pause before the next try is one second, then twice as long each time, up to
  30 seconds.

A stage can't scrape without a confirmed save, as the plan gives out its scrapes
only for a `Saved`, which only that module makes. It can't count wrong either: the
number of torrents comes from the books of the stage. PostgreSQL's answers become
the five above in one place, `save_error.rs` in `bitmagnet-db`.

When the time is up, everything is dropped where it waits, and counted by what was
known by then:

| Where the batch was                                                 | Its torrents count as                                                                      |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------ |
| filling up, or being looked up                                      | `shutdown_preplan_dropped`, without the blocked ones if they are known                     |
| being written, or waiting for the next try, and some may be saved   | `shutdown_write_abandoned`: they may be saved or not                                       |
| waiting for the next try                                            | `shutdown_preplan_dropped`                                                                 |
| saved, waiting for room at the scrapes                              | `projected_persisted`. Only the scrapes that are left count as `shutdown_scrape_abandoned` |

Every request that was dequeued ends in one of these counters:

```text
dequeued
  = blocked_dropped
  + planner_v2_dropped
  + planner_primary_dropped
  + planner_projection_failed
  + projected_persisted
  + writer_rejected_projected
  + writer_too_slow_projected
  + writer_outcome_unknown_projected
  + shutdown_preplan_dropped
  + shutdown_write_abandoned

writer_calls + writer_halvings
  = writer_successes
  + writer_rejections
  + writer_too_slow
  + writer_outcomes_unknown
  + shutdown_writer_calls_abandoned
```

`writer_calls` counts batches, and not tries. Each halving makes one part more.

These hold once the stage has ended. `projected_persisted` counts torrents in
batches that were confirmed, and not rows that PostgreSQL has changed.

### PostgreSQL torrent full-v2 lookup

`PgDhtTorrentV2Lookup` wraps a cheap clone of an application-owned pool and
implements the worker's read-only full-v2 lookup boundary. Each nonempty call
executes one static query selecting raw `info_hash` and `info_hash_v2` values
from `torrents` with `info_hash_v2 = ANY($1::bytea[])`. Keys are bound directly
as 32 raw bytes. This array bind is a Rust SQL-construction delta from Go's
dynamic `IN` list with the same intended non-null membership behavior.

The query deliberately has no `ORDER BY`, `DISTINCT`, grouping, limiting,
canonicalization, chunking, or retry. It is a read with one time limit of 60 seconds,
for a connection and the answer (`bitmagnet_db::Reader`). It returns every
matching table row; `info_hash_v2` has a deliberately non-unique plain index.
The worker remains responsible for deterministic duplicate collapse,
foreign-row validation, partial-prefix fail-open behavior, suffix skipping, and
cancellation accounting. The adapter requires exact 20-byte primary and 32-byte
full-v2 values and surfaces query or decode failure without converting it into
an empty successful lookup. An empty direct call short-circuits before pool
access.

Offline tests freeze query shape, raw bindings, strict decoding, duplicate-row
preservation, and collaborator error identity. They do not establish live
PostgreSQL array codecs, schema or index state, query plans, result order,
server-side cancellation, or production readiness. The adapter creates and
closes no pool, starts no task, and retries nothing. The library start seam
wires it around a caller-owned pool, and the source writer executable invokes
that complete graph. No live PostgreSQL validation of this array lookup has
been completed.

### Atomic PostgreSQL torrent persistence

`PgDhtTorrentBatchWriter` saves a plan on an application-owned `PgPool`. Before
it takes a connection it checks what PostgreSQL would refuse, and an error there is
`Rejected`. An empty plan is a transaction too.

One transaction writes, in this order, `torrents`, `torrent_files`,
`torrent_file_summary`, `torrents_torrent_sources` and `torrent_pieces`, with at
most 100 rows in a statement, or 10 of pieces. Then it runs
`ensure_jobs_statement` of `bitmagnet-queue` for the plan's jobs. Affected-row
counts are ignored.

**An active job costs no torrent.** The queue takes no second active job with the
same fingerprint. The writer used to insert its jobs without regard to that, and one
such job rolled back up to 1,000 torrents, as in Go. Now a job that waits is held
until the commit, and one that runs gets a copy.

**Each try has limits** (`PgSaveLimits`), as a `BoundedTransaction`:

- `work`, for the statements. PostgreSQL ends a statement at the limit. The answer
  is `TooMuch`.
- `lock`, for each lock that somebody else has. The answer is `Busy`.
- `answer`, for how much later than it should an answer may come. Then the
  connection is closed, not used again. After a statement that is `Failed`, and
  after the `COMMIT` it is `Unknown`. So is an answer of `40003` to the
  `COMMIT`, "statement completion unknown".

**What PostgreSQL's code says about the batch:**

| Code                                                                                                                                        | Answer     |
| ------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `22`, `23`, `40002`, `54`: a value, a constraint, a row or an index entry that is too large                                                 | `Rejected` |
| `53200`, `53400`, `57014`: memory, temporary files, time                                                                                    | `TooMuch`  |
| `55P03`: a lock. `40`: a deadlock or a conflict. `25`, `28`, `3D`, `42`, `53`, `57`: read-only, no right, no table, a full disk, a shutdown | `Busy`     |
| anything else, such as `58030`, a disk that fails                                                                                           | `Failed`   |

No connection is `Busy`, and one that breaks is `Failed`.

**A missing right looks like a busy database.** Every batch would meet it, so none
is given up, and the crawler waits until somebody grants the right. `not_saving_for`
is how one sees it.

**`can_save` saves nothing.** It has PostgreSQL write a message to its log that
nobody reads, `pg_logical_emit_message(true, 'bitmagnet', '')`. That needs no right
and no table. Its commit waits for the disk, also where `synchronous_commit` is off
for all others. On PostgreSQL 16 with a slow WAL writer it was on the disk each time,
where `pg_current_xact_id()` never was.

**`Saved` says that PostgreSQL has answered the `COMMIT`.** Whether that is on the
disk by then is for `synchronous_commit` to say. The crawler leaves that as it is, and
so does Go's.

**Saving again changes nothing if the plan was saved:** the inserts meet their own
rows. Go's crawler does the same.

**Torrents and sources are written in the order of their info hashes.** Two crawlers
with the same torrents then wait for each other, where in the order of the batches
they could deadlock. The other tables follow the planner: only who has written the
torrent writes there.

`docs/dev/rust-rewrite/spec/crawler_save.spock` is the model. It drives the real
worker and this writer.

The SQL conflict policy is source-derived from Go:

- `torrents` conflicts on `info_hash` and updates only `name`, `files_status`,
  `files_count`, `updated_at`, `files_data`, and `file_extensions`. Those about files
  stay where a torrent over the limit has its list already;
- `torrent_files`, `torrents_torrent_sources`, and `torrent_pieces` use
  targetless `ON CONFLICT DO NOTHING`;
- `torrent_file_summary` conflicts on `info_hash` and updates exactly
  `file_count`, `total_size`, `largest_file_size`, `extensions`, `has_video`,
  `has_subtitle`, `has_audio`, `compressed_bytes`, and `updated_at`, preserving
  `created_at`.

Hashes are bound directly as 20- or 32-byte `bytea`. `files_data = None` binds
SQL `NULL`. Blob and extension presence must agree: `None`/`None` is the
blob-unavailable state, and `Some`/`Some` is the blob-available state. Both a
missing and a present-empty `file_extensions` vector encode as JSON `[]`, while
nonempty values encode as a JSON array and never JSON null.
The jobs have to be plain `process_torrent` jobs as the planner makes them, which
`bitmagnet-queue` checks when it is asked for them.

Prevalidation additionally checks PostgreSQL signed integer bounds, rejects
negative summary sizes, rejects NUL in writer-owned text and
extension arrays, and requires both extension arrays to contain only nonempty
lowercase ASCII letters or digits in strictly sorted unique order. It requires
meta version 1 or 2 with a primary matching either the v1 identity or truncated
v2 identity as appropriate, and rejects duplicate torrent and summary primary
keys. It deliberately does not require child rows
to have a parent in this plan, require the source key to be `dht`, or eliminate
duplicate files, source links or pieces; PostgreSQL's constraints remain
authoritative.

All row timestamps use PostgreSQL's transaction-stable `CURRENT_TIMESTAMP`. Go samples its application clock before
the transaction and lets GORM materialize timestamps and queue `RunAfter`.
Database clock authority and capture instant are therefore an intentional Rust
delta; the offline SQL shape does not claim exact Go timestamp equality.

The error names the table and the rows of the statement that failed.

Unit tests freeze the SQL shapes, bind counts and PostgreSQL types, non-persistent
dynamic statements, the limits, conflict and update lists, nullable blob and
JSON-array normalization, validation and its deliberate gaps, and `BEGIN` on a closed
pool for an empty and a valid plan. `save_pg` has the outcomes on PostgreSQL: jobs
that wait or run, lost replies, and two crawlers with the same torrents.

The ignored migration-backed `pipeline_pg` gate additionally executes one
successful plan with rows for all six tables against a disposable Goose-36 PostgreSQL database. It
asserts one keyed row for the torrent, file, summary, source, and pieces stages,
plus the job's queue, pending status, payload, retry policy, priority, and
60-second delay. It requires the exact `bitmagnet_writer_gate` disposable-database
sentinel and uses run-unique keyed fixtures.
It establishes live encoding for the submitted plan, decoding for the
asserted queue fields, enum and foreign-key compatibility, and acknowledgement
for that exact plan. It does not establish round-trip
values for the other written columns, other constraint failures, trigger
notifications, query plans, cancellation, crash durability, production data compatibility, or affected-row
accounting.

### Scraped-source handoff route

`dht_persist_source_channel` constructs one taskless bounded Tokio MPSC queue
with fixed capacity `DHT_PERSIST_SOURCE_ROUTE_CAPACITY = 1_000`, matching Go's
raw persist-sources input capacity at default scaling. The function returns one
cloneable `DhtPersistSourceInput` and one unique
`DhtPersistSourceReceiver`; every input clone shares the same FIFO.

Each `DhtPersistSourceRequest` owns the original `info_hash`, the supplying
DHT `source_node_addr`, and exact `seeders_bloom` and `peers_bloom`
`ScrapeBloomFilter` values. IPv4 and scoped IPv6 source addresses are retained.
The peers filter is the filter the owned persistence worker projects as the DHT
leecher count, but this route preserves both raw 256-byte filters and performs
no count projection itself.

A pending `send` owns its exact request outside the queue and is
cancellation-safe. A successful send is an irrevocable queue commit. Explicit
`DhtPersistSourceReceiver::close` or receiver destruction rejects pending and
later sends and returns each exact unsent request through
`DhtPersistSourceInputClosed::into_request`; explicit close retains the
already-committed FIFO prefix for draining. `recv` awaits the next FIFO item and
`try_recv` observes only a currently queued item. Receiver EOF occurs only
after explicit close or the final input clone is dropped and the committed
prefix is drained.

Seven focused route tests freeze the public constant and type traits, raw empty
and patterned filter identity, scoped source identity, exact thousand-item
FIFO and backpressured 1,001st send, pending-send cancellation,
clone-controlled drain-then-EOF, close-and-drain recovery, and receiver-drop
recovery. Construction starts no task. The route does not batch, estimate
counts, persist sources, access a database, or define worker, supervisor, or
application ownership.

At the scraped-source route checkpoint, the seven focused route tests and all
71 crawler unit tests, the concrete-composition integration test, and doctests
passed in release mode. These tests use no live network or database.

### Owned scraped-source persistence

`DhtPersistSourceWorker::new` consumes the unique
`DhtPersistSourceReceiver`, accepts an `Arc<dyn DhtSourceBatchWriter>`, and
returns the unstarted worker plus a cloneable, sender-free
`DhtPersistSourceWorkerStatsHandle`. `with_config` accepts an explicit
`DhtPersistSourceWorkerConfig`. Its production defaults are a nonzero raw batch
limit of `DHT_PERSIST_SOURCE_BATCH_LIMIT = 1_000` and
`DHT_PERSIST_SOURCE_BATCH_INTERVAL = 60s`.

The worker owns first-item-relative batching inside its single `run` future. It
starts no detached batcher or ticker, has no intermediate output-capacity-one
queue, and polls biased shutdown, then the current batch deadline, then the
next input before every additional receive. A zero duration can therefore
flush one-record batches even when a suffix is already queued. EOF flushes a
partial batch and returns `InputClosed`; that exit means every dequeued input
reached a terminal classification and every nonempty unique projected batch
reached a typed writer outcome, not that every database-eligible effect
succeeded.

Within each raw batch, the first occurrence of an info hash wins and unique
hashes retain first-occurrence order. Deduplication resets at the next batch.
The worker projects `seeders_bloom.approximated_size()` directly to `seeders`
and `peers_bloom.approximated_size()` directly to `leechers`. It discards the
source address and raw filters at this boundary. What becomes of one batch makes
no difference to the batches after it.

Biased shutdown closes and drains the input. Still-queued raw occurrences were
never dequeued and become `shutdown_queued_dropped`; a locally collected raw
batch becomes `shutdown_batch_dropped`. Shutdown during a pending writer future
cancels that future and classifies its unique projected records as
`shutdown_write_abandoned`, with one
`shutdown_writer_calls_abandoned`. This cancellation class is distinct from a
writer that completed with an explicitly unknown outcome because dropping a
future cannot establish what a remote backend did.

`SaveError::Rejected` proves that no writer-eligible effect from the
batch committed. `Unknown` preserves atomic no-proper-subset
semantics but means none or all eligible effects may have committed, for
example when a remote `COMMIT` succeeds before its acknowledgement is lost.
`Ok` confirms the transaction, and names the torrents whose sources were left out
because the database doesn't have them. They count as `sources_without_torrent`, and
the others as `sources_persisted`. Go counts all of them as persisted. What the stage
does after an error is said at the torrents above.

At a terminal snapshot, the exact conservation equations are below. Every
displayed sum uses saturating `u64` addition, matching the counters; equivalently,
the same equations hold over unbounded event counts before each value is
clamped to `u64::MAX`.

```text
dequeued
  = input_duplicates_dropped
  + sources_persisted
  + sources_without_torrent
  + writer_rejected_sources
  + writer_too_slow_sources
  + writer_outcome_unknown_sources
  + shutdown_batch_dropped
  + shutdown_write_abandoned

writer_sources_submitted
  = sources_persisted
  + sources_without_torrent
  + writer_rejected_sources
  + writer_too_slow_sources
  + writer_outcome_unknown_sources
  + shutdown_write_abandoned

writer_calls + writer_halvings
  = writer_successes
  + writer_rejections
  + writer_too_slow
  + writer_outcomes_unknown
  + shutdown_writer_calls_abandoned

batches = writer_calls
```

`shutdown_queued_dropped` is excluded because those occurrences never left the
route. Counters never go down. A snapshot has the counts of requests of one moment,
and reads the others one by one, so their equations are promised only at terminal
state.

The strict consumer pins
`testdata/parity/dht/dht_crawler_persist_sources.jsonl` at SHA-256
`ca4b89cfa7737c5875b3ed41f6eb9c694be1e31ad859e8330255e9158362d9db`,
requires exactly four LF-terminated rows in order, and recursively denies
unknown fields across all twenty fixture schema shapes. Its execution
partition is one `SOURCE_ONLY` row, two `RUNTIME_EXACT` rows, and one
`RUNTIME_EXACT_TEST_HARNESS` row. It pins sixteen normalized-AST digests,
sixteen Go source digests, two prerequisite fixture digests, every dependency
and evidence line, sixteen Go-side nonclaims, and thirteen Rust-side
nonclaims.

Rows two through four reconstruct every Bloom filter solely through
`ScrapeBloomFilter::add_ip_bytes`, including checked IPv4 and IPv6 range
expansion. They assert every filter digest and approximation, exact scoped IPv6
identity, duplicate observations, first-occurrence order, and the rounded
half-up collision case. The rows then prequeue the raw requests through only
the public route, worker, and injected writer APIs; dropping the final input
produces one controlled batch, exactly one writer call, exact projected
`info_hash`/`seeders`/`leechers`, exact stats, and `InputClosed`. Source address,
nullable model fields, timestamps, and SQL remain Go source evidence rather
than claimed Rust worker output. Row four's fixture duplicate calculation is
asserted separately from the worker's unique writer output.

`PgDhtSourceBatchWriter` implements the writer trait over a cheap clone of an
application-owned `PgPool`. Empty input returns without touching the pool.
Before `BEGIN`, the adapter rejects duplicate hashes defensively and checks
both unsigned counts fit PostgreSQL `integer`. It neither creates nor closes
the pool, retries a call, nor owns an application task.

Every nonempty valid call is one transaction with one statement, however many
sources there are. It binds three lists: the info hashes, the seeders and the
leechers. `published_at` is literal `NULL`, initial `seen_count` is literal
one, and both timestamps are PostgreSQL's `CURRENT_TIMESTAMP`, where Go sends its
own time. Go writes 100 rows with each statement.

Conflict target `(info_hash, source)` updates `seeders`, `leechers`,
`published_at`, and `updated_at`, increments the existing `seen_count` by one, and
leaves `created_at` and `import_id` unchanged.

**A torrent that isn't in the database costs only its own source.** The statement
locks each torrent (`FOR KEY SHARE`), and returns those whose sources it has
written. The others are the adapter's answer, and count as `sources_without_torrent`.
Go looks whether the torrent is there and doesn't lock it. If it's deleted right
after that, the foreign key fails, and Go loses all sources of the batch.

**A scrape and a deletion don't wait for each other.** A deletion locks its torrents,
and then removes their sources. So a scrape takes all of its torrents before it
writes the first source, and while it waits for one, it has nothing that a deletion
could wait for. `ORDER BY` makes PostgreSQL do it in this order: it has to look for
every torrent before it can sort. Without it, and with a join instead of the lock,
PostgreSQL may also write the rows in the order of `torrents`, where two scrapes can
deadlock. The torrents are locked in the order in which the adapter sends them, which
is that of the info hashes too.

The transaction and its limits are the same as for torrents. After `Unknown`
the sources are not saved again, since each time counts `seen_count` up, and the next
scrape brings the numbers anyway.

`tests/save_pg/sources.rs` runs the adapter on PostgreSQL, against the deletion of
the Rust worker (`UnchangedTorrents`) too. Go's worker deletes without `SKIP LOCKED`,
and in no fixed order, so a deadlock with it stays possible. PostgreSQL ends it, and
the scrape is tried again.

The adapter's own tests freeze the exact SQL, its three lists, the order of the
rows, duplicate and integer-bound validation, public traits, empty closed-pool
short circuit, validation-before-acquire, and typed begin error.
They use a closed lazy pool and do not execute PostgreSQL.
They therefore do not prove live codecs, schema or migration compatibility,
constraints, plans, locking, affected-row counts, transaction or rollback
behavior, durability, cancellation, application pool configuration, runtime
wiring, supervision, deployment, or readiness.

The completed test inventory is sixteen worker tests, four strict-consumer
tests, and five PostgreSQL-writer tests. Their focused release gates, strict
Clippy, formatting, and diff checks passed at the respective worker, replay,
typed-outcome, and adapter checkpoints listed above. These are deterministic
in-memory, source-contract, SQL-construction, and closed-lazy-pool gates only.

### Owned get-peers worker

`DhtGetPeersWorker::new` consumes the unique `DhtGetPeersReceiver` and owns
the supplied `DhtRuntimeClient`, `KTable`, `DhtRequestMetaInfoInput`, and
`DhtDiscoverySender` handles. It returns the unstarted worker and a cloneable,
sender-free `DhtGetPeersWorkerStatsHandle`. `with_config` accepts a
`DhtGetPeersWorkerConfig`; its nonzero `max_inflight` defaults to 200, matching
Go's configured callback concurrency at default scaling.

`run` owns one `JoinSet` and never polls the input while that set is at
capacity, so it retains no extra acquire waiter outside the capacity-100 input
route. Route EOF joins every accepted child before returning `InputClosed`.
Biased shutdown closes and drains the input, marks cancellation accounting,
aborts every accepted child, joins every cancellation, and returns
`Shutdown { queued_dropped, tasks_cancelled, recursive_nodes_dropped,
meta_info_requests_dropped }`. A panicking child causes all siblings to be
aborted and joined before the original panic payload resumes. Dropping the run
future aborts its children and closes the input but deliberately provides no
typed exit or terminal shutdown counters.

Each child that starts invokes `get_peers` exactly once with the request's
source address and info hash. Error applies one `DropAddr`; Rust KTable reverse
identity uses the IP and numeric IPv6 scope but excludes port, while no Go error
reason is stored. Success first classifies the returned peer vector for
terminal accounting. Its first KTable or downstream-route effect then applies
one synchronous `PutNode` using the response ID, request address, and
`Responded`, before any later await or discovery fanout.

Response nodes retain response order under one absolute one-second deadline.
Each node requires an owned discovery reservation; an equal-ready deadline
wins, and receiver closure or timeout deterministically classifies the entire
current-and-remaining suffix. An empty peer vector stops after responder and
discovery effects. A nonempty vector preserves occurrences, order, duplicates,
IPv4, and scoped IPv6 into `PutHash`, then sends the same vector with the
original info hash and source address to the metainfo route. `PutHash` is
synchronous and precedes that cancellation-safe send. Normal discovery or
metainfo receiver closure is counted and does not stop the worker.

At quiescent normal EOF, the exact statistics equations are:

```text
dequeued = queries_started = tasks_completed
queries_started = queries_succeeded + queries_failed + queries_not_sent
put_node_commands = queries_succeeded
drop_addr_commands = queries_failed
queries_succeeded = responses_without_peers + responses_with_peers
recursive_nodes
  = recursive_nodes_queued
  + recursive_nodes_closed_dropped
  + recursive_nodes_timed_out_dropped
put_hash_commands = responses_with_peers
responses_with_peers = meta_info_queued + meta_info_closed_dropped
```

Once the crawler has stopped, `queries_stopped` adds to `tasks_completed` and to
`queries_succeeded + queries_failed`.

After typed shutdown, `dequeued = tasks_completed +
shutdown_tasks_cancelled`; `shutdown_recursive_nodes_dropped` extends the
recursive equation, and `shutdown_meta_info_dropped` extends the metainfo
equation. `put_hash_commands = responses_with_peers` is normal-only because a
successful nonempty response can be cancelled during recursive fanout before
its hash put. Peer-value counters count occurrences before KTable's IP-and-scope
normalization.

Sixteen focused worker tests freeze defaults and saturation, pre-ready drain,
scoped address drop, exact success order and duplicates, absolute and
equal-ready deadlines, capacity and EOF joining, three shutdown positions,
normal output closure, never-polled accepted work, child-panic cleanup, and
active-run drop. Seven strict-consumer tests pin the complete Go source row and
replay rows two through seven through the actual worker core, KTable,
discovery route, and metainfo route. The two downstream shutdown replays reach
the actual full route waits rather than stopping in their observation hooks.

At the worker checkpoint, all 57 then-registered crawler unit tests, the
concrete composition integration test, and doctests passed in release mode.
At the strict-consumer checkpoint, all 64 crawler unit tests, the concrete
composition integration test, and doctests passed in release mode. The seven
strict tests also passed in 25 consecutive focused runs. Release all-target and
all-feature checking, strict Clippy, rustdoc, formatting, and diff checks
passed. These tests inject query results and do not open UDP, DNS, PostgreSQL,
or any live service.

### Owned scrape worker

`DhtScrapeWorker::new` consumes the unique `DhtScrapeReceiver` and owns the
supplied `DhtRuntimeClient`, `KTable`, `DhtPersistSourceInput`, and
`DhtDiscoverySender` handles. It returns the unstarted worker and a cloneable,
sender-free `DhtScrapeWorkerStatsHandle`. `with_config` accepts a
`DhtScrapeWorkerConfig`; its nonzero `max_inflight` defaults to 200, matching
Go's configured callback concurrency at default scaling. Construction starts
no task.

`run` owns one `JoinSet` and does not poll input at capacity, so it retains no
extra acquire waiter beyond accepted children and the capacity-100 input
route. Route EOF joins every accepted child before returning `InputClosed`.
Biased shutdown closes and drains input, marks shutdown accounting, aborts
every accepted child, joins every cancellation, and returns
`Shutdown { queued_dropped, tasks_cancelled, recursive_nodes_dropped,
persist_source_requests_dropped }`. A panicking child aborts and joins all
siblings before its original panic payload resumes. Dropping the run future
closes input and aborts children but deliberately produces no typed exit or
terminal shutdown counters.

Each started child invokes `get_peers_scrape` exactly once with the request's
source address and info hash. An error applies one `DropAddr`; Rust KTable
reverse identity uses the IP and numeric IPv6 scope but excludes the port, and
the Go error cause is not stored. Success counts every returned peer occurrence
as deliberately ignored, then applies one synchronous `PutNode` using the
response ID, request address, and `Responded`, before discovery fanout or any
downstream await. It never applies `PutHash` for ignored scrape peer values.

Response nodes retain response order and duplicates under one absolute
one-second deadline. Each node requires an owned discovery reservation; an
equal-ready deadline wins, and receiver closure or timeout deterministically
classifies the complete current-and-remaining suffix. Every successful query
produces one exact `DhtPersistSourceRequest` containing the original info hash
and source address, with `seeders_bloom` and `peers_bloom` preserved in their
original directions as raw 256-byte filters. On normal completion, if the child
reaches the handoff, it attempts the cancellation-safe send after discovery,
including when the node list or either filter is empty. Normal discovery or
scraped-source receiver closure is counted and remains local to that child
rather than stopping the worker.

At quiescent normal EOF, the exact statistics equations are:

```text
dequeued = queries_started = tasks_completed
queries_started = queries_succeeded + queries_failed + queries_not_sent
put_node_commands = queries_succeeded
drop_addr_commands = queries_failed
recursive_nodes
  = recursive_nodes_queued
  + recursive_nodes_closed_dropped
  + recursive_nodes_timed_out_dropped
queries_succeeded
  = persist_source_queued
  + persist_source_closed_dropped
```

`peer_values_ignored` counts response occurrences, including duplicates, and
has no equality to the number of successful queries. Once the crawler has stopped,
`queries_stopped` extends the equations as in get-peers. After typed shutdown,
`dequeued = tasks_completed + shutdown_tasks_cancelled`;
`shutdown_recursive_nodes_dropped` extends the recursive-node equation; and
`shutdown_persist_source_dropped` extends the successful-query/persist-source
equation. The exit's four fields correspond respectively to
`shutdown_queued_dropped`, `shutdown_tasks_cancelled`,
`shutdown_recursive_nodes_dropped`, and
`shutdown_persist_source_dropped`. No counter ever goes down.
`DhtScrapeWorkerStatsHandle::snapshot` has the counts of requests and results of one
moment, and reads the others one by one, so their equations are promised only after
worker exit.

The strict consumer records these deliberate Rust deltas from the frozen Go
oracle: Rust owns and joins bounded tasks; input EOF is typed; shutdown closes
and drains input before aborting and joining accepted tasks; shutdown during a
pending query applies none of Go's post-cancellation prefix; shutdown after a
discovery prefix accounts the exact unattempted suffix; shutdown at
scraped-source backpressure preserves the table and discovery prefix; discovery
uses cancellation-safe owned reservations and one suffix deadline; the
scraped-source send future is owned by worker shutdown; typed EOF, shutdown,
and accounting replace Go's swallowed lane error; and Rust drops KTable
addresses by IP and numeric scope without storing Go's error cause.

Sixteen focused worker tests freeze defaults and saturation, pre-ready drain,
scoped address drop, success ordering, duplicate discovery, raw Bloom
direction, absolute and equal-ready deadlines, capacity and EOF joining, three
shutdown positions, normal downstream closure, never-polled accepted work,
child-panic cleanup, active-run drop, and core-drop request recovery. Seven
strict-consumer tests pin the complete Go source row and replay rows two through
seven through the actual worker core, KTable, discovery route, and
scraped-source route. Rows five
through seven assert the deliberate owned-shutdown deltas; the two downstream
shutdown replays enter the actual full-route waits rather than stopping in
their observation hooks. Row one remains source-only, and row eight remains a
Go-only manual-lane behavior.

At the worker checkpoint, all 87 then-registered crawler unit tests, the
concrete composition integration test, and doctests passed in release mode.
At the strict-consumer checkpoint, all 94 crawler unit tests, the concrete
composition integration test, and doctests passed in release mode. The seven
strict tests also passed in 25 consecutive focused runs. Release all-target and
all-feature checking, strict Clippy, rustdoc, formatting, and diff checks
passed. These tests inject scrape results and do not open UDP, DNS, PostgreSQL,
or any live service.

### Owned request-metainfo worker

`DhtRequestMetaInfoWorker::new` consumes the unique
`DhtRequestMetaInfoReceiver` and owns the supplied `DhtPersistTorrentInput`,
`Arc<dyn DhtMetaInfoRequester>`, and `Arc<dyn DhtInfoHashBlocker>`. It returns the unstarted worker and a cloneable,
sender-free `DhtRequestMetaInfoWorkerStatsHandle`. The requester returns
metadata that may be saved, an `Admitted`, or a `DhtMetaInfoFailure` with the
reason why there is none. The blocker receives one hash. The separate
`DhtPeerWireMetaInfoRequester` now concretely implements the requester seam;
tests may continue to inject other implementations. `PgBlockedTorrents` supplies
`DhtInfoHashBlocker`.

`with_config` accepts a `DhtRequestMetaInfoWorkerConfig`; its nonzero
`max_inflight` defaults to 400, matching Go's configured callback concurrency
at default scaling. `run` owns one `JoinSet` and does not poll input at
capacity, so it retains no acquire waiter beyond accepted children and the
capacity-100 input route. Route EOF joins every accepted child before returning
`InputClosed`. Biased shutdown closes and drains input, aborts and joins every
accepted child, and returns exact queued, task, peer-occurrence, pending
request, pending block, and pending persistence counts. A panicking child
aborts and joins its siblings before the original panic resumes. Dropping the
run future closes input and aborts children but deliberately produces no typed
exit; non-graceful drop does not manufacture terminal shutdown counters.

Every task tries peer occurrences sequentially in original order, including
duplicates, and then once more those whose address was busy. The worker decides nothing about that: `begin` in
`bitmagnet-metadata-rules` names the first peer, and after each failure its reason
says what comes next.

| Reason | What it means | What comes next |
| --- | --- | --- |
| `Peer` | The peer or the connection failed, or its bytes have another hash | The next peer |
| `NoRoom` | The memory for what peers send is full | The next peer. If all fail, the hash may have another turn |
| `Busy` | Too many wait for its address, so it was not asked | The next peer. This one gets a second turn after all others, and no third one |
| `Unreadable` | The bytes have the right hash, and our parser can't read them | Nobody else is asked, and the hash is not blocked |
| `Odd` | It can be read, and can't be saved | The same |
| `Unwanted` | It could be saved, and we don't want it | Nobody else is asked, and the hash is blocked |

Metadata with the right hash ends the attempts, whether it is taken or not, since
every other peer has the same bytes. The complete unattempted suffix is classified as
skipped. An empty peer vector is dropped as Rust hardening, and an all-failed vector is
dropped. Neither condition emits a zero-valued `ParsedInfo`.

Unwanted metadata invokes one block call on the exact original requested hash,
ignores and counts that call's error, and emits no persistence request. An allowed
result emits one `DhtPersistTorrentRequest` with the original hash, source address, and
`Arc<DhtHeldInfo>`. Normal torrent-route closure is local to that child and counted. The
worker does not retry, persist blocking state itself, or own the downstream receiver.

At quiescent normal EOF, the exact statistics equations are:

```text
dequeued = tasks_completed
peer_occurrences
  = request_attempts_failed
  + request_attempts_succeeded
  + peer_occurrences_skipped
  + peer_occurrences_busy
  + peer_occurrences_too_late
request_attempts_started
  = request_attempts_failed + request_attempts_succeeded + request_attempts_busy
request_attempts_succeeded = allowed + refused + banned
tasks_completed
  = empty_peers_dropped
  + all_peers_failed
  + out_of_time
  + allowed
  + refused
  + banned
banned = block_calls_started = block_succeeded + block_failed_ignored
allowed = persist_queued + persist_closed_dropped
```

Once the crawler has stopped, `stopped` adds to `tasks_completed` in the first
equation, `stopped_peer_occurrences` to `peer_occurrences`, and
`stopped_request_attempts` to `request_attempts_started`.

After typed shutdown:

```text
dequeued = tasks_completed + shutdown_tasks_cancelled
peer_occurrences
  = request_attempts_failed
  + request_attempts_succeeded
  + peer_occurrences_skipped
  + peer_occurrences_busy
  + peer_occurrences_too_late
  + shutdown_peer_occurrences_dropped
request_attempts_started
  = request_attempts_failed
  + request_attempts_succeeded
  + request_attempts_busy
  + shutdown_request_attempts_cancelled
request_attempts_succeeded
  = allowed
  + refused
  + banned
  + shutdown_block_calls_cancelled
  + shutdown_persist_requests_dropped
block_calls_started = banned + shutdown_block_calls_cancelled
```

An attempt succeeds if it gave the metadata, also if we don't take it. `refused`
counts the hashes whose metadata is unreadable or odd, and `banned` those that we don't
want. `refusals` says why, with a counter for each of twelve labels. Metadata that breaks
several rules counts for each of them.

Completed tasks, completed block calls, and completed persistence sends retain
their normal classification equations. Queued shutdown drops were never
dequeued and remain separate. The peers of a request count from when the work on
it begins. If a stop drops the request before that, it counts as cancelled, and
its peers are in no counter. No counter ever goes down. The counts of requests,
results and blocking calls are of one moment in a snapshot. The others are read one
by one, so their equations are promised only after exit.

The focused worker tests freeze defaults, saturation, empty/all-failed behavior,
ordered duplicates and first success,
exact banned and allowed effects, output closure, capacity and EOF joining,
shutdown during a request, block, and persistence send, pre-ready drain,
child-panic cleanup, and active-run drop. At the worker checkpoint, all 116
then-registered crawler unit tests, the concrete composition integration test,
and doctests passed in release mode; the focused worker suite passed 25
consecutive runs. At the strict-consumer checkpoint, all 125 crawler unit
tests, the integration test, and doctests passed, and all nine focused strict
tests passed 100 consecutive runs. Release all-target and all-feature checks,
strict Clippy, rustdoc, formatting, and diff checks passed. These are scripted
collaborator and in-memory route tests; they open no TCP, UDP, DNS, PostgreSQL,
or other live service.

### Concrete peer-wire metainfo requester

`DhtPeerWireMetaInfoRequester::new` accepts one stable `Id20` peer ID and
implements the existing boxed `DhtMetaInfoRequester` boundary. `with_config`
accepts `DhtPeerWireMetaInfoRequesterConfig`; the exact defaults are a
three-second `DHT_PEER_WIRE_CONNECT_TIMEOUT` and a six-second
`DHT_PEER_WIRE_REQUEST_TIMEOUT`. The request timeout budget encloses socket
creation, the independently bounded connect, both handshakes, every framed
write/read, piece assembly, and final parse, but Tokio enforces it only at
asynchronous yield points. Bounded synchronous decode, assembly, or final
parsing already executing in one poll cannot be preempted and may finish after
the wall-clock budget. Dropping the request future cancels its in-flight
connect or I/O and starts no retry or detached task.

The taskless downstream composition installs one shared outer rate-limiting
decorator in front of this requester. It keys on the remote IP string without
the port, and admits four requests at once and one every 500 milliseconds. An
address is remembered until it has all its tokens again. A request that would have
to wait for longer than a second is refused at once with
`DhtRateLimitWaitError::WouldExceedDeadline`, so an address never keeps more than two places of
workers with waiting. The wait occurs before IPv4 validation and before the inner
six-second request timeout begins, matching Go's wrapper order. Clones share the
limiter; separate compositions do not. Dropping a blocked request gives its place
back, unless somebody else has asked for a later one.

A busy peer was not asked. It gets a second turn after the other peers of the
torrent, and if it is busy then too, it counts as `peer_occurrences_busy`, and not
as a failed request.

Every peer has to pass the requester's `Door` of `bitmagnet-dht`. It refuses IPv6
and each address that isn't public before there is a socket, and counts them. Only
an address that has passed gets a connection, with `TCP_NODELAY` and zero linger,
within the time for that. The requester does not
resolve DNS. Every wire write uses `write_all`, so partial writes are
completed and actual I/O failure is typed without reproducing Go's controlled
short-writer panic.

The exact 68-byte BitTorrent handshake advertises DHT and LTEP, the requested
20-byte hash, and the injected peer ID. Response validation precedence is
protocol prefix, peer LTEP support, then returned info hash. The requester
sends a canonical extension handshake advertising local `ut_metadata` ID 1,
ignores irrelevant non-extension frames while waiting for the first extension
message, and requires that message to be extension handshake ID 0. A peer's
advertised `ut_metadata` ID must be 1 through 254 and is used only for outbound
piece requests. Incoming metadata responses are filtered on the requester's
locally advertised ID 1; these IDs are directional, not interchangeable.

Framed message bodies have an inclusive ten-MiB maximum and lengths above it
are rejected before allocation. Negotiated metadata size must be positive and
strictly below ten MiB. Requests use 16-KiB piece boundaries. Responses may
arrive out of order, but each index must be in range, unique, and exactly
16 KiB except for the exact final remainder. Reject messages fail the request;
irrelevant frames and message types are ignored. A supplied `total_size` must
equal the negotiated size. A piece that comes twice fails the request, and the
last piece, which is shorter, may come before the others. Go does the same.

Extension and metadata headers use Bendy with a nesting limit of 64. Canonical
dictionary ordering, duplicate keys, integer syntax and type, missing fields,
bounds, and trailing extension-handshake objects fail closed. Unknown values
are completely consumed and must themselves be valid bounded bencode. After
exact assembly, `bitmagnet_metainfo::CheckedInfo` verifies the requested
identity against the raw dictionary before anything of it is decoded.

The strict test-only consumer pins the seven-row, 35,187-byte LF JSONL oracle
at SHA-256
`759df1c66a6501a09f8e3bda9879ecbe7c2a88cfa9d7e2d077bc263d640a51ff`.
It recursively rejects unknown fields, rejects duplicate structural and map
keys, requires explicit nullable branch keys, and pins the seven IDs,
classifications, executions, five source digests, two dependency digests,
eleven normalized AST digests, dependency lines, wire patterns, and ordered
nonclaims. Runtime replay covers exact handshakes and validation precedence,
metadata-size and extension-ID bounds, peer-ID-254 outbound requests versus
local-ID-1 inbound responses, one/16,384/16,385-byte request grouping, the
inclusive framed maximum, irrelevant and out-of-order piece traffic, malformed
piece classifications, a short last piece that comes first, a piece that comes
twice, final requested-hash parsing, a refused piece index, and the controlled
Go panic. The source row is inspection-only; it is not
upgraded to Rust runtime execution.

The standalone peer-wire fixture makes no claim of retry, logging, metrics,
DNS or hostname support, worker supervision, deployment, or production
readiness. Separate paused-time tests execute the Rust limiter, including
worker-shutdown cancellation, while the taskless composition test proves the
decorator is installed around the concrete requester. No test uses an external
peer or proves live traffic. The fixture does not prove integrated Go
forwarding from extension negotiation into piece requests, v2/hybrid parse
identity, or transport fragmentation scheduling.

### PostgreSQL lookup adapter

`PgDhtTorrentTriageLookup::new` wraps a cheap clone of an already configured,
application-owned `PgPool` and implements `DhtTorrentTriageLookup`. It neither
creates nor closes the pool, starts tasks, nor retries queries. Each query is a read
with one time limit of 60 seconds, for a connection and the answer
(`bitmagnet_db::Reader`). An empty input returns without accessing the pool.

The static query projects the six Go triage columns. It keeps source `dht` in
the `LEFT JOIN` predicate so torrents without a DHT source row remain visible,
and tests membership with `info_hash = ANY($2::bytea[])`. The input bind keeps
every occurrence in order; query result order remains unspecified. The array
bind deliberately differs from Go's dynamic `IN` SQL text and bind
cardinality, without changing membership semantics.

A second static query answers `saved_under_other_hash`. A row has the hash of
version 1 and the whole one of version 2, of which the DHT uses the first 20 bytes.
For each hash it reads one entry of the index on `info_hash_v1`, and if that is
another hash, one of the index on `info_hash_v2`: the first that is not smaller. A
test on PostgreSQL counts these reads.

SQLx rows are converted into `DhtTorrentTriageRow` with checked domain
boundaries. File status text must name a current `FilesStatus`, hashes must be
exactly 20 bytes, and non-null counts must fit `u64`. Rejecting malformed hash
lengths and negative counts is intentional fail-closed Rust hardening: Go's
scanners copy hash bytes and cast signed counts more permissively. Missing
left-joined counts and timestamp remain `None`; the worker treats a missing
timestamp as scrape-eligible, while the strict Go oracle does not cover that
nullable timestamp path. A row that can't be decoded makes the answer `Unusable`. So
does a value that PostgreSQL refuses. After any other error there is no answer.

The adapter tests freeze the exact SQL string, source and array binding model,
occurrence preservation, enum/count/hash/timestamp conversion, nullable join
values, empty-input short circuit, clone and trait-object shape, sendability,
and a closed-pool SQLx error. They are offline tests: they do not prepare or
execute the query against PostgreSQL and do not prove live array encoding,
schema compatibility, indexes or query plans, server-side cancellation, or
application pool configuration.

`DhtInfoHashTriageWorker::run` owns the worker until one typed terminal result:

- `InputClosed` means every input clone is gone and all queued input, including
  the final partial batch, was processed;
- `Shutdown { queued_dropped, batch_dropped }` means that the time was up.

A route that has closed is no reason to end: see
[the loop of a stage](#the-loop-of-a-stage). Construction starts no task. If the
future of `run` is dropped, there is no exit, but the counters are right.

## Bounded Go behavior

The Go factory creates `infoHashTriage` as a batching channel with input
capacity 100, maximum batch size 1,000, maximum wait 20 seconds, and batch
output capacity one. Its get-peers and scrape routes each have input capacity
100 and configured concurrency 200. The default scaling factor is 10, the
save-files threshold is 100, and the rescrape threshold is 30 days.

For each delivered Go batch, `runInfoHashTriage` retains the first request for
each info hash and passes first-occurrence-ordered unique hashes to the
blocking manager before accessing the database. A filter error abandons the
current batch and continues the outer loop. An empty filter result skips the
database and both output routes.

The filtered vector, including duplicates, becomes the GORM `IN` argument
list. The query selects:

- `torrents.info_hash`;
- `torrents.files_status`;
- `torrents.files_count`;
- `torrents_torrent_sources.seeders`;
- `torrents_torrent_sources.leechers`; and
- `torrents_torrent_sources.updated_at`.

It left-joins `torrents_torrent_sources` by info hash with source `dht`.
Duplicate result rows use the final row. A database error abandons the current
batch and continues the outer loop.

Each distinct filtered hash is routed to get-peers when no row exists, when
`files_status` is `no_info`, when the status is not `single` and file count is
absent, or when the status is `over_threshold` and file count is at most the
save-files threshold. For each hash, the get-peers decision precedes the scrape
decision.

Otherwise the hash is routed to scrape when either DHT swarm count is absent,
or when `updated_at` is strictly before `time.Now() - rescrapeThreshold`. Go
reads `time.Now()` for each item that reaches that final predicate. A row with
known counts and an update timestamp equal to the cutoff is not stale. All
remaining hashes are discarded.

The Go output sends select against context cancellation. The production loop
is started as a detached goroutine, has no worker join and no stats surface,
and receives from the batching output without checking the channel-open
boolean. Those lifecycle facts are source evidence, not behavior reproduced by
the Rust worker.

## Frozen Go get-peers behavior

The strict Go get-peers oracle froze the downstream stage before implementation
and now supplies source and differential evidence to the Rust consumer. With
default scaling ten, Go's get-peers input has capacity 100 and concurrency 200.
The request-metainfo input has capacity 100 and concurrency 400.
`BufferedConcurrentChannel.Run` dequeues before acquiring its
semaphore, can therefore retain one additional acquire waiter, starts detached
callbacks, does not join them, and does not check the input channel-open
boolean. The crawler starts `runGetPeers` as an unjoined goroutine and ignores
the lane's returned error.

One callback calls `GetPeers` with the shared context, queried source address,
and info hash. A query error synchronously issues one IP-and-scope keyed
`DropAddr`; the source port is excluded, the reason is exactly
`failed to get peers: <cause>`, and the wrapped cause remains identifiable. No
success-side command or route is reached. A successful response instead puts
the response ID at the queried address with `NodeResponded` before any
cancellation check, discovery fanout, or peer-presence check.

Response nodes are visited in order under one child context with a one-second
timeout. Go's cancellation arm contains an unlabeled `break` inside the
`select`, so it exits only that `select`, not the enclosing node loop. Remaining
iterations still evaluate the discovery input accessor; when cancellation and
a send are both ready, the selected arm is unspecified. The oracle records
accessor calls separately from committed deliveries and makes no deterministic
post-timeout suffix claim.

After discovery, absent or empty peer values return the exact helper error
`no peers found`; the responder put and any discovery prefix remain, while no
address drop, hash put, or metainfo handoff occurs. Of nonempty values, at most
200 are taken, in a random order and with duplicates, into both KTable hash
peers and the metainfo request. The recorder seeds the random order so that it
keeps the order of the reply.
The hash put is synchronous and precedes the cancellation-aware metainfo send,
so cancellation cannot retract the responder or hash mutations. The KTable may
later collapse peers by IP and keep the final port, while the metainfo payload
retains the whole vector.

The eight-line fixture is
`testdata/parity/dht/dht_crawler_get_peers.jsonl`, with SHA-256
`463425e58f80c5e6c5e93a2afb99d61f010565f22b8b0f86766b440ffe589464`.
It fixes one source-only row, three exact runtime rows, three deliberate
Rust-owned-shutdown-delta rows, and one Go-only lane-error row. Runtime rows
execute the actual `runGetPeers` and `requestPeersForHash` through a manual
callback lane, scripted client, tracing wrapper over the actual KTable, and
controlled discovery/metainfo inputs. The source row pins normalized AST
digests, sixteen full repository-source digests, five prerequisite-fixture
digests, six evidence commits, and eighteen nonclaims.

The generator freshness gate passed once and one hundred consecutive times;
its race-enabled focus passed ten times. `go vet`, Go formatting, manual fixture
hash verification, and diff checks also passed. These are deterministic source
and controlled-collaborator gates: they do not execute a server adapter, UDP,
DNS, a one-second wall-clock timeout, a metainfo requester, banning/blocking,
persistence, PostgreSQL, a supervisor, or an application.

## Deliberate Rust ownership and hardening deltas

Rust preserves the first-request duplicate rule, filter-before-lookup order,
filtered lookup arguments, final-row-wins lookup projection, decision matrix,
per-hash get-peers decision precedence, and strict-before staleness predicate.
It deliberately differs at the surrounding ownership boundary:

- one owned `run` future replaces the detached Go triage goroutine;
- input EOF is explicit and typed instead of permitting repeated zero-value
  batches from a closed Go output;
- batching is first-item-relative inside the worker, with no detached batcher
  and no one-batch output buffer;
- each completed or EOF-flushed batch starts a fresh delay, so there is no
  catch-up schedule;
- filtered hashes route in first-filtered order instead of Go map iteration
  order;
- the worker consumes abstract async collaborators; this crate supplies the
  SQLx lookup and persistent-manager adapters, and proves their public
  construction in an offline test, but not a live PostgreSQL or production
  application composition;
- a database that doesn't answer is asked again, and the batch waits, while Go drops
  the batch. Unusable answers are counted, drop only the current batch, and continue
  without claiming Go log delivery;
- shutdown, input EOF, and both downstream closures have typed results and
  exact suffix accounting;
- downstream sends use cancellation-safe send futures and biased shutdown;
- a foreign filter hash fails the batch closed instead of creating Go's
  zero-value request lookup; and
- the injected clock makes reached staleness checks deterministic without
  claiming Go's exact wall-clock schedule.

The Rust route queues also bound only committed queued requests. A pending
upstream send owns its request outside the input queue; closing the receiver
wakes that sender and lets it recover its own unsent request. Such external
pending requests are not part of the worker's `queued_dropped` count.

For get-peers, Rust replaces Go's detached callback lane with one owned,
bounded, joined task set. It makes EOF typed, does not dequeue Go's additional
pre-semaphore waiter, applies deterministic timeout priority, and stops a
cancelled recursive suffix instead of continuing Go's unlabeled-break loop.
Its pending query is abandoned without Go's post-cancellation table effects;
after one recursive delivery it abandons the remaining nodes, future hash put,
and future metainfo request; after `PutHash` it can abandon only the blocked
metainfo request. The guards account those owned deltas exactly. Rust stores no
Go error cause in KTable and does not reproduce the swallowed Go lane error.

Four limits are the same as Go's, and each belongs to what it limits, so that no
caller can forget it:

- `DhtClient` takes at most 200 peers of a get-peers reply, in a random order. No
  other code sees the rest.
- The worker for samples takes at most 20 new hashes of one, in a random order.
- `DhtOutboundRateLimiter` refuses a turn that would take more than 20 seconds, at
  once and without a place in the line. A query that was not sent is an answer of
  its own, `DhtAsked::NotSent`, and only `NoAnswer` drops a node. So the node stays
  in the table. The counters call it `queries_not_sent`. The hash leaves the
  crawler, as after a failed query.
- `request_first_meta_info` gives all peers of one hash five minutes together, with
  the waits for their turns. After that no other peer is asked, and the hash
  leaves as `out_of_time`, unless there was no memory for what one of the peers sent.
  A peer whose turn would come later than that fails at once.

Go counts how many peers it has asked for each hash, in the histogram
`bitmagnet_dht_crawler_peers_asked`. If nobody had the metadata, its result is the
first of these that fits: `time` if the time was up, `no_room` if there was no
memory for what one of the peers sent, `busy` if too many waited for the address of
a peer in both of its turns, and `none`. This port has the sums only. A hash whose
time was up counts as `out_of_time`, and any other as `all_peers_failed`. One for which
there was no memory counts as `all_peers_failed` also after its time was up, and in both
programs it gets another turn.

Which torrents are blocked is the same as in Go: a name of less than 8 bytes, less than
1,024 bytes in all, or a text that is no UTF-8 or has a zero byte. Three things differ:

- Go saves a torrent of version 1 if it was found by the SHA-256 of its metadata, and one
  of version 2 if it was found by the SHA-1. In the network, such a torrent has another
  hash than the one that was asked for. This port doesn't save it, and doesn't block the
  hash. It counts it under the reason `other_hash`.
- If metadata has the right hash and can't be read, Go asks the next peer. Every other
  peer has the same bytes, so this port asks nobody else.
- What can't be saved is not asked if we want it. So a hash is never blocked for metadata
  that this port may have read wrongly.

The strict consumers replay rows in which none of these limits is reached.

## Lifecycle, cancellation, and accounting

### Which hashes of a sample are looked up

`DhtTriedInfoHashes` in bitmagnet-dht decides that, and only that. A hash that went on a
short time ago doesn't go on again. With `DHT_CRAWLER_REST_FAILED_HASHES` a hash whose
lookup failed rests as well, 1, 2, 4 and then 6 hours after one more failure each, 6
hours at once if its metadata can't be read or can't be saved, and 10 minutes if too many
others waited for its peers.

How a lookup ends is made from what the stage gives back for its hash, and a stage says
nothing else about it (`src/lookup_end.rs`). Get-peers and the metadata have one table
each, from every reason to an end. A new reason doesn't compile until it has a row there.
Nothing is said of a lookup that the stop of the crawler ends, or of one for which nobody
was asked. Metadata with the right hash ends the lookup, so what the peers before it did
no longer counts. If nobody had it, and the peers have failed for different reasons, the
rules in `bitmagnet-metadata-rules` say which one counts. It is the first of these: there
was no memory for what a peer sent, the time was up, an address was too busy in both of
its turns, or none of them.

| Value | Which hashes rest |
| --- | --- |
| `none` | None. This is the default, and nothing more is remembered |
| `count` | None, but failures are remembered and counted |
| `half` | One quarter for everybody and one for the address that named them, by the last two bits of the hash |
| `all` | All, whoever names them |
| `all_by_address` | All, but only for the address that has named them |

What is remembered takes 128 MiB, however many hashes there are. If a bucket of it is
full, the hash whose rest is over first is forgotten, and is only looked up sooner.

`bitmagnet_dht_crawler_sampled_hashes_total` counts hashes of samples by group and by what
became of them, and `bitmagnet_dht_crawler_lookups_by_history_total` counts lookups by
group, earlier failures and end. Neither has a value without the setting.

This crawler still asks a node again soon if any of its hashes goes on, also one that
failed before.

### How many places the stages have

Three stages do most of the waiting: asking nodes for hashes, looking up peers, and
fetching metadata. They get their places out of one budget, `DHT_CRAWLER_PLACES`.
`src/stage_places.rs` divides it with `bitmagnet-stage-places`, for stages that need
places in the proportions 1 : 2 : 4. Those are the proportions of Go's numbers, not
measured ones. The answer is the split in whole places with the fastest brake, and the
smallest of those. So a place that would not help stays unused.

Without a budget each stage gets what Go gives it, which is 10, 20 and 40 places for
each unit of `DHT_CRAWLER_SCALING_FACTOR`.

A number for one stage replaces Go's, and the other stages keep theirs:
`DHT_CRAWLER_SAMPLE_INFOHASHES_PLACES`, `DHT_CRAWLER_GET_PEERS_PLACES` and
`DHT_CRAWLER_REQUEST_META_INFO_PLACES`.

The program refuses to start with a budget and one of these numbers, so the three never
take more than a budget that is set. It also refuses a budget of fewer than three.

The number of a stage is a `DhtStagePlaces` of that stage. It doesn't fit another one, and
only `src/stage_places.rs` makes it, besides the defaults of the two configurations.

The budget counts places, not sockets or memory. A place is taken from the moment an item
leaves the queue until its last result is handed on, so results that wait for room in the
next queue are in it. **Not in the budget:**

- the queues before the stages, and the places for pings, for finding nodes and for
  scraping. They follow the scaling factor in any case.
- the two queues before the database, with room for 1,000 each, and the batch that each of
  the two stages behind them is saving.
- what one place holds: a connection to a peer, and the metadata that it has sent so far.

### How the pipeline stops

A stop of the supervisor means that no node and no peer is asked any more
(`search.rs`). In get-peers, scrape and request-metainfo, each open question ends
at once, and one that would come later is not asked. The request is given up: it
counts under `queries_stopped` or `stopped`, and the routing table is not told
that the node failed.

Everything else goes on until its input route closes, one stage after the other:

- What a node or a peer gave before the stop goes on to the next stage. A torrent
  is saved, and a scrape too.
- A batch that is not full goes to the database as soon as its route closes, not
  when its timer ends.
- A hash that is to be blocked is blocked.

So after a stop the pipeline waits only for the database. This is not what Go
does: it cancels everything at once. `crawler_stages.spock` has the rules, and
drives the real stages.

**A stop has a limit.** `run` gets the clock as an argument, and starts it itself
when the stop begins, whether it was told to stop, or the network, the maintenance
or a stage has ended. So a crawler without a network does not stay there for good
if the database is silent too.

**When the time is up**, the supervisor tells every stage to drop what it has, and
to count it. A batch that the database is writing counts as abandoned: it may be
saved or not. The maintenance is dropped, if it is
still there. The runtime is told to stop after the stages, and has no limit of its
own: it aborts its tasks then, and does not wait for the network. The clock is
that of the program. Of 20 seconds for its stop the crawler has 15, or less if a
second signal comes. The program logs how many torrents and scrapes were not saved
(`unsaved`). It drops the whole supervisor only if that has not ended 2.5 seconds
after its time was up.

**How long a stop takes** is how long the database takes for the answers that it
gives one after the other. With every queue full that is 4 batches, and at most 6
answers if it is as slow with the v2 lookups before the batches (4 is measured, 6
is counted). So with a database that
takes longer than about 2 seconds for an answer the time can be up first. Then the
torrents and scrapes that were still queued are lost. The crawler asks for them
again when it comes across their hashes again.

For a single stage, that is the `run(shutdown)` which the rest of this section is
about. The supervisor also uses it when another stage has failed.

### The loop of a stage

No stage receives, collects batches, limits, stops or counts by itself. That is `stage.rs`, whose
documentation has the rules. A stage says what to do with a request or a batch and
where the results go.

The numbers are in a crate of their own, `bitmagnet-stage-ledger`, which has no I/O,
no tasks and no clock. Only `stage/books.rs` talks to it. It says what happens, and
can't write a number itself. A batch at work can't get into the books of another
stage: the rest of `stage.rs` can reach neither its entry nor its books. Its model `stage_ledger.spock` is proven for every number of requests.

A place of a stage does one of four things, and the books have the number of each:

- **free**: it could take more work.
- **working**: it asks a node, a peer or the database. That takes as long with more places as with
  fewer. The one exception is a wait for a free connection to the database, which nobody can tell from
  the query. Triage and the two stages that save have one place each.
- **held back**: it waits for one of the crawler's own rate limits.
- **handing on**: its work is done, and it waits for somebody else to have room. That is the next
  stage, or the maintenance, which gets the nodes that a stage has heard of.

So a stage that is held up doesn't look like one that has too few places. The books also add up how
long the places have worked, were held back and have handed on. `work_time / works_ended` is the average
time of the work alone, once the stage has run for long. A place that is dropped or panics ends its
work at that moment. The metrics `bitmagnet_dht_crawler_free_places`, `…_working_places`,
`…_held_back_places`, `…_handing_on_places`, `…_works_ended`, `…_work_seconds`, `…_held_back_seconds` and
`…_hand_on_seconds` have all of it for each `stage`. The Go crawler has no such numbers.

**How to read them.** If all places of a stage hand on, more places would not help it. There is a brake
somewhere after it, and that is a stage whose places all work or are held back. So go on from stage to
stage until you find it. If they work, it needs more places, or shorter work.

A stage whose places are all taken is not yet the brake. It can be just large enough for what arrives, and
then more places stay empty. It is the brake only if more and more waits in the queue in front of it. No
metric shows the queues yet.

This does not hold while a stage waits for the maintenance, since the brake can be there. That lasts a
second at most, because the nodes are dropped then.

If many places are held back, more places don't help much.

- **The limit** covers a request until its result is in the next route. So the
  results that wait for room there are no more than `max_inflight`.
- **The counts** are kept where a request or a result leaves the stage, whichever
  way that is. So a request is counted once by construction. A dropped call that
  blocks a hash or writes a batch is counted as such: it may have taken effect.
- **The reason.** When the work of a stage ends, it gives back what becomes of the requests that are
  left: they leave the crawler for one of its reasons, a result goes on in their place, or the stop has
  ended the work. The reasons are an enum of the stage, and the books count each. So work that ends
  without one does not compile, and a stage can't forget to count.
- **A panic** in a task closes the route, drops the other tasks as if the stage had
  been told to end, counts them, and goes on in the caller. The supervisor sees
  it and tells the other stages to end. Before, a panic counted nothing. Only the
  request that the task worked on is in no public counter: the exit has the panic.

**Triage** has two routes behind it. It says for each hash which of five ways it goes:

| Route | What becomes of the hash |
| --- | --- |
| `new` | It goes to get-peers, for its torrent. |
| `scraped` | It goes to scrape, for new counts. |
| `known` | It ends here: the database has all of it. |
| `known_other_name` | It ends here: the database has the torrent under its other hash. |
| `blocked` | It ends here: nobody may save it, and nobody is asked. |

A hash that goes on has a reason too: what the database lacks of it. It goes to get-peers if that is the torrent,
its files, their number, or the files of a torrent that had too many for the limit before. It goes to scrape
if only the counts are missing or older than the rescrape threshold. If it lacks both, get-peers comes first.

Those that end here do so as soon as that is decided. The others are sent on in order. So a hash
that waits for room in one route holds up those behind it, also the ones for the other route.

### How a stage ends early

When the time is up, `DhtInfoHashTriageWorker` drops the batch at work wherever it
waits: for the filter, the lookup, or room in a route. `queued_dropped` counts what
was in its queue. `batch_dropped` counts the hashes of the batch without a double, and
without those that are blocked, are known or have taken their route already.

If a route has closed, each hash for it is counted as `route_closed_dropped`, and
triage goes on. A route closes early only if its stage has ended by itself. Then the
supervisor ends all stages at once.

`DhtInfoHashTriageStatsHandle::snapshot` reads the books of the stage in one moment, and
triage's own counters one by one. Once the worker has ended, every hash that it took is
in exactly one of these:

```text
dequeued
  = input_duplicates_dropped
  + blocked
  + filter_failure_dropped
  + filter_contract_dropped
  + lookup_failure_dropped
  + new
  + scraped
  + known
  + shutdown_batch_dropped
  + route_closed_dropped
```

`shutdown_queued_dropped` is not among them, because triage never took those. The others
(`batches`, `filter_calls`, `filter_failures`, `filter_hashes_returned`, `lookup_calls`,
`lookup_failures` and `unknown_filtered_hashes_dropped`) count something else than
hashes that it took.

## Differential oracle and strict consumer

Go oracle commit `6aece7ac7605507aaf5ccdcc9adf2497170b071d` generated
`testdata/parity/dht/dht_crawler_info_hash_triage.jsonl`. The checked fixture's
SHA-256 is
`367bd16dbbcc5c2021446bc1246dad5b997e2ae587e1cab28652422a68d10995`.
It contains exactly seven ordered rows:

1. `production_source_factory_and_lifecycle_contract` (`SOURCE_ONLY`);
2. `dedup_filter_lookup_and_decision_matrix` (`RUNTIME_EXACT`);
3. `empty_filter_result_skips_database_and_outputs` (`RUNTIME_EXACT`);
4. `filter_error_drops_batch_and_continues` (`RUNTIME_EXACT`);
5. `database_error_drops_batch_and_continues` (`RUNTIME_EXACT`);
6. `cancellation_at_blocked_get_peers_send` (`RUNTIME_EXACT`); and
7. `cancellation_at_blocked_scrape_send` (`RUNTIME_EXACT`).

The source row binds exact SHA-256 values for fifteen live Go files:

- `internal/blocking/manager.go`:
  `7a4a3fef444b6c7e18de4332b216b3966609752f989c8ed4d1f9f5f5a229e9bb`;
- `internal/concurrency/batching_channel.go`:
  `1bef890c6494e6c91179ca9edbdc50c6a948da172add952eeb30f6080480be71`;
- `internal/concurrency/buffered_concurrent_channel.go`:
  `4be882800ec66d0c1709319fe029d61773c3f4a37bdb409e3a2f7d5d415d954c`;
- `internal/database/dao/torrents.gen.go`:
  `59dd2534bdf02f356230ba602015a1ee8f9fc55d7203660776feeab4293981a3`;
- `internal/database/dao/torrents_torrent_sources.gen.go`:
  `8efbb42ea9fa9aee021ef41528d0821600ebf703db8c76a4dc706a22e64ca31a`;
- `internal/dhtcrawler/config.go`:
  `a3a40dac688addedf02bcceda6f085e314cf2ad90d83a9fef6773aff7f4e34a3`;
- `internal/dhtcrawler/crawler.go`:
  `cdbe9ec768c909309834ba30e2329980169d0058086e10d988d0f8b8cbd88360`;
- `internal/dhtcrawler/factory.go`:
  `c21d0f76eacb3b5e8bac15bbcd8ca4d790d3c239da06b0668ca6f0c3da763d65`;
- `internal/dhtcrawler/infohash_triage.go`:
  `ba3c83e0715de79b360a6680410f9330ac39a0b056a2b227f14a424cbc103d66`;
- `internal/dhtcrawler/sample_infohashes.go`:
  `3bf0715b5c4d377a9044a474b9d5ef80425abba4967ec2f33ae14713d846b86e`;
- `internal/model/files_status_enum.go`:
  `5f723e62282dcc82e2037c96d1423f81075cddca24b14e29a544340f5650e9a0`;
- `internal/model/null.go`:
  `b9c3762d286201140c51cd3ca2630361fb35fb76464c297a37d85037d1be782d`;
- `internal/model/torrents.gen.go`:
  `3c3fb6debefdca25530b9f3cecd818e8b98817528f36ff87a76dfee79cad84e0`;
- `internal/model/torrents_torrent_sources.gen.go`:
  `a5431060dd68f51ac77aced27f4a3c1481124054bef43365d368bded4a405b41`;
  and
- `internal/protocol/id.go`:
  `2258d8a0ef4ba12175248d5845227cdc957da969038d3a5d2d26aa3354d13ce3`.

It also binds six normalized AST digests for the default config,
`crawler.nodeHasPeersForHash`, `crawler.start`, `factory.New`,
`runInfoHashTriage`, and `triageResult`, plus the exact `go.mod` and `go.sum`
entries for `github.com/DATA-DOG/go-sqlmock v1.5.2`.

The source row is not executed as Rust behavior. The other six rows drive the
actual Go `crawler.runInfoHashTriage` with manually controlled interface lanes,
a scripted blocking manager, real GORM DAO query construction over sqlmock,
and fixed observations away from the staleness boundary. Action order is
recorded as a sorted multiset because Go routes over a map.

The strict Rust consumer uses `deny_unknown_fields` on every fixture shape,
recomputes the fixture digest, requires the exact row order and
classifications, recomputes all fifteen current source digests, and checks the
six normalized AST values and sqlmock dependency lines. It independently
reconstructs every row's expected schema values before replay.

The decision-matrix replay runs the actual Rust worker over twelve dequeued
requests in two batches. It proves first-request duplicate retention, filter
and lookup calls, five get-peers actions, two scrape actions, two policy
discards, three lazy clock reads, and `InputClosed`. Its other nonzero stats are
one input duplicate, two filter calls, nine returned hashes, two suppressed
hashes, and one lookup call. The empty-filter replay reaches `InputClosed` with
two dequeued requests, two batches, two filter calls, two suppressed hashes,
and no lookup, output, or clock access.

The filter-error replay reaches `InputClosed` with two dequeued requests, two
batches, two filter calls, one filter failure, one failure-classified hash, and
one hash suppressed by the following batch. The lookup-error replay similarly
continues to `InputClosed` with two dequeued requests, two batches, two filter
calls, one returned and one suppressed hash, one lookup failure, and one
failure-classified routing hash. Every replay asserts terminal conservation.

The two cancellation replays fill the selected Rust output route to its exact
capacity, observe the target send attempt through a private test hook, then
make shutdown ready. Each proves no target commit, preservation of the
preexisting route prefix, `Shutdown { queued_dropped: 0, batch_dropped: 1 }`,
one `shutdown_batch_dropped`, and terminal conservation. The private hook is a
deterministic test seam, not public API.

The committed checkpoint passed the sixteen built-in worker tests, all seven
strict-consumer tests, the combined twenty-three-test crate suite and doctests,
the strict-consumer focus one hundred consecutive times, all-target and
all-feature `cargo check`, strict all-target and all-feature Clippy with
warnings denied, rustdoc with warnings denied, formatting checks, and diff
whitespace checks.

The PostgreSQL adapter checkpoint passed all seven focused adapter tests, the
combined thirty-test crate suite and doctests in release mode, all-target and
all-feature `cargo check`, strict all-target and all-feature Clippy with
warnings denied, rustdoc with warnings denied, formatting checks, and diff
whitespace checks. Those gates use no live PostgreSQL instance.

## Frozen Go scrape behavior

Go oracle checkpoint `c6b365ab0a62000351baf76ec78cfca38506b5ee`
generated `testdata/parity/dht/dht_crawler_scrape.jsonl` with SHA-256
`6f0cb31dc46acb3b47d50c0d751e1a29bf9bc4d07435c9547a021c7f10d99029`.
It contains exactly eight ordered rows:

1. `production_source_factory_and_lifecycle_contract` (`SOURCE_ONLY`) pins the
   production worker, factory, shared context, channel, dependency, and
   prerequisite source contract without executing a runtime row;
2. `scrape_error_drops_request_ip_and_preserves_cause` (`RUNTIME_EXACT`) freezes
   the wrapped error identity and exact reason plus the request-IP-and-scope
   `DropAddr`, with no discovery or persistence handoff;
3. `success_present_empty_filters_ignores_values_and_hands_off_raw_blooms`
   (`RUNTIME_EXACT`) freezes responder `PutNode`, ignored peer values, and one
   raw present-empty seeders/peers handoff;
4. `success_preserves_node_order_and_bloom_direction_before_persist`
   (`RUNTIME_EXACT`) freezes responder-first ordering, distinct Bloom
   directions, and discovery order with the exact duplicate sequence first,
   second, first before one raw handoff;
5. `cancelled_before_client_return_still_puts_responder_but_abandons_fanout_and_persist`
   (`RUNTIME_WITH_OWNED_SHUTDOWN_DELTA`) retains the responder put and recorded
   eager route-accessor calls but commits no discovery or persistence output;
6. `cancel_after_one_discovery_retains_prefix_but_abandons_suffix_and_persist`
   (`RUNTIME_WITH_OWNED_SHUTDOWN_DELTA`) retains exactly the first discovery,
   records the eagerly evaluated suffix and persistence accessors, and commits
   neither the discovery suffix nor persistence handoff;
7. `cancellation_when_persist_send_is_unavailable_keeps_table_and_discovery_prefix`
   (`RUNTIME_WITH_OWNED_SHUTDOWN_DELTA`) retains the responder and complete
   discovery prefix, evaluates `persistSources.In()` while its unbuffered send
   is unavailable, cancels during that eager operand, and commits no
   persistence request; and
8. `lane_error_is_swallowed` (`GO_ONLY_LANE`) freezes `runScrape` returning
   after its manual input lane errors without invoking a callback.

Each production callback calls `GetPeersScrape` with the shared context and
the request address and info hash. An error applies one request-IP-and-numeric-
scope `DropAddr` without the port, using the exact reason
`failed to get peers from p: <cause>` while preserving the wrapped cause.
Success first applies `PutNode` with the response ID at the original request
address and `NodeResponded`, before any cancellation check, and ignores every
response `Values` item. It then visits response nodes in order, including
duplicates, under one configured one-second child context. The unlabeled
`break` exits only the `select`, so cancellation still scans the suffix and
eagerly evaluates each discovery `In()` accessor; ready send/cancellation ties
remain unspecified. After all discovery attempts, the raw handoff retains the
original request, maps `BfSeeders` to BFsd and `BfPeers` to BFpe, and eagerly
evaluates `persistSources.In()`.

Row seven proves eager persistence-accessor evaluation and zero delivery while
the unbuffered send is unavailable. It does not prove elapsed blocked-send
time or a particular ready-select winner.

The source row pins 21 normalized AST digests, 18 source-file digests, seven
prerequisite fixture digests, the Bloom dependency lines from `go.mod` and
`go.sum`, and the evidence commits. At default scaling it records Go scrape
input capacity 100 and callback concurrency 200; discovered-node input
capacity 1,000 with maximum batch size ten, configured 10 ms interval, and
output capacity one; and raw persist-sources input capacity 1,000 with maximum
batch size 1,000, configured 60-second interval, and output capacity one. No
batching-ticker schedule or delivery is runtime-proven. Go dequeues before
acquiring its semaphore, can retain one acquire waiter beyond input capacity
plus callback concurrency, starts detached callbacks, and does not join them.
`crawler.start` starts its worker detached, waits only for `stopped`, defers
shared-context cancellation, and joins neither the worker nor callbacks. The
source row also freezes Go's unchecked closed-input loop as source evidence
rather than executing it.

Runtime rows execute actual Go `runScrape` and `requestScrape` through a
manual callback lane, scripted client, tracing wrapper over an actual KTable,
and controlled discovery and raw persist-sources inputs. They do not execute
`runPersistSources`. No UDP, DNS, live DHT, PostgreSQL, model conversion, or
database writer participates.

The generator freshness test passed once and in 100 consecutive runs, its race
focus passed ten consecutive runs, and `go vet ./internal/dhtcrawler` passed at
the oracle checkpoint.

## Frozen Go source-persistence behavior

Go oracle checkpoint `445385c62be25e221dfb8b8f3efe9a25abd0b364`
generated `testdata/parity/dht/dht_crawler_persist_sources.jsonl` with
SHA-256
`ca4b89cfa7737c5875b3ed41f6eb9c694be1e31ad859e8330255e9158362d9db`.
It contains exactly four ordered, recursively strict-ready rows:

1. `production_source_factory_batcher_lifecycle_model_sql_and_schema_contract`
   (`SOURCE_ONLY`) pins the production factory, batching channel, crawler
   lifecycle, worker loop, model conversion, repository SQL, migrations, Bloom
   dependency, and prerequisite fixture source contracts without executing any
   of them;
2. `empty_and_directional_filters_project_valid_counts_null_optionals_and_bloom_direction`
   (`RUNTIME_EXACT`) calls actual Go `bloom.FromScrape`,
   `BloomFilter.ApproximatedSize`, and `createTorrentSourceModel` for an empty
   filter pair and an asymmetric pair. The empty pair produces valid zero
   seeders and leechers. The asymmetric pair maps BFsd to one seeder and BFpe
   directly to two leechers without subtracting seeders;
3. `one_bit_hash_collision_rounds_half_up_to_one_while_truncation_would_be_zero`
   (`RUNTIME_EXACT`) feeds raw IPv4 bytes `0a0002ae`, whose two BEP-33 hash
   indexes collide into one set bit. The finite unrounded size is approximately
   `0.500122`, so the pinned `bits-and-blooms` round-half-up projection produces
   one seeder where truncation would produce zero; and
4. `ordered_duplicate_batch_first_occurrence_wins_in_first_unique_order`
   (`RUNTIME_EXACT_TEST_HARNESS`) runs a controlled, source-pinned copy of the
   first-occurrence loop over five inputs. Hashes ending `0b`, `0c`, `0b`,
   `0d`, `0c` yield actual converter calls and models in `0b`, `0c`, `0d`
   order; conflicting later nodes and Bloom filters for the duplicate hashes are
   discarded. This row is a test harness, not execution of
   `runPersistSources`.

Every runtime model uses source `dht`, retains the original 20-byte info hash,
sets `seen_count = 1`, and creates valid nullable seeders and leechers from the
rounded BFsd and BFpe estimates. `import_id` and `published_at` remain invalid,
the model timestamps remain zero before repository construction, and the source
node and raw Bloom filters are not retained in the model. Runtime rows record
the exact 256-byte-filter SHA-256 values and explicitly record that
`runPersistSources` was not executed.

The source row freezes the hard-coded production persist-sources input capacity
1,000, maximum batch size 1,000, configured 60-second interval, and output
capacity one; these are not crawler configuration fields. The generic batcher
flushes at the maximum size or a nonempty ticker observation, starts its ticker
at construction, resets it after a flush, blocks on output delivery, and has no
context. Its unlabeled `break` on closed input exits only the `select`, so the
closed input spins without reaching the deferred output close. The writer reads
the output without checking its open boolean. These batching and closed-lane
facts are source evidence only.

`crawler.start` launches `runPersistSources` detached, waits only for `stopped`,
and cancels the shared context after that wait; stop does not close or drain the
batcher and joins neither worker nor batcher. The source-pinned worker loop
deduplicates by `protocol.ID`, preserves first-unique order, logs and skips a
conversion error even though the current conversion always returns nil, calls
the repository for an empty model slice, logs repository errors and continues,
and neither retries nor requeues. Its success metric label is
`TorrentsTorrentSource` and counts prepared unique models, not rows actually
inserted, updated, or committed.

The repository source contract chunks prepared models at exactly 100 with eight
arguments per row and one `time.Now()` value per invocation. It has no explicit
transaction. Its `WHERE EXISTS` silently skips hashes without a parent torrent.
Conflict target `(info_hash, source)` replaces `seeders`, `leechers`,
`published_at`, and `updated_at`, preserves `created_at` and `import_id`, and
increments existing `seen_count` by exactly one. The first failed `Exec` stops
later chunks without retry or requeue; earlier chunks can already have
committed. The pinned schema keeps primary key `(source, info_hash)`, nullable
integer seeders and leechers, nullable import and publication fields, nonnull
timestamps, and nonnull integer `seen_count` defaulting to one. The earlier raw
BFsd and BFpe database columns have been removed.

The source row pins normalized AST digests, production-source and migration
digests, exact `bits-and-blooms/bloom/v3 v3.7.0` module and checksum lines, and
the scrape and Bloom prerequisite fixture digests. The generator encodes
deterministic LF-only JSONL with a final LF, recursively strict-decodes every
row with unknown fields denied, and pins the complete fixture SHA. Its focused
freshness test passed once and in 100 consecutive runs; the crawler and Bloom
package tests, crawler `go vet`, formatting, and diff checks also passed at the
oracle checkpoint.

No Go runtime row executes `runPersistSources`, `persistScrapedTorrentSources`, a
batching goroutine or ticker, `time.Now`, logging, metrics, shutdown lifecycle,
or PostgreSQL. The fixture therefore does not claim live SQL execution, schema
compatibility, query plans, locking, affected-row counts, transactions,
server-side cancellation, actual partial commits, or database durability. It
also does not claim ready-select winners, scheduling, fairness, total retention,
closed-lane runtime behavior, exact elapsed timing, concurrent Bloom mutation,
all-ones or other nonfinite `ApproximatedSize` projection, upstream DHT behavior,
or production supervision, deployment, and readiness. The source row's
Rust-absence nonclaim recorded the strict consumer, source-persistence worker,
repository seam, PostgreSQL adapter, application wiring, stats, and shutdown
contract as absent at the Go-oracle checkpoint. That historical statement
remains a fact about commits
`445385c62be25e221dfb8b8f3efe9a25abd0b364` and
`ad4b62c4d699fb6cd601f69fe289d00c2574f2da`; the later Rust checkpoints provide
the separate worker, strict replay, typed outcome, and offline adapter evidence
documented above. They do not retroactively execute Go `runPersistSources`.

## Frozen Go request-metainfo behavior

Go oracle checkpoint `2f1f7c7292b749b8ef8af3aae6bf1214d2d26651`
generated `testdata/parity/dht/dht_crawler_request_meta_info.jsonl` with
SHA-256
`89e490e0939cd6750be735590cd47a2eb796ba031677e3f873845a942f8a3edf`.
It contains exactly eight ordered rows:

1. `production_source_factory_and_lifecycle_contract` (`SOURCE_ONLY`) pins the
   production worker, factory, route, requester, banning, blocking, and
   persistence-input source contract without executing a runtime row;
2. `zero_peers_returns_nil_error_and_emits_zero_parsed_info`
   (`RUNTIME_WITH_OWNED_SHUTDOWN_DELTA`) freezes Go's empty `errors.Join`
   result and resulting zero-valued parsed-info handoff as a bug that the owned
   Rust worker deliberately hardens by dropping rather than reproducing;
3. `ordered_duplicate_peers_fail_through_to_first_allowed_hybrid_success`
   (`RUNTIME_EXACT`) freezes sequential duplicate attempts, failure
   fallthrough, first allowed success, and exact original-route plus parsed
   v1/v2 hybrid identity in one persistence-input handoff;
4. `all_peer_failures_join_in_attempt_order_and_preserve_causes`
   (`RUNTIME_EXACT`) calls `doRequestMetaInfo` directly and freezes the joined
   error text in peer-attempt order plus `errors.Is` identity for every cause;
5. `banned_success_invokes_block_hash_false_ignores_block_error_stops_and_emits_none`
   (`RUNTIME_EXACT`) freezes the actual combined default banning checker
   reporting short name, small size, and invalid UTF-8; one
   `Block(ctx, [hash], false)` call; ignored block failure; no later peer; and
   no persistence-input handoff;
6. `cancellation_during_first_request_asks_no_other_peer`
   (`RUNTIME_WITH_OWNED_SHUTDOWN_DELTA`) freezes Go asking no other peer after
   the pending first request returns `context.Canceled`;
7. `cancelled_before_scripted_success_still_checks_ban_and_eagerly_evaluates_unavailable_persist_in`
   (`RUNTIME_WITH_OWNED_SHUTDOWN_DELTA`) freezes a first request that succeeds
   although the context was cancelled meanwhile: Go still runs the banning
   check, eagerly evaluates `persistTorrents.In()`, and delivers nothing while
   the unbuffered send is unavailable; and
8. `lane_error_is_swallowed` (`GO_ONLY_LANE`) freezes `runRequestMetaInfo`
   returning after its manual input lane errors without invoking a callback.

`doRequestMetaInfo` attempts peers sequentially in input order, including
duplicates, and passes the original hash and exact peer address to every
requester call, with a context that ends with the shared callback context and
after five minutes for all peers of the hash together. It asks no other peer
once that context has ended. Request failures fall through. The first request
success is checked for banning and, if allowed, returned immediately;
remaining peers are not attempted. If banning fails, Go calls
`Block(ctx, []protocol.ID{hash}, false)`, ignores that call's error, returns the
ban error, and stops. The `false` argument disables an explicit flush request;
it does not prove that the real manager avoids a flush when its independent
`shouldFlush` policy is true.

When every requester attempt fails, `errors.Join` retains failure order and
cause identity. With zero peers, `errors.Join` over the empty slice is `nil`,
so the worker treats the zero response as success and offers a handoff with
zero `ParsedInfo`. After a non-error result, the worker's output `select`
eagerly evaluates `persistTorrents.In()` and races that send against the shared
context. The fixture records the accessor call and unavailable-send outcome,
but does not choose a winner for an equal-ready select.

The hybrid row loads the pinned torrent fixture and executes the actual
`ParseMetaInfoBytes` verifier before scripting its requester response. It pins
the v1 identity
`631a31dd0a46257d5078c0dee4e66e26f73e42ac`, full v2 identity
`d8dd32ac93357c368556af3ac1d95c9d76bd0dff6fa9833ecdac3d53134efabb`,
metadata version two, and parsed name. It does not execute a TCP requester or
wire exchange.

The source row pins 20 normalized AST digests, 16 source-file digests, four
prerequisite fixture digests, six full evidence commits, and 17 explicit
nonclaims. At default scaling it records request-metainfo input capacity 100,
callback concurrency 400, and persist-torrents input capacity 1,000 with
maximum batch size 1,000, configured 60-second interval, and output capacity
one. Go dequeues before semaphore acquisition, can retain one acquire waiter
beyond input capacity plus callback concurrency, starts detached callbacks,
and does not join them. `crawler.start` starts the worker detached, waits only
for `stopped`, defers shared-context cancellation, and joins neither the worker
nor callbacks. Its unchecked closed-input loop is source-only evidence; it is
not executed by the oracle.

Runtime rows execute actual Go `runRequestMetaInfo` or `doRequestMetaInfo`
through a manual callback lane, scripted requester and blocking manager, and
controlled persistence input. Separately, hybrid fixture setup executes the
actual parser, while the banned runtime row wraps the actual default combined
banning checker. They do not execute `runPersistTorrents`, TCP, DNS, live
networking, PostgreSQL, model conversion, database writes, or nonempty
blocking-manager persistence. The generator freshness test passed once and in
100 consecutive runs, its race focus passed ten consecutive runs, and
`go vet ./internal/dhtcrawler` passed at the oracle checkpoint.

### Strict Rust request-metainfo consumer

The strict consumer recursively rejects unknown JSON fields, pins the exact
fixture SHA-256, final LF, eight-row order and IDs, and the one source-only,
three runtime-exact, three owned-shutdown-delta, and one Go-only-lane class
partition. It also pins all 20 normalized AST digests, 16 source-file digests,
four prerequisite fixture digests, six evidence commits, and the source row's
17 ordered nonclaims; it separately pins 17 Rust nonclaims. Exact source,
prerequisite, and evidence maps and both ordered nonclaim vectors must match;
extra, missing, reordered, or duplicated entries fail closed.

The six Rust runtime rows exercise the actual owned worker or its private
ordered-attempt seam, the real typed routes, the actual Rust parser, and the
rules for metadata:

1. row two proves the empty-peer hardening drop and absence of a zero
   `ParsedInfo` handoff;
2. row three parses the pinned hybrid torrent and reproduces ordered duplicate
   failures, scoped IPv6 identity, first success, skipped suffix, exact event
   order, original route identity, parsed v1/v2 identity, and route EOF;
3. row four reproduces ordered all-failure display and every original error
   identity, then proves the worker's local all-failed drop and terminal stats;
4. row five parses raw invalid-name bytes, reproduces the exact short-name,
   small-size, and invalid-UTF-8 default ban, blocks the original requested hash
   with `false`, ignores the scripted block error, and emits no output;
5. row six cancels actual owned work during the pending first request, proving
   that Rust drops the current and remaining suffix, as Go does; and
6. row seven fills the real 1,000-slot torrent route, reaches its actual blocked
   send, and proves shutdown cancellation preserves the committed prefix while
   the pending persistence request never commits.

Row seven is deliberately a conceptual mapping from Go's unavailable-output
observation to owned Rust output cancellation; it is not an exact replay of
Go's peer sequence. Row eight partitions Go's swallowed manual-lane error from
Rust's typed `InputClosed` behavior and does not claim that the latter is a Go
runtime result. The source-only row is never executed as Rust runtime behavior.

Go records its banning check as an event of its own, `ban_check:1`. Here the check belongs
to the parser, so the consumer takes that event out of Go's list before it compares.

The banned row's scripted parsed v1 hash
`80b26192d4afd1a76f8a52d1899bc59af904c0b8` intentionally differs from its
requested hash ending in `00cc`. It proves worker routing and blocking identity,
not end-to-end requester hash verification. Go's `U+FFFD` is only the lossy
JSON display projection; Rust retains the original raw `0xff` name byte.
Go passes `flush = false` there. Rust has no such argument: a block is committed
when it returns.

The nine focused strict-consumer tests passed in 100 consecutive runs. The
current Go generator freshness test regenerated the same fixture SHA, and the
full crawler suite contained 125 passing unit tests plus the concrete
composition integration test. Strict Clippy, rustdoc, formatting, and diff
checks passed at the consumer checkpoint. This evidence uses only pinned
fixtures, scripted collaborators, and in-memory routes.

## Evidence boundaries and nonclaims

The triage Go fixture does not claim map iteration, SQL result, or downstream
delivery order; the exact rescrape boundary or wall-clock schedule; a live
PostgreSQL schema, plan, indexes, transactions, or result order; production
blocking-filter state, buffering, or flushes; production batching timer, input
close, or output close behavior; downstream callback concurrency or
completion; select-tie resolution, fairness, or side effects beyond the
recorded lane-access observation; log delivery; total work retention,
throughput, or backpressure; closed Go triage-output behavior; live network or
external-service behavior; upstream proof that the responding node has peers
for a sampled hash; ignore-hash provenance; or any Rust API, stats,
supervision, application, deployment, or production-readiness fact.

The Rust consumers, workers, PostgreSQL adapters, blocked-torrents adapter, and
offline composition test do not claim exact Go map, SQL-result, or delivery
order; exact Go SQL text or bind cardinality where a documented Rust adapter
delta applies; exact Go wall-clock values or per-item `time.Now()` schedule;
live PostgreSQL array encoding, schema compatibility, indexes, query plans,
server-side cancellation, transaction or rollback execution, retries,
statement timeouts, or pool configuration; a live persistent production
blocking Bloom state; Go's detached batcher
timing, output boundary, or close behavior; production scraped-source
persistence or metainfo processing; Go select ties, eager lane operands, or
fairness; Go logging; cross-route retention or waiter fairness; closed Go
output behavior; live DHT traffic; upstream sample provenance; concurrent
upstream pending-send drain accounting; supervisor/application/deployment
wiring; or production readiness.

The get-peers strict consumer executes its six runtime rows through the actual
Rust worker core. Rows two through four reproduce the bounded Go command and
handoff observations; rows five through seven freeze the deliberate owned
shutdown deltas. The source-only row and Go-only lane-error row are not Rust
runtime behaviors. The source row's pinned
`Rust_public_API_or_owned_task_lifecycle_no_Rust_consumer_exists_in_this_slice`
nonclaim describes the earlier Go-oracle checkpoint, not the current
repository.

The get-peers fixture and consumer do not claim Go ready-select winners or
eager-operand side effects; callback scheduling or completion order; semaphore
or channel fairness; closed Go input execution; callback joining; actual
elapsed one-second timing; send-to-closed Go-channel behavior; exact
`NodeResponded` timestamps; KTable iteration, eviction, or internal layout;
opaque Go node-option identity or a stored Rust error cause; live DNS, UDP,
DHT, client, or wire behavior; downstream discovery processing; metainfo
requesting, banning, blocking, or persistence; torrent-source database or
nonempty durability behavior; production throughput, retention, or waiter
fairness; application supervision, deployment, or readiness; arbitrary textual
IPv6 zones beyond numeric scopes; Go lane-error semantics; or concurrent
external pending-send accounting.

The scrape strict consumer executes its six runtime rows through the actual
Rust worker core. Rows two through four reproduce the bounded command,
discovery, ignored-peer, and raw-filter handoff observations. Rows five through
seven freeze the deliberate owned-shutdown deltas with exact terminal and stats
accounting. The source-only row and Go-only lane-error row are not Rust runtime
behaviors. The source row's historical no-Rust-consumer nonclaim describes the
Go-oracle checkpoint, not the current repository.

The Rust consumer does not reproduce exact Go ready-select winners or eager
operand effects. The Go fixture freezes only the recorded `In()` accessor call
counts and claims no arbitrary operand side effects beyond them; neither
surface claims production callback scheduling or completion order, semaphore
fairness, closed-input execution, or callback joining. They also do not claim
actual elapsed one-second timing; send-to-closed Go-channel behavior; exact
`NodeResponded` timestamps; KTable iteration, eviction, or internal layout;
opaque Go node-option identity or Rust storage of the Go error cause; Bloom
capacity, hash count, set-bit count, or `ApproximatedSize` runtime assertions;
high-density `ApproximatedSize` projection before the database persistence
writer; live DNS, UDP, DHT, client, or wire behavior; downstream discovered-node
processing; `runPersistSources` batching, deduplication, model conversion, or
database behavior; torrent-source database or nonempty durability behavior;
production throughput, total retention, or waiter fairness; application
supervision, deployment, or readiness; arbitrary textual IPv6 zones beyond
numeric scopes; Go lane-error semantics in the owned Rust route; or concurrent
external pending-send accounting beyond prequeued fixture inputs. Runtime
handoffs assert exact raw 256-byte Bloom identity and direction only.

The source-persistence strict consumer executes rows two through four through
the actual owned Rust worker and public route/writer boundaries. Row one is
source-only. Rows two and three are exact runtime model-projection cases; row
four uses Go's controlled duplicate harness as source evidence and proves the
corresponding Rust first-occurrence behavior through the actual worker. The
consumer pins every source, prerequisite, AST, dependency, execution-partition,
and nonclaim field, but it does not execute Go `runPersistSources`, a Go batcher
or ticker, either repository implementation, SQLx, or PostgreSQL. Its pinned
no-concrete-PostgreSQL-writer statement describes the strict replay's injected
test scope, not the current repository, which now contains the separate
`PgDhtSourceBatchWriter` checkpoint.

The owned worker deliberately replaces Go's detached, context-free batcher and
writer loop with one first-item-relative future, typed EOF, biased shutdown,
exact terminal accounting, and distinct rejection, outcome-unknown, and
cancellation-abandonment classifications. The PostgreSQL writer deliberately
replaces Go's nontransactional eight-bind chunks with one transaction,
four-bind direct-`bytea` chunks, and transaction-stable `CURRENT_TIMESTAMP`.
Those are Rust ownership and hardening deltas, not claims that the Go runtime
behaves the same way.

Neither the source-persistence fixture, consumer, worker tests, nor adapter
tests claim live PostgreSQL codecs, schema, constraints, plans, locking,
affected-row counts, rollback, commit acknowledgement, durability, or
cancellation. They also do not claim actual Go `runPersistSources`, batcher
ticks or closed-lane execution, log or metric delivery, production throughput,
application construction, pipeline supervision, deployment, or readiness.

The request-metainfo strict consumer executes six owned Rust rows. Rows two
through five prove the bounded hardening, ordering, parsed identity, default
policy, blocking, and handoff observations described above. Rows six and seven
freeze deliberate owned-shutdown deltas with exact terminal and stats
accounting; row seven remains a conceptual owned-output cancellation mapping,
not an exact Go peer-sequence replay. The source-only and Go-only lane rows are
not Rust runtime behaviors. The source row's pinned
`Rust_public_API_or_owned_task_lifecycle_no_Rust_consumer_exists_in_this_slice`
nonclaim is historical evidence about the earlier Go-oracle checkpoint, not
the current repository.

Neither fixture nor Rust consumer claims exact Go ready-select winners or
eager-operand side effects beyond the recorded input accessor; Go callback
scheduling or completion order; semaphore or channel fairness; closed Go input
execution; callback joining; send-to-closed Go-channel behavior; production
throughput, total retention, or waiter fairness; arbitrary textual IPv6 zones
beyond numeric scope; or concurrent external pending-send accounting outside
the fixture's prequeued inputs. Rust's typed input EOF does not reproduce Go's
manual lane-error semantics.

The strict torrent-persistence fixture consumer does not execute the separate
Rust planner; the planner's own tests replay the fixture's parsed models,
deduplication matrix, and classifier job evidence without upgrading the Go
oracle's runtime nonclaims.

The request-metainfo worker fixture and worker consumer do not themselves
execute the separate concrete peer-wire requester. The peer-wire requester's
own strict consumer uses deterministic in-memory streams and likewise does not
claim a live remote-peer TCP exchange, production connection success, or
application wiring. It does execute final requested-hash verification;
neither fixture upgrades that bounded replay into a deployment claim. They
also do not claim
production banning behavior beyond the frozen default-checker row; real
blocking-manager buffering, Bloom state, policy flush, database, or durability;
`runPersistTorrents` batching, deduplication, model conversion, or database
behavior; batching ticks, logs, metrics, or persisted-counter delivery; or
application supervision, deployment, or production readiness. The scripted
banned-row hash mismatch, raw-byte versus lossy `U+FFFD` distinction, and row
seven's conceptual mapping remain explicit nonclaims rather than gaps hidden by
the runtime assertions.

The Go oracles have no live PostgreSQL, network, DNS, UDP, DHT, or deployment
dependency. Passing them establishes the bounded source and controlled
Go-oracle contracts only. The implemented strict Rust consumers for the four
network-facing owned workers plus the source-persistence worker separately
establish the bounded deterministic replays and deliberate deltas documented
above. No gate alone establishes production composition or readiness.

## Pending integration

The following remain deliberately outside this checkpoint:

- broader disposable-Goose-schema integration for the complete graph. Exact
  Goose-36 admission, one wrong requested head, and the torrent writer are
  covered. Missing and reapplied head admission; every remaining adapter; further
  constraints and triggers; query plans, statement auditing, and durability remain
  unproven;
- a time limit for a save whose connection is dead but not closed. The worker waits
  for it;
- a torrent that was rejected stays in the filter of known hashes until the program
  restarts, so it isn't asked for again before;
- live process validation for the source executable's environment-only database
  loading, eager pool creation, signal and bounded-timeout policy, HTTP
  liveness/readiness/diagnostics, metrics, pool-close ownership, and abnormal
  worker, runtime, or cancelled-start outcomes;
- live peer-wire, DNS, UDP, throughput, backpressure, and shutdown-soak
  validation of the complete constructed graph;
- a producer-side `closed()` waiter on the typed triage input route;
- image and deployment admission, dedicated network identity and policy,
  replicas-zero rollback rehearsal, fresh backup and isolated restore proof,
  live traffic, rollout, migration, or operational readiness.

The library start seam now transfers the runtime's unique discovery receiver,
one recovered discovery sender, the original root-triage input, its unique
receiver, every internal route capability, all six workers, and one shared
`PgBlockedTorrents` into the existing staged supervisor. On success no route
producer clone escapes through its sender-free stats and lifecycle handles.
The supervisor still does no worker work until `run` is polled. The separate
application crate now provides one source-level writer executable, but there is
no deployment object, image admission, live-database gate result, restore proof,
or production call site. Source-level process composition must not be described
as activation or takeover readiness.
