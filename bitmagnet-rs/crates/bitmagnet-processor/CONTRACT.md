# Lane P — processor orchestration + write-shadow

Owns processor orchestration: wiring Lane Q (queue), Lane R (release parse),
and Lane C (classifier) into the full processing path, and the write-shadow
strategy (the Go processor's write-set, the shadow mechanism, bounded
resource caps, fail-open safety semantics, and the operating-rule cutover).
The write-shadow design was reviewed and approved on 2026-07-17, including the
archived-payload mirror amendment. See the frozen contract before implementing
the remaining runtime.

Contract: [`docs/dev/rust-rewrite/phase3-contracts.md`](../../../docs/dev/rust-rewrite/phase3-contracts.md) §5 (FULL write-shadow strategy); orchestration also draws on §4 (summary-write) and §1 (queue).

## Rights in the database

The worker needs these rights and no others. When it starts, it compares its role with
`testdata/roles/process_torrent.sql` (`bitmagnet_db::check_rights`). If one is missing, it takes no job,
and ends with a list of all that are. The drivers of `docs/dev/rust-rewrite/spec/` run it
with a role that has exactly them, from the same file, so a statement that needs one more fails there. Whoever deploys the worker can take the list from here or from that
file.

| Object | Rights | Path / why retained |
| --- | --- | --- |
| `public` (schema) | `USAGE` | resolve tables and functions in `public` |
| `goose_db_version` | `SELECT` | startup schema-head check (`read_goose_applied_head`) |
| `queue_jobs` | `SELECT`, `INSERT`, `UPDATE (status, retries, ran_at, error, run_after)` | claim (`FOR UPDATE SKIP LOCKED`), settlement (`processed` / `retry` / `failed`), and split child enqueue via `ensure_process_torrent_jobs` (`due_now => false`). Lacks `DELETE`, `TRUNCATE`, and `UPDATE (queue, payload, fingerprint, max_retries, priority)`, so PostgreSQL refuses job deletion and `due_now` retry resets (`42501`). |
| `queue_job_start(text, uuid)`, `queue_job_start_undone(text, uuid)`, `queue_job_start_settled(text)`, `queue_job_lost_claim(text)`, `queue_job_pause(text, bigint)` | `EXECUTE` | migration-46 `SECURITY DEFINER` lost-claim notes scoped strictly to `queue = 'process_torrent'`; the role has no direct privileges on `queue_job_starts` or internal `queue_job_*_for` helpers |
| `torrents` | `SELECT`, `DELETE`, `UPDATE (updated_at)` | loader hydration, versioned row locks (`FOR NO KEY UPDATE` / `FOR UPDATE`, for which PostgreSQL requires `UPDATE` on at least one column), and whole-torrent deletions (`ON DELETE CASCADE`) |
| `torrent_hints` | `SELECT`, `UPDATE (updated_at)` | loader hydration and deletion/version lock (`UPDATE` on one column for `FOR UPDATE`) |
| `deleted_torrents` | `SELECT (info_hash)`, `INSERT (info_hash, deleted_at)`, `UPDATE (deleted_at)` | `record_torrent_deletion()` trigger on `torrents` runs with the deleting role's rights |
| `torrents_torrent_sources` | `SELECT`, `UPDATE (updated_at)` | seeders/leechers/publication projection and deletion lock (`UPDATE` on one column for `FOR UPDATE`) |
| `torrent_contents` | `SELECT`, `INSERT`, `DELETE`, and `UPDATE` of all but `id`, `info_hash`, `created_at` and `published_at` | classification upserts (`upsert_torrent_contents`) and stale-classification cleanup (`DELETE FROM torrent_contents WHERE id = ANY($1) AND info_hash = ANY($2)` in `persist.rs` when reclassification changes a torrent's generated `torrent_contents.id`, e.g. `audiobook` -> `movie:tmdb:...`) |
| `content` | `SELECT`, `INSERT`, and `UPDATE` of all but `type`, `source`, `id` and `created_at` | local search and attached-content upserts |
| `content_attributes`, `content_collections`, `content_collections_content` | `SELECT`, `INSERT` | hydrated content associations and additive upserts |
| `bloom_filters` | `SELECT (key, oid)`; plus `INSERT`, `UPDATE (oid, updated_at)` while no large-object filter exists yet | blocking deleted hashes (`bitmagnet-blocking`): `INSERT` creates the row on an empty table, and `UPDATE (oid, updated_at)` populates `oid` when a pre-existing `bloom_filters` row has `oid IS NULL` (migration 20 compatibility). Once a non-null `oid` exists, the worker never writes `bloom_filters` and `check_rights` accepts roles without `INSERT`/`UPDATE` on `bloom_filters` as long as they hold `SELECT, UPDATE ON LARGE OBJECT <oid>`. |

The `process_torrent` worker's Prometheus metrics are in-process counters and require no additional
database privileges. The built-in classifier adds no tags (`torrent_tags` requires no grant); a
custom workflow that does would need `INSERT` on `torrent_tags`.

Three test gates hold this contract on a freshly migrated PostgreSQL database:
- `worker_pg::rights::the_worker_needs_all_its_rights_and_no_more` exercises the real worker (including
  stale `torrent_contents` deletion and both empty-table `INSERT` and `NULL`-oid `UPDATE` on
  `bloom_filters`), compares expected privileges with effective PostgreSQL grants, revokes each grant
  one by one, and verifies that extra grants fail.
- `worker_pg::start::the_program_takes_no_job_without_its_rights_on_the_filter` verifies startup
  refusal when large-object or function grants are missing, and compatibility when `INSERT`/`UPDATE`
  on `bloom_filters` are revoked after the large object exists.
- `queue_pg::rights::a_worker_is_refused_what_is_not_its_own` verifies unauthorized operations fail
  with SQLSTATE `42501` or capability error `P0002`.

### Detecting grant drift in deployment (read-only)

To detect missing or extra grants in a live deployment without performing any `GRANT` or `REVOKE`,
run these read-only catalog queries against the deployment database and diff the output against a
freshly migrated test database initialized with `testdata/roles/process_torrent.sql` (and
`testdata/roles/process_torrent_batch.sql` for function ownership). Replace `'WORKER'` with the
deployed role name:

```sql
-- 1. Effective table, column, and function ACLs (same catalog logic as testdata/roles/rights.sql).
SELECT coalesce(c.relname, p.oid::regprocedure::text) AS on_what, a.attname AS "column",
       acl.privilege_type
FROM (SELECT 'pg_class'::regclass AS class, oid, 0 AS attnum, relacl AS acl FROM pg_class
      UNION ALL SELECT 'pg_class'::regclass, attrelid, attnum, attacl FROM pg_attribute
      UNION ALL SELECT 'pg_proc'::regclass, oid, 0, proacl FROM pg_proc) AS o
CROSS JOIN LATERAL aclexplode(o.acl) AS acl
LEFT JOIN pg_class AS c ON o.class = 'pg_class'::regclass AND c.oid = o.oid
LEFT JOIN pg_attribute AS a ON o.attnum > 0 AND a.attrelid = o.oid AND a.attnum = o.attnum
LEFT JOIN pg_proc AS p ON o.class = 'pg_proc'::regclass AND p.oid = o.oid
WHERE acl.grantee = 'WORKER'::regrole
  AND (o.class <> 'pg_proc'::regclass OR acl.grantee <> p.proowner)
ORDER BY 1, 2 NULLS FIRST, 3;

-- 2. Role attributes, memberships, and non-table grants (should show only schema public and any
--    owned bloom_filters large object; must return zero rows for superuser/membership flags).
SELECT rolname, rolsuper, rolcreaterole, rolcreatedb, rolreplication, rolbypassrls, rolinherit
FROM pg_roles WHERE rolname = 'WORKER';

SELECT m.roleid::regrole AS member_of
FROM pg_auth_members AS m
WHERE m.member = 'WORKER'::regrole
ORDER BY 1;

-- 3. Large-object access on the active blocked_torrents filter (read-only metadata check; does not
--    open or modify the large object).
SELECT bf.key, bf.oid, pg_get_userbyid(lo.lomowner) AS lo_owner,
       has_largeobject_privilege('WORKER', bf.oid, 'SELECT') AS can_select,
       has_largeobject_privilege('WORKER', bf.oid, 'UPDATE') AS can_update
FROM public.bloom_filters AS bf
LEFT JOIN pg_largeobject_metadata AS lo ON lo.oid = bf.oid
WHERE bf.key = 'blocked_torrents';
```

See `bitmagnet-queue/CONTRACT.md` for the companion drift audit covering `process_torrent_batch.sql`,
ordinary producers, authorized `due_now` callers, `PUBLIC` revocations, and `SECURITY DEFINER`
`search_path` checks.

## Milestone 1: write-set materialization

The crate now implements the pure classifier-to-write-set boundary and gates it
against a 330-record Go oracle generated through the public Go classifier
factory plus the package-private `newTorrentContent` helper. The stable output
contains `torrent_contents`, stale-ID deletes, whole-info-hash delete signals,
tag/content placeholders, and failed hashes for queue republish.

This milestone intentionally stops before DB behavior:

- `LoadedTorrent.classifier_input` must already contain the effective hint from
  the read/hydration stage;
- runtime classifier overrides currently accept the core bool flags only;
- at this historical checkpoint attached-content persistence was rejected; the
  later persistence and disconnected-writer milestones now carry the base
  content TSV and complete association rows; and
- persistence, Tantivy dual-write, queue polling/mirroring, live-row diffing,
  and the SELECT-only role negative control require the Coder+PG milestone.

The frozen core classifier uses no `add_tag` actions, and the flags-off corpus
never attaches content, so these limitations do not weaken the 330/330 first
milestone gate. They are explicit blockers for claiming the DB/shadow milestones
complete.

## Milestone 2: supported-path PostgreSQL transaction kernel

`persist_write_set` now reproduces the Go transaction order for the currently
supported unattached-content path: stale
`torrent_contents` deletes, 100-row classified-content upserts, 100-row
`torrent_tags` inserts with `ON CONFLICT DO NOTHING`, and whole-torrent deletes, which also block
the hashes ([Milestone 18](#milestone-18-a-hash-is-blocked-with-the-deletion)).
It requires the source-derived `seeders`/`leechers`/`published_at`/`tsv` image
explicitly because those fields are intentionally excluded from the stable M1
comparison projection. It also converts the normalized episode string back to
Go's JSONB map shape and validates Go's tag-name hook.

The milestone-2 live-PostgreSQL gate ran against goose 26 and proved upsert/delete/tag
semantics, exact microsecond timestamps, and
full rollback when a late tag write fails.

Rust deliberately handles a deletion-only write set even though Go currently
returns early when a batch produces no `torrent_contents`, dropping deletion
hashes collected from that batch before `persist` can block or delete them.
`PreparedWriteSet::is_empty` includes whole-info-hash deletes, and an offline
regression test freezes that correctness improvement. Exact parity is claimed
once Go reaches `persist`, not for that Go orchestration bug. Until Milestone 15 the writer plan returned early as
Go does, so the worker never reached this.

The writer-plan checkpoint composes the bounded writer loader,
the real materializer, and the pure volatile-field projection into the exact
`WriteSet` plus `torrent_contents.id`-keyed metadata image accepted by
`persist_write_set`. It borrows hydrated classifier inputs rather than cloning
their potentially large file lists, requires unique matching source keys, and
requires an explicit `default` workflow with all three attach flags false. It
fails closed on any unresolved hint/enrichment path, attached content,
incomplete projection keyset, or transaction-kernel input validation error.
The immutable plan retains failed hashes as retry intent; matching Go requires
the future persisting runtime to enqueue those retries successfully before
persisting its successful rows. The composer itself never calls persistence.

The dormant `persist_writer_plan` coordinator now closes that ordering seam
without taking queue ownership. A partial-success plan carries a Go-compatible
`process_torrent` replacement job (same classify mode, explicit workflow,
classifier flags, exact missing-hash prefix, and max-retries value). The stable
`WriteSet.failed_info_hashes` remains sorted and deduplicated for comparison, but
the plan now carries separate fingerprint-significant retry order: every missing
requested hash first, in original request order, followed
by loaded classifier failures in Rust's first-request processing order. Go appends
that classifier-failure suffix from concurrent goroutines, so its concrete order
is nondeterministic. Rust's suffix is the same logical retry set and a valid Go
completion order. Its fingerprint follows the shared queue contract for that
concrete order, but production mixed-owner dedup must not rely on Rust and Go
constructing the same fingerprint for a batch with loaded classifier failures.

The coordinator makes sure that a job reads these torrents again: `ensure_jobs` queues it
after the live tables are written, and if that fails, the caller gets an error. The worker
does it in the transaction that settles the job ([Milestone 17](#milestone-17-new-jobs-come-with-the-settle)).
If an identical job waits, that one does it, and if one is running, a copy is queued. Go
inserts its job first, and its `ON CONFLICT DO NOTHING` skips the insert in both cases. When
every classification failed, the coordinator returns an error and writes nothing, so the
source job owns ordinary retry handling. A plan with nothing to classify, delete or retry is
acknowledged without invoking the kernel. Go does that even if the plan contains delete
signals, and Rust did until Milestone 15.

The plan also retains a structured ordered failure ledger separate from its
canonical comparison set. One aggregate missing-hash cause preserves the original
request order and renders `missing N info hashes`, where Go counts a hash that the job
names twice as two; loaded
classifier errors follow in Rust's first-request processing order with their raw
messages. `AllFailed` renders those causes newline-separated like Go's
`errors.Join`. A persistence failure carries only the
persistence error plus the durable retry receipt. The classifier suffix remains
one valid Go goroutine-completion order, not a claim that mixed owners choose the
same concrete order.
This preserves Go's visible joined text and exposes every structured cause, but
Rust's single-source `Error` trait does not reproduce Go's multi-error
`Unwrap() []error` / `errors.Is` traversal. Retry-job construction is infallible
for the currently admitted bool-only payload; if that payload grows, a build
failure must join this ledger before mutation activation.

Focused fake-based tests freeze exact retry JSON/fingerprint bytes, missing-hash
order and multiplicity independent of the canonical comparison set, publish-
before-persist ordering, exact joined failure rendering, publish-failure
short-circuiting, retry survival and receipt retention after a late persistence
error, all-failed handling, deletions as work of their own, and
the public seam's publish-failure short circuit before a
closed database pool. No consumer, application wiring, migration, Tantivy
dual-write, or live PostgreSQL mutation was added by this checkpoint. Direct
`QueueStore` publication still requires table `INSERT` and therefore remains a
source/test seam; production activation requires a fixed least-privilege enqueue
capability.

This is not yet the complete runtime persistence milestone:

- the persistence kernel now accepts complete attached `content` images and
  owns their additive attribute, collection, and link rows; the disconnected
  writer admits reused rows only after bounded full hydration;
- the plan still needs a persisting writer runtime and live-queue lifecycle after
  the remaining safety gates pass; and
- at milestone 2, queue retry wiring, post-commit Tantivy dual-write, the
  poll-mirror, and the full write-set comparator remained outstanding.
  Milestone 4 covers the comparator. The poll-mirror has come and gone
  (milestone 5).

## Milestone 3: live snapshot and permission fail-safe

`read_live_snapshot` now reads the stable comparison image with non-locking
`SELECT`s over `content`, `torrent_contents`, `torrent_tags`, and `torrents`.
The runtime hydration path additionally reads `torrent_hints`. It canonicalizes
languages, episodes, content rows, and tags, and
represents a Go-deleted torrent as the first-class `live_absent` outcome.

The PostgreSQL gate creates a restricted test role with SELECT on those five
stable-image tables, `torrents_torrent_sources` for the writer projection, and
`queue_jobs`. The offline replay (`bitmagnet-writeset-replay`) reads with such a
role. The gate proves that the role can load torrents, read the live image and
compare it inside that boundary, and cannot update a live torrent: PostgreSQL
rejects the negative control with `insufficient_privilege` (`42501`). It also
proves the role cannot read the undeclared `content_attributes` table. Direct
queue-table writes are absent; §5.4's reviewed row-scoped functions remain the
only mutation boundary.

Attached-content identifiers remain intentionally empty in the snapshot. The
identifiers live in `content_attributes`, but §5.4 grants the shadow role no
access to that table. Expanding that frozen permission boundary requires an
explicit contract decision; the reader does not silently widen it.

## Milestone 4: pure stable-image comparator

`compare_write_set` now canonicalizes and compares the materialized write-set
against the settled `LiveSnapshot` per §5.2(c). It treats a Rust delete signal
and `live_absent` as a match, reports the opposite outcomes as
`delete_signal` drift, and emits a closed `DriftField` vocabulary for
low-cardinality per-field metrics. Row-level drift is retained alongside
field-level labels so changes in field association cannot be hidden by equal
column multisets.

The stable comparator's types contain only the frozen stable image: content identity
and metadata, `torrent_contents` classification fields including `InferID()`,
canonical languages/episodes, tags, and the delete outcome. Volatile database
and crawl fields (`created_at`/`updated_at`, generated `tsv`,
seeders/leechers/published-at snapshots, and unrelated surrogate IDs) never
enter that API.

The persistence projection computes `published_at` for every insert. On conflict,
however, the Go writer's GORM `UpdateAll` excludes this generated model field
because it carries a database-default tag, preserving the existing row's value. The
Rust transaction kernel deliberately mirrors that behavior by omitting
`published_at` from its conflict-update list.

The generated `tsv`, `seeders` and `leechers` had a comparator of their own, for the
ingest shadow only. `job_parity` in `bitmagnet-live-parity` compares them in the
rows that Go and Rust save for the same job.

Expected tags use additive semantics: every tag Rust would add must exist in
the live set, while unrelated pre-existing tags remain valid because Go never
deletes them in this path.

Inputs without a trustworthy comparison are rejected rather than counted as
matches: retryable failed hashes, contradictory delete/write outcomes, orphan
content rows, missing live states, or live hashes without a materialized
outcome.

## Milestone 5: the classifier digest

This milestone built the ingest shadow, `bitmagnet-ingest-shadow`: a mirror that
copied settled jobs into the scratch queue, and a consumer that compared Rust's
write-set with Go's rows. It has been retired and removed. The offline replay does
the same comparison over archived jobs. Migrations 28 and 29 stay; Lane Q's contract
says what they leave behind. The rest of this milestone is what the replay and the
worker still use.

The disconnected `load_writer_plan` path keeps all attach flags explicitly false and
the `NullContentResolver`, but can reuse the single association selected by Go hint
synthesis after its scalar content row, attributes, collection links, and linked
collection rows are all hydrated under bounded sentinel scans in the same
repeatable-read transaction.

A comparison with Go's rows means something only if Go's effective merged classifier
configuration matches Rust's embedded core source and defaults. The authoritative
value is the structured Go log emitted when the live processor
initializes the exact cached source used by its classifier runner:

```text
msg="classifier runner initialized"
effective_config_digest="sha256:..."
default_workflow="..."
```

Do not substitute a digest recomputed by a separate process: the live runner
caches its source, while mounted configuration files can change afterward.
`bitmagnet classifier digest` is only a deployment preflight/cross-check. When
using that command, run it inside the Go processor container, or in a one-shot
container with the same image, environment, config mounts, working directory,
and `XDG_CONFIG_HOME`. Go resolves embedded core YAML, XDG and
working-directory `classifier.yml` overlays, application config
flags/keywords/extensions, TMDB enablement, and the configured default workflow
before hashing. Pass the runtime-loaded log value unchanged as
`--expected-classifier-config-digest`. The offline replay also reads it from
`BITMAGNET_INGEST_SHADOW_EXPECTED_CLASSIFIER_CONFIG_DIGEST`, a name it shared with
the ingest shadow. The replay refuses to start when the value is missing or differs
from Rust's embedded effective configuration.

The digest wire contract is version 1. Hash the UTF-8 bytes of one compact JSON
object (no insignificant whitespace and no HTML escaping) with SHA-256, then
emit `sha256:` plus lowercase hexadecimal. U+2028 and U+2029 are encoded as the
six ASCII bytes `\u2028` and `\u2029`; floating-point values are outside v1 and
must fail digest construction. Integer values use their shortest decimal form.
Keys within configuration maps are lexicographically sorted and array order is
preserved. The document's fixed field order and shape are:

```json
{"version":1,"default_workflow":"...","source":{"workflows":{},"flag_definitions":{},"flags":{},"keywords":{},"extensions":{}}}
```

The five `source` values are the fully merged/defaulted Go values. `$schema` is
excluded because it does not affect behavior; classifier concurrency is also
excluded because it affects scheduling rather than classification results.
Changing the selected default workflow or any workflow, flag definition,
effective flag value, keyword, or extension changes the digest.

This gate does not authorize future classifier-core or overlay support by
itself. In particular, Go compiles `content_type_list: [unknown]` as enum value
zero while the current Rust classifier drops `unknown` from that list. Any
future core/default or Rust overlay work must align that behavior and extend
the cross-language parity corpus before its digest can be accepted in a soak.

## Milestone 6: persisting `process_torrent` worker

`ProcessTorrentWorker` and the non-deployed `bitmagnet-process-torrent-worker`
binary are the first runtime that calls `persist_writer_plan`. The worker runs on
the loop of all queue workers (`bitmagnet_queue::worker::work`), which decides when
to claim, wait and stop. Each poll claims one job, composes
the plan with `load_writer_plan`, persists it with the transaction kernel, and
settles the row while still holding the claim lock.
Go's handler defaults are kept: concurrency one, a ten-minute job timeout, a
30-second idle poll, and self-chaining after any claim. Stored errors use Go's
text: `job failed to process: <error>` for handler failures, `job exceeded its
<Go duration> timeout: context deadline exceeded` for timeouts, and the bare
deadline error for expired jobs.

Within a job, the torrents are classified on a dedicated pool of
`--classify-parallelism` threads (default 4,
`BITMAGNET_PROCESS_TORRENT_WORKER_CLASSIFY_PARALLELISM`; 1 is the serial
path), as Go runs one goroutine per torrent. Results are folded into the
write-set in requested order, so the plan, including which error wins and the
classifier-failure (retry fingerprint) order, is identical for any
parallelism. The default is explicit because `available_parallelism` sees the
node's cores, not the pod's CPU request; size the pod's request to match it,
since the worker can share its node with PostgreSQL.

Only explicitly supported payloads are ever locked: `ClassifierWorkflow` must
be `default`, the three attach flags must be JSON `false`, and the payload may
have no top-level key other than `ClassifyMode`, `ClassifierWorkflow`,
`ClassifierFlags`, and `InfoHashes` (Go's decoder also binds case-insensitive
key matches such as `classifierWorkflow`, which serde ignores). The embedded core
configuration defaults all three flags to `true`, so an omitted flag can never
resolve to the supported value; the organic DHT payload (`InfoHashes` only) is
therefore left to Go, unless Milestone 9's `--admit-organic` is on. A claimed job that the kernel still cannot
reproduce (a sourced or enriched explicit hint, an input over the loader's
bounds, any composition invariant) is abstained before any side effect: the
claim transaction rolls back, the row keeps its status, retries, `run_after`,
and error, and the worker excludes that ID from its own claims for a cool-off
period. A payload serde cannot decode is abstained as well: Go's decoder
accepts inputs serde rejects (one `0x` hash prefix, JSON `null` for
`InfoHashes`), so only Go can settle it with Go's outcome. A database error
while loading, a timeout, and every error once persistence has started settle
through Go's retry lifecycle; every other loader or composer error abstains. A request of
more than 100 info hashes (the loader bound, equal to Go's DHT batch and the
default reprocess batch size) is therefore always left to Go.

The binary refuses to start unless `--expected-classifier-config-digest`
matches the embedded configuration and the Goose head is at least 38, which adds
the function that replaces a job by others (`ensure_process_torrent_jobs`). The
loader, writer, and generic queue SQL need only head 26; 35 adds
`queue_jobs_admitted_process_torrent_claim_idx`, a partial index whose
predicate is the claim's admission predicate, so a claim reads only admitted
rows. Without it the claim steps over every organic row ahead of the first
admitted one in Go's order, and reads the whole organic backlog on every poll
when none is admitted. It needs no `SECURITY DEFINER` capability from
migrations 29–34: the claim and settlement are the generic `queue_jobs`
statements, and the writer needs the same table rights as the Go processor.

A database error while claiming or settling (an unreachable server, an
exhausted pool) never stops the worker. As in Go's `serverHandler`, it is
logged as `error handling process_torrent job`, the claim transaction rolls
back, and the worker polls again after one check interval. Each such attempt
increments `bitmagnet_process_torrent_worker_jobs_total{outcome="error"}`. If
PostgreSQL has refused the settle, the worker doesn't wait, and leaves that job
alone for a while (**Abstention reasons**).

The pool keeps `--postgres-min-connections` (`BITMAGNET_POSTGRES_MIN_CONNECTIONS`,
default 1, at most `--postgres-max-connections`) open while idle. sqlx 0.9
closes a connection from its maintenance task once it is past its idle
timeout (10 minutes) or lifetime (30 minutes), and on release once it is past
its lifetime; an acquire only pings. With no floor, either close can leave the
pool empty, and the next poll then connected (DNS, TCP, SCRAM) inside the 5 s
acquire timeout. In production the backend start time changed at poll time, a
connection 1,821 s old closed on release after one poll and the next poll
opened a new one, and one poll timed out on the pool. With a floor, sqlx
refills the pool in the background, at the maintenance tick or right after
the release, so a poll only pings. The warm connection is still replaced
every 10 to 30 minutes, outside any poll.

`--check-jitter-seconds` (default 0, less than `--check-interval-seconds`)
spreads each idle sleep uniformly over the check interval plus or minus the
jitter, so the mean interval, which the deployment uses as a throttle, is
unchanged. Go's `serverHandler` has no jitter, and 0 keeps its fixed sleep;
the self-chain after a claim is unchanged. Go's DHT crawler queues one job a
minute, due at a fixed second, and Go's 30-second poll runs it 0-30 s later.
With a fixed whole-minute interval every Rust poll lands at the same offset
after that second, so the pod's start time decides the Rust worker's share of
those jobs, which can be zero.

Shutdown is bounded. On `SIGTERM` the worker claims nothing new and gives an
in-flight job `--shutdown-grace-seconds` (default 20) to settle. After that the
job is dropped and its claim transaction rolls back, so the row keeps its
status, retries, and error and is claimed again later. Go behaves the same way:
stopping the queue server cancels the handler's context, the settle update
fails, and the claim rolls back. Side effects the writer already committed stay
in place, and the next run of the job redoes them. The deployment's 60-second
`terminationGracePeriodSeconds` covers the 20-second default. Without the bound, a
job could run for up to its ten-minute timeout and be `SIGKILL`ed mid-write.
Nothing else happens at a stop: the worker keeps no hashes in memory
([Milestone 18](#milestone-18-a-hash-is-blocked-with-the-deletion)). A worker that
stopped as it was told logs `process_torrent worker stopped` as its last line.

Migration-backed gates (`tests/worker_pg.rs`) prove: a processed job leaves
exactly the live image the direct `load_writer_plan` + `persist_writer_plan`
path leaves; non-admitted payloads are never touched and Go's claim still
takes them in its order; admitted claim order is Go's; the claim's custom
and generic plans scan the admitted-only partial index behind a 20,000-row
organic backlog; Go's retry count,
`calculate_backoff` envelope, terminal `failed` status, and error text; a
partial failure queues Go's replacement job; abstention
leaves the row byte-identical and unlocked; an abstaining job at the head of
the queue neither blocks the admitted job behind it nor causes a re-claim
loop, and its exclusion expires and is capped; and two Rust workers plus Go's
exact claim never double-claim; and on shutdown an in-flight job settles if it
finishes within the grace, or else is abandoned with its row byte-identical
and claimable again; and database errors are counted while the worker keeps
polling, then processes the job once the database recovers. `tools/parity/process_torrent_worker/run.sh`
drains the same Go-built jobs with Go alone (A), with Rust then Go for its
abstentions (B), and with both concurrently (C), and diffs the resulting
images. At Goose 29 over the 330 synthetic classifier cases plus all 119,991
real-name replay inputs (120,321 torrents, 1,224 seeded jobs including file
lists, explicit hints, deletion-only and mixed deletions, partial failures,
and all-missing jobs), B and C are byte-identical to A across all 241,982 dump
lines: 120,300 `torrent_contents`, 120,310 surviving torrents, 11
`deleted_torrents`, and all 1,346 `queue_jobs` (status, retries, error text,
payload, and fingerprint, including the 122 Go-shaped partial-failure
replacements). In B the Rust worker settled every admitted job except the four
with sourced explicit hints, which it abstained from and Go then processed.
(That run predates Milestone 15. The seeded deletion-only job now differs from A:
Rust deletes its torrents.)
`run_after`, `ran_at`, write timestamps, generated IDs, and bloom-filter bytes
are excluded (Go's backoff jitter and filter decrement start are random).
The first run measured B's Rust phase at 1,209 s (about 100 torrents per
second) against 91 s for A. Profiling traced that to the classifier, not the
database: cel-rust's `matches` recompiled the multi-kilobyte `keywords.*`
regexes on every call, every CEL binding was deep-copied for every expression,
and, once those were fixed, the admitted claim's per-flag payload comparisons
pushed the planner off `queue_jobs_claim_idx` into a sequential scan and sort
of every pending payload per claim. With those fixed the same harness gives
B's Rust phase 42 s against A's 100 s in round 1 and 42 s against 42 s in
round 2 (reprocessing), and the settled-job span over the 120k corpus is
25-31 s for both workers in both rounds (20-26 ms per 100-torrent job), with
B and C still byte-identical in both rounds. What remained of classification
CPU time was cel-rust value conversion (the torrent once per run, `result` once
per expression). Spreading it over four threads cut classification of a
100-torrent job from 9.9 ms to 2.8 ms on a 4-core workspace (20,000 replay
torrents, identical output at 1-4 threads); the loader and persistence stay
serial. In the 120k differential at Goose 35 on the same workspace, the Rust
worker's settled-job span went from 21-24 ms per job at one thread to 14-15 ms
at four (two runs of each, both rounds; one four-thread round of 44 ms/job was
a noisy outlier that its repeat did not show), and B and C stayed
byte-identical to A in every run (241,982 lines in round 1, 243,179 in round
2). Go's A phase took 90-100 s in round 1 against 33-34 s for B's Rust phase.
The `result` conversion was then 45% of serial classification CPU: converting
it twice per expression took the 119,991 replay inputs from 10.0 to 14.5 ms per
100 torrents. A condition now converts only the `result` fields it selects,
one that never names `result` binds nothing, and only a use of the whole object
still gets the full map, so serial classification takes 5.1 ms per 100
torrents, with byte-identical output. In the 120k differential, three runs of
each interleaved with the previous build, the settled-job span at one thread
went from 23.5-24.2 to 16.9-19.2 ms per job in round 1 (23.4-31.0 to 18.7-29.0
in the noisier round 2); at four threads, where classification was already a
small share of a job, the change is within noise (14.8-18.3 against 15.4-16.8
in round 1, leaving out a uniform 46-48 ms/job slowdown that hit both builds'
third runs back to back, and 15.4-17.3 against 14.8-16.4 in round 2). B and C
were byte-identical to A in every run.

The differential found three persistence-kernel divergences that the
canonicalizing comparators had hidden: empty `episodes` were stored as `{}`
where Go stores SQL `NULL` (every such Rust row, 1,981 in the first run); `languages`
were stored in code order where Go stores `Languages.Slice()` (natsort by
name) order; and, once the first was fixed, the one Go case that does store
`{}` — an episodes regex match that allocates the map but adds nothing, such
as the backwards range `S01E79 - 9` — was stored as `NULL` (1 of 20,310).
`bitmagnet_release::Episodes` now tracks Go's nil-versus-allocated bit
(equality still ignores it) and the writer plan carries it to persistence.
The canonical comparison image is unchanged.

Known differences from Go, all outside the admitted subset's write-set:
no post-commit Tantivy dual-write (the search follower keys on
`torrents.updated_at`, which the processor does not touch, so a Rust-written
reclassification reaches the sidecar only at the next backfill or torrent
update); a timeout cancels the Rust handler, while
Go's handler goroutine keeps running after its job is settled;
database-driver and panic error texts differ; a job with several classifier
failures may publish its retry hashes in a different (valid) order, and
therefore a different fingerprint, than a given Go run.

## Milestone 7: flags-on admission (`--admit-flags-on`)

`--admit-flags-on` (`BITMAGNET_PROCESS_TORRENT_WORKER_ADMIT_FLAGS_ON`, default
off) lets the worker also settle explicit flags-on jobs. Without it the worker
is Milestone 6 unchanged: the same claim statement and 00035 index, the
`NullContentResolver`, no TMDB client, Goose head 35, and the composition on
the runtime thread. `--tmdb-api-key` is refused without the switch, so a
deployment cannot believe it enabled TMDB when it did not. The start-up line
logs the admission (`FlagsOff` or `FlagsOffOrOn`) in both modes, and the TMDB
base URL when the switch is on.

With the switch the claim is
`ProcessTorrentAdmission::FlagsOffOrOn`: Milestone 6's predicate, with a
second accepted containment in which all three attach flags are JSON `true`.
The workflow must still be explicitly `default`, and the key allow-list is
unchanged. Mixed, omitted, non-boolean, or inherited flags are never claimed,
so organic payloads stay with Go. Both subsets come out of one claim in Go's
order. Migration 00036's `queue_jobs_admitted_flags_on_process_torrent_claim_idx`
repeats that predicate verbatim. The composer re-checks the same subset (`validate_supported_params`):
a live materializer accepts uniform explicit flags, and the flags-off
materializer still accepts only explicit `false`.

The classifier gets Go's resolver stack, `LiveContentResolver`:
- **Local search:** `PgContentSearch::with_associations` on the worker's pool.
- **TMDB:** `TmdbClient` with `--tmdb-api-key` (`BITMAGNET_TMDB_API_KEY`; required, and redacted in `Debug`) and `--tmdb-base-url` (`BITMAGNET_TMDB_BASE_URL`, default `https://api.themoviedb.org/3`).

The client is the existing Rust port:
- It validates the key lazily on first use and latches a 401.
- It allows two requests in flight and 20 requests per second (burst 5).
- It retries transport errors only.

With the switch the binary counts the client's requests in
`bitmagnet_process_torrent_worker_tmdb_requests_total`, all 56 label pairs
registered at zero. `CountingTransport` wraps the client's transport, under
its retry layer, so it counts every HTTP attempt: each retry of a transport
error, and the lazy key check. `endpoint` is the path below the base URL:
`authentication` (the key check), `search_movie`, `search_tv`,
`movie_details`, `tv_details`, `find`, or `other`. `outcome` is `ok` (2xx),
`unauthorized` (401), `not_found` (404), `rate_limited` (429),
`client_error` (any other 4xx), `server_error` (5xx), `transport_error` (no
response), or `other`. Both come from fixed tables; the URL, whose query
carries the API key, is never a label.

The pool must allow three connections: the claimed row, loading and persisting,
and local search. Only two are in use within a job. The third covers a
composition abandoned at its timeout: it keeps running read-only on the blocking
pool, and its local search can hold a connection while the next job claims and
loads.

Local-search candidates are hydrated, as Go's are. Go's search preloads each
candidate's attributes and collections, and `UpdateTsv` appends genre
collection names and `id` attribute values at weight D in slice order. That
order therefore decides the lexeme positions of the `torrent_contents.tsv` the
processor writes. `with_associations` reads the candidates and their
associations in one `REPEATABLE READ READ ONLY` transaction. It uses the
writer loader's statements, now shared from `bitmagnet_content_search`:
attributes by `(source, key)` and collections by the collection's
`(type, source, id)`, both compared under the database collation, within the
loader's 1,024-per-content ceilings. Go's loader has no `ORDER BY`; the
harness's Go side is given this same order (M1a). `PgContentSearch::new`
stays scalar-only for its other callers.

The classifier engine is synchronous and drives the resolver's futures to
completion itself. With the switch:
- The composition runs on tokio's blocking pool (`load_live_writer_plan`).
- Classification still spreads over `--classify-parallelism` threads.
- Each classification's resolver futures run through `Handle::block_on` on the worker's runtime.

`Handle::block_on` panics on a runtime thread, so `load_writer_plan` refuses a
live materializer (`LiveCompositionOnRuntimeThread`) instead. Results still
fold in requested order, so the plan is identical for any parallelism.

Resolver failures whose Go text Rust cannot rebuild abstain the whole job
before any side effect. (Milestone 8 hands every other answered TMDB status to
the torrent that made the call, as Go does.) Each classification's resolver
calls run in a per-job scope. The first abstaining `ResolveError` is recorded
with its info hash and call. That error is a local search error, a TMDB
transport error, a 401, a status whose reason phrase cannot be rebuilt, an
undecodable body, or a disabled client. Recording it stops the scope, so every
resolver call in the job that starts later fails without I/O. The
composition then returns `MaterializeError::ResolverFailed` ahead of any other
result. The worker logs `process_torrent job refused` (job ID, error, reason,
detail, how the job ends; the error names the info hash and the call) and
abstains: the claim rolls back, the row is untouched, and the ID cools off. A TMDB details 404
is not an error: as in Go, the torrent stays unmatched. The engine's own error
texts are unchanged. Dropping the job future (timeout or shutdown) also stops
the scope, so an abandoned composition makes no further TMDB or search calls.

Gates:
- **Unit** (`src/live.rs`, `src/writer_plan.rs`, the binary):
  - Every abstaining fault (search 401, key-validation 401, disabled client, timeout, undecodable body, unrenderable reason phrase, local search error) abstains the job, both serial and at four threads. Milestone 8 lists the faults that fail only the torrent.
  - A details 404 succeeds as unmatched.
  - One abstaining torrent abstains the job, whatever else failed.
  - A call outside a classification, or after the first failure, never reaches I/O.
  - Payload acceptance covers partly-true, omitted, string, numeric, and inherited flags, empty and custom workflows, and extra flags, in both modes.
  - The key is refused without the switch, required with it, and never printed.
- **Migration-backed** (`tests/worker_pg.rs`):
  - Hydration keeps the order of the database's own `ORDER BY` under its default collation, and the resulting tsv positions follow it.
  - On an en_US-like (glibc) collation the gate also proves that order is not a bytewise re-sort (`a7` < `B8`, `éxtra` < `f-key` < `id`, `imdb` < `TVDB`). CI's musl `postgres:16-alpine` collates bytewise, so there the test reports that this half did not run.
  - The flags-on claim takes both explicit subsets in Go's order, and nothing else.
  - Its custom and generic plans scan 00036's index behind a 20,000-row organic backlog.
  - A flags-on job attaches seeded local content with its ordered associations.
  - An abstaining resolver failure abstains with zero writes and the row byte-identical.
  - A composition abandoned at its job timeout makes no further resolver calls once it is unblocked.
  - A flags-on job with a sourced hint attaches its content by ID, before any search (Milestone 10; until then it abstained with zero resolver calls).
  - A flags-off job processed by the switched worker leaves the same image as without the switch.
- **Regression, switch off:**
  - The Milestone 6 120k differential at Goose 35 stays byte-identical: B and C equal A in both rounds (241,982 and 243,179 lines), and every Rust worker logged `admission=FlagsOff`.
  - The 119,991-input classifier replay, the 2,000-subject flags-on desync gate, and the cross-language tape rerun are unchanged.
- **Differential:** M1a's harness (stub TMDB, seeded content) compares Go-alone with Rust-alone dumps that include the content tables.

Known differences from Go, beyond Milestone 6's:
- **Resolver failure scope.** An abstaining resolver failure (see above) abstains the whole job. Go fails only the affected torrents, republishes them, and persists the rest. The Rust worker therefore needs Go's worker beside it to settle such jobs. While the failure persists (a revoked key, a TMDB outage that times out), every flags-on job is left to Go. Milestone 8 narrowed this class.
- **401 fallback.** Go falls back to its default TMDB key after a 401 at key validation; Rust latches the 401 and abstains. A 401 on a later call is per torrent in Go (`TMDB request failed: 401 Unauthorized`, then latched); Rust abstains there too, and latches.
- **Hints (M3).** Since Milestone 10, sourced and enriched explicit hints are classified as Go classifies them, except for the values and association sets Milestone 10 lists. Attached-content images that conflict within a job still abstain.
- **Tantivy.** There is still no Tantivy dual-write, so content attached by Rust reaches the search sidecar only at the next backfill or torrent update.

## Milestone 8: per-torrent TMDB status failures

With `--admit-flags-on`, a TMDB request answered with its own non-2xx status
other than 401 now fails only the torrent whose classification made it, as in
Go.
The other torrents keep resolving, and the job settles through Milestone 6's
classifier-failure path. Under Milestone 7 such a status abstained the whole
job.

Rust rebuilds Go's whole chain byte for byte:
- **Requester** (`internal/tmdb/requester.go`): a non-2xx becomes `TMDB request failed: <res.Status()>`. 401 and 404 are sentinels with fixed text (`401 Unauthorized`, `404 Not Found`), whatever phrase the server sent. A details 404 is still unmatched; a search or find 404 is an error.
- **Classifier:** search and find errors pass through unwrapped. `find_match` wraps them as `runtime error at Path <path>: <cause>`, which stops that torrent's workflow.
- **Processor** (`processor.go`): the errors are `missing N info hashes` (when hashes are missing), then each failed torrent's error.
  - When no torrent succeeded, the job fails with the errors joined by newlines, behind the handler's `job failed to process: ` prefix, and retries with Go's backoff up to its max retries.
  - Otherwise Go publishes a retry job before persisting the rest. The retry job holds the missing hashes, then the failed torrents, and is inserted `ON CONFLICT DO NOTHING`.

For example:
`job failed to process: missing 1 info hashes\nruntime error at Path workflows.default.[5].if_else.if_action.find_match: TMDB request failed: 503 Slow Down`.

**Status lines.** On HTTP/1.x, Go's `res.Status()` is the status line as the
server sent it. hyper keeps a reason phrase (`hyper::ext::ReasonPhrase`) only
when it differs from the canonical one. `HttpResponse::reason_phrase` carries
that phrase, so `TmdbError::Http`'s `status_line` is exact: `599 status code
599` from a Go server, `503 Slow Down`. hyper reports three different status
lines as the same empty phrase:
- a missing phrase (`HTTP/1.1 500`), which Go renders `500`;
- an empty one (`HTTP/1.1 500 `), which Go renders `500 `;
- one with obs-text bytes, which Go renders as sent.

An empty or non-UTF-8 phrase is therefore `TmdbError::UnrenderableStatus`, and
abstains.

**Mechanism:**
- `From<TmdbError>` maps 401, 404 and `Http` to `ResolveError::TmdbStatus { status, status_line }`, which renders exactly like `ResolveError::Tmdb`.
- `TmdbClient`'s seam calls hand on a latched key-validation failure as `ResolveError::Tmdb` instead (see below).
- `live::abstains` is false only for a `TmdbStatus` other than 401.
- `AbstainingResolver` records only abstaining errors, and only they stop the scope. A per-torrent error reaches the engine unchanged.

**Log events.** The parity harness attributes TMDB requests to the failure
that stopped a job from these lines, all carrying `info_hash` and `call`:
- `content resolver call started` (debug): a call that goes ahead, logged before its request;
- `content resolver failure recorded; later calls are refused` (info): an abstaining failure, with `error`;
- `content resolver call refused` (debug): a call made after the scope stopped, which makes no request.

The decision to admit or refuse a call, and its log line, share the scope's
lock with recording a failure. So at several threads no call is logged as
started after the failure that stopped its scope, although calls that started
earlier may still be in flight. A refused call is still kept as the failure
when none was recorded (a scope the worker stopped at a timeout or shutdown),
as in Milestone 7.

**Retries.** resty v2.17.2, with `SetRetryCount(3)` and no retry conditions,
retries only when `err != nil`: a transport error. That is four attempts with
2–20 s of jittered backoff, each with a 10 s timeout. An answered status is
one request. The Rust client's `execute_with_retry` matches, so a status
failure is never retried within a job.

**Key validation.** Both sides validate the key lazily, once per process, and
latch the outcome. Go returns a failed validation's error for every later call
of the process. Its text could be rebuilt, but the job abstains on it whatever
its status: otherwise a transient 500 at start-up would fail every torrent,
and burn every flags-on job's retries, until a restart. A latched 404 abstains
too; it is not treated as unmatched. Once the initialiser has failed, no call
reaches the network, so the seam knows that an error seen under a failed latch
is the latched one.

**Retry workflow.** `job_of` rebuilds the message from Go's four
fields, with the workflow Go resolved (`resolved_workflow`: the job's
workflow, or `default` when it is empty), as Go's
`NewQueueJob(MessageParams{...})` does. That closes Milestone 7's "Retry
workflow" difference.

The job still abstains, untouched, for:
- a 401;
- a failed key validation, whatever its status;
- a transport error or timeout, whose Go text embeds the URL and so the API key;
- an unrenderable status;
- an undecodable body;
- a disabled client;
- a local search error;
- before any resolver call: an undecodable or unsupported payload, a hint the writer refuses to decode, or row-order-dependent associations (Milestone 10).

Failed torrents appear in the job's input order, both in the retry job and in
the joined error. Go appends them under a mutex in goroutine completion order,
so that order is not deterministic in Go and is not emulated.

Gates:
- **Unit** (`bitmagnet-tmdb`):
  - The server's phrase survives: `599 status code 599`, Go's `413 Request Entity Too Large`, `503 Slow Down`.
  - The sentinels keep their fixed text.
  - A non-UTF-8 or empty phrase is unrenderable.
  - Answered statuses keep their code through the seam.
  - Over a real socket, the live transport keeps a non-canonical phrase, reports a canonical one as `None`, and reports `500`, `500 ` and an obs-text phrase as empty.
  - The client renders a 599's own phrase, and a 404's sentinel whatever the server's phrase.
  - A failed key validation crosses the seam as `ResolveError::Tmdb`: a 500, with one request across two calls, and a 404 on a details call. A validated client's same statuses stay answered ones.
- **Unit** (`src/live.rs`, serial and at four threads):
  - These fail only the torrent, with Go's text: 5xx, 429, a search or find 404, a non-canonical phrase.
  - These abstain: 401s, a key validation answered 500, or 404 on a details call, a disabled client, a transport error, unrenderable phrases, an undecodable body, a local search error.
  - A details 404 and an empty search resolve.
  - One failing torrent fails alone while another resolves.
  - An abstaining error abstains the job whatever else failed.
  - The first recorded failure is the one kept.
  - The guard logs a started call, the recorded failure, and a refused call, in that order, with their fields.
- **Unit** (`src/writer_plan.rs`): the retry job names the resolved workflow.
- **Migration-backed** (`tests/worker_pg.rs`; `LiveContentResolver` over a scripted TMDB transport):
  - Partial failure, at one and at four threads: the failing torrent goes to the retry job, while seeded local content and TMDB-resolved content persist. Each request is counted.
  - Missing hashes lead the retry job, ahead of a TMDB failure.
  - All failed: the job stores Go's error text and fails at its max retries, with one search per run, no new job and no writes.
  - A 401 (one attempt), a transport failure (four attempts) and a key validation answered 500 (no search at all) abstain with zero writes, the row unchanged, and no call after the failing one.
- **Mutations:** 19, all killed. They are:
  - every error abstains;
  - the guard records per-torrent errors;
  - a 401 per torrent;
  - a transport error per torrent;
  - the status code is lost at the seam;
  - the client ignores the phrase;
  - the transport drops the phrase;
  - a non-UTF-8 phrase renders lossily;
  - an empty phrase renders with a trailing space;
  - the retry job clones the named workflow;
  - `find_match` moves on after any error;
  - missing hashes follow the classifier failures;
  - a stopped scope still calls the resolver;
  - a latched validation crosses as an answered status;
  - each of the three log events is dropped (three mutations);
  - a later failure overwrites the first;
  - a refusal is not kept as the failure.

Known differences from Go, beyond Milestone 7's:
- **HTTP/2 status text.** The Rust transport speaks HTTP/1.1 only, because reqwest is built without `http2`. Go negotiates HTTP/2 with TLS servers such as api.themoviedb.org (resty sets `ForceAttemptHTTP2`), and on HTTP/2 `res.Status()` is the code plus Go's `http.StatusText`, not the server's phrase.
  - For the common codes (500, 502, 503, 504, 429) the two texts agree.
  - They differ when a server's HTTP/1.1 phrase differs from Go's table (413 or 422 on a current server), and when a code has no table entry (Go writes `599 `).
  - The harness's plain-HTTP fake TMDB runs HTTP/1.1 on both sides, so it does not exercise this.
  - Milestone 12 closes this difference.
- **Failure order.** With two or more failed torrents in one job, Go's order is goroutine completion order and Rust's is input order (see above).
- **Calls in flight.** With classification parallelism above one, calls already in flight when an abstaining error is recorded still complete; only calls that start afterwards are refused.

## Milestone 9: organic admission (`--admit-organic`)

`--admit-organic` (`BITMAGNET_PROCESS_TORRENT_WORKER_ADMIT_ORGANIC`, default
off) lets a flags-on worker claim organic payloads: the shapes Go's producers
write, whose omitted attach flags the classifier resolves to the core
defaults. `--organic-max-priority`
(`BITMAGNET_PROCESS_TORRENT_WORKER_ORGANIC_MAX_PRIORITY`, default 0) is the
highest job priority it claims.
- `--admit-organic` refuses to start without `--admit-flags-on`, so it inherits Milestone 7's resolver stack. It adds no migration.
- A negative bound is refused, and so is a bound without `--admit-organic`.
- The start-up line logs `admission=Organic { max_priority: N }`.

**Claim.** `ProcessTorrentAdmission::Organic { max_priority }` runs
`ORGANIC_PROCESS_TORRENT_CLAIM_SQL`: Milestone 6's select list, `ORDER BY` and
locking, with `priority <= $2` and `ORGANIC_PAYLOAD_PREDICATE` in place of the
containment. The predicate admits `MessageParams` exactly as Go's producers
write it:
- only the four exact key names; Go's case-insensitive aliases are still rejected;
- `ClassifierWorkflow` absent, `""` or `"default"`;
- `ClassifyMode` absent, `0` or `1`, compared as jsonb text: numeric jsonb equality would also admit `1.0`, which neither Go's `int` nor serde's `i32` decodes;
- `InfoHashes` an array of 1 to 100 (the loader's bound) lowercase 40-digit hex strings, a strict subset of what both decoders accept;
- `ClassifierFlags` absent, or an object holding only the three attach flags, each a JSON boolean, so `delete_xxx` and `delete_content_types` are rejected;
- no JSON `null` anywhere. No producer writes one (`message.go` uses `omitempty`); Go would read it as absent, so such a job is left to Go.

The predicate is a `CASE` whose `WHEN`s run in order, so `jsonb -` (an error
on a scalar) and the array functions only see the types an earlier `WHEN`
established; PostgreSQL may reorder `AND`ed quals. A payload outside it is
never claimed. `validate_supported_params(params, Organic)` re-checks the
decoded params as a backstop: a workflow that resolves to `default`, and no
flag but the attach flags, as booleans.

**Flags.** Each attach flag is the payload's value, else the core default,
`true`, and an empty or absent workflow is `default`. That is the classifier's
existing per-flag merge, as in Go's `runner.go`, so there is no resolution
code: a DHT `{"InfoHashes":[…]}` job classifies exactly as the explicit
flags-on job does.

**Index.** No partial index can carry the predicate (PostgreSQL allows no
subquery in an index predicate), and none is needed. The claim walks Go's
`queue_jobs_claim_idx` on `(queue, (status = 'retry'), priority, run_after)`,
whose order is the claim's `ORDER BY`, with `priority <= $2` in its Index
Cond. Rows above the bound are stepped over on the index tuples without a
heap fetch; the predicate runs only on rows within the bound.
`EXPLAIN (ANALYZE, BUFFERS)` at bound 0 on musl PostgreSQL 16.15, prod's
major version:
- **(a)** No row within the bound, behind 100,000 at priority 10: 605 shared buffers, 3.2 ms (custom plan) and 4.6 ms (generic). PostgreSQL 16 has no skip scan, so this reads every higher-band index tuple, about 6 buffers per 1,000 rows: roughly 2,700 buffers per idle poll, 30 s apart, behind a whole-database batch backlog of 450,000.
- **(b)** As (a), plus 1,024 rows within the bound, all excluded: 649 buffers, 4.6 ms (custom) and 12.2 ms (generic, which compares each row with the exclusion list linearly).
- PostgreSQL 18.6's skip scan reads 9 and 50 buffers (two index searches).

**Bound.** Go's producers write these priorities:
- the DHT crawler (`persist.go`): 0;
- every processor retry (`processor.go`'s `NewQueueJob`): 0;
- batch children (`planner.go`): 10, or 4 with `apis_enabled` false;
- the importer (`importer.go`): 20.

Bound 0 therefore takes the DHT and retry jobs, and steps over the importer
and batch jobs, where the hinted torrents are. Raise it only after M3b, once
the `hint` count below is clean. Organic admission is not a superset of
`FlagsOffOrOn`: an explicit flags-on payload above the bound stays with Go.

**Retries.** A retry job is rebuilt from Go's four fields (Milestone 8): the
resolved workflow `default`, the job's `ClassifyMode`, and its flags as given
(omitted when absent or empty), at the default priority 0. It is therefore an
organic job within any bound.

**Abstention reasons.** `bitmagnet_process_torrent_worker_jobs_total` has a
`reason` label. On `outcome="retry"` and `"failed"` it is `deletion` if the
deletion or the filter of blocked torrents failed, and empty otherwise
(Milestone 18). On `outcome="abstained"` it is one of:
- `payload`: a key outside Go's key set (Milestone 11), undecodable, or a workflow or flags outside the admission;
- `hint`: an explicit hint the writer refuses to decode, or a sourced hint without a live resolver (Milestone 10);
- `ambiguous`: Go's pick among the torrent's associations depends on row order (Milestone 10);
- `resolver`: an abstaining resolver failure;
- `conflict`: `WriterLoadError::ConflictingReusableContent`, which no single snapshot produces since Milestone 14's NaN fix;
- `unsupported`: any other loader or composer limit;
- `filter`: the deletion waited too long for a lock (Milestone 18).

On `outcome="error"` it is `settle_refused` if PostgreSQL refused to settle the job, for
example because a right is missing, and empty otherwise. The job is left alone for
`--abstain-cooloff-seconds` then, also under sole, and comes back until somebody repairs
the cause. Each time its handler runs again, and only this counter and the log show it.
The list has 1,024 places. If it is full, the worker pauses and takes the same job again,
so more such jobs than that hold up those behind them. So do fewer if running them all
takes longer than the cool-off. The batch worker has no such list. Both series of
`outcome="error"` are there from the start.

Under organic admission `payload` should stay at 0, because SQL rejects those
shapes before any claim. A non-zero count there means the SQL predicate and
the validator disagree. Under the explicit admissions it need not be 0
(Milestone 11).

**Operations.** The TMDB client latches its key validation and a 401 for the
life of the process. After rotating the TMDB key, restart the Rust worker:
until then every job that reaches TMDB abstains and is left to Go.

Gates:
- **Unit:**
  - (`bitmagnet-queue`) The flags-off and flags-on claims are pinned byte for byte. The organic claim is the flags-off claim's select list, `ORDER BY` and locking around the bound and predicate. Each admission maps to its claim.
  - (`src/writer_plan.rs`) Organic params accept an empty or `default` workflow and any boolean subset of the attach flags. They refuse other workflows; `delete_xxx`, `delete_content_types`, unknown and case-variant flags; and string, numeric and null flag values.
  - (`src/worker.rs`) Each abstention maps to its reason label.
  - (the binary) `--admit-organic` requires `--admit-flags-on`. A negative bound, and a bound without the switch, are refused. The defaults are off and 0.
- **Migration-backed** (`tests/worker_pg.rs`, on the workspace's PostgreSQL 18.6 and on musl 16.15):
  - Each producer shape, at its priority, is claimed in Go's order exactly within bounds 0, 3, 4, 9, 10, 19 and 20; the Go-only shapes never are. The flags-on claim still takes only the explicit subsets, the probes leave every row unchanged, and the worker's admission follows its configuration only with a live materializer.
  - The predicate, evaluated over the stored column, agrees with an independent Rust reference on 181 payloads, 33 of them admitted. They cover every producer shape; each field missing, null, retyped, or under a case-variant name; `ClassifyMode` as `-0`, `1e0`, `1.0` and others; 0, 1, 2, 99, 100, 101 and 250 hashes; 39- and 41-character, `0x`, upper-case, newline-terminated and unicode-escaped hashes; each flag true, false, null, 0, 1, `"true"`, an array or an object; `delete_xxx`, `delete_content_types` and unknown flags; and duplicate keys. Every admitted payload decodes and passes the validator, and the claim takes exactly the admitted rows.
  - The plan: an Index Scan on `queue_jobs_claim_idx` with the bound in its Index Cond, no sort, and neither 00035's nor 00036's index, as custom and generic plans, for (a), (b), and 20,000 DHT rows within the bound.
  - An organic DHT job leaves the same image, and makes the same TMDB requests, as the explicit flags-on job.
  - Explicit organic flags override the defaults: `tmdb_enabled: false` makes no TMDB request while local search still attaches, and `local_search_enabled: false` sends the local movie to TMDB.
  - The retry jobs of a DHT job, of an explicit empty workflow with empty flags, and of a rematch batch child at priority 10 carry `default`, the mode and the flags, at priority 0, and bound 0 claims them.
  - An organic job whose hint the writer refuses (an unscannable `video_source`) abstains with reason `hint` (`payload` stays 0), stays excluded while the job behind it is processed, and Go then claims it untouched.
  - A type-only hint with `languages = '[]'`, as every prod hint has, and SQL NULL episodes classifies as one with NULL `languages` does, and the hint is used. A language Go writes is applied (Milestone 10); one Go cannot scan abstains.
- **Mutations:** 21, all killed. They are:
  - an absent attach flag resolves to `false`;
  - the core defaults override the payload's attach flags;
  - the SQL admits a custom workflow, extra or case-variant keys, a non-boolean flag, `delete_xxx`, more than 100 hashes, or any hash element (six mutations);
  - the bound is exclusive, or dropped;
  - the validator skips the flag key set;
  - organic admission starts without flags-on, or a non-live worker claims organic payloads;
  - a retry keeps the named workflow, or loses `ClassifyMode`;
  - the flags-off or the flags-on claim drifts by a byte;
  - the worker ignores its exclusions under organic admission, or the claim drops them;
  - the `CASE` flattened to `AND NOT`s, or to `IS NOT TRUE`s. The second keeps every verdict, because PostgreSQL happened to run each type guard first, so the agreement test passes. Only the plan test catches it: the `AND`ed selectivities move the generic plan to a bitmap scan and a sort.

Known differences from Go, beyond Milestones 7 and 8:
- **Nulls and numbers.** A payload with a JSON `null` field, or a `ClassifyMode` other than the integers 0 and 1, is left to Go.
- **Hinted organic jobs (M3).** Since Milestone 10, a DHT or retry job whose torrent has a sourced or enriched hint is settled like any other; the `hint` and `ambiguous` counts measure the jobs Milestone 10 still leaves to Go.

## Milestone 10: sourced and enriched hints

The loader now decodes every `torrent_hints` column Go reads, and the writer
classifies sourced and enriched explicit hints as Go does. Before, it read only
bare type-only hints and every other hint abstained with reason `hint`.

**Decode.** The hint query selects `content_type`, `content_source`,
`content_id`, `languages::text`, `episodes::text`, the five `video_*` columns
and `release_group`. `title` and `release_year` are not read: Go's GORM scan
loads them, but neither `ApplyHint` nor the workflow reads them, as
`TestHintTitleAndReleaseYearDoNotReachClassification` shows over the
classifier corpus (330 inputs, three hint shapes, local search off and on, with
equal results and equal search arguments). `StoredHint::decode` takes a row as
Go's scan does, but over a deliberately narrower domain:
- `content_type`: the canonical spelling only. Go's go-enum scan also takes `Movie`.
- `content_source`: SQL NULL, or non-empty. Go treats `''` as a valid source.
- `content_id` with a source: an ASCII letter or digit, then letters, digits, `.`, `_` or `-`. Go concatenates `"/find/" + id` raw, while Rust's client parses the URL, so a separator, an escape or a leading dot would not reach TMDB as the same request. Without a source the id is never read, so any id is accepted.
- `languages`: SQL NULL, JSON `null` and `[]` are no languages. Otherwise only the lowercase alpha-2 codes Go's `MarshalJSON` writes, in `Languages.Slice()` order. Go also takes `EN`, `eng` and `english`.
- `episodes`: SQL NULL, JSON `null` and `{}` are not applied (`len > 0` in Go). Otherwise seasons and episodes with canonical decimal keys up to 65535, each episode `{}`. Refused: `{"1":null}` (Go persists `{"1":null}`), episode values other than `{}` (Go persists `{}` for them), `"01"`, `"+1"`, `"-1"`, and numbers above `u16` (the writer persists episodes through their `S01E02` rendering).
- `video_*`: a canonical spelling, matched ignoring ASCII case. Go folds Unicode case, so it also takes `WOR\u{212A}PRINT` (KELVIN SIGN) and `WEBR\u{130}P`.
- `release_group`: any value. `''` is applied, as in Go.

Every value Go's scan rejects is refused too. Go then fails the whole job's
load, so refusing leaves the job to Go, which fails it as before. A refused
hint is `HintAdmission::Unsupported { detail }`, where `detail` names the
column. The job abstains with reason `hint`, the existing text, and the detail
in the log. The prod check (read-only, 2026-10-23) found 0 of 3,874,615 hint
rows outside the domain.

**Fixture.** `internal/parity/torrent_hint_decode_pg_gen_test.go`
(`integration` tag; `-update-torrent-hint-decode-parity` regenerates it) stores
141 rows in a scratch schema with the `torrent_hints` DDL, loads each through
`dao.TorrentHint`, applies it with `ApplyHint`, and writes
`testdata/parity/torrent-hint-decode/torrent_hint_decode.jsonl`. Each line
records the load error, or the normalized applied result, the persisted
`episodes` JSON, the source and id, and `hasHintedContentId`. Seven rows have
a twin that differs only in `title` and `release_year`, and the generator
fails unless the twins decode identically. Regenerated on musl PostgreSQL
16.15, the file is a fixpoint. Of the 141 rows, Go fails 29 and Rust refuses
all 29; Rust refuses 19 more (the list above); the other 93 decode, apply and
persist exactly as in Go.

**Admission.** `HintAdmission` is `Supported` (no hint, or a source-less one),
`NeedsLiveResolver` (a sourced hint), or `Unsupported`.
`index_loaded_torrents` refuses `Unsupported`, and refuses `NeedsLiveResolver`
unless the materializer is live, with the existing text and the detail
`sourced hint without a live resolver`. So the worker without
`--admit-flags-on` and the GraphQL reprocess path still
leave sourced hints to Go. With the switch, a sourced hint is classified as Go
classifies it: the pre-attach when its association's content is loaded, then
`attach_local_content_by_id`, then `attach_tmdb_content_by_id` when
`apis_enabled` and `tmdb_enabled` are on. `attach_local_content_by_id` is not
gated by any flag, so a flags-off job under the switch now makes a real local
lookup. Source-less enriched hints are `Supported` everywhere, including on
the worker without the switch.

**Precedence.** `effective_hint` keeps Go's order: a sourced explicit hint is
used as it is; otherwise the first eligible sourced association is reused
(not in rematch); otherwise, with no hint and no stored file list, the first
source-less association's type is preserved. Reuse now merges, as Go does
(`processor.go:129-131`): the association's type, source and id overwrite the
explicit hint's, and its episodes, languages, video attributes and release
group stay.

**Ambiguity.** Go preloads `torrent.Contents` without `ORDER BY` and takes the
first eligible association for reuse, and the first source-less one for the
preserved type. Where the choice matters, Rust leaves the job to Go:
- `AmbiguousContentReuse`: more than one association is eligible for reuse;
- `AmbiguousPreservedContentType`: no hint, no reuse candidate, no stored file list, and source-less associations of more than one type.

Both abstain with a new reason, `ambiguous`, because they hit unhinted torrents
too. Go writes one association per torrent and deletes the rest, so neither
should occur in practice. On the harness's corpora (read-only, 2026-10-23:
`main` seed, Go and Rust rounds, 120,957 torrents; `hint` seed, Go and Rust
rounds, 4,004 torrents and 4,004 hints), both counts are 0, and so is the
count of torrents with more than one association.

Gates:
- **Unit** (`src/load.rs`):
  - The precedence table: six explicit hints (none, type-only, enriched, source-less with an id, sourced, another type) against eleven association sets, in default and rematch mode, with and without a file list: 264 cases. Where `content_ambiguity` is `None`, `effective_hint` equals a line-for-line transcription of Go's loop under every row order. Where it is `Some`, Go's own verdict differs between at least two orders, so no refusal is spurious.
  - The decode fixture: every row Go fails, Rust refuses; every row on the reviewed list, Go accepts and Rust refuses; every other row matches Go's source, id, `hasHintedContentId`, applied result and persisted episodes, and is admitted as `NeedsLiveResolver` exactly when Go has a hinted content id.
  - Bounds the fixture does not reach: 65535 and 65536, empty keys, `[]` episode values, and the id charset.
  - Reuse keeps the explicit attributes; ambiguity by kind; admission by source.
- **Unit** (`src/writer_plan.rs`, `src/worker.rs`): the admission and ambiguity matrix, live and not; each new error maps to its reason.
- **Migration-backed** (`tests/writer_load_pg.rs`, `tests/worker_pg.rs`, on PostgreSQL 18.6 and musl 16.15):
  - An enriched hint loads its attributes (ASCII case folded, languages in Go's order); an unscannable `video_source` is `Unsupported`; a sourced hint without a live resolver keeps the existing text.
  - Under the switch, flags off and on: a `tmdb` hint attaches by primary key and an `imdb` hint by attribute, the first of two candidates in identity order winning, with no TMDB request. Without the switch the job abstains with the existing text.
  - `/find` then details attach TMDB content, with one request each.
  - A `/find` 404 fails its torrent into the retry job; a details 404 is unmatched, and the classification goes on to search.
  - A source-less hint with an id makes no resolver call on a flags-off job; a sourced one makes one.
  - An enriched hint keeps its attributes through content reuse, over what the name parses to.
  - Rematch searches again and deletes the stale association; the default mode reuses it.
  - `{}` episodes write SQL NULL; one season is written.
  - Both ambiguities abstain as `ambiguous`, with zero writes.
  - A sourced hint TMDB finds as content the job also attaches locally abstains on the conflicting images.
  - Every fixture row, stored and loaded through the loader's own query, decodes as its text does.
- **Go:** `go test ./...`, the integration tests on musl PostgreSQL 16.15, every flagged generator regenerated (byte-identical except `testdata/parity/searchquery/torznab_search.jsonl`, whose drift the base tree reproduces exactly), the new generator's fixpoint, and golangci-lint (0 issues; with the `integration` tag, 0 in the new files).
- **Regression:** the Milestone 6 120k differential stays byte-identical: B and C equal A in both rounds (241,982 and 243,179 lines). The classifier replay and `prod_corpus_gate` pass, and so does the CI suite (`worker_pg` 45, `writer_load_pg` 1) on musl 16.15.
- **Mutations:** 19. All 17 non-equivalent ones are killed:
  - reuse drops the explicit hint's attributes, is allowed in rematch, or is allowed under a sourced explicit hint (three mutations);
  - a sourced hint is admitted without a live resolver;
  - an empty source is taken as no source;
  - an empty release group is filtered;
  - an unscannable video value becomes none;
  - `{}` episodes are applied;
  - `/find` reads the wrong result bucket;
  - the alternative by-ID lookup loses its identity `ORDER BY`;
  - either ambiguity is not refused (two mutations);
  - registering conflicting attached content keeps the first;
  - languages take any spelling Go parses;
  - episode keys take a leading zero;
  - the content id charset is dropped;
  - an ambiguity is counted as `hint`.

  Two are equivalent under the core workflow, and survive:
  - `hasHintedContentId` from the id rather than the source. A source-less hint with an id then enters the by-ID branch, but both lookups return unmatched on the empty source without a call, and `find_match` hands back the classification unchanged.
  - TMDB-by-ID typed from the hint before the classification. At that step the classification's type is the hint's: `ApplyHint` set it, and only an `unknown` type is detected.

Known differences from Go, beyond Milestone 9's:
- **Stricter decode.** The 19 fixture values that Go accepts and Rust refuses leave the job to Go. Prod has none.
- **Ambiguous associations.** Jobs whose result would depend on Go's row order are left to Go.
- **Conflicting images.** A job still abstains when TMDB resolves a sourced hint to content that another of its torrents attaches from the local table (`ConflictingAttachedContent`, reason `unsupported`). The job then holds two different images of one content row, and the writer does not reproduce how Go persists them.

## Milestone 11: the payload key set

serde drops a key `ProcessTorrentParams` does not declare. Go's
`encoding/json` binds a case-variant key to the field, case-insensitively, and
the last one in the stored order wins. Go's flag map also keeps any name. In
`{"ClassifierWorkflow":"default", …, "classifierworkflow":"custom"}`, `jsonb`
stores the lowercase key second, so Go runs `custom` while serde decodes
`default`.

`ProcessTorrentWorker` therefore checks the raw payload first
(`check_payload_key_set`), before serde and the database, under every
admission. A payload must be a JSON object:
- its keys are a subset of `ClassifyMode`, `ClassifierWorkflow`, `ClassifierFlags` and `InfoHashes`, spelled exactly;
- `ClassifierFlags`, if present, is an object; a JSON `null`, array or string is refused;
- each flag is one of the three attach flags, spelled exactly, with a JSON boolean value.

Anything else abstains with reason `payload`, and the row is untouched. The
text names the first offending key in sorted order, never a value, for
example `payload: unexpected key "classifierworkflow"`. Exact duplicate keys
cannot reach the worker, because `jsonb` keeps only the last. The shared
`ProcessTorrentParams` stays lenient, because the GraphQL reprocess path and the
replay tools decode it too. Under organic admission
`validate_supported_params` still re-checks the flags as a backstop for those
callers.

**Explicit admissions.** The flags-off and flags-on claims (Milestones 6 and 7)
hold the top-level keys to the same four, but match `ClassifierFlags` by
containment. So they claim a payload that carries another flag beside the
three attach flags, such as `delete_xxx` or a case-variant name:
- before this milestone, a boolean extra flag reached the Rust classifier, a path no gate compared with Go;
- now such a job is claimed, abstained as `payload`, and left to Go.

Under these admissions a non-zero `payload` count therefore means non-canonical
rows were left for Go, not that the SQL and the validator disagree. No Go
producer writes another flag beside explicit attach flags. Under organic
admission the SQL refuses every such shape, so `payload` stays 0 there.

Considered and rejected: tightening migrations 00035 and 00036 to key-set
equality on `ClassifierFlags`. The validator now guards that path, and it
would mean replacing both partial indexes in prod with a migration 00037.

Gates:
- **Unit** (`src/supported_subset.rs`):
  - Accepted: every producer shape, including `{"InfoHashes":[…]}`, `ClassifyMode` without `ClassifierFlags`, an empty `ClassifierFlags`, flag subsets, and explicit `false` or `true`.
  - Refused with the key named: a case-variant or extra top-level key, a non-object payload, a `ClassifierFlags` that is not an object, `delete_xxx` (`true` and `false`), `delete_content_types`, a case-variant or empty flag, and non-boolean values.
  - No refusal text carries a value.
- **Unit** (`src/worker.rs`), through the worker's own `process` on a pool with no server behind it: under each of the three admissions, a case-variant key, an extra key, an extra key on a payload serde also refuses, an extra flag, and a null `ClassifierFlags` each abstain as `payload` with that text, before any database access. A payload inside the key set goes on to the database and fails as Go's handler does.
- **Migration-backed** (`tests/worker_pg.rs`):
  - Under the flags-off admission (`delete_xxx: false`) and the flags-on admission (`unknown_flag: true`), the job is claimed and abstains as `payload`. The row is untouched, the job behind it is processed, the counts are `payload` 1 and `processed` 1, and Go then claims the row.
  - A case-variant workflow key, an extra key and a case-variant `ClassifierFlags` are claimed under no admission: the organic worker stays idle with no TMDB request, and the rows are untouched.
  - Over Milestone 9's 181 payload variants, `check_payload_key_set` agrees with an independent key-set reference, so it never refuses a payload the organic claim admits.

- **Mutations:** 9, all killed:
  - the worker skips the check, or checks only under organic admission;
  - top-level keys match case-insensitively;
  - the flag name or flag value check is skipped;
  - a non-object `ClassifierFlags` is allowed;
  - an extra top-level name is allowed;
  - the refusal is counted under another reason;
  - the check runs after serde.

  The last mutation leaves every reason, row and count as they were. Only one
  test catches it: a payload that both serde and the check refuse, whose
  abstain text then names serde's error instead of the key.

## Milestone 12: HTTP/2 status text

Go's TMDB client talks HTTP/2 to api.themoviedb.org, and over HTTP/2 the
status text it stores is Go's own, not the server's. The Rust client now does
the same. That closes Milestone 8's "HTTP/2 status text" difference.

**Go negotiates HTTP/2.**
- `newResty` (`internal/tmdb/requester_lazy.go:91-101`) is a plain `resty.New()`. Nothing in `internal/` or `cmd/` overrides its transport, TLS config or proxy.
- resty's transport sets `ForceAttemptHTTP2: true`: `transport.go:29` in v2.17.2 (this tree's `go.mod`) and `transport.go:26-29` in v2.16.5 (the prod images `p0-f4412986` and `l3-hedge-f0fe01a6`). Both build with go 1.23.6 (`golang:1.23.6-alpine3.20`).
- In go1.23.6 `net/http`, `ForceAttemptHTTP2` overrides the opt-out that resty's custom dialer would otherwise trigger (`transport.go:396-404`). Only `GODEBUG=http2client=0` or a non-nil `TLSNextProto` would turn HTTP/2 off, and neither is set: the live pods have no `GODEBUG` and no proxy variables, and gluetun is a pod-network VPN, not a TLS-intercepting proxy.
- Go offers ALPN `h2`, then `http/1.1` (`h2_bundle.go:7429-7434`). A TLS-handshake-only probe of api.themoviedb.org:443 negotiated `h2` (2026-10-24).

**The text.** HTTP/2 has no reason phrase. Go builds `res.Status` from the
`:status` value, a space and `http.StatusText(code)` (`h2_bundle.go:9641`).
`requester.Request` stores `TMDB request failed: <res.Status()>`, so a code
Go does not name is stored as `599 `, with a trailing space. Go's table is not
hyper's either. Both name the same 62 codes, but Go words 203, 413, 414 and 416
differently, e.g. `413 Request Entity Too Large` where hyper has `413 Payload
Too Large`. Turning on HTTP/2 without this milestone would have stored hyper's
wording for those codes and abstained on every unnamed one.

**Mechanism:**
- `bitmagnet-tmdb` builds reqwest with `http2`, so it offers ALPN `h2`, then `http/1.1`, as Go does, and both sides get whatever the server picks.
  - Cleartext stays HTTP/1.1, so the harness's plain-HTTP fake TMDB is unchanged.
  - The only lock change outside dev-dependencies is reqwest's edge to `h2`, which tonic already builds.
  - The dev-dependencies add `rcgen` 0.13.2 and `yasna` 0.5.2.
- `HttpResponse::version` records the protocol the response came over.
- `TmdbError::from_status_line` handles 2xx and the 401/404 sentinels first, whatever the protocol.
  - Over HTTP/2 the line is then the code, a space and `go_status_text(code)`.
  - Any other protocol keeps Milestone 8's HTTP/1.x rule unchanged.
- `go_status_text` reads `src/go_status_text.tsv`, which Go writes itself. It has one row per code from 100 to 999, and the code stands alone where Go has no text.
  - `go test ./internal/tmdb/ -run TestStatusTextFixture -update` regenerates it.
  - The test refuses any toolchain but `go.mod`'s.
- Every HTTP/2 status renders, so `UnrenderableStatus` is now HTTP/1.x only. An HTTP/2 `599` fails only its torrent with `TMDB request failed: 599 `, where an unnamed code would otherwise have abstained.
- Nothing above the transport changes: the rate limit, the two-request semaphore, the retries and the 10 s per-attempt timeout. Over HTTP/2 both sides multiplex on one connection per host, with a 90 s idle timeout.
- There is no production knob. A test trusts its local server through `ReqwestTransport::with_root_certificate`, which exists only under `#[cfg(test)]`.

Gates:
- **Go** (`internal/tmdb/status_text_parity_test.go`):
  - `TestStatusTextFixture`: the toolchain is `go.mod`'s (`go1.23.6`), and the committed table is byte-identical to its `StatusText` for 100–999.
  - `TestStatusTextOverHTTP2`: the production `newResty` client calls an `httptest` server running HTTP/2 over TLS, whose certificate is added to resty's TLS config. For 413, 414, 416, 422, 429, 500, 520, 599 and 999, and for the 401 and 404 sentinels:
    - `res.RawResponse.Proto` is `HTTP/2.0`;
    - `res.Status()` is the code, a space and the committed table's text, which equals `StatusText`;
    - the error is `TMDB request failed: ` plus that, and 401 and 404 are `ErrUnauthorized` and `ErrNotFound`.
  - Afterwards the client's transport is still resty's, with `ForceAttemptHTTP2` set.
- **Unit** (`bitmagnet-tmdb`):
  - The table:
    - its header names the `go.mod` toolchain. The test reads the repository's `go.mod` with `include_str!("../../../../go.mod")`, from outside the crate, as `bitmagnet-bloom`'s parity test does. So `cargo test` needs the full checkout CI uses, and on a bitmagnet-rs-only copy, such as the Docker build context, the crate's tests fail to compile. The crate itself still builds there;
    - it has 900 rows, one per code, in order;
    - lookups return Go's text, `""` for an unnamed code, and nothing outside 100–999.
  - Over HTTP/2:
    - 304, 413, 414, 416, 422, 429, 500, 503, 520, 599 and 999 render Go's text;
    - a stray phrase is ignored;
    - 401, 404 and 2xx are unchanged.
  - The HTTP/1.x tests are unchanged, and a 413 with hyper's canonical phrase still renders `413 Payload Too Large`.
  - Over a local TLS server with a throwaway CA (`tls_stub`), the transport records:
    - HTTP/2 with no phrase from a server that offers only `h2`;
    - HTTP/1.1 with its phrase from one that offers only `http/1.1`.

    Cleartext stays HTTP/1.1.
  - Through the whole client over HTTP/2, the Go test's nine codes plus 404 and 401 give Go's text, and keep their status at the seam.
  - Through the whole client over TLS HTTP/1.1, `413 Payload Too Large` and `599 status code 599` keep the server's line, and `500 ` abstains.
- **Unit** (`src/live.rs`): over HTTP/2, a 413 and a 599 fail only the torrent, with `413 Request Entity Too Large` and `599 `.
- **Regression:**
  - CI on musl PostgreSQL 16.15 passes: the workspace tests (2,049), clippy, fmt, the 1.97.1 MSRV check, cargo-deny, `worker_pg` (47) and `writer_load_pg` (1).
  - `worker_pg` also passes on glibc PostgreSQL 18.6.
  - The Go jobs pass: `go test ./...`, the goldens, parity, gofmt and golangci-lint (0 issues).
  - The Milestone 6 120k differential stays byte-identical: B and C equal A in both rounds (241,982 and 243,179 lines).
- **Mutations:** 12, all killed:
  - HTTP/2 uses the HTTP/1.x rule;
  - HTTP/2 uses hyper's canonical reason;
  - an unnamed HTTP/2 code is unrenderable;
  - the trailing space is dropped;
  - the table lookup is off by one;
  - the transport does not record the version;
  - reqwest is built without `http2`;
  - the HTTP/2 branch runs before the sentinels;
  - the branch is inverted, so HTTP/1.x uses Go's text;
  - a hand-edited row (413 as `Payload Too Large`);
  - a deleted row;
  - two rows swapped.

  The sentinel-order mutation changes only the variant, not the text. Only the
  unit test catches it: the error is `Http` instead of `Unauthorized` or
  `NotFound`.

Known differences from Go:
- **Malformed `:status`.** Go accepts any `:status` that `strconv.Atoi` parses, such as `0599` or `+200`, and stores it as sent. The h2 crate refuses anything but three digits, so Rust sees a transport error and abstains. TMDB sends three digits.
- **Refused streams.** Go transparently retries a request whose stream a GOAWAY left unprocessed. If hyper surfaces such a stream as an error, it is a transport error: retried, then abstained.

## Milestone 13: progress metrics and loop liveness

The job counters say how jobs ended, not when the loop last moved. A loop
stuck on a claim statement that never returns, a job past its timeout that
never yields, or a timer that never fires leaves them flat, which looks like
an empty queue. The pod's TCP probes still pass, because the metrics listener
is a separate task. This milestone adds when the loop last moved, how long
each job takes, and a liveness check that follows the loop. None of it
touches what a job writes. The review fixes below add one statement to the
claim transaction: a lock timeout.

**Metrics** (`register_progress_metrics`; the binary registers them in the
shared registry):
- `bitmagnet_process_torrent_worker_last_poll_timestamp_seconds`, a gauge: the Unix time the last poll completed, whatever it found. That can be a settled or abstained job, nothing to claim, or a database error.
- `bitmagnet_process_torrent_worker_last_settled_job_timestamp_seconds`, a gauge: the Unix time a job was last settled as processed, retry or failed. An abstention rolls its claim back, so it does not move this gauge.
- `bitmagnet_process_torrent_worker_job_duration_seconds{outcome}`, a histogram: each claimed job's time from its claim to its settle, or to its abstention's rollback. `outcome` is `processed`, `retry`, `failed` or `abstained`, and all four series exist at zero before the first job.
  - The buckets are 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 30, 60, 120, 300, 600 and 900 s (`JOB_DURATION_BUCKETS`). A 100-torrent job without TMDB settles in tens of milliseconds, TMDB round trips add up to seconds, and a job cut at the 600 s timeout settles just after it, in the 900 bucket.
  - A job past its deadline settles without its handler running, so its time runs from the poll's start.
  - An empty poll is not timed.

Both gauges are 0 until their first event. A job dropped at shutdown, or one
whose settle fails with a database error, rolls back unobserved. It is claimed
and observed again later.

**Liveness** (`src/liveness.rs`). The loop waits on one thing at a time, and
each wait has its own bound. Before each wait the loop arms a deadline: the
end of that wait, plus `--liveness-slack-seconds` (default 60). The slack
covers the claim, settle and rollback statements, which have no client-side
bound, and scheduling. The claim transaction bounds their lock waits at 30 s
on the server (below), within the default slack.

| phase | armed | deadline |
|---|---|---|
| `starting` | when the worker is built | built + slack |
| `claiming` | before each poll | poll start + the pool's acquire timeout + slack |
| `job` | when the poll claims a job, naming it | claim + job timeout + slack |
| `idle` | after an empty or failed poll | the next poll + slack |

While a job runs the loop is only awaiting it, so the claim is the progress.
The job timeout ends the job, and the slack covers its settle. Under flags-on
and organic admission the composition runs on `spawn_blocking`, so the timeout
ends the job on time. Shutdown needs no phase of its own: the grace never
extends a job past its timeout. So the check goes stale only when a wait
outlives its own bound by the slack:
- a claim or settle statement that never returns;
- a job past its timeout that never yields;
- a timer that never fires;
- a loop stuck between waits.

It is live again as soon as the loop arms its next wait.

**The endpoint.** `bitmagnet_common::metrics::maybe_spawn_metrics_server_with_liveness`
serves the check at `GET /livez` on the metrics listener
(`BITMAGNET_METRICS_ADDR`), beside the unchanged `/` and `/metrics`:
- live: `200 OK`, `text/plain; charset=utf-8`, for example `ok: idle, progress due within 187s`;
- stale: `503 Service Unavailable`, for example `stale: claiming, progress overdue by 12s`, and the worker logs it at error once per request;
- each body is one line naming the phase, in whole seconds;
- in `job` it names the job too, for example `stale: job <id>, progress overdue by 3s`, and the error log carries `job_id`.

Only a binary that opts in serves the path. Every other listener sharing
`bitmagnet-common::metrics` still answers `/livez` with its old 404, and so
does any other path (`/livez/`, `/livez?verbose`). The worker now binds the
listener once the worker is built, armed `starting`: after the PostgreSQL
connect and the Goose check, as before, and now also after the classifier
compiles. Its first poll follows at once.

**Production numbers**: an acquire timeout of 5 s, a 127 s interval ± 30 s,
a 600 s job timeout, a 20 s shutdown grace, and the default slack of 60 s:

| phase | stale after |
|---|---|
| `claiming` | 65 s from the poll's start |
| `job` | 660 s from the claim |
| `idle` | at most 217 s after the poll ended (157 + 60) |

A kubelet `httpGet` probe every 30 s with `failureThreshold: 3` restarts the
container at most 90 s after the check goes stale. The worst cases are:
- a job wedge: 750 s after its claim;
- an idle-loop wedge: 307 s after the last poll;
- a claim wedge: 155 s after the poll started.

The old TCP probe caught none of these. A database that stalls one statement
for longer than the acquire timeout plus the slack also restarts the worker,
which is harmless because the claim rolls back. Raise the slack if such stalls
are expected. A lock wait is not such a stall: the claim's lock timeout ends
it at 30 s as a counted error, and the loop polls again.

Gates:
- **Unit** (`bitmagnet-common`, `src/metrics.rs`):
  - opted in, `/livez` answers 200 or 503 with the check's body, as plain text with its length;
  - `/metrics` is unchanged, whatever the check says;
  - `/livez/`, `/livez?verbose` and `/healthz` answer 404;
  - a listener that did not opt in answers `/livez` with the old 404.
- **Unit** (`src/liveness.rs`):
  - a phase is live through its end plus the slack, and stale 1 ms later, with the overdue time in the text;
  - re-arming moves the deadline either way;
  - `new` and `arm` time the bound from when they are called;
  - a deadline past any representable instant never goes stale.
- **Unit** (`src/worker.rs`):
  - the metrics start at 0 with all four outcomes and the 17 buckets, and each consume outcome maps to its label, with an empty poll unlabelled;
  - an idle loop over an unreachable pool stamps every failed poll and times no job;
  - with a 150 ms slack, the loop stays live through waits that each outlast the slack:
    - claims that wait out a 600 ms acquire timeout;
    - a 1 s idle sleep;
- **Unit** (the binary): the slack defaults to 60 s, reaches the config, and 0 is refused.
- **Migration-backed** (`tests/worker_pg.rs`):
  - One test drives the jobs one at a time: an empty poll, a processed job, an abstained job (a sourced hint), a retry, a failure at max retries, and an expired deadline.
    - Each poll moves the poll gauge.
    - Only the three settles move the settled gauge.
    - Each job lands in its outcome's histogram, with its time no longer than its poll.
    - The histogram counts (processed 1, retry 2, failed 1, abstained 1) equal the job counters.
  - Another test stalls a job behind a lock on `torrent_contents`, with a 1.5 s job timeout and a 300 ms slack.
    - The check stays `ok: job` throughout, then `ok` once the job settles as a retry with Go's timeout text.
    - Its time falls between the 1 s and 2.5 s buckets.
    - Next, `queue_jobs` is held `ACCESS EXCLUSIVE` behind a 100 ms acquire timeout. The claim goes `stale: claiming` no sooner than 400 ms (100 + 300), and recovers to `ok: idle` once the lock is released.
  - Both passed 10 of 10 repeated runs. The unit liveness tests passed 20 of 20, and 10 of 10 beside eight CPU spinners on four cores.
- **Regression**, on PostgreSQL 18.6 at Goose head 36, with rustc 1.99.1:
  - fmt and workspace clippy (`-D warnings`) are clean;
  - `cargo test --workspace --locked`: 2,093 passed, 0 failed, 97 ignored;
  - `worker_pg` 57, `persist_pg` 2 and `writer_load_pg` 1 pass.
- **Mutations:** 21, all killed:
  - the claim is not armed, or is armed without the acquire timeout;
  - the idle sleep is not armed;
  - the job is not armed;
  - there is no slack;
  - the check is never stale;
  - `starting` has no deadline;
  - a stale check answers 200;
  - `/livez` matches any path;
  - `/livez` is served without opting in;
  - the poll gauge moves only on `Ok` polls;
  - an abstention moves the settled gauge;
  - an empty poll is timed;
  - a retry is labelled `failed`;
  - the outcomes are not pre-registered;
  - the last bucket moves from 900 s to 600.5 s;
  - a job's time is near zero, as if timed from its settle;
  - the slack flag is ignored;
  - the slack flag is not validated.

  No unit test claims a job, so three are killed only by `worker_pg`: the
  unarmed job, the abstention that moves the settled gauge, and the job time
  near zero.

Known limits:
- **Flags-off composition.** It runs on the runtime thread, so a job there past its timeout holds the loop until the composition returns. Past the slack, the check goes stale.
- **Older images.** An image from before this milestone answers `/livez` with 404, so an `httpGet` probe on it would restart it in a loop.

**Review fixes (2026-11-05).** The s0 review found one medium and two low
issues:
- **A silent client held the listener (medium).** `bitmagnet-common::metrics` awaited each connection inline, and its request read had no timeout, so a client that connected and sent nothing held `/livez` and `/metrics` for as long as it stayed open. Each connection now runs on a task of its own (the gatherer and the check behind an `Arc`), and one that sends no request within 5 s is closed unanswered. Every answer is byte-identical, for the worker and for every other binary on the shared listener.
- **The stale check did not name the job (low).** `job` now carries the claimed job's id: the check's text names it (`ok: job <id>, …`, `stale: job <id>, …`), and so does the stale check's error log, as `job_id`. Every claim is logged at info: `claimed process_torrent job job_id=… priority=… retries=…`.
- **A claim could wait on a lock for ever (low).** The admitted claim transaction now starts with `SET LOCAL lock_timeout = '30s'`, as a statement of its own; every claim SQL text is unchanged. A claim or settle behind a lock, such as `queue_jobs` held `ACCESS EXCLUSIVE` by a migration, fails after 30 s with SQLSTATE `55P03`. The poll is counted as an error, the claim rolls back, and the loop polls again after its interval, instead of waiting until the liveness check restarts the container. `LOCAL` ends with the transaction, so the handler's statements and the connection's next user keep their own setting. Go's claim sets no lock timeout; its claim waits as long as the lock is held.

A second s0 review, of those fixes, found two latent listener issues, fixed
in a later commit:
- **Gathers ran concurrently.** Since connections run concurrently, so did their gathers. An asynchronous gatherer that queries the database, such as the batch worker's on its 2-connection pool, could have overlapping scrapes, abandoned ones included, starve its pool. Scrapes now run the gatherer one at a time, behind a mutex; `/livez` never waits on it.
- **The answer's write had no timeout.** A client that does not take its answer within 10 s is abandoned, and the listener's `failed to serve metrics connection` warning logs it.

Tests: two overlapping scrapes never gather at once, and `/livez` answers
200 within 1 s while a gather is blocked; an answer the client never takes,
over a 64-byte pipe, is abandoned after the write timeout.

Mutations: 4; 3 killed: no gather lock, `/livez` taking the gather lock, and
no write timeout. The fourth survives: the public listener's write timeout
raised to an hour. No test blocks a write on a real socket, which takes an
answer larger than its buffers, so the public path's 10 s is held by the
constant alone (`TIMEOUTS`); the read timeout of the same constant is tested
there.

**A gather that never ended (2026-11-05, sole review round 2, low).**
Behind the gather lock, every later scrape waited for as long as one gather
hung, such as the batch worker's status query, which has no statement
timeout: one parked task and socket per scrape, and no answer at all. A
scrape now waits 5 s at most for the asynchronous metrics, its wait for the
lock included (`TIMEOUTS.gather`). Past that it answers 200 with the
process registry alone, as on a gatherer error, and warns `failed to gather
asynchronous metrics` with `error="not gathered within 5s"`. 5 s is the
read timeout's value,
and it keeps the answer inside Prometheus' default 10 s scrape timeout,
which our ServiceMonitors leave as it is; the write timeout's 10 s would
answer after Prometheus has given up. `/livez` never waits on the lock.

A scrape whose own gather runs out drops it, which cancels it in this
process only. Its query goes on in the server, and sqlx holds its
connection until the query ends, since it pings a connection it gets back.
Under a hang that lasts, each later scrape can so hold one more of the
pool's connections, up to the pool's size; before, the hung gather held one
and every later scrape waited.

Tests: behind a gather that never ends, with a 200 ms bound, the first
scrape and eight queued behind it each answer 200 with the process registry
within 1 s of the eight being sent, and `/livez` answers 200 within 1 s; on
the public listener, a scrape whose gather never ends answers 200 with the
process registry after no less than 5 s and within 6 s.

Gates, for this fix and the panic text's (Milestone 14), on PostgreSQL 18.6
at Goose head 36, with rustc 1.99.1:
- fmt and workspace clippy (`-D warnings`) are clean;
- `cargo test --workspace --locked`: 2,122 passed, 0 failed, 113 ignored;
- `worker_pg` 73, `persist_pg` 2, `writer_load_pg` 1 and `queue_pg` 1 pass.

Mutations: 5, all killed:
- no gather timeout, killed by the queued scrapes' test alone;
- the lock taken outside the timeout, so the eight queued scrapes answer one
  bound after another;
- the public listener's bound raised to an hour, killed by the public test
  only (the queued scrapes' test, with its own bound, lets it live);
- the public bound lowered to 1 s;
- `/livez` taking the gather lock, killed by the earlier lock test.

The optional move of the flags-off composition onto `spawn_blocking` is not
done: production and the cutover run a live materializer, which composes
there already, and no small test can tell the two apart.

Gates:
- **Unit** (`bitmagnet-common`): with a silent connection open, `/livez` answers 200 within 1 s, and the silent one is closed unanswered within the 5 s read timeout plus 1 s; on a listener with a 100 ms read timeout, a silent connection is closed unanswered no sooner than 100 ms.
- **Unit** (`src/liveness.rs`): `job` names its job in both texts, and the stale check's error line carries `job_id`; the next phase drops the name.
- **Migration-backed** (`tests/worker_pg.rs`):
  - the stalled-job liveness test now requires `ok: job <its id>, `;
  - a new test holds `queue_jobs` `ACCESS EXCLUSIVE`: the poll fails with `55P03` after at least 30 s (30.2 s), counted as an error, with the row unchanged. Once the lock is released the job is processed, and the claim's info line is the poll's first line. An empty poll on a one-connection pool leaves that connection's `lock_timeout` as it found it.
- **Regression**, on PostgreSQL 18.6 at Goose head 36, with rustc 1.99.1:
  - fmt and workspace clippy (`-D warnings`) are clean;
  - `cargo test --workspace --locked`: 2,112 passed, 0 failed, 109 ignored;
  - `worker_pg` 69, `persist_pg` 2, `writer_load_pg` 1 and `queue_pg` 1 pass.
- **Mutations:** 12, all killed:
  - each connection is served inline on the accept loop;
  - the request read has no timeout;
  - the public listener's read timeout is an hour;
  - the text drops the job's id;
  - the stale log drops `job_id`;
  - a later phase keeps the job's id;
  - the claim arms `job` without its id (killed only by `worker_pg`);
  - no claim log;
  - no lock timeout;
  - the lock timeout is set for the session, not the transaction;
  - the lock timeout is 60 s;
  - the lock timeout is set after the claim.

## Milestone 14: sole mode (`--sole`)

Beside Go, the worker leaves Go every job it cannot reproduce: it abstains,
and the row waits for Go's worker. Once Rust is the queue's only consumer
there is no one to wait for. The owner's decision (2026-11-05): when Rust is
the only consumer, an unsupported payload and a deterministic abstention
settle `failed` with an explicit error, and a transient failure takes Go's
retry path, so no row stays pending for ever.

How it applies to jobs of several torrents was settled the same day (the
lead's reading of the owner's decision; the owner can override it):
- a torrent the worker cannot reproduce fails alone and the rest are
  persisted, as Go fails a single torrent (Q1);
- a job refused whole is split into one job per torrent, and a payload of
  more than 100 hashes stays an unsupported payload (Q2);
- a 401 keeps abstaining (Q3).

**The switch.** `--sole` (`BITMAGNET_PROCESS_TORRENT_WORKER_SOLE`) is off by
default and requires `--admit-organic`. With it the worker's admission is
`ProcessTorrentAdmission::Sole` (`ProcessTorrentWorkerConfig::sole`), which
has no priority bound: a job above one would wait for ever, with no one else
to claim it (#50). `--organic-max-priority` has no effect beside it, and the
worker logs a warning. It is still accepted, so that one setting serves this
image and the older one, which required it. Without a live materializer
`--sole` does nothing. Off, nothing changes: the same claim SQL, the same
key-set check, the same abstentions, and stored errors are not rewritten.

**Priorities.** Producers of `process_torrent` jobs use 0 (the DHT crawler, and
the retry job for a job's failed torrents), 4 or 10 (`process_torrent_batch`,
and migration 00032 admits no other) and 20 (the importer). The column is an
`integer` with no constraint, so a row can hold any other value. Beside Go the
bound leaves those to Go; a sole worker takes them all. Before Go goes off,
this shows what is waiting, and at which priority:

```sql
SET default_transaction_read_only = on;
SET statement_timeout = '20s';
SELECT queue, status, priority, count(*) AS jobs,
       count(*) FILTER (WHERE run_after <= now()) AS due, min(created_at) AS oldest
FROM queue_jobs
WHERE status IN ('pending', 'retry')
GROUP BY queue, status, priority ORDER BY queue, status, priority;
```

It is a look at one moment. What makes the handoff safe is that the last
consumer has no bound.

**The claim** (`SOLE_PROCESS_TORRENT_CLAIM_SQL`) is the organic claim without
its payload predicate and its bound: the same select list, exclusion list, `ORDER BY (status = 'retry'), priority, run_after` and
`FOR UPDATE SKIP LOCKED`. It runs on Go's `queue_jobs_claim_idx` and never
reads a payload to choose a row.

**The payload.** The worker checks the raw payload against the organic
admission itself (`check_organic_payload`), before serde. It accepts exactly
what `ORGANIC_PAYLOAD_PREDICATE` admits: the key set (Milestone 11), a
workflow that is empty or `default`, `ClassifyMode` 0 or 1, and 1 to 100
`InfoHashes` of 40 lowercase hexadecimal digits. The first field outside is
named, never its value. A payload it refuses, or one serde cannot decode,
settles `failed` at once (`JobVerdict::FailNow`), whatever retries it has
left, with `job failed to process: unsupported process_torrent payload: <why>`,
for example `... payload: InfoHashes has 101 hashes, not 1 to 100`.

**Every other refusal**, under sole:

| beside Go | class | under sole | stored error |
|---|---|---|---|
| `payload`: the composition's workflow or flag backstops (`OrganicWorkflowUnsupported`, `OrganicFlagsUnsupported`, `UnsupportedFlag`, the explicit-admission checks) | unsupported | failed now, however many torrents | `job failed to process: unsupported process_torrent payload: <error>` |
| `hint`: `AttachHintUnsupported` | deterministic, per torrent | split off (below); a job with no other torrents fails now | `job failed to process: unsupported process_torrent job: hint: <error> (<column>)` |
| `ambiguous`: `AmbiguousContentReuse`, `AmbiguousPreservedContentType` | deterministic, per torrent | split off | as above, `ambiguous: <error>` |
| `conflict`: `ConflictingReusableContent`, which no single snapshot produces since the NaN fix (below) | deterministic, whole job | split (below); a single-torrent job fails now | `job failed to process: unsupported process_torrent job: <error>` |
| `unsupported`: the loader bounds (sources per torrent and per job, content associations, the compressed blob, the job's file and byte budgets), blob and negative-value errors, an unknown content type, conflicting attached content, the classifier's own errors, every composer invariant, and a live composition on a runtime thread | deterministic, whole job | split; a single-torrent job fails now | as above |
| a cancelled composition, a classify pool that cannot start | transient | Go's retry | `job failed to process: <error>` |
| a database error (unchanged) | transient | Go's retry | `job failed to process: <error>` |
| a resolver failure other than a 401: a transport error or timeout, an unrenderable status, an undecodable body, a failed key check, a disabled client, a local search error | transient, per torrent | as an answered status (Milestone 8): the torrent goes into Go's retry job, or into the job's error when every torrent failed | `job failed to process: <path>: TMDB request failed: <Rust's text>` |
| a 401, answered or at key validation | — | abstained, as before | — |

Go's retry path is Go's handler error, unchanged: `retries` counts a retry
row's claim, then the job is retried after Go's backoff through `run_after`
until `retries` reaches `max_retries`, and then fails with the last error.

Deterministic means a retry meets the same refusal on the same rows: the
loader reads one repeatable-read snapshot, so an invariant failure is a Rust
bug, not a race.

**Splitting off** (Q1). Go classifies each torrent on its own: one it cannot
classify goes into its retry job, and the rest are persisted. Under sole,
torrents whose hint or associations the worker cannot reproduce are found
before anything is classified (`refused_torrents`). The job is then replaced by
two, one for these torrents and one for the others, as in a split (below). So
nothing is asked or written twice, whatever fails. In the first job no torrent
is left to classify and no retry would change that: it fails now with
`unsupported process_torrent job:` and one `<reason>: <refusal>` line per
torrent, in request order. The refusal is in the writer's own words, names the
hash (and a hint's column) and holds no upstream text. The second job runs as
any other. Missing torrents are in that one.

Beside Go nothing is split: one such torrent abstains the whole job.

**Splitting** (Q2). A refusal the loader or composer makes for the whole
job cannot be pinned on one torrent: two torrents' content conflicts, or a
job budget. A loader bound that one torrent trips (its sources, its blob,
its file count) also refuses the whole load. Under sole a job of more than
one distinct torrent is then replaced by one job per distinct torrent, in
request order, and settles `processed`. A new job has the shape of
Go's retry job for its hash, and the priority of the job that it replaces. Each then runs alone: the torrents the job could not
hold together are persisted, and one that still trips a limit fails now
with its own error. The jobs are inserted on the claim transaction
(`JobVerdict::Split`), except for one that waits already, and commit with
the `processed` settle or not at all. A crash between the two leaves the original row to be
claimed again and no job behind, so no torrent is processed twice. A job
of one torrent (duplicates included) fails now instead. More than 100
hashes is an unsupported payload, failed before the loader (above).

A torrent beyond a loader bound is not split off alone: that would
change the shared loader, which aborts on the first such torrent for every
admission. The outcome is the same, every other torrent persisted and the
offending one failed with its error, one job later.

**Stored error length.** Go does not cap a stored error:
`internal/queue/server/server.go` stores `jobErr.Error()` as it is, into
`queue_jobs.error`, a `text` column. Neither does the worker. A failed
row's error is at most one line per torrent, so at most 100 lines.

**A 401** (Q3) needs a new key and a restart, not a retry, and stays the
domain of the `BitmagnetProcessTorrentWorkerTmdbKeyRejected` alert. It is
the one deliberate exception to "no row stays pending for ever": failing
every job during a key outage would lose them all. Until Go is off, Go's
standby claims such a row after its 15-minute lag; after that the rows
wait for the key fix.

Nothing short of a restart clears a 401: the TMDB client's fail-fast latch
is only ever set, and a key check that answers 401, or a disabled client,
has no retry (the key-check retry below skips both). So under sole an
abstained job stays excluded from the worker's claims for the life of the
process; the cool-off (`abstain_cooloff`) applies only beside Go, where it
lets Go claim the row meanwhile. Nor does the exclusion list forget an
entry under sole. A forgotten row is the first one the next claim takes,
so with more stuck rows than the list holds the claims would cycle over
them without end and never reach the rows behind. Instead, an abstention a
full list cannot record makes the loop sleep a check interval, with its
jitter, as after an empty poll, and the worker warns once, when the list
first fills (`process_torrent exclusion list is full; ...`). Any other
abstention chains straight to the next claim, as before. With the default
1,024 entries, a larger backlog of 401s is claimed one row per check
interval, the same first unrecorded row each time, and the rows behind it
wait for the key fix as well; the restart that fix needs empties the list.
Beside Go nothing changes: an exclusion expires after the cool-off, and a
full list forgets its oldest entry.

**The key check** (gap 3). Under `--sole` the TMDB client retries a failed
key validation after a backoff (`TmdbConfig::key_check_retry`,
`KeyCheckRetry`): 15 s after the first failure, doubling to at most 5 min,
instead of failing every later call for the life of the process. Calls
inside the backoff fail with the latched error, so their torrents take Go's
retry path. A 401 and a disabled client still latch.

**What an error shows.** An error of a job shows a URL without its query, and without a user and a
password: `https://u:p@h/3/x?a=1` becomes `https://…@h/3/x?…`. The queue does that to every error that it stores, under every admission,
and also takes out what PostgreSQL can't store (`ErrorText` in `bitmagnet-queue`). The worker adds
nothing to it. A panic in the job's handler is such an error too: it takes Go's retry path with
`job handler panicked: <message>`. What a panic prints shows its URLs in the same way, since the
binary's first act is to install a panic hook for it (`install_redacting_panic_hook`). The records
below are older and show `REDACTED` there.

**Metrics.** `bitmagnet_process_torrent_worker_jobs_total` is unchanged: a
job failed at once is `outcome="failed"`, and a split job and each job split
out are `outcome="processed"` when they
settle so. Under sole the binary also registers two counters
(`register_sole_metrics`), every label set at zero:
- `bitmagnet_process_torrent_worker_sole_split_jobs_total{reason}`: jobs
  replaced by others. `hint` or `ambiguous` (the first refused torrent's
  reason) for one job with the refused torrents and one with the rest,
  `conflict` or `unsupported` for one job per torrent;
- `bitmagnet_process_torrent_worker_sole_failed_jobs_total{class,reason}`:
  jobs failed now. `unsupported`/`payload` for a payload; `deterministic`/
  `hint` or `ambiguous` for a job of refused torrents (the first
  torrent's reason), and `conflict` or `unsupported` for a single-torrent
  job refused whole.

A torrent that cannot be reproduced, among others, so counts as one split and
then as one failed job. A transient failure is not counted in either of them.

Milestone 17 replaced what is listed below about carving. Until then the refused
torrents went into Go's retry job, and the others were persisted at once.

Gates:
- **Unit** (`bitmagnet-queue`): the sole claim is the organic one with the predicate and the bound removed, and only the organic admission binds `priority <= $2`.
- **Unit** (`src/writer_plan.rs`):
  - carving sets aside only a hint or association refusal, with its reason and refusal; without it the first such torrent refuses the job, as before; a hash loaded twice is a duplicate however each copy went, and any other refusal still refuses the job;
  - a sole composition of a carved hint, a carved ambiguity, a missing hash and a classifiable torrent persists the one torrent; its ledger is the missing hash, then the carved torrents in request order, and so is its retry job; a job of only carved torrents has no retry job and is `all_carved`, one with a missing hash too is not; a carved torrent must have been requested; the organic and flags-on admissions, and a materializer that cannot serve sole, refuse the job at the hint;
  - a split is Go's retry job for each distinct torrent, in request order: priority 0, `max_retries` 2, due now, the resolved workflow.
- **Unit** (`src/supported_subset.rs`): `check_organic_payload` accepts each organic producer shape, including 100 hashes, and names the field of each refusal: an extra key, a null `ClassifierFlags`, a custom or null workflow, `ClassifyMode` 2, `1.0`, `-1` or null, `InfoHashes` missing, null, a string, empty or 101 long, and an upper-case, `0x`-prefixed, short, null or numeric hash.
- **Unit** (`src/worker.rs`):
  - under sole, each key-set refusal fails as `unsupported process_torrent payload` with the same cause, before any database access; under the three other admissions it still abstains;
  - each plan error maps to its class and text, as in the table: a payload error fails however many torrents the job names, every other deterministic error fails a job of one torrent (duplicates included) and splits a job of more, and the transient ones take the retry path either way;
  - a job whose every failure is carved fails now, one `<reason>: <refusal>` line per torrent, counted under the first one's reason;
  - the redaction passes Go's `TestRedactAPIKey` cases, and only a sole worker's `Fail` and `FailNow` are redacted;
  - the three sole counters start with every label set at zero;
  - the loop's sleep, now decided with the poll: a failed poll is followed by the check interval's sleep, as an empty one is, so a 500 ms run at a 200 ms interval over an unreachable database polls at most 3 times.
- **Unit** (`src/live.rs`): Milestone 8's table under the sole scope: the two 401 cases still abstain, the eight other abstaining cases fail only the torrent with the same error, and the rest are unchanged. Every `ResolveError` is classified both ways.
- **Unit** (`bitmagnet-tmdb`): the backoff runs 15, 15, 30, 60, 120, 240, 300, 300 s; a failed key check is retried after its backoff and not before, then serves calls; a 401 latches with or without the retry.
- **Unit** (the binary): `--sole` is off by default, requires `--admit-organic`, needs no bound and accepts one, and alone turns on the key-check retry, in the TMDB client's configuration as well (`tmdb_config`, with the base URL). The three sole counters are registered with `--sole` and only with it (`sole_metrics`).
- **Migration-backed** (`tests/worker_pg.rs`):
  - The sole claim on PostgreSQL 16.16: behind 100,000 rows at priority 30, it takes the first in 9 buffers (custom) or 6 (generic). It scans `queue_jobs_claim_idx` with the queue alone in the `Index Cond`, no `Sort` and no payload filter. With 1,024 excluded rows before them, 49 buffers. With 20,000 rows at priority 0, half of them upper-case, the plan is the same. The claim takes the row Go would, whatever its payload or priority; the organic claim skips it.
  - Over Milestone 9's 181 payload variants, `check_organic_payload` agrees with `ORGANIC_PAYLOAD_PREDICATE` on every one (33 admitted), and the sole claim takes all 181.
  - Unsupported payloads: an upper-case and a `0x` hash, 101 and 0 hashes, an extra key, a custom workflow, an extra flag, a non-boolean flag and `ClassifyMode` 2. The organic worker claims none of them. The sole worker fails each at once with its field, retries 0, and a retry row with retries left fails too. Counts: `failed` 10 and `unsupported`/`payload` 10; no TMDB request, no write, no new job.
  - Deterministic abstentions, one torrent each: a hint Go's scan rejects, and two reusable associations. The organic worker abstains each and leaves the row as it was; the sole worker carves the torrent out and fails the job at once with its reason and refusal. Counts: failed `deterministic` `hint` and `ambiguous` 1 each; no TMDB request, no write, no new job.
  - Carving out: a priority-10 job of those two torrents, one local attach and one TMDB finds. The sole worker persists the two, leaves the carved torrents' associations as they were, and publishes Go's retry job for the carved two in request order: its fingerprint and payload are `NewQueueJob`'s, pending, retries 0, `max_retries` 2, priority 0, due. That job then fails at once naming both (`hint: ...` then `ambiguous: ...`), and nothing is written. Counts: `processed` 1, `failed` 1, carved `hint` and `ambiguous` 1 each, failed `deterministic`/`hint` 1; two jobs in all.
  - Splitting what the loader refuses: a priority-10 job of four hashes (three distinct), one of them with 1,025 sources. The sole worker settles it processed with three inserted jobs, Go's retry job for each torrent at priority 0, writing nothing and asking TMDB nothing. Run alone, the two the loader admits are persisted, and the third fails with `torrent <hash> has 1025 source rows, above the 1024-row limit`. Counts: `processed` 3, `failed` 1, split `unsupported` 1, failed `deterministic`/`unsupported` 1; four jobs in all.
  - The split commits with its settle or not at all, on a two-torrent job whose found hint conflicts with the other's local attach. A trigger fails the `processed` settle after the inserts: the poll is a database error, the row is as it was, and no job was inserted. Without the trigger, with one replacement already pending, the split inserts the other and keeps that one (`Inserted`, `ExistingActiveFingerprint`). Each torrent is then processed exactly once, both attached, three jobs in all.
  - Transient: a transport error whose text carries `api_key=test-key`, and a key check answering 500. The organic worker abstains; the sole worker settles retry, retry, then failed at max retries, each with Go's backoff and the same redacted error, making the failing call again on every run. No sole failure is counted. In a two-torrent job, the transport error fails only its torrent: the other is persisted and Go's retry job carries the failed hash.
  - A 401, from a search or from the key check, still abstains under sole, and the row is untouched.
  - A 401 backlog under sole: three jobs a latched 401 abstains, then a job behind them, with a 100 ms cool-off. With a list of 3 and a 2 s check interval, the worker claims the three, then the job behind (settled `retry`), then idles. Over two more intervals, past the cool-off, it claims none of them again: 3 abstentions, the three rows pending, one full-list warning. With a list of 2 and a 300 ms interval, over 1.5 s it claims the first two once each and the third once per interval, at most 8 claims in all, each one an abstention; the job behind stays pending; one warning.
  - A panic in the handler, from a TMDB transport whose message names a URL with `api_key=k1`: the job takes Go's retry path with `job handler panicked: TMDB request http://tmdb.invalid/3/configuration?api_key=<key>&language=en fell over`, stored with `REDACTED` by the organic and the sole worker alike (the organic one stored `k1` until the panic text was redacted under every admission, below). Nothing is written.
  - Reused content with NaN floats: a priority-10 job of two torrents whose source-backed associations reuse `tmdb:42`, whose popularity and vote average are NaN. The organic worker and the sole worker each process it whole, attaching both torrents to `tmdb:42`, the NaN kept, and asking TMDB nothing. Counts: `processed` 1, no sole series; one job in all.
- **Regression**, on PostgreSQL 18.6 at Goose head 36, with rustc 1.99.1:
  - fmt and workspace clippy (`-D warnings`) are clean;
  - `cargo test --workspace --locked`: 2,109 passed, 0 failed, 108 ignored;
  - `worker_pg` 68, `persist_pg` 2, `writer_load_pg` 1 and `bitmagnet-queue`'s `queue_pg` 1 pass.
- **Mutations**, carving and splitting: 24, all killed:
  - carving never or always on, or off the sole admission;
  - carved torrents before the missing hashes, in load order rather than request order, also counted missing, left out of the failed set, unrequested, or a duplicate of an indexed one;
  - a carved hint without its column;
  - `all_carved` true when any failure is carved, or an all-carved job taking the retry path;
  - a carve reason mislabelled, carved torrents not counted, or an all-carved job counted `unsupported`;
  - never splitting, splitting a single torrent, splitting a refused payload, or keeping duplicate hashes;
  - a republished job keeping the job's priority;
  - the split's inserts outside the claim transaction, dropped, or without `ON CONFLICT DO NOTHING`; the job left unsettled; a split not counted.
- **Mutations**, the rest of sole: 27; 26 killed:
  - the sole claim keeps the payload predicate, or (since #50) a bound;
  - `FailNow` takes the retry path;
  - the worker ignores `sole`;
  - the sole worker checks only the key set;
  - a sole refusal abstains, or a sole plan error takes the abstain path;
  - a deterministic error takes the retry path, or a cancelled composition fails now;
  - a payload is counted `deterministic`, or a sole failure is not counted;
  - no redaction, redaction off sole too, or a value cut at `%`;
  - the payload check accepts upper-case hashes, 101 or 0 hashes, any mode, or any workflow;
  - the composition uses the default scope, the sole scope abstains as beside Go, or a 401 fails only its torrent;
  - a failed key check always latches;
  - the binary never turns on the key-check retry, accepts `--sole` alone, or drops it.

  One survived, and is equivalent: retrying the key check after a 401 makes
  no request, because the client's fail-fast gate already refuses every call
  after a 401. Only the warning log differs.

Known differences from Go:
- **Granularity.** Go processes the torrents that sole refuses, and the jobs that it splits, whole. Sole fails a refused torrent through one more job, and runs a job that it refuses whole as one job per torrent. Every other torrent is processed as Go would; a split one's is one job later.
- **Failing now.** Go has no "fail now": every handler error takes its retries. Sole fails at once what no retry would change.
- **Unsupported payloads.** Go may process a payload outside the organic admission (an upper-case hash, more than 100 hashes, a custom workflow or flags). Sole fails it. Go settles an empty `InfoHashes` as processed; sole fails it. The 7-day production census found no such payload.
- **Error texts.** The texts of the resolver failures that abstain beside Go are Rust's own, not Go's.

**Review round (2026-11-05).** The sole review found one medium and three
low issues, and three surviving mutants that were not equivalent. As the
lead decided:
- **A 401 backlog could spin the loop (medium).** With Go off, an abstention chained straight to the next claim, and past `max_excluded` the list evicted rows the next claim took again, so the claims cycled without end and never reached the rows behind. Under sole an exclusion now lasts for the process and a full list idles instead (see "A 401" above).
- **`--sole` took the organic default bound, 0 (low).** It then refused to start without an explicit `--organic-max-priority`. Since #50 it has no bound (see "The switch").
- **A panic's text was stored unredacted (low).** The queue built `job handler panicked: <message>` after the worker's redaction. The worker now catches the panic itself (see "Redaction").
- **A redo after a failed settle can carve twice (low).** As in Go. Fixed in Milestone 17.
- **Surviving mutants.** The TMDB configuration and the sole counters were wired inside `main()`: they are now `tmdb_config` and `sole_metrics`, and tested. The split counter's `reason` had no test with `conflict`: first a NaN split did it, end to end, and since the NaN fix (below) a unit test does. The fourth survivor, a disabled client that does not latch, is equivalent.

Gates:
- **Regression**, on PostgreSQL 18.6 at Goose head 36, with rustc 1.99.1:
  - fmt and workspace clippy (`-D warnings`) are clean;
  - `cargo test --workspace --locked`: 2,116 passed, 0 failed, 113 ignored;
  - `worker_pg` 73, `persist_pg` 2, `writer_load_pg` 1 and `queue_pg` 1 pass.
- The test with a list of 2 and three stuck jobs claimed 7 times in each of three runs, against its bound of 8; with the review's spinning loop, a 30 s interval saw more than 20 abstentions in 2 s.
- **Mutations:** 20, all killed (the listener's four are in Milestone 13):
  - under sole, an exclusion expires, or a full list evicts its oldest entry; the sole worker excludes as beside Go, or the worker beside Go as under sole;
  - an abstention the list could not record does not sleep, every abstention sleeps, or the list records one entry past its cap;
  - the full-list warning is never or always logged;
  - an empty poll does not sleep (killed by the liveness test), or a failed poll does not sleep. The second survived the first run: the unit test above was added for it;
  - `--sole` without a bound is accepted; the TMDB configuration drops the key-check retry or the base URL; the sole counters are always or never registered;
  - a panic is left to the queue, caught but not redacted, or stored with another text;
  - the split counter's `reason` is fixed at `unsupported`.

**NaN floats (2026-11-05, after the review round).** The loader hydrates
every reusable association's content from one row per key, in one
snapshot, so two torrents reusing a key could only conflict when that row
compared unequal to itself: a NaN `popularity` or `vote_average`
(PostgreSQL's `float8` stores `'NaN'`; decoded to `f32`, NaN differs from
NaN under `Content`'s derived equality). Go reuses the row whatever it
holds. Such a job was split under sole, and abstained as `conflict` beside
Go. The `ConflictingReusableContent` check now compares the two copies field
by field (`same_reusable_content`), as the derived equality does, except
that NaN equals NaN; `0.0` still equals `-0.0`. Nothing else that compares
`Content` changes. So such a job is processed whole, under every admission,
and no single snapshot produces a conflict any more; the check stays, as an
invariant.

Gates:
- **Unit** (`src/writer_load.rs`): two torrents' copies of one row agree as read, with NaN popularity, NaN vote average, both, and with `0.0` against `-0.0`; they conflict on NaN against a number, NaN against none, a number against none, two different numbers, a NaN copy with another field changed, and a different vote count.
- **Unit** (`src/worker.rs`): a split is counted `processed` and by its reason, `conflict` twice and `unsupported` once, which kills the fixed-label mutant without a conflicting snapshot.
- **Migration-backed** (`tests/worker_pg.rs`): the job reusing content with NaN floats, above, under the organic and the sole admission.

**The panic hook (2026-11-05, after the review round).** Catching a panic
in the handler redacts the stored error, but Rust's default panic hook
still printed the raw message to stderr, and from there to the log store.
The binary now installs `install_redacting_panic_hook` first, before the
runtime is built, under every admission: stderr is no parity surface. Its
report has the default hook's shape, `thread '<name>' panicked at
<file>:<line>:<column>:`, the message, then the backtrace when
`RUST_BACKTRACE` asks for one or, on the first panic, the note on how to
get one. The location, message and backtrace pass through
`redact_api_key`. It leaves out the default hook's OS thread id, and its
backtrace is the full one rather than the default short one. The hook is
installed by `runtime()`, which builds the runtime `main` runs on, so no
`main` can run without it. No other binary builds a TMDB client, so no
other installs the hook: outside this binary a `TmdbClient` is built only
in tests.

Gates, for the NaN fix and the hook:
- **Unit** (`src/panic_hook.rs`): the test runs itself as a child process, which installs the hook and panics with `...configuration?api_key=k1&language=en fell over`. The child's stderr has `' panicked at crates/bitmagnet-processor/src/panic_hook.rs:`, then the message with `api_key=REDACTED`, then the backtrace note; `k1` is on neither of its streams.
- **Unit** (the binary): likewise, a child process panics inside the runtime `runtime()` builds, and prints the key redacted and never `k1`.
- **Regression**, on PostgreSQL 18.6 at Goose head 36, with rustc 1.99.1:
  - fmt and workspace clippy (`-D warnings`) are clean;
  - `cargo test --workspace --locked`: 2,120 passed, 0 failed, 113 ignored;
  - `worker_pg` 73, `persist_pg` 2, `writer_load_pg` 1 and `queue_pg` 1 pass.
- **Mutations:** 15, all killed:
  - NaN unequal to NaN again, in the unit test and, separately, in `worker_pg`; floats compared bitwise, which parts `0.0` from `-0.0`; a float's presence ignored; the derived equality restored; no conflict check at all; the title, or the vote count, left uncompared;
  - the split counter's `reason` fixed at `unsupported`, now killed by the unit test;
  - the hook not installed, its report not redacted, without the location, or without the backtrace note;
  - `runtime()` not installing the hook. This one survived while `main` installed the hook itself, which no test runs; the hook moved into `runtime()`, and the binary's test above kills it.

**A panic's text beside Go (2026-11-05, sole review round 2).** Beside Go,
the organic admission (today's live canary) stored a handler panic's text
unredacted in `queue_jobs.error`, and a job failed at max retries logs that
error at error, so a key in it reached the log store. The worker now
redacts the panic text it builds under every admission (see "Redaction").
The panic test now expects `api_key=REDACTED` under both admissions
(`a_panic_is_stored_with_its_api_key_redacted`). Its gates ran with the
gather bound's (Milestone 13). Mutation: 1, killed: the panic text redacted
under sole only again, killed by that test.

## Milestone 15: a deletion is work

**The defect** ([#47](https://github.com/dashed/bitmagnet/issues/47)). Go's
`Process` returns before `persist` when it has classified no torrent. If the
classifier deletes every torrent of a job, the job ends `processed` and nothing is
deleted, blocked or audited. If the job's other torrents failed, the job fails and
the deletions are dropped with it. The worker did the same.

**The rule.** A plan has work if it classifies a torrent or deletes one
(`WriteSet::has_work`). Whether a deletion happens does not depend on the other
torrents of its job:

| the job's torrents | worker | Go |
|---|---|---|
| only deletions | blocks and deletes them, `processed` | `processed`, nothing done |
| deletions and failures | blocks and deletes, queues a job for the failures, `processed` | the job fails, nothing done |
| deletions and classified torrents, with or without failures | as Go | blocks, writes and deletes |
| only failures | as Go: the job fails, nothing is written | |
| none | nothing is written; sole mode refuses the payload | `processed` |

This is a deliberate difference from Go, whose behaviour is left alone. In
`job_parity` it is the one named exception, `undo_go_skips_lone_deletes`. When Go
has skipped a deletion, the test checks that Go changed nothing, runs Go again with
one more torrent that it classifies, and compares the worker with that result. All
the rest of such a job is still compared.

**What is deleted is what was classified.** The loader reads an `InputVersion` for
each torrent in the snapshot that it classifies from: the `xmin` of the torrent's
row, of its hint and of its `torrent_contents` rows. A plan has a version for
exactly the torrents that it writes or deletes, or the kernel refuses it
(`VersionMismatch`). Just before it blocks, the kernel reads the versions again:

- **Another version** (renamed, deleted and back, a new hint, another worker's
  classification): the torrent is neither blocked nor deleted. A new job classifies
  what is there by then (Milestone 16). The job's other torrents are not affected.
- **No torrent:** it is gone as wanted, and the job settles. Its hash is not blocked by this
  job, since something else has removed the torrent. Go gives back the whole batch if a
  target disappears before the write.
- **New seeders or sources** do not count. The classifier does not read them.

The comparison assumes that a transaction ID does not repeat while the job runs.
`xmin` identifies the transaction that wrote the row. A deletion and a later
import in separate transactions therefore yield a different version even if
every column and timestamp is the same. Vacuum preserves the value. The
assumption excludes transaction ID wraparound and loss of commits, for example
during failover or restore.

The Rust classifier supplies a version for each torrent it wants to delete.
`hold_unchanged` in `bitmagnet-blocking` locks the rows and reads their versions
again. The crate `bitmagnet-unchanged` decides which hashes may proceed. If it
asks for another round, the transaction rolls back the savepoint and takes
fresh locks on the smaller set. The proofs in `bitmagnet-proofs/Unchanged`
assume accurate reports of the locks and versions. PostgreSQL tests exercise
the statements and check the committed rows.

For a deletion the transaction locks the torrent's associations, its hint and
the torrent itself in that order. A save compares the hint without locking it.
The transaction takes each group of locks in a separate
statement of its own. A `DELETE` sees nothing that was committed after it started, and a
writer of an association or a hint leaves the torrent's row as it was. So a comparison in
one statement would miss a classification that it had just waited for. The torrent is
locked last because the workers and the importer also come to it last, by a foreign key.

Just before the deletion it locks the torrent's rows in `torrents_torrent_sources`, which go with
it. A crawler updates those without a lock on the torrent, and Go's updates those of many torrents
in the order in which they arrived. A deletion that waited for one of them could be a deadlock's
victim, or make the crawler one. So it doesn't wait: if someone is writing a source of a torrent
right now, the torrent counts as changed.

To lock a row, PostgreSQL asks for `UPDATE` on at least one column of its table. So the
worker's role needs that on `torrents`, `torrent_hints` and `torrents_torrent_sources`.
`GRANT UPDATE (updated_at)` is enough. Without it on one of the last two, every job that deletes
fails with `permission denied`.
Without it on `torrents`, every job does (Milestone 16). All its rights are listed under
[Rights in the database](#rights-in-the-database).

Go's manager, and the worker before this, deleted and blocked whatever had the hash by
then. `delete_and_block`, which takes no version, still does. So its parameter says who decided (`Doomed`),
and a classifier is not among them. `torrent.delete`
and the crawler's ban of a torrent's metadata use it, and mean the hash itself.

**A failed deletion** fails the attempt, whatever step fails. The job is retried,
and after its last retry it is `failed` with the error.

**Limits.**

- Whoever writes a torrent after it is locked comes too late. Its transaction fails on the
  foreign key.
- Two transactions that write several of the same torrents in different orders can still
  deadlock, as before. PostgreSQL ends one of them, and that job is tried again.
- As in Go, a torrent that comes back once its hash is in the filter stays blocked. The
  filter can't be told to forget a hash.
- The GraphQL mutation `torrent.reprocess` has no authority to block. It still
  ignores deletions when it classifies nothing, as Go does, and refuses them
  otherwise.

**Jobs that already ended this way** cannot be identified. A `processed` row stores
its payload and no list of what the classifier decided, and these rows are removed
after their retention. A torrent that exists, has no `torrent_contents` row and was
named by a `processed` job is a candidate, but one with an older association is not
found that way, and a later change of the torrent looks the same.

## Milestone 16: an answer counts only for what was read

**The defect** ([#48](https://github.com/dashed/bitmagnet/issues/48)). A worker reads a
torrent, asks TMDB, and writes the answer. Nothing holds the torrent meanwhile, and a claim
holds only the job. If an import changes the torrent in between and another worker runs its
new job first, two things can go wrong:

- The older answer adds a second row beside the newer one.
- The older answer is written last and removes the newer row, so the only row is wrong.

Earlier Go and Rust workers could do both.

**The rule.** A classification is saved only if the torrent is still the version that was
classified. That is the rule for deletions (Milestone 15), and the same code compares both.
A job writes in the transaction that `bitmagnet-blocking`'s `UnchangedTorrents` opens. It
begins with the version of every torrent to save or delete, names the ones that may be
saved, and does the deletions itself. Its commit returns the torrents that were left out.

The torrents that changed are **put back**. A new job classifies them again, and the
others are saved as usual:

- The new job has the old one's payload, with only these torrents in it, and its priority. So
  a rematch stays a rematch.
- It is inserted in the transaction that settles the old one, as the jobs of a split are. If that
  fails, the old job runs again as a whole.
- It is due after 5 seconds (`Child::pause`), so that whoever is writing the torrent is done.
  Without the pause, the worker would claim it again at once and ask TMDB time and again.
- That is no failure. It uses up no retry, and the new job starts with all of its own.
- If an identical job is already waiting, that one does the work. If a worker already has it, that
  worker may have read the torrents before they changed. Then the new job is queued as a copy with
  another fingerprint (`ensure_jobs_after_commit` in `bitmagnet-queue`). Now and then such a copy
  waits as well, and the torrents are classified once more than they need to be.

A conflicting lock alone can put a torrent back, even if its holder later rolls back.
The Rust worker can still save the others. To finish, a retry needs stable inputs, available
locks and enough time to run successfully before expiry.

**Later changes.** An import that changes a hint asks for a job in the same transaction.
Both the importer and the crawler do so when adding a torrent. That job can read changes made
after the worker's comparison. See the [writer inventory](../../../docs/dev/rust-rewrite/torrent-writers.md)
for changes without a job, including scrapes and file maintenance.

**Locks.** To save a torrent, the worker locks its row `FOR NO KEY UPDATE` and its
associations `FOR UPDATE`. A crawler that adds a source, or an importer that adds the first
hint, does not wait for that. Such a hint was written after the comparison, and its own job reads
it. To delete a torrent, the worker takes `FOR UPDATE` on all of them and on its sources, as in
Milestone 15.

A job never waits for these locks (`SKIP LOCKED`). A torrent that someone is writing counts
as changed. One that has changed is not locked, so nobody waits for the worker because of it.

**Grants.** Every job that saves something needs `UPDATE` on at least one column of
`torrents`, as PostgreSQL asks for that to lock a row. `GRANT UPDATE (updated_at)` is enough.
Before, only a job that deletes needed it. `torrent_hints` and `torrents_torrent_sources` need it
only for deletions.
Without it, jobs fail with `permission denied`, so the grant has to come before the worker.

Whoever queues a job with `ensure_process_torrent_jobs` (migration 38) needs `INSERT` on
`queue_jobs`, `SELECT` on its `fingerprint`, `run_after` and `status`, and `UPDATE` on one of
its columns. The worker has these rights already, as it claims and settles jobs.

The role for the GraphQL mutation `torrent.reprocess` needs both. The API checks its rights when it
starts, and `bitmagnet-graphql`'s CONTRACT.md has the exact list.

**`torrent.reprocess`** has no job of its own. It saves what is unchanged, and
`persist_writer_plan` queues a job for the rest before it reports success. If that job can't be
queued, the caller gets an error, though the others are saved.

**What to watch.** `bitmagnet_process_torrent_worker_put_back_torrents_total` counts the
torrents that were put back, and each such job logs one line with their number and its id. The
label `reason` is `changed` for a torrent that somebody wrote or was writing, and `scraped` for
one that was to be deleted while somebody was writing one of its sources. Each of the two should
rise now and then. A torrent that is put back again and again adds up to 12 a minute, because it
is left alone for 5 seconds each time. So a steady rise means that something writes the same
torrents all the time.

**Limits.**

- A job that fails for good puts nothing back, as before. If one of its torrents changed, the job
  that came with the change classifies it. But if somebody asked for a rematch, that request ends with
  its job, which stays visible as `failed`.
- An older Go processor that skips the comparison can still leave two rows or the older answer.
  The current Go processor compares every target before saving a batch. If any target is busy,
  gone or changed, Go rolls back the batch. After a clean rollback the queue keeps the same job
  with its original priority and retry count and sets `run_after` five seconds ahead. Synchronous
  calls from Go's CLI and GraphQL return the error to the caller.
- A change of the torrent's files alone does not count, unless its row is written as well.
  The crawler writes both.
- A torrent that failed and also changed can be classified twice, by its retry job and by the job
  that came with the change.
- If the worker is stopped between the write and the settle, the whole job runs again. It
  writes the same, or puts back what has changed since.

### Mixing writers and rolling back

A claim protects a job. Another job or a synchronous reprocess can classify the same torrent.
Only overlap writers that compare the inputs under lock, including the workers and direct
reprocess calls. A reader that can also start a classification counts as a writer here.
Keep an older writer that skips the comparison stopped, even as a fallback.

Before changing writers, stop new claims and direct calls on the outgoing version and let
in-flight writes and settlements finish. If a reply was lost, check the committed associations
and outstanding jobs. Go can leave the original job waiting. Rust can leave a completed parent
and a delayed child. A committed write alone does not establish how the job ended.

To roll back, use a previously checked writer that understands the current schema and both
kinds of waiting work. If none is available, leave classification paused and preserve the queue.
Check that a due job can run, that the current hint wins after the queue drains and that no
changed target was lost. This requires stable inputs, available locks, successful commits
and another poll before expiry. Restarting a writer cannot undo a committed classification.

### Looking for earlier conflicts

The one-row rule applies to a successful single-result classification. The database identifies
an association by torrent, type, source and content ID. Distinct associations can be intentional.
Count candidates on a separate read-only copy. This example examines only hashes starting
with byte 00. A timeout leaves the result unknown.

```sql
BEGIN READ ONLY;
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

SELECT count(*) AS torrents_with_several_rows,
       count(*) FILTER (WHERE movie AND tv) AS movie_and_tv,
       count(*) FILTER (WHERE sourced > 1) AS several_sourced_rows,
       count(*) FILTER (WHERE unsourced_types > 1) AS several_unsourced_types
FROM (
    SELECT info_hash,
           bool_or(content_type = 'movie') AS movie,
           bool_or(content_type = 'tv_show') AS tv,
           count(content_source) AS sourced,
           count(DISTINCT content_type) FILTER (WHERE content_source IS NULL) AS unsourced_types
    FROM public.torrent_contents
    WHERE info_hash >= decode('00', 'hex') AND info_hash < decode('01', 'hex')
    GROUP BY info_hash
    HAVING count(*) > 1
) AS candidates;
ROLLBACK;
```

The last three counts can overlap. They describe stored rows. The hint, file list and rematch
mode also matter to `content_ambiguity` in `src/load.rs`. Even a single row can be stale.
Neither the counts nor the latest timestamp identify a winner.

Any repair needs separate review. Establish which associations are intentional, save the
original rows and inputs and rehearse a narrow reclassification on a copy. Compare identities,
sources, content and outstanding jobs before and after, including a retry and rollback.
Leave uncertain cases alone. A uniqueness constraint on the hash or a bulk deletion would
discard information.

## Milestone 17: new jobs come with the settle

A job can leave new jobs behind: one for the torrents that failed or are missing, one for
those that changed (Milestone 16), and in sole mode those of a split. All of them are now
inserted in the transaction that settles the old job. If that fails, there is no new job, and
the old one runs again as a whole.

Earlier Go and Rust workers queued the failed torrents before saving the rest. If the
write or the settle then failed, the old job ran again beside it. A torrent could so end in two
failed jobs. In sole mode the torrents that the worker refuses were in that job too. Now they are
split off before anything else happens, so the others don't wait for them and nobody asks TMDB
about them.

What differs from Go:

- Go inserts the job for the failed subset in the transaction that saves the other torrents.
  A rollback leaves neither the edits nor that job. Once the write commits, the new job can run
  even if settling the parent fails. Rust inserts the job when it settles the parent.
- New jobs of a split have the priority of the old one. The job for failed torrents
  still has priority 0, as in Go.
- In sole mode, a torrent with a value that PostgreSQL refuses fails alone (see below). In Go, its
  whole job is tried again and then fails.
- A new job names each torrent once (`JobTorrents` in `bitmagnet-queue`). Go's job for the torrents
  that it did not find repeats those that the old one did. The queue would take that for another job
  than the same one without repeats, and run both.

**A value that PostgreSQL refuses.** All torrents of a job are written in one transaction, so one
bad value undoes the others too, and PostgreSQL doesn't say whose it was. A retry meets it again.
So a sole worker then does what it does with a job that the loader refuses: it splits
it into one job for each torrent. The others are saved, and the one to blame fails at once with
PostgreSQL's reason. This is for errors that are about the data:

- SQLSTATE class 22 (a value that the type can't hold) and 54 (one that an index can't hold)
- 23502 (a missing value) and 23514 (a failed check)
- what the worker itself refuses before it writes

Everything else is tried again as a whole, such as a lost connection or a full disk. So are
23503 and 23505, a missing reference and a duplicate key, because someone who writes at the same time
can cause them.

A job has at most 100 torrents (`check_organic_payload`), so a split makes at most 100 jobs. They ask
TMDB again for torrents that it had answered.

`ConsumeOutcome::Processed` now means that no torrent is left. A job that leaves others behind is
`AdmittedConsumeOutcome::Split` with their number. In the metrics both are `processed`.

`sole_split_jobs_total` has the reasons `hint`, `ambiguous`, `conflict` and `unsupported`.
`sole_carved_torrents_total` is gone.

**How it is checked.**

- `sole_settlement.spock` has the rule that no torrent is in two failed jobs, also after a
  failed settle (`fails_once`). The old worker breaks it (`bug_carves_into_the_retry_job`).
- `torrents_that_a_sole_worker_cannot_reproduce_fail_once_and_alone` in `worker_pg.rs` runs such a
  job with and without a settle that fails first. Its recorded runs fit the model, and not the old
  worker's.
- In `delete_jobs.spock` the real worker has torrents that fail beside torrents to delete, while
  commits and settles fail. It must not fit a model in which the new job comes first.
- In `stale_results.spock` a worker is stopped after it has saved one torrent, while the other has
  failed. The old job still names both. The real workers take these steps
  (`a_worker_that_is_stopped_beside_a_failure`), and must not fit a model that forgets what failed.
- `job_parity` runs both new jobs to their end and compares the rows with Go's. One job in ten names a
  torrent twice.

- `a_sole_worker_splits_a_job_that_postgresql_refuses_to_save` has an index without room for one
  torrent's value. In `sole_settlement.spock` no good torrent may fail for such a neighbour, and the
  worker without the split breaks that (`bug_a_refused_write_fails_the_job`).

**Known limit.** If the database fails every write of a job, at its last run too, the job fails
with all its torrents (`known_limit_a_failing_database_fails_the_job`). That is about no torrent, and a
job for each would fail as well.

## Milestone 18: a hash is blocked with the deletion

**The defects** ([#34](https://github.com/dashed/bitmagnet/issues/34)). The worker deleted a
torrent at once, but its hash waited in memory for a flush, for up to five minutes.

- If the worker was killed in between, the hash was lost. The crawler could save the torrent again.
- The crawler, a process of its own, heard of the hash only after the flush.
- If the settle failed after the deletion, the job ran again, missed the torrent, and failed.

**The rule.** The transaction that deletes a torrent also writes its hash into the filter. Both
happen or neither. `block` in `bitmagnet-blocking` owns the filter update.

1. It takes the advisory lock that Go's manager takes, after deleting the torrents.
   Taking the locks in the other order could make the two wait for each other.
2. In a later statement it reads the parts of the large object that the hashes touch. A statement that
   waits for the lock and reads as well would read the filter as it was before the wait.
3. It writes them.

A filter is 25 MB, and a hash touches about six of its pages of 2 kB. The result is byte for byte what
Go's `Add` makes of the whole filter, for the same random numbers. A first filter is created whole.

**What went away:** the buffer, its limits, the timed flush and the one at the end, `flush_timeout`,
the liveness phase `flushing`, and the exit code for a failed last flush.

**A torrent that is gone.** A job that does not find a torrent asks the filter about it. If the hash is
blocked, an earlier run or another job has deleted the torrent, and there is nothing left to do. The
others are missing, and fail as before. `bitmagnet_process_torrent_worker_already_blocked_torrents_total`
counts the first kind, and each such job logs one line. A filter can say yes for a hash that nobody has
blocked, though rarely. Such a torrent was not there either, so nothing is lost. It can also have
forgotten a hash. Then the job fails, as it did before.

**Limits on waiting.** These hold for this transaction only, and a limit of the session's goes first:

| Setting | Limit |
| --- | --- |
| `lock_timeout` | 5 s, from the deletion on. Until then nothing waits for a lock |
| `statement_timeout` | 10 s, once the filter is due |
| `idle_in_transaction_session_timeout` | 10 s, once the filter is due. It frees the filter if the worker hangs |

**A lock that was not free in time** is nobody's failure. The job is left as it was, and uses up no run:
the abstention `filter`. Unlike a rejected TMDB key, it passes. The worker tries the job again after the
cool-off, also as the sole worker, as often as it takes. Each time it asks TMDB again.

**Any other error** of the deletion or the filter fails the attempt, with all of its torrents, and is
retried like any other. The job's error and one log line name the cause, and `jobs_total` counts it with
the reason `deletion`. A filter that is damaged, has no object or has the wrong length is such an error.
Nothing is deleted then, and the worker never replaces a filter that it can't read.

**Which step failed** is in `bitmagnet_process_torrent_worker_blocking_failures_total{op,sqlstate_class}`,
once for each attempt. All its series are there from the start.

| `op` | What failed |
| --- | --- |
| `transaction` | To begin or commit it. After a commit that failed without an answer the torrents may be gone all the same. The next attempt then finds them blocked |
| `delete_torrents` | To lock the torrents or to delete them, with the audit trigger. For the locks a role needs `UPDATE` on a column of `torrents`, `torrent_hints`, `torrent_contents` and `torrents_torrent_sources` |
| `bloom_filter` | To lock, read or write the filter, also when a job only asks about a missing torrent |

`sqlstate_class` is `42501` for a missing right, `42` for the rest of that class, `08`, `40`, `53` or `57`,
`none` without an answer from PostgreSQL, and `other`. **A lock that was not free in time is counted too, as
`55P03`:** nothing was deleted, but the job is put back and has not failed. So an alert can leave it out, or
wait longer for it. The `op` of a flush that ran out of time, which was `other`, is gone with the flush.

**Limits.**

- The filter forgets. It has a fixed size, and each new hash lowers a few cells of others. Go's has the
  same parameters, and both have to agree on them.
- The Rust crawler checks the filter again after writing the torrents. A direct Rust deletion
  also checks for a concurrent save under the lock. Go and other writers can still restore a blocked
  row. See `blocked_while_saving.spock`.
- Go's ordinary manager can still lose buffered work on a stop. A classified deletion goes
  through `WithClassifiedDeletion` and commits the mark and deletion with the saved batch.

**How it is checked.**

- `blocked_hashes.spock` compares this with other places for the hash, and `deletion_locks.spock` has the
  order of the locks. `shared_filter.spock` drives real processes of ours beside Go's manager, with kills.
- `delete_jobs.spock`, `lost_replies.spock` and `stale_results.spock` drive the real worker. In each it
  must not fit a model that misses what it has deleted.
- `WorkerLoop.tla` has a filter that someone else has locked. The real loop is compared with it.
- `a_failed_deletion_names_its_cause` in `worker_pg.rs` takes away each right that only a deletion needs,
  one at a time, and `queue_worker_drive.rs` looks for the counter in the program's `/metrics`.
- `filter_pg.rs` has the first filter, a damaged one, many writers at once and a lock that stays taken.
  `partial.rs` in `bitmagnet-bloom` compares the parts with the whole filter.

## Milestone 19: one plan decides how a job ends

`bitmagnet-job-plan` decides how a `process_torrent` job ends and which jobs do the rest. The worker tells it
what it saw, and does what the plan says:

| The worker                                                                 | tells the plan                                        |
| -------------------------------------------------------------------------- | ----------------------------------------------------- |
| has committed what it wrote                                                | what became of each torrent (`Job::after_write`)      |
| has written nothing, because something failed that a retry may get past    | `Stop::Transient`                                     |
| has had an error for an answer to its commit, so it may be written or not  | `Stop::Unknown`                                       |
| has written nothing, because something else has to end first               | `Stop::NotNow`                                        |
| has written nothing, because it can't do the job, or not for some torrents | `Stop::Refused`, with those torrents if it knows them |

`UnchangedTorrents::commit` names each torrent that it was given: saved, deleted, changed or gone. A torrent that it
left out was gone before, and nothing said so. Now the worker tells the plan only what the transaction said. If there
are two answers about one torrent, that is an error, and the job runs again.

A job settles as `processed` only with a plan, and only the crate can make one. For jobs of any size it is proven
that each torrent of the job is done or in exactly one job that follows, and that splitting ends
([`bitmagnet-proofs`](../../../bitmagnet-proofs/README.md#what-becomes-of-a-job)).

**What is new for the outside:** a torrent about which nothing is known counts as failed and runs again. Before, the
worker asked only which torrents had failed or changed, and any other one counted as done.

**What is not proven:** that what the worker tells is true. `worker_pg` and the specifications above check that, with a
real database.
