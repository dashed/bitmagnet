# The JSON API of the Rust port

The Rust port has no GraphQL in the end (#35, #36, #44). It answers the React app with JSON over
HTTP, with one endpoint for each thing the app does. Go keeps `/graphql` until Go is retired, and
stays the reference for what an answer contains.

`bitmagnet-api` has a [Dockerfile](../../../bitmagnet-rs/docker/Dockerfile.api) and an
[OpenAPI description](../../../bitmagnet-rs/crates/bitmagnet-api/openapi.json) that includes the
[upload stream](#importing-a-file). React
[chooses a backend for each operation](../../../webui-react/src/api/choose.ts). The tables below
describe the GraphQL callers at `62570c98`.

## What the React app reads

The 12 queries are in `webui-react/src/graphql/operations/`. The Rust files are in
`bitmagnet-rs/crates/bitmagnet-graphql/src/`.

| Query                  | Used by                                          | What answers it in Rust today                                                                                                            | Planned endpoint                                             |
| ---------------------- | ------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| `TorrentContentSearch` | search page; dashboard, for the count of torrents | `schema/search_resolvers.rs`, then `bitmagnet-search-serve` (path index, and rows from PostgreSQL) or `bitmagnet-search-query` (PostgreSQL) | `POST /api/torrents/search`, this lane                       |
| `TorrentDetail`        | torrent page, for one info hash                  | the same search, by info hash, always from PostgreSQL. Four fields of `content` stay empty, see below. The JSON API: `catalog/detail.rs` | `POST /api/torrents/detail`                                  |
| `TorrentFiles`         | torrent page, for one info hash                  | `catalog/stored_files.rs` in `bitmagnet-service`, for both APIs                                                                          | `POST /api/torrents/files`                                   |
| `TorrentSuggestTags`   | tag editor                                       | `catalog.rs` in `bitmagnet-service`, for both APIs, at most 10                                                                           | `POST /api/torrents/tags/suggest`                            |
| `TorrentMetrics` | dashboard | `catalog/metrics.rs` in `bitmagnet-service`, for both APIs | `POST /api/torrents/metrics` |
| `QueueMetrics` | dashboard, queue page | the same | `POST /api/queue/metrics` |
| `QueueJobs` | dashboard, queue page | `catalog/queue_jobs.rs` in `bitmagnet-service`, for both APIs | `POST /api/queue/jobs` |
| `FileSearch`           | search page, "files" mode                        | `schema/search_resolvers.rs`: the path index, or the `filesearch` service                                                                | `POST /api/files/search`                                     |
| `PathTypeahead`        | search page, "paths" mode                        | `schema/search_resolvers.rs`: suggest, the path index, or the `filesearch` service, in this order                                        | `GET /api/paths`                                             |
| `CollapsePaths`        | search page, "paths" mode                        | `schema/search_resolvers.rs`: the path index only                                                                                        | `POST /api/paths/collapse`                                   |
| `HealthCheck` | dashboard, health page | `health.rs` in `bitmagnet-service` combines PostgreSQL, this process and GraphQL peers. The JSON API can also ask JSON peers. | `GET /api/health` |
| `Version`              | every page                                       | `schema/roots.rs`                                                                                                                        | `GET /api/version`                                           |

Not in the answer of the Rust GraphQL server to `TorrentDetail`, but in that of the JSON API: `releaseDate`, `attributes`, `collections` and
`externalLinks` of `content` (`map_content`). Go fills them. The search page does not ask for them.

## What the React app changes

The app has 7 mutations, in the same folder. [Each has an endpoint now](#how-the-api-changes-something).
This table was read from the code at `efd879b3`. The Rust server has all of them behind settings that are off by default.

| Mutation                             | Used by                    | What Go does, and Rust's GraphQL server too                                                                                                                                   | Planned endpoint, and what it does differently                                                                                           |
| ------------------------------------ | -------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `TorrentPutTags`                     | search page, torrent page  | adds each tag to each torrent. If one of the torrents is gone, PostgreSQL refuses all of it                                                                                   | `POST /api/torrents/tags`. If a torrent is gone, nothing changes, and the answer names it                                                 |
| `TorrentSetTags`                     | the same                   | replaces the tags of each torrent, in one transaction                                                                                                                         | the same endpoint                                                                                                                        |
| `TorrentDeleteTags`                  | the same                   | takes tags away. Without torrents, it takes them away from all torrents, which the app never asks for                                                                          | the same endpoint. It always needs the torrents                                                                                          |
| `TorrentReprocess`                   | the same                   | Go classifies the torrents in the request, beside the worker. Rust does too, but only without other services and without its own content, and refuses the rest                  | `POST /api/torrents/reprocess`. It only queues a job for each torrent, which is due now, also if that job waited for its next try         |
| `TorrentDelete`                      | the same                   | deletes the torrents, and blocks their hashes                                                                                                                                 | `POST /api/torrents/delete`. It says which torrent the user saw, and leaves one alone that was imported since                            |
| `QueuePurgeJobs`                     | queue page                 | deletes the jobs of some queues and statuses in one statement. Without either, it is a `TRUNCATE`. Both wait for the jobs that a worker has                                    | `POST /api/queue/purge`. Each request deletes a limited number, leaves alone what a worker has, and says how many are left               |
| `QueueEnqueueReprocessTorrentsBatch` | queue page                 | queues one job that goes through many torrents. With `purge`, it empties the queue first. Each request adds another job                                                       | `POST /api/queue/reprocess`. It has no `purge`: the app purges first. A request that is sent again does not add a second job             |

A request names from 1 to 100 torrents, as many as a page of the app can have. Over GraphQL, Rust takes
10,000 for tags and deletions, and any number for a reprocess. Go takes any number for all of them.

## Who else calls `/graphql` in this repository

| Caller                                                                         | What it sends                                                                 | What that means for the removal                                       |
| ------------------------------------------------------------------------------ | ----------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| the Angular app (`webui/src/environments`)                                     | the 8 queries of `graphql/queries` and the 7 mutations of `graphql/mutations` | it stays on Go, and goes with it                                      |
| Go's health check (`internal/gql/resolvers/health_peer.go`)                    | health and workers, to the addresses in `peer_graphql_urls`                   | a Rust process in that list needs `/graphql`, or Go needs another way |
| Rust's health check (`bitmagnet-service/src/health.rs`)                        | the same                                                                      | The Rust JSON API can ask for [local JSON snapshots](#what-a-server-says-about-its-health). The Rust GraphQL server still asks over GraphQL. |
| Go's shadow gate (`internal/search/graphqlshadow`), off by default             | a copy of the torrent searches that it answered, to a Rust server             | goes with the Rust GraphQL server, with its alert rules               |
| the memory benchmark (`bench/graphql-rss`)                                     | searches, to the Rust GraphQL image                                           | goes with the image, or moves to the JSON API                         |
| Go tests (`internal/gql`)                                                      | requests to the handler                                                       | stay with Go                                                          |

The Go server also shows a playground on `GET /graphql`. A comment in
`internal/gql/schema_sdl_parity_test.go` names a consumer of the schema that is not in this
repository, and the user documentation lists `/graphql` as an endpoint. So a caller that this table
does not know is possible.

## How the API works

`bitmagnet-service` knows what an answer contains, and neither HTTP nor GraphQL. It has one operation,
"search torrents", which owns the time limit, the choice between the backends, and the report of what
is missing. `bitmagnet-api` and `bitmagnet-graphql` only translate for it.

Every endpoint goes through the origin check and measurement in `endpoint.rs`. For an ordinary JSON
request, one function reads the body, calls the service within the time limit and answers. The upload
at `/import` reads a stream and has a limit per line and per wait for input.

A request that makes no sense is refused with status 400 and the name of the field: an unknown field
or value, a text that is empty or too long, more than 100 values in a list, a page after 10,000, a
size range that ends before it starts. Each error has the same form:

```json
{
  "error": {
    "code": "invalid_request",
    "message": "101 is not from 1 to 100",
    "temporary": false,
    "field": "limit"
  }
}
```

`temporary` says whether the same request can work a little later. What PostgreSQL said is only in the
log.

If a request fails because no database connection became available in time, the API returns
503 `unavailable` with `temporary: true` and a `Retry-After` header. The client can retry the same
request. A statement that takes too long still gives 504 `timed_out`. A lost reply to a commit
still gives 504 `outcome_unknown` because the change may already have taken effect.

`openapi.json` in the crate describes all of it. It is made from the Rust types, and a test fails if
it is not up to date, or if a list, text or number of a request has no bound. Run `describe` on
its own to print the description even when the server settings are invalid.

```sh
cargo run -p bitmagnet-api -- describe > crates/bitmagnet-api/openapi.json
```

Run `bitmagnet-api --version` or `bitmagnet-api -v` on its own to print the version without
starting a server or checking its settings. Like `GET /api/version`, it reports
`BITMAGNET_VERSION` when set to a UTF-8 string, including an empty one, and otherwise the
crate's version. This command cannot tell you whether a server is ready.

The server starts only if its database has the schema that `BITMAGNET_API_EXPECTED_GOOSE_VERSION`
names, as the number of the newest migration, and it answers nothing before that. So `/api/version`
says that a server is ready, and it asks no database for that. It never migrates one.

`GET /livez` on this same listener asks only whether the process can answer. Like Go it returns
HTTP 200 and `{"status":"up"}`, even when `GET /api/health` reports a failed dependency. The request
makes no database or peer check. Go sends `application/json; charset=utf-8` and `Cache-Control: no-cache`.
The Rust API uses its usual `application/json` and `Cache-Control: no-store`. This path is at the root,
outside `/api/`. A proxy that forwards only `/api/` leaves it out. Go still serves `/status`.

With `BITMAGNET_METRICS_ADDR`, `/metrics` there has `bitmagnet_api_request_duration_seconds`: how many
requests each path had, how long they took, and the status of their answers. `gone` stands for a
client that did not wait for its answer.

The login of the web app is a cookie, which a browser adds to a request from any page. So the function that
all requests go through also looks who asks:

- The JSON endpoints under `/api/` need `Content-Type: application/json` for their bodies. No form can send that.
- If there is an `Origin`, it has to name the host that the request is for. Otherwise the error is
  `foreign_page`, for every endpoint and before anything of the request is read. A browser sends `Origin`
  with every POST. A program sends none, and is let through.

This needs a proxy that leaves `Host` as it was. A server that people reach without a login has no
protection from it: a page can give its own name the address of the server, and then the two agree.

## Serving the React app during the move from Go

By default the API serves no web app. To serve React at `/app` on its existing listener, set
`BITMAGNET_API_REACT_DIR` to a trusted, read-only copy of `webui-react/dist` from `pnpm build`.
The ordinary API image does not include that directory. The server reads it once during startup.
Changing the files or the selection takes a restart.

To package the files in a separate local image, run Docker Buildx Bake from the root of a clean
checkout. The [recipe](../../../bitmagnet-rs/docker/api-react.hcl) uses the existing API image
build and the `webui-react-builder` stage of `ci.Dockerfile` from the same commit.

```sh
REVISION="$(git rev-parse HEAD)" \
SOURCE_TREE="$(git rev-parse HEAD:bitmagnet-rs)" \
REACT_TREE="$(git rev-parse HEAD:webui-react)" \
docker buildx bake -f bitmagnet-rs/docker/api-react.hcl --load api-react
```

The resulting `bitmagnet-api:react-local` includes the built files under
`/usr/share/bitmagnet/react`. Serving them still requires
`BITMAGNET_API_REACT_DIR=/usr/share/bitmagnet/react`. The image leaves the operation list unset.

Use the whole build, including lazy chunks. The snapshot takes up to 256 regular, nonempty files
and 16 MiB in total before compression. It expects `index.html` and a flat `assets` directory of
JavaScript and CSS. An unreadable or unsupported build prevents startup. Check that the files
belong to the same build before attaching them.

Keep Go under the same host for `/`, `/webui` and `/graphql`. The built page asks Go by default.
With `WEBUI_JSON_OPERATIONS` it selects individual operations as described in the
[React app guide](../../../webui-react/README.md#which-api-the-app-uses). The list alone never
mounts the app. A name the browser does not know selects nothing and gives a console warning.

### Checking a return to Go

Go needs to serve `/graphql` and [a React build](../../../webui-react/embed.go) at `/app/`
with the `webuireact` build tag. Keep old assets available while open tabs reload. A page
served by Go can still select JSON. For a full return to GraphQL, Go's effective `webui.json_operations`
must be empty. An explicit empty `WEBUI_JSON_OPERATIONS` wins over
[a list in a file](01-go-inventory.md#19-config-internalconfig). Removing the variable alone
can expose that list again.

1. End any [browser trial](../../../webui-react/README.md#which-api-the-app-uses) and reload each tab.
   A new tab shares the browser override. Check that the `bitmagnet-api` meta tag says exactly `graphql`.
2. On a test instance, open a [torrent with several files](../../../webui-react/src/test/requests.test.tsx).
   Check that the page shows the files and that `TorrentDetail` and `TorrentFiles` both went to
   `POST /graphql`. The `Version` query can already use Go during a mixed trial.
3. Use reads only. If a batch reply was lost, check its outcome before requesting more work.
   Another click creates a new request. Neither Go's GraphQL mutation nor its `reprocess` command
   reuses the JSON request's `requestId`.

Once Go serves the app again, remove `BITMAGNET_API_REACT_DIR` and restart the API to withdraw
its copy.

For a React build that can ask every operation over JSON, the Rust server can set
`BITMAGNET_API_REACT_JSON=true` or take `--react-json`. This requires the trusted directory
above and an empty or absent `WEBUI_JSON_OPERATIONS`. It selects `json` in the page for
all reads and changes, including health. It grants no permissions and starts no other services.
Check the available health reports and roles before choosing it. A browser's own trial
still takes precedence. The word `json` in the operation list remains an ordinary name.

To return to the previous selection, clear the flag, restore the former list, and restart
with Go's GraphQL available under the same host. Clear any browser trial and reload the page.
The choice of `/` and the Angular app remain with Go.

## Importing a file

See [Import torrents with Rust](../../../bitmagnet-rs/import.md) for a sample file, commands and recovery steps.

`POST /import` takes one JSON object per line, as does `bitmagnet-import save`. Existing senders can
keep their content type. A line has at most 64 KiB. An upload can be much larger than the 256 KiB
allowed for a single JSON request. `BITMAGNET_API_TIME_LIMIT` limits the wait for more input. A pause of
half a second saves a group even when it has fewer than 100 lines.

Only a server configured with a separate `BITMAGNET_API_IMPORT_POSTGRES_DSN` accepts imports.
Otherwise it answers 403 `read_only`, even with the web app's changes enabled. The origin check runs
first. An invalid header gives 400. Each server takes one upload at a time and answers 503 `busy` until
both the writer and its answer are done. The API does not provide a login. Keep access restricted.

`X-Import-Id` names the import. Its default is the number of seconds since 1970.
`X-Import-From-Line` is a positive line number, by default 1. Send each header at most once.
`BITMAGNET_API_IMPORT_NAMES` limits the number of refusals named. `BITMAGNET_API_IMPORT_GIVES_UP_AFTER`
ends a file that starts with that many refusals. Both default to 1,000.

Once admitted, an upload gets HTTP 200 and lines of text. Only a final `import complete` means success.
An incomplete answer reports saved, refused and unknown lines, and the first line to resume from when
there is one. A missing final line leaves the result uncertain too. If the upload ends abruptly, the
importer finishes its accepted group and leaves out any unfinished line. A clean end includes a final
line without a newline. A slow reader that fills the progress buffer stops intake. Space for the final
answer is separate. A missing reply to a commit stays unknown. The server never retries it blindly.

[The upload tests](spec/README.md#an-http-upload) check the final answer and use a separate
connection to see what PostgreSQL saved.

## What is known about one torrent

`Catalog` in `bitmagnet-service` reads one torrent, its files, and the tags that a tag editor offers.
Each read sees the database at one moment and has a time limit, in PostgreSQL too. The JSON API and
the Rust GraphQL server use the same functions for the files and the tags.

`go_parity/reads.rs` compares the answers with Go's, for generated databases on the real servers. They
are equal but for this, which is meant:

- **A torrent that the classifier has not looked at has a page.** Go does not find it. `torrent` is
  `null` only if there is no such torrent. If nobody has looked at it yet, `classified` is `null`, and
  all that is known without the classifier is there.
- **A torrent that is a file has itself in its list.** Go's list is empty.
- **If a torrent has two contents, the one that was saved last is shown.** Go gives any of them.
- **Sources are in the order of their keys.** Go leaves it to PostgreSQL, so they can change places.

A torrent can have more files than are stored: the crawler has a limit. Then `total` is larger than
`listed`, the number of files on all pages together. The list can be empty too, with a `total`. That is
an answer and no error. `total` is `null` if nobody knows the number.

Files are read from the list that is stored with a torrent (`files_data`), and from the rows of
`torrent_files` if there is no list, as long as that table exists. A list that can't be read is an
error, not an empty list. One with more than 300,000 files or 64 MiB is refused before it is read.

Each page needs the whole list. So only two lists are in memory at once, in all requests together. That
is what one needs to know for the memory limit of the server, whatever its processors and the size of
its pool are. A request waits for its turn for a quarter of its time limit, which is 5 seconds, and then
gets the error `busy`, with `temporary` and a `Retry-After`. Lists are unpacked beside the threads that
answer requests. That goes on when the client leaves, and nobody else gets its place until it is done.
`go_parity/lists.rs` asks the real server twenty times at once for the largest list, and prints how much
memory that takes and how long somebody else has to wait meanwhile.

`rights.sql` in the crate `bitmagnet-api` has the rights that the API's role needs in PostgreSQL. The
comparison with Go runs the server with exactly these, so one that is missing there is an error. A role
that runs the Rust GraphQL server needs `SELECT` on `torrent_files` too.

None of these reads changes anything or depends on an earlier one, so there is no Spock model of them.

## The jobs of the queues

`Catalog::jobs` reads one page of jobs, and how many there are of each queue and each status. All of it
is from one moment, and has a time limit. PostgreSQL counts the table once for all numbers.

`go_parity/jobs.rs` compares the answers with Go's, for generated tables and requests. They are equal
but for this, which is meant:

- **Every queue is counted.** Go counts `process_torrent` and `process_torrent_batch`, and does not
  say that there are others.
- **Jobs that are level are in the order in which they were made,** and then in that of their `id`. Go
  leaves it to PostgreSQL, so there a job can be on two pages or on none.
- **An error shows a URL without its query,** with `?…` in its place, and without a user and a password. Go shows the
  text as it is.
- **A job that is kept for days hides no other.** `archival_duration` says how long. Go can't read an
  interval with days or months, and then answers with an error instead of the list. All writers use
  hours, as Go's worker can't claim such a job either.

A job that has not run counts as the latest if the list is ordered by `ranAt`, in Go too. This read
changes nothing, so there is no Spock model of it.

## How many jobs and torrents there were

`Catalog::job_metrics` and `Catalog::torrent_metrics` count by minute, hour or day. A bucket is named by
its first moment, and a day begins at midnight UTC. A bucket in which nothing happened is not in the
answer. An answer that would have more than 50,000 buckets is refused, since a part of it would look like
all of it. The answer about torrents also lists every source, as the dashboard shows both together.

`go_parity/metrics.rs` compares the answers with Go's. They are equal but for the form of one value: how
long jobs waited is a number of seconds (`waitedSeconds`), where Go writes `PT1M11.5S`.

The time of a job is when it ran, or when it was made if it is `pending`. With a start or an end, Go
used to count jobs of any time, queue and status, because its conditions with `OR` had no parentheses.
That is repaired in Go too.

**Torrents are counted for eight days at once at the most.** This differs from Go, which counts them from
the beginning if a request has no start time. Each torrent of that time is read, so on a large database all
of them would take longer than a request may, and every such request would end without an answer. The API
refuses it at once and says why. The longest time that the dashboard needs is a week. To count all of them,
the database would have to keep a number for each day.

One request at a time counts torrents, as PostgreSQL can work on a week for seconds. Another one waits for a
quarter of the time limit, and then gets `busy`. A count whose request has ended keeps its turn until
PostgreSQL has finished, so asking again and again does not start several.

These reads change nothing, so there is no Spock model of them.

## What a server says about its health

`Health` in `bitmagnet-service` asks PostgreSQL every 30 seconds, and gives it 5 seconds for an answer.
A request for the health does not wait for PostgreSQL. It gets what the last check said, and the time of
that check. Each request to `GET /api/health` asks the configured peers concurrently. Each peer
has its own timer, set by `HEALTH_PEER_TIMEOUT` for both GraphQL and JSON. The default is
1.5 seconds. Zero also selects the default.

The whole request has a separate limit, `BITMAGNET_API_TIME_LIMIT` (22 seconds by default).
Keep the peer timeout shorter to leave time for the rest of the request. If the whole request
times out first, the caller gets HTTP 504 `timed_out`. Otherwise the report uses HTTP 200
even when a check is down.

- What PostgreSQL said more than 40 seconds ago is not known any more, and the status is `unknown`. So
  a check that hangs, or a task that has ended, can't look like a database that is up.
- A server that does not answer is named in the check `status_peer`, which is `down`. So is the whole.
- If two servers have the same check, the worse one counts.
- `checkedAt` is `null` if nobody has looked yet. Go says the year 1.

`spec/health.spock` has this as a model, and its [driver](spec/README.md#driving-the-real-health-check)
compares the code with it. The Rust GraphQL server uses the same code. Before, it asked one server after
the other, and an `up` that was heard once counted for ever.

A Rust API can also ask other JSON servers. Set `HEALTH_PEER_JSON_URLS` to a comma-separated
list of up to 32 complete HTTP or HTTPS addresses ending at `/api/health/local`. Leave it empty
to ask none. An invalid address, credentials, query, fragment or other path prevents startup.
The original `HEALTH_PEER_GRAPHQL_URLS` list works alone or alongside it. A worker runs if
any server reports it running. The report's `readOnly` describes whether this API refuses
changes from the web app. Peer settings and the separate import role have no effect on it.

`GET /api/health/local` reports only this process's checks and workers. It reads the same
PostgreSQL check as the dashboard, including the rule for an old answer. It never asks a peer
or includes error messages. This keeps mutual subscriptions to one hop. Checks and workers each
need distinct keys made of ASCII letters, digits, dots, hyphens or underscores. An `up` check needs
a timestamp. The client refuses redirects, snapshots over 64 KiB, empty snapshots and
malformed replies. A silent or invalid JSON peer makes `status_peer` down and is identified by
its position, starting at 1.

To stop asking JSON peers, clear `HEALTH_PEER_JSON_URLS` and restart. The GraphQL list stays
in effect. The local endpoint remains available even with neither list set. Before rolling a
server back to a version without that endpoint, remove it from the JSON lists of other servers
and restart those clients.

The existing model and driver exercise the deadline and merge through the original GraphQL
client. The Go comparison in `go_parity/health.rs` also exercises JSON peers and both transports together.

## How the API changes something

| Endpoint                     | What it does                                                                    | In place of                                           |
| ---------------------------- | ------------------------------------------------------------------------------- | ----------------------------------------------------- |
| `POST /api/torrents/tags`      | adds tags to torrents, takes some away, or replaces them                        | `TorrentPutTags`, `TorrentDeleteTags`, `TorrentSetTags` |
| `POST /api/torrents/delete`    | deletes torrents, and keeps the crawler from bringing them back                 | `TorrentDelete`                                         |
| `POST /api/torrents/reprocess` | queues a job for each torrent, due now                                          | `TorrentReprocess`                                      |
| `POST /api/queue/purge`        | deletes up to 10,000 jobs, and says whether there are more                      | `QueuePurgeJobs`                                        |
| `POST /api/queue/reprocess`    | queues one job that goes through all torrents of some kind                      | `QueueEnqueueReprocessTorrentsBatch`                    |

All of them go one way. An endpoint in `bitmagnet-api/src/change/` turns its request into a change of
`bitmagnet-service`, and that is all that it can do. `Change` in `change.rs` hands it to
`Changes::make`, which opens a transaction with a time limit, has the change take its steps, commits and
only then has an answer. So:

- Each change is there as a whole, or not at all. If one of the torrents is gone, none gets its tag or its
  job, and the error `torrents_not_found` names it. To take a tag away from a torrent that is gone is no
  error: it does not have the tag.
- A deletion names each torrent with its `createdAt`, as the user saw it. Somebody can have deleted that
  torrent and imported it again since, also between a request and its repetition. Then nothing is deleted,
  and the error `torrents_replaced` names it. The torrents are compared once they are locked, and
  `bitmagnet-blocking` blocks their hashes in the same transaction. A torrent that is gone is no error.
- An answer that says "done" comes after the commit. If the answer to the commit is lost, the error is
  `outcome_unknown`. Every other error says that nothing has changed.
- The same request can be sent again after any of them, and does nothing twice. That needs something from
  three of them. A deletion has `createdAt`. A reprocess finds the job that waits already. If the job has run in the meantime, the torrent
  is classified once more, with the same result. And for the job that goes through many torrents the
  client makes an ID, `requestId`, which becomes the ID of the job and is recorded with its original
  `updated_before` cutoff in `public.reprocess_batch_requests` in the same transaction. Neither
  `queue_delete_overdue_jobs()` nor `POST /api/queue/purge` deletes receipts from
  `reprocess_batch_requests`, and the `api_changes` role has only `SELECT` and `INSERT` on that table,
  so replaying the same `requestId` after cleanup or purge still returns `queued: false` without
  enqueuing another job with a later cutoff.
- A change waits for its locks in the order that all our transactions have, and one that doesn't is not
  compiled (`bitmagnet_db::Write`). First come its torrents, in the order of their hashes, and whoever writes
  tags or deletes has them alone. So no two of our transactions wait for each other in a circle.
- Go's transactions have orders of their own. If PostgreSQL ends a change because it and another one wait for
  each other, it starts again after a short, random pause, within the same time limit. So it does if a crawler
  is writing the seeders of a torrent to delete: a deletion waits for none of those rows.
  `bitmagnet_changes_started_again_total` counts both. Its `circle` has to stay at 0 once Go writes nothing
  any more.

Only a server with `BITMAGNET_API_CHANGES_POSTGRES_DSN` can make these web app changes. That role
needs the rights in `testdata/roles/api_changes.sql`, and the tests run with these and no others. The
database behind it must have the expected schema as well, or the server doesn't start. Without this
setting, `Change` refuses these operations with `read_only`. The server logs that it only reads
at startup when neither this role nor the [import role](#importing-a-file) is set.

`BITMAGNET_API_CHANGE_TIME_LIMIT` is 10 seconds by default.

The filter of blocked hashes is a large object of PostgreSQL, which has rights of its own. If another role
has made it, such as Go's, this one needs `SELECT` and `UPDATE` on that object too, or each deletion fails.

### Where this differs from Go

- **A deletion leaves a torrent alone that was imported since the user saw it.** Go deletes whatever has the
  hash. A torrent that is gone already is not blocked by this request: that was for whoever deleted it.
- **A reprocess only queues.** Go classifies the torrents while the request waits, beside the worker, and
  then both write their content. Here the worker stays the only one that writes it. A job of a user is
  pulled forward: one that failed and waits for its next try is due now, with all its tries
  ([migration 43](spec/README.md)). So the answer is how many torrents have a job, not what was found.
- **A purge leaves the job that a worker has,** and does not wait for it. Go's waits until the job is over,
  or, if it takes all queues, nobody else gets at the queue meanwhile. It also deletes a part with each
  request, since a request has little time and a queue can have millions of jobs. The client asks again
  until `done` is true.
- **A purge needs both of its fields.** `null` means all queues, or all statuses. In Go a list that is left
  out means all, so a client that forgets a name empties the queue.
- **There is no option to purge the queue before a reprocess of many torrents.** Those are two changes, and
  the client can ask for both.
- **Tags** have the same form as in Go, from 1 to 30 letters, digits and dashes. Go answers a tag for a
  torrent that is gone with what PostgreSQL said about a foreign key.

## How a torrent search picks its backend

`spec/search_route.spock` has this as a model, and its
[driver](spec/README.md#driving-the-real-searches-for-torrents-and-files) compares the code with it. The JSON API says
where an answer came from. The Rust GraphQL server uses the same search, and leaves that out.

The path index finds torrents by the files in them. It names candidates, and the search reads their
rows from PostgreSQL and checks them. A health check asks the index at intervals, and a search trusts
the index as the last check said.

PostgreSQL can also search alone, but it does not find the same torrents. Its text of a torrent has
the name, and the paths of the files only until the text is as large as PostgreSQL allows
(`UpdateTsv` in `internal/model/torrent_contents.go`). It also matches whole words, and the index any
part of a path. So a page that PostgreSQL gave in place of the index can be shorter, or empty, and it
says so in `fallback`. The order differs too. If one page comes from the index and the next one from
PostgreSQL, a torrent can be on both or on neither. `backend` says which one it was, and a client that
sees it change has to start again from the first page.

A search has a time limit, and its part with the index a shorter one, so that PostgreSQL has time left
for its own search. Each backend searches at most once for a request.

| What happens                                                              | What the client gets                                           |
| ------------------------------------------------------------------------- | -------------------------------------------------------------- |
| the request can't use the index                                           | PostgreSQL's answer, with no `fallback`                        |
| the last check could not reach the index, or it does not serve            | PostgreSQL's answer, `index_unavailable`                       |
| the last check said that the index is too far behind                      | PostgreSQL's answer, `index_behind`                            |
| the index fails                                                           | PostgreSQL's answer, `index_failed`                            |
| the index's part of the time is over, and no candidate was read yet       | PostgreSQL's answer, `index_timed_out`                         |
| PostgreSQL fails while it reads the candidates                            | PostgreSQL's answer to its own search, `candidates_unreadable` |
| the index is trusted and finds nothing                                    | an empty page                                                  |
| it finds nothing, and a check has said since that it can't be trusted     | PostgreSQL's answer, with the check's reason                   |
| too many searches read candidates, and this one gets no turn in time      | error `busy`                                                   |
| time is up while it reads them, and it has some                           | those, with `time` in `incomplete`                             |
| time is up while it reads them, and it has none                           | error `timed_out`                                              |
| the torrents are read, and counting them by facet fails or takes too long | the torrents, with `facets` in `incomplete`                    |
| PostgreSQL's own search fails                                             | error `unavailable`                                            |
| PostgreSQL's own search takes too long                                    | error `timed_out`                                              |
| PostgreSQL's own search finds a torrent that is not in `torrents`          | error `internal`, counted in `bitmagnet_search_incomplete_results_total` |

A search has 20 seconds, 8 of them for its part with the index. There it waits 4 seconds at most for
its turn to read candidates, so that it has time left to read them. All three are settings, and a
server does not start without a limit. Each statement tells PostgreSQL how much time is left, so a
query ends with its search, and also when the client leaves. The index may be 120 seconds behind: its
follower reads every 5 seconds and saves a watermark that is 30 seconds old, so about 36 seconds is
normal.

If `incomplete` has `time`, the page has the best of the candidates that were read in time. Others may
be left, so a client must not take `hasNextPage: false` for the end. It shows what it has, says that
there may be more, and offers the same search again or one that asks for less, for example with a
filter. The next page does not help, because it reads the same candidates first.

The Rust GraphQL server uses the same code. It differs from Go in this:

- Go answers with an empty page when a search gets no turn, or no row in time. Rust answers with an
  error. In both, PostgreSQL is not asked to search as well.
- Go returns the error of a failing index. Rust lets PostgreSQL search.
- Go has no time limit for PostgreSQL's own search.
- Go gives any number of rows, but the path index stops at 200 without a word. Whoever asks for 1,000
  and goes on after them misses 800. Rust has one maximum for both backends, 200, and refuses more. The
  JSON API stops at 100.
- In Go, a search waits for its turn until the index's part is over, unless
  `SEARCH_PATHSEARCH_SLOT_WAIT` is set.
- Go checks how far the index is behind only if `SEARCH_PATHSEARCH_MAX_WATERMARK_LAG` is set. Rust
  checks by default, and an index that does not say how far it is counts as too far behind.

### PostgreSQL has two ways to a page

PostgreSQL can follow an index that has the order, and stop when the page is full. That is fast for a
word in many torrents. Or it can collect all hits and sort them, which is fast for a word in few. It
guesses which is better, and where the guess is wrong, a search can take minutes.

So a page that is not found after a quarter of a second gets a second statement, which collects all hits
first. The first answer counts, and the other statement is ended in PostgreSQL. Both are made of the
same conditions, the same order and the same window, so they find the same page.

- **It only starts if it can help:** the search has words, a filter or a facet that leaves something
  out, and the first thing it sorts by is not relevance. For relevance, the first statement has to look
  at all hits too. Without any condition, all torrents are hits.
- **Why a quarter of a second** (`SEARCH_SECOND_AFTER`): Go gives its statement as long before it
  starts another one for a search with words. Most pages are found much sooner, and need no second
  statement. The others lose no more than that.
- **Pages have connections of their own** (`SEARCH_PAGE_CONNECTIONS`, 6), so no page waits for
  another search that counts. One of the six is for second statements, so five pages are looked for at
  once. More searches wait for their turn, which counts for their time limit. If several pages take
  long, their second statements run one after the other. A page of the index of files takes one of
  these connections as well, to read its torrents.
- `bitmagnet_search_slow_pages_total` counts the pages that took longer, by what became of the second
  statement: `won`, `lost`, `not_started` or `no_answer`.

A server of the JSON API has up to 16 connections for reading: these, and the 10 of
`BITMAGNET_POSTGRES_MAX_CONNECTIONS` for everything else. If it can change something, it has 4 more with
the other role.

Go starts up to three statements for a page: the plain one, after a quarter of a second the same
without sequential scans, and for some searches at once one that collects all hits first. That one gives
up if there are 50,000 or more, and ours has no such bound. Go has no bound for all searches together.

## Files, and the paths that they have

`POST /api/files/search`, `/api/files/paths/search` and `/api/files/paths/suggest` ask the path index
first, by the same rules as a search for torrents (`first_the_path_index` in `bitmagnet-service`). The
same model and the same driver cover them. What differs is who stands in:

- **For files, the index of files does** (`backend: "file_index"`). It names files, and PostgreSQL reads
  their torrents. It knows the orders by size and path, but nothing about the torrent. So a search that
  is ordered by the seeders fails with `unavailable` when the path index does not answer.
- **For paths and suggestions, nobody does.** They fail in the same way.
- **Nobody asks the index of files how far behind it is.** A new file can be missing there, and the
  answer does not say so.

**The pages end, and the answer says so.** The index of files gives the first 500 files of a search, and
the path index names a limited number of torrents. Go offers a next page after the 500th file, and then
refuses it. Here `hasNextPage` is `false` on the last page that can be shown, and `moreMatch` is `true`
if more files match. Only a search for less finds those, for example with a filter. If `total` is an
estimate, only the last page that can be shown says that more match, because an estimate can be too high.

Other differences from Go, all of them meant:

- **Every page looks at the same torrents.** Go looks at more torrents for a later page and then sorts
  their files, so a file can be on two pages or on none.
- **`total` counts files.** For an answer of the path index, Go gives the number of torrents that it
  named. Here it is the number of matching files in the torrents that were read, and an estimate if any
  torrent was left out. Go also hides that the index of files only estimated a count.
- **A file whose torrent is gone is left out,** so a page can have fewer files than `limit`. In Go the
  whole page is an error.
- **A size of at most 0 finds empty files.** Go takes it for no limit.
- **What there was no memory for is said** (`memory` in `incomplete`). Go gives up on the path index then.
- **A time limit is `timed_out`,** also that of the index of files. Go calls it a failure like any other.

## Torrents with an equal value are in the order of their `id`

Many torrents share a value: no seeders, the same date, the same name. PostgreSQL may give equal rows
in another order each time, so a torrent could be on two pages or on none. Therefore `id` is the last
key of every order, in Go too. Orders by date, size, files, seeders and leechers already ended with
`info_hash`, which is not enough: a torrent can have several rows, one for each content.

What the key costs, in milliseconds on PostgreSQL 16, with 1.5 million rows of which 1.1 million are
equal. These are single runs on a busy machine with made-up rows, so only large differences mean
something. Each order is shown in its slower direction:

| Order | Page | Without `id` | With it |
| --- | --- | ---: | ---: |
| fewest seeders first, one of the six orders with `info_hash` | first | 732 | 524 |
| | row 500,000 | 1852 | 2060 |
| no order, so `published_at` alone | first, when the equal rows come first | 0.0 | 509 |
| | row 500,000 | 285 | 1817 |
| name | first, none equal | 0.1 | 0.1 |
| | first, 1,000 equal | 0.1 | 3.8 |
| | first, 10,000 equal | 0.1 | 85 |
| | first, 1.1 million equal | 0.1 | 8348 |
| relevance, for a word in 1.1 million rows | first | 273 | 475 |
| | row 500,000 | 392 | 847 |
| relevance, for a word in 1,500 rows | first | 1.7 | 1.6 |

So the key costs nothing that shows where the order sorts equal rows anyway: date, update, size,
files, seeders and leechers. Where the order comes straight from an index, PostgreSQL first has to
read and sort the whole group of equal rows.

The key has the direction of its order. The expensive cases need a very large group of equal rows
before the page, and such groups are small in practice.
