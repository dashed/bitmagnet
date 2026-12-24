# The JSON API of the Rust port

The Rust port has no GraphQL in the end (#35, #36, #44). It answers the React app with JSON over
HTTP, with one endpoint for each thing the app does. Go keeps `/graphql` until Go is retired, and
stays the reference for what an answer contains.

The API is `bitmagnet-rs/crates/bitmagnet-api`. It has `POST /api/torrents/search` and
`GET /api/version` so far, no image, and no user: the React app still sends GraphQL. The tables below
were read from the code at `62570c98`.

## What the React app reads

The 12 queries are in `webui-react/src/graphql/operations/`. The Rust files are in
`bitmagnet-rs/crates/bitmagnet-graphql/src/`.

| Query                  | Used by                                          | What answers it in Rust today                                                                                                            | Planned endpoint                                             |
| ---------------------- | ------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| `TorrentContentSearch` | search page; dashboard, for the count of torrents | `schema/search_resolvers.rs`, then `bitmagnet-search-serve` (path index, and rows from PostgreSQL) or `bitmagnet-search-query` (PostgreSQL) | `POST /api/torrents/search`, this lane                       |
| `TorrentDetail`        | torrent page, for one info hash                  | the same search, by info hash, always from PostgreSQL. Four fields of `content` stay empty, see below                                    | `GET /api/torrents/{infoHash}`                               |
| `TorrentFiles`         | torrent page, for one info hash                  | `schema/torrent_files.rs`: decodes the file blob, with limits                                                                            | `GET /api/torrents/{infoHash}/files`                         |
| `TorrentSuggestTags`   | tag editor                                       | `schema/torrent_tags.rs`, PostgreSQL, at most 10                                                                                         | `GET /api/tags`                                              |
| `TorrentMetrics`       | dashboard                                        | `schema/metrics.rs` and `schema/torrent_sources.rs`, PostgreSQL                                                                          | `GET /api/torrents/metrics`                                  |
| `QueueMetrics`         | dashboard, queue page                            | `schema/metrics.rs`, PostgreSQL                                                                                                          | `GET /api/queue/metrics`                                     |
| `QueueJobs`            | dashboard, queue page                            | `schema/queue_jobs.rs`, PostgreSQL                                                                                                       | `POST /api/queue/jobs/search`                                |
| `FileSearch`           | search page, "files" mode                        | `schema/search_resolvers.rs`: the path index, or the `filesearch` service                                                                | `POST /api/files/search`                                     |
| `PathTypeahead`        | search page, "paths" mode                        | `schema/search_resolvers.rs`: suggest, the path index, or the `filesearch` service, in this order                                        | `GET /api/paths`                                             |
| `CollapsePaths`        | search page, "paths" mode                        | `schema/search_resolvers.rs`: the path index only                                                                                        | `POST /api/paths/collapse`                                   |
| `HealthCheck`          | dashboard, health page                           | `health.rs`: PostgreSQL, this process, and other servers that it asks over GraphQL                                                       | `GET /api/health`                                            |
| `Version`              | every page                                       | `schema/roots.rs`                                                                                                                        | `GET /api/version`                                           |

The app also has 7 mutations. They belong to #36.

Not in the Rust answer to `TorrentDetail`: `releaseDate`, `attributes`, `collections` and
`externalLinks` of `content` (`map_content`). Go fills them. The search page does not ask for them.

## Who else calls `/graphql` in this repository

| Caller                                                                         | What it sends                                                                 | What that means for the removal                                       |
| ------------------------------------------------------------------------------ | ----------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| the Angular app (`webui/src/environments`)                                     | the 8 queries of `graphql/queries` and the 7 mutations of `graphql/mutations` | it stays on Go, and goes with it                                      |
| Go's health check (`internal/gql/resolvers/health_peer.go`)                    | health and workers, to the addresses in `peer_graphql_urls`                   | a Rust process in that list needs `/graphql`, or Go needs another way |
| Rust's health check (`bitmagnet-graphql/src/health.rs`)                        | the same                                                                      | the same, while it asks a Go process                                  |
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

Every endpoint goes through one function (`endpoint.rs`): read the request, call the service within
the time limit, and answer. An endpoint says only its path, its request, its answer and what to call.
So none can forget a limit, or have errors of its own.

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

`openapi.json` in the crate describes all of it. It is made from the Rust types, and a test fails if
it is not up to date, or if a list, text or number of a request has no bound:

```sh
cargo run -p bitmagnet-api -- describe > crates/bitmagnet-api/openapi.json
```

A request to change something can only be JSON with its content type. A browser does not send that to
another site without asking it first, and the API never agrees.

## How a torrent search picks its backend

`spec/search_route.spock` has this as a model, and its
[driver](spec/README.md#driving-the-real-torrent-search) compares the code with it. The JSON API says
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
- A `limit` of 0 gives no torrents. In Go, PostgreSQL gives none as well, but the path index gives
  what it read, up to four on the first page.
- In Go, a search waits for its turn until the index's part is over, unless
  `SEARCH_PATHSEARCH_SLOT_WAIT` is set.
- Go checks how far the index is behind only if `SEARCH_PATHSEARCH_MAX_WATERMARK_LAG` is set. Rust
  checks by default, and an index that does not say how far it is counts as too far behind.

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
