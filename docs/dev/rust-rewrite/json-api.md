# The JSON API of the Rust port

The Rust port has no GraphQL in the end (#35, #36, #44). It answers the React app with JSON over
HTTP, with one endpoint for each thing the app does. Go keeps `/graphql` until Go is retired, and
stays the reference for what an answer contains.

Read from the code at `62570c98`. "Planned" means that nothing is built yet.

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

## How a torrent search picks its backend

This is the design, not yet the code. `spec/search_route.spock` has it as a model.

The path index finds torrents by the files in them. It names candidates, and the search reads their
rows from PostgreSQL and checks them. PostgreSQL can also search alone, by name. A health check asks
the index at intervals, and a search trusts the index as the last check said.

A search has a time limit, and its part with the index a shorter one, so that PostgreSQL has time left
for its own search. Each backend searches at most once for a request.

| What happens                                                                 | What the client gets                                          |
| ---------------------------------------------------------------------------- | ------------------------------------------------------------- |
| the index is not trusted, or the request can't use it                        | PostgreSQL's answer                                           |
| the index fails, or does not answer in time                                  | PostgreSQL's answer                                           |
| the index is trusted and finds nothing                                       | an empty page                                                 |
| it finds nothing, and a health check has said since that it can't be trusted | PostgreSQL's answer                                           |
| PostgreSQL fails while it reads the candidates                               | PostgreSQL's answer to its own search, or the error of that   |
| too many searches read candidates, and this one gets no turn in time         | error `busy`                                                  |
| time is up while it reads them                                               | the rows it has, marked as incomplete, or error `timed_out`   |
| PostgreSQL's own search fails                                                | error `unavailable`                                           |
| PostgreSQL's own search takes too long                                       | error `timed_out`                                             |

The answer says which backend gave it, and why not the index.

What the Rust code does today instead:

- With no turn in time, and with no row in time, the client gets an empty page and no error. Go does the
  same on purpose, so that a broad search does not also make PostgreSQL search. The error keeps that.
- PostgreSQL's own search has no time limit, and it goes on after the client has left.
- The age of the index is not checked unless `SEARCH_PATHSEARCH_MAX_WATERMARK_LAG` is set.
- When the index fails, Rust lets PostgreSQL search. Go returns the error.
