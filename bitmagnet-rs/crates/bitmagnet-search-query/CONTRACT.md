# `bitmagnet-search-query` — v1 contract (Q1)

The exact predicate / ordering / limit subset the Go Torznab adapter exercises,
traced from `internal/torznab/adapter/*` down into
`internal/database/{search,query}`, and how it maps onto this crate's public
API. This is the binding spec for Q2 (SQL port) and Q3 (parity). Lane T
(`bitmagnet-torznab`) codes against the public API summarised in §5.

Base commit: `611d3177`. Read-only Go reference (no changes there):
`internal/torznab/**`, `internal/database/search/**`,
`internal/database/query/**`, `internal/model/**`.

---

## 1. The Go call path

`adapter.Search` (`internal/torznab/adapter/adapter.go`) builds a `[]query.Option`
and calls `search.TorrentContent(ctx, options...)`:

```go
options := []query.Option{search.TorrentContentDefaultOption(), query.WithTotalCount(false)}
options = append(options, searchRequestToQueryOptions(req)...)   // the Torznab-specific part
searchResult, _ := a.search.TorrentContent(ctx, options...)
return torrentContentResultToTorznabResult(req, searchResult)
```

Two fixed options frame every Torznab query:

- `search.TorrentContentDefaultOption()` = `query.DefaultOption()` (`Limit(10)` +
  aggregation budget 5000) + default hydration + **core joins registered** +
  **default order `torrent_contents.published_at DESC`** (§4).
- `query.WithTotalCount(false)` — Torznab never counts. (`Total` is also
  commented out in `search_result.go`.) So `doCount` is skipped and no
  `has_next_page` +1 is applied: the page is a plain `LIMIT`/`OFFSET`.

`searchRequestToQueryOptions` then appends the request-specific options. Because
`OptionBuilder.OrderBy` **replaces** (not appends) the order slice, a
request-supplied order overrides the default published_at order.

**Base relation:** `torrent_contents`. `SELECT *` (`query.SelectAll`) plus
per-order-column alias projections (see §4). All of Torznab's filter and order
columns are **denormalised onto `torrent_contents`** (`content_type`,
`video_resolution`, `video_3d`, `episodes`, `tsv`, `seeders`, `leechers`,
`size`, `published_at`, `files_count`, `info_hash`) — so the common query is
**single-table**; the `torrents` and `content` joins are only pulled in when a
criterion or ordering requires them (§3).

---

## 2. Request → predicate mapping (`search_options.go`)

Lane T reproduces this mapping and expresses the result as a [`Criteria`] tree.

### 2.1 Function `t=` (top-level, AND-applied)

| `t=` | Predicate |
|------|-----------|
| `search` | none |
| `movie` | `ContentTypeIn([Movie])` |
| `tvsearch` | `ContentTypeIn([TvShow])` + episodes (if `season` set, §2.4) |
| `music` | `ContentTypeIn([Music])` |
| `book` | `ContentTypeIn([Ebook, Comic, Audiobook])` |
| other | error `202 no such function` (Lane T emits the error XML) |

### 2.2 Categories `cat=` (OR of per-category ANDs)

Each requested category id contributes an AND-group; the groups are OR'd and the
whole disjunction is AND'd onto the query (`query.Where(query.Or(catsCriteria...))`).
Per category (`torznab.Category*`):

- **Movies (2000/2030/2040/2045/2060)** → `ContentTypeIn([Movie])` *unless the
  function is already `movie` and this is a sub-category* (Go guard
  `r.Type != FunctionMovie || CategoryMovies.ID == cat`), plus:
  - 2030 SD → `VideoResolutionIn([V480p])`
  - 2040 HD → `VideoResolutionIn([V720p,V1080p,V1440p,V2160p])`
  - 2045 UHD → `VideoResolutionIn([V2160p])`
  - 2060 3D → `Video3DIn([V3D,V3DSBS,V3DOU])`
- **TV (5000/5030/5040/5045)** → `ContentTypeIn([TvShow])` (same function guard),
  plus 5030 SD / 5040 HD / 5045 UHD resolution groups as above (no 3D bucket).
- **XXX (6000/6070)** → `ContentTypeIn([Xxx])`
- **PC (4000/4050)** → `ContentTypeIn([Software, Game])`
- **Audio/Audiobook (3030)** → `ContentTypeIn([Audiobook])`
- **Audio (3000)** → `ContentTypeIn([Music])`
- **Books/Comics (7030)** → `ContentTypeIn([Comic])`
- **Books (7000)** → `ContentTypeIn([Ebook, Comic, Audiobook])`, in the OR
  group like every other category. (It used to be a condition of its own next to
  the group, in Go too, so films and books together found neither.)
- **Other (8000)** → `IsNull(ContentType)`
- A category that Torznab doesn't offer stands for its main category or for
  nothing. Lane T decides that; see §4 of its `MIRROR-SPEC.md`.

Category-id → content-type/resolution knowledge is **Torznab-domain and lives in
Lane T**; this crate only sees the resulting `ContentTypeIn`/`VideoResolutionIn`/
`Video3DIn` leaves.

### 2.3 Free-text `q=`

`query.SearchString(q)` sets a tsquery (§6) and adds the `tsv @@ $::tsquery`
predicate. When `q` is present the order is set to relevance, or published_at if
the profile disables relevance ordering (§4). Empty `q` ⇒ no FTS predicate, no
relevance order.

### 2.4 Episodes (`tvsearch` + `season`/`ep`)

Only for `t=tvsearch` with `season` valid. `AddEpisode(season, ep)` if `ep` also
valid, else `AddSeason(season)`. Maps to [`Criteria::Episodes`] →
`TorrentContentEpisodesCriteria`:

- season only: `torrent_contents.episodes #> '{<season>}' = '{}'::jsonb`
- season+episode(s): `torrent_contents.episodes #> '{<season>}' @> '{"<ep>":{}}'::jsonb`
- multiple seasons AND-combined.

### 2.5 IDs `imdbid=` / `tmdbid=`

Content type for the id predicate: `Movie` unless `t=tvsearch` (then `TvShow`);
for `t=search` it is the Go nil type — the `type` predicate is dropped
([`ContentRef::content_type`] = `None`). *(The Go `else if` on `TMDBID`/`IMDBID`
type selection is dead for `t=search` — both branches leave `ct` nil; reproduce
the observable behaviour: nil type for `search`, Movie for `movie`/`music`/`book`,
TvShow for `tvsearch`.)*

- `imdbid=` → normalise to a `tt`-prefixed id, then
  [`Criteria::AlternativeIdentifier`] (`ContentAlternativeIdentifierCriteria`):
  `EXISTS (SELECT FROM content_attributes WHERE content_type=content.type AND
  content_source=content.source AND content_id=content.id AND source='imdb' AND
  value IN (<id>) [AND content_type=<ct>])`. **Requires the `content` join.**
- `tmdbid=` → [`Criteria::CanonicalIdentifier`]
  (`ContentCanonicalIdentifierCriteria`): OR over
  `(content.type=<ct> AND) content.source='tmdb' AND content.id IN (<id>)`.
  **Requires the `content` join.**

### 2.6 Profile tags

`profile.Tags` (default profile: none) → [`Criteria::TorrentTag`]
(`TorrentTagCriteria`): `EXISTS (SELECT FROM torrent_tags WHERE
info_hash=torrents.info_hash AND name IN (...))`. **Requires the `torrents` join.**

### 2.7 Limit / offset

`limit = profile.DefaultLimit` (default 100), overridden by `r.Limit` clamped to
`profile.MaxLimit` (default 100). Always emitted (`query.Limit`). `offset` from
`r.Offset` if set (`query.Offset`). Lane T passes the **already-resolved** values
in [`TorznabSearchParams`] (`limit`, `offset`). Limit 0 is a valid Go state
(returns no items); reproduce it.

---

## 3. Dynamic joins

`torrent_contents` is the base. Joins are registered by
`TorrentContentCoreJoins` but only *applied* when `requiredJoins` references them
(`internal/database/query/query.go` `applyPre`/`extractRequiredJoins`). For the
Torznab subset:

| Needs join | When |
|---|---|
| `torrents` (INNER on `info_hash`) | profile tags present (2.6). *(Also order-by-name, but Torznab never orders by name.)* |
| `content` (LEFT on type/source/id) | `imdbid=` or `tmdbid=` present (2.5) |
| none | everything else — a single-table `torrent_contents` scan |

`content` is a **LEFT** join in core-joins, but the id EXISTS/`content.*`
predicates make the rows effectively inner-filtered. Q2 must reproduce the join
*type* and *on* clauses exactly (they can affect the plan but not the result set
given the predicates). The deeper `content`→`content_collections` joins
(`ContentCoreJoins`) are **never required** on the Torznab path (no facets, no
collection criteria) and must not be emitted.

---

## 4. Ordering

`applySelect` projects each order column as `<expr> AS _order_<i>` and
`applyPost` emits `ORDER BY _order_0 [DESC], _order_1 [DESC], ...` over those
aliases. The Torznab-reachable orders:

1. **Default (no `q`)** — from `TorrentContentDefaultOption`:
   `torrent_contents.published_at DESC`. Selected when
   [`TorznabSearchParams::order`] is `None`.
2. **Relevance (`q`, relevance enabled)** — `TorrentContentOrderByRelevance`:
   `ts_rank_cd(torrent_contents.tsv, $<n>::tsquery) DESC` (`0` when there is no
   tsquery).
3. **Published (`q`, `DisableOrderByRelevance`)** —
   `TorrentContentOrderByPublishedAt`: `torrent_contents.published_at DESC,
   torrent_contents.info_hash DESC`.

**`torrent_contents.id` follows as the last column of every order, in the
direction of the column before it.** `total_order` in `src/order.rs` adds it, and
`totalOrder` in Go's `internal/database/query/total_order.go`. The crawler gives
up to 1,000 torrents one date. PostgreSQL returns equal rows in any order, and in
another one after an update, so without the id a client that reads page by page
sees some torrents twice and others never.

### Deviations

**FIND-2 does NOT apply here.** The lone-relevance→`seeders DESC` popularity-sort
rewrite lives in `internal/gql/gqlmodel/torrent_content.go` (flag
`POPULARITY_SORT_DEFAULT`, default OFF) and only fires on the **GraphQL** path.
The Torznab adapter builds options directly and never traverses gqlmodel, so its
relevance order is the raw `ts_rank_cd` order above. (The phase-1 ledger's "FIND-2
where Torznab hits them" resolves to: it doesn't. Recorded as a deviation.)

- **`files` attr matches live Go's `len(Torrent.Files)` (presence-gated summary count), NOT
  `torrent_contents.files_count`.** Live Go's Torznab serve path does NOT preload the
  `torrent_files` relation (`TorrentContentDefaultOption` omits `WithFiles`), but
  `Torrent.AfterFind` (`internal/model/torrents.go`) deserialises the `torrents.files_data` **blob**
  into `Torrent.Files` whenever the blob is present. The D1 `torrent_files` read-disable gates only
  the legacy relation, NOT the blob path — so live Go emits `files = len(DeserializeFiles(files_data))`
  when the blob is present and omits the attr otherwise. (A prior version of this note wrongly
  claimed live Go omits `files` under D1; the G2 replay disproved it — Go emitted `files` from the
  blob, diverging from a `torrent_contents.files_count` projection both in value, e.g. 30 vs 35 when
  the denormalized column disagrees with the blob length, and in presence, e.g. single-file torrents
  with an empty blob but `files_count = 1`.) The crate therefore derives the `files` attr from
  `SearchResultItem::files_attr_count`, projected in the id-keyed hydration query as
  `CASE WHEN octet_length(torrents.files_data) > 0 THEN torrent_file_summary.file_count ELSE NULL END`.
  `torrent_file_summary.file_count` is co-written with `files_data` from the same file slice
  (`BuildFileSummary` sets it to `len(files)`; see `dhtcrawler/persist.go` + the blob-migration
  backfill), so it equals `len(files_data)` **without decoding the heavyweight blob**. The
  presence gate is `octet_length(files_data) > 0` — the exact mirror of Go's `AfterFind` guard
  `len(FilesData) > 0` (an empty-but-non-NULL blob is treated as absent by both), and
  `octet_length` reads the bytea length header WITHOUT detoasting the blob. This is
  byte-identical to live Go for every row carrying a summary row; the bounded legacy tail of
  `files_data`-present-but-no-summary rows is closed by a one-shot summary backfill before the
  route flip. `torrent_contents.files_count` remains projected as `files_count` for ordering and the
  GraphQL surface, but is NEVER the source of the Torznab `files` attr.
- **Ordered path must be lean (two-query hydration).** Literal LIMIT was necessary but not
  sufficient: a single statement that also carries the hydration LEFT JOINs + correlated
  subselects still plans as a parallel Gather Merge that shuffles equal-rank ties per execution.
  `fetch()` therefore runs a LEAN single-table membership query (torrent_contents-resident columns
  + filter joins + literal LIMIT — serial plan, mirrors GORM/Go) and a SEPARATE hydration query
  keyed on `torrent_contents.id = ANY($1)` (torrents.name, content year/imdb/tmdb, sources-max
  seeders/leechers), merged in memory preserving query-1 order. **Single-statement joined
  hydration is FORBIDDEN on any ordered+LIMITed path — binding precedent for Phase-2 Lane S.**

**CTE race strategy** (`doItems` / `shouldTryCteStrategy`): a performance
optimisation that returns identical results to the default strategy. It triggers
for tsquery searches whose order is *not* exactly the single `query_string_rank
DESC` — i.e. the published-at-with-query case (3) — never for the relevance case
(2). Q2 need not replicate the race; a single correctly-ordered+limited query is
result-equivalent. Note it so the shadow harness isn't surprised by identical
output from a simpler query.

---

## 5. Public API (frozen for Lane T)

```rust
// params.rs
pub struct TorznabSearchParams {
    pub query:  Option<String>,          // raw app-query text; None/"" => no FTS
    pub filter: Option<Criteria>,        // predicate tree (T builds from t=/cat=/id/tags)
    pub order:  Option<TorrentContentOrder>, // None => published_at DESC
    pub limit:  u32,                     // resolved, clamped to MaxLimit
    pub offset: Option<u32>,
}

// criteria.rs — leaves + combinators (Criteria::and/or/not/content_type_in/…)
pub enum Criteria {
    And(Vec<Criteria>), Or(Vec<Criteria>), Not(Box<Criteria>),
    ContentTypeIn(Vec<ContentType>),
    VideoResolutionIn(Vec<VideoResolution>),
    Video3DIn(Vec<Video3D>),
    Episodes(Episodes),
    CanonicalIdentifier(Vec<ContentRef>),    // tmdbid
    AlternativeIdentifier(Vec<ContentRef>),  // imdbid
    TorrentTag(Vec<String>),
}
pub struct ContentRef { pub content_type: Option<ContentType>, pub source: String, pub id: String }
pub enum VideoResolution { V360p, V480p, V540p, V576p, V720p, V1080p, V1440p, V2160p, V4320p }
pub enum Video3D { V3D, V3DSBS, V3DOU }
pub struct Episodes(pub BTreeMap<i32, Vec<i32>>); // season -> episodes ([] = whole season)

// order.rs
pub struct TorrentContentOrder { pub field: TorrentContentOrderField, pub direction: OrderDirection }
pub enum TorrentContentOrderField { Relevance, PublishedAt }
pub enum OrderDirection { Ascending, Descending }

// query.rs — the entry point + execution
pub fn build_query(params: &TorznabSearchParams) -> Result<SearchQuery, SearchQueryError>;
pub struct SearchQuery { /* its SQL and its values stay in the crate: each search is planned for them */ }
impl SearchQuery {
    pub async fn fetch_info_hashes(&self, pool: &PgPool) -> Result<Vec<InfoHash>>; // Q3 parity output
    pub async fn fetch(&self, pool: &PgPool) -> Result<Vec<SearchResultItem>>;     // rows for XML
    pub async fn fetch_with(&self, pool: &PgPool, options: HydrateOptions)
        -> Result<Vec<SearchResultItem>>; // expanded rows; files_data is opt-in
}

// newest.rs — what Torznab asks: a search for words that ranks only its newest hits
// Two statements, with one answer: PostgreSQL can't tell beforehand which is faster. `Racer` runs them.
pub async fn search_newest(params: &TorznabSearchParams, ranked: NonZeroU32, racer: &Racer, until: Instant)
    -> Result<NewestPage>;
pub enum NewestPage { Items { items: Vec<SearchResultItem>, left_out: bool }, Behind }

// result.rs — one hydrated row (non_exhaustive); info_hash is the parity key
pub struct SearchResultItem { pub info_hash: InfoHash, pub name: String, pub size: u64, /* … */ }
```

`ContentType`, `InfoHash` are re-exported from `bitmagnet-model`. All params /
criteria / order types derive `serde` so Q3 fixtures carry a
`TorznabSearchParams` as the `input` JSON.

**Boundary confirmations for Lane T:** category-id interpretation, HTTP param
parsing (`t=`,`q=`,`cat=`,`imdbid=`,`tmdbid=`,`season`,`ep`,`limit`,`offset`),
error XML, caps, and result→XML all live in `bitmagnet-torznab`. This crate never
sees a category id or an HTTP concern.

---

## 6. Full-text: app-query → tsquery (highest parity risk)

`q=` is not passed raw to Postgres. `query.SearchString` runs
`fts.AppQueryToTsquery` (`internal/database/fts/tsquery.go` + `tsvector.go` +
`lexer/`), a small query language compiled to a Postgres `tsquery` string, then
binds it as `torrent_contents.tsv @@ $<n>::tsquery`. Grammar:

- word/phrase tokens → lexemes via `Tokenize`/`TokenizeFlat`, each `quoteLexeme`'d;
- `&`/`|`/`.` operators → `&`/`|`/`<->`; `!` → negation; `*` → `:*` prefix on the
  preceding lexeme; `"quoted"` → words joined `<->`; `()` → grouped recursively;
- default operator between adjacent terms is `&`.

A text without a word, such as `*`, asks for nothing: Go leaves the predicate out,
and the search finds what it finds without `q`. PostgreSQL finds nothing for an
empty `tsquery`, so `Bind::Tsquery` holds a `bitmagnet_fts::Tsquery`, which has at
least one word. `ORDER BY` still depends on `q` itself: Go sorts by relevance, which
is `0` for every row, and then by the id.

Q2 **ports this tokenizer faithfully** — divergence changes the `@@` match set and
fails parity end-to-end (the fixture input carries the raw `q`, both sides
tokenise independently). The Q3 corpus must include operator/quote/wildcard/paren
cases, not just single words. This is the single largest and riskiest piece of
the port; budget accordingly.

---

## 7. Info-hash representation

`torrent_contents.info_hash` is `bytea` (20-byte v1 hash, Go `protocol.ID`).
Rendered as lowercase hex (`InfoHash: Display`). Parity fixtures carry hex
strings; both sides compare hex. Binds use `Bind::Bytea(20 bytes)`.

---

## 8. Ledger status after Q1

- **Q1 — done:** contract above + public API (`src/{lib,params,criteria,order,
  query,result}.rs`) committed on `p1q-searchquery`. Lane T unblocked.
- **Q2 — open:** implement `build_query` + `SearchQuery::fetch*` + the tsquery
  tokenizer; unit tests assert SQL shape (no DB).
- **Q3 — open:** Go generator (`internal/parity/`, one new file) seeds
  deterministic fixture rows + emits `{options → info-hash list}` via the REAL Go
  builder under the live-PG CI lane; Rust `#[ignore]` integration test consumes
  the same fixtures through `bitmagnet-diff` → 0 diffs.

## Phase-2 contract (Lane S)

Task S1 expands the public types to the full GraphQL torrent-content search
surface. The existing Torznab SQL path remains frozen; the new leaves return an
explicit `Lane S S2` pending error until their SQL lowering lands.

### Criteria leaves

`And`, `Or`, and `Not` compose the following complete leaf set. Facet filters
containing the literal `"null"` compose `Or(<field>In(non-null values),
IsNull(<field>))`.

| Rust leaf | Go source / symbol | Intended SQL |
|---|---|---|
| `ContentTypeIn` | `criteria_torrent_content_type.go` `TorrentContentTypeCriteria` | `torrent_contents.content_type IN (...)` |
| `TorrentSourceIn` | `facet_torrent_source.go` `TorrentSourceCriteria` | Correlated `EXISTS` on `torrents_torrent_sources`, matching `info_hash` and `source IN (...)` |
| `TorrentFileTypeIn` | `criteria_torrent_file_type.go` `TorrentFileTypeCriteria` | Expand every `FileType.extensions()` value, then apply file-extension criteria |
| `FileExtensionIn` | `criteria_torrent_file_extension.go` `TorrentFileExtensionCriteria` | `torrents.extension IN (...)` OR either legacy `EXISTS (torrent_files ... extension IN (...))` or gated `torrents.file_extensions @> '["ext"]'::jsonb` branches |
| `LanguageIn` | `facet_torrent_content_language.go` `TorrentContentLanguageCriteria` | `torrent_contents.languages ?\| array['<id>', ...]` |
| `ContentGenre` | `facet_torrent_content_genre.go` via `ContentCollectionCriteria` | Content-collection predicate with `collection_type = 'genre'` |
| `ContentCollection` | `criteria_content_collection.go` `ContentCollectionCriteria` | Non-null `torrent_contents.content_id` AND an OR of correlated `EXISTS (content_collections_content ...)` branches |
| `ReleaseYearIn` | `facet_release_year.go` `yearCondition` | Validated years `1000..=9999`, then `content.release_year IN (...)` |
| `VideoResolutionIn` | `facet_torrent_content_video_resolution.go` | `torrent_contents.video_resolution IN (...)` |
| `VideoSourceIn` | `facet_torrent_content_video_source.go` | `torrent_contents.video_source IN (...)` |
| `VideoCodecIn` | `facet_torrent_content_video_codec.go` | `torrent_contents.video_codec IN (...)` |
| `Video3DIn` | `facet_torrent_content_video_3d.go` | `torrent_contents.video_3d IN (...)` |
| `VideoModifierIn` | `facet_torrent_content_video_modifier.go` | `torrent_contents.video_modifier IN (...)` |
| `SizeRange` | `criteria_torrent_content_size.go` `TorrentContentSizeCriteria` | Optional inclusive `torrent_contents.size >= min` and `<= max` predicates |
| `PublishedAt` | `criteria_torrent_content_published_at.go` `TorrentContentPublishedAtCriteria` | Parse the time frame, then apply inclusive `torrent_contents.published_at >= ...` and `<= ...` bounds |
| `TorrentContentInfoHashIn` | `criteria_torrent_content_info_hash.go` `TorrentContentInfoHashCriteria` | `torrent_contents.info_hash IN (DECODE('<hex>', 'hex'), ...)`; empty input is `FALSE` |
| `IsNull` | `facet_torrent_content_attribute.go` generic `Criteria`; `facet_release_year.go` | `torrent_contents.<attribute> IS NULL`, except `ReleaseYear` is `content.release_year IS NULL` |
| `Episodes` | `criteria_torrent_content_episodes.go` `TorrentContentEpisodesCriteria` | JSONB season presence / episode containment predicates against `torrent_contents.episodes` |
| `CanonicalIdentifier` | `criteria_content_identifier.go` `ContentCanonicalIdentifierCriteria` | Predicates on joined `content.type/source/id` |
| `AlternativeIdentifier` | `criteria_content_identifier.go` `ContentAlternativeIdentifierCriteria` | Correlated `EXISTS` on `content_attributes` for joined content identifiers |
| `TorrentTag` | `criteria_torrent_tag.go` `TorrentTagCriteria` | Correlated `EXISTS` on `torrent_tags`, via the `torrents` join |

### Ordering and FIND-2

The field strings and clauses come from
`order_torrent_content_enum.go` and `TorrentContentOrderBy.Clauses()` in
`order_torrent_content.go`.

| Field | Serialized string | First column | Second column |
|---|---|---|---|
| `Relevance` | `relevance` | `query_string_rank` (`ts_rank_cd(...)`) | |
| `PublishedAt` | `published_at` | `torrent_contents.published_at` | `torrent_contents.info_hash` |
| `UpdatedAt` | `updated_at` | `torrent_contents.updated_at` | `torrent_contents.info_hash` |
| `Size` | `size` | `torrent_contents.size` | `torrent_contents.info_hash` |
| `FilesCount` | `files_count` | `COALESCE(torrent_contents.files_count, 0)` | `torrent_contents.info_hash` |
| `Seeders` | `seeders` | `coalesce(torrent_contents.seeders, -1)` | `torrent_contents.info_hash` |
| `Leechers` | `leechers` | `coalesce(torrent_contents.leechers, -1)` | `torrent_contents.info_hash` |
| `Name` | `name` | `torrents.name` (requires the `torrents` join) | |
| `InfoHash` | `info_hash` | `torrent_contents.info_hash` | |

A second column has the direction of the first. After all of them comes
`torrent_contents.id` (§4). An empty GraphQL order is
`torrent_contents.published_at DESC` here. Go does not sort such a search at
all, so that PostgreSQL can stop at the first rows that match. FIND-2's flag-gated
`popularity_sort_default` applies only to this GraphQL contract: with a query
string, exactly one `relevance` clause rewrites to `seeders DESC`. It never
applies to the direct Torznab path.

### Search input, configuration, and pagination

`SearchOptions` carries the free-text query, predicate tree, ordered clauses,
facet requests, and an already-resolved `limit`/`offset` window. `None` means no
limit, while `Some(0)` is an explicit zero limit. Lane G owns the Go
`SearchParams.Option()` page arithmetic and supplies the resolved offset; this
builder does not receive a page number. `total_count`, `has_next_page`, and
`aggregation_budget` mirror the Go flags, with a default budget of `5000.0`.

`SearchBuildConfig` is passed explicitly so query construction stays pure.
`file_extensions_jsonb` is the effective `GateFileExtensionsJSONB` choice
(including `DropCompatibleReads`); `popularity_sort_default` controls the
GraphQL-only FIND-2 rewrite. Both default off.

Torrent-content paging is **offset/limit**, not keyset/cursor pagination. When
`has_next_page` is requested and a limit exists, Go `applyPost` queries
`limit + 1`; `hasNextPage` removes that extra item and reports whether it was
present. The roadmap's "cursor pagination" wording is a misnomer for this
builder. The only actual cursor in this area belongs to L2 FileSearch and is out
of scope.

### Search result and facet aggregation model

`SearchResult` mirrors Go `query.GenericResult`: total count plus estimate flag,
has-next-page, ordered hydrated `SearchResultItem`s, and `Aggregations`.
Aggregations are facet-key to group to value-key maps. Each value runs one
`BudgetedCount`; the default budget is `5000.0`, budget exceed sets
`is_estimate`, and zero-count values are dropped unless that value is selected.
The crate returns deterministic `BTreeMap`s keyed by value. Natural sorting by
the human label (`natsort.Compare` in `gqlmodel/facet.go`) remains Lane G's
resolver concern.

### Grouped-facet fast path (L3 composer refined-set re-aggregation)

`fetch_aggregations_grouped_for_candidates` is a count-equivalent alternative to
`fetch_aggregations`, used **only** by the L3 pathsearch composer to re-aggregate
an already-refined candidate set (`bitmagnet-search-serve`'s composer, via the
`PgSearchBackend::refined_aggregations` seam). It exists to collapse the
per-facet-value `BudgetedCount` fan-out — one statement per value — into **one
`GROUP BY` query per facet**, cutting the statement count on the hot refine
route.

Scalar-eligibility boundary. A facet uses the grouped path iff it maps to a
single scalar `torrent_contents` column whose per-value criterion is a plain
`<col> IN (v)` / `<col> IS NULL`: `content_type`, `video_resolution`,
`video_source`, `video_codec`, and `video_modifier`. Every other facet falls
back to the unchanged per-value `BudgetedCount` path. `release_year` is excluded
because it lives on the joined `content` table (`content.release_year`), not on
`torrent_contents`; `video_3d` is scalar but deliberately outside this change's
extension set; `language`, `torrent_tag`, `file_type`, `content_genre`, and
`torrent_source` are multi-valued or `EXISTS`/join-backed and can never be
grouped this way. Grouped and fallback work share the one request-wide
`FACET_DB_CONCURRENCY` cap.

Count equivalence. The grouped query reuses `build_base_query` verbatim (same
joins, same cross-facet predicates from other facets, same current-facet
self-exclusion, same inlined refined-id `IN` list), only swapping the lean
`info_hash` projection for `<col>::text, count(*)` plus `GROUP BY 1`. Because the
base membership query never fans rows out — every facet predicate is an `EXISTS`
subquery and the only joins (`torrents`, `content`) are 1:1 — the grouped count
for value `V` equals the per-value `count(*)` over `base ∧ (col = V)`, so counts
are always exact (`is_estimate = false`). Only a SQL-NULL column value maps to the
`"null"` bucket key the per-value path uses (whose criterion is `IsNull`, matching
NULL rows only); a row whose column literally holds the text `"null"` is dropped,
never counted into that bucket, exactly as the per-value `IsNull` path would never
count it. A value is retained iff its count is
`> 0` or it is filter-selected (zero-count filter-selected values keep an
explicit count-0 entry); grouped rows whose value is not in the facet's
vocabulary — including the NULL bucket for facets whose vocabulary omits `"null"`
(e.g. `video_source`) — are dropped, exactly as the per-value path never queries
them. Presentation order stays Lane G's concern (`AggregationGroup::sorted_items`
natural order, null last). This equivalence is the parity gate: a live-PostgreSQL
test (`bitmagnet-search-serve/tests/pg_adapter_pg.rs`) asserts the grouped map
equals the per-value `fetch_aggregations` map on a seeded corpus that includes a
zero-count filter-selected value and a NULL bucket.

Related composer instrumentation (`bitmagnet-search-serve`). `refine_metadata` is
**summary-first**: `torrent_file_summary` now carries the authoritative
`file_count` **and** (post-migration-00026 backfill) a `compressed_bytes` denorm
of `octet_length(torrents.files_data)`, so the summary probe answers a fully
covered candidate set on its own. The `torrents` blob-length probe
(`TORRENT_REFINE_METADATA_SQL`, unchanged) runs **only** for the miss set —
candidates with no summary row or a NULL `compressed_bytes` (backfill window /
blob-less torrents) — bound to just those ids; if the miss set is empty it is
skipped entirely. Merge precedence is preserved: the summary `file_count` wins
where present, torrents fills a missing count, and `compressed_bytes` comes from
the summary when non-NULL else the torrents `octet_length`.

The `PathsearchMetrics` phase vocabulary carries two subphase labels on the
existing `bitmagnet_search_pathsearch_phase_duration_seconds{phase}` histogram —
`refine_metadata_summary` and `refine_metadata_torrents`. `refine_metadata_summary`
is observed on every route attempt; `refine_metadata_torrents` is observed **only
when the fallback runs**, so a fully covered route records **zero**
`refine_metadata_torrents` observations. Downstream measurement contracts must NOT
assert a fixed (e.g. `== 1`) observation count for that phase. The parent
`refine_metadata` observation still wraps the whole call. This is a deliberate,
documented extension of the Phase-0 metric-name golden (the golden asserts metric
names and label keys, not phase-label values, so it is unchanged).

`SearchResultItem` is additive over the frozen Torznab row. The original flat
fields (`name`, `size`, `content_type`, `published_at`, sources-max
`seeders`/`leechers`, `files_count`, video fields, episodes, external ids, and
v1/v2 hashes) remain unchanged, so `bitmagnet-torznab::result_map` produces the
same XML. The Phase-2 expansion additionally carries:

- `torrent_content`, `torrent`, and optional `content` values built from the
  corresponding Go hydration rows;
- Go `TorrentContent.Title()`, DHT seen statistics, and query-string rank;
- keyed torrent source and tag collections; and
- explicit supplemental scalar fields for associations/timestamps/meta/video
  values that the shared Rust `bitmagnet-model` intentionally omits.

That last split is deliberate: Lane S does not mutate `bitmagnet-model` merely
to reproduce GORM associations. Lane G/C must map both the nested model values
and the clearly named supplemental fields on `SearchResultItem`.

Seeder semantics are intentionally split. The flat `max_source_seeders` and
`max_source_leechers` are `max(torrents_torrent_sources.*)` for byte-exact
Torznab behavior. `torrent_content.seeders` and `.leechers` come from the
denormalized `torrent_contents` columns, which the JSON API and GraphQL show
and which `Seeders` and `Leechers` order by.

`SearchQuery::fetch()` delegates to `fetch_with(...,
HydrateOptions::default())`. The default leaves `torrent.files_data = None`.
Only `HydrateOptions { files_data: true }` projects `torrents.files_data`, and
that projection is added to the id-keyed hydration query, never the ordered
membership query. Source and tag associations are likewise loaded by
info-hash-keyed follow-up queries.

### Binding lean-membership rule

Every ordered and limited membership query must remain a **lean,
single-table** query: literal `LIMIT`, no hydration joins, and no hydration
subselects. The sole additive projection is `ts_rank_cd(...) AS
query_string_rank` when a tsquery exists; it is the same single-table expression
already used for relevance ordering. All other expanded fields are loaded in a
separate query keyed by selected row ids and merged in membership order. The
large `files_data` blob is hydrator-gated and never touches this path. This is
the binding Phase-1 deviation recorded above and governs every S4 ordered path.

### S4/S5 implementation status

S4 is implemented by `build_search_query` and `search`. The GraphQL builder is
separate from the frozen Torznab entry point and now covers every order field,
Go `InsertMap` order de-duplication, the flag-gated FIND-2 rewrite, literal
`LIMIT`, `OFFSET`, `limit + 1` over-fetch, sentinel removal, optional budgeted
total count, and count/aggregation estimate flags. Name ordering alone pulls in
the `torrents` join; order-only joins are deliberately absent from count and
facet SQL. An explicit zero limit skips item execution unless it is serving a
one-row has-next-page probe.

S5 is implemented by the integration-tagged Go generator
`internal/parity/searchquery_phase2_gen_test.go`, the committed 17-case corpus
`testdata/parity/searchquery/graphql_search.jsonl`, and the ignored Rust driver
`tests/phase2_parity_pg.rs` using `bitmagnet-diff`. The corpus covers all nine
orders, all nine required facets, FIND-2 on/off, AND/OR criteria, JSONB file
extensions, exact and estimated counts, `limit + 1` paging, and a true
`.750123` microsecond publication time. It compares the full expanded item:
flat Torznab fields, nested torrent-content/torrent/content values, sources,
tags, title, DHT statistics, external hashes/ids, episodes, and query rank.

The Go query layer selects relevance as the private `_order_i` alias and does
not scan that alias into `ResultItem.QueryStringRank`. The oracle therefore
reads the identical `ts_rank_cd` expression for each already-selected row when
normalizing the public Phase-2 rank field; membership and order still come only
from the real Go search builder. Similarly, public `published_at` is compared
at its documented floored epoch-second precision while the raw database
microseconds remain in every fixture item as a diagnostic. Nil Go JSONB slices
are normalized to the Rust empty-collection contract, and float32 metadata is
normalized to Go's shortest round-trippable decimal representation.

Run the live gate against one disposable PostgreSQL database, in order:

```text
POSTGRES_DSN=postgres://... go test -tags integration ./internal/parity \
  -run '^TestGeneratePhase2SearchQueryParityFixtures$' -count=1
BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-search-query \
  --test phase2_parity_pg -- --ignored --nocapture
```
