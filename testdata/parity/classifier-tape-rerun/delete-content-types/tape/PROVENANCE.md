# Classifier attach tape

Recording of the observations the Go classifier made against its impure
dependencies (local content search, TMDB) while classifying the subjects below.
It exists because the Go classifier is not a pure function of
(torrent, database snapshot): the local content search orders candidates by a
ts_rank_cd that ties, so the candidate window and its order are decided by the
query plan, and the levenshtein selection that follows is first-wins. Only the
ordered candidate list that was actually observed is replayable.

## Run

- Command: go test ./internal/classifier -run TestTapeRerunDeleteContentTypesGolden -update-tape-rerun-delete-content-types
- Host: fixture
- Generated at: 2026-11-05T00:00:00Z
- Content database: none (fixtures, not a database)
- Effective classifier config digest: sha256:95ffc278681f50fbcee2a3498e4388378ffe78156bc432d403d2acc3c2c809ae
- Records: 3
- Observations: 0
- Incomplete records: 0
- Authoritative records: 3
- Action entries: 0
- Truncated: false
  - ended completed: 1
  - ended deleted: 2

## Flag state

- `default {"apis_enabled":false,"delete_content_types":["movie"],"delete_xxx":false,"local_search_enabled":false,"tmdb_enabled":false}`: 1
- `default {"apis_enabled":false,"delete_content_types":["music","tv_show"],"delete_xxx":false,"local_search_enabled":false,"tmdb_enabled":false}`: 1
- `default {"apis_enabled":false,"delete_content_types":["tv_show","music"],"delete_xxx":false,"local_search_enabled":false,"tmdb_enabled":false}`: 1

## Observation kinds

- no observations

## Action entries

- no action entries

## Notes

Generated cross-language fixture: classifications under a non-empty delete_content_types.
