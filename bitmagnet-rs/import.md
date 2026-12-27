# Import torrents with Rust

Start with `bitmagnet-import check`. Then choose either the command or the HTTP API to save the same
file. Keep the original file and the full answer until you know which lines were saved.

## Prepare and check the file

Write one JSON object per line in a UTF-8 file such as `torrents.jsonl`. Here is a sample record.

```json
{"infoHash":"0000000000000000000000000000000000000001","name":"Example","size":12345,"source":"catalogue","contentType":"music"}
```

- Supply a nonzero `infoHash` of 40 hexadecimal digits. Use `name` for the torrent name, `size` for
  its size in bytes, `private` for a boolean and `source` for the name of the source. A source may
  have a `publishedAt` date such as `2026-01-02T03:04:05Z`.
- For a classification hint, supply `contentType` such as `music`, `movie` or `tv_show`. You can add
  `title`, `releaseYear`, `episodes`, `videoResolution`, `videoSource`, `videoCodec`, `video3D`,
  `videoModifier` and `releaseGroup`. Pair `contentSource` (`imdb`, `tmdb` or `tvdb`) with `contentId`.
  Without `contentType`, the importer warns and leaves out the hints.
- Field names ignore case. Unknown fields and blank lines are skipped. Each line can contain up to
  64 KiB before the newline. Text fields are limited to 1,000 bytes each.

From the `bitmagnet-rs` directory, build the command and check your file without a database.

```sh
cargo build --locked -p bitmagnet-importer --bin bitmagnet-import
./target/debug/bitmagnet-import check torrents.jsonl
```

Correct any refused lines before saving. A clean check validates the input. Saving can still fail
in PostgreSQL. Both `check` and `save` accept `-` for standard input.

## Save once

**From the command line**, configure `BITMAGNET_POSTGRES_DSN` for the import role on the migrated
database, then run

```sh
./target/debug/bitmagnet-import save --id first-pass torrents.jsonl
```

**Over HTTP**, imports are off by default. Keep the API behind access control. It provides no login.
On the server, keep the normal read connection and set `BITMAGNET_API_EXPECTED_GOOSE_VERSION` to
the expected schema version. Set `BITMAGNET_API_IMPORT_POSTGRES_DSN` separately for the import role
on the same database and restart `bitmagnet-api`. Web app write access alone does not enable imports.

With `API_URL` set to the API’s base URL, a script can save the reply and check the final line.

```sh
reply=$(mktemp) || exit 1
printf 'Import reply saved in %s\n' "$reply"
status=$(curl --silent --show-error --upload-file torrents.jsonl -X POST \
  -H 'Content-Type: application/x-ndjson' -H 'X-Import-Id: first-pass' \
  --output "$reply" --write-out '%{http_code}' "$API_URL/import") || exit 1
[ "$status" = 200 ] || exit 1
[ "$(tail -n 1 "$reply")" = 'import complete' ] || exit 1
```

Each server accepts one upload at a time. A 503 `busy` means this request can be tried later. A
403 `read_only` means imports are off. A foreign browser origin gives 403 `foreign_page` and invalid
import headers give 400. Send each header at most once.

## Read the result

**Only a final `import complete` means the import succeeded.** HTTP 200 means the upload started.
The importer saves groups of up to 100 records and reports progress every 1,000 saved records.
Progress can arrive while the file is still uploading. Read to the end even for a small file.
A successful response may contain just the final line.

```text
1000 items imported
unknown whether saved: line 1001
import incomplete: 1000 saved, 0 refused, 1 unknown; go on from line 1001
```

- **Saved** means the transaction committed. A change requests classification in that transaction.
  A waiting job can cover it. The import can finish before classification does.
- **Refused** means the line was not saved. Other lines can still succeed. Review the reasons,
  fix any errors and submit the affected lines separately.
- **Unknown** means a commit may have succeeded. A missing final answer also leaves the outcome
  uncertain. Check the stored torrent, source and hint against the file before resending anything.
  Reusing the import ID does not prevent duplicate writes.

The command exits with 0 for success and 3 for a check with refusals or an incomplete save.
The optional `--id` or `X-Import-Id` labels an import. Its default is the current Unix time in seconds.

An existing torrent keeps its name, size, files and private flag. For repeated hashes, the last
supplied hint and the last entry for each source count. Replaying a file can overwrite newer
hints or restore a deleted torrent, even if it was blocked.

## Switch an existing `/import` script

Keep `POST /import` and your current content type. Save the input file and full reply.
Require a successful transfer, HTTP 200 and an exact final line of `import complete`.
On a successful upload of 101 records, Go prints `101 items imported` before that line.
Rust can return just the final line.

Go stops at the first JSON error and can save the preceding records. Rust can save later
records too and report `import incomplete` with HTTP 200.

Both servers accept a complete file without a final newline. If a transfer promises that newline
and stops just before it, Go can save the last object and Rust can leave it for the next upload.
Check which records were saved before retrying. An import ID labels a request. An existing source
link can keep an earlier ID when the publication time is unchanged.

Before switching either way, pause new uploads, let the current one finish and check any
uncertain results. Point the script at the chosen server for the next file. To switch back to
Go, omit `X-Import-From-Line` and send only records that still need saving. Saved records and
queued jobs stay in place.

## Resume or switch off

After a disconnect, complete lines can still be saved. A progress count cannot tell you where to
resume. `go on from line N` gives the first line still waiting to be saved or with an unknown
outcome. If there is no such line, N is the next input line. With separate commits, line 1 can
have an unknown outcome even though line 2 was saved.

Review uncertain outcomes and earlier refusals before retrying. A matching row may predate this
upload. Another writer may since have changed a hint or deleted a torrent.

- To retry selected records, copy them into a new file and start at line 1.
- To replay everything from N onward, send the original file with `--from-line N` on `save` or
  the HTTP header `X-Import-From-Line: N`. Lines start at 1 and include blank lines. The server
  keeps no cursor.

To turn off HTTP imports, stop new uploads and let current ones finish. Remove
`BITMAGNET_API_IMPORT_POSTGRES_DSN` and any `--import-postgres-dsn` argument, then restart the API.
A same-origin `POST /import` with an empty body should now get 403 `read_only`. Saved data and jobs
stay in place. The command uses its own database settings.

See the [HTTP settings](../docs/dev/rust-rewrite/json-api.md#importing-a-file) for input timeouts
and reporting limits.
