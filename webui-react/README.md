# The React app

```sh
pnpm install
pnpm dev                 # asks the server on http://localhost:3333
pnpm codegen             # after a change to graphql/schema or to the JSON API's openapi.json
pnpm typecheck && pnpm lint && pnpm test
pnpm build && pnpm size
```

## How it talks to a server

Only through [`src/api`](src/api/index.ts). A page asks with `useQuestion` and changes something with
`useChange`, in the words of [`types.ts`](src/api/types.ts). ESLint refuses every other way.

A change has four ends: done, refused by the server, unknown, if its answer was lost, or done in part. A page
has to say something in each case. The app sends a change once. Only if the server says that it has done a part,
as with a large purge of the queue, the app sends the same again, until nothing is left or it gets nowhere. After
each end, it asks its questions again.
[`client.ts`](src/api/client.ts) sends all requests, with one time limit and one kind of error. Each
server has a file that only translates: [`graphql.ts`](src/api/graphql.ts) for Go and
[`json.ts`](src/api/json.ts) for Rust, which can't do everything yet.

**To add something that the app asks,** add it to `Questions` or `Changes` in `types.ts`. Then it doesn't
compile until Go's side can do it as well.

**To move a question to JSON,** add it to `Ready` in `json.ts` and to `ASKED` in
[`sameAnswers.test.ts`](src/test/sameAnswers.test.ts). That test writes the requests of both sides into
`src/test/recorded/requests.json`, with `pnpm test -u` if there were others. `go_parity` sends them to both
real servers. Its job in CI keeps the new `answers.json` as `answers-of-today`, or see
[`recorded.rs`](../bitmagnet-rs/crates/bitmagnet-api/tests/go_parity/recorded.rs) for how to record here.

All changes can go over JSON. [`changes.test.ts`](src/test/changes.test.ts) writes what the app sends for them into
`src/test/recorded/changes.json`, and `changes_pg.rs` of the API sends that to the real server.

## Which API the app uses

The page says it, in `<meta name="bitmagnet-api" content="graphql" />` in [`index.html`](index.html):

| `content` | The app asks over JSON |
| --- | --- |
| `graphql` | nothing, everything goes over GraphQL |
| `graphql json=version,searchTorrents` | what is on the list |
| `json` | everything |

The names are those in [`types.ts`](src/api/types.ts). What this build of the app can't ask over JSON yet goes
over GraphQL all the same, and the console of the browser says which that is. It also says so if the tag has
anything else in it. Then everything goes over GraphQL.

- **Go** fills in the list, for the time when the JSON API runs beside it under the same host:
  `WEBUI_JSON_OPERATIONS=version,searchTorrents`, or `webui.json_operations` in its configuration. It doesn't
  start with a list that has an empty name, a name twice, or anything but letters in one. Without the setting,
  the page stays as it was built.
- **A server with only the JSON API** has to replace `graphql` with `json`.
- **One browser can have its own choice**, to try something out. In its console,
  `localStorage.setItem("bitmagnet-api", "graphql json=version")` and a reload do that, with the same words as
  in the tag. The page then has a small sign in its header, "API trial". `localStorage.removeItem("bitmagnet-api")`
  and a reload end it. The same goes for `pnpm dev`.

[`choose.ts`](src/api/choose.ts) decides all of this once, when the page is loaded. After that nothing changes
it: the app never tries the other API after an error, and never sends a change over both.

The page must not come from a cache after the server has changed. So for every path that gives
`index.html`, the server has to send `Cache-Control: no-cache`. If it sends an `ETag`, that has to cover the
page **with the replaced value**, since the same build is delivered with either. The files under `/app/assets/`
have a hash in their names and can be kept forever.

In a tab that stays open during the switch, the old API is gone. The app then shows once that the page has
to be reloaded. It says the same if a login in front of the
server has expired: the client follows no redirect, since neither API sends any.
