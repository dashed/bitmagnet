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

A change has three ends: done, refused by the server, or unknown, if its answer was lost. A page has to say
something in each case. The app never sends a change twice, and asks its questions again after each end.
[`client.ts`](src/api/client.ts) sends all requests, with one time limit and one kind of error. Each
server has a file that only translates: [`graphql.ts`](src/api/graphql.ts) for Go and
[`json.ts`](src/api/json.ts) for Rust, which can't do everything yet.

**To add something that the app asks,** add it to `Questions` or `Changes` in `types.ts`. Then it doesn't
compile until Go's side can do it as well.

**To move something to JSON,** add it to `Ready` in `json.ts` and to `ASKED` in
[`sameAnswers.test.ts`](src/test/sameAnswers.test.ts). That test writes the requests of both sides into
`src/test/recorded/requests.json`, with `pnpm test -u` if there were others. `go_parity` sends them to both
real servers. Its job in CI keeps the new `answers.json` as `answers-of-today`, or see
[`recorded.rs`](../bitmagnet-rs/crates/bitmagnet-api/tests/go_parity/recorded.rs) for how to record here.

## Which API the app uses

The page says it, in `<meta name="bitmagnet-api" content="graphql" />` in [`index.html`](index.html). The app
reads the tag once, when it starts. Without the tag, or with another value, it uses GraphQL. So does a
production build that is told `json` while something is still missing in `json.ts`.

- **A server with only the JSON API** has to replace `graphql` with `json`.
- **Go** can name single operations, for the time when the JSON API runs beside it under the same host. With
  `WEBUI_JSON_OPERATIONS=version,searchTorrents`, or `webui.json_operations` in its configuration, the
  content is `graphql json=version,searchTorrents`. The names are those in [`types.ts`](src/api/types.ts).
  Go doesn't start with a list that has an empty name, a name twice, or anything but letters in one. Without
  the setting, the page stays as it was built. **The app doesn't read this list yet** and goes on asking
  everything over GraphQL.

The page must not come from a cache after the server has changed. So for every path that gives
`index.html`, the server has to send `Cache-Control: no-cache`. If it sends an `ETag`, that has to cover the
page **with the replaced value**, since the same build is delivered with either. The files under `/app/assets/`
have a hash in their names and can be kept forever.

In a tab that stays open during the switch, the old API is gone. The app then shows once that the page has
to be reloaded. It never changes to the other API by itself. It says the same if a login in front of the
server has expired: the client follows no redirect, since neither API sends any.

`VITE_API=json pnpm dev` uses the JSON API with what it can do so far.
