// The app shows the same whichever server it asks. Both real servers have answered the requests here,
// on the same database: `bitmagnet-rs/crates/bitmagnet-api/tests/go_parity/recorded.rs` sends them, and
// CI does that again to see whether the answers are still these.

import { describe, expect, it, vi } from "vitest";

import type { IncompleteBackend } from "../api/backend";
import { type Client, createClient } from "../api/client";
import { graphql } from "../api/graphql";
import { json } from "../api/json";
import {
  getTorrentSearch,
  ORDER_OPTIONS,
  parseTorrentSearchParams,
  TORRENT_SEARCH_FACET_KEYS,
} from "../routes/searchParams";
import recorded from "./recorded/answers.json?raw";

type Answer = { body: unknown; status: number };

type Answers = { graphql: Answer; json: Answer };

const { answers, from_the_other_server: fromTheOtherServer } = JSON.parse(recorded) as {
  answers: Record<string, Answers>;
  from_the_other_server: Answers;
};

/** What the address of a page says, and whether all panels with filters are open. */
const ADDRESSES: Record<string, [address: Record<string, unknown>, isOpen?: "open"]> = {
  "a page after the end": [{ page: 9 }],
  "every filter": [
    {
      content_type: "movie",
      file_type: "video",
      genre: "tmdb:28",
      language: "en",
      max_size: "1",
      max_size_unit: "GiB",
      min_size: "0",
      published_at: "Jan 1, 2023 to Jan 31, 2024",
      torrent_source: "a",
      torrent_tag: "x",
      video_resolution: "V720p",
      video_source: "BluRay",
    },
  ],
  "every kind of film": [{ content_type: "movie" }, "open"],
  nothing: [{ query: "nothing-is-called-this" }, "open"],
  "one page of some": [{ limit: 5, page: 2 }, "open"],
  "the newest": [{}],
  "unknown resolutions, and one that is known": [
    { content_type: "movie", video_resolution: "V720p,null" },
  ],
  "what is no content": [{ content_type: "null" }],
  words: [{ query: "ubuntu" }, "open"],
  "words with a size that none has": [
    { max_size: "2", max_size_unit: "GB", min_size: "1", query: "ubuntu" },
  ],
  ...Object.fromEntries(
    ORDER_OPTIONS.flatMap(({ field }) =>
      // A search by relevance has the best first. JSON knows no other.
      (field === "relevance" ? [1] : [0, 1]).map((desc) => [
        `by ${field}, ${desc ? "down" : "up"}`,
        [{ desc: String(desc), order: field, query: field === "relevance" ? "matrix" : undefined }],
      ]),
    ),
  ),
};

const search = (name: string) => {
  const [address, isOpen] = ADDRESSES[name] ?? [{}];

  return getTorrentSearch(parseTorrentSearchParams(address), {
    activeFacetKeys: isOpen ? TORRENT_SEARCH_FACET_KEYS : [],
  });
};

const ASKED: Record<string, (client: Client) => Promise<unknown>> = {
  "all torrents, counted": (client) => client.ask("countTorrents", null),
  version: (client) => client.ask("version", null),
  ...Object.fromEntries(
    Object.keys(ADDRESSES).map((name) => [
      `search: ${name}`,
      (client: Client) => client.ask("searchTorrents", search(name)),
    ]),
  ),
};

/** The request that the client sends for a question. */
async function requestOf(backend: IncompleteBackend, ask: (client: Client) => Promise<unknown>) {
  const send = vi.fn<(path: string, init: RequestInit) => Promise<Response>>(() =>
    Promise.resolve(new Response("")),
  );
  await ask(createClient(backend, "", send)).catch(() => undefined);
  const [path, init] = send.mock.calls[0] ?? [];

  return {
    body: init?.body ? (JSON.parse(init.body as string) as unknown) : null,
    method: init?.method,
    path,
  };
}

const clientWith = (backend: IncompleteBackend, { body, status }: Answer) =>
  createClient(backend, "", () =>
    Promise.resolve(
      new Response(typeof body === "string" ? body : JSON.stringify(body), { status }),
    ),
  );

describe("the two servers", () => {
  it("are asked what was recorded", async () => {
    const requests = Object.fromEntries(
      await Promise.all(
        Object.entries(ASKED).map(async ([name, ask]) => [
          name,
          { graphql: await requestOf(graphql, ask), json: await requestOf(json, ask) },
        ]),
      ),
    ) as unknown;

    await expect(`${JSON.stringify(requests, null, 2)}\n`).toMatchFileSnapshot(
      "./recorded/requests.json",
    );
    expect(Object.keys(answers).sort()).toEqual(Object.keys(ASKED).sort());
  });

  it.each(Object.keys(ASKED).filter((name) => name !== "version"))(
    "give the app the same: %s",
    async (name) => {
      const ask = ASKED[name];
      const { graphql: go, json: rust } = answers[name];
      const fromGo = await ask(clientWith(graphql, go));

      expect(await ask(clientWith(json, rust))).toEqual(fromGo);
      expect(fromGo).toBeDefined();
    },
  );

  it("each say which version they are", async () => {
    const { graphql: go, json: rust } = answers["version"];

    // Nobody gave this build of Go a tag.
    expect(await clientWith(graphql, go).ask("version", null)).toBe("");
    expect(await clientWith(json, rust).ask("version", null)).toBe("v0-rust");
  });

  // Two servers that find nothing agree on little.
  it("have found something", async () => {
    const found = await Promise.all(
      Object.keys(ADDRESSES).map(async (name) => {
        const page = await clientWith(json, answers[`search: ${name}`].json).ask(
          "searchTorrents",
          search(name),
        );

        return { name, page };
      }),
    );

    expect(found.filter(({ page }) => page.items.length === 0).map(({ name }) => name)).toEqual([
      "a page after the end",
      "nothing",
      "words with a size that none has",
    ]);
    expect(found.some(({ page }) => page.hasNextPage)).toBe(true);

    const counted = found.find(({ name }) => name === "every kind of film")?.page.facets;
    expect(
      ["content_type", ...TORRENT_SEARCH_FACET_KEYS].filter(
        (facet) => !counted?.[facet as keyof typeof counted]?.length,
      ),
    ).toEqual([]);
  });

  it.each([
    [graphql, fromTheOtherServer.graphql],
    [json, fromTheOtherServer.json],
  ])("tell the app when they are not the one it was made for", async (backend, answer) => {
    const client = clientWith(backend, answer);

    await expect(client.ask("version", null)).rejects.toMatchObject({ reason: "other_server" });
    expect(client.endOfPage()).toBe("other_server");
  });
});
