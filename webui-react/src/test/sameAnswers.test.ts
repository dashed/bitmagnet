// The app shows the same whichever server it asks. Both real servers have answered the requests here,
// on the same database: `bitmagnet-rs/crates/bitmagnet-api/tests/go_parity/recorded.rs` sends them, and
// CI does that again to see whether the answers are still these.

import { renderHook, waitFor } from "@testing-library/react";
import { parse, visit } from "graphql";
import { afterEach, describe, expect, it, vi } from "vitest";

import { ApiProvider, useQuestion } from "../api";
import { choose } from "../api/choose";
import { type Client, createClient } from "../api/client";
import type { Questions } from "../api/types";
import {
  getTorrentSearch,
  ORDER_OPTIONS,
  parseTorrentSearchParams,
  TORRENT_SEARCH_FACET_KEYS,
} from "../routes/searchParams";
import recorded from "./recorded/answers.json?raw";
import pairedRequests from "./recorded/requests.json";

type Api = "graphql" | "json";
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

/** Those of `Database::fixed` have the same byte 20 times. */
const infoHash = (byte: string) => byte.repeat(20);

const TORRENTS: Record<string, string> = {
  "a file": "01",
  "a film with several files": "0c",
  "too many files": "05",
  "unknown files": "02",
};

const TAGS: Record<string, [exclude: string[], prefix: string]> = {
  "some letters": [[], "a"],
  "some letters, but for one tag": [["a9"], "a"],
  "letters that no tag has": [[], "zzz"],
};

const JOBS: Record<string, Questions["jobs"][0]> = {
  "failed ones of one queue": {
    filters: { queues: ["process_torrent"], statuses: ["failed"] },
    limit: 20,
    order: { descending: true, field: "ran_at" },
    page: 1,
  },
  "the most urgent, second page": {
    filters: { queues: [], statuses: [] },
    limit: 2,
    order: { descending: false, field: "priority" },
    page: 2,
  },
  "the newest": {
    filters: { queues: [], statuses: [] },
    limit: 20,
    order: { descending: true, field: "created_at" },
    page: 1,
  },
};

const A_WEEK = 7 * 86_400;

const QUEUE_METRICS: Record<string, Questions["queueMetrics"][0]> = {
  "a week of one queue, by minute": {
    bucketDuration: "minute",
    lastSeconds: A_WEEK,
    queue: "process_torrent_batch",
  },
  "since the beginning, by day": { bucketDuration: "day", lastSeconds: null, queue: null },
};

const TORRENT_METRICS: Record<string, Questions["torrentMetrics"][0]> = {
  "a week by day": { bucketDuration: "day", lastSeconds: A_WEEK, source: null },
  "a week of one source, by hour": { bucketDuration: "hour", lastSeconds: A_WEEK, source: "b" },
};

const FILES: Record<string, Questions["searchFiles"][0]> = {
  "by size": {
    limit: 20,
    order: { descending: true, field: "size" },
    page: 1,
    query: ".mkv",
    size: {},
  },
  "by the seeders of the torrent, second page": {
    limit: 1,
    order: { descending: true, field: "seeders" },
    page: 2,
    query: ".mkv",
    size: {},
  },
  // The index of paths takes nothing that is so short, so the index of files answers. The recorded one
  // shows 8 files at most.
  "by two letters and size, by path": {
    limit: 5,
    order: { descending: false, field: "path" },
    page: 1,
    query: "a/",
    size: { max: 1000, min: 1 },
  },
  nothing: {
    limit: 20,
    order: { descending: true, field: "size" },
    page: 1,
    query: "no such file",
    size: {},
  },
};

const PATHS: Record<string, Questions["pathGroups"][0]> = {
  all: { limit: 20, page: 1, path: ".mkv" },
  nothing: { limit: 20, page: 1, path: "no such path" },
  "second page": { limit: 1, page: 2, path: ".mkv" },
};

const PREFIXES: Record<string, Questions["suggestPaths"][0]> = {
  "a folder": { limit: 8, prefix: "a/1" },
  nothing: { limit: 8, prefix: "no such path" },
};

const ASKED: Record<string, (client: Client) => Promise<unknown>> = {
  "all jobs, counted": (client) => client.ask("countJobs", null),
  "all torrents, counted": (client) => client.ask("countTorrents", null),
  "files: a film with several": (client) =>
    client.ask("torrentFiles", { infoHash: infoHash("0c"), limit: 1000 }),
  "files: one of several": (client) =>
    client.ask("torrentFiles", { infoHash: infoHash("0c"), limit: 1 }),
  "files: too many": (client) =>
    client.ask("torrentFiles", { infoHash: infoHash("05"), limit: 1000 }),
  health: (client) => client.ask("health", null),
  "torrent: nobody has it": (client) => client.ask("torrent", { infoHash: infoHash("ff") }),
  ...Object.fromEntries(
    Object.entries(TORRENTS).map(([name, byte]) => [
      `torrent: ${name}`,
      (client: Client) => client.ask("torrent", { infoHash: infoHash(byte) }),
    ]),
  ),
  ...Object.fromEntries(
    Object.entries(JOBS).map(([name, asked]) => [
      `jobs: ${name}`,
      (client: Client) => client.ask("jobs", asked),
    ]),
  ),
  ...Object.fromEntries(
    Object.entries(FILES).map(([name, asked]) => [
      `found files: ${name}`,
      // Without the total: Go's is that of the torrents, and the JSON API's is that of the files.
      async (client: Client) => {
        const { hasNextPage, items, moreMatch } = await client.ask("searchFiles", asked);

        return { hasNextPage, items, moreMatch };
      },
    ]),
  ),
  ...Object.fromEntries(
    Object.entries(PATHS).map(([name, asked]) => [
      `found paths: ${name}`,
      (client: Client) => client.ask("pathGroups", asked),
    ]),
  ),
  ...Object.fromEntries(
    Object.entries(PREFIXES).map(([name, asked]) => [
      `suggested paths: ${name}`,
      (client: Client) => client.ask("suggestPaths", asked),
    ]),
  ),
  ...Object.fromEntries(
    Object.entries(QUEUE_METRICS).map(([name, asked]) => [
      `queue metrics: ${name}`,
      (client: Client) => client.ask("queueMetrics", asked),
    ]),
  ),
  ...Object.fromEntries(
    Object.entries(TORRENT_METRICS).map(([name, asked]) => [
      `torrent metrics: ${name}`,
      (client: Client) => client.ask("torrentMetrics", asked),
    ]),
  ),
  ...Object.fromEntries(
    Object.entries(TAGS).map(([name, [exclude, prefix]]) => [
      `tags: ${name}`,
      (client: Client) => client.ask("suggestTags", { exclude, prefix }),
    ]),
  ),
  version: (client) => client.ask("version", null),
  ...Object.fromEntries(
    Object.keys(ADDRESSES).map((name) => [
      `search: ${name}`,
      (client: Client) => client.ask("searchTorrents", search(name)),
    ]),
  ),
};

/** The request that the client sends for a question. */
async function requestOf(api: Api, ask: (client: Client) => Promise<unknown>) {
  const send = vi.fn<(path: string, init: RequestInit) => Promise<Response>>(() =>
    Promise.resolve(new Response("")),
  );
  await ask(createClient(choose(api, null).choice, "", send)).catch(() => undefined);
  const [path, init] = send.mock.calls[0] ?? [];

  return request(path, init);
}

function request(path: string, init?: RequestInit) {
  return {
    body: init?.body ? (JSON.parse(init.body as string) as unknown) : null,
    method: init?.method,
    path,
  };
}

const clientWith = (api: Api, { body, status }: Answer) =>
  createClient(choose(api, null).choice, "", () =>
    Promise.resolve(
      new Response(typeof body === "string" ? body : JSON.stringify(body), { status }),
    ),
  );

// Both queue questions use the same path. The body tells them apart.
const SELECTED = [
  "torrent: a film with several files",
  "files: a film with several",
  "jobs: the newest",
  "all jobs, counted",
] as const;
const UNSELECTED = ["health", "version"] as const;

function useMixedPage(again: number) {
  const infoHashOfFilm = infoHash(TORRENTS["a film with several files"]);
  const results = [
    useQuestion("torrent", { infoHash: infoHashOfFilm }, { again }),
    useQuestion("torrentFiles", { infoHash: infoHashOfFilm, limit: 1000 }, { again }),
    useQuestion("jobs", JOBS["the newest"], { again }),
    useQuestion("countJobs", null, { again }),
    useQuestion("health", null, { again }),
    useQuestion("version", null, { again }),
  ];

  return results.every((result) => result.isSuccess);
}

it("keeps the four JSON reads until a new page puts them back on GraphQL", async () => {
  const tag = document.createElement("meta");
  tag.name = "bitmagnet-api";
  tag.content = "graphql json=torrent,torrentFiles,jobs,countJobs";
  document.head.append(tag);

  const replies = new Map<string, Answer>();
  for (const name of [...SELECTED, ...UNSELECTED]) {
    for (const api of ["graphql", "json"] as const) {
      replies.set(JSON.stringify(pairedRequests[name][api]), answers[name][api]);
    }
  }

  const sent: ReturnType<typeof request>[] = [];
  vi.stubGlobal("fetch", (url: string, init: RequestInit) => {
    const asked = request(new URL(url).pathname, init);
    sent.push(asked);
    const answer = replies.get(JSON.stringify(asked));

    return Promise.resolve(
      answer
        ? Response.json(answer.body, { status: answer.status })
        : new Response("", { status: 400 }),
    );
  });

  async function check(page: { current: boolean }, selected: Api) {
    const expected = [
      ...SELECTED.map((name) => pairedRequests[name][selected]),
      ...UNSELECTED.map((name) => pairedRequests[name].graphql),
    ];
    await waitFor(() => expect(sent.length).toBeGreaterThanOrEqual(expected.length));
    expect(sent).toEqual(expect.arrayContaining(expected));
    await waitFor(() => expect(page.current).toBe(true));
    expect(sent).toHaveLength(expected.length);
    sent.length = 0;
  }

  try {
    const open = () => renderHook(useMixedPage, { initialProps: 0, wrapper: ApiProvider });
    const first = open();
    await check(first.result, "json");
    tag.content = "graphql";
    first.rerender(1);
    await check(first.result, "json");
    first.unmount();
    await check(open().result, "graphql");
  } finally {
    tag.remove();
    vi.unstubAllGlobals();
  }
});

describe("the two servers", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("asks Go for the count without picking an arbitrary torrent", async () => {
    const { body } = await requestOf("graphql", ASKED["all torrents, counted"]);
    const fields: string[] = [];

    visit(parse((body as { query: string }).query), {
      Field({ name }) {
        fields.push(name.value);
      },
    });

    expect(fields.sort()).toEqual([
      "search",
      "torrentContent",
      "totalCount",
      "totalCountIsEstimate",
    ]);
    expect(
      await clientWith("graphql", answers["all torrents, counted"].graphql).ask(
        "countTorrents",
        null,
      ),
    ).toEqual({
      count: 13,
      isEstimate: false,
    });
  });

  it("are asked what was recorded", async () => {
    // The app counts back from now, and `recorded.rs` tells the servers that this is where it ends.
    vi.useFakeTimers({ now: new Date("2024-03-03T00:00:00Z"), toFake: ["Date"] });
    const requests = Object.fromEntries(
      await Promise.all(
        Object.entries(ASKED).map(async ([name, ask]) => [
          name,
          { graphql: await requestOf("graphql", ask), json: await requestOf("json", ask) },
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
      const fromGo = await ask(clientWith("graphql", go));

      expect(await ask(clientWith("json", rust))).toEqual(fromGo);
      expect(fromGo).toBeDefined();
    },
  );

  it("each say which version they are", async () => {
    const { graphql: go, json: rust } = answers["version"];

    // Nobody gave this build of Go a tag.
    expect(await clientWith("graphql", go).ask("version", null)).toBe("");
    expect(await clientWith("json", rust).ask("version", null)).toBe("v0-rust");
  });

  // Two servers that find nothing agree on little.
  it("have found something", async () => {
    const found = await Promise.all(
      Object.keys(ADDRESSES).map(async (name) => {
        const page = await clientWith("json", answers[`search: ${name}`].json).ask(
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
    ["graphql" as const, fromTheOtherServer.graphql],
    ["json" as const, fromTheOtherServer.json],
  ])("tell the app when they are not the one it was made for: %s", async (api, answer) => {
    const client = clientWith(api, answer);

    await expect(client.ask("version", null)).rejects.toMatchObject({ reason: "other_server" });
    expect(client.endOfPage()).toBe("other_server");
  });
});
