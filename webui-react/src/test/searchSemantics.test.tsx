import { createMemoryHistory, RouterProvider } from "@tanstack/react-router";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import "../i18n/i18n";
import { choose } from "../api/choose";
import { createClient } from "../api/client";
import type { components } from "../api/generated/openapi";
import type { TorrentSearch } from "../api/types";
import { createAppRouter } from "../appRouter";
import { AppProviders } from "../providers/AppProviders";
import { MAX_PARTIAL_PAGE_RETRIES } from "../routes/searchPagination";
import { searchAnswer, versionAnswer } from "./goAnswers";
import { startGoServer } from "./goServer";

type SearchAnswer = components["schemas"]["TorrentSearchAnswer"];
type SearchRequest = components["schemas"]["TorrentSearchRequest"];
type Fallback = components["schemas"]["Fallback"];

const BASE_SEARCH: TorrentSearch = {
  facets: ["content_type"],
  filters: {},
  limit: 20,
  noCache: false,
  order: { descending: true, field: "relevance" },
  page: 1,
  query: "matrix",
};

function makeItem(title: string, hexByte: string): SearchAnswer["items"][number] {
  const infoHash = hexByte.repeat(20);

  return {
    contentType: "movie",
    dhtFirstSeenAt: "2026-07-01T10:00:00Z",
    dhtLastSeenAt: "2026-07-10T10:00:00Z",
    dhtSeenCount: 5,
    id: `id-${hexByte}`,
    infoHash,
    leechers: 2,
    publishedAt: "2026-07-10T10:00:00Z",
    seeders: 12,
    title,
    torrent: {
      createdAt: "2026-07-10T10:00:00.000000Z",
      fileExtensions: ["mkv"],
      filesCount: 1,
      magnetUri: `magnet:?xt=urn:btih:${infoHash}`,
      name: `${title}.mkv`,
      singleFile: true,
      size: 1_500_000_000,
    },
  };
}

function makeSearchAnswer(overrides: Partial<SearchAnswer> = {}): SearchAnswer {
  const items = overrides.items ?? [makeItem("Default Matrix Torrent", "aa")];

  return {
    backend: "path_index",
    facets: {
      contentType: items.length
        ? [{ count: items.length, isEstimate: false, label: "Movie", value: "movie" }]
        : [],
    },
    hasNextPage: false,
    incomplete: [],
    items,
    total: { count: items.length, isEstimate: false },
    ...overrides,
  };
}

function stubJsonSearchServer(
  handler: (request: SearchRequest, callIndex: number) => SearchAnswer,
) {
  const requests: SearchRequest[] = [];
  window.localStorage.setItem("bitmagnet-api", "json");

  vi.stubGlobal("fetch", (url: string | URL, init?: RequestInit) => {
    const path = new URL(url).pathname;

    if (path === "/api/version") {
      return Promise.resolve(Response.json({ version: "v0.0.0-test" }));
    }

    if (path === "/api/torrents/search") {
      const parsed = JSON.parse(typeof init?.body === "string" ? init.body : "{}") as SearchRequest;
      const callIndex = requests.push(parsed) - 1;

      return Promise.resolve(Response.json(handler(parsed, callIndex)));
    }

    return Promise.resolve(
      Response.json(
        { error: { code: "internal", message: `Unexpected path ${path}`, temporary: false } },
        { status: 500 },
      ),
    );
  });

  return requests;
}

async function openSearchPage(initialEntry: string) {
  const router = createAppRouter({
    history: createMemoryHistory({ initialEntries: [initialEntry] }),
  });

  await router.load();
  render(
    <AppProviders>
      <RouterProvider router={router} />
    </AppProviders>,
  );

  return router;
}

afterEach(() => {
  window.localStorage.clear();
  vi.unstubAllGlobals();
});

describe("React JSON search adapter metadata preservation (#780)", () => {
  it("preserves backend, fallback, and incomplete distinctly for otherwise identical replies", async () => {
    const sharedItems = [makeItem("Same Result Row", "11")];
    const pathIndexReply = makeSearchAnswer({
      backend: "path_index",
      hasNextPage: false,
      incomplete: [],
      items: sharedItems,
    });
    const pgFallbackReply = makeSearchAnswer({
      backend: "postgresql",
      fallback: "index_timed_out",
      hasNextPage: false,
      incomplete: [],
      items: sharedItems,
    });
    const timedPartialReply = makeSearchAnswer({
      backend: "path_index",
      hasNextPage: false,
      incomplete: ["time"],
      items: sharedItems,
    });

    const replies = [pathIndexReply, pgFallbackReply, timedPartialReply];
    const sentBodies: Record<string, unknown>[] = [];
    const send = vi.fn<(url: string, init: RequestInit) => Promise<Response>>((_url, init) => {
      sentBodies.push(
        JSON.parse(typeof init.body === "string" ? init.body : "{}") as Record<string, unknown>,
      );

      return Promise.resolve(Response.json(replies.shift()));
    });
    const client = createClient(choose("json", null).choice, "http://server", send);

    const pathPage = await client.ask("searchTorrents", BASE_SEARCH);
    const fallbackPage = await client.ask("searchTorrents", BASE_SEARCH);
    const partialPage = await client.ask("searchTorrents", BASE_SEARCH);

    // Regression: these three replies must NOT collapse into the same client-visible value.
    expect(pathPage).not.toEqual(fallbackPage);
    expect(pathPage).not.toEqual(partialPage);
    expect(fallbackPage).not.toEqual(partialPage);

    expect(pathPage).toMatchObject({
      backend: "path_index",
      fallback: null,
      hasNextPage: false,
      incomplete: [],
    });
    expect(fallbackPage).toMatchObject({
      backend: "postgresql",
      fallback: "index_timed_out",
      hasNextPage: false,
      incomplete: [],
    });
    expect(partialPage).toMatchObject({
      backend: "path_index",
      fallback: null,
      hasNextPage: false,
      incomplete: ["time"],
    });

    // Backend selection remains strictly with the server.
    for (const body of sentBodies) {
      expect(body).not.toHaveProperty("backend");
      expect(body).not.toHaveProperty("fallback");
    }
  });

  it("rejects malformed JSON search replies that drop backend or incomplete metadata", async () => {
    const missingBackend = {
      facets: {},
      hasNextPage: false,
      incomplete: [],
      items: [],
      total: { count: 0, isEstimate: false },
    };
    const send = vi.fn(() => Promise.resolve(Response.json(missingBackend)));
    const client = createClient(choose("json", null).choice, "http://server", send);

    await expect(client.ask("searchTorrents", BASE_SEARCH)).rejects.toMatchObject({
      reason: "unclear",
    });
  });
});

describe("mounted SearchPage backend and partial-page semantics (#780)", () => {
  it("coherently restarts at page 1 without presenting mixed items when page 2 switches from path index to PostgreSQL fallback", async () => {
    const observedMixedTitles: string[] = [];
    const observer = new MutationObserver(() => {
      if (document.body.textContent?.includes("Mixed PG Page 2 Item")) {
        observedMixedTitles.push("Mixed PG Page 2 Item");
      }
    });
    observer.observe(document.body, { characterData: true, childList: true, subtree: true });

    try {
      const requests = stubJsonSearchServer((request, callIndex) => {
        // Call 0: page 1 served by path_index
        if (callIndex === 0) {
          expect(request.page).toBe(1);

          return makeSearchAnswer({
            backend: "path_index",
            hasNextPage: true,
            items: [makeItem("Path Index Page 1 Item", "01")],
          });
        }

        // Call 1: page 2 falls back to PostgreSQL -> backend mismatch!
        if (callIndex === 1) {
          expect(request.page).toBe(2);

          return makeSearchAnswer({
            backend: "postgresql",
            fallback: "index_timed_out",
            hasNextPage: true,
            items: [makeItem("Mixed PG Page 2 Item", "02")],
          });
        }

        // Call 2: coherent automatic restart fetches fresh page 1 from PostgreSQL
        if (callIndex === 2) {
          expect(request.page).toBe(1);

          return makeSearchAnswer({
            backend: "postgresql",
            fallback: "index_timed_out",
            hasNextPage: true,
            items: [makeItem("Coherent PG Page 1 Item", "03")],
          });
        }

        // Call 3: subsequent Next on PostgreSQL pages coherently without restarting
        expect(request.page).toBe(2);

        return makeSearchAnswer({
          backend: "postgresql",
          fallback: "index_timed_out",
          hasNextPage: false,
          items: [makeItem("Coherent PG Page 2 Item", "04")],
        });
      });

      const router = await openSearchPage("/app/?query=matrix");

      await screen.findByRole("link", { name: "Path Index Page 1 Item" });
      fireEvent.click(screen.getByRole("button", { name: "Next" }));

      // Coherently restarted at page 1 on PostgreSQL without showing Mixed PG Page 2 Item.
      await screen.findByRole("link", { name: "Coherent PG Page 1 Item" });
      expect(observedMixedTitles).toEqual([]);
      expect(screen.queryByRole("link", { name: "Mixed PG Page 2 Item" })).toBeNull();
      expect(router.latestLocation.search).toEqual({ query: "matrix" });
      expect(requests.map((req) => req.page)).toEqual([1, 2, 1]);

      // Communicates both the coherent restart and the fallback reason.
      screen.getByText(
        /Search switched from Path index to PostgreSQL while paging, so results restarted from page 1/,
      );
      screen.getByText(/The path index timed out\. PostgreSQL answered instead/);

      // Ensure no restart loop occurs when idling.
      await waitFor(() => expect(requests).toHaveLength(3));

      // Stable paging on PostgreSQL now advances normally to page 2.
      fireEvent.click(screen.getByRole("button", { name: "Next" }));
      await screen.findByRole("link", { name: "Coherent PG Page 2 Item" });
      expect(router.latestLocation.search).toEqual({ page: 2, query: "matrix" });
      expect(requests.map((req) => req.page)).toEqual([1, 2, 1, 2]);
      expect(screen.getByRole<HTMLButtonElement>("button", { name: "Next" }).disabled).toBe(true);
    } finally {
      observer.disconnect();
    }
  });

  it("bounds automatic restarts on a flapping backend and offers manual restart without looping", async () => {
    const observedFlappedPage2: string[] = [];
    const observer = new MutationObserver(() => {
      if (document.body.textContent?.includes("Flapped Mixed Page 2")) {
        observedFlappedPage2.push("Flapped Mixed Page 2");
      }
    });
    observer.observe(document.body, { characterData: true, childList: true, subtree: true });

    try {
      const requests = stubJsonSearchServer((request, callIndex) => {
        if (callIndex === 0) {
          return makeSearchAnswer({
            backend: "path_index",
            hasNextPage: true,
            items: [makeItem("Flap Page 1 First", "10")],
          });
        }

        if (callIndex === 1) {
          return makeSearchAnswer({
            backend: "postgresql",
            fallback: "index_unavailable",
            hasNextPage: true,
            items: [makeItem("Flapped Mixed Page 2", "11")],
          });
        }

        if (callIndex === 2) {
          // Restarted page 1 returns on path_index again (flapping server).
          return makeSearchAnswer({
            backend: "path_index",
            hasNextPage: true,
            items: [makeItem("Flap Page 1 Second", "12")],
          });
        }

        if (callIndex === 3) {
          // Next page 2 flaps to PostgreSQL again after the auto-restart budget is spent.
          return makeSearchAnswer({
            backend: "postgresql",
            fallback: "index_unavailable",
            hasNextPage: true,
            items: [makeItem("Flapped Mixed Page 2", "13")],
          });
        }

        expect(request.page).toBe(1);

        return makeSearchAnswer({
          backend: "postgresql",
          fallback: "index_unavailable",
          hasNextPage: false,
          items: [makeItem("Manual Restart Page 1", "14")],
        });
      });

      await openSearchPage("/app/?query=matrix");
      await screen.findByRole("link", { name: "Flap Page 1 First" });

      // First backend switch auto-restarts once to page 1.
      fireEvent.click(screen.getByRole("button", { name: "Next" }));
      await screen.findByRole("link", { name: "Flap Page 1 Second" });
      expect(requests.map((req) => req.page)).toEqual([1, 2, 1]);

      // Second backend switch does NOT auto-loop and withholds mixed page 2 items.
      fireEvent.click(screen.getByRole("button", { name: "Next" }));
      await screen.findByText(/Search switched from Path index to PostgreSQL again while paging/);
      expect(observedFlappedPage2).toEqual([]);
      expect(screen.queryByRole("link", { name: "Flapped Mixed Page 2" })).toBeNull();
      expect(requests.map((req) => req.page)).toEqual([1, 2, 1, 2]);

      // User can explicitly restart from page 1.
      fireEvent.click(screen.getByRole("button", { name: "Restart from page 1" }));
      await screen.findByRole("link", { name: "Manual Restart Page 1" });
      expect(requests.map((req) => req.page)).toEqual([1, 2, 1, 2, 1]);
    } finally {
      observer.disconnect();
    }
  });

  it("communicates uncertainty and offers bounded retries for a timed partial page with hasNextPage: false", async () => {
    const requests = stubJsonSearchServer(() =>
      makeSearchAnswer({
        backend: "path_index",
        hasNextPage: false,
        incomplete: ["time"],
        items: [makeItem("Partial Match", "21")],
      }),
    );

    await openSearchPage("/app/?query=matrix");
    await screen.findByRole("link", { name: "Partial Match" });

    expect(screen.getByRole<HTMLButtonElement>("button", { name: "Next" }).disabled).toBe(true);
    screen.getByText(/This search hit its time limit before finishing/);

    for (let attempt = 0; attempt < MAX_PARTIAL_PAGE_RETRIES; attempt += 1) {
      const retryButton = await screen.findByRole<HTMLButtonElement>("button", {
        name: "Retry page",
      });
      await waitFor(() => expect(retryButton.disabled).toBe(false));
      fireEvent.click(retryButton);
      await waitFor(() => expect(requests).toHaveLength(attempt + 2));
    }

    // Retry budget is exhausted: no retry button left and guidance is shown.
    await screen.findByText(/Retry limit reached for this timed-out page/);
    expect(screen.queryByRole("button", { name: "Retry page" })).toBeNull();
    expect(requests).toHaveLength(1 + MAX_PARTIAL_PAGE_RETRIES);
  });

  it("recovers normally when retrying a timed partial page returns a complete page", async () => {
    const requests = stubJsonSearchServer((_request, callIndex) =>
      callIndex === 0
        ? makeSearchAnswer({
            backend: "path_index",
            hasNextPage: false,
            incomplete: ["time"],
            items: [makeItem("Partial Before Retry", "31")],
          })
        : makeSearchAnswer({
            backend: "path_index",
            hasNextPage: true,
            incomplete: [],
            items: [makeItem("Complete After Retry", "32")],
          }),
    );

    await openSearchPage("/app/?query=matrix");
    await screen.findByRole("link", { name: "Partial Before Retry" });

    fireEvent.click(screen.getByRole("button", { name: "Retry page" }));

    await screen.findByRole("link", { name: "Complete After Retry" });
    expect(requests).toHaveLength(2);
    expect(screen.queryByText(/This search hit its time limit before finishing/)).toBeNull();
    expect(screen.getByRole<HTMLButtonElement>("button", { name: "Next" }).disabled).toBe(false);
  });

  it("ends pagination normally on a complete final page with no uncertainty or fallback notice", async () => {
    stubJsonSearchServer(() =>
      makeSearchAnswer({
        backend: "path_index",
        hasNextPage: false,
        incomplete: [],
        items: [makeItem("Complete Final Item", "41")],
      }),
    );

    await openSearchPage("/app/?query=matrix");
    await screen.findByRole("link", { name: "Complete Final Item" });

    expect(screen.getByRole<HTMLButtonElement>("button", { name: "Next" }).disabled).toBe(true);
    expect(screen.queryByText(/This search hit its time limit/)).toBeNull();
    expect(screen.queryByRole("button", { name: "Retry page" })).toBeNull();
    expect(screen.queryByText(/PostgreSQL answered instead/)).toBeNull();
  });

  it.each<[Fallback, RegExp]>([
    ["index_unavailable", /The path index is unavailable/],
    ["index_behind", /The path index is too far behind the database/],
    ["index_failed", /The path index returned an error/],
    ["index_timed_out", /The path index timed out/],
    ["candidates_unreadable", /PostgreSQL could not read the path index matches/],
  ])(
    "preserves meaningful fallback information even on an empty page: %s",
    async (fallback, text) => {
      stubJsonSearchServer(() =>
        makeSearchAnswer({
          backend: "postgresql",
          fallback,
          hasNextPage: false,
          incomplete: [],
          items: [],
        }),
      );

      await openSearchPage("/app/?query=matrix");
      await screen.findByRole("heading", { name: "No matching torrents" });
      screen.getByText(text);
      screen.getByText(/an empty or shorter list does not mean nothing matches/);
    },
  );

  it("keeps stable-backend JSON paging and Go-backed paging working without spurious restarts", async () => {
    const requests = stubJsonSearchServer((request) =>
      request.page === 1
        ? makeSearchAnswer({
            backend: "path_index",
            hasNextPage: true,
            items: [makeItem("Stable Page 1", "51")],
          })
        : makeSearchAnswer({
            backend: "path_index",
            hasNextPage: false,
            items: [makeItem("Stable Page 2", "52")],
          }),
    );

    const router = await openSearchPage("/app/?query=matrix");
    await screen.findByRole("link", { name: "Stable Page 1" });

    fireEvent.click(screen.getByRole("button", { name: "Next" }));
    await screen.findByRole("link", { name: "Stable Page 2" });
    expect(router.latestLocation.search).toEqual({ page: 2, query: "matrix" });
    expect(requests.map((req) => req.page)).toEqual([1, 2]);
    expect(screen.queryByText(/restarted from page 1/i)).toBeNull();
  });

  it("preserves the existing Go-backed UI paging path", async () => {
    const go = startGoServer({
      TorrentContentSearch: (variables) => ({
        torrentContent: {
          search: {
            ...searchAnswer.torrentContent.search,
            hasNextPage: variables["page"] === 1,
            items: [
              {
                ...searchAnswer.torrentContent.search.items[0],
                title: `Go Page ${String(variables["page"])}`,
              },
            ],
          },
        },
      }),
      Version: versionAnswer,
    });

    const router = await openSearchPage("/app/?query=matrix");
    await screen.findByRole("link", { name: "Go Page 1" });

    fireEvent.click(screen.getByRole("button", { name: "Next" }));
    await screen.findByRole("link", { name: "Go Page 2" });
    expect(router.latestLocation.search).toEqual({ page: 2, query: "matrix" });
    expect(go.asked("TorrentContentSearch").map((v) => v["page"])).toEqual([1, 2]);
    expect(screen.getByRole<HTMLButtonElement>("button", { name: "Next" }).disabled).toBe(true);
    expect(screen.queryByText(/This search hit its time limit/)).toBeNull();
    expect(screen.queryByText(/PostgreSQL answered instead/)).toBeNull();
  });
});
