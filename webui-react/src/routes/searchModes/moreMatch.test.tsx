import { createMemoryHistory, RouterProvider } from "@tanstack/react-router";
import { render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import "../../i18n/i18n";
import { createAppRouter } from "../../appRouter";
import { AppProviders } from "../../providers/AppProviders";
import { startJsonServer } from "../../test/jsonServer";

const HINT = /There can be more matches than are shown here/;

type Found = { hasNextPage: boolean; incomplete: "time"[]; moreMatch: boolean };

const ALL: Found = { hasNextPage: false, incomplete: [], moreMatch: false };

async function open(page: string, found: Found) {
  startJsonServer({
    "/api/files/paths/search": {
      ...found,
      items: [{ infoHashes: ["aa".repeat(20)], path: "movies/one.mkv" }],
    },
    "/api/files/paths/suggest": { incomplete: [], suggestions: [] },
    "/api/files/search": {
      ...found,
      backend: "file_index",
      items: [],
      total: { count: 10_000, isEstimate: true },
    },
    "/api/version": { version: "v0.0.0-test" },
  });
  const router = createAppRouter({ history: createMemoryHistory({ initialEntries: [page] }) });
  await router.load();
  render(
    <AppProviders>
      <RouterProvider router={router} />
    </AppProviders>,
  );

  return screen.findByRole<HTMLButtonElement>("button", { name: "Next" });
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe.each([
  ["files", "/app/?mode=files&query=one"],
  ["paths", "/app/?mode=paths&query=movies"],
])("a search for %s says that more can match", (_, page) => {
  it("on the last page that can be shown", async () => {
    const next = await open(page, { ...ALL, moreMatch: true });

    expect(next.disabled).toBe(true);
    screen.getByText(HINT);
  });

  it("if there was no time for a part", async () => {
    await open(page, { ...ALL, incomplete: ["time"] });

    screen.getByText(HINT);
  });

  it("but not while there is a next page", async () => {
    const next = await open(page, { ...ALL, hasNextPage: true, moreMatch: true });

    expect(next.disabled).toBe(false);
    expect(screen.queryByText(HINT)).toBeNull();
  });

  it("but not if that was all", async () => {
    await open(page, ALL);

    expect(screen.queryByText(HINT)).toBeNull();
  });
});
