import { fireEvent, render, screen, within } from "@testing-library/react";
import { createMemoryHistory, RouterProvider } from "@tanstack/react-router";
import { beforeEach, describe, expect, it } from "vitest";

import "../i18n/i18n";
import { createAppRouter } from "../appRouter";
import type { TorrentContentSearchQuery } from "../graphql/generated/graphql";
import { AppProviders } from "../providers/AppProviders";
import { addSavedSearch } from "../searches/savedSearches";
import { formatViolations, runAxe } from "../test/axe";
import {
  INFO_HASH,
  emptySearchAnswer,
  healthAnswer,
  queueJobsAnswer,
  queueMetricsAnswer,
  searchAnswer,
  torrentDetailAnswer,
  torrentFilesAnswer,
  torrentMetricsAnswer,
  versionAnswer,
} from "../test/goAnswers";
import { startGoServer } from "../test/goServer";

const RECENT_SEARCHES_STORAGE_KEY = "bitmagnet-recent-searches";
const SAVED_SEARCHES_STORAGE_KEY = "bitmagnet-saved-searches";

let torrentSearchResponse: TorrentContentSearchQuery = searchAnswer;

async function renderAt(initialEntry: string) {
  const router = createAppRouter({
    history: createMemoryHistory({ initialEntries: [initialEntry] }),
  });

  await router.load();

  render(
    <AppProviders>
      <RouterProvider router={router} />
    </AppProviders>,
  );
}

async function expectNoSeriousOrCriticalViolations() {
  const violations = await runAxe(document.body);

  expect(violations, formatViolations(violations)).toEqual([]);
}

describe("page accessibility", () => {
  beforeEach(() => {
    window.__BITMAGNET_FLAGS__ = undefined;
    torrentSearchResponse = searchAnswer;
    window.dispatchEvent(
      new StorageEvent("storage", {
        key: SAVED_SEARCHES_STORAGE_KEY,
      }),
    );
    window.dispatchEvent(
      new StorageEvent("storage", {
        key: RECENT_SEARCHES_STORAGE_KEY,
      }),
    );
    startGoServer({
      HealthCheck: healthAnswer,
      QueueJobs: queueJobsAnswer,
      QueueMetrics: queueMetricsAnswer,
      TorrentContentSearch: () => torrentSearchResponse,
      TorrentDetail: torrentDetailAnswer,
      TorrentFiles: torrentFilesAnswer,
      TorrentMetrics: torrentMetricsAnswer,
      Version: versionAnswer,
    });
  });

  it(
    "has no serious or critical violations on search results with filters open",
    async () => {
      await renderAt("/app/?content_type=movie&query=accessibility");

      expect(
        await screen.findByRole("link", { name: "Accessibility Demo Torrent" }),
      ).toBeTruthy();

      // The filters panel is a native <details>/<summary> disclosure. jsdom
      // does not toggle <details> on summary click, so open it directly —
      // otherwise the panel content never enters the accessibility tree.
      const filtersSummary = Array.from(
        document.querySelectorAll("details > summary"),
      ).find((el) => el.textContent?.startsWith("Filters"));
      expect(filtersSummary).toBeTruthy();
      const filtersDetails = filtersSummary!.closest("details")!;
      filtersDetails.open = true;
      fireEvent(filtersDetails, new Event("toggle"));

      // Each facet group is a nested <details>/<summary> — open them directly
      // (jsdom does not toggle <details> on click).
      for (const facetName of [
        "File type",
        "Genre",
        "Language",
        "Torrent source",
        "Torrent tag",
        "Video resolution",
        "Video source",
      ]) {
        const facetSummary = Array.from(
          filtersDetails.querySelectorAll("details > summary"),
        ).find((el) => el.textContent?.includes(facetName));
        expect(facetSummary, `facet group ${facetName}`).toBeTruthy();
        const facetDetails = facetSummary!.closest("details")!;
        facetDetails.open = true;
        fireEvent(facetDetails, new Event("toggle"));
      }

      expect(await screen.findByRole("checkbox", { name: /^Science fiction/ })).toBeTruthy();
      expect(screen.getByRole("checkbox", { name: /^English/ })).toBeTruthy();

      await expectNoSeriousOrCriticalViolations();
    },
  );

  it(
    "has no serious or critical violations with active-filter chips visible",
    async () => {
      await renderAt(
        "/app/?content_type=movie&genre=science-fiction&published_at=7d&query=accessibility",
      );

      expect(await screen.findByRole("group", { name: "Filters applied" })).toBeTruthy();
      expect(
        screen.getByRole("button", { name: "Remove Genre: science-fiction filter" }),
      ).toBeTruthy();

      await expectNoSeriousOrCriticalViolations();
    },
  );

  it(
    "has no serious or critical violations in the helpful zero-result state",
    async () => {
      torrentSearchResponse = emptySearchAnswer;
      await renderAt(
        "/app/?content_type=movie&query=%22Missing.Torrent-2026%21%21%21%22",
      );

      expect(
        await screen.findByRole("heading", { level: 1, name: "No matching torrents" }),
      ).toBeTruthy();
      expect(screen.getByRole("button", { name: "Clear filters and retry" })).toBeTruthy();
      expect(
        screen.getByRole("button", {
          name: "Search instead for “Missing Torrent 2026”",
        }),
      ).toBeTruthy();

      await expectNoSeriousOrCriticalViolations();
    },
  );

  it(
    "has no serious or critical violations on a populated torrent detail",
    async () => {
      await renderAt(`/app/torrents/${INFO_HASH}`);

      expect(
        await screen.findByRole("heading", { level: 1, name: "Accessibility Demo Torrent" }),
      ).toBeTruthy();
      expect(await screen.findByText("Accessibility.Demo.2026/movie.mkv")).toBeTruthy();
      expect(screen.getByRole("button", { name: "Copy" })).toBeTruthy();
      expect(screen.getByRole("button", { name: "Copy hash" })).toBeTruthy();

      await expectNoSeriousOrCriticalViolations();
    },
  );

  it(
    "has no serious or critical violations on the dashboard",
    async () => {
      await renderAt("/app/dashboard");

      expect(await screen.findByRole("heading", { level: 1, name: "Dashboard" })).toBeTruthy();
      expect(await screen.findByRole("heading", { name: "Queue throughput" })).toBeTruthy();
      expect(await screen.findByRole("heading", { name: "Torrent throughput" })).toBeTruthy();

      await expectNoSeriousOrCriticalViolations();
    },
  );

  it(
    "has no serious or critical violations on queue jobs and administration",
    async () => {
      await renderAt("/app/queue");

      expect(await screen.findByRole("heading", { level: 1, name: "Queue" })).toBeTruthy();
      expect(await screen.findByRole("heading", { name: "Jobs" })).toBeTruthy();
      expect(await screen.findByRole("heading", { name: "Admin" })).toBeTruthy();
      expect(await screen.findByText("job-accessibility-1")).toBeTruthy();

      await expectNoSeriousOrCriticalViolations();
    },
  );

  it(
    "has no serious or critical violations in the open command palette",
    async () => {
      await renderAt("/app/");
      await screen.findByLabelText("Search torrents");

      fireEvent.keyDown(document.body, { key: "k", metaKey: true });

      const input = await screen.findByRole("combobox", { name: "Command palette" });
      const listbox = screen.getByRole("listbox");

      expect(input.getAttribute("aria-controls")).toBe(listbox.id);
      expect(within(listbox).getAllByRole("option").length).toBeGreaterThan(0);

      await expectNoSeriousOrCriticalViolations();
    },
  );

  it(
    "has no serious or critical violations with saved-search surfaces open",
    async () => {
      addSavedSearch("Accessibility favourites", {
        content_type: "movie",
        query: "accessibility",
      });
      await renderAt("/app/?query=accessibility");
      await screen.findByLabelText("Search torrents");

      // The trigger is a native <details>/<summary> disclosure. jsdom does not
      // toggle <details> on summary click, so open it directly — otherwise the
      // menu content never enters the accessibility tree.
      const savedSearchesSummary = Array.from(
        document.querySelectorAll("details > summary"),
      ).find((el) => el.textContent?.includes("Saved searches"));
      expect(savedSearchesSummary).toBeTruthy();
      const savedSearchesDetails = savedSearchesSummary!.closest("details")!;
      savedSearchesDetails.open = true;
      fireEvent(savedSearchesDetails, new Event("toggle"));
      expect(
        await screen.findByRole("button", { name: "Accessibility favourites" }),
      ).toBeTruthy();

      fireEvent.click(screen.getByRole("button", { name: "Save search" }));

      expect(await screen.findByRole("dialog", { name: "Save search" })).toBeTruthy();

      await expectNoSeriousOrCriticalViolations();
    },
  );
});
