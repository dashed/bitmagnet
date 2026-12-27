import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { createMemoryHistory, RouterProvider } from "@tanstack/react-router";
import { afterEach, describe, expect, it, vi } from "vitest";

import "../i18n/i18n";
import { createAppRouter } from "../appRouter";
import { AppProviders } from "../providers/AppProviders";
import {
  INFO_HASH,
  searchAnswer,
  torrentDetailAnswer,
  torrentFilesAnswer,
  versionAnswer,
} from "../test/goAnswers";
import { startGoServer } from "../test/goServer";

afterEach(() => {
  vi.unstubAllGlobals();
});

/** Opens the page of a torrent. */
async function openPage(answers: Record<string, object> = {}) {
  const go = startGoServer({
    TorrentContentSearch: searchAnswer,
    TorrentDetail: torrentDetailAnswer,
    TorrentFiles: torrentFilesAnswer,
    TorrentSuggestTags: { torrent: { suggestTags: { suggestions: [] } } },
    Version: versionAnswer,
    ...answers,
  });
  const router = createAppRouter({
    history: createMemoryHistory({ initialEntries: [`/app/torrents/${INFO_HASH}`] }),
  });
  await router.load();
  render(
    <AppProviders>
      <RouterProvider router={router} />
    </AppProviders>,
  );

  return go;
}

/** Deletes the torrent on its page. Without an answer to that, the server says no. */
async function deleteTorrent(answers: Record<string, () => Promise<object>> = {}) {
  const go = await openPage(answers);
  const panel = (await screen.findByText("Delete", { selector: "summary" })).closest("details");

  if (!panel) {
    throw new Error("There is no panel for it.");
  }

  // jsdom doesn't open it with a click.
  panel.open = true;
  const before = go.asked("TorrentDetail").length;
  fireEvent.click(within(panel).getByRole("button", { name: "Delete" }));
  const dialog = within(await screen.findByRole("dialog"));
  fireEvent.click(dialog.getByRole("checkbox"));
  fireEvent.click(dialog.getByRole("button", { name: "Delete" }));

  return { askedAgain: () => go.asked("TorrentDetail").length > before, go };
}

describe("the files of a torrent", () => {
  const [item] = torrentDetailAnswer.torrentContent.search.items;
  const withManyFiles = {
    torrentContent: {
      search: {
        items: [
          {
            ...item,
            torrent: { ...item?.torrent, filesCount: 5000, filesStatus: "over_threshold" },
          },
        ],
      },
    },
  };

  it("are too many to keep them all", async () => {
    await openPage({ TorrentDetail: withManyFiles });

    await screen.findByText(/cover the first 2 of 5,000 files/);
  });

  it("are too many to keep any", async () => {
    const none = { torrent: { files: { hasNextPage: false, items: [], totalCount: 0 } } };
    await openPage({ TorrentDetail: withManyFiles, TorrentFiles: none });

    await screen.findByText(/has 5,000 files, too many to list them here/);
  });
});

describe("deleting a torrent on its page", () => {
  it("says that nobody knows if the answer is lost, and looks again", async () => {
    const { askedAgain, go } = await deleteTorrent({
      TorrentDelete: () => Promise.reject(new TypeError("Failed to fetch")),
    });

    await screen.findByText(/The server may have done it, or may still do it/);
    expect(screen.queryByText(/Error deleting torrents/)).toBeNull();
    // Nobody should do it once more without a look at what is there now.
    expect(screen.queryByRole("dialog")).toBeNull();
    await waitFor(() => expect(askedAgain()).toBe(true));
    expect(go.asked("TorrentDelete")).toHaveLength(1);
  });

  it("says why if the server says no, and looks again", async () => {
    const { askedAgain } = await deleteTorrent();

    await screen.findByText(/Error deleting torrents/);
    expect(screen.queryByText(/may still do it/)).toBeNull();
    expect(screen.queryByRole("dialog")).not.toBeNull();
    await waitFor(() => expect(askedAgain()).toBe(true));
  });
});
