import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { createMemoryHistory, RouterProvider } from "@tanstack/react-router";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import "../i18n/i18n";
import { createAppRouter } from "../appRouter";
import { AppProviders } from "../providers/AppProviders";
import {
  healthAnswer,
  INFO_HASH,
  queueJobsAnswer,
  queueMetricsAnswer,
  searchAnswer,
  torrentCountAnswer,
  torrentDetailAnswer,
  torrentFilesAnswer,
  torrentMetricsAnswer,
  versionAnswer,
} from "./goAnswers";
import { type GoServer, startGoServer } from "./goServer";
import paired from "./recorded/requests.json";
import { startRecordedServer } from "./recordedServer";

// Record the operations and variables each page sends to Go. The dashboard count has fixed
// arguments in its query, which the recorded request in sameAnswers.test.ts checks.

const NOW = new Date("2026-07-10T12:30:00Z");

let go: GoServer;

async function open(path: string) {
  const router = createAppRouter({
    history: createMemoryHistory({ initialEntries: [path] }),
  });

  await router.load();

  const { container } = render(
    <AppProviders>
      <RouterProvider router={router} />
    </AppProviders>,
  );

  return container;
}

/** Waits until the page has asked all of these, and gives what it asked, by operation. */
async function requests(...operations: string[]) {
  await waitFor(() => {
    for (const operation of operations) {
      expect(go.asked(operation), operation).not.toEqual([]);
    }
  });

  return Object.fromEntries(operations.map((operation) => [operation, go.asked(operation)]));
}

/** jsdom doesn't open a `<details>` when its summary is clicked. */
function openPanel(container: HTMLElement, title: string) {
  const panel = Array.from(container.querySelectorAll("details")).find((details) =>
    details.querySelector("summary")?.textContent?.startsWith(title),
  );

  if (!panel) {
    throw new Error(`There is no panel ${title}`);
  }

  panel.open = true;
  fireEvent(panel, new Event("toggle"));

  return within(panel);
}

function click(name: string | RegExp, parent: Pick<typeof screen, "getByRole"> = screen) {
  fireEvent.click(parent.getByRole("button", { name }));
}

it("asks for the detail, then its files, using the selection on each new page", async () => {
  const film = "torrent: a film with several files";
  const files = "files: a film with several";
  const { sent, tag, stop } = startRecordedServer(["version", film, files]);
  try {
    for (const [selection, versionApi, detailApi, filesApi] of [
      ["graphql json=torrent", "graphql", "json", "graphql"],
      ["graphql json=torrentFiles", "graphql", "graphql", "json"],
      ["json", "json", "json", "json"],
      ["graphql json=torrent,torrentFiles", "graphql", "json", "json"],
      ["graphql", "graphql", "graphql", "graphql"],
    ]) {
      tag.content = selection;
      await open(`/app/torrents/${paired[film].json.body.infoHash}`);
      await screen.findByRole("cell", { name: "a/10.srt" });
      screen.getByRole("cell", { name: "a/10.mkv" });
      screen.getByRole("heading", { level: 1, name: "Film 1" });
      const labels = sent.map(({ label }) => label);
      const version = versionApi + " version";
      expect(labels, selection).toContain(version);
      expect(
        labels.filter((item) => item !== version),
        selection,
      ).toEqual([detailApi + " " + film, filesApi + " " + files]);
      expect(sent, selection).toHaveLength(3);
      cleanup();
      sent.length = 0;
    }
  } finally {
    stop();
  }
});

it.each([
  ["graphql json=searchTorrents", "graphql", "json", "search: by relevance, down"],
  ["json", "json", "json", "search: by relevance, down"],
  ["json", "json", "json", "search: words with a size that none has"],
  ["graphql", "graphql", "graphql", "search: by relevance, down"],
] as const)(
  "on a %s page asks for the %s version and %s %s",
  async (selection, versionApi, searchApi, search) => {
    const { sent, tag, stop } = startRecordedServer(["version", search]);
    try {
      tag.content = selection;
      const matrix = search === "search: by relevance, down";
      await open(
        matrix ? "/app/?query=matrix" : "/app/?query=ubuntu&min_size=1&max_size=2&max_size_unit=GB",
      );
      await waitFor(() => expect(sent).toHaveLength(2));
      expect(sent.map(({ label }) => label).sort()).toEqual(
        [versionApi + " version", searchApi + " " + search].sort(),
      );
      if (matrix) {
        const first = await screen.findByRole("link", { name: "matrix_2" });
        const second = screen.getByRole("link", { name: "Matrix.1.mkv" });
        expect(first.getAttribute("href")).toBe("/app/torrents/" + "04".repeat(20));
        expect(second.getAttribute("href")).toBe("/app/torrents/" + "03".repeat(20));
        expect(first.compareDocumentPosition(second)).toBe(Node.DOCUMENT_POSITION_FOLLOWING);
      } else {
        await screen.findByRole("heading", { name: "No matching torrents" });
      }
      expect(sent).toHaveLength(2);
    } finally {
      cleanup();
      stop();
    }
  },
);

describe("what Go is asked", () => {
  beforeEach(() => {
    vi.useFakeTimers({ now: NOW, toFake: ["Date"] });
    go = startGoServer({
      CollapsePaths: { torrentContent: { collapsePaths: { groups: [] } } },
      FileSearch: {
        torrentContent: {
          fileSearch: { hasNextPage: false, items: [], totalCount: 0, totalCountIsEstimate: false },
        },
      },
      HealthCheck: healthAnswer,
      PathTypeahead: { torrentContent: { pathTypeahead: { suggestions: [] } } },
      QueueEnqueueReprocessTorrentsBatch: { queue: { enqueueReprocessTorrentsBatch: null } },
      QueueJobs: queueJobsAnswer,
      QueueMetrics: queueMetricsAnswer,
      QueuePurgeJobs: { queue: { purgeJobs: null } },
      TorrentContentCount: torrentCountAnswer,
      TorrentContentSearch: searchAnswer,
      TorrentDelete: { torrent: { delete: null } },
      TorrentDeleteTags: { torrent: { deleteTags: null } },
      TorrentDetail: torrentDetailAnswer,
      TorrentFiles: torrentFilesAnswer,
      TorrentMetrics: torrentMetricsAnswer,
      TorrentPutTags: { torrent: { putTags: null } },
      TorrentReprocess: { torrent: { reprocess: null } },
      TorrentSetTags: { torrent: { setTags: null } },
      TorrentSuggestTags: { torrent: { suggestTags: { suggestions: [] } } },
      Version: versionAnswer,
    });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("by a search for the newest torrents, and one again without the cache", async () => {
    await open("/app/");
    await screen.findByRole("link", { name: "Accessibility Demo Torrent" });
    click("Refresh");

    await waitFor(() => expect(go.asked("TorrentContentSearch")).toHaveLength(2));
    expect(await requests("TorrentContentSearch", "Version")).toMatchSnapshot();
  });

  it("by a search with every filter", async () => {
    await open(
      "/app/?query=matrix&content_type=movie&desc=0&order=size&page=3&limit=50" +
        "&min_size=700&max_size=2&max_size_unit=GiB&published_at=7d" +
        "&torrent_source=dht,rarbg&torrent_tag=a-tag&file_type=video&language=en,fr" +
        "&genre=tmdb:28&video_resolution=V1080p,null&video_source=BluRay,null",
    );

    expect(await requests("TorrentContentSearch")).toMatchSnapshot();
  });

  it("by a search for unknown content", async () => {
    // As the app itself writes it.
    await open("/app/?content_type=%22null%22");

    expect(await requests("TorrentContentSearch")).toMatchSnapshot();
  });

  it("by a search whose panel of tags is open", async () => {
    const container = await open("/app/?query=open-panel");
    await screen.findByRole("link", { name: "Accessibility Demo Torrent" });
    openPanel(container, "Filters");
    openPanel(container, "Torrent tag");

    await waitFor(() => expect(go.asked("TorrentContentSearch")).toHaveLength(2));
    expect(await requests("TorrentContentSearch")).toMatchSnapshot();
  });

  it("by a search for files", async () => {
    await open("/app/?mode=files&query=sample&page=2&min_size=5&order=path&desc=1");

    expect(await requests("FileSearch")).toMatchSnapshot();
  });

  it("by the paths", async () => {
    await open("/app/?mode=paths&query=movies/&page=2");
    // Let the page ask for its initial prefix before the input changes.
    await requests("CollapsePaths", "PathTypeahead");
    fireEvent.change(await screen.findByRole("combobox", { name: "Browse paths" }), {
      target: { value: "movies/act" },
    });

    // The first is for the path of the page, the second for what was typed.
    await waitFor(() => expect(go.asked("PathTypeahead")).toHaveLength(2));
    expect(await requests("CollapsePaths", "PathTypeahead")).toMatchSnapshot();
  });

  it("by one torrent", async () => {
    await open(`/app/torrents/${INFO_HASH}`);

    expect(await requests("TorrentDetail", "TorrentFiles")).toMatchSnapshot();
  });

  it("by the dashboard", async () => {
    await open("/app/dashboard");

    expect(
      await requests(
        "HealthCheck",
        "QueueJobs",
        "QueueMetrics",
        "TorrentContentCount",
        "TorrentMetrics",
      ),
    ).toMatchSnapshot();
    expect(await screen.findByText("731")).toBeTruthy();
    expect(go.asked("TorrentContentSearch")).toEqual([]);
  });

  it("by the page of the health checks", async () => {
    await open("/app/health");

    expect(await requests("HealthCheck")).toMatchSnapshot();
  });

  it("by the queue, also with a filter", async () => {
    const container = await open("/app/queue");
    await screen.findByText("job-accessibility-1");
    const jobs = within(container.querySelector<HTMLElement>("#queue-jobs")!);
    click(/^Pending/, jobs);

    await waitFor(() => expect(go.asked("QueueJobs")).toHaveLength(2));
    expect(await requests("QueueJobs", "QueueMetrics")).toMatchSnapshot();
  });

  it("by a purge of the queue", async () => {
    const container = await open("/app/queue");
    await screen.findByText("job-accessibility-1");
    const admin = within(container.querySelector<HTMLElement>("#queue-admin")!);
    click("process_torrent", admin);
    click("Failed", admin);
    click("Purge jobs", admin);
    fireEvent.click(await screen.findByRole("checkbox", { name: /I understand/ }));
    click("Purge jobs", within(screen.getByRole("dialog")));

    expect(await requests("QueuePurgeJobs")).toMatchSnapshot();
  });

  it("by a new classification of all torrents of some kinds", async () => {
    const container = await open("/app/queue");
    await screen.findByText("job-accessibility-1");
    click(/reprocess/i, within(container.querySelector<HTMLElement>("#queue-admin")!));
    const dialog = within(await screen.findByRole("dialog"));
    click("Movies", dialog);
    click("Unknown", dialog);
    fireEvent.click(dialog.getByRole("checkbox", { name: "Match content by local search" }));
    fireEvent.click(dialog.getByRole("checkbox", { name: /I understand/ }));
    click("Enqueue jobs", dialog);

    expect(await requests("QueueEnqueueReprocessTorrentsBatch")).toMatchSnapshot();
  });

  it("by each change of a torrent", async () => {
    const container = await open(`/app/torrents/${INFO_HASH}`);
    await screen.findByText("Accessibility.Demo.2026/movie.mkv");

    const tags = openPanel(container, "Tags");
    for (const [tag, button, operation] of [
      ["One Tag", "Add to selected", "TorrentPutTags"],
      ["two", "Replace on selected", "TorrentSetTags"],
      ["three", "Remove from selected", "TorrentDeleteTags"],
    ] as const) {
      const input = tags.getByRole("combobox");
      await waitFor(() => expect(input.hasAttribute("disabled")).toBe(false));
      fireEvent.change(input, { target: { value: tag } });
      await waitFor(() =>
        expect(go.asked("TorrentSuggestTags")).toContainEqual({
          input: expect.objectContaining({ prefix: tag.toLowerCase().replace(" ", "-") }) as object,
        }),
      );
      click(button, tags);
      await requests(operation);
    }

    const reprocess = openPanel(container, "Reprocess");
    fireEvent.click(reprocess.getByRole("checkbox", { name: /external API/ }));
    click("Reprocess", reprocess);
    await requests("TorrentReprocess");

    click("Delete", openPanel(container, "Delete"));
    const dialog = within(await screen.findByRole("dialog"));
    fireEvent.click(dialog.getByRole("checkbox"));
    click("Delete", dialog);
    await act(async () => {
      await requests("TorrentDelete");
    });

    expect(
      await requests(
        "TorrentSuggestTags",
        "TorrentPutTags",
        "TorrentSetTags",
        "TorrentDeleteTags",
        "TorrentReprocess",
        "TorrentDelete",
      ),
    ).toMatchSnapshot();
  });
});
