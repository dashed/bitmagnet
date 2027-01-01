// What the app sends over JSON for each change. The test `the_web_app_changes_what_it_means_to` in
// `bitmagnet-rs/crates/bitmagnet-api/tests/changes_pg.rs` sends just that to the real server, one after
// the other, and looks into the database.

import { afterEach, expect, it, vi } from "vitest";

import { choose } from "../api/choose";
import { createClient } from "../api/client";
import type { Change, Changes } from "../api/types";

/** The torrents of that test. */
const torrent = (number: number) => String(number).padStart(40, "0");
const infoHashes = [torrent(1), torrent(2)];

type AnyChange = { [C in Change]: [name: string, change: C, request: Changes[C]] }[Change];

const CHANGED: AnyChange[] = [
  [
    "two torrents get two tags",
    "changeTags",
    { change: "put", infoHashes, tags: ["good", "seen"] },
  ],
  ["both lose one of them", "changeTags", { change: "delete", infoHashes, tags: ["seen"] }],
  [
    "one gets another one instead",
    "changeTags",
    { change: "set", infoHashes: [torrent(2)], tags: ["new"] },
  ],
  ["both are classified again", "reprocessTorrents", { infoHashes, lookup: "none", rematch: true }],
  [
    "all that wait to be classified are forgotten",
    "purgeJobs",
    { queues: ["process_torrent"], statuses: ["pending"] },
  ],
  [
    "all torrents are classified again",
    "reprocessMany",
    { lookup: "local", rematch: false, torrents: "all" },
  ],
  [
    "those that never were are classified",
    "reprocessMany",
    { lookup: "apis", rematch: false, torrents: "orphans" },
  ],
  [
    "films and unknown ones are classified again",
    "reprocessMany",
    { lookup: "apis", rematch: true, torrents: ["movie", null] },
  ],
  ["all jobs are forgotten", "purgeJobs", { queues: [], statuses: [] }],
  [
    "one torrent is deleted",
    "deleteTorrents",
    { torrents: [{ createdAt: "2024-01-31T12:00:00.123456Z", infoHash: torrent(1) }] },
  ],
];

const ALL: Record<Change, true> = {
  changeTags: true,
  deleteTorrents: true,
  purgeJobs: true,
  reprocessMany: true,
  reprocessTorrents: true,
};

afterEach(() => {
  vi.unstubAllGlobals();
});

const VALID_ANSWERS: Record<string, unknown> = {
  "/api/queue/purge": { deleted: 1, done: true, left: 0 },
  "/api/queue/reprocess": { queued: true },
  "/api/torrents/delete": { deleted: 1 },
  "/api/torrents/reprocess": { queued: 2 },
  "/api/torrents/tags": { changed: 1 },
};

it("sends what the real server is tested with, and leaves no change out", async () => {
  let ids = 0;
  vi.stubGlobal("crypto", { getRandomValues: (bytes: Uint8Array) => bytes.fill((ids += 1)) });

  const send = vi.fn<(path: string, init: RequestInit) => Promise<Response>>((path) =>
    Promise.resolve(Response.json(VALID_ANSWERS[path])),
  );
  const client = createClient(choose("json", null).choice, "", send);

  for (const [, change, request] of CHANGED) {
    expect(await client.change(change, request as never)).toBe("done");
  }

  const requests = send.mock.calls.map(([path, { body }], index) => ({
    body: JSON.parse(body as string) as unknown,
    name: CHANGED[index]?.[0],
    path,
  }));

  expect(requests).toHaveLength(CHANGED.length);
  expect(new Set(CHANGED.map(([, change]) => change))).toEqual(new Set(Object.keys(ALL)));
  await expect(`${JSON.stringify(requests, null, 2)}\n`).toMatchFileSnapshot(
    "./recorded/changes.json",
  );
});
