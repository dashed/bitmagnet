import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { expect, it, vi } from "vitest";

import { ApiProvider } from "../api";
import { choose } from "../api/choose";
import { createClient } from "../api/client";
import { createQueryClient } from "../api/questions";
import { TorrentMutationActions } from "../components/TorrentMutationActions";
import { ToastProvider } from "../components/toast";
import { TorrentDeleteDocument } from "../graphql/generated/graphql";
import "../i18n/i18n";
import replies from "./recorded/batchReplies.json";
import changes from "./recorded/changes.json";
import { request as sent } from "./recordedServer";

// changes_pg sends this request to the server and checks who was deleted and blocked.
function recordedDeletion() {
  const found = changes.filter(({ path }) => path === "/api/torrents/delete");
  const torrents = found[0]?.body.torrents;
  if (found.length !== 1 || !Array.isArray(torrents) || torrents.length !== 1) {
    throw new Error("Expected one recorded deletion");
  }
  return torrents;
}

const torrents = recordedDeletion();
const infoHashes = torrents.map(({ infoHash }) => infoHash);

async function confirm(page: string | undefined, reply: Response) {
  let release!: () => void;
  const waiting = new Promise<void>((resolve) => {
    release = resolve;
  });
  const send = vi.fn<(path: string, init: RequestInit) => Promise<Response>>(async () => {
    await waiting;
    return reply;
  });
  const done = vi.fn();
  const { choice, isTrial } = choose(page, null);
  const client = createClient(choice, "", send);
  const queryClient = createQueryClient();
  const cached = [["torrent", infoHashes[0]], ["searchTorrents"]];
  for (const key of cached) queryClient.setQueryData(key, "before");
  render(
    <ApiProvider with={{ client, isTrial, queryClient }}>
      <ToastProvider>
        <TorrentMutationActions torrents={torrents} onDeleteSuccess={done} />
      </ToastProvider>
    </ApiProvider>,
  );

  fireEvent.click(screen.getByText("Delete", { selector: "summary" }));
  fireEvent.click(screen.getByRole("button", { name: "Delete" }));
  const dialog = within(screen.getByRole("dialog"));
  const button = dialog.getByRole<HTMLButtonElement>("button", { name: "Delete" });
  expect(button.disabled).toBe(true);
  expect(send).not.toHaveBeenCalled();
  fireEvent.click(dialog.getByRole("checkbox", { name: /I understand/ }));
  fireEvent.click(button);
  try {
    await waitFor(() => expect(button.disabled).toBe(true));
    expect(send).toHaveBeenCalledTimes(1);
    fireEvent.click(button);
    expect(done).not.toHaveBeenCalled();
  } finally {
    release();
  }

  const message = (await screen.findByRole("status")).textContent;
  expect(send, "one confirmation").toHaveBeenCalledTimes(1);
  const request = sent(...send.mock.calls[0]);
  for (const key of cached) {
    expect(queryClient.getQueryState(key)?.isInvalidated, "refresh after deletion").toBe(true);
  }
  return { done, message, request };
}

const selected = "graphql json=deleteTorrents";
const recorded = { body: { torrents }, method: "POST", path: "/api/torrents/delete" };

it("deletes the recorded torrent with its exact time on a JSON page", async () => {
  const { done, message, request } = await confirm("json", Response.json({ deleted: 1 }));
  expect(request, "recorded deletion").toEqual(recorded);
  expect(done).toHaveBeenCalledTimes(1);
  expect(message).toContain("Deleted 1 torrent");
  expect(screen.queryByRole("dialog")).toBeNull();
});

it.each([
  [403, "read_only", "This server cannot change anything."],
  [
    409,
    "torrents_replaced",
    "Some of the torrents were deleted and imported again, so nothing has changed.",
  ],
] as const)("keeps the confirmation open after %s", async (status, code, reason) => {
  const error = {
    code,
    message: reason,
    temporary: false,
    infoHashes: status === 409 ? infoHashes : undefined,
  };
  const { done, message, request } = await confirm(selected, Response.json({ error }, { status }));
  expect(request, "recorded deletion").toEqual(recorded);
  expect(done).not.toHaveBeenCalled();
  expect(message).toContain("Error deleting torrents: " + reason);
  const dialog = within(screen.getByRole("dialog"));
  expect(dialog.getByRole<HTMLButtonElement>("button", { name: "Delete" }).disabled).toBe(false);
});

it("does not claim success or offer a second confirmation on a lost reply", async () => {
  const { done, message, request } = await confirm(
    selected,
    Response.json(replies[504], { status: 504 }),
  );
  expect(request, "recorded deletion").toEqual(recorded);
  expect(done, "no success on a lost reply").not.toHaveBeenCalled();
  expect(message).toContain(
    "No answer came back. The server may have done it, or may still do it.",
  );
  expect(screen.queryByRole("dialog")).toBeNull();
});

it.each([
  ["empty object", {}],
  ["null body", null],
  ["wrong field type", { deleted: "1" }],
  [
    "unexpected error envelope",
    { error: { code: "internal", message: "Boom.", temporary: false } },
  ],
])("does not report delete success on malformed HTTP 200 JSON (%s)", async (_, body) => {
  const { done, message, request } = await confirm("json", Response.json(body));
  expect(request, "recorded deletion").toEqual(recorded);
  expect(done, "no success on malformed 200").not.toHaveBeenCalled();
  expect(message).toContain(
    "No answer came back. The server may have done it, or may still do it.",
  );
  expect(screen.queryByRole("dialog")).toBeNull();
});

it("treats a legitimate zero delete count as success", async () => {
  const { done, message, request } = await confirm("json", Response.json({ deleted: 0 }));
  expect(request, "recorded deletion").toEqual(recorded);
  expect(done).toHaveBeenCalledTimes(1);
  expect(message).toContain("Deleted 1 torrent");
  expect(screen.queryByRole("dialog")).toBeNull();
});

it("sends only hashes on a new page back on GraphQL", async () => {
  const reply = Response.json({ data: { torrent: { delete: null } } });
  const { done, message, request } = await confirm(undefined, reply);
  expect(request, "GraphQL deletion").toEqual({
    body: { query: TorrentDeleteDocument.toString(), variables: { infoHashes } },
    method: "POST",
    path: "/graphql",
  });
  expect(done).toHaveBeenCalledTimes(1);
  expect(message).toContain("Deleted 1 torrent");
  expect(screen.queryByRole("dialog")).toBeNull();
});
