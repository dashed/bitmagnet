import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { expect, it, vi } from "vitest";

import { ApiProvider, type SeenTorrent } from "../api";
import { choose } from "../api/choose";
import { createClient } from "../api/client";
import { createQueryClient } from "../api/questions";
import { TorrentMutationActions } from "../components/TorrentMutationActions";
import { ToastProvider } from "../components/toast";
import "../i18n/i18n";
import replies from "./recorded/batchReplies.json";
import { request } from "./recordedServer";

const a = { infoHash: "01".repeat(20), createdAt: "2024-01-31T12:00:00.123456Z" };
const replacement = { ...a, createdAt: "2024-01-31T12:00:00.123457Z" };
const b = { ...a, infoHash: "02".repeat(20) };

function select(torrents: SeenTorrent[]) {
  let answer!: (response: Response) => void;
  const waiting = new Promise<Response>((resolve) => {
    answer = resolve;
  });
  const calls: ReturnType<typeof request>[] = [];
  const { choice, isTrial } = choose("json", null);
  const client = createClient(choice, "", (path, init) => {
    calls.push(request(path, init));
    return waiting;
  });
  const api = { client, isTrial, queryClient: createQueryClient() };
  const done = vi.fn();
  const page = (rows: SeenTorrent[]) => (
    <ApiProvider with={api}>
      <ToastProvider>
        <TorrentMutationActions torrents={rows} onDeleteSuccess={done} />
      </ToastProvider>
    </ApiProvider>
  );
  const { rerender } = render(page(torrents));
  fireEvent.click(screen.getByText("Delete", { selector: "summary" }));
  const opener = screen.getByRole("button", { name: "Delete" });
  opener.focus();
  fireEvent.click(opener);
  const dialog = within(screen.getByRole("dialog"));
  const box = dialog.getByRole<HTMLInputElement>("checkbox", { name: /I understand/ });
  const button = dialog.getByRole<HTMLButtonElement>("button", { name: "Delete" });
  fireEvent.click(box);

  async function submit(rows: SeenTorrent[]) {
    expect(button.disabled, "ready to confirm").toBe(false);
    fireEvent.click(button);
    await waitFor(() => expect(button.disabled).toBe(true));
    expect(calls).toEqual([
      { body: { torrents: rows }, method: "POST", path: "/api/torrents/delete" },
    ]);
  }
  return {
    answer,
    box,
    button,
    calls,
    done,
    opener,
    show: (rows: SeenTorrent[]) => rerender(page(rows)),
    submit,
  };
}

it("keeps agreement across equivalent renders, including a change of order", async () => {
  const ui = select([a, b]);
  ui.show([{ ...b }, { ...a }]);
  expect(ui.box.checked, "equal targets").toBe(true);
  await ui.submit([b, a]);
  ui.show([a, b]);
  ui.answer(Response.json({ deleted: 2 }));
  await screen.findByText("Deleted 2 torrents");
  expect(ui.done).toHaveBeenCalledTimes(1);
  expect(ui.calls).toHaveLength(1);
});

it.each([
  ["a later import", [replacement]],
  ["a different hash", [b]],
  ["a larger selection", [a, b]],
  ["a missing time", [{ ...a, createdAt: null }]],
] as const)("asks again for %s and stays clear on return", (_, after) => {
  const ui = select([a]);
  ui.button.focus();
  ui.show([...after]);
  expect(ui.box.checked, "acknowledgement cleared").toBe(false);
  expect(ui.button.disabled).toBe(true);
  expect(document.activeElement).toBe(ui.box);
  ui.show([a]);
  expect(ui.box.checked, "no earlier agreement").toBe(false);
  fireEvent.click(ui.button);
  expect(ui.calls).toEqual([]);
  fireEvent.keyDown(document, { key: "Escape" });
  expect(document.activeElement).toBe(ui.opener);
});

it.each([200, 409, 504])("keeps one request while the row changes before a %s", async (status) => {
  const ui = select([a]);
  await ui.submit([a]);
  ui.show([replacement]);
  expect(ui.box.disabled).toBe(true);
  expect(ui.button.disabled).toBe(true);
  fireEvent.click(ui.button);
  if (status === 200) ui.answer(Response.json({ deleted: 1 }));
  else if (status === 504) ui.answer(Response.json(replies[504], { status }));
  else
    ui.answer(
      Response.json(
        {
          error: {
            code: "torrents_replaced",
            message: "Replaced.",
            temporary: false,
            infoHashes: [a.infoHash],
          },
        },
        { status },
      ),
    );
  const message = (await screen.findByRole("status")).textContent;
  expect(ui.calls).toHaveLength(1);
  expect(ui.done, "the current selection is untouched").not.toHaveBeenCalled();
  if (status === 409) {
    expect(message).toContain("Error deleting torrents: Replaced.");
    await waitFor(() => expect(ui.box.disabled).toBe(false));
    expect(ui.box.checked, "a new agreement is needed").toBe(false);
    expect(ui.button.disabled).toBe(true);
    expect(document.activeElement).toBe(ui.box);
  } else {
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(message).toContain(
      status === 200
        ? "The delete request for your previous selection completed."
        : "No answer came back.",
    );
    fireEvent.click(ui.opener);
    const dialog = within(screen.getByRole("dialog"));
    expect(dialog.getByRole<HTMLInputElement>("checkbox").checked).toBe(false);
  }
});

it("accepts a fresh confirmation for the replacement", async () => {
  const ui = select([a]);
  ui.show([replacement]);
  expect(ui.button.disabled, "needs fresh agreement").toBe(true);
  fireEvent.click(ui.box);
  await ui.submit([replacement]);
  ui.answer(Response.json({ deleted: 1 }));
  await screen.findByText("Deleted 1 torrent");
  expect(ui.done).toHaveBeenCalledTimes(1);
  expect(ui.calls).toHaveLength(1);
});
