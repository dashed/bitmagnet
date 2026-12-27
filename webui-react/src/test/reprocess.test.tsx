import { fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { ApiProvider } from "../api";
import { choose } from "../api/choose";
import { createClient } from "../api/client";
import { createQueryClient } from "../api/questions";
import { ToastProvider } from "../components/toast";
import "../i18n/i18n";
import { QueueAdminSection } from "../routes/queue/QueueAdminSection";
import changes from "./recorded/changes.json";

afterEach(() => {
  vi.unstubAllGlobals();
});

it("sends the three recorded reprocess batches from the queue controls", async () => {
  // Use the same synthetic request IDs as changes.test.ts.
  let ids = 0;
  vi.stubGlobal("crypto", { getRandomValues: (bytes: Uint8Array) => bytes.fill((ids += 1)) });

  const { choice, isTrial } = choose("graphql json=reprocessMany", null);
  const send = vi.fn<(path: string, init: RequestInit) => Promise<Response>>(() =>
    Promise.resolve(Response.json({ queued: true })),
  );
  const client = createClient(choice, "", send);
  render(
    <ApiProvider with={{ client, isTrial, queryClient: createQueryClient() }}>
      <ToastProvider>
        <QueueAdminSection />
      </ToastProvider>
    </ApiProvider>,
  );

  async function enqueue(options: string[], types: string[] = []) {
    fireEvent.click(screen.getByRole("button", { name: "Enqueue reprocess batch" }));
    const dialog = within(screen.getByRole("dialog"));
    for (const name of options) fireEvent.click(dialog.getByRole("checkbox", { name }));
    for (const name of types) fireEvent.click(dialog.getByRole("button", { name }));

    const confirm = dialog.getByRole<HTMLButtonElement>("button", { name: "Enqueue jobs" });
    expect(confirm.disabled).toBe(true);
    fireEvent.click(dialog.getByRole("checkbox", { name: /I understand/ }));
    fireEvent.click(confirm);
    await screen.findByText("Torrent processing batch enqueued");
    expect(screen.queryByRole("dialog")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Dismiss notification" }));
  }

  await enqueue(["Match content by local search"]);
  await enqueue(["Match content by external API search", "Process orphaned torrents only"]);
  await enqueue(["Match content by external API search", "Force rematch"], ["Movies", "Unknown"]);

  const batches = changes.filter(({ path }) => path === "/api/queue/reprocess");
  expect(batches).toHaveLength(3);
  const requests = send.mock.calls.map(([path, { method, body }]) => ({
    body: JSON.parse(body as string) as unknown,
    method,
    path,
  }));
  expect(requests, "recorded reprocess batches").toEqual(
    batches.map(({ path, body }) => ({ body, method: "POST", path })),
  );
});
