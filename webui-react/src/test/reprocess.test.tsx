import { fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import { ApiProvider } from "../api";
import { choose } from "../api/choose";
import { createClient } from "../api/client";
import { createQueryClient } from "../api/questions";
import { ToastProvider } from "../components/toast";
import "../i18n/i18n";
import { QueueAdminSection } from "../routes/queue/QueueAdminSection";
import replies from "./recorded/batchReplies.json";
import changes from "./recorded/changes.json";

afterEach(() => {
  vi.unstubAllGlobals();
});

const batches = changes
  .filter(({ path }) => path === "/api/queue/reprocess")
  .map(({ path, body }) => ({ body, method: "POST", path }));

function mount(reply: () => Response) {
  // Use the same synthetic request IDs as changes.test.ts.
  let ids = 0;
  vi.stubGlobal("crypto", { getRandomValues: (bytes: Uint8Array) => bytes.fill((ids += 1)) });

  const { choice, isTrial } = choose("graphql json=reprocessMany", null);
  const send = vi.fn<(path: string, init: RequestInit) => Promise<Response>>(() =>
    Promise.resolve(reply()),
  );
  const client = createClient(choice, "", send);
  render(
    <ApiProvider with={{ client, isTrial, queryClient: createQueryClient() }}>
      <ToastProvider>
        <QueueAdminSection />
      </ToastProvider>
    </ApiProvider>,
  );

  return () =>
    send.mock.calls.map(([path, { method, body }]) => ({
      body: JSON.parse(body as string) as unknown,
      method,
      path,
    }));
}

function enqueue(options: string[], types: string[] = []) {
  fireEvent.click(screen.getByRole("button", { name: "Enqueue reprocess batch" }));
  const dialog = within(screen.getByRole("dialog"));
  for (const name of options) fireEvent.click(dialog.getByRole("checkbox", { name }));
  for (const name of types) fireEvent.click(dialog.getByRole("button", { name }));

  const confirm = dialog.getByRole<HTMLButtonElement>("button", { name: "Enqueue jobs" });
  expect(confirm.disabled).toBe(true);
  fireEvent.click(dialog.getByRole("checkbox", { name: /I understand/ }));
  fireEvent.click(confirm);
}

it("sends the three recorded reprocess batches from the queue controls", async () => {
  const requests = mount(() => Response.json({ queued: true }));

  async function succeed(options: string[], types: string[] = []) {
    enqueue(options, types);
    await screen.findByText("Torrent processing batch enqueued");
    expect(screen.queryByRole("dialog")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Dismiss notification" }));
  }

  await succeed(["Match content by local search"]);
  await succeed(["Match content by external API search", "Process orphaned torrents only"]);
  await succeed(["Match content by external API search", "Force rematch"], ["Movies", "Unknown"]);

  expect(batches).toHaveLength(3);
  expect(requests(), "recorded reprocess batches").toEqual(batches);
});

// The PostgreSQL test a_lost_batch_reply_can_be_retried checks both replies to this same batch.
async function failedBatch(status: 503 | 504) {
  const requests = mount(() => Response.json(replies[status], { status }));
  enqueue(["Match content by local search"]);
  await screen.findByRole("button", { name: "Dismiss notification" });
  expect(requests(), "one recorded batch").toEqual([batches[0]]);
  expect(screen.queryByText("Torrent processing batch enqueued"), "no success").toBeNull();
}

it("keeps the confirmation open after a definite refusal", async () => {
  await failedBatch(503);
  const message = replies[503].error.message;
  expect(screen.getByRole("status").textContent, "definite refusal").toContain(
    `Failed to enqueue jobs: ${message}`,
  );
  const dialog = within(screen.getByRole("dialog"));
  expect(dialog.getByRole("alert").textContent).toContain(message);
  expect(dialog.getByRole<HTMLButtonElement>("button", { name: "Enqueue jobs" }).disabled).toBe(
    false,
  );
});

it("closes the confirmation when the commit might have succeeded", async () => {
  await failedBatch(504);
  expect(screen.queryByRole("dialog"), "no second confirmation").toBeNull();
  expect(screen.getByRole("status").textContent).toContain(
    "No answer came back. The server may have done it, or may still do it.",
  );
  expect(screen.queryByText(/Send the same request again/)).toBeNull();
});

it("accepts queued: false for a duplicate bulk reprocess request", async () => {
  const requests = mount(() => Response.json({ queued: false }));
  enqueue(["Match content by local search"]);
  await screen.findByText("Torrent processing batch enqueued");
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(requests()).toEqual([batches[0]]);
});

it.each([
  ["empty object", {}],
  ["numeric queued instead of boolean", { queued: 1 }],
  ["unexpected error envelope", { error: { code: "internal", message: "Oops", temporary: false } }],
])("treats malformed HTTP 200 bulk reprocess body as unknown (%s)", async (_, body) => {
  const requests = mount(() => Response.json(body));
  enqueue(["Match content by local search"]);
  await screen.findByRole("button", { name: "Dismiss notification" });
  expect(requests(), "one recorded batch without auto-resubmission").toEqual([batches[0]]);
  expect(screen.queryByText("Torrent processing batch enqueued"), "no success").toBeNull();
  expect(screen.queryByRole("dialog"), "no second confirmation").toBeNull();
  expect(screen.getByRole("status").textContent).toContain(
    "No answer came back. The server may have done it, or may still do it.",
  );
});
