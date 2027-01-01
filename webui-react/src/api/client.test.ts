import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import openapi from "../../../bitmagnet-rs/crates/bitmagnet-api/openapi.json";
import type { Choice } from "./backend";
import { choose } from "./choose";
import { createClient } from "./client";
import { ApiError } from "./failure";
import { graphql } from "./graphql";

const GO = choose("graphql", null).choice;
const RUST = choose("json", null).choice;
const GRAPHQL_URL = "http://server/graphql";
const A_TORRENT = { torrents: [{ createdAt: "2024-01-31T12:00:00.123456Z", infoHash: "a" }] };
const HTML = "<html>404 page not found</html>";

function clientOf(choice: Choice, ...answers: [status: number, body: unknown][]) {
  const send = vi.fn<(url: string, init: RequestInit) => Promise<Response>>(() => {
    const [status, body] = answers.shift() ?? [500, ""];

    return Promise.resolve(
      new Response(typeof body === "string" ? body : JSON.stringify(body), { status }),
    );
  });

  return { client: createClient(choice, "http://server", send), send };
}

const failureOf = (asking: Promise<unknown>) =>
  asking.then(
    () => {
      throw new Error("There was an answer.");
    },
    (error: unknown) => {
      expect(error).toBeInstanceOf(ApiError);
      const { field, message, reason, temporary } = error as ApiError;

      return { field, message, reason, temporary };
    },
  );

describe("the client", () => {
  it("asks both servers in their own way", async () => {
    const go = clientOf(GO, [200, { data: { version: "v1" } }]);
    const rust = clientOf(RUST, [200, { version: "v1" }]);

    expect(await go.client.ask("version", null)).toBe("v1");
    expect(await rust.client.ask("version", null)).toBe("v1");

    expect(go.send).toHaveBeenCalledExactlyOnceWith(
      GRAPHQL_URL,
      expect.objectContaining({
        body: expect.stringContaining('"variables":{}') as string,
        headers: { "Content-Type": "application/json" },
        method: "POST",
      }),
    );
    expect(rust.send).toHaveBeenCalledExactlyOnceWith(
      "http://server/api/version",
      expect.objectContaining({ body: undefined, headers: undefined, method: "GET" }),
    );
  });

  it.each([
    ["an error in the answer", 200, { errors: [{ message: "No." }] }, "refused", "No.", true],
    ["a wrong request", 422, { errors: [{ message: "No." }] }, "refused", "No.", false],
    ["a proxy", 502, "<html>", "unclear", "The server answered with the status 502.", true],
    ["no JSON", 200, "<html>", "unclear", "The server answered with the status 200.", true],
  ])("tells what Go says: %s", async (_, status, body, reason, message, temporary) => {
    const { client } = clientOf(GO, [status, body]);

    expect(await failureOf(client.ask("version", null))).toEqual({
      field: undefined,
      message,
      reason,
      temporary,
    });
    expect(client.endOfPage()).toBeNull();
  });

  it.each([
    ["invalid_request", 400, "refused", false, "filters.size.min"],
    ["busy", 503, "refused", true, undefined],
    ["timed_out", 504, "timed_out", true, undefined],
    // Not every 404 says that the server is another one.
    ["a_code_that_is_new", 404, "unclear", false, undefined],
  ])("tells what Rust says: %s", async (code, status, reason, temporary, field) => {
    const error = { code, field: field ?? null, message: "Why not.", temporary };
    const { client } = clientOf(RUST, [status, { error }]);

    expect(await failureOf(client.ask("version", null))).toEqual({
      field,
      message: "Why not.",
      reason,
      temporary,
    });
    expect(client.endOfPage()).toBeNull();
  });

  it.each([
    ["Go is gone", GO, 404, HTML],
    ["Go is gone, and Rust knows no such path", GO, 404, { error: { code: "not_found" } }],
    ["Rust is gone", RUST, 404, HTML],
    ["Rust has no such path", RUST, 404, { error: { code: "not_found", message: "Nothing." } }],
  ])("says once that the page is out of date: %s", async (_, choice, status, body) => {
    const { client } = clientOf(choice, [status, body], [status, body]);
    const listener = vi.fn();
    client.subscribe(listener);

    expect((await failureOf(client.ask("version", null))).reason).toBe("other_server");
    expect((await failureOf(client.ask("version", null))).temporary).toBe(false);
    expect(client.endOfPage()).toBe("other_server");
    expect(listener).toHaveBeenCalledTimes(1);
  });

  it.each([
    // What a browser gives for a redirect that it isn't told to follow.
    ["sends the app to a login", { status: 0, type: "opaqueredirect" }],
    ["asks who this is", { status: 401, type: "basic" }],
  ])("says once that the login has expired if something %s", async (_, response) => {
    const send = vi.fn<(url: string, init: RequestInit) => Promise<Response>>(() =>
      Promise.resolve({ ...response, text: () => Promise.resolve("") } as Response),
    );
    const client = createClient(GO, "", send);
    const listener = vi.fn();
    client.subscribe(listener);

    expect((await failureOf(client.ask("version", null))).reason).toBe("signed_out");
    // The server never got this.
    expect((await failureOf(client.change("deleteTorrents", A_TORRENT))).reason).toBe("signed_out");
    expect(client.endOfPage()).toBe("signed_out");
    expect(listener).toHaveBeenCalledTimes(1);
    expect(send.mock.calls[0]?.[1].redirect).toBe("manual");
  });

  it("says so if it doesn't understand the answer", async () => {
    const { client } = clientOf(RUST, [200, { somethingElse: 1 }]);

    expect((await failureOf(client.ask("countTorrents", null))).reason).toBe("unclear");
  });

  // Not another way after an error either: the same change could be made twice.
  it("asks each thing its own way, whatever happens", async () => {
    const { client, send } = clientOf(choose("graphql json=countTorrents", null).choice);

    for (let round = 0; round < 2; round += 1) {
      await failureOf(client.ask("countTorrents", null));
      await failureOf(client.ask("version", null));
      expect(await client.change("deleteTorrents", A_TORRENT)).toBe("unknown");
    }

    const once = ["http://server/api/torrents/search", GRAPHQL_URL, GRAPHQL_URL];
    expect(send.mock.calls.map(([url]) => url)).toEqual([...once, ...once]);
  });

  it("is told by the browser that there is no server", async () => {
    const client = createClient(GO, "", () => Promise.reject(new TypeError("Failed to fetch")));

    expect(await failureOf(client.ask("version", null))).toMatchObject({
      reason: "unreachable",
      temporary: true,
    });
  });
});

describe("a change", () => {
  const change = (client: ReturnType<typeof createClient>) =>
    client.change("deleteTorrents", A_TORRENT);

  it("is done if the server says so", async () => {
    const { client } = clientOf(GO, [200, { data: { torrent: { delete: null } } }]);

    expect(await change(client)).toBe("done");
  });

  it.each([
    ["the server says no", 200, { data: null, errors: [{ message: "No." }] }, "refused"],
    ["the server is another one", 404, HTML, "other_server"],
  ])("is an error if %s", async (_, status, body, reason) => {
    const { client, send } = clientOf(GO, [status, body]);

    expect((await failureOf(change(client))).reason).toBe(reason);
    expect(send).toHaveBeenCalledTimes(1);
  });

  it.each([
    ["a proxy answers", 502, "<html>"],
    ["the answer is cut off", 200, '{"data":{"torr'],
    ["there is no answer in it", 200, {}],
  ])("has an unknown end if %s, and isn't sent again", async (_, status, body) => {
    const { client, send } = clientOf(GO, [status, body]);

    expect(await change(client)).toBe("unknown");
    expect(send).toHaveBeenCalledTimes(1);
  });

  it("has an unknown end if the connection breaks", async () => {
    const client = createClient(GO, "", () => Promise.reject(new TypeError("Failed to fetch")));

    expect(await change(client)).toBe("unknown");
  });
});

describe("a change over the JSON API", () => {
  const change = (code: string, status: number) => {
    const error = { code, message: "Why not.", temporary: false };
    const { client, send } = clientOf(RUST, [status, { error }]);

    return { changing: client.change("deleteTorrents", A_TORRENT), send };
  };

  it.each([
    ["foreign_page", 403],
    ["read_only", 403],
    ["torrents_not_found", 404],
    ["torrents_replaced", 409],
  ])("is an error if the server has changed nothing: %s", async (code, status) => {
    const { changing, send } = change(code, status);

    expect(await failureOf(changing)).toMatchObject({ message: "Why not.", reason: "refused" });
    expect(send).toHaveBeenCalledTimes(1);
  });

  it("has an unknown end if the server doesn't know it, and isn't sent again", async () => {
    const { changing, send } = change("outcome_unknown", 504);

    expect(await changing).toBe("unknown");
    expect(send).toHaveBeenCalledTimes(1);
  });

  it("gives each batch a number of its own, also without HTTPS", async () => {
    vi.stubGlobal("crypto", { getRandomValues: crypto.getRandomValues.bind(crypto) });
    const { client, send } = clientOf(RUST, [200, { queued: true }], [200, { queued: true }]);
    const batch = { lookup: "none", rematch: false, torrents: "all" } as const;
    await client.change("reprocessMany", batch);
    await client.change("reprocessMany", batch);
    vi.unstubAllGlobals();

    const ids = send.mock.calls.map(
      ([, { body }]) => (JSON.parse(body as string) as { requestId: string }).requestId,
    );
    const { pattern } = openapi.components.schemas.ReprocessManyRequest.properties.requestId;
    expect(ids).toEqual([expect.stringMatching(pattern), expect.stringMatching(pattern)]);
    expect(ids[0]).not.toBe(ids[1]);
  });

  const INFO_HASHES = ["01".repeat(20)];
  const TAG_PUT = { change: "put" as const, infoHashes: INFO_HASHES, tags: ["good"] };
  const TAG_SET = { change: "set" as const, infoHashes: INFO_HASHES, tags: ["good"] };
  const TAG_DELETE = { change: "delete" as const, infoHashes: INFO_HASHES, tags: ["good"] };
  const REPROCESS_SELECTED = { infoHashes: INFO_HASHES, lookup: "none" as const, rematch: false };
  const REPROCESS_BULK = { lookup: "local" as const, rematch: false, torrents: "all" as const };
  const PURGE = { queues: ["process_torrent"], statuses: [] as [] };

  type ValidCase = [
    label: string,
    call: (client: ReturnType<typeof createClient>) => Promise<string>,
    body: unknown,
  ];

  it.each<ValidCase>([
    [
      "deleteTorrents with non-zero count",
      (c) => c.change("deleteTorrents", A_TORRENT),
      { deleted: 1 },
    ],
    [
      "deleteTorrents with legitimate zero count",
      (c) => c.change("deleteTorrents", A_TORRENT),
      { deleted: 0 },
    ],
    [
      "changeTags (put) with non-zero count",
      (c) => c.change("changeTags", TAG_PUT),
      { changed: 1 },
    ],
    [
      "changeTags (put) with legitimate zero count",
      (c) => c.change("changeTags", TAG_PUT),
      { changed: 0 },
    ],
    [
      "changeTags (set) with legitimate zero count",
      (c) => c.change("changeTags", TAG_SET),
      { changed: 0 },
    ],
    [
      "changeTags (delete) with legitimate zero count",
      (c) => c.change("changeTags", TAG_DELETE),
      { changed: 0 },
    ],
    [
      "reprocessTorrents with non-zero count",
      (c) => c.change("reprocessTorrents", REPROCESS_SELECTED),
      { queued: 2 },
    ],
    [
      "reprocessTorrents with legitimate zero count",
      (c) => c.change("reprocessTorrents", REPROCESS_SELECTED),
      { queued: 0 },
    ],
    [
      "reprocessMany with queued: true",
      (c) => c.change("reprocessMany", REPROCESS_BULK),
      { queued: true },
    ],
    [
      "reprocessMany duplicate request with queued: false",
      (c) => c.change("reprocessMany", REPROCESS_BULK),
      { queued: false },
    ],
    [
      "purgeJobs with legitimate zero counts",
      (c) => c.change("purgeJobs", PURGE),
      { deleted: 0, done: true, left: 0 },
    ],
  ])("accepts valid JSON mutation acknowledgement: %s", async (_, run, body) => {
    const { client, send } = clientOf(RUST, [200, body]);

    expect(await run(client)).toBe("done");
    expect(send).toHaveBeenCalledTimes(1);
  });

  type MalformedCase = [
    label: string,
    call: (client: ReturnType<typeof createClient>) => Promise<string>,
    status: number,
    body: unknown,
  ];

  const SHARED_MALFORMED: [string, number, unknown][] = [
    ["empty object", 200, {}],
    ["null body", 200, null],
    ["array body", 200, []],
    ["primitive string", 200, "ok"],
    ["truncated JSON", 200, '{"deleted":'],
    ["HTTP 204 empty body", 204, ""],
    [
      "unexpected HTTP 200 error envelope",
      200,
      { error: { code: "read_only", message: "No.", temporary: false } },
    ],
    ["unexpected HTTP 200 string error envelope", 200, { error: "something broke" }],
  ];

  it.each<MalformedCase>([
    ...SHARED_MALFORMED.map(
      ([label, status, body]): MalformedCase => [
        `deleteTorrents: ${label}`,
        (c) => c.change("deleteTorrents", A_TORRENT),
        status,
        body,
      ],
    ),
    [
      "deleteTorrents: string count",
      (c) => c.change("deleteTorrents", A_TORRENT),
      200,
      { deleted: "1" },
    ],
    [
      "deleteTorrents: negative count",
      (c) => c.change("deleteTorrents", A_TORRENT),
      200,
      { deleted: -1 },
    ],
    [
      "deleteTorrents: fractional count",
      (c) => c.change("deleteTorrents", A_TORRENT),
      200,
      { deleted: 1.5 },
    ],
    [
      "deleteTorrents: boolean count",
      (c) => c.change("deleteTorrents", A_TORRENT),
      200,
      { deleted: true },
    ],
    [
      "deleteTorrents: wrong field name",
      (c) => c.change("deleteTorrents", A_TORRENT),
      200,
      { changed: 1 },
    ],
    [
      "deleteTorrents: valid count with error envelope",
      (c) => c.change("deleteTorrents", A_TORRENT),
      200,
      { deleted: 1, error: "partial" },
    ],
    ["changeTags: empty object", (c) => c.change("changeTags", TAG_PUT), 200, {}],
    ["changeTags: null", (c) => c.change("changeTags", TAG_SET), 200, null],
    ["changeTags: string count", (c) => c.change("changeTags", TAG_DELETE), 200, { changed: "0" }],
    ["changeTags: negative count", (c) => c.change("changeTags", TAG_PUT), 200, { changed: -1 }],
    ["changeTags: boolean count", (c) => c.change("changeTags", TAG_PUT), 200, { changed: false }],
    ["changeTags: wrong field name", (c) => c.change("changeTags", TAG_PUT), 200, { deleted: 1 }],
    [
      "changeTags: unexpected 200 error envelope",
      (c) => c.change("changeTags", TAG_PUT),
      200,
      { error: { code: "internal", message: "boom", temporary: false } },
    ],
    [
      "reprocessTorrents: empty object",
      (c) => c.change("reprocessTorrents", REPROCESS_SELECTED),
      200,
      {},
    ],
    [
      "reprocessTorrents: null",
      (c) => c.change("reprocessTorrents", REPROCESS_SELECTED),
      200,
      null,
    ],
    [
      "reprocessTorrents: boolean instead of count",
      (c) => c.change("reprocessTorrents", REPROCESS_SELECTED),
      200,
      { queued: true },
    ],
    [
      "reprocessTorrents: string count",
      (c) => c.change("reprocessTorrents", REPROCESS_SELECTED),
      200,
      { queued: "1" },
    ],
    [
      "reprocessTorrents: negative count",
      (c) => c.change("reprocessTorrents", REPROCESS_SELECTED),
      200,
      { queued: -1 },
    ],
    [
      "reprocessTorrents: unexpected 200 error envelope",
      (c) => c.change("reprocessTorrents", REPROCESS_SELECTED),
      200,
      { error: "oops" },
    ],
    ["reprocessMany: empty object", (c) => c.change("reprocessMany", REPROCESS_BULK), 200, {}],
    ["reprocessMany: null", (c) => c.change("reprocessMany", REPROCESS_BULK), 200, null],
    [
      "reprocessMany: number instead of boolean",
      (c) => c.change("reprocessMany", REPROCESS_BULK),
      200,
      { queued: 1 },
    ],
    [
      "reprocessMany: zero instead of boolean",
      (c) => c.change("reprocessMany", REPROCESS_BULK),
      200,
      { queued: 0 },
    ],
    [
      "reprocessMany: string instead of boolean",
      (c) => c.change("reprocessMany", REPROCESS_BULK),
      200,
      { queued: "true" },
    ],
    [
      "reprocessMany: unexpected 200 error envelope",
      (c) => c.change("reprocessMany", REPROCESS_BULK),
      200,
      { error: { code: "unavailable", message: "No.", temporary: true } },
    ],
    ["purgeJobs: empty object", (c) => c.change("purgeJobs", PURGE), 200, {}],
    ["purgeJobs: null", (c) => c.change("purgeJobs", PURGE), 200, null],
    ["purgeJobs: done without counts", (c) => c.change("purgeJobs", PURGE), 200, { done: true }],
    [
      "purgeJobs: truthy string done",
      (c) => c.change("purgeJobs", PURGE),
      200,
      { deleted: 1, done: "yes", left: 0 },
    ],
    [
      "purgeJobs: negative deleted",
      (c) => c.change("purgeJobs", PURGE),
      200,
      { deleted: -1, done: true, left: 0 },
    ],
    [
      "purgeJobs: contradictory done: false with left: 0",
      (c) => c.change("purgeJobs", PURGE),
      200,
      { deleted: 1, done: false, left: 0 },
    ],
    [
      "purgeJobs: done: false with string left",
      (c) => c.change("purgeJobs", PURGE),
      200,
      { deleted: 1, done: false, left: "5" },
    ],
    [
      "purgeJobs: done: false with negative left",
      (c) => c.change("purgeJobs", PURGE),
      200,
      { deleted: 1, done: false, left: -1 },
    ],
    [
      "purgeJobs: unexpected 200 error envelope",
      (c) => c.change("purgeJobs", PURGE),
      200,
      { error: "oops" },
    ],
  ])(
    "returns unknown without resubmitting on malformed HTTP 2xx write response (%s)",
    async (_, run, status, body) => {
      const { client, send } = clientOf(RUST, [status, body], [200, { deleted: 1 }]);

      expect(await run(client)).toBe("unknown");
      expect(send).toHaveBeenCalledTimes(1);
    },
  );
});

describe("a change that the server does in parts", () => {
  type Answer = Parameters<typeof clientOf>[1];
  const part = (left: number, done = false): Answer => [200, { deleted: 10_000, done, left }];
  const purge = async (...answers: Answer[]) => {
    const { client, send } = clientOf(RUST, ...answers);
    const outcome = await client.change("purgeJobs", { queues: ["a"], statuses: [] });

    return { bodies: send.mock.calls.map(([, { body }]) => body), outcome };
  };

  it("is sent until all of it is done, also if a worker still has some", async () => {
    const { bodies, outcome } = await purge(part(20_000), part(10_000), part(3, true));
    const once = JSON.stringify({ queues: ["a"], statuses: null });

    expect(outcome).toBe("done");
    expect(bodies).toEqual([once, once, once]);
  });

  it.each<[string, Answer]>([
    ["the server gets nowhere, as new ones come", part(20_000)],
    ["there are more than before", part(20_001)],
    ["the server says no", [403, { error: { code: "read_only", message: "No." } }]],
    ["no answer comes", [502, "<html>"]],
    ["a malformed 200 object arrives", [200, {}]],
    ["a null 200 body arrives", [200, null]],
    [
      "an unexpected 200 error envelope arrives",
      [200, { error: { code: "internal", message: "Oops" } }],
    ],
    [
      "a contradictory done: false with left: 0 arrives",
      [200, { deleted: 10, done: false, left: 0 }],
    ],
    ["a non-integer left arrives", [200, { deleted: 10, done: false, left: "5" }]],
  ])("ends with a part of it if %s", async (_, second) => {
    const { bodies, outcome } = await purge(part(20_000), second, part(0, true));

    expect(outcome).toBe("partly");
    expect(bodies).toHaveLength(2);
  });

  it("isn't even a part if the first request has no answer", async () => {
    expect(await purge([502, "<html>"], part(0, true))).toMatchObject({ outcome: "unknown" });
  });
});

describe("a request that ends early", () => {
  let answer: (response: Response) => void;
  const signals: AbortSignal[] = [];
  /** Unlike a browser, it doesn't care about the end of a request, and answers all the same. */
  const send = vi.fn((_url: string, init: RequestInit) => {
    signals.push(init.signal as AbortSignal);

    return new Promise<Response>((resolve) => {
      answer = resolve;
    });
  });
  const client = createClient(GO, "", send);
  const version = () => Response.json({ data: { version: "v1" } });

  beforeEach(() => {
    vi.useFakeTimers();
    signals.length = 0;
    send.mockClear();
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it("isn't even sent if its end came first", async () => {
    await expect(client.ask("version", null, AbortSignal.abort("gone"))).rejects.toBe("gone");
    expect(send).not.toHaveBeenCalled();
  });

  it("ends at the server too, and gives no answer any more", async () => {
    const controller = new AbortController();
    const asking = client.ask("version", null, controller.signal);
    controller.abort("gone");
    answer(version());

    await expect(asking).rejects.toBe("gone");
    expect(signals[0]?.aborted).toBe(true);
  });

  it("has a time limit, and a late answer is none", async () => {
    const asking = failureOf(client.ask("version", null));
    await vi.advanceTimersByTimeAsync(graphql.timeLimitMs - 1);
    expect(signals[0]?.aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    expect(signals[0]?.aborted).toBe(true);
    answer(version());

    expect(await asking).toMatchObject({ reason: "timed_out", temporary: false });
  });

  it("has an unknown end if it is a change", async () => {
    const changing = client.change("deleteTorrents", A_TORRENT);
    await vi.advanceTimersByTimeAsync(graphql.timeLimitMs);
    answer(Response.json({ data: { torrent: { delete: null } } }));

    expect(await changing).toBe("unknown");
  });

  it("leaves nothing behind once it has its answer", async () => {
    const controller = new AbortController();
    const asking = client.ask("version", null, controller.signal);
    answer(version());

    expect(await asking).toBe("v1");
    expect(vi.getTimerCount()).toBe(0);
    controller.abort();
    expect(signals[0]?.aborted).toBe(false);
  });
});
