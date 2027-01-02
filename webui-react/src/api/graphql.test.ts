import { describe, expect, it } from "vitest";

import type { QueueMetricsQuery } from "../graphql/generated/graphql";
import { graphql } from "./graphql";
import { json } from "./json";

const bucket = {
  count: 1,
  createdAtBucket: "2024-03-01T00:00:00Z",
  queue: "process_torrent",
  ranAtBucket: "2024-03-01T00:00:00Z",
  status: "processed",
} as const;

describe("how long jobs waited", () => {
  // What Go's library writes for these times, where a month has 730 hours.
  it.each([
    ["PT0.000006S", 0.000006],
    ["PT1M11.5S", 71.5],
    ["PT23H59M58.123456S", 86_398.123456],
    ["P3DT4H", 273_600],
    ["P1Y2M1W", 31_536_000 + 2 * 2_628_000 + 604_800],
    [null, null],
  ])("%s", (latency, waitedSeconds) => {
    const answer: QueueMetricsQuery = { queue: { metrics: { buckets: [{ ...bucket, latency }] } } };

    const asked = { bucketDuration: "day", lastSeconds: null, queue: null } as const;

    expect(graphql.operations.queueMetrics.read({ data: answer }, asked)).toEqual([
      { ...bucket, waitedSeconds },
    ]);
  });
});

describe("unbounded daily torrent metrics", () => {
  it("omits from/startTime when lastSeconds is null", () => {
    const asked = { bucketDuration: "day", lastSeconds: null, source: "dht" } as const;

    const jsonReq = json.operations.torrentMetrics.ask(asked);
    expect(jsonReq.path).toBe("/api/torrents/metrics");
    expect(jsonReq.body).toEqual({
      bucket: "day",
      from: undefined,
      source: ["dht"],
    });

    const gqlReq = graphql.operations.torrentMetrics.ask(asked);
    expect((gqlReq.body as { variables: { input: unknown } }).variables.input).toEqual({
      bucketDuration: "day",
      sources: ["dht"],
      startTime: undefined,
    });
  });
});
