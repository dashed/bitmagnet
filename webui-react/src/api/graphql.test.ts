import { describe, expect, it } from "vitest";

import type { QueueMetricsQuery } from "../graphql/generated/graphql";
import { graphql } from "./graphql";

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
