import { MantineProvider } from "@mantine/core";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { expect, it } from "vitest";

import openapi from "../../../bitmagnet-rs/crates/bitmagnet-api/openapi.json";
import { ApiProvider } from "../api";
import { choose } from "../api/choose";
import { createClient } from "../api/client";
import { createQueryClient } from "../api/questions";
import "../i18n/i18n";
import { QueueJobsSection } from "../routes/queue/QueueJobsSection";
import { DEFAULT_QUEUE_PAGE_SIZE } from "../routes/queue/constants";
import { queueJobsAnswer } from "./goAnswers";

const JOBS = "/api/queue/jobs";
const MORE = /More jobs match/;
const next = () => screen.getByRole<HTMLButtonElement>("button", { name: "Next" });

it("takes the last JSON jobs page from the same contract as the server", () => {
  const { maximum } = openapi.components.schemas.QueueJobsRequest.properties.page;
  const { choice } = choose("graphql json=jobs", null);
  expect(choice.jobs.operations.jobs).toMatchObject({ lastPage: maximum });
  expect(choose("graphql json=countJobs", null).choice.jobs.operations.jobs).not.toHaveProperty(
    "lastPage",
  );
});

type Page = { limit: number; page: number };

// Reduce the bound to two pages so a click reaches it. As in the service, a row
// after those returned sets hasNextPage, even on the last page it accepts.
function open(path: typeof JOBS | "/graphql", extra: number, waitOnSecond?: Promise<void>) {
  const { choice } = choose(path === JOBS ? "graphql json=jobs" : "graphql json=countJobs", null);
  const jobs = { ...choice.jobs.operations.jobs, lastPage: 2 };
  const bounded = { ...choice, jobs: { ...choice.jobs, operations: { jobs } } };
  const pages: number[] = [];
  const total = 2 * DEFAULT_QUEUE_PAGE_SIZE + extra;
  const send = async (url: string, init: RequestInit) => {
    if (url !== path || init.method !== "POST" || typeof init.body !== "string") {
      return new Response("", { status: 400 });
    }
    const body: unknown = JSON.parse(init.body);
    const { page, limit } =
      path === JOBS ? (body as Page) : (body as { variables: { input: Page } }).variables.input;
    pages.push(page);
    if (page === 2) {
      await waitOnSecond;
    }

    const sample = queueJobsAnswer.queue.jobs;
    const length = Math.max(0, Math.min(limit, total - (page - 1) * limit));
    const items = Array.from({ length }, (_, i) => ({
      ...sample.items[0],
      id: `page-${page}-job-${i}`,
    }));
    const counts = {
      queue: [{ ...sample.aggregations.queue[0], count: total }],
      status: [{ ...sample.aggregations.status[0], count: total }],
    };
    const hasNextPage = page * limit < total;
    const result = { aggregations: counts, hasNextPage, items, totalCount: total };

    return Response.json(
      path === JOBS ? { counts, hasNextPage, items, total } : { data: { queue: { jobs: result } } },
    );
  };
  const client = createClient(path === JOBS ? bounded : choice, "", send);
  render(
    <ApiProvider with={{ client, isTrial: false, queryClient: createQueryClient() }}>
      <MantineProvider>
        <QueueJobsSection />
      </MantineProvider>
    </ApiProvider>,
  );

  return pages;
}

function cannotLeaveTheLastPage(pages: number[]) {
  const disabled = next().disabled;
  fireEvent.click(next());
  expect(pages).toEqual([1, 2]);
  expect(disabled).toBe(true);
}

it("does not ask past the limit while the preceding page is still visible", async () => {
  let release!: () => void;
  const waiting = new Promise<void>((resolve) => {
    release = resolve;
  });
  const pages = open(JOBS, 0, waiting);
  try {
    await screen.findByText("page-1-job-0");
    fireEvent.click(next());
    await waitFor(() => expect(pages).toEqual([1, 2]));
    screen.getByText("page-1-job-0");
    expect(screen.queryByText(MORE)).toBeNull();
    cannotLeaveTheLastPage(pages);
  } finally {
    release();
  }
  await screen.findByText("page-2-job-0");
  cannotLeaveTheLastPage(pages);
  expect(screen.queryByText(MORE)).toBeNull();
});

it("shows that more jobs match at the JSON limit and can go back", async () => {
  const pages = open(JOBS, 1);
  await screen.findByText("page-1-job-0");
  fireEvent.click(next());
  await screen.findByText("page-2-job-0");
  cannotLeaveTheLastPage(pages);
  screen.getByText(MORE);

  fireEvent.click(screen.getByRole("button", { name: "Previous" }));
  await screen.findByText("page-1-job-0");
  expect(next().disabled).toBe(false);
  expect(screen.queryByText(MORE)).toBeNull();
});

it("can still ask GraphQL for the next page when only the count goes over JSON", async () => {
  const pages = open("/graphql", 1);
  await screen.findByText("page-1-job-0");
  fireEvent.click(next());
  await screen.findByText("page-2-job-0");
  fireEvent.click(next());
  await screen.findByText("page-3-job-0");
  expect(pages).toEqual([1, 2, 3]);
  expect(next().disabled).toBe(true);
  expect(screen.queryByText(MORE)).toBeNull();
});
