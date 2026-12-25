import { QueryClient } from "@tanstack/react-query";

import type { Client } from "./client";
import { ApiError } from "./failure";
import type { Question, Questions } from "./types";

/** What the app remembers of the answers. */
export const createQueryClient = () =>
  new QueryClient({
    defaultOptions: { queries: { refetchOnWindowFocus: false, staleTime: 30_000 } },
  });

/** An answer, and how long the server took for it. */
export type Answered<Q extends Question> = { answer: Questions[Q][1]; tookMs: number };

/**
 * One question for the cache. The key is the question itself, so an answer can only ever be shown for
 * what it answers, however late it comes. And the signal goes along, so a request ends when nobody
 * looks at its question any more.
 *
 * `again` asks the same once more: another number has another answer.
 */
export function questionOptions<Q extends Question>(
  client: Client,
  question: Q,
  request: Questions[Q][0],
  again = 0,
) {
  return {
    queryFn: async ({ signal }: { signal: AbortSignal }): Promise<Answered<Q>> => {
      const startedAt = performance.now();
      const answer = await client.ask(question, request, signal);

      return { answer, tookMs: Math.round(performance.now() - startedAt) };
    },
    queryKey: [question, request, again] as const,
    // Once more, and only if that can help.
    retry: (failures: number, error: Error) =>
      failures < 1 && error instanceof ApiError && error.temporary,
  };
}
