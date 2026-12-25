import { vi } from "vitest";

type Variables = Record<string, unknown>;
type AnswerFor = (variables: Variables) => object | Promise<object>;
type Answer = object | AnswerFor;

export type GoServer = {
  /** Sets the answers to operations, by name. The others stay as they are. */
  answer: (answers: Record<string, Answer>) => void;
  /** The variables of each request for this operation, in order. */
  asked: (operation: string) => Variables[];
};

/**
 * Stands in for Go's GraphQL server. It takes the place of `fetch`, below the whole client, so a test
 * runs the client too and doesn't depend on how that is built.
 *
 * An operation without an answer gets an error, as an unknown one does from the real server.
 */
export function startGoServer(answers: Record<string, Answer> = {}): GoServer {
  const known = new Map(Object.entries(answers));
  const requests: { operation: string; variables: Variables }[] = [];

  vi.stubGlobal("fetch", async (url: string | URL, init?: RequestInit) => {
    const path = new URL(url).pathname;

    if (path !== "/graphql" || init?.method !== "POST" || typeof init.body !== "string") {
      return new Response("404 page not found", { status: 404 });
    }

    const { query, variables = {} } = JSON.parse(init.body) as {
      query: string;
      variables?: Variables;
    };
    const operation = /^\s*(?:query|mutation)\s+(\w+)/.exec(query)?.[1] ?? "";
    requests.push({ operation, variables });

    const answer = known.get(operation);
    const body = answer
      ? { data: typeof answer === "function" ? await (answer as AnswerFor)(variables) : answer }
      : { data: null, errors: [{ message: `This test has no answer to ${operation}` }] };

    return new Response(JSON.stringify(body), {
      headers: { "Content-Type": "application/json" },
      status: 200,
    });
  });

  return {
    answer: (more) => {
      for (const [operation, answer] of Object.entries(more)) {
        known.set(operation, answer);
      }
    },
    asked: (operation) =>
      requests
        .filter((request) => request.operation === operation)
        .map((request) => request.variables),
  };
}
