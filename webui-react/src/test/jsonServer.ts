import { vi } from "vitest";

import type { components, paths } from "../api/generated/openapi";

type Method = "get" | "post";
type Answer<P extends keyof paths> = {
  [M in Method]: paths[P][M] extends {
    responses: { 200: { content: { "application/json": infer Body } } };
  }
    ? Body
    : never;
}[Method];
type Answers = { [P in keyof paths]?: Answer<P> };

function noAnswer(path: string): components["schemas"]["ErrorAnswer"] {
  const message = `This test has no answer to ${path}`;

  return { error: { code: "internal", message, temporary: false } };
}

/**
 * Stands in for the JSON API, as `startGoServer` does for GraphQL. The page asks for everything over JSON
 * that it can, like a browser on trial. A path without an answer gets an error.
 */
export function startJsonServer(answers: Answers) {
  const known = new Map<string, unknown>(Object.entries(answers));
  window.localStorage.setItem("bitmagnet-api", "json");

  vi.stubGlobal("fetch", (url: string | URL) => {
    const path = new URL(url).pathname;

    return Promise.resolve(
      known.has(path)
        ? Response.json(known.get(path))
        : Response.json(noAnswer(path), { status: 500 }),
    );
  });
}
