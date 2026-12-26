import { vi } from "vitest";

import type { paths } from "../api/generated/openapi";

type Method = "get" | "post";
type Answer<P extends keyof paths> = {
  [M in Method]: paths[P][M] extends {
    responses: { 200: { content: { "application/json": infer Body } } };
  }
    ? Body
    : never;
}[Method];
type Answers = { [P in keyof paths]?: Answer<P> };

/**
 * Stands in for the JSON API, as `startGoServer` does for GraphQL. The page asks for everything over JSON
 * that it can, like a browser on trial. What has no answer here isn't found.
 */
export function startJsonServer(answers: Answers) {
  const known = new Map<string, unknown>(Object.entries(answers));
  window.localStorage.setItem("bitmagnet-api", "json");

  vi.stubGlobal("fetch", (url: string | URL) => {
    const body = known.get(new URL(url).pathname);

    return Promise.resolve(
      body === undefined
        ? new Response("404 page not found", { status: 404 })
        : Response.json(body),
    );
  });
}
