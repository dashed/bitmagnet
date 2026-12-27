import { vi } from "vitest";

import recorded from "./recorded/answers.json?raw";
import paired from "./recorded/requests.json";

export type Api = "graphql" | "json";
export type Answer = { body: unknown; status: number };

type Answers = Record<Api, Answer>;

export const { answers, from_the_other_server: fromTheOtherServer } = JSON.parse(recorded) as {
  answers: Record<string, Answers>;
  from_the_other_server: Answers;
};

export function request(path: string, init?: RequestInit) {
  const body = init?.body;
  if (body != null && typeof body !== "string") {
    throw new Error("Recorded requests only contain JSON.");
  }
  return {
    body: body == null ? null : (JSON.parse(body) as unknown),
    method: init?.method,
    path,
  };
}

// Both servers can answer. A wrong choice can still render the same film and files.
export function startRecordedServer(names: readonly (keyof typeof paired)[]) {
  const replies = new Map<string, { label: string; answer: Answer }>();
  for (const name of names) {
    for (const api of ["graphql", "json"] as const) {
      replies.set(JSON.stringify(paired[name][api]), {
        label: api + " " + name,
        answer: answers[name][api],
      });
    }
  }

  const sent: { asked: ReturnType<typeof request>; label: string }[] = [];
  vi.stubGlobal("fetch", (url: string, init: RequestInit) => {
    const { pathname, search } = new URL(url);
    const asked = request(pathname + search, init);
    const reply = replies.get(JSON.stringify(asked));
    sent.push({ asked, label: reply?.label ?? "unrecorded" });
    return Promise.resolve(
      reply
        ? Response.json(reply.answer.body, { status: reply.answer.status })
        : new Response("", { status: 400 }),
    );
  });

  const tag = document.createElement("meta");
  tag.name = "bitmagnet-api";
  document.head.append(tag);
  return {
    sent,
    tag,
    stop: () => {
      tag.remove();
      vi.unstubAllGlobals();
    },
  };
}
