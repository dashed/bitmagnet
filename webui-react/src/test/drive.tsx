// A page that asks through the real `useQuestion` and `useChange`, for `scripts/drive.mjs`. The server
// and the time are the driver's, and do only what the steps say.

import { act, createContext, useContext, useEffect, useState } from "react";
import { createRoot } from "react-dom/client";

import { ApiProvider, type TorrentPage, type TorrentSearch, useChange, useQuestion } from "../api";
import { type Client, createClient } from "../api/client";
import { graphql } from "../api/graphql";
import { createQueryClient, questionOptions } from "../api/questions";
import { Clock } from "./clock";
import { searchAnswer } from "./goAnswers";

const QUESTIONS = ["A", "B", "C"] as const;
const TIME_LIMIT_MS = 100;
/** How long React Query waits before the second try. */
const PAUSE_MS = 1000;

/** Node's: what waits runs first. */
declare const setImmediate: (run: () => void) => void;

type Shown = { nr: number; of: string };
type End = "Done" | "NotDone" | "Unknown";

const searchFor = (query: string): TorrentSearch => ({
  facets: ["content_type"],
  filters: {},
  limit: 20,
  noCache: false,
  order: { descending: true, field: "relevance" },
  page: 1,
  query,
});

/** Go's server, as far as a page needs it here. It answers each search when it is told to. */
class Server {
  readonly requests: {
    /** Until the server has answered. */
    end?: (how: "answer" | "deny" | "fail") => void;
    isGivenUp: boolean;
    of: string;
    /** The time limit of the app. */
    timer: number | undefined;
  }[] = [];
  /** The last one. */
  change?: {
    /** Until the server has done it or said no. */
    isHere: boolean;
    isDone: boolean;
    reply: (response: Response) => void;
    /** The connection breaks. */
    tear: () => void;
    timer: number | undefined;
  };
  changes = 0;

  /** `isDeaf`: an answer still arrives after the app has ended its request. */
  constructor(
    private readonly clock: Clock,
    private readonly isDeaf: boolean,
  ) {}

  /** The timer for the request that is just being sent. Without a time limit it has none. */
  private timer() {
    const timer = this.clock.newest(TIME_LIMIT_MS);
    const isTaken = [...this.requests, this.change].some((one) => one?.timer === timer);

    return isTaken ? undefined : timer;
  }

  readonly send = (_url: string, init: RequestInit) =>
    new Promise<Response>((resolve, reject) => {
      const { query, variables } = JSON.parse(init.body as string) as {
        query: string;
        variables: { queryString: string };
      };

      if (query.trimStart().startsWith("mutation")) {
        const tear = () => reject(new TypeError("Failed to fetch"));
        this.changes += 1;
        this.change = { isDone: false, isHere: true, reply: resolve, tear, timer: this.timer() };
        init.signal?.addEventListener("abort", tear);

        return;
      }

      const request: Server["requests"][number] = {
        isGivenUp: false,
        of: variables.queryString,
        timer: this.timer(),
      };
      const nr = this.requests.push(request);

      request.end = (how) => {
        request.end = undefined;

        if (how === "answer") {
          resolve(Response.json({ data: answerWith(request.of, nr) }));
        } else if (how === "deny") {
          resolve(Response.json({ data: null, errors: [{ message: "No." }] }, { status: 422 }));
        } else if (nr % 2) {
          resolve(new Response("", { status: 503 }));
        } else {
          reject(new TypeError("Failed to fetch"));
        }
      };
      init.signal?.addEventListener("abort", () => {
        request.isGivenUp = true;

        if (!this.isDeaf) {
          reject(new DOMException("Aborted", "AbortError"));
        }
      });
    });

  /** The numbers of the requests without an answer. */
  waiting(isGivenUp: boolean) {
    return this.requests.flatMap((request, index) =>
      request.end && request.isGivenUp === isGivenUp ? [index + 1] : [],
    );
  }
}

/** The title says what it answers, and the total is the number of the request. */
function answerWith(of: string, nr: number) {
  const { search } = searchAnswer.torrentContent;

  return {
    torrentContent: {
      search: {
        ...search,
        items: search.items.slice(0, 1).map((item) => ({ ...item, title: of })),
        totalCount: nr,
      },
    },
  };
}

/** How a page would do it by hand: it shows each answer that comes. */
function useLastAnswer(client: Client, query: string) {
  const [answer, setAnswer] = useState<TorrentPage>();
  const [isFetching, setIsFetching] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    setIsFetching(true);
    client.ask("searchTorrents", searchFor(query), controller.signal).then(
      (next) => {
        setAnswer(next);
        setIsFetching(false);
      },
      () => setIsFetching(false),
    );

    return () => controller.abort();
  }, [client, query]);

  return { answer, isError: false, isFetching, refetch: () => Promise.resolve() };
}

function PageByHand({ client, query }: { client: Client; query: string }) {
  return <Page found={useLastAnswer(client, query)} query={query} />;
}

function PageWithTheHook({ query }: { query: string }) {
  return (
    <Page
      found={useQuestion("searchTorrents", searchFor(query), { keepPrevious: true })}
      query={query}
    />
  );
}

type Found = {
  answer: TorrentPage | undefined;
  isError: boolean;
  isFetching: boolean;
  refetch: () => Promise<unknown>;
};

/** `null` while it waits for a change. */
const ChangeContext = createContext<(() => void) | null>(null);

function Page({ found, query }: { found: Found; query: string }) {
  const change = useContext(ChangeContext);

  return (
    <main data-query={query}>
      {found.answer ? (
        <output data-nr={found.answer.total.count} data-of={found.answer.items[0]?.title} />
      ) : null}
      {found.isError ? <p role="alert" /> : null}
      {found.isFetching ? <progress /> : null}
      <button disabled={found.isFetching} id="again" onClick={() => void found.refetch()} />
      <button disabled={!change} id="change" onClick={() => change?.()} />
    </main>
  );
}

function App({ client, isByHand }: { client: Client; isByHand: boolean }) {
  const [query, setQuery] = useState<string>();
  const [told, setTold] = useState<End>();
  const PageHere = isByHand ? PageByHand : PageWithTheHook;
  const { isPending, send } = useChange("changeTags", {
    onDone: () => setTold("Done"),
    onError: () => setTold("NotDone"),
    onUnknown: () => setTold("Unknown"),
  });

  function change() {
    setTold(undefined);
    send({ change: "put", infoHashes: [], tags: [] });
  }

  return (
    <ChangeContext value={isPending ? null : change}>
      {QUESTIONS.map((of) => (
        <button id={`ask-${of}`} key={of} onClick={() => setQuery(of)} />
      ))}
      <button id="leave" onClick={() => setQuery(undefined)} />
      {query ? <PageHere client={client} query={query} /> : null}
      <aside data-changing={isPending} data-told={told} />
    </ChangeContext>
  );
}

export async function start(container: HTMLElement, bug?: string) {
  const clock = new Clock();
  clock.install();

  const isByHand = bug === "last-answer-wins";
  const server = new Server(clock, isByHand);
  const client = createClient({ ...graphql, timeLimitMs: TIME_LIMIT_MS }, "", server.send);
  const queryClient = createQueryClient();
  const root = createRoot(container);
  let before: string | null = null;
  let changedAt = 0;

  const find = <E extends HTMLElement>(selector: string) => container.querySelector<E>(selector);
  const page = () => find("main")?.dataset["query"] ?? null;
  const cached = (of: string) =>
    queryClient.getQueryCache().find<{ answer: TorrentPage }>({
      exact: true,
      queryKey: questionOptions(client, "searchTorrents", searchFor(of)).queryKey,
    })?.state;
  const isWaiting = () => {
    const of = page();

    return of !== null && cached(of)?.fetchStatus === "fetching";
  };
  const pauses = () => isWaiting() && server.waiting(false).length === 0;

  function shown(): Shown | null {
    const output = find("output");

    return output ? { nr: Number(output.dataset["nr"]), of: output.dataset["of"] ?? "" } : null;
  }

  /** Until nothing happens by itself any more. */
  async function settle() {
    for (let quietRounds = 0; quietRounds < 2; ) {
      await act(async () => {
        quietRounds = clock.runDue() ? 0 : quietRounds + 1;
        await new Promise<void>((resolve) => setImmediate(resolve));
      });
    }

    const now = shown();

    if (page() === null) {
      before = null;
    } else if (now && now.of === page()) {
      before = now.of;
    }
  }

  function press(id: string) {
    const button = find<HTMLButtonElement>(`#${id}`);

    if (!button || button.disabled) {
      return false;
    }

    act(() => button.click());

    return true;
  }

  const isChanging = () => find("aside")?.dataset["changing"] === "true";

  /** The app hears of its change, or gives up waiting. */
  function endChange(how: "lose" | "no" | "yes"): boolean {
    const { change } = server;

    if (!change || !isChanging()) {
      return false;
    }

    changedAt = server.requests.length;

    if (how === "yes") {
      change.reply(Response.json({ data: { torrent: { putTags: null } } }));
    } else if (how === "no") {
      change.isHere = false;
      change.reply(Response.json({ data: null, errors: [{ message: "No." }] }));
    } else if (server.changes % 3 === 0) {
      return clock.end(change.timer);
    } else if (server.changes % 3 === 1) {
      change.tear();
    } else {
      change.reply(new Response("<html>", { status: 502 }));
    }

    return true;
  }

  /** `false` if there is nothing to do it with. */
  function take(action: string, [argument]: unknown[]): boolean {
    switch (action) {
      case "ask":
        return argument !== page() && press(`ask-${String(argument)}`);
      case "again":
      case "change":
        return press(action);
      case "leave":
        return page() !== null && press(action);
      case "answer":
      case "deny":
      case "fail": {
        const end = server.requests[Number(argument) - 1]?.end;
        end?.(action);

        return end !== undefined;
      }
      case "pause_ends":
        return pauses() && clock.end(clock.newest(PAUSE_MS));
      case "time_is_up": {
        const waiting = server.waiting(false);

        return (
          waiting.length > 0 && waiting.every((nr) => clock.end(server.requests[nr - 1]?.timer))
        );
      }
      case "do_change": {
        const { change } = server;

        if (!change?.isHere) {
          return false;
        }

        change.isHere = false;
        change.isDone = true;

        return true;
      }
      case "say_done":
        return server.change?.isDone === true && endChange("yes");
      case "say_no":
        return server.change?.isHere === true && endChange("no");
      case "lose_the_end":
        return endChange("lose");
      default:
        throw new Error(`${action} is no action.`);
    }
  }

  act(() =>
    root.render(
      <ApiProvider with={{ client, queryClient }}>
        <App client={client} isByHand={isByHand} />
      </ApiProvider>,
    ),
  );
  await settle();

  return {
    async close() {
      act(() => root.unmount());
      await settle();
      queryClient.clear();
    },
    state() {
      const of = page();
      const each = <T,>(value: (question: string) => T) => QUESTIONS.map((q) => [q, value(q)]);
      const those = (is: (state: ReturnType<typeof cached>) => boolean) =>
        QUESTIONS.filter((q) => cached(q)?.data !== undefined && is(cached(q)));

      return {
        asked: server.requests.map((request) => request.of),
        at_server: server.change?.isHere ?? false,
        before,
        changed_at: changedAt,
        failed: those((state) => state?.status === "error"),
        has_error: find("[role=alert]") !== null,
        is_busy: find("progress") !== null,
        is_changing: isChanging(),
        is_done: server.change?.isDone ?? false,
        known: each((q) => cached(q)?.data?.answer.total.count ?? 0),
        late: server.waiting(true),
        open: server.waiting(false),
        page: of,
        pauses: pauses(),
        sent: server.requests.length,
        shown: shown(),
        stale: those((state) => state?.isInvalidated === true),
        told: find("aside")?.dataset["told"] ?? null,
        tried: isWaiting() && !pauses() && (cached(of ?? "")?.fetchFailureCount ?? 0) > 0,
      };
    },
    async step(action: string, args: unknown[]) {
      const isTaken = bug !== "refuses-everything" && take(action, args);
      await settle();

      return isTaken;
    },
  };
}
