import type { Backend, Choice, OperationName } from "./backend";
import { ApiError, type EndOfPage, endsPage, IS_A_NO, SIGNED_OUT } from "./failure";
import type { Change, Changes, Question, Questions } from "./types";

type Send = (url: string, init: RequestInit) => Promise<Response>;

/**
 * `partly`: the server has done a part of it. Whether it has done more, or still will, is open.
 * `unknown`: no answer came. The server may have done it, or may still do it.
 */
export type Outcome = "done" | "partly" | "unknown";

/** The one way from the app to a server. */
export type Client = {
  /** The selected server's page limit for this question, if any. */
  lastPage: (question: Question) => number | undefined;
  /** Ends with an answer or an `ApiError`, or with the reason of `signal` once that is aborted. */
  ask: <Q extends Question>(
    question: Q,
    request: Questions[Q][0],
    signal?: AbortSignal,
  ) => Promise<Questions[Q][1]>;
  /**
   * Ends with an `ApiError` only if the server said no to all of it. Has no signal, as nobody could say
   * what became of a change that was given up.
   */
  change: <C extends Change>(change: C, request: Changes[C]) => Promise<Outcome>;
  /** Why only a new page can go on, or `null` as long as this one can. */
  endOfPage: () => EndOfPage | null;
  /** Calls `listener` when `endOfPage` changes. Returns how to stop that. */
  subscribe: (listener: () => void) => () => void;
};

function parse(text: string): unknown {
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return undefined;
  }
}

export function createClient(
  choice: Choice,
  origin: string,
  send: Send = (url, init) => fetch(url, init),
): Client {
  const listeners = new Set<() => void>();
  let end: EndOfPage | null = null;

  function selected(name: OperationName) {
    const backend = choice[name] as Backend;

    return { backend, operation: backend.operations[name] };
  }

  async function call(name: OperationName, request: never, signal?: AbortSignal): Promise<unknown> {
    signal?.throwIfAborted();

    const { backend, operation } = selected(name);
    const { body, method, path } = operation.ask(request);
    const stop = new AbortController();
    const cancel = () => stop.abort();
    let isLate = false;
    const clock = setTimeout(() => {
      isLate = true;
      stop.abort();
    }, backend.timeLimitMs);
    signal?.addEventListener("abort", cancel);

    let status: number;
    let answer: unknown;
    let isLogin: boolean;

    try {
      const response = await send(origin + path, {
        body: body === undefined ? undefined : JSON.stringify(body),
        headers: body === undefined ? undefined : { "Content-Type": "application/json" },
        method,
        // Otherwise the browser would go on to the login and look for an answer there.
        redirect: "manual",
        signal: stop.signal,
      });
      status = response.status;
      isLogin = response.type === "opaqueredirect" || status === 401;
      answer = parse(await response.text());
      // An answer can cross with the end. The end wins.
      stop.signal.throwIfAborted();
    } catch {
      signal?.throwIfAborted();
      throw new ApiError(
        isLate
          ? { message: "The server took too long.", reason: "timed_out", temporary: false }
          : { message: "The server can't be reached.", reason: "unreachable", temporary: true },
      );
    } finally {
      clearTimeout(clock);
      signal?.removeEventListener("abort", cancel);
    }

    const failure = isLogin ? SIGNED_OUT : backend.failure(status, answer);

    if (failure) {
      if (endsPage(failure.reason) && !end) {
        end = failure.reason;
        listeners.forEach((listener) => listener());
      }

      throw new ApiError(failure);
    }

    try {
      return operation.read(answer, request);
    } catch {
      throw new ApiError({
        message: "The server gave an answer that this page doesn't understand.",
        reason: "unclear",
        temporary: false,
      });
    }
  }

  return {
    lastPage: (question) => selected(question).operation.lastPage,
    ask: (question, request, signal) => call(question, request as never, signal) as never,
    change: async (change, request) => {
      for (let left = Infinity; ; ) {
        let nowLeft: number;

        try {
          nowLeft = (await call(change, request as never)) as number;
        } catch (error) {
          if (!(error instanceof ApiError)) {
            throw error;
          }

          if (left < Infinity) {
            return "partly";
          }

          if (!IS_A_NO[error.reason]) {
            return "unknown";
          }

          throw error;
        }

        if (typeof nowLeft !== "number" || !Number.isSafeInteger(nowLeft) || nowLeft < 0) {
          return left < Infinity ? "partly" : "unknown";
        }

        if (nowLeft === 0) {
          return "done";
        }

        // Something can add to it as fast as the server gets on. So this ends in any case.
        if (nowLeft >= left) {
          return "partly";
        }

        left = nowLeft;
      }
    },
    endOfPage: () => end,
    subscribe: (listener) => {
      listeners.add(listener);

      return () => listeners.delete(listener);
    },
  };
}
