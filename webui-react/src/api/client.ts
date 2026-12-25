import type { IncompleteBackend, Operation, OperationName } from "./backend";
import { ApiError, type EndOfPage, endsPage, IS_A_NO, SIGNED_OUT } from "./failure";
import type { Change, Changes, Question, Questions } from "./types";

type Send = (url: string, init: RequestInit) => Promise<Response>;

/** `unknown`: no answer came. The server may have done it, or may still do it. */
export type Outcome = "done" | "unknown";

/** The one way from the app to a server. */
export type Client = {
  /** Ends with an answer or an `ApiError`, or with the reason of `signal` once that is aborted. */
  ask: <Q extends Question>(
    question: Q,
    request: Questions[Q][0],
    signal?: AbortSignal,
  ) => Promise<Questions[Q][1]>;
  /**
   * Ends with an `ApiError` only if the server said no. Has no signal, as nobody could say what became
   * of a change that was given up.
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
  backend: IncompleteBackend,
  origin: string,
  send: Send = (url, init) => fetch(url, init),
): Client {
  const listeners = new Set<() => void>();
  let end: EndOfPage | null = null;

  async function call(name: OperationName, request: never, signal?: AbortSignal): Promise<unknown> {
    signal?.throwIfAborted();

    const operation = backend.operations[name] as Operation<never, unknown> | undefined;

    if (!operation) {
      throw new ApiError({
        message: `The server can't do this yet: ${name}.`,
        reason: "refused",
        temporary: false,
      });
    }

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
      return operation.read(answer);
    } catch {
      throw new ApiError({
        message: "The server gave an answer that this page doesn't understand.",
        reason: "unclear",
        temporary: false,
      });
    }
  }

  return {
    ask: (question, request, signal) => call(question, request as never, signal) as never,
    change: async (change, request) => {
      try {
        await call(change, request as never);

        return "done";
      } catch (error) {
        if (error instanceof ApiError && !IS_A_NO[error.reason]) {
          return "unknown";
        }

        throw error;
      }
    },
    endOfPage: () => end,
    subscribe: (listener) => {
      listeners.add(listener);

      return () => listeners.delete(listener);
    },
  };
}
