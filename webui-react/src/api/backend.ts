import type { Failure } from "./failure";
import type { Changes, Question, Questions } from "./types";

/** One request, still without the address of the server. */
export type HttpRequest = { body?: unknown; method: "GET" | "POST"; path: string };

/**
 * How one server is asked one thing. Both parts only translate. The request is sent by the client,
 * so neither can forget its time limit, its end or its errors.
 */
export type Operation<Request, Answer> = {
  /** The highest page the server accepts, even if there are more rows. */
  readonly lastPage?: number;
  ask: (request: Request) => HttpRequest;
  read: (body: unknown, request: Request) => Answer;
};

type Operations = { [Q in Question]: Operation<Questions[Q][0], Questions[Q][1]> } & {
  /**
   * The answer says how much of the change is left, 0 if it is done. A server can do a large one in
   * parts, and then the client sends the same request again.
   */
  [C in keyof Changes]: Operation<Changes[C], number>;
};
export type OperationName = keyof Operations;

/** A server that the app can work with, or the part of it that is there so far. */
export type Backend<Name extends OperationName = OperationName> = Rules & {
  operations: Pick<Operations, Name>;
};

/** Which server does each thing. It stays as it is for as long as the page is open. */
export type Choice = { readonly [Name in OperationName]: Backend<Name> };

type Rules = {
  /** Why this isn't an answer, or `null` if it is one. */
  failure: (status: number, body: unknown) => Failure | null;
  /** After this time nobody waits for an answer any more. It is longer than the server's own limit. */
  timeLimitMs: number;
};

export const secondsAgo = (seconds: number) => new Date(Date.now() - seconds * 1000).toISOString();

/** For the app, an empty list means all. The servers want no list then. */
export const unlessEmpty = <T>(list: T[]) => (list.length > 0 ? list : undefined);
