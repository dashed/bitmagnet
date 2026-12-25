/** Why there is no answer. */
export type Failure = {
  /** The part of the request that is wrong, if the server says so. */
  field?: string;
  /** For people. */
  message: string;
  reason: /** The server isn't the one that this page was made for. A new page is. */
    | "other_server"
    /** The server says no. */
    | "refused"
    /** A login in front of the server has expired, so nothing gets through to it. A new page asks for it. */
    | "signed_out"
    | "timed_out"
    /** Something answered, but not in a way that says what became of the request. */
    | "unclear"
    | "unreachable";
  /** The same request can work a moment later. */
  temporary: boolean;
};

/**
 * Whether the server itself has said that it didn't do what it was asked for. After any other failure of
 * a change nobody knows: only the answer was lost, or the server is still at it.
 */
export const IS_A_NO: Record<Failure["reason"], boolean> = {
  other_server: true,
  refused: true,
  signed_out: true,
  timed_out: false,
  unclear: false,
  unreachable: false,
};

/** The only error that the client gives to the app, except for the end that the app asked for. */
export class ApiError extends Error implements Failure {
  readonly field?: string;
  readonly reason: Failure["reason"];
  readonly temporary: boolean;

  constructor({ field, message, reason, temporary }: Failure) {
    super(message);
    this.name = "ApiError";
    this.field = field;
    this.reason = reason;
    this.temporary = temporary;
  }
}

/**
 * All paths that the app asks are fixed. So if there is nothing, the server is another one than the one
 * that this page came from: one without this API.
 */
export const OTHER_SERVER: Failure = {
  message: "This page is out of date. Reload it.",
  reason: "other_server",
  temporary: false,
};

/** Neither API sends anybody elsewhere, nor asks who somebody is. So something in front of them did. */
export const SIGNED_OUT: Failure = {
  message: "The login has expired. Reload the page.",
  reason: "signed_out",
  temporary: false,
};

/** After these no request of this page can work any more. */
export type EndOfPage = Extract<Failure["reason"], "other_server" | "signed_out">;

export const endsPage = (reason: Failure["reason"]): reason is EndOfPage =>
  reason === "other_server" || reason === "signed_out";
