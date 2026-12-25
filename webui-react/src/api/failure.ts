/** Why there is no answer. */
export type Failure = {
  /** The part of the request that is wrong, if the server says so. */
  field?: string;
  /** For people. */
  message: string;
  reason: /** The server isn't the one that this page was made for. A new page is. */
    | "other_server"
    /** It answered, but not with what was asked for. */
    | "refused"
    | "timed_out"
    | "unreachable";
  /** The same request can work a moment later. */
  temporary: boolean;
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
