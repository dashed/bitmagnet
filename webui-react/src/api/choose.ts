import type { IncompleteBackend } from "./backend";
import { graphql } from "./graphql";
import { json, type MissingInJson } from "./json";

/**
 * The JSON API can't do everything yet. This constant only compiles as `false` while something is
 * missing, and only as `true` once nothing is. Then it goes, with all that asks for it.
 */
export const JSON_IS_COMPLETE: [MissingInJson] extends [never] ? true : false = false;

/** What the page says, in `<meta name="bitmagnet-api">`. The server that delivers it fills that in. */
export function namedApi(page: Document): string | undefined {
  return page.querySelector<HTMLMetaElement>('meta[name="bitmagnet-api"]')?.content;
}

/**
 * Go's GraphQL unless JSON is named. While the JSON API is incomplete, it has to be allowed as well, and
 * only tests and development do that.
 */
export function chooseBackend(
  name: string | undefined,
  allowIncomplete: boolean,
): IncompleteBackend {
  return name === "json" && (JSON_IS_COMPLETE || allowIncomplete) ? json : graphql;
}
