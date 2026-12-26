import type { Choice, OperationName } from "./backend";
import { graphql } from "./graphql";
import { json } from "./json";

/** Where a browser keeps its own choice for a trial. README.md says how. */
const TRIAL_KEY = "bitmagnet-api";

const NAMES = Object.keys(graphql.operations) as OperationName[];

export type Chosen = {
  choice: Choice;
  /** This browser has its own choice. */
  isTrial: boolean;
  /** What was asked for and can't be done, for the console. */
  problems: string[];
};

/** The names for JSON in `graphql`, `json` or `graphql json=version,searchTorrents`. `null`: none of these. */
function parse(text: string): readonly string[] | null {
  if (text === "json") {
    return NAMES;
  }

  const found = /^graphql(?: json=([a-zA-Z]+(?:,[a-zA-Z]+)*))?$/.exec(text);

  return found && (found[1]?.split(",") ?? []);
}

/**
 * The one place that decides how each thing is asked: over JSON if it is on the list and this build can do
 * that, or else over GraphQL. The list is the one of this browser, or else the one of the page.
 */
export function choose(page: string | undefined, trial: string | null): Chosen {
  const problems: string[] = [];

  function read(text: string, where: string) {
    const names = parse(text);

    if (!names) {
      problems.push(`${where} names no API that this page knows: ${text}`);
    }

    return names;
  }

  const ofTrial = trial === null ? null : read(trial, "The trial in this browser");
  const names = ofTrial ?? (page === undefined ? null : read(page, "The server")) ?? [];
  const isReady = (name: string) => Object.hasOwn(json.operations, name);
  const missing = names.filter((name) => !isReady(name));

  if (missing.length > 0) {
    problems.push(
      `This page can't ask for these over JSON, only over GraphQL: ${missing.join(", ")}`,
    );
  }

  return {
    choice: Object.fromEntries(
      NAMES.map((name) => [name, names.includes(name) && isReady(name) ? json : graphql]),
      // It has every name, and `json` only where it is ready.
    ) as unknown as Choice,
    isTrial: ofTrial !== null,
    problems,
  };
}

function storedTrial(): string | null {
  try {
    return window.localStorage.getItem(TRIAL_KEY);
  } catch {
    // The browser doesn't let this page store anything.
    return null;
  }
}

/** For this page. The server that delivered it has filled in `<meta name="bitmagnet-api">`. */
export function chooseHere(): Chosen {
  const tag = document.querySelector<HTMLMetaElement>('meta[name="bitmagnet-api"]');
  const chosen = choose(tag?.content, storedTrial());
  chosen.problems.forEach((problem) => console.warn(problem));

  return chosen;
}
