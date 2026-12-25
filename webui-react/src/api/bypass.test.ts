import { ESLint } from "eslint";

/** Pretends that a page has this text, and says which rules refuse it. */
async function refusedBy(text: string) {
  const eslint = new ESLint({ ruleFilter: ({ ruleId }) => ruleId.startsWith("no-restricted-") });
  const [result] = await eslint.lintText(text, { filePath: "src/routes/HealthPage.tsx" });

  return result?.messages.map(({ message, ruleId }) => ruleId ?? message);
}

describe("a page that goes around the client", () => {
  it.each([
    ['import { useQuery } from "@tanstack/react-query";', "no-restricted-imports"],
    ['import { GraphQLClient } from "graphql-request";', "no-restricted-imports"],
    ['import { VersionDocument } from "../graphql/generated/graphql";', "no-restricted-imports"],
    ['import type { VersionQuery } from "../graphql/generated/graphql";', "no-restricted-imports"],
    ['import { createClient } from "../api/client";', "no-restricted-imports"],
    ['export { json } from "../api/json";', "no-restricted-imports"],
    ['void import("../graphql/generated/graphql");', "no-restricted-syntax"],
    ['void import("../api/client");', "no-restricted-syntax"],
    ['void import("@tanstack/react-query");', "no-restricted-syntax"],
    ['void fetch("/graphql");', "no-restricted-globals"],
    ["new XMLHttpRequest();", "no-restricted-globals"],
    ['void window.fetch("/graphql");', "no-restricted-properties"],
    ['navigator.sendBeacon("/graphql");', "no-restricted-properties"],
  ])("is refused: %s", async (text, rule) => {
    expect(await refusedBy(text)).toEqual([rule]);
  });

  it("may use what the client offers", async () => {
    expect(await refusedBy('import { useQuestion } from "../api";\nvoid useQuestion;')).toEqual([]);
  });
});
