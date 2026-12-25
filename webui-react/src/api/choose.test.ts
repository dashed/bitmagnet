import page from "../../index.html?raw";
import { chooseBackend, namedApi } from "./choose";
import { graphql } from "./graphql";
import { json } from "./json";

const parsed = (html: string) => new DOMParser().parseFromString(html, "text/html");

describe("the choice of the API", () => {
  it("is GraphQL in the page as it is built", () => {
    expect(namedApi(parsed(page))).toBe("graphql");
  });

  it("can be changed by the server in one place, as README.md says", () => {
    const tag = '<meta name="bitmagnet-api" content="graphql" />';

    expect(page.split(tag)).toHaveLength(2);
    expect(namedApi(parsed(page.replace(tag, tag.replace("graphql", "json"))))).toBe("json");
  });

  it.each([undefined, "", "graphql", "JSON", "xml"])("falls back to GraphQL for %j", (name) => {
    expect(chooseBackend(name, false)).toBe(graphql);
    expect(chooseBackend(name, true)).toBe(graphql);
  });

  it("only takes JSON when it can do everything, except in tests and development", () => {
    expect(chooseBackend("json", false)).toBe(graphql);
    expect(chooseBackend("json", true)).toBe(json);
  });
});
