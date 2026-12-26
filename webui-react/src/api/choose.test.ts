import { afterEach, beforeEach, describe, expect, it, type MockInstance, vi } from "vitest";

import page from "../../index.html?raw";
import { choose, chooseHere } from "./choose";
import { json } from "./json";

const TAG = '<meta name="bitmagnet-api" content="graphql" />';

/** What goes over JSON. */
const overJson = (list: string | undefined, trial: string | null = null) =>
  Object.entries(choose(list, trial).choice)
    .flatMap(([name, api]) => (api === json ? [name] : []))
    .sort();

describe("the choice of the API", () => {
  it("is GraphQL without a list", () => {
    expect(page.split(TAG)).toHaveLength(2);
    expect(overJson("graphql")).toEqual([]);
    expect(overJson(undefined)).toEqual([]);
    expect(choose("graphql", null).problems).toEqual([]);
    expect(choose(undefined, null).problems).toEqual([]);
  });

  it("is JSON for what is on the list", () => {
    expect(overJson("graphql json=version")).toEqual(["version"]);
    expect(overJson("graphql json=version,searchTorrents")).toEqual(["searchTorrents", "version"]);
    expect(overJson("json")).toEqual(Object.keys(json.operations).sort());
    expect(choose("graphql json=version", null)).toMatchObject({ isTrial: false, problems: [] });
  });

  it("keeps every other read and every change on GraphQL", () => {
    expect(overJson("graphql json=torrent,torrentFiles,jobs,countJobs")).toEqual([
      "countJobs",
      "jobs",
      "torrent",
      "torrentFiles",
    ]);
  });

  it("can send every operation over JSON and still opt into just file search", () => {
    expect(choose("json", null).problems).toEqual([]);
    expect(overJson("graphql json=searchFiles")).toEqual(["searchFiles"]);
  });

  // `constructor` and `toString` are there in every object.
  it.each(["notThere", "constructor", "toString"])(
    "stays at GraphQL and says so if this page can't ask for it over JSON: %s",
    (name) => {
      const { problems } = choose(`graphql json=version,${name}`, null);

      expect(overJson(`graphql json=version,${name}`)).toEqual(["version"]);
      expect(problems).toEqual([
        `This page can't ask for these over JSON, only over GraphQL: ${name}`,
      ]);
    },
  );

  it.each(["", "xml", "json=version", "graphql json=", "graphql json=version,", "json,graphql"])(
    "stays at GraphQL and says so if it can't read the list: %j",
    (list) => {
      expect(overJson(list)).toEqual([]);
      expect(choose(list, null).problems).toEqual([
        `The server names no API that this page knows: ${list}`,
      ]);
    },
  );

  it("is another one in a browser with a trial", () => {
    expect(overJson("graphql", "graphql json=version")).toEqual(["version"]);
    expect(overJson("graphql json=version", "graphql")).toEqual([]);
    expect(choose("graphql json=version", "graphql").isTrial).toBe(true);
  });

  it("doesn't follow a trial that it can't read", () => {
    const { isTrial, problems } = choose("graphql json=version", "xml");

    expect(overJson("graphql json=version", "xml")).toEqual(["version"]);
    expect(isTrial).toBe(false);
    expect(problems).toEqual(["The trial in this browser names no API that this page knows: xml"]);
  });
});

describe("the choice for this page", () => {
  let warn: MockInstance<typeof console.warn>;

  // The setup for all tests restores it after each.
  beforeEach(() => {
    warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
  });

  afterEach(() => {
    document.head.innerHTML = "";
    vi.unstubAllGlobals();
  });

  it("reads the tag as Go fills it in, and tells the console once what it can't do", () => {
    document.head.innerHTML = TAG.replace("graphql", "graphql json=version,notThere");

    const { choice, isTrial } = chooseHere();

    expect(choice.version).toBe(json);
    expect(isTrial).toBe(false);
    expect(warn).toHaveBeenCalledExactlyOnceWith(expect.stringContaining("notThere"));
  });

  it("follows the trial, as README.md says", () => {
    document.head.innerHTML = TAG;
    window.localStorage.setItem("bitmagnet-api", "graphql json=version");

    expect(chooseHere()).toMatchObject({ isTrial: true, problems: [] });
    expect(chooseHere().choice.version).toBe(json);
    expect(warn).not.toHaveBeenCalled();
  });

  it("works in a browser that lets nobody store anything", () => {
    vi.stubGlobal("localStorage", undefined);

    expect(chooseHere().isTrial).toBe(false);
  });
});
