import { createMemoryHistory, RouterProvider } from "@tanstack/react-router";
import { render, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import "../i18n/i18n";
import { createAppRouter } from "../appRouter";
import { AppProviders } from "../providers/AppProviders";

afterEach(() => {
  vi.unstubAllGlobals();
});

it.each([
  // In a tab that stays open while Rust takes over from Go, `/graphql` is gone.
  ["the server is another one", 404, /The server was updated/],
  ["the login has expired", 401, /The login has expired/],
])("asks once to reload the page if %s", async (_, status, why) => {
  vi.stubGlobal("fetch", () => Promise.resolve(new Response("No.", { status })));
  const router = createAppRouter({
    history: createMemoryHistory({ initialEntries: ["/app/dashboard"] }),
  });
  await router.load();
  render(
    <AppProviders>
      <RouterProvider router={router} />
    </AppProviders>,
  );

  expect(await screen.findByRole("heading", { name: "Reload this page" })).toBeTruthy();
  expect(screen.getAllByRole("alert")).toHaveLength(1);
  expect(screen.getByText(why)).toBeTruthy();
  expect(screen.getByRole("button", { name: "Reload" })).toBeTruthy();
});

it.each([
  ["nothing", null, 0],
  ["an API for a trial", "graphql", 1],
])("says so if this browser has chosen %s", async (_, trial, signs) => {
  if (trial) {
    window.localStorage.setItem("bitmagnet-api", trial);
  }

  vi.stubGlobal("fetch", () => new Promise(() => undefined));
  const router = createAppRouter({
    history: createMemoryHistory({ initialEntries: ["/app/dashboard"] }),
  });
  await router.load();
  render(
    <AppProviders>
      <RouterProvider router={router} />
    </AppProviders>,
  );

  expect(await screen.findByRole("banner")).toBeTruthy();
  expect(screen.queryAllByText("API trial")).toHaveLength(signs);
});
