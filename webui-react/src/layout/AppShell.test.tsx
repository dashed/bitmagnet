import { createMemoryHistory, RouterProvider } from "@tanstack/react-router";
import { render, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";

import "../i18n/i18n";
import { createAppRouter } from "../appRouter";
import { AppProviders } from "../providers/AppProviders";

afterEach(() => {
  vi.unstubAllGlobals();
});

// In a tab that stays open while Rust takes over from Go, `/graphql` is gone.
it("asks once to reload the page if the server is another one", async () => {
  vi.stubGlobal("fetch", () =>
    Promise.resolve(new Response("404 page not found", { status: 404 })),
  );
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
  expect(screen.getByRole("button", { name: "Reload" })).toBeTruthy();
});
