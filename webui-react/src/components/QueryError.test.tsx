import { MantineProvider } from "@mantine/core";
import { fireEvent, render, screen } from "@testing-library/react";
import { expect, it, vi } from "vitest";

import "../i18n/i18n";
import { ApiError } from "../api";
import { QueryError } from "./QueryError";

const failure = (temporary: boolean) =>
  new ApiError({ message: "Too many requests at once.", reason: "refused", temporary });

it.each([
  ["that it can work in a moment", failure(true), /Try again in a moment/],
  ["that something went wrong", failure(false), /Something went wrong/],
  ["that something went wrong, for any other error", new Error("No."), /Something went wrong/],
])("says %s", (_, error, title) => {
  const onRetry = vi.fn();
  render(
    <MantineProvider>
      <QueryError error={error} onRetry={onRetry} />
    </MantineProvider>,
  );

  expect(screen.getByText(title)).toBeTruthy();
  expect(screen.getByText(error.message)).toBeTruthy();
  fireEvent.click(screen.getByRole("button", { name: "Retry" }));
  expect(onRetry).toHaveBeenCalledTimes(1);
});
