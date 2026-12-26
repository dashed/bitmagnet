import { fireEvent, render, screen } from "@testing-library/react";
import { expect, it, vi } from "vitest";

import "../../i18n/i18n";
import { QueueReprocessBatchDialog } from "./QueueReprocessBatchDialog";

function openDialog() {
  const onConfirm = vi.fn();
  const dialog = (open: boolean) => (
    <QueueReprocessBatchDialog
      error={null}
      isPending={false}
      onClose={() => undefined}
      onConfirm={onConfirm}
      open={open}
    />
  );
  const { rerender } = render(dialog(true));

  return {
    /** Ticks only what has to be ticked. */
    confirm: () => {
      fireEvent.click(screen.getByRole("checkbox", { name: /I understand/ }));
      fireEvent.click(screen.getByRole("button", { name: "Enqueue jobs" }));
    },
    onConfirm,
    openAgain: () => {
      rerender(dialog(false));
      rerender(dialog(true));
    },
  };
}

const purgeBox = () => screen.getByRole<HTMLInputElement>("checkbox", { name: "Purge queue jobs" });

// Go truncates the table with the jobs of all queues.
it("keeps the jobs of the queue unless somebody asks for the opposite", () => {
  const { confirm, onConfirm } = openDialog();
  confirm();

  expect(onConfirm).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ purge: false }));
});

it("forgets that somebody has asked for it when it is opened again", () => {
  const { confirm, onConfirm, openAgain } = openDialog();
  fireEvent.click(purgeBox());
  openAgain();
  confirm();

  expect(onConfirm).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ purge: false }));
});

it("says beside the box what it does, and does it if asked", () => {
  const { confirm, onConfirm } = openDialog();
  const hint = document.getElementById(purgeBox().getAttribute("aria-describedby") ?? "");

  expect(hint?.textContent).toMatch(/empties the whole queue first: all jobs of every kind/);
  fireEvent.click(purgeBox());
  confirm();
  expect(onConfirm).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ purge: true }));
});
