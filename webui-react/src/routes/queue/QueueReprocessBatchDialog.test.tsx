import { fireEvent, render, screen } from "@testing-library/react";
import { expect, it, vi } from "vitest";

import "../../i18n/i18n";
import { QueueReprocessBatchDialog } from "./QueueReprocessBatchDialog";

it("can enqueue a batch without offering to purge the queue", () => {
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

  for (const count of [1, 2]) {
    expect(screen.queryByRole("checkbox", { name: /purge/i })).toBeNull();
    fireEvent.click(screen.getByRole("checkbox", { name: /I understand/ }));
    fireEvent.click(screen.getByRole("button", { name: "Enqueue jobs" }));
    expect(onConfirm).toHaveBeenCalledTimes(count);
    expect(onConfirm).toHaveBeenLastCalledWith({ lookup: "none", rematch: false, torrents: "all" });
    if (count === 1) {
      rerender(dialog(false));
      rerender(dialog(true));
    }
  }
});
