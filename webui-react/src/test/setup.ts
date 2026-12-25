import { afterEach, beforeEach, vi } from "vitest";
import { cleanup, configure } from "@testing-library/react";

// A page is loaded when it is first opened, and a busy machine takes seconds for that.
configure({ asyncUtilTimeout: 20_000 });

// jsdom has no ResizeObserver; Mantine's FloatingIndicator (SegmentedControl)
// requires it, and without the stub whole pages crash to the error boundary
// before the axe assertions ever run.
class ResizeObserverStub {
  observe() {}
  unobserve() {}
  disconnect() {}
}

beforeEach(() => {
  window.localStorage.clear();
  document.documentElement.setAttribute("data-mantine-color-scheme", "light");

  if (typeof globalThis.ResizeObserver === "undefined") {
    globalThis.ResizeObserver =
      ResizeObserverStub as unknown as typeof ResizeObserver;
  }

  Object.defineProperty(window, "matchMedia", {
    configurable: true,
    writable: true,
    value: vi.fn().mockImplementation((query: string) => ({
      addEventListener: vi.fn(),
      addListener: vi.fn(),
      dispatchEvent: vi.fn(),
      matches: false,
      media: query,
      onchange: null,
      removeEventListener: vi.fn(),
      removeListener: vi.fn(),
    })),
  });
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});
