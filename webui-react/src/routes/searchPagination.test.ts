import { describe, expect, it } from "vitest";

import {
  createSearchPagingState,
  evaluateSearchPage,
  getPartialPageStatus,
  MAX_AUTO_BACKEND_RESTARTS,
  MAX_PARTIAL_PAGE_RETRIES,
  resetPagingStateForScope,
} from "./searchPagination";

describe("searchPagination state machine", () => {
  it("establishes backend on page 1 and allows stable paging on the same backend", () => {
    const initial = createSearchPagingState("scope-a");
    expect(
      evaluateSearchPage({
        currentNonce: 0,
        isError: false,
        isPlaceholderData: false,
        page: 1,
        result: { backend: "path_index" },
        state: initial,
      }),
    ).toEqual({ kind: "ready" });

    const established = { ...initial, establishedBackend: "path_index" as const };
    expect(
      evaluateSearchPage({
        currentNonce: 0,
        isError: false,
        isPlaceholderData: false,
        page: 2,
        result: { backend: "path_index" },
        state: established,
      }),
    ).toEqual({ kind: "ready" });
  });

  it("requests an automatic restart when the backend switches mid-pagination within budget", () => {
    const state = {
      ...createSearchPagingState("scope-a"),
      establishedBackend: "path_index" as const,
    };

    expect(
      evaluateSearchPage({
        currentNonce: 0,
        isError: false,
        isPlaceholderData: false,
        page: 2,
        result: { backend: "postgresql" },
        state,
      }),
    ).toEqual({
      from: "path_index",
      kind: "auto_restart",
      to: "postgresql",
    });
  });

  it("never triggers restart on placeholder data or Go null backend or deep-linked page 2", () => {
    const established = {
      ...createSearchPagingState("scope-a"),
      establishedBackend: "path_index" as const,
    };

    expect(
      evaluateSearchPage({
        currentNonce: 0,
        isError: false,
        isPlaceholderData: true,
        page: 2,
        result: { backend: "postgresql" },
        state: established,
      }),
    ).toEqual({ kind: "ready" });

    expect(
      evaluateSearchPage({
        currentNonce: 0,
        isError: false,
        isPlaceholderData: false,
        page: 2,
        result: { backend: null },
        state: established,
      }),
    ).toEqual({ kind: "ready" });

    expect(
      evaluateSearchPage({
        currentNonce: 0,
        isError: false,
        isPlaceholderData: false,
        page: 2,
        result: { backend: "postgresql" },
        state: createSearchPagingState("scope-a"),
      }),
    ).toEqual({ kind: "ready" });
  });

  it("blocks automatic restart once the budget is exhausted to prevent restart loops", () => {
    const exhausted = {
      ...createSearchPagingState("scope-a"),
      autoRestarts: MAX_AUTO_BACKEND_RESTARTS,
      establishedBackend: "path_index" as const,
    };

    expect(
      evaluateSearchPage({
        currentNonce: 1,
        isError: false,
        isPlaceholderData: false,
        page: 2,
        result: { backend: "postgresql" },
        state: exhausted,
      }),
    ).toEqual({
      from: "path_index",
      kind: "restart_required",
      to: "postgresql",
    });
  });

  it("stays in restarting until a fresh non-placeholder page 1 at the target nonce arrives", () => {
    const restarting = {
      ...createSearchPagingState("scope-a"),
      autoRestarts: 1,
      restartedFrom: { from: "path_index" as const, to: "postgresql" as const },
      restartingToNonce: 1,
    };

    expect(
      evaluateSearchPage({
        currentNonce: 1,
        isError: false,
        isPlaceholderData: true,
        page: 1,
        result: { backend: "postgresql" },
        state: restarting,
      }),
    ).toEqual({ kind: "restarting" });

    expect(
      evaluateSearchPage({
        currentNonce: 0,
        isError: false,
        isPlaceholderData: false,
        page: 2,
        result: { backend: "postgresql" },
        state: restarting,
      }),
    ).toEqual({ kind: "restarting" });

    expect(
      evaluateSearchPage({
        currentNonce: 1,
        isError: true,
        isPlaceholderData: false,
        page: 1,
        result: undefined,
        state: restarting,
      }),
    ).toEqual({ kind: "error" });

    expect(
      evaluateSearchPage({
        currentNonce: 1,
        isError: false,
        isPlaceholderData: false,
        page: 1,
        result: { backend: "postgresql" },
        state: restarting,
      }),
    ).toEqual({
      kind: "complete_restart",
      nextState: {
        ...restarting,
        establishedBackend: "postgresql",
        restartingToNonce: null,
      },
    });
  });

  it("resets paging state when the search scope changes", () => {
    const old = {
      ...createSearchPagingState("scope-a"),
      autoRestarts: 1,
      establishedBackend: "path_index" as const,
    };

    expect(resetPagingStateForScope(old, "scope-a")).toBe(old);
    expect(resetPagingStateForScope(old, "scope-b")).toEqual(createSearchPagingState("scope-b"));
  });

  it("computes bounded partial-page retry status for timed partial final-looking pages", () => {
    expect(getPartialPageStatus({ hasNextPage: false, incomplete: [] }, 0)).toEqual({
      canRetry: false,
      incompleteParts: [],
      isUncertainEnd: false,
      retriesRemaining: MAX_PARTIAL_PAGE_RETRIES,
      retryLimitReached: false,
    });

    expect(getPartialPageStatus({ hasNextPage: true, incomplete: ["time"] }, 0)).toEqual({
      canRetry: false,
      incompleteParts: ["time"],
      isUncertainEnd: false,
      retriesRemaining: MAX_PARTIAL_PAGE_RETRIES,
      retryLimitReached: false,
    });

    expect(getPartialPageStatus({ hasNextPage: false, incomplete: ["time"] }, 0)).toEqual({
      canRetry: true,
      incompleteParts: ["time"],
      isUncertainEnd: true,
      retriesRemaining: MAX_PARTIAL_PAGE_RETRIES,
      retryLimitReached: false,
    });

    expect(
      getPartialPageStatus({ hasNextPage: false, incomplete: ["time"] }, MAX_PARTIAL_PAGE_RETRIES),
    ).toEqual({
      canRetry: false,
      incompleteParts: ["time"],
      isUncertainEnd: true,
      retriesRemaining: 0,
      retryLimitReached: true,
    });
  });
});
