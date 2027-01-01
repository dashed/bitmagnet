import type { SearchBackend, SearchMissingPart, TorrentPage } from "../api";

/** Maximum automatic restarts to page 1 after a mid-pagination backend switch for one search scope. */
export const MAX_AUTO_BACKEND_RESTARTS = 1;

/** Maximum bounded user-triggered retries for a timed-out partial page with `hasNextPage: false`. */
export const MAX_PARTIAL_PAGE_RETRIES = 2;

export type BackendSwitchNotice = {
  from: SearchBackend;
  to: SearchBackend;
};

export type SearchPagingState = {
  /** How many times we automatically restarted to page 1 for this search scope. */
  autoRestarts: number;
  /** The backend serving the current paging sequence for this search scope. */
  establishedBackend: SearchBackend | null;
  /** Set when an automatic restart was triggered; shown once the coherent page 1 loads. */
  restartedFrom: BackendSwitchNotice | null;
  /** When non-null, we are waiting for a fresh page-1 response at this `again` nonce. */
  restartingToNonce: number | null;
  /** Canonical key covering query, filters, sort, and page size (everything except `page`). */
  scopeKey: string;
};

export type SearchPageEvaluation =
  | { kind: "auto_restart"; from: SearchBackend; to: SearchBackend }
  | { kind: "complete_restart"; nextState: SearchPagingState }
  | { kind: "error" }
  | { kind: "ready" }
  | { kind: "restart_required"; from: SearchBackend; to: SearchBackend }
  | { kind: "restarting" };

export type PartialPageStatus = {
  /** Whether another bounded retry is allowed for this page. */
  canRetry: boolean;
  /** Any incomplete parts reported by the server. */
  incompleteParts: readonly SearchMissingPart[];
  /** True when `incomplete` contains `"time"` and `hasNextPage` is `false`. */
  isUncertainEnd: boolean;
  /** Remaining bounded retries for this page. */
  retriesRemaining: number;
  /** True when the bounded retry budget has been exhausted. */
  retryLimitReached: boolean;
};

export function createSearchPagingState(scopeKey: string): SearchPagingState {
  return {
    autoRestarts: 0,
    establishedBackend: null,
    restartedFrom: null,
    restartingToNonce: null,
    scopeKey,
  };
}

export function resetPagingStateForScope(
  state: SearchPagingState,
  scopeKey: string,
): SearchPagingState {
  return state.scopeKey === scopeKey ? state : createSearchPagingState(scopeKey);
}

/**
 * Evaluates whether the current search result belongs to a coherent paging sequence, must restart
 * at page 1 because the backend changed mid-pagination, or must pause for manual restart because
 * the automatic restart budget for this search scope is exhausted.
 */
export function evaluateSearchPage({
  currentNonce,
  isError,
  isPlaceholderData,
  page,
  result,
  state,
}: {
  currentNonce: number;
  isError: boolean;
  isPlaceholderData: boolean;
  page: number;
  result: Pick<TorrentPage, "backend"> | undefined;
  state: SearchPagingState;
}): SearchPageEvaluation {
  if (state.restartingToNonce !== null) {
    if (isError) {
      return { kind: "error" };
    }

    if (result && !isPlaceholderData && page === 1 && currentNonce >= state.restartingToNonce) {
      return {
        kind: "complete_restart",
        nextState: {
          ...state,
          establishedBackend: result.backend,
          restartingToNonce: null,
        },
      };
    }

    return { kind: "restarting" };
  }

  if (!result || isPlaceholderData) {
    return { kind: "ready" };
  }

  if (
    page > 1 &&
    state.establishedBackend !== null &&
    result.backend !== null &&
    result.backend !== state.establishedBackend
  ) {
    if (state.autoRestarts < MAX_AUTO_BACKEND_RESTARTS) {
      return {
        from: state.establishedBackend,
        kind: "auto_restart",
        to: result.backend,
      };
    }

    return {
      from: state.establishedBackend,
      kind: "restart_required",
      to: result.backend,
    };
  }

  return { kind: "ready" };
}

export function getPartialPageStatus(
  result: Pick<TorrentPage, "hasNextPage" | "incomplete"> | undefined,
  retryCount: number,
): PartialPageStatus {
  const incompleteParts = result?.incomplete ?? [];
  const isTimedPartial = incompleteParts.includes("time");
  const isUncertainEnd = Boolean(result && !result.hasNextPage && isTimedPartial);
  const retriesRemaining = Math.max(0, MAX_PARTIAL_PAGE_RETRIES - retryCount);

  return {
    canRetry: isUncertainEnd && retriesRemaining > 0,
    incompleteParts,
    isUncertainEnd,
    retriesRemaining,
    retryLimitReached: isUncertainEnd && retriesRemaining === 0,
  };
}
