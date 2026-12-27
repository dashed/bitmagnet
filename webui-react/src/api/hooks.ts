import { keepPreviousData, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { createContext, useContext, useSyncExternalStore } from "react";

import type { Client, Outcome } from "./client";
import type { ApiError, EndOfPage } from "./failure";
import { questionOptions } from "./questions";
import type { Change, Changes, Question, Questions } from "./types";

export const ClientContext = createContext<Client | null>(null);
export const TrialContext = createContext(false);

function useClient(): Client {
  const client = useContext(ClientContext);

  if (!client) {
    throw new Error("There is no ApiProvider around this.");
  }

  return client;
}

type QuestionOptions = {
  /** Another number asks the same again. */
  again?: number;
  /** `false`: don't ask yet. */
  enabled?: boolean;
  /** Shows the answer to the question before while this one has none. */
  keepPrevious?: boolean;
  /** Asks again after so many seconds. `null`: never. */
  refreshSeconds?: number | null;
};

/** Asks the server, and gives what is known so far. The one way for a page to get something from it. */
export function useQuestion<Q extends Question>(
  question: Q,
  request: Questions[Q][0],
  { again, enabled, keepPrevious, refreshSeconds }: QuestionOptions = {},
) {
  const client = useClient();
  const result = useQuery({
    ...questionOptions(client, question, request, again),
    enabled,
    placeholderData: keepPrevious ? keepPreviousData : undefined,
    refetchInterval: refreshSeconds ? refreshSeconds * 1000 : false,
  });
  const { data, dataUpdatedAt, error, isError, isFetching, isPending, isSuccess, refetch } = result;

  return {
    answer: data?.answer,
    /** When the answer came, or 0. */
    answeredAt: dataUpdatedAt,
    error,
    isError,
    isFetching,
    isPending,
    isPlaceholderData: result.isPlaceholderData,
    isSuccess,
    lastPage: client.lastPage(question),
    refetch,
    tookMs: data?.tookMs,
  };
}

/** The questions that have another answer after a change. */
const CHANGES: Record<Change, readonly Question[]> = {
  changeTags: ["searchTorrents", "torrent"],
  deleteTorrents: ["searchTorrents", "torrent"],
  purgeJobs: ["jobs", "queueMetrics"],
  reprocessMany: ["jobs", "queueMetrics"],
  reprocessTorrents: ["searchTorrents", "torrent"],
};

/** A page has to say something in each of the three cases. */
type Ends<C extends Change> = {
  onDone: (request: Changes[C]) => void;
  /** The server says no. */
  onError: (error: ApiError) => void;
  /** Nobody can say that all of it is done, or that nothing is. `changes` in `en.ts` says why. */
  onUnclear: (outcome: Exclude<Outcome, "done">) => void;
};

/**
 * Changes something on the server. Nothing is sent twice, except if the server asks for that because it
 * has done only a part. However it ends, the pages ask again: also after a no, as Go can have done a part.
 */
export function useChange<C extends Change>(change: C, { onDone, onError, onUnclear }: Ends<C>) {
  const client = useClient();
  const queryClient = useQueryClient();

  function askAgain() {
    for (const question of CHANGES[change]) {
      // A request from before the change could still bring what was there before. If it is the first
      // for its question, `invalidateQueries` alone would wait for just that answer.
      void queryClient.cancelQueries({ queryKey: [question] });
      void queryClient.invalidateQueries({ queryKey: [question] });
    }
  }

  const { error, isPending, mutate, reset } = useMutation<Outcome, ApiError, Changes[C]>({
    mutationFn: (request) => client.change(change, request),
    onError: (no) => {
      askAgain();
      onError(no);
    },
    onSuccess: (outcome, request) => {
      askAgain();

      if (outcome === "done") {
        onDone(request);
      } else {
        onUnclear(outcome);
      }
    },
  });

  return { error, isPending, reset, send: mutate };
}

/** Whether this browser has its own choice of the API, for a trial. */
export const useIsTrial = () => useContext(TrialContext);

/** Why only a new page can go on, or `null` as long as this one can. */
export function useEndOfPage(): EndOfPage | null {
  const client = useClient();

  return useSyncExternalStore(client.subscribe, client.endOfPage);
}
