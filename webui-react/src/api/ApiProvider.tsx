import { QueryClientProvider } from "@tanstack/react-query";
import { type PropsWithChildren, useState } from "react";

import { chooseHere } from "./choose";
import { createClient } from "./client";
import { ClientContext, TrialContext } from "./hooks";
import { createQueryClient } from "./questions";

type Api = ReturnType<typeof createOwn>;

/** For the server that this page came from. */
function createOwn() {
  const { choice, isTrial } = chooseHere();

  return {
    client: createClient(
      choice,
      import.meta.env.DEV ? "http://localhost:3333" : window.location.origin,
    ),
    isTrial,
    queryClient: createQueryClient(),
  };
}

/** Everything below it can ask the server. It has to stay mounted, as it remembers the answers. */
export function ApiProvider({ children, with: given }: PropsWithChildren<{ with?: Api }>) {
  const [own] = useState(() => given ?? createOwn());

  return (
    <QueryClientProvider client={own.queryClient}>
      <ClientContext value={own.client}>
        <TrialContext value={own.isTrial}>{children}</TrialContext>
      </ClientContext>
    </QueryClientProvider>
  );
}
