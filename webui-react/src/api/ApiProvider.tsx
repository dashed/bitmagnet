import { QueryClientProvider } from "@tanstack/react-query";
import { type PropsWithChildren, useState } from "react";

import { chooseBackend, namedApi } from "./choose";
import { createClient } from "./client";
import { ClientContext } from "./hooks";
import { createQueryClient } from "./questions";

type Api = ReturnType<typeof createOwn>;

const inDevelopment = import.meta.env.DEV;

/** For the server that this page came from. */
const createOwn = () => ({
  client: createClient(
    chooseBackend(
      (inDevelopment && (import.meta.env["VITE_API"] as string | undefined)) || namedApi(document),
      inDevelopment,
    ),
    inDevelopment ? "http://localhost:3333" : window.location.origin,
  ),
  queryClient: createQueryClient(),
});

/** Everything below it can ask the server. It has to stay mounted, as it remembers the answers. */
export function ApiProvider({ children, with: given }: PropsWithChildren<{ with?: Api }>) {
  const [own] = useState(() => given ?? createOwn());

  return (
    <QueryClientProvider client={own.queryClient}>
      <ClientContext value={own.client}>{children}</ClientContext>
    </QueryClientProvider>
  );
}
