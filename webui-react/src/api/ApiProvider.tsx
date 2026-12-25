import { QueryClientProvider } from "@tanstack/react-query";
import type { PropsWithChildren } from "react";

import { chooseBackend, namedApi } from "./choose";
import { createClient } from "./client";
import { ClientContext } from "./hooks";
import { createQueryClient } from "./questions";

const inDevelopment = import.meta.env.DEV;

/** For the server that this page came from. */
const ofThisPage = {
  client: createClient(
    chooseBackend(
      (inDevelopment && (import.meta.env["VITE_API"] as string | undefined)) || namedApi(document),
      inDevelopment,
    ),
    inDevelopment ? "http://localhost:3333" : window.location.origin,
  ),
  queryClient: createQueryClient(),
};

/** Everything below it can ask the server. */
export function ApiProvider({
  children,
  client = ofThisPage.client,
  queryClient = ofThisPage.queryClient,
}: PropsWithChildren<Partial<typeof ofThisPage>>) {
  return (
    <QueryClientProvider client={queryClient}>
      <ClientContext value={client}>{children}</ClientContext>
    </QueryClientProvider>
  );
}
