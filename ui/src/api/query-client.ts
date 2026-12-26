import { QueryClient } from "@tanstack/react-query";
import { ApiError } from "./errors";

export const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      // A paused query shows neither its error nor "Retry", and a server in the home network can
      // answer while the browser says that it is offline.
      networkMode: "always",
      refetchOnReconnect: true,
      staleTime: 20_000,
      gcTime: 10 * 60_000,
      refetchOnWindowFocus: false,
      retry(failures, error) {
        if (error instanceof ApiError && !error.retryable) return false;
        // Telegram can ask for hours: show the error instead of loading that long.
        if (error instanceof ApiError && (error.retryAfterSeconds ?? 0) > 30) return false;
        return failures < 2;
      },
      retryDelay(attempt, error) {
        if (error instanceof ApiError && error.retryAfterSeconds)
          return error.retryAfterSeconds * 1000;
        return Math.min(1000 * 2 ** attempt, 8000);
      },
    },
    // Never paused and never repeated: each change is sent once, at once, or fails with a message.
    mutations: { networkMode: "always", retry: false },
  },
});
