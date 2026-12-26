import { useQuery } from "@tanstack/react-query";
import { useSyncExternalStore } from "react";
import { $api } from "@/api/client";
import { currentUserQueryOptions } from "@/auth/queries";

const REFRESH_MS = 60_000;
const changed = "teldrive:problems-seen";
/** Holds the times too when the browser refuses to store them. */
const memory = new Map<string, string>();

function useSeenKey() {
  const { data: user } = useQuery(currentUserQueryOptions());
  return user ? `teldrive.problems.seen.${user.userId}` : undefined;
}

function readSeen(key: string | undefined) {
  if (!key) return "";
  try {
    return localStorage.getItem(key) ?? memory.get(key) ?? "";
  } catch {
    return memory.get(key) ?? "";
  }
}

function subscribe(listener: () => void) {
  window.addEventListener(changed, listener);
  window.addEventListener("storage", listener);
  return () => {
    window.removeEventListener(changed, listener);
    window.removeEventListener("storage", listener);
  };
}

/** seen is the server time of the list that this browser showed last to this user. */
export function useProblemsSeen() {
  const key = useSeenKey();
  const seen = useSyncExternalStore(subscribe, () => readSeen(key));
  const markSeen = (checkedAt: string) => {
    if (!key || !isNew(checkedAt, readSeen(key))) return;
    memory.set(key, checkedAt);
    try {
      localStorage.setItem(key, checkedAt);
    } catch {
      // The memory has it until the page is loaded again.
    }
    window.dispatchEvent(new Event(changed));
  };
  return { seen, markSeen };
}

export function isNew(lastAt: string, seen: string) {
  return !seen || Date.parse(lastAt) > Date.parse(seen);
}

export function useProblems() {
  return $api.useQuery("get", "/v1/problems", undefined, {
    enabled: Boolean(useSeenKey()),
    staleTime: REFRESH_MS / 2,
    refetchInterval: REFRESH_MS,
  });
}

export function useNewProblemCount() {
  const { data } = useProblems();
  const { seen } = useProblemsSeen();
  return data?.items.filter((problem) => isNew(problem.lastAt, seen)).length ?? 0;
}
