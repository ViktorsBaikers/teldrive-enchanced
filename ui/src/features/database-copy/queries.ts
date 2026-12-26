import { $api } from "@/api/client";
import { normalizeApiError, userMessage } from "@/api/errors";
import type { components } from "@/api/schema";
import { getQueryClient } from "@/lib/queryClient";

export type DatabaseCopyStatus = components["schemas"]["DatabaseCopyStatus"];
export type DatabaseCopySettings = components["schemas"]["DatabaseCopySettings"];
export type DatabaseCopyRun = components["schemas"]["DatabaseCopyRun"];

const statusOptions = () => $api.queryOptions("get", "/v1/database-copy");

export function useDatabaseCopy() {
  return $api.useQuery("get", "/v1/database-copy", undefined, {
    refetchInterval: (query) => (query.state.data?.runs[0]?.state === "running" ? 2_000 : 30_000),
  });
}

export function setCopySettings(settings: DatabaseCopySettings) {
  getQueryClient().setQueryData<DatabaseCopyStatus>(
    statusOptions().queryKey,
    (status) => status && { ...status, settings },
  );
}

export function refreshDatabaseCopy() {
  return getQueryClient().invalidateQueries({ queryKey: statusOptions().queryKey });
}

type Translate = (key: string) => string;

/** The sentence with the next step for a code of the server; undefined for a code without one. */
function errorSentence(t: Translate, code: string) {
  const key = `dbCopy.error.${code}`;
  const text = t(key);
  return text === key ? undefined : text;
}

export function failureText(t: Translate, code = "failed") {
  return errorSentence(t, code) ?? t("dbCopy.error.failed");
}

export function copyErrorText(t: Translate, error: unknown) {
  const { code } = normalizeApiError(error);
  return (
    (code === "database_copy_not_configured"
      ? t("dbCopy.error.not_configured")
      : errorSentence(t, code)) ?? userMessage(error)
  );
}
