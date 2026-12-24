import { useQueryErrorResetBoundary } from "@tanstack/react-query";
import { type ErrorComponentProps, useRouter } from "@tanstack/react-router";
import { useTransition } from "react";
import { LoadError } from "@/components/page";
import { useAppLocale } from "@/lib/locale";

/** Shown in place of a route whose data or code failed; the menu around it stays. */
export function ErrorPage({ error }: ErrorComponentProps) {
  const { t } = useAppLocale();
  const router = useRouter();
  const queryErrors = useQueryErrorResetBoundary();
  const [isRetrying, startRetry] = useTransition();
  return (
    <LoadError
      title={t("errors.pageFailed")}
      error={error}
      isRetrying={isRetrying}
      onRetry={() =>
        startRetry(async () => {
          queryErrors.reset();
          await router.invalidate();
        })
      }
    />
  );
}
