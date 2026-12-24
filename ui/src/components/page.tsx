import { Button, cn } from "@heroui/react";
import { type ReactNode, useState } from "react";
import { ApiError, userMessage } from "@/api/errors";
import { useAppLocale } from "@/lib/locale";

export function Page({ children, className }: { children: ReactNode; className?: string }) {
  return (
    <section className={cn("mx-auto flex w-full max-w-[1600px] flex-col gap-5", className)}>
      {children}
    </section>
  );
}

export function PageHeader({
  title,
  description,
  actions,
}: {
  title: ReactNode;
  description?: ReactNode;
  actions?: ReactNode;
}) {
  return (
    <header className="flex flex-col gap-3 sm:flex-row sm:items-end sm:justify-between">
      <div className="min-w-0">
        <h1 className="truncate text-xl font-semibold tracking-tight text-foreground sm:text-2xl">
          {title}
        </h1>
        {description ? <p className="mt-1 text-sm text-muted">{description}</p> : null}
      </div>
      {actions ? <div className="flex shrink-0 flex-wrap items-center gap-2">{actions}</div> : null}
    </header>
  );
}

export function PageToolbar({ children, className }: { children: ReactNode; className?: string }) {
  return (
    <div
      className={cn(
        "flex flex-col gap-3 rounded-2xl border border-border bg-surface/70 p-3 sm:flex-row sm:items-center sm:justify-between",
        className,
      )}
    >
      {children}
    </div>
  );
}

export function PageContent({ children, className }: { children: ReactNode; className?: string }) {
  return <div className={cn("min-w-0", className)}>{children}</div>;
}

export function EmptyState({
  title,
  description,
  action,
}: {
  title: ReactNode;
  description?: ReactNode;
  action?: ReactNode;
}) {
  return (
    <div className="flex min-h-64 flex-col items-center justify-center rounded-2xl border border-dashed border-border bg-surface/40 px-6 py-12 text-center">
      <h2 className="text-base font-semibold">{title}</h2>
      {description ? <p className="mt-2 max-w-md text-sm text-muted">{description}</p> : null}
      {action ? <div className="mt-5">{action}</div> : null}
    </div>
  );
}

/** Says that something could not be loaded. Never show an empty state for a failed request. */
export function LoadError({
  title,
  error,
  isRetrying,
  onRetry,
}: {
  title: ReactNode;
  error: unknown;
  isRetrying?: boolean;
  onRetry: () => void;
}) {
  const { t } = useAppLocale();
  return (
    <div
      role="alert"
      className="flex h-full min-h-64 flex-col items-center justify-center px-6 py-12 text-center"
    >
      <h2 className="text-base font-semibold">{title}</h2>
      <p className="mt-2 max-w-md text-sm text-muted">
        {error instanceof ApiError ? userMessage(error) : t("errors.pageFailedHint")}
      </p>
      <Button
        size="sm"
        variant="secondary"
        className="mt-5"
        isPending={isRetrying}
        onPress={onRetry}
      >
        {t("picker.retry")}
      </Button>
    </div>
  );
}

/** A quiet line above content that is still shown although its last request failed. */
export function StaleHint({
  message,
  isRetrying,
  onRetry,
}: {
  message?: ReactNode;
  isRetrying: boolean;
  onRetry: () => void;
}) {
  const { t } = useAppLocale();
  return (
    <div
      role="status"
      className="flex shrink-0 flex-wrap items-center justify-between gap-2 border-b border-border bg-warning/10 px-4 py-2 text-xs"
    >
      <span>{message ?? t("errors.staleShown")}</span>
      <Button size="sm" variant="ghost" isPending={isRetrying} onPress={onRetry}>
        {t("picker.retry")}
      </Button>
    </div>
  );
}

/** Keeps the error of a failed load while a retry runs, so that "Retry" stays and keeps the focus. */
export function useLoadRetry(query: {
  data: unknown;
  error: unknown;
  refetch: () => Promise<unknown>;
}) {
  const [retried, setRetried] = useState<unknown>();
  const error = query.error ?? retried;
  return {
    error,
    failed: query.data === undefined && Boolean(error),
    stale: query.data !== undefined && Boolean(error),
    isRetrying: retried !== undefined,
    retry: (load: () => Promise<unknown> = query.refetch) => {
      setRetried(query.error);
      void load().finally(() => setRetried(undefined));
    },
  };
}
