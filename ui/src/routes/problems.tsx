import { Button, Chip, Spinner } from "@heroui/react";
import { createFileRoute, Link, type LinkOptions, linkOptions } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import RefreshIcon from "~icons/gravity-ui/arrows-rotate-right";
import type { components } from "@/api/schema";
import {
  EmptyState,
  LoadError,
  Page,
  PageHeader,
  StaleHint,
  useLoadRetry,
} from "@/components/page";
import { isNew, useProblems, useProblemsSeen } from "@/features/problems/queries";
import { useCountFormatter, useDateTimeFormatter } from "@/lib/format";
import { useAppLocale } from "@/lib/locale";

type Problem = components["schemas"]["Problem"];
type Target = { label: string; link: LinkOptions };

export const Route = createFileRoute("/problems")({ component: ProblemsPage });

/** The names of the server log in groups that need the same words. */
const LOG_EVENTS: Record<string, string> = {
  "http.request": "request",
  "api.request_failed": "request",
  "api.stream_failed": "stream",
  "telegram.flood_wait": "flood",
  "telegram.bot_login_lost": "botLogin",
  "telegram.bot_login_dropped_again": "botLogin",
  "orphan_cleanup.signed_out": "signedOut",
  "events.listener_disconnected": "database",
};

function eventOf(problem: Problem) {
  if (problem.source !== "server") return problem.event;
  if (problem.code === "channel_full" || problem.code === "channel_not_selected")
    return problem.code;
  if (problem.code === "telegram_login_lost") return "signedOut";
  if (problem.reason?.startsWith("database_")) return "database";
  return (
    LOG_EVENTS[problem.event] ?? (problem.event.startsWith("telegram.") ? "telegram" : "other")
  );
}

const CHANNELS: Target = { label: "channels", link: linkOptions({ to: "/settings/channels" }) };
const SESSIONS: Target = { label: "sessions", link: linkOptions({ to: "/settings/sessions" }) };
const STORAGE: Target = { label: "storage", link: linkOptions({ to: "/storage" }) };
const BOTS: Target = { label: "bots", link: linkOptions({ to: "/settings/bots" }) };

/** What helps, and where: only what the event proves. */
function nextStep(problem: Problem, event: string): { step?: string; target?: Target } {
  switch (event) {
    case "task_failed":
    case "task_retrying":
      return {
        step: event,
        target:
          problem.count === 1 && problem.jobId
            ? {
                label: "task",
                link: linkOptions({ to: "/tasks/$id", params: { id: problem.jobId } }),
              }
            : {
                label: "tasks",
                link: linkOptions({
                  to: "/tasks",
                  search: {
                    status: event === "task_failed" ? "discarded" : "retryable",
                    query: "",
                  },
                }),
              },
      };
    case "files_lost":
    case "channel_unreadable":
      return { step: event, target: STORAGE };
    case "upload_failed":
    case "upload_expired":
    case "upload_idle":
      return { step: event };
    case "bot_off":
    case "bot_failing":
      // A known reason without an advice says itself what helps.
      return {
        step: problem.advice === "new_token" ? "new_token" : problem.reason ? undefined : "bot",
        target: problem.reason === "owner_account" ? SESSIONS : BOTS,
      };
    case "channel_full":
    case "channel_not_selected":
      return { step: event, target: CHANNELS };
    case "login_ending":
    case "login_ended":
    case "signedOut":
      return { step: event === "login_ending" ? event : "login_ended", target: SESSIONS };
    case "request":
      return problem.code === "channel_bots_refused"
        ? { step: "bot", target: BOTS }
        : { step: "request" };
    case "flood":
      return { step: "flood" };
    default:
      return { step: "auto" };
  }
}

function ProblemRow({ problem, fresh }: { problem: Problem; fresh: boolean }) {
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const formatCount = useCountFormatter();
  const date = (value: string) => formatDateTime.format(new Date(value));
  const event = eventOf(problem);
  const { step, target } = nextStep(problem, event);
  const until = problem.until ? date(problem.until) : "";
  const ofBot = problem.source === "bot" || problem.source === "task";
  const names = [
    problem.source === "server" ? problem.event : undefined,
    problem.kind,
    problem.operation,
    problem.code,
    problem.status ? `HTTP ${problem.status}` : undefined,
    problem.sqlState ? `SQLSTATE ${problem.sqlState}` : undefined,
    problem.telegramError,
    ofBot ? undefined : problem.reason,
  ].filter(Boolean);
  const ids = (
    [
      ["request", problem.requestId],
      ["task", problem.jobId],
      ["bot", problem.botId],
      ["channel", problem.channelId],
      ["file", problem.fileId],
      ["upload", problem.uploadId],
    ] as const
  ).filter(([, id]) => id !== undefined);
  return (
    <li className="flex flex-col gap-3 px-4 py-4 sm:flex-row sm:items-start sm:justify-between sm:px-5">
      <div className="min-w-0 flex-1 space-y-1 text-sm">
        <div className="flex flex-wrap items-center gap-1.5">
          <Chip
            size="sm"
            variant="tertiary"
            color={problem.severity === "error" ? "danger" : "warning"}
          >
            {t(`problems.severity.${problem.severity}`)}
          </Chip>
          <Chip size="sm" variant="tertiary">
            {t(`problems.source.${problem.source}`)}
          </Chip>
          {fresh ? (
            <Chip size="sm" color="accent" variant="primary">
              {t("problems.new")}
            </Chip>
          ) : null}
          <time dateTime={problem.lastAt} className="text-xs text-muted">
            {date(problem.lastAt)}
          </time>
        </div>
        <p className="break-words font-semibold text-foreground">
          {t(`problems.event.${event}`)}
          {problem.subject ? ` ${problem.subject}` : ""}
        </p>
        {ofBot && problem.reason ? <p>{t(`bots.reason.${problem.reason}`)}</p> : null}
        {problem.advice || step ? (
          <p className="text-foreground">
            {problem.advice && problem.advice !== "new_token"
              ? problem.advice === "wait" && !until
                ? t("bots.advice.waitOpen")
                : t(`bots.advice.${problem.advice}`, { date: until })
              : t(`problems.next.${step}`, { date: until })}
          </p>
        ) : null}
        {problem.openJobId ? (
          <p>
            {problem.nextTryAt
              ? t("bots.lastFinishedNext", { date: date(problem.nextTryAt) })
              : t("bots.lastFinished")}
          </p>
        ) : null}
        <p className="text-xs text-muted">
          {t("problems.count", { count: formatCount.format(problem.count) })}
          {problem.count > 1 ? ` · ${t("problems.first", { date: date(problem.firstAt) })}` : ""}
        </p>
        {names.length > 0 ? (
          <p className="select-text break-words text-xs text-muted">
            <code>{names.join(" · ")}</code>
          </p>
        ) : null}
        {ids.length > 0 ? (
          <ul className="flex select-text flex-wrap gap-x-4 gap-y-0.5 text-xs text-muted">
            {ids.map(([name, id]) => (
              <li key={name} className="min-w-0 break-all">
                {t(`problems.id.${name}`)}:{" "}
                {name === "task" ? (
                  <Link
                    to="/tasks/$id"
                    params={{ id: String(id) }}
                    className="text-accent underline"
                  >
                    <code>{id}</code>
                  </Link>
                ) : (
                  <code>{id}</code>
                )}
              </li>
            ))}
          </ul>
        ) : null}
      </div>
      {target ? (
        <Link
          {...target.link}
          className="shrink-0 self-start rounded-full border border-border px-3 py-1.5 text-sm font-medium text-accent hover:bg-default/30"
        >
          {t(`problems.open.${target.label}`)}
        </Link>
      ) : null}
    </li>
  );
}

function ProblemsPage() {
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const query = useProblems();
  const load = useLoadRetry(query);
  const { seen, markSeen } = useProblemsSeen();
  // The marks stay while the page is open, although the visit has already cleared the navigation.
  const [seenBefore] = useState(seen);
  const data = query.data;
  const checkedAt = data?.checkedAt;
  useEffect(() => {
    if (!checkedAt) return;
    const mark = () => {
      if (document.visibilityState === "visible") markSeen(checkedAt);
    };
    mark();
    document.addEventListener("visibilitychange", mark);
    return () => document.removeEventListener("visibilitychange", mark);
  }, [checkedAt]);

  return (
    <Page className="max-w-5xl">
      <PageHeader
        title={t("problems.title")}
        description={t("problems.desc")}
        actions={
          <Button
            size="sm"
            variant="secondary"
            isPending={query.isFetching}
            onPress={() => void query.refetch()}
          >
            <RefreshIcon className="size-4" />
            {t("problems.refresh")}
          </Button>
        }
      />
      {load.stale ? <StaleHint isRetrying={load.isRetrying} onRetry={() => load.retry()} /> : null}
      {load.failed ? (
        <LoadError
          title={t("problems.loadFailed")}
          error={load.error}
          isRetrying={load.isRetrying}
          onRetry={() => load.retry()}
        />
      ) : !data ? (
        <div className="flex justify-center py-20">
          <Spinner size="lg" />
        </div>
      ) : (
        <>
          {data.items.length === 0 ? (
            <EmptyState title={t("problems.empty")} description={t("problems.emptyDesc")} />
          ) : (
            <ul
              aria-label={t("problems.title")}
              className="divide-y divide-border rounded-2xl border border-border bg-surface/70"
            >
              {data.items.map((problem) => (
                <ProblemRow
                  key={problem.id}
                  problem={problem}
                  fresh={isNew(problem.lastAt, seenBefore)}
                />
              ))}
            </ul>
          )}
          {data.total > data.items.length ? (
            <p className="text-sm text-muted">
              {t("problems.more", { count: data.total - data.items.length })}
            </p>
          ) : null}
          <p className="text-xs text-muted">
            {t("problems.logSince", { date: formatDateTime.format(new Date(data.logSince)) })}
          </p>
        </>
      )}
    </Page>
  );
}
