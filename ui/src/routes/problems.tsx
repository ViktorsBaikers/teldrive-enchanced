import { Button, Chip, Spinner } from "@heroui/react";
import { createFileRoute, Link, type LinkOptions, linkOptions } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import type { components } from "@/api/schema";
import {
  EmptyState,
  LoadError,
  Page,
  PageHeader,
  StaleHint,
  useLoadRetry,
} from "@/components/page";
import { failureText } from "@/features/database-copy/queries";
import { isNew, useProblems, useProblemsSeen } from "@/features/problems/queries";
import { useCountFormatter, useDateTimeFormatter } from "@/lib/format";
import { useAppLocale } from "@/lib/locale";
import RefreshIcon from "~icons/gravity-ui/arrows-rotate-right";

type Problem = components["schemas"]["Problem"];
type Target = { label: string; link: LinkOptions };

export const Route = createFileRoute("/problems")({ component: ProblemsPage });

const CHANNELS: Target = { label: "channels", link: linkOptions({ to: "/settings/channels" }) };
const SESSIONS: Target = { label: "sessions", link: linkOptions({ to: "/settings/sessions" }) };
const STORAGE: Target = { label: "storage", link: linkOptions({ to: "/storage" }) };
const NOW: Target = { label: "now", link: linkOptions({ to: "/now" }) };
const BOTS: Target = { label: "bots", link: linkOptions({ to: "/settings/bots" }) };
const DATABASE_COPY: Target = {
  label: "databaseCopy",
  link: linkOptions({ to: "/settings/database-copy" }),
};

type Advice = { event: string; step?: string; target?: Target };

const SIGNED_OUT: Advice = { event: "signedOut", step: "signedOut", target: SESSIONS };
const TELEGRAM_AUTO: Advice = { event: "telegram", step: "auto" };
const DUPLICATED = "AUTH_KEY_DUPLICATED";
const DATABASE_AUTO: Advice = { event: "database", step: "auto" };

/**
 * What a warning or error of the server log means, and the step that helps. "auto" promises that the
 * server goes on alone: only for a line whose code does so. A name that is not here gets no promise.
 */
const LOG_EVENTS: Record<string, Advice> = {
  "http.request": { event: "request", step: "request" },
  "api.request_failed": { event: "request", step: "request" },
  "api.stream_failed": { event: "stream", step: "request" },
  "api.image_write_failed": { event: "stream", step: "again" },
  "api.event_list_failed": DATABASE_AUTO,
  "api.content_damaged": {
    event: "contentDamaged",
    step: "contentDamaged",
    target: STORAGE,
  },
  "api.content_unavailable": { event: "contentMissing", step: "contentMissing" },
  "bots.provision_not_recorded": { event: "botAnswersLost", step: "botAnswers", target: BOTS },
  "channels.allocation_retained": {
    event: "channelNotReady",
    step: "channelNotReady",
    target: CHANNELS,
  },
  "channels.bot_provision_not_queued": { event: "botsNotQueued", step: "runBots", target: BOTS },
  "database_copy.download_failed": { event: "copyDownload", step: "again" },
  "database_copy.not_started": { event: "copyNotStarted", step: "log" },
  "database_copy.old_copies_kept": { event: "copyOldKept", step: "copyOldKept" },
  "database_copy.result_not_recorded": { event: "database", step: "log" },
  "download.cache_failed": { event: "downloadCache", step: "downloadCache" },
  "events.listener_disconnected": DATABASE_AUTO,
  "images.decoder_failed": { event: "preview", step: "preview" },
  "images.decoder_not_started": { event: "noPreviews", step: "log" },
  "jobs.purge_not_queued": { event: "deletionLate", step: "auto" },
  "lost_parts.recheck_failed": TELEGRAM_AUTO,
  "new_files.channel_not_read": TELEGRAM_AUTO,
  "new_files.part_missing": { event: "partMissing", step: "partMissing", target: STORAGE },
  "orphan_cleanup.listing_interrupted": TELEGRAM_AUTO,
  "orphan_cleanup.signed_out": SIGNED_OUT,
  "telegram.bot_check_inconclusive": { event: "botCheck", step: "auto" },
  "telegram.bot_login_dropped_again": { event: "botLogin", step: "auto" },
  "telegram.bot_login_lost": { event: "botLoginLost", step: "botLoginLost" },
  "telegram.default_application_credentials": {
    event: "defaultApplication",
    step: "defaultApplication",
  },
  "telegram.download_stream_account_dropped": TELEGRAM_AUTO,
  "telegram.flood_wait": { event: "flood", step: "flood" },
  "telegram.media_only_failed": TELEGRAM_AUTO,
  "telegram.pool_panic": { event: "serverFault", step: "log" },
  "telegram.precise_limit_rejected": TELEGRAM_AUTO,
  "telegram.rpc_retry_exhausted": { event: "telegram", step: "again" },
  "telegram.short_answer": TELEGRAM_AUTO,
  "upload.lease_renew_failed": { event: "database", step: "lease" },
};

function logLine(problem: Problem): Advice {
  switch (problem.code) {
    case "channel_full":
    case "channel_not_selected":
      return { event: problem.code, step: problem.code, target: CHANNELS };
    case "channel_unavailable":
      return { event: problem.code, step: "channel_full", target: CHANNELS };
    case "channel_bots_refused":
      return { event: "request", step: "bot", target: BOTS };
    case "telegram_login_lost":
      return SIGNED_OUT;
  }
  let line = LOG_EVENTS[problem.event] ?? { event: "other", step: "log" };
  // Only this answer says that the login was in use twice.
  if (line.event === "botLoginLost" && (problem.telegramError ?? DUPLICATED) !== DUPLICATED)
    line = { event: "botLogin", step: "auto" };
  if (
    problem.reason?.startsWith("database_") &&
    ["request", "stream", "other"].includes(line.event)
  )
    return { ...line, event: "database" };
  if (problem.kind === "telegram_upload_failed")
    return { event: "uploadPart", step: "uploadPart", target: BOTS };
  // Only a bot of the user has a name here, and a row on the page of the bots.
  if (problem.botId && problem.subject)
    return {
      ...line,
      target: {
        label: "bot",
        link: linkOptions({ to: "/settings/bots", hash: `bot-${problem.botId}` }),
      },
    };
  return line;
}

const ANSWERS: Record<string, string> = {
  deadline_exceeded: "late",
  connection_reset: "connection",
  broken_pipe: "connection",
  stream_truncated: "connection",
};

/** What happened, what helps, and where: only what the event proves. */
function explain(problem: Problem): Advice {
  const { event } = problem;
  if (problem.source === "server") return logLine(problem);
  switch (event) {
    case "task_failed":
    case "task_retrying":
    case "import_failed":
    case "import_retrying":
      return {
        event,
        // Trying a changed file again cannot help, and the reason says to start a new import.
        step:
          problem.reason === "changed"
            ? undefined
            : event === "import_retrying"
              ? "task_retrying"
              : event,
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
                    status: event.endsWith("_failed") ? "discarded" : "retryable",
                    query: "",
                  },
                }),
              },
      };
    case "files_lost":
    case "channel_unreadable":
      return { event, step: event, target: STORAGE };
    case "upload_failed":
    case "upload_expired":
    case "upload_idle":
      return { event, step: event };
    case "bot_off":
    case "bot_failing":
      // A known reason without an advice says itself what helps.
      return {
        event,
        step: problem.advice === "new_token" ? "new_token" : problem.reason ? undefined : "bot",
        target: problem.reason === "owner_account" ? SESSIONS : BOTS,
      };
    case "channel_nearly_full":
    case "channel_nearly_full_auto":
      return { event: "channel_nearly_full", step: event, target: CHANNELS };
    case "channel_full":
    case "channel_not_selected":
      return { event, step: event, target: CHANNELS };
    case "cache_disk_low":
      return { event, step: event, target: NOW };
    case "login_ending":
    case "login_ended":
      return { event, step: event, target: SESSIONS };
    case "copy_failed":
      return { event, target: DATABASE_COPY };
    case "copy_overdue":
    case "workers_held":
      return { event, step: event, target: DATABASE_COPY };
    default:
      return { event: "other", step: "log" };
  }
}

function ProblemRow({ problem, fresh }: { problem: Problem; fresh: boolean }) {
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const formatCount = useCountFormatter();
  const date = (value: string) => formatDateTime.format(new Date(value));
  const { event, step, target } = explain(problem);
  const until = problem.until ? date(problem.until) : "";
  // Not every line of the server log has a name, so its texts end before one.
  const last = event === "channel_unavailable" ? "channel" : problem.botId ? "bot" : "file";
  const answer = problem.telegramError ? "given" : ANSWERS[problem.reason ?? ""];
  const ofImport = problem.event.startsWith("import_");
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
          {problem.subject && problem.source === "server" ? ` ${t(`problems.last.${last}`)}` : ""}
          {problem.subject ? ` ${problem.subject}` : ""}
        </p>
        {event === "uploadPart" && answer ? (
          <p>{t(`problems.answer.${answer}`, { answer: problem.telegramError ?? "" })}</p>
        ) : null}
        {ofBot && problem.reason ? (
          <p>{t(`${ofImport ? "imports" : "bots"}.reason.${problem.reason}`)}</p>
        ) : null}
        {problem.source === "copy" && problem.reason ? (
          <p>{failureText(t, problem.reason)}</p>
        ) : null}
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
