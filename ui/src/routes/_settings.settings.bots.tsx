import { Button, Chip, Label, Spinner, TextArea, TextField } from "@heroui/react";
import { useSuspenseQuery } from "@tanstack/react-query";
import { createFileRoute, Link, useLocation } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { toast } from "sonner";
import TrashIcon from "~icons/gravity-ui/trash-bin";
import { $api, fetchClient } from "@/api/client";
import { unwrap, userMessage } from "@/api/errors";
import type { BotSummary } from "@/api/types";
import { ConfirmDialog } from "@/components/dialogs/confirm-dialog";
import { StaleHint, useLoadRetry } from "@/components/page";
import { SettingsPageHeader, SettingsRow, SettingsSection } from "@/components/settings-layout";
import { newIdempotencyKey } from "@/features/shared/idempotency";
import { getQueryClient } from "@/lib/queryClient";
import { useAppLocale } from "@/lib/locale";
import { useDateTimeFormatter } from "@/lib/format";

export const Route = createFileRoute("/_settings/settings/bots")({
  component: BotsSettings,
  pendingComponent: () => (
    <div className="flex justify-center py-16">
      <Spinner size="lg" />
    </div>
  ),
});

function botState(bot: BotSummary) {
  if (!bot.enabled) return "stopped";
  return bot.retryAfter && Date.parse(bot.retryAfter) > Date.now() ? "waiting" : "working";
}

/** Stopped bots first, then those with a problem: the owner looks for them. */
function rankOf(bot: BotSummary) {
  if (!bot.enabled) return 0;
  return bot.lastFailureReason || bot.failedChannels > 0 || botState(bot) === "waiting" ? 1 : 2;
}

async function loadBots(signal: AbortSignal) {
  const bots: BotSummary[] = [];
  let cursor: string | undefined;
  do {
    const page = await unwrap(
      fetchClient.GET("/v1/bots", { params: { query: { limit: 200, cursor } }, signal }),
    );
    bots.push(...page.items);
    cursor = page.nextCursor === cursor ? undefined : page.nextCursor;
  } while (cursor);
  return bots;
}

const STATE_CHIP = {
  working: { color: "success", label: "bots.enabled" },
  waiting: { color: "warning", label: "bots.waiting" },
  stopped: { color: "warning", label: "bots.disabled" },
} as const;

const FINISHED: ReadonlySet<string> = new Set(["completed", "discarded", "cancelled"]);

const CHANNEL_CHIP = {
  administrator: "success",
  refused: "danger",
  not_member: "danger",
  failed: "warning",
  untried: "default",
} as const;

/** A reason in plain words with Telegram's name for it, or else the task that knows more. */
function FailureText({ reason, code, jobId }: { reason: string; code?: string; jobId?: string }) {
  const { t } = useAppLocale();
  return (
    <span className="block text-foreground">
      {t(`bots.reason.${reason}`)}
      {code ? (
        <code className="ml-1 inline-block max-w-full break-words text-muted">{code}</code>
      ) : null}
      {jobId && !code && reason === "other" ? (
        <Link to="/tasks/$id" params={{ id: jobId }} className="ml-1 text-accent underline">
          {t("problems.id.task")}: {jobId}
        </Link>
      ) : null}
    </span>
  );
}

/** What the last try found out about each channel. Reads the database of the server only. */
function BotChannels({ botId, name }: { botId: number; name: string }) {
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const query = $api.useQuery(
    "get",
    "/v1/bots/{botId}/channels",
    { params: { path: { botId } } },
    { staleTime: 0 },
  );
  const load = useLoadRetry(query);
  if (load.failed)
    return (
      <StaleHint
        message={userMessage(load.error)}
        isRetrying={load.isRetrying}
        onRetry={() => load.retry()}
      />
    );
  if (!query.data)
    return (
      <div className="flex justify-center py-4">
        <Spinner size="sm" />
      </div>
    );
  if (query.data.items.length === 0)
    return <p className="px-5 py-4 text-sm text-muted">{t("bots.channelsEmpty")}</p>;
  return (
    <ul
      aria-label={t("bots.channelsAria", { name })}
      className="divide-y divide-border border-border border-t bg-default/20"
    >
      {query.data.items.map((channel) => (
        <li
          key={channel.channelId}
          className="flex flex-wrap items-start justify-between gap-2 px-5 py-3 text-xs"
        >
          <div className="min-w-0 flex-1 leading-relaxed text-muted">
            <p className="break-words text-sm font-medium text-foreground">{channel.channelName}</p>
            {channel.reason ? (
              <FailureText reason={channel.reason} code={channel.telegramError} />
            ) : null}
            {channel.checkedAt ? (
              <p>
                {t("bots.checkedAt", { date: formatDateTime.format(new Date(channel.checkedAt)) })}
              </p>
            ) : null}
          </div>
          <Chip size="sm" color={CHANNEL_CHIP[channel.state]} variant="tertiary">
            {t(`bots.channelState.${channel.state}`)}
          </Chip>
        </li>
      ))}
    </ul>
  );
}

/** Starts a run for one bot. Follows the task that it started, on this page only. */
function BotRetry({ bot, onChange }: { bot: BotSummary; onChange: () => void }) {
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const [wasOn, setWasOn] = useState(false);
  const provision = $api.useMutation("post", "/v1/bots/{botId}/provision", {
    onSuccess: () => {
      toast.success(t("bots.provisionQueued"), { description: t("bots.provisionQueuedDesc") });
      onChange(); // the old answer is marked from now on
    },
    onError: (error) => {
      toast.error(t("bots.provisionFailed"), { description: userMessage(error) });
    },
  });
  const jobId = provision.data?.jobId ?? "";
  const { data: job, error } = $api.useQuery(
    "get",
    "/v1/jobs/{jobId}",
    { params: { path: { jobId } } },
    {
      enabled: jobId !== "",
      staleTime: 0,
      refetchInterval: ({ state }) => {
        if (state.error || (state.data && FINISHED.has(state.data.status))) return false;
        return state.data?.status === "scheduled" ? 30_000 : 2_000;
      },
    },
  );
  const status = job?.status;
  const isPending =
    provision.isPending || (jobId !== "" && !error && !(job && FINISHED.has(job.status)));
  useEffect(() => {
    if (status && status !== "running") onChange(); // the bot has another state or reason
  }, [status, job?.attempt]);

  let result = "";
  if (error) result = userMessage(error);
  else if (status === "completed" && !wasOn) result = t("bots.retryDone");
  else if (status === "completed")
    result = bot.failedChannels
      ? t("bots.channelsFailed", { count: bot.failedChannels })
      : t("bots.checkDone");
  else if (status === "discarded" || status === "cancelled") result = t("bots.retryFailed");
  else if (job && (status === "retryable" || status === "scheduled"))
    result = t("bots.retryNext", { date: formatDateTime.format(new Date(job.scheduledAt)) });
  else if (jobId) result = t("bots.retryRunning");
  // Telegram's rule for new sign-ins is the only reason for which the task waits.
  if (status === "scheduled") result = `${t("bots.reason.admin_change_too_early")} ${result}`;

  return (
    <>
      <span role="status" className="text-xs text-muted">
        {result}
      </span>
      <Button
        size="sm"
        variant="secondary"
        aria-label={t(bot.enabled ? "bots.provisionAria" : "bots.retryAria", {
          name: bot.username || bot.id,
        })}
        isPending={isPending}
        onPress={() => {
          setWasOn(bot.enabled);
          provision.mutate({
            params: {
              path: { botId: bot.id },
              header: { "Idempotency-Key": newIdempotencyKey() },
            },
          });
        }}
      >
        {t(bot.enabled ? "bots.provision" : "bots.retry")}
      </Button>
    </>
  );
}

function BotsSettings() {
  const [token, setToken] = useState("");
  const [isAddingBots, setIsAddingBots] = useState(false);
  const [deleteBot, setDeleteBot] = useState<{ id: number; name: string } | null>(null);
  const [provisionAllOpen, setProvisionAllOpen] = useState(false);
  const [openChannels, setOpenChannels] = useState<ReadonlySet<number>>(new Set());
  /** The last try of each bot when the run of all bots was started, until each has a newer one. */
  const [allRun, setAllRun] = useState<{ tried: Map<number, string | undefined>; end: number }>();
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const isRunning = (bot: BotSummary) => bot.openJobId !== undefined && !bot.nextTryAt;
  const doneIn = (bots: BotSummary[]) =>
    bots.filter((bot) => allRun?.tried.has(bot.id) && allRun.tried.get(bot.id) !== bot.lastTriedAt)
      .length;
  const query = useSuspenseQuery({
    queryKey: ["get", "/v1/bots"],
    queryFn: ({ signal }) => loadBots(signal),
    staleTime: 20_000,
    refetchInterval: ({ state }) =>
      allRun &&
      Date.now() < allRun.end &&
      (doneIn(state.data ?? []) < allRun.tried.size || state.data?.some(isRunning))
        ? 5_000
        : false,
  });
  // A bot that gets well keeps its place until the page is opened again: no row slips away under the
  // finger, and the result of its run stays in sight.
  const [ranks, setRanks] = useState<ReadonlyMap<number, number>>(new Map());
  const worse = query.data.filter((bot) => rankOf(bot) < (ranks.get(bot.id) ?? 3));
  if (worse.length > 0)
    setRanks(new Map([...ranks, ...worse.map((bot) => [bot.id, rankOf(bot)] as const)]));
  const bots = [...query.data].sort((a, b) => (ranks.get(a.id) ?? 3) - (ranks.get(b.id) ?? 3));
  const load = useLoadRetry(query);
  const count = { working: 0, waiting: 0, stopped: 0 };
  for (const bot of query.data) count[botState(bot)]++;
  const create = $api.useMutation("post", "/v1/bots");
  const provisionAll = $api.useMutation("post", "/v1/bots/provision", {
    onSuccess: (result) => {
      setProvisionAllOpen(false);
      if (result.jobIds.length === 0) {
        toast.info(t("bots.noBots"));
        return;
      }
      setAllRun({
        tried: new Map(query.data.map((bot) => [bot.id, bot.lastTriedAt])),
        end: Date.now() + 10 * 60_000,
      });
      toast.success(
        t(result.jobIds.length === 1 ? "bots.queuedOne" : "bots.queuedMany", {
          count: result.jobIds.length,
        }),
        {
          description: t("bots.queuedDesc"),
        },
      );
    },
    onError: (error) => {
      toast.error(t("bots.queueAllFailed"), { description: userMessage(error) });
    },
  });
  const remove = $api.useMutation("delete", "/v1/bots/{botId}", {
    onSuccess: () => {
      setDeleteBot(null);
      void refresh();
      toast.success(t("bots.deleted"));
    },
    onError: (error) => {
      toast.error(t("bots.deleteFailed"), { description: userMessage(error) });
    },
  });
  const refresh = async () => {
    const client = getQueryClient();
    await Promise.all([
      client.invalidateQueries({ queryKey: ["get", "/v1/bots"] }),
      client.invalidateQueries({ queryKey: ["get", "/v1/bots/{botId}/channels"] }),
    ]);
  };
  // The Problems page links to the row of one bot.
  const hash = useLocation({ select: (location) => location.hash });
  useEffect(() => {
    const row = document.getElementById(hash);
    row?.scrollIntoView({ block: "center" });
    row?.focus({ preventScroll: true });
  }, [hash]);
  const allDone = doneIn(query.data);
  useEffect(() => {
    if (allDone > 0)
      void getQueryClient().invalidateQueries({ queryKey: ["get", "/v1/bots/{botId}/channels"] });
  }, [allDone]);

  const handleAddBots = async () => {
    const tokens = [
      ...new Set(
        token
          .split(/\r?\n/)
          .map((value) => value.trim())
          .filter(Boolean),
      ),
    ];
    if (tokens.length === 0 || isAddingBots) return;
    setIsAddingBots(true);

    try {
      const result = await create.mutateAsync({
        params: { header: { "Idempotency-Key": newIdempotencyKey() } },
        body: { tokens },
      });
      const failed = new Set(result.failedIndexes);
      setToken(tokens.filter((_, index) => failed.has(index)).join("\n"));
      await refresh();
      if (result.bots.length > 0) {
        toast.success(
          t(result.bots.length === 1 ? "bots.verifiedOne" : "bots.verifiedMany", {
            count: result.bots.length,
          }),
        );
      }
      if (result.failedIndexes.length > 0) {
        toast.warning(
          t(result.failedIndexes.length === 1 ? "bots.invalidOne" : "bots.invalidMany", {
            count: result.failedIndexes.length,
          }),
        );
      }
    } catch (error) {
      toast.error(t("bots.addFailed"), { description: userMessage(error) });
    } finally {
      setIsAddingBots(false);
    }
  };

  return (
    <div className="space-y-6">
      <SettingsPageHeader title={t("bots.title")} description={t("bots.desc")} />
      <SettingsSection title={t("bots.add")} description={t("bots.addDesc")}>
        <SettingsRow label={t("bots.tokens")} description={t("bots.tokensDesc")}>
          <div className="flex flex-col items-stretch gap-2 sm:flex-row sm:items-end">
            <TextField className="min-w-0 flex-1">
              <Label className="sr-only">{t("bots.tokens")}</Label>
              <TextArea
                value={token}
                onChange={(event) => setToken(event.currentTarget.value)}
                placeholder={"123456:ABC...\n789012:DEF..."}
                rows={5}
                className="h-32 min-h-32 max-h-32 resize-none overflow-y-auto font-mono"
              />
            </TextField>
            <Button
              className="shrink-0"
              onPress={handleAddBots}
              isDisabled={!token.trim() || isAddingBots}
              isPending={isAddingBots}
            >
              {t("bots.addBtn")}
            </Button>
          </div>
        </SettingsRow>
      </SettingsSection>
      <SettingsSection
        title={t("bots.configured")}
        description={t("bots.configuredDesc")}
        actions={
          <Button
            size="sm"
            variant="secondary"
            isDisabled={!bots.length || provisionAll.isPending || remove.isPending}
            isPending={provisionAll.isPending}
            onPress={() => setProvisionAllOpen(true)}
          >
            {t("bots.provisionAll")}
          </Button>
        }
      >
        {load.stale ? (
          <StaleHint isRetrying={load.isRetrying} onRetry={() => load.retry()} />
        ) : null}
        {bots.length ? (
          <p className="border-border border-b px-5 py-3 text-sm font-medium">
            {t(count.waiting > 0 ? "bots.summaryWaiting" : "bots.summary", count)}
          </p>
        ) : null}
        {allRun ? (
          <p role="status" className="border-border border-b px-5 py-3 text-xs text-muted">
            {t("bots.allProgress", { done: allDone, total: allRun.tried.size })}
          </p>
        ) : null}
        {bots.length ? (
          bots.map((bot) => (
            <div
              key={bot.id}
              id={`bot-${bot.id}`}
              tabIndex={-1}
              className="border-border border-b outline-none last:border-b-0 focus:bg-accent/10"
            >
              <SettingsRow
                label={`@${bot.username || `bot-${bot.id}`}`}
                description={
                  <>
                    {bot.lastFailureReason ? (
                      <FailureText
                        reason={bot.lastFailureReason}
                        code={bot.telegramError}
                        jobId={bot.failedJobId}
                      />
                    ) : null}
                    {bot.advice ? (
                      <strong className="block font-medium text-foreground">
                        {bot.advice === "wait" && !bot.adviceUntil
                          ? t("bots.advice.waitOpen")
                          : t(`bots.advice.${bot.advice}`, {
                              date: bot.adviceUntil
                                ? formatDateTime.format(new Date(bot.adviceUntil))
                                : "",
                            })}
                      </strong>
                    ) : null}
                    {bot.lastFailureReason && bot.openJobId ? (
                      <span className="block">
                        {bot.nextTryAt
                          ? t("bots.lastFinishedNext", {
                              date: formatDateTime.format(new Date(bot.nextTryAt)),
                            })
                          : t("bots.lastFinished")}
                      </span>
                    ) : null}
                    {bot.offReason ? (
                      <span className="block">{t(`bots.off.${bot.offReason}`)}</span>
                    ) : null}
                    {bot.failedChannels > 0 ? (
                      <span className="block text-foreground">
                        {t("bots.channelsFailed", { count: bot.failedChannels })}
                      </span>
                    ) : null}
                    {bot.consecutiveFailures > 0 ? (
                      <span className="block">
                        {t("bots.failures", { count: bot.consecutiveFailures })}
                      </span>
                    ) : null}
                    {bot.retryAfter && botState(bot) === "waiting" ? (
                      <span className="block">
                        {t("bots.waitingUntil", {
                          date: formatDateTime.format(new Date(bot.retryAfter)),
                        })}
                      </span>
                    ) : null}
                    {bot.lastTriedAt ? (
                      <span className="block">
                        {t("bots.lastTried", {
                          date: formatDateTime.format(new Date(bot.lastTriedAt)),
                        })}
                      </span>
                    ) : null}
                    {bot.lastUsedAt ? (
                      <span className="block">
                        {t("bots.lastUpload", {
                          date: formatDateTime.format(new Date(bot.lastUsedAt)),
                        })}
                      </span>
                    ) : null}
                    <span className="block">
                      {t("bots.addedAt", {
                        date: formatDateTime.format(new Date(bot.createdAt)),
                      })}
                    </span>
                  </>
                }
              >
                <div className="flex flex-wrap items-center justify-end gap-2">
                  <Chip color={STATE_CHIP[botState(bot)].color} variant="tertiary">
                    {t(STATE_CHIP[botState(bot)].label)}
                  </Chip>
                  <BotRetry bot={bot} onChange={() => void refresh()} />
                  <Button
                    size="sm"
                    variant="ghost"
                    aria-label={t("bots.channelsAria", { name: bot.username || bot.id })}
                    aria-expanded={openChannels.has(bot.id)}
                    onPress={() =>
                      setOpenChannels((open) => {
                        const next = new Set(open);
                        if (!next.delete(bot.id)) next.add(bot.id);
                        return next;
                      })
                    }
                  >
                    {t("bots.channels")}
                  </Button>
                  <Button
                    isIconOnly
                    size="sm"
                    variant="ghost"
                    aria-label={t("bots.deleteAria", { name: bot.username || bot.id })}
                    isDisabled={remove.isPending && deleteBot?.id === bot.id}
                    onPress={() =>
                      setDeleteBot({ id: bot.id, name: bot.username || `bot-${bot.id}` })
                    }
                  >
                    <TrashIcon className="size-4" />
                  </Button>
                </div>
              </SettingsRow>
              {openChannels.has(bot.id) ? (
                <BotChannels botId={bot.id} name={String(bot.username || bot.id)} />
              ) : null}
            </div>
          ))
        ) : (
          <div className="px-5 py-8 text-sm text-muted">{t("bots.empty")}</div>
        )}
      </SettingsSection>
      <ConfirmDialog
        open={provisionAllOpen}
        onOpenChange={(open) => {
          if (!provisionAll.isPending) setProvisionAllOpen(open);
        }}
        title={t("bots.allTitle")}
        message={t("bots.allMsg")}
        confirmLabel={t("bots.allConfirm")}
        isDestructive={false}
        isPending={provisionAll.isPending}
        onConfirm={() => {
          if (!provisionAll.isPending) {
            provisionAll.mutate({ params: { header: { "Idempotency-Key": newIdempotencyKey() } } });
          }
        }}
      />
      <ConfirmDialog
        open={deleteBot !== null}
        onOpenChange={(open) => {
          if (!open && !remove.isPending) setDeleteBot(null);
        }}
        title={t("bots.delTitle")}
        message={t("bots.delMsg", { name: deleteBot?.name ?? "" })}
        confirmLabel={t("bots.delConfirm")}
        isPending={remove.isPending}
        onConfirm={() => {
          if (deleteBot) {
            remove.mutate({ params: { path: { botId: deleteBot.id } } });
          }
        }}
      />
    </div>
  );
}
