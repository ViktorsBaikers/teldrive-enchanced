import { Button, Chip, Label, Spinner, TextArea, TextField } from "@heroui/react";
import { createFileRoute } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { toast } from "sonner";
import TrashIcon from "~icons/gravity-ui/trash-bin";
import { $api } from "@/api/client";
import { userMessage } from "@/api/errors";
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

const STATE_CHIP = {
  working: { color: "success", label: "bots.enabled" },
  waiting: { color: "warning", label: "bots.waiting" },
  stopped: { color: "warning", label: "bots.disabled" },
} as const;

const FINISHED: ReadonlySet<string> = new Set(["completed", "discarded", "cancelled"]);

/** Retry for a stopped bot. Follows the task that it started, on this page only. */
function BotRetry({ bot, onChange }: { bot: BotSummary; onChange: () => void }) {
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const provision = $api.useMutation("post", "/v1/bots/{botId}/provision", {
    onSuccess: () => {
      toast.success(t("bots.provisionQueued"), { description: t("bots.provisionQueuedDesc") });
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
  else if (status === "completed") result = t("bots.retryDone");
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
      {!bot.enabled ? (
        <Button
          size="sm"
          variant="secondary"
          aria-label={t("bots.retryAria", { name: bot.username || bot.id })}
          isPending={isPending}
          onPress={() =>
            provision.mutate({
              params: {
                path: { botId: bot.id },
                header: { "Idempotency-Key": newIdempotencyKey() },
              },
            })
          }
        >
          {t("bots.retry")}
        </Button>
      ) : null}
    </>
  );
}

function BotsSettings() {
  const [token, setToken] = useState("");
  const [isAddingBots, setIsAddingBots] = useState(false);
  const [deleteBot, setDeleteBot] = useState<{ id: number; name: string } | null>(null);
  const [provisionAllOpen, setProvisionAllOpen] = useState(false);
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const query = $api.useSuspenseQuery(
    "get",
    "/v1/bots",
    { params: { query: { limit: 200 } } },
    { staleTime: 20_000 },
  );
  const load = useLoadRetry(query);
  const count = { working: 0, waiting: 0, stopped: 0 };
  for (const bot of query.data.items) count[botState(bot)]++;
  const create = $api.useMutation("post", "/v1/bots");
  const provisionAll = $api.useMutation("post", "/v1/bots/provision", {
    onSuccess: (result) => {
      setProvisionAllOpen(false);
      if (result.jobIds.length === 0) {
        toast.info(t("bots.noBots"));
        return;
      }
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
  const refresh = () =>
    getQueryClient().invalidateQueries({ queryKey: $api.queryOptions("get", "/v1/bots").queryKey });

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
            isDisabled={!query.data.items.length || provisionAll.isPending || remove.isPending}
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
        {/* The server returns up to 200 bots: with more, a count of this page would be wrong. */}
        {query.data.items.length && !query.data.nextCursor ? (
          <p className="border-border border-b px-5 py-3 text-sm font-medium">
            {t(count.waiting > 0 ? "bots.summaryWaiting" : "bots.summary", count)}
          </p>
        ) : null}
        {query.data.items.length ? (
          query.data.items.map((bot) => (
            <SettingsRow
              key={bot.id}
              label={`@${bot.username || `bot-${bot.id}`}`}
              description={
                <>
                  {bot.lastFailureReason ? (
                    <span className="block text-foreground">
                      {t(`bots.reason.${bot.lastFailureReason}`)}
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
              <div className="flex items-center justify-end gap-2">
                <Chip color={STATE_CHIP[botState(bot)].color} variant="tertiary">
                  {t(STATE_CHIP[botState(bot)].label)}
                </Chip>
                <BotRetry bot={bot} onChange={refresh} />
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
