import { Button, Chip, ProgressBar, Table } from "@heroui/react";
import { toast } from "sonner";
import DownloadIcon from "~icons/gravity-ui/arrow-down-to-line";
import { $api } from "@/api/client";
import { normalizeApiError } from "@/api/errors";
import { SettingsRow, SettingsSection } from "@/components/settings-layout";
import { useDateTimeFormatter, useFormatBytes } from "@/lib/format";
import { useAppLocale } from "@/lib/locale";
import {
  copyErrorText,
  type DatabaseCopyRun,
  type DatabaseCopyStatus,
  failureText,
  refreshDatabaseCopy,
} from "./queries";

const STATE_COLORS = { running: "accent", succeeded: "success", failed: "danger" } as const;

function progressOf(run: DatabaseCopyRun, lastSize?: number) {
  const { sentBytes = 0, checkedBytes = 0 } = run;
  // Sending and reading back move the same number of bytes, so each is one half.
  if (checkedBytes > 0 && sentBytes > 0) return 50 + 50 * Math.min(checkedBytes / sentBytes, 1);
  if (sentBytes > 0 && lastSize) return 50 * Math.min(sentBytes / lastSize, 1);
  return undefined;
}

function RunningCopy({ run, lastSize }: { run: DatabaseCopyRun; lastSize?: number }) {
  const { t } = useAppLocale();
  const formatBytes = useFormatBytes();
  const { sentBytes, checkedBytes } = run;
  const value = progressOf(run, lastSize);
  return (
    <div className="space-y-2 border-border border-b px-5 py-4">
      <p role="status" className="text-sm font-medium">
        {t("dbCopy.running")}
      </p>
      <ProgressBar
        aria-label={t("dbCopy.running")}
        value={value}
        isIndeterminate={value === undefined}
        size="sm"
      >
        <ProgressBar.Track>
          <ProgressBar.Fill />
        </ProgressBar.Track>
      </ProgressBar>
      {sentBytes === undefined ? null : (
        <p className="text-xs text-muted">
          {checkedBytes
            ? t("dbCopy.checking", {
                size: formatBytes(checkedBytes),
                total: formatBytes(sentBytes),
              })
            : sentBytes
              ? t("dbCopy.sending", { size: formatBytes(sentBytes) })
              : t("dbCopy.preparing")}
        </p>
      )}
    </div>
  );
}

function RunsTable({ runs }: { runs: DatabaseCopyRun[] }) {
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const formatBytes = useFormatBytes();
  return (
    <Table variant="secondary" className="px-2 py-2">
      <Table.ScrollContainer>
        <Table.Content aria-label={t("dbCopy.copies")}>
          <Table.Header>
            <Table.Column isRowHeader>{t("dbCopy.colTime")}</Table.Column>
            <Table.Column className="hidden sm:table-cell">{t("dbCopy.colKind")}</Table.Column>
            <Table.Column>{t("dbCopy.colSize")}</Table.Column>
            <Table.Column>{t("dbCopy.colResult")}</Table.Column>
          </Table.Header>
          <Table.Body>
            {runs.map((run) => (
              <Table.Row key={run.id} id={run.id}>
                <Table.Cell className="align-top text-xs">
                  <time dateTime={run.startedAt}>
                    {formatDateTime.format(new Date(run.startedAt))}
                  </time>
                </Table.Cell>
                <Table.Cell className="hidden align-top text-xs sm:table-cell">
                  {t(run.scheduled ? "dbCopy.kindDaily" : "dbCopy.kindHand")}
                </Table.Cell>
                <Table.Cell className="whitespace-nowrap align-top text-xs">
                  {run.sizeBytes ? formatBytes(run.sizeBytes) : "–"}
                </Table.Cell>
                <Table.Cell className="align-top text-xs">
                  <Chip
                    size="sm"
                    variant="tertiary"
                    color={STATE_COLORS[run.state]}
                    className="-ms-1.5"
                  >
                    {t(`dbCopy.state.${run.state}`)}
                  </Chip>
                  {run.state === "failed" ? (
                    <p className="mt-1.5 whitespace-normal leading-relaxed">
                      {failureText(t, run.errorCode)}
                    </p>
                  ) : null}
                  {run.errorMessage ? (
                    <code className="mt-1 block select-text whitespace-normal break-words text-muted">
                      {run.errorMessage}
                    </code>
                  ) : null}
                </Table.Cell>
              </Table.Row>
            ))}
          </Table.Body>
        </Table.Content>
      </Table.ScrollContainer>
    </Table>
  );
}

// The frame gets a document only when the server refuses: a download leaves it empty.
function refusalIn(frame: HTMLIFrameElement) {
  const text = frame.contentDocument?.body?.textContent;
  if (!text) return undefined;
  let answer: unknown;
  try {
    answer = JSON.parse(text);
  } catch {
    answer = undefined;
  }
  return normalizeApiError(answer, new Response(null, { status: 500 }));
}

export function Copies({ status, blocked }: { status: DatabaseCopyStatus; blocked?: string }) {
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const { runs, lastGood, settings } = status;
  const latest = runs[0];
  const running = latest?.state === "running";
  const start = $api.useMutation("post", "/v1/database-copy/runs", {
    onSuccess: () => toast.success(t("dbCopy.started")),
    onError: (error) =>
      toast.error(t("dbCopy.startFailed"), { description: copyErrorText(t, error) }),
    onSettled: refreshDatabaseCopy,
  });
  const noDownload = running
    ? t("dbCopy.error.database_copy_running")
    : settings.passwordSet
      ? undefined
      : t("dbCopy.needPassword");
  return (
    <SettingsSection title={t("dbCopy.copies")} description={t("dbCopy.copiesDesc")}>
      {running ? <RunningCopy run={latest} lastSize={lastGood?.sizeBytes} /> : null}
      <SettingsRow
        label={t("dbCopy.copyNow")}
        description={<span id="copy-now-hint">{blocked ?? t("dbCopy.copyNowDesc")}</span>}
      >
        <div className="flex md:justify-end">
          <Button
            aria-describedby="copy-now-hint"
            isPending={start.isPending}
            isDisabled={running || Boolean(blocked)}
            onPress={() => start.mutate({})}
          >
            {t("dbCopy.copyNow")}
          </Button>
        </div>
      </SettingsRow>
      <SettingsRow
        label={t("dbCopy.download")}
        description={<span id="download-hint">{noDownload ?? t("dbCopy.downloadDesc")}</span>}
      >
        <form
          method="post"
          action="/api/v1/database-copy/download"
          target="database-copy-download"
          className="flex md:justify-end"
        >
          <Button
            type="submit"
            variant="secondary"
            aria-describedby="download-hint"
            isDisabled={Boolean(noDownload)}
          >
            <DownloadIcon className="size-4" />
            {t("dbCopy.download")}
          </Button>
          <iframe
            hidden
            name="database-copy-download"
            title={t("dbCopy.download")}
            onLoad={(event) => {
              const refusal = refusalIn(event.currentTarget);
              if (!refusal) return;
              toast.error(t("dbCopy.downloadFailed"), { description: copyErrorText(t, refusal) });
              void refreshDatabaseCopy();
            }}
          />
        </form>
      </SettingsRow>
      <p role="status" className="px-5 pt-3 pb-1 text-xs text-muted">
        {lastGood
          ? t("dbCopy.lastGood", {
              date: formatDateTime.format(new Date(lastGood.finishedAt ?? lastGood.startedAt)),
            })
          : t(runs.length ? "dbCopy.noGood" : "dbCopy.none")}
      </p>
      {runs.length ? <RunsTable runs={runs} /> : null}
    </SettingsSection>
  );
}
