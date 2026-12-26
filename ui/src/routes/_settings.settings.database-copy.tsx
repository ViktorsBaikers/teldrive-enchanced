import { Button, Label, Spinner, Switch } from "@heroui/react";
import { useQuery } from "@tanstack/react-query";
import { createFileRoute } from "@tanstack/react-router";
import { useRef, useState } from "react";
import { useDateFormatter } from "react-aria";
import { toast } from "sonner";
import { $api } from "@/api/client";
import { currentUserQueryOptions } from "@/auth/queries";
import { EmptyState, LoadError, StaleHint, useLoadRetry } from "@/components/page";
import { SettingsPageHeader, SettingsRow, SettingsSection } from "@/components/settings-layout";
import { Copies } from "@/features/database-copy/copies";
import { CodeLine, HoldNotice, HostKeyNotice, Notice } from "@/features/database-copy/notices";
import {
  copyErrorText,
  type DatabaseCopyStatus,
  failureText,
  refreshDatabaseCopy,
  setCopySettings,
  useDatabaseCopy,
} from "@/features/database-copy/queries";
import {
  type Draft,
  type SettingsChange,
  SettingsForm,
} from "@/features/database-copy/settings-form";
import { localTime } from "@/features/database-copy/time";
import { useDateTimeFormatter, useFormatBytes } from "@/lib/format";
import { useAppLocale } from "@/lib/locale";

export const Route = createFileRoute("/_settings/settings/database-copy")({
  component: DatabaseCopyPage,
});

const FINGERPRINT_COMMAND = "cat /etc/ssh/ssh_host_*_key.pub | ssh-keygen -lf -";

function Loading() {
  const { t } = useAppLocale();
  return (
    <div role="status" aria-label={t("dbCopy.loading")} className="flex justify-center py-16">
      <Spinner size="lg" />
    </div>
  );
}

function DatabaseCopyPage() {
  const { t } = useAppLocale();
  const { data: user } = useQuery(currentUserQueryOptions());
  return (
    <div className="space-y-6">
      <SettingsPageHeader title={t("dbCopy.title")} description={t("dbCopy.desc")} />
      {!user ? (
        <Loading />
      ) : user.capabilities.includes("system.owner") ? (
        <OwnerPage />
      ) : (
        <EmptyState title={t("dbCopy.ownerOnly")} description={t("dbCopy.ownerOnlyDesc")} />
      )}
    </div>
  );
}

function OwnerPage() {
  const { t } = useAppLocale();
  const query = useDatabaseCopy();
  const load = useLoadRetry(query);
  if (load.failed)
    return (
      <LoadError
        title={t("dbCopy.loadFailed")}
        error={load.error}
        isRetrying={load.isRetrying}
        onRetry={() => load.retry()}
      />
    );
  if (!query.data) return <Loading />;
  return (
    <>
      {load.stale ? <StaleHint isRetrying={load.isRetrying} onRetry={() => load.retry()} /> : null}
      <DatabaseCopy status={query.data} />
    </>
  );
}

function DatabaseCopy({ status }: { status: DatabaseCopyStatus }) {
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const formatTime = useDateFormatter({ hour: "numeric", minute: "2-digit" });
  const formatBytes = useFormatBytes();
  const { settings, runs, hold } = status;
  const [draft, setDraft] = useState<Draft>({});
  const resultRef = useRef<HTMLDivElement>(null);
  const save = $api.useMutation("put", "/v1/database-copy");
  const test = $api.useMutation("post", "/v1/database-copy/test", {
    onError: (error) =>
      toast.error(t("dbCopy.testFailed"), { description: copyErrorText(t, error) }),
    onSettled: refreshDatabaseCopy,
  });
  const forget = $api.useMutation("delete", "/v1/database-copy/host-key");
  const result = test.data;
  const running = runs[0]?.state === "running";

  const put = async (enabled: boolean, change?: SettingsChange) => {
    const { minuteOfDay, host, port, username, folder } = settings;
    try {
      const saved = await save.mutateAsync({
        body: { enabled, ...(change ?? { minuteOfDay, host, port, username, folder }) },
      });
      setCopySettings(saved);
      return true;
    } catch (error) {
      toast.error(t("dbCopy.saveFailed"), { description: copyErrorText(t, error) });
      return false;
    }
  };
  const runTest = async (trustFingerprint?: string) => {
    await test.mutateAsync({ body: { trustFingerprint } }).catch(() => {});
    resultRef.current?.focus();
  };

  const missing = !(settings.host && settings.username && settings.folder)
    ? t("dbCopy.needTarget")
    : !settings.passwordSet
      ? t("dbCopy.needPassword")
      : !settings.testedAt
        ? t("dbCopy.needTest")
        : undefined;
  const unsaved = Object.keys(draft).length > 0 ? t("dbCopy.unsaved") : undefined;
  const blocked = unsaved ?? missing;
  const lastRun = runs[0];
  const runShowsOtherKey =
    lastRun?.errorCode === "host_key_changed" &&
    Boolean(settings.testedAt && settings.testedAt < lastRun.startedAt);
  const otherKey = result ? result.errorCode === "host_key_changed" : runShowsOtherKey;
  const [hours, minutes] = localTime(settings.minuteOfDay).split(":").map(Number);

  return (
    <>
      {hold ? <HoldNotice hold={hold} /> : null}
      {otherKey && settings.hostKeyFingerprint ? (
        <HostKeyNotice
          trusted={settings.hostKeyFingerprint}
          shown={result?.hostKeyFingerprint}
          isPending={forget.isPending || test.isPending}
          onAccept={async () => {
            try {
              await forget.mutateAsync({});
              await runTest();
            } catch (error) {
              toast.error(t("dbCopy.saveFailed"), { description: copyErrorText(t, error) });
            }
          }}
        />
      ) : null}
      <SettingsSection title={t("dbCopy.daily")}>
        <SettingsRow
          label={
            settings.enabled
              ? t("dbCopy.dailyOn", {
                  time: formatTime.format(new Date(2000, 0, 1, hours, minutes)),
                })
              : t("dbCopy.dailyOff")
          }
          description={
            settings.enabled || !blocked ? undefined : <span id="switch-reason">{blocked}</span>
          }
        >
          <Switch
            className="md:justify-self-end"
            aria-describedby={settings.enabled || !blocked ? undefined : "switch-reason"}
            isSelected={settings.enabled}
            isDisabled={save.isPending || (!settings.enabled && Boolean(blocked))}
            onChange={async (enabled) => {
              if (await put(enabled))
                toast.success(t(enabled ? "dbCopy.turnedOn" : "dbCopy.turnedOff"));
            }}
          >
            <Switch.Content>
              <Switch.Control>
                <Switch.Thumb />
              </Switch.Control>
              <Label>{t("dbCopy.daily")}</Label>
            </Switch.Content>
          </Switch>
        </SettingsRow>
      </SettingsSection>
      <SettingsForm
        settings={settings}
        keptCopies={status.keptCopies}
        draft={draft}
        onDraft={setDraft}
        isSaving={save.isPending}
        onSave={async (change, targetChanged) => {
          if (!(await put(settings.enabled && !targetChanged, change))) return;
          setDraft({});
          if (targetChanged) test.reset();
          toast.success(t("dbCopy.saved"));
        }}
      />
      <SettingsSection title={t("dbCopy.connection")} description={t("dbCopy.connectionDesc")}>
        <div>
          <SettingsRow
            label={
              settings.testedAt
                ? t("dbCopy.tested", { date: formatDateTime.format(new Date(settings.testedAt)) })
                : t("dbCopy.neverTested")
            }
            description={
              <span id="test-hint">
                {unsaved ??
                  (settings.host
                    ? running
                      ? t("dbCopy.error.database_copy_running")
                      : null
                    : t("dbCopy.needTarget"))}
              </span>
            }
          >
            <div className="flex md:justify-end">
              <Button
                variant="secondary"
                aria-describedby="test-hint"
                isPending={test.isPending}
                isDisabled={Boolean(unsaved) || running || !settings.host}
                onPress={() => void runTest()}
              >
                {t("dbCopy.test")}
              </Button>
            </div>
          </SettingsRow>
        </div>
        <div
          ref={resultRef}
          tabIndex={-1}
          role="status"
          className="outline-none empty:hidden not-empty:border-border not-empty:border-t not-empty:px-5 not-empty:py-4"
        >
          {!result || otherKey ? null : !result.succeeded ? (
            <Notice status="danger" title={t("dbCopy.testFailed")}>
              <p>{failureText(t, result.errorCode)}</p>
              {result.errorMessage ? (
                <code className="block select-text break-words text-xs text-muted">
                  {result.errorMessage}
                </code>
              ) : null}
            </Notice>
          ) : result.trusted ? (
            <Notice
              status="success"
              title={t(
                test.variables?.body?.trustFingerprint ? "dbCopy.nowTrusted" : "dbCopy.testGood",
              )}
            >
              {result.freeBytes === undefined ? null : (
                <p>{t("dbCopy.testFree", { size: formatBytes(result.freeBytes) })}</p>
              )}
            </Notice>
          ) : (
            <Notice status="warning" title={t("dbCopy.compare")}>
              <CodeLine label={t("dbCopy.fingerprint")} value={result.hostKeyFingerprint ?? ""} />
              <p>{t("dbCopy.compareText")}</p>
              <CodeLine label={t("dbCopy.command")} value={FINGERPRINT_COMMAND} />
              <Button
                size="sm"
                isPending={test.isPending}
                onPress={() => void runTest(result.hostKeyFingerprint)}
              >
                {t("dbCopy.trust")}
              </Button>
            </Notice>
          )}
        </div>
      </SettingsSection>
      <Copies status={status} blocked={blocked} />
    </>
  );
}
