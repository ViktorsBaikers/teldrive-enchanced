import { Button, Description, FieldError, Input, Label, TextField } from "@heroui/react";
import { type ComponentProps, useState } from "react";
import { SettingsRow, SettingsSection } from "@/components/settings-layout";
import { useAppLocale } from "@/lib/locale";
import { Notice, PublicKey } from "./notices";
import type { DatabaseCopySettings } from "./queries";
import { localTime, minuteOfDayUTC } from "./time";

export type Draft = Partial<{
  host: string;
  port: string;
  username: string;
  folder: string;
  password: string;
  repeat: string;
  time: string;
}>;

export type SettingsChange = {
  minuteOfDay: number;
  host: string;
  port: number;
  username: string;
  folder: string;
  password?: string;
};

function Field({
  label,
  hint,
  error,
  ...input
}: { label: string; hint?: string; error?: string } & ComponentProps<typeof Input>) {
  return (
    <TextField className="grid min-w-0 content-start gap-1" isInvalid={Boolean(error)}>
      <Label>{label}</Label>
      <Input className="w-full min-w-0" {...input} />
      {hint && !error ? <Description>{hint}</Description> : null}
      {error ? <FieldError>{error}</FieldError> : null}
    </TextField>
  );
}

export function SettingsForm({
  settings,
  keptCopies,
  draft,
  onDraft,
  isSaving,
  onSave,
}: {
  settings: DatabaseCopySettings;
  keptCopies: number;
  draft: Draft;
  onDraft: (draft: Draft) => void;
  isSaving: boolean;
  onSave: (change: SettingsChange, targetChanged: boolean) => void;
}) {
  const { t } = useAppLocale();
  const [submitted, setSubmitted] = useState(false);
  const host = (draft.host ?? settings.host).trim();
  const port = draft.port ?? String(settings.port);
  const username = (draft.username ?? settings.username).trim();
  const folder = (draft.folder ?? settings.folder).trim();
  const time = draft.time ?? localTime(settings.minuteOfDay);
  const password = draft.password ?? "";
  const repeat = draft.repeat ?? "";
  const portError =
    /^\d{1,5}$/.test(port) && Number(port) >= 1 && Number(port) <= 65535
      ? undefined
      : t("dbCopy.portBad");
  const timeError = time ? undefined : t("dbCopy.timeBad");
  const shortError =
    password && [...password].length < 12 && (submitted || repeat)
      ? t("dbCopy.passwordShort")
      : undefined;
  const repeatError =
    password !== repeat && (submitted || repeat) ? t("dbCopy.passwordDiffers") : undefined;
  const targetChanged =
    host !== settings.host ||
    Number(port) !== settings.port ||
    username !== settings.username ||
    folder !== settings.folder;
  const field = (name: keyof Draft) => ({
    value: { host, port, username, folder, time, password, repeat, ...draft }[name],
    onChange: (event: { currentTarget: { value: string } }) =>
      onDraft({ ...draft, [name]: event.currentTarget.value }),
  });
  return (
    <form
      noValidate
      className="space-y-6"
      onSubmit={(event) => {
        event.preventDefault();
        setSubmitted(true);
        if (portError || timeError || password !== repeat) return;
        if (password && [...password].length < 12) return;
        setSubmitted(false);
        onSave(
          {
            minuteOfDay: draft.time ? minuteOfDayUTC(draft.time) : settings.minuteOfDay,
            host,
            port: Number(port),
            username,
            folder,
            password: password || undefined,
          },
          targetChanged,
        );
      }}
    >
      <SettingsSection title={t("dbCopy.machine")} description={t("dbCopy.machineDesc")}>
        <div className="grid gap-4 border-border border-b px-5 py-4 sm:grid-cols-[minmax(0,1fr)_7rem]">
          <Field
            label={t("dbCopy.host")}
            hint={t("dbCopy.hostHint")}
            maxLength={253}
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            {...field("host")}
          />
          <Field
            label={t("dbCopy.port")}
            error={portError}
            inputMode="numeric"
            autoComplete="off"
            {...field("port")}
          />
          <Field
            label={t("dbCopy.user")}
            maxLength={255}
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            {...field("username")}
          />
          <div className="sm:col-span-2">
            <Field
              label={t("dbCopy.folder")}
              hint={t("dbCopy.folderHint")}
              maxLength={4096}
              autoComplete="off"
              autoCapitalize="none"
              spellCheck={false}
              {...field("folder")}
            />
          </div>
          {settings.enabled && targetChanged ? (
            <div role="status" className="sm:col-span-2">
              <Notice status="warning" title={t("dbCopy.targetWarn")} />
            </div>
          ) : null}
        </div>
        <SettingsRow
          align="start"
          label={t("dbCopy.publicKey")}
          description={t("dbCopy.publicKeyHint")}
        >
          <PublicKey value={settings.publicKey} />
        </SettingsRow>
      </SettingsSection>
      <SettingsSection
        title={t("dbCopy.password")}
        description={t(settings.passwordSet ? "dbCopy.passwordIsSet" : "dbCopy.passwordNone")}
      >
        <div className="grid gap-4 px-5 py-4 sm:grid-cols-2">
          <div className="sm:col-span-2">
            <Notice status="warning" title={t("dbCopy.passwordWarn")} />
          </div>
          <Field
            label={t("dbCopy.passwordNew")}
            hint={t("dbCopy.passwordShort")}
            error={shortError}
            type="password"
            maxLength={1024}
            autoComplete="new-password"
            {...field("password")}
          />
          <Field
            label={t("dbCopy.passwordRepeat")}
            error={repeatError}
            type="password"
            maxLength={1024}
            autoComplete="new-password"
            {...field("repeat")}
          />
        </div>
      </SettingsSection>
      <SettingsSection title={t("dbCopy.schedule")}>
        <SettingsRow
          align="start"
          label={t("dbCopy.time")}
          description={t("dbCopy.timeHint", {
            zone: Intl.DateTimeFormat().resolvedOptions().timeZone,
          })}
        >
          <TextField className="grid gap-1" isInvalid={Boolean(timeError)}>
            <Label className="sr-only">{t("dbCopy.time")}</Label>
            <Input type="time" {...field("time")} />
            {timeError ? <FieldError>{timeError}</FieldError> : null}
          </TextField>
        </SettingsRow>
        <SettingsRow
          label={t("dbCopy.kept")}
          description={t("dbCopy.keptDesc", { count: keptCopies })}
        >
          <p className="text-sm font-medium md:text-right">{keptCopies}</p>
        </SettingsRow>
      </SettingsSection>
      <div className="flex justify-end">
        <Button type="submit" isPending={isSaving} isDisabled={Object.keys(draft).length === 0}>
          {t("dbCopy.save")}
        </Button>
      </div>
    </form>
  );
}
