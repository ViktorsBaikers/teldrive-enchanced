import { Alert, Button } from "@heroui/react";
import { type ReactNode, useState } from "react";
import { toast } from "sonner";
import { ConfirmDialog } from "@/components/dialogs/confirm-dialog";
import { copyText } from "@/features/files/download";
import { useDateTimeFormatter } from "@/lib/format";
import { useAppLocale } from "@/lib/locale";
import type { DatabaseCopyStatus } from "./queries";

/** A key, fingerprint or command: whole, in one piece for a selection by hand. */
export function CodeLine({ label, value }: { label: string; value: string }) {
  return (
    <div className="min-w-0">
      <p className="text-xs text-muted">{label}</p>
      <code className="mt-1 block select-all break-all rounded-lg bg-default/40 px-3 py-2 text-xs text-foreground">
        {value}
      </code>
    </div>
  );
}

export function Notice({
  status,
  title,
  children,
}: {
  status: "success" | "warning" | "danger";
  title: string;
  children?: ReactNode;
}) {
  return (
    <Alert
      status={status}
      className={`border shadow-none ${status === "danger" ? "border-danger/40 bg-danger/10" : "border-border"}`}
    >
      <Alert.Indicator />
      <Alert.Content className="min-w-0">
        <Alert.Title>{title}</Alert.Title>
        {children ? <div className="mt-1 space-y-3 text-sm text-foreground">{children}</div> : null}
      </Alert.Content>
    </Alert>
  );
}

export function HoldNotice({ hold }: { hold: NonNullable<DatabaseCopyStatus["hold"]> }) {
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();
  const date = (value: string) => formatDateTime.format(new Date(value));
  return (
    <Notice status="warning" title={t("dbCopy.hold")}>
      <p>
        {t("dbCopy.holdText", { restored: date(hold.restoredAt), copied: date(hold.copiedAt) })}
      </p>
      <CodeLine label={t("dbCopy.command")} value="teldrive resume-workers" />
    </Notice>
  );
}

export function HostKeyNotice({
  trusted,
  shown,
  isPending,
  onAccept,
}: {
  trusted: string;
  shown?: string;
  isPending: boolean;
  onAccept: () => void;
}) {
  const { t } = useAppLocale();
  const [asking, setAsking] = useState(false);
  return (
    <div role="alert">
      <Notice status="danger" title={t("dbCopy.keyChanged")}>
        <p>{t("dbCopy.keyChangedText")}</p>
        <CodeLine label={t("dbCopy.keyTrusted")} value={trusted} />
        {shown ? <CodeLine label={t("dbCopy.keyShown")} value={shown} /> : null}
        <Button
          size="sm"
          variant="danger-soft"
          isPending={isPending}
          onPress={() => setAsking(true)}
        >
          {t("dbCopy.keyAccept")}
        </Button>
      </Notice>
      <ConfirmDialog
        open={asking}
        onOpenChange={setAsking}
        title={t("dbCopy.keyAccept")}
        message={t("dbCopy.keyAcceptMsg")}
        confirmLabel={t("dbCopy.keyAcceptConfirm")}
        isDestructive={false}
        onConfirm={() => {
          setAsking(false);
          onAccept();
        }}
      />
    </div>
  );
}

export function PublicKey({ value }: { value: string }) {
  const { t } = useAppLocale();
  return (
    <div className="space-y-2">
      <code className="block select-all break-all rounded-lg bg-default/40 px-3 py-2 text-xs">
        {value}
      </code>
      <Button
        size="sm"
        variant="secondary"
        onPress={() =>
          copyText(value).then(
            () => toast.success(t("dbCopy.keyCopied")),
            () => toast.error(t("dbCopy.keyCopyFailed")),
          )
        }
      >
        {t("dbCopy.copyKey")}
      </Button>
    </div>
  );
}
