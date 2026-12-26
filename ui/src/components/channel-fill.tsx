import type { components } from "@/api/schema";
import { useCountFormatter } from "@/lib/format";
import { useAppLocale } from "@/lib/locale";

const NEARLY_FULL = 80;

type ChannelFillProps = Pick<
  components["schemas"]["StorageChannelStatistic"],
  "name" | "selected" | "usedParts" | "partLimit" | "autoCreate"
>;

/** How much of a channel is in use. Only the selected one takes uploads, so only it gets a hint. */
export function ChannelFill({
  name,
  selected,
  usedParts,
  partLimit,
  autoCreate,
}: ChannelFillProps) {
  const { t } = useAppLocale();
  const formatCount = useCountFormatter();
  const used = formatCount.format(usedParts);
  if (partLimit <= 0)
    return <p className="text-xs text-muted">{t("channels.fillOpen", { used })}</p>;
  const percent = Math.min(100, Math.floor((usedParts / partLimit) * 100));
  const text = t("channels.fill", { used, limit: formatCount.format(partLimit), pct: percent });
  const hint = autoCreate
    ? "channel_nearly_full_auto"
    : percent >= 100
      ? "channel_full"
      : "channel_nearly_full";
  const color = percent >= 100 ? "bg-danger" : percent >= NEARLY_FULL ? "bg-warning" : "bg-accent";
  return (
    <div className="grid gap-1.5">
      <p className="text-xs text-muted">{text}</p>
      <div
        role="progressbar"
        aria-label={t("channels.fillAria", { name })}
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={percent}
        aria-valuetext={text}
        className="h-2 overflow-hidden rounded-full bg-default/40"
      >
        <div className={`h-full rounded-full ${color}`} style={{ width: `${percent}%` }} />
      </div>
      {selected && percent >= NEARLY_FULL ? (
        <p className="text-xs text-foreground">{t(`problems.next.${hint}`)}</p>
      ) : null}
    </div>
  );
}
