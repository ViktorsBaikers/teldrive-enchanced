import { Button, Card, Chip, Spinner, Typography } from "@heroui/react";
import { createFileRoute, Link } from "@tanstack/react-router";
import { type ReactNode, useState } from "react";
import { $api } from "@/api/client";
import type { components } from "@/api/schema";
import { ChannelFill } from "@/components/channel-fill";
import { LinkButton } from "@/components/link-button";
import {
  EmptyState,
  LoadError,
  Page,
  PageHeader,
  StaleHint,
  useLoadRetry,
} from "@/components/page";
import { useCountFormatter, useFormatBytes, useFormatDuration } from "@/lib/format";
import { useAppLocale } from "@/lib/locale";
import WarningIcon from "~icons/gravity-ui/triangle-exclamation";

type Now = components["schemas"]["Now"];
type NowStream = components["schemas"]["NowStream"];
type NowUpload = components["schemas"]["NowUpload"];
type NowClient = components["schemas"]["NowClient"];
type WaitingFile = components["schemas"]["WaitingFile"];

const REFRESH_MS = 5_000;
const FIRST_ROWS = 20;
const LOW_PERCENT = 10;
const LOW_BYTES = 50 * 1024 ** 3;
const IDLE_SECONDS = 60;

/** How the reasons end that rclone gives for a held file. It can put more words before them. */
const HELD_REASONS = [
  { end: "upload conflicts with a committed result", text: "now.heldConflict" },
  { end: "stopped before this file was written in full", text: "now.heldCutOff" },
];

export const Route = createFileRoute("/now")({ component: NowPage });

const secondsBetween = (from: string, to: string) => (Date.parse(to) - Date.parse(from)) / 1000;

function isDiskLow({ cacheFreeBytes: free, cacheTotalBytes: total }: NowClient["status"]) {
  return total > 0 && (free < LOW_BYTES || free < (total / 100) * LOW_PERCENT);
}

type FileRead = NowStream & { key: string; connections: number };

/** A program can read one file through several requests at once: for the owner that is one read. */
function groupStreams(streams: NowStream[]): FileRead[] {
  const reads = new Map<string, FileRead>();
  for (const stream of streams) {
    const key = `${stream.fileId} ${stream.program ?? ""}`;
    const read = reads.get(key);
    if (!read) {
      reads.set(key, { ...stream, key, connections: 1 });
      continue;
    }
    // The file waits only while none of its requests gets content.
    const waitingSince =
      read.waitingSince && stream.waitingSince
        ? secondsBetween(read.waitingSince, stream.waitingSince) > 0
          ? stream.waitingSince
          : read.waitingSince
        : undefined;
    reads.set(key, {
      ...read,
      connections: read.connections + 1,
      position: Math.max(read.position, stream.position),
      bytesPerSecond: read.bytesPerSecond + stream.bytesPerSecond,
      waitingSince,
    });
  }
  return [...reads.values()];
}

function Bar({
  label,
  text,
  percent,
  color = "bg-accent",
}: {
  label: string;
  text: string;
  percent: number;
  color?: string;
}) {
  const value = Math.floor(Math.max(0, Math.min(100, percent || 0)));
  return (
    <div
      role="progressbar"
      aria-label={label}
      aria-valuemin={0}
      aria-valuemax={100}
      aria-valuenow={value}
      aria-valuetext={text}
      className="h-1.5 overflow-hidden rounded-full bg-default/40"
    >
      <div className={`h-full rounded-full ${color}`} style={{ width: `${value}%` }} />
    </div>
  );
}

function Section({
  title,
  detail,
  action,
  children,
}: {
  title: string;
  detail?: ReactNode;
  action?: ReactNode;
  children: ReactNode;
}) {
  return (
    <Card className="gap-0 overflow-hidden p-0">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border px-5 py-3.5">
        <div className="min-w-0">
          <Typography type="h2" className="text-base font-semibold">
            {title}
          </Typography>
          {detail ? <p className="break-words text-xs text-muted">{detail}</p> : null}
        </div>
        {action}
      </div>
      {children}
    </Card>
  );
}

function Rows<T>({
  label,
  items,
  total,
  empty,
  children,
}: {
  label: string;
  items: T[];
  total: number;
  empty: string;
  children: (item: T) => ReactNode;
}) {
  const { t } = useAppLocale();
  const formatCount = useCountFormatter();
  const [all, setAll] = useState(false);
  if (items.length === 0 && total === 0)
    return <p className="px-5 py-6 text-center text-sm text-muted">{empty}</p>;
  return (
    <>
      <ul aria-label={label} className="divide-y divide-border">
        {(all ? items : items.slice(0, FIRST_ROWS)).map(children)}
      </ul>
      {items.length > FIRST_ROWS || total > items.length ? (
        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-border px-5 py-3">
          {items.length > FIRST_ROWS ? (
            <Button
              size="sm"
              variant="tertiary"
              aria-expanded={all}
              onPress={() => setAll((shown) => !shown)}
            >
              {all
                ? t("now.showLess")
                : t("now.showAll", { count: formatCount.format(items.length) })}
            </Button>
          ) : null}
          {total > items.length ? (
            <p className="text-xs text-muted">
              {t("now.more", { count: formatCount.format(total - items.length) })}
            </p>
          ) : null}
        </div>
      ) : null}
    </>
  );
}

function FileRow({
  name,
  parentPath,
  parentId,
  status,
  details,
  children,
}: {
  name: string;
  parentPath?: string;
  parentId?: string;
  status?: ReactNode;
  details: (string | undefined)[];
  children?: ReactNode;
}) {
  const label = (
    <>
      {name}
      {parentPath ? (
        <span className="block text-xs font-normal text-muted">{parentPath}</span>
      ) : null}
    </>
  );
  const className = "min-w-0 flex-1 break-words text-sm font-medium";
  return (
    <li className="grid gap-2 px-5 py-3">
      <div className="flex flex-col gap-x-6 gap-y-1.5 sm:flex-row sm:items-start sm:justify-between">
        {parentPath ? (
          <Link
            to="/files"
            search={{ path: parentPath, parentId, query: "", view: "list" }}
            className={`${className} hover:underline`}
          >
            {label}
          </Link>
        ) : (
          <p className={className}>{label}</p>
        )}
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted tabular-nums sm:max-w-[50%] sm:justify-end">
          {details.filter(Boolean).map((detail) => (
            <span key={detail}>{detail}</span>
          ))}
          {status}
        </div>
      </div>
      {children}
    </li>
  );
}

function ReadRow({ read, at }: { read: FileRead; at: string }) {
  const { t } = useAppLocale();
  const formatBytes = useFormatBytes();
  const formatCount = useCountFormatter();
  const formatDuration = useFormatDuration();
  const place = t("now.of", { done: formatBytes(read.position), size: formatBytes(read.size) });
  return (
    <FileRow
      name={read.name}
      parentPath={read.parentPath}
      parentId={read.parentId}
      details={[
        read.program,
        read.connections > 1
          ? t("now.connections", { count: formatCount.format(read.connections) })
          : undefined,
        t("now.for", { time: formatDuration(secondsBetween(read.startedAt, at)) }),
        place,
      ]}
      status={
        read.waitingSince ? (
          <Chip size="sm" color="warning" variant="soft">
            {t("now.telegramWait", {
              time: formatDuration(secondsBetween(read.waitingSince, at)),
            })}
          </Chip>
        ) : (
          <span className="font-semibold text-foreground">
            {t("now.speed", { bytes: formatBytes(read.bytesPerSecond) })}
          </span>
        )
      }
    >
      <Bar
        label={t("now.readAria", { name: read.name })}
        text={place}
        percent={(read.position / read.size) * 100}
      />
    </FileRow>
  );
}

function UploadRow({ upload, at }: { upload: NowUpload; at: string }) {
  const { t } = useAppLocale();
  const formatBytes = useFormatBytes();
  const formatDuration = useFormatDuration();
  const done = formatBytes(upload.storedBytes);
  const idle = upload.idleSince ? secondsBetween(upload.idleSince, at) : 0;
  const stored =
    upload.size === undefined
      ? t("now.storedOpen", { done })
      : t("now.stored", { done, size: formatBytes(upload.size) });
  return (
    <FileRow
      name={upload.name}
      parentPath={upload.parentPath}
      parentId={upload.parentId}
      details={[
        t("now.for", { time: formatDuration(secondsBetween(upload.startedAt, at)) }),
        stored,
        idle >= IDLE_SECONDS ? t("now.idle", { time: formatDuration(idle) }) : undefined,
      ]}
      status={
        <Chip size="sm" color={upload.active ? "accent" : "default"} variant="soft">
          {t(upload.active ? "now.partMoves" : "now.partWaits")}
        </Chip>
      }
    >
      {upload.size ? (
        <Bar
          label={t("now.uploadAria", { name: upload.name })}
          text={stored}
          percent={(upload.storedBytes / upload.size) * 100}
        />
      ) : null}
    </FileRow>
  );
}

function WaitingRow({ file, age, silent }: { file: WaitingFile; age: number; silent: boolean }) {
  const { t } = useAppLocale();
  const formatBytes = useFormatBytes();
  const formatCount = useCountFormatter();
  const formatDuration = useFormatDuration();
  const slash = file.path.lastIndexOf("/");
  const known = HELD_REASONS.find(({ end }) => file.held?.endsWith(end));
  const due = file.dueInSeconds - age;
  const when = due > 0 ? t("now.due", { time: formatDuration(due) }) : t("now.dueNow");
  return (
    <FileRow
      name={file.path.slice(slash + 1)}
      parentPath={`/${file.path.slice(0, Math.max(0, slash))}`}
      details={[
        formatBytes(file.size),
        file.tries > 0 ? t("now.tries", { count: formatCount.format(file.tries) }) : undefined,
        // Nobody knows what a client that is silent has done since.
        file.held || file.uploading || silent ? undefined : when,
      ]}
      status={
        file.held ? (
          <Chip size="sm" color="warning" variant="soft">
            {t("now.held")}
          </Chip>
        ) : file.uploading ? (
          <Chip size="sm" color="accent" variant="soft">
            {t("now.uploading")}
          </Chip>
        ) : undefined
      }
    >
      {file.held ? (
        <p className="select-text break-words text-xs text-foreground">
          {known ? t(known.text) : t("now.heldReason", { reason: file.held })}
        </p>
      ) : null}
    </FileRow>
  );
}

/** A held file and a new one can have the same path. The key of a row stays when others leave. */
function withKeys(files: WaitingFile[]) {
  const counts = new Map<string, number>();
  return files.map((file) => {
    const count = (counts.get(file.path) ?? 0) + 1;
    counts.set(file.path, count);
    return { file, key: `${count} ${file.path}` };
  });
}

function ClientSection({ client, at }: { client: NowClient; at: string }) {
  const { t } = useAppLocale();
  const formatBytes = useFormatBytes();
  const formatCount = useCountFormatter();
  const formatDuration = useFormatDuration();
  const { status, silent } = client;
  const age = secondsBetween(client.reportedAt, at);
  const total = status.cacheTotalBytes;
  const free = t("now.disk", {
    free: formatBytes(status.cacheFreeBytes),
    total: formatBytes(total),
  });
  const cache = t("now.cacheUsed", { bytes: formatBytes(status.cacheUsedBytes) });
  return (
    <Section
      title={t("now.waiting")}
      detail={[status.host, status.program].filter(Boolean).join(" · ")}
      action={
        silent ? (
          <Chip size="sm" color="warning" variant="soft">
            {t("now.silent")}
          </Chip>
        ) : (
          <span className="text-xs text-muted tabular-nums">
            {t("now.waitingSum", {
              count: formatCount.format(status.waitingFiles),
              bytes: formatBytes(status.waitingBytes),
            })}
          </span>
        )
      }
    >
      {silent ? (
        <p className="border-b border-border bg-warning/10 px-5 py-2.5 text-sm">
          {t("now.silentDesc", { time: formatDuration(age) })}
        </p>
      ) : null}
      <div className="grid gap-1.5 border-b border-border px-5 py-3 text-xs text-muted">
        <div className="flex flex-wrap justify-between gap-x-6 gap-y-1 tabular-nums">
          <span>{total > 0 ? free : t("now.diskUnknown")}</span>
          <span>{cache}</span>
        </div>
        {total > 0 ? (
          <Bar
            label={t("now.diskAria", { host: status.host || status.program })}
            text={free}
            percent={100 - (status.cacheFreeBytes / total) * 100}
            color={isDiskLow(status) ? "bg-warning" : undefined}
          />
        ) : null}
      </div>
      <Rows
        label={`${t("now.waiting")} ${status.host}`.trim()}
        items={withKeys(status.files)}
        total={status.waitingFiles}
        empty={t("now.waitingNone")}
      >
        {({ file, key }) => <WaitingRow key={key} file={file} age={age} silent={silent} />}
      </Rows>
    </Section>
  );
}

function BotCount({ label, count }: { label: string; count: number }) {
  const formatCount = useCountFormatter();
  return (
    <div className="flex flex-col-reverse justify-end">
      <dt className="text-xs text-muted">{label}</dt>
      <dd className="text-2xl font-semibold tracking-tight">{formatCount.format(count)}</dd>
    </div>
  );
}

function NowContent({ now }: { now: Now }) {
  const { t } = useAppLocale();
  const formatBytes = useFormatBytes();
  const { at, uploads, clients, bots, channel } = now;
  const reads = groupStreams(now.streams);
  const lowDisks = clients.filter((client) => !client.silent && isDiskLow(client.status));
  const idle =
    reads.length === 0 &&
    now.uploadsTotal === 0 &&
    clients.every((client) => client.status.waitingFiles === 0);
  return (
    <>
      {lowDisks.map(({ id, status }) => (
        <div
          key={id}
          className="flex items-start gap-3 rounded-2xl border border-warning/40 bg-warning/10 px-5 py-3.5 text-sm"
        >
          <WarningIcon aria-hidden="true" className="mt-0.5 size-4 shrink-0 text-warning" />
          <div className="min-w-0 break-words">
            <p className="font-semibold">
              {t("now.diskLow", {
                host: status.host || status.program,
                free: formatBytes(status.cacheFreeBytes),
              })}
            </p>
            <p>{t("now.diskLowDesc")}</p>
          </div>
        </div>
      ))}
      {idle ? (
        <EmptyState title={t("now.empty")} description={t("now.emptyDesc")} />
      ) : (
        <>
          <Section title={t("now.streams")}>
            <Rows
              label={t("now.streams")}
              items={reads}
              total={reads.length}
              empty={t("now.streamsNone")}
            >
              {(read) => <ReadRow key={read.key} read={read} at={at} />}
            </Rows>
          </Section>
          <Section title={t("now.uploads")}>
            <Rows
              label={t("now.uploads")}
              items={uploads}
              total={now.uploadsTotal}
              empty={t("now.uploadsNone")}
            >
              {(upload) => <UploadRow key={upload.uploadId} upload={upload} at={at} />}
            </Rows>
          </Section>
        </>
      )}
      {clients.map((client) => (
        <ClientSection key={client.id} client={client} at={at} />
      ))}
      {clients.length === 0 ? (
        <Section title={t("now.waiting")}>
          <div className="px-5 py-4 text-sm">
            <p className="font-medium">{t("now.noClient")}</p>
            <p className="mt-1 text-muted">{t("now.noClientDesc")}</p>
          </div>
        </Section>
      ) : null}
      <div className="grid gap-5 md:grid-cols-2">
        <Section
          title={t("now.bots")}
          action={
            <LinkButton to="/settings/bots" size="sm" variant="tertiary">
              {t("problems.open.bots")}
            </LinkButton>
          }
        >
          <dl className="grid grid-cols-3 gap-4 px-5 py-4">
            <BotCount label={t("now.botsWorking")} count={bots.working} />
            <BotCount label={t("now.botsWaiting")} count={bots.waiting} />
            <BotCount label={t("now.botsOff")} count={bots.disabled} />
          </dl>
        </Section>
        <Section
          title={t("now.channel")}
          detail={channel?.name}
          action={
            <LinkButton to="/settings/channels" size="sm" variant="tertiary">
              {t("problems.open.channels")}
            </LinkButton>
          }
        >
          <div className="px-5 py-4 text-sm text-muted">
            {!channel ? (
              t("now.channelNone")
            ) : channel.fill ? (
              <ChannelFill name={channel.name} selected {...channel.fill} />
            ) : (
              t("now.channelCounting")
            )}
          </div>
        </Section>
      </div>
    </>
  );
}

function NowPage() {
  const { t } = useAppLocale();
  const query = $api.useQuery("get", "/v1/now", undefined, {
    staleTime: 0,
    refetchInterval: REFRESH_MS,
    refetchOnWindowFocus: "always",
  });
  const load = useLoadRetry(query);
  return (
    <Page className="max-w-5xl">
      <PageHeader title={t("nav.now")} description={t("now.desc")} />
      {load.stale ? <StaleHint isRetrying={load.isRetrying} onRetry={() => load.retry()} /> : null}
      {load.failed ? (
        <LoadError
          title={t("now.loadFailed")}
          error={load.error}
          isRetrying={load.isRetrying}
          onRetry={() => load.retry()}
        />
      ) : query.data ? (
        <NowContent now={query.data} />
      ) : (
        <div className="flex justify-center py-20">
          <Spinner size="lg" />
        </div>
      )}
    </Page>
  );
}
