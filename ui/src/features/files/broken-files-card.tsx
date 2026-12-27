import { Button, Card } from "@heroui/react";
import { Link } from "@tanstack/react-router";
import type { components } from "@/api/schema";
import { downloadJsonFile } from "@/lib/download-json";
import { useCountFormatter, useFormatBytes, usePercentFormatter } from "@/lib/format";
import { useAppLocale } from "@/lib/locale";
import DownloadIcon from "~icons/gravity-ui/arrow-down-to-line";

export function BrokenFilesCard({ items: files, total }: components["schemas"]["BrokenFileList"]) {
  const { t } = useAppLocale();
  const formatBytes = useFormatBytes();
  const formatCount = useCountFormatter();
  const formatPercent = usePercentFormatter();
  return (
    <Card className="overflow-hidden p-0">
      <div className="flex flex-wrap items-center justify-between gap-2 border-border border-b px-5 py-3.5">
        <div>
          <h2 className="text-sm font-semibold">{t("taskDetail.broken")}</h2>
          <p className="mt-0.5 text-xs text-muted">
            {t("taskDetail.brokenDesc")}
            {total > files.length
              ? ` ${t("taskDetail.brokenTruncated", {
                  shown: formatCount.format(files.length),
                  total: formatCount.format(total),
                })}`
              : ""}
          </p>
        </div>
        <Button
          size="sm"
          variant="tertiary"
          onPress={() => downloadJsonFile("broken-files.json", files)}
        >
          <DownloadIcon className="size-3.5" /> {t("taskDetail.downloadList")}
        </Button>
      </div>
      <ul className="max-h-96 divide-y divide-border overflow-y-auto">
        {files.map((file) => (
          <li key={file.fileId} className="flex flex-wrap items-center gap-x-6 gap-y-1 px-5 py-3">
            <Link
              to="/files"
              search={{ path: file.parentPath, parentId: file.parentId, query: "", view: "list" }}
              className="min-w-0 basis-full break-words text-sm font-medium hover:underline sm:flex-1"
            >
              {file.name}
              <span className="block text-xs font-normal text-muted">{file.parentPath}</span>
            </Link>
            <span className="text-xs text-muted">{formatBytes(file.size)}</span>
            {file.damagedAt === undefined ? null : (
              <span className="text-xs text-danger">
                {t("taskDetail.damagedAt", {
                  percent: formatPercent.format(file.damagedAt / file.size),
                })}
              </span>
            )}
            {file.missingParts > 0 ? (
              <span className="text-xs text-muted">
                {t(file.missingParts === 1 ? "taskDetail.missingOne" : "taskDetail.missingMany", {
                  count: formatCount.format(file.missingParts),
                })}
              </span>
            ) : null}
          </li>
        ))}
      </ul>
    </Card>
  );
}
