import { Button, Card, Checkbox, Chip, Spinner } from "@heroui/react";
import { createFileRoute } from "@tanstack/react-router";
import { useRef, useState } from "react";
import {
  Collection,
  GridList,
  GridListItem,
  GridListLoadMoreItem,
  ListLayout,
  type Selection,
  Virtualizer,
} from "react-aria-components";
import { toast } from "sonner";
import FolderIcon from "~icons/gravity-ui/folder";
import RefreshIcon from "~icons/gravity-ui/arrow-rotate-left";
import RestoreIcon from "~icons/gravity-ui/arrow-rotate-left";
import TrashIcon from "~icons/gravity-ui/trash-bin";
import CloseIcon from "~icons/gravity-ui/xmark";
import { userMessage } from "@/api/errors";
import type { FileEntry, FileRestoreStatus } from "@/api/types";
import { ConfirmDialog } from "@/components/dialogs/confirm-dialog";
import {
  EmptyState,
  LoadError,
  Page,
  PageContent,
  PageHeader,
  StaleHint,
  useLoadRetry,
} from "@/components/page";
import { useAppLocale } from "@/lib/locale";
import { useDateTimeFormatter } from "@/lib/format";
import { FileTypeIcon } from "@/features/files/file-type-icon";
import { useFileActions } from "@/features/files/mutations";
import { useInfiniteFilePages } from "@/features/files/queries";

export const Route = createFileRoute("/trash")({
  component: TrashPage,
});

const MAX_BULK_FILES = 500;

type Kept = { file: FileEntry; status: FileRestoreStatus | "older_copy" };

const REFUSALS: { status: Kept["status"]; reason: string }[] = [
  { status: "older_copy", reason: "trash.reasonOlder" },
  { status: "name_conflict", reason: "trash.reasonName" },
  { status: "parent_unavailable", reason: "trash.reasonFolder" },
  { status: "not_found", reason: "trash.reasonGone" },
];

function TrashPage() {
  const query = useInfiniteFilePages(
    {
      path: "/",
      sort: "updatedAt",
      order: "desc",
      view: "list",
    },
    "trashed",
  );
  const load = useLoadRetry(query);
  const files = query.data?.pages.flatMap((page) => page.items) ?? [];
  const actions = useFileActions();
  const [selectedIds, setSelectedIds] = useState<ReadonlySet<string>>(new Set());
  const [selectingAll, setSelectingAll] = useState(false);
  const [refused, setRefused] = useState<Kept[]>([]);
  const selectAllRef = useRef<HTMLButtonElement>(null);
  const refreshRef = useRef<HTMLButtonElement>(null);
  const selected = files.filter((file) => selectedIds.has(file.id));
  const [purging, setPurging] = useState<FileEntry>();
  const [cleaningTrash, setCleaningTrash] = useState(false);
  const { t } = useAppLocale();
  const formatDateTime = useDateTimeFormatter();

  const restore = async (file: FileEntry) => {
    try {
      const { olderCopies = [] } = await actions.restore(file.id);
      setRefused(olderCopies.map((copy) => ({ file: copy, status: "older_copy" })));
      toast.success(t("trash.restored", { name: file.name }));
    } catch (error) {
      toast.error(t("trash.restoreFailed"), { description: userMessage(error) });
    }
  };

  /** Loads the rest of the trash first: "all" means more than the rows that were scrolled to. */
  const selectAll = async () => {
    setSelectingAll(true);
    let result: Pick<typeof query, "data" | "hasNextPage" | "isError"> = query;
    while (result.hasNextPage && !result.isError) result = await query.fetchNextPage();
    setSelectingAll(false);
    if (result.isError) return;
    setSelectedIds(
      new Set(result.data?.pages.flatMap((page) => page.items.map((file) => file.id))),
    );
  };

  const select = (selection: Selection) => {
    if (selection === "all") void selectAll();
    else setSelectedIds(new Set(Array.from(selection, String)));
  };

  const restoreSelected = async () => {
    const byId = new Map(selected.map((file) => [file.id, file]));
    const ids = [...byId.keys()];
    const failed: Kept[] = [];
    let restored = 0;
    try {
      for (let start = 0; start < ids.length; start += MAX_BULK_FILES) {
        for (const result of await actions.bulkRestore(ids.slice(start, start + MAX_BULK_FILES))) {
          const file = byId.get(result.fileId);
          if (result.status === "restored") restored++;
          else if (file) failed.push({ file, status: result.status });
          for (const copy of result.olderCopies ?? [])
            failed.push({ file: copy, status: "older_copy" });
        }
      }
      setSelectedIds(new Set());
    } catch (error) {
      toast.error(t("trash.restoreFailed"), { description: userMessage(error) });
    }
    if (restored > 0) toast.success(t("trash.restoredCount", { count: restored }));
    setRefused(failed);
    // The button that was pressed is gone.
    (selectAllRef.current ?? refreshRef.current)?.focus();
  };

  const purge = async (file: FileEntry) => {
    try {
      await actions.purge(file.id);
      toast.success(t("trash.purged", { name: file.name }));
    } catch (error) {
      toast.error(t("trash.purgeFailed"), { description: userMessage(error) });
    }
  };

  const cleanTrash = async () => {
    try {
      await actions.cleanTrash();
      toast.success(t("trash.cleaned"));
    } catch (error) {
      toast.error(t("trash.cleanFailed"), { description: userMessage(error) });
    }
  };

  return (
    <Page className="h-full min-h-0">
      <PageHeader
        title={t("trash.title")}
        description={t("trash.description")}
        actions={
          <div className="flex items-center gap-2">
            <Button
              size="sm"
              variant="danger"
              isDisabled={files.length === 0 || actions.pending}
              onPress={() => setCleaningTrash(true)}
            >
              <TrashIcon className="size-4" /> {t("trash.clean")}
            </Button>
            <Button
              ref={refreshRef}
              size="sm"
              variant="tertiary"
              isDisabled={actions.pending}
              onPress={() => void query.refetch()}
            >
              <RefreshIcon className="size-4" /> {t("trash.refresh")}
            </Button>
          </div>
        }
      />
      <PageContent className="flex min-h-0 flex-1 flex-col gap-3">
        {refused.length > 0 ? (
          <Card role="alert" className="shrink-0 gap-2 border border-warning/40 p-4 text-sm">
            <div className="flex items-start justify-between gap-2">
              <p className="font-medium">{t("trash.notRestored", { count: refused.length })}</p>
              <Button
                isIconOnly
                size="sm"
                variant="ghost"
                aria-label={t("share.close")}
                onPress={() => setRefused([])}
              >
                <CloseIcon className="size-4" />
              </Button>
            </div>
            <div className="max-h-40 space-y-2 overflow-y-auto">
              {REFUSALS.map(({ status, reason }) => {
                const names = refused.filter((entry) => entry.status === status);
                return names.length > 0 ? (
                  <div key={status}>
                    <p className="text-xs text-muted">{t(reason)}</p>
                    <ul className="mt-1 break-words">
                      {names.map(({ file }) => (
                        <li key={file.id}>{file.name}</li>
                      ))}
                    </ul>
                  </div>
                ) : null;
              })}
            </div>
          </Card>
        ) : null}
        {load.failed ? (
          <LoadError
            title={t("errors.listFailed")}
            error={load.error}
            isRetrying={load.isRetrying}
            onRetry={() => load.retry()}
          />
        ) : query.isPending ? (
          <div className="flex min-h-[40vh] items-center justify-center">
            <Spinner size="lg" />
          </div>
        ) : files.length === 0 && !query.hasNextPage && !load.stale ? (
          <EmptyState title={t("trash.empty")} description={t("trash.emptyHint")} />
        ) : (
          <Card className="min-h-0 flex-1 gap-0 overflow-hidden border border-border bg-surface/80 p-0 shadow-sm">
            {load.stale ? (
              <StaleHint
                message={query.isFetchNextPageError ? t("search.moreFailed") : undefined}
                isRetrying={load.isRetrying}
                onRetry={() =>
                  load.retry(query.isFetchNextPageError ? query.fetchNextPage : undefined)
                }
              />
            ) : null}
            <div className="flex min-h-12 shrink-0 flex-wrap items-center gap-2 border-b border-border px-4 py-2">
              <Button
                ref={selectAllRef}
                size="sm"
                variant="tertiary"
                isPending={selectingAll}
                onPress={() => void selectAll()}
              >
                {t("trash.selectAll")}
              </Button>
              {selected.length > 0 ? (
                <>
                  <Button size="sm" variant="ghost" onPress={() => setSelectedIds(new Set())}>
                    {t("selection.clear")}
                  </Button>
                  <Button
                    size="sm"
                    className="sm:ms-auto"
                    isDisabled={actions.pending}
                    isPending={actions.pending}
                    onPress={() => void restoreSelected()}
                  >
                    <RestoreIcon className="size-4" />
                    {t("trash.restoreSelected", { count: selected.length })}
                  </Button>
                </>
              ) : null}
            </div>
            <Virtualizer layout={ListLayout}>
              <GridList
                aria-label={t("trash.items")}
                selectionMode="multiple"
                selectionBehavior="toggle"
                selectedKeys={selectedIds}
                onSelectionChange={select}
                className="min-h-0 flex-1 overflow-x-hidden overflow-y-auto outline-none"
              >
                <Collection items={files} dependencies={[actions.pending, t]}>
                  {(file) => (
                    <GridListItem
                      id={file.id}
                      textValue={file.name}
                      className={({ isSelected, isFocusVisible }) =>
                        [
                          "grid min-h-16 cursor-default gap-3 border-b border-border px-4 py-3 outline-none sm:grid-cols-[minmax(0,1fr)_8rem_auto] sm:items-center",
                          isSelected && "bg-accent/10",
                          isFocusVisible && "ring-2 ring-inset ring-accent/30",
                        ]
                          .filter(Boolean)
                          .join(" ")
                      }
                    >
                      <div className="flex min-w-0 items-center gap-3">
                        <Checkbox
                          slot="selection"
                          aria-label={t("browser.selectName", { name: file.name })}
                        >
                          <Checkbox.Content>
                            <Checkbox.Control>
                              <Checkbox.Indicator />
                            </Checkbox.Control>
                          </Checkbox.Content>
                        </Checkbox>
                        <div className="flex size-9 shrink-0 items-center justify-center rounded-lg bg-default/20 text-muted">
                          {file.kind === "folder" ? (
                            <FolderIcon className="size-4" />
                          ) : (
                            <FileTypeIcon file={file} className="size-4" />
                          )}
                        </div>
                        <div className="min-w-0">
                          <p className="truncate text-sm font-medium">{file.name}</p>
                          <p className="mt-0.5 text-xs text-muted">
                            {t("trash.deletedOn", {
                              date: formatDateTime.format(new Date(file.updatedAt)),
                            })}
                          </p>
                        </div>
                      </div>
                      <Chip size="sm" variant="tertiary" className="w-fit capitalize">
                        {t(file.kind === "folder" ? "trash.kindFolder" : "trash.kindFile")}
                      </Chip>
                      <div className="flex justify-end gap-2">
                        <Button
                          size="sm"
                          variant="secondary"
                          isDisabled={actions.pending}
                          onPress={() => void restore(file)}
                        >
                          <RestoreIcon className="size-4" /> {t("trash.restore")}
                        </Button>
                        <Button
                          size="sm"
                          variant="danger"
                          isDisabled={actions.pending}
                          onPress={() => setPurging(file)}
                        >
                          <TrashIcon className="size-4" /> {t("trash.deleteForever")}
                        </Button>
                      </div>
                    </GridListItem>
                  )}
                </Collection>
                {query.hasNextPage && !query.isFetchNextPageError ? (
                  <GridListLoadMoreItem
                    onLoadMore={() => {
                      if (!query.isFetching) void query.fetchNextPage();
                    }}
                    isLoading={query.isFetchingNextPage}
                    className="flex min-h-14 items-center justify-center p-4"
                  >
                    <Spinner size="sm" />
                  </GridListLoadMoreItem>
                ) : null}
              </GridList>
            </Virtualizer>
          </Card>
        )}
      </PageContent>

      <ConfirmDialog
        open={Boolean(purging)}
        onOpenChange={(open) => {
          if (!open) setPurging(undefined);
        }}
        title={t("trash.purgeTitle")}
        message={t("trash.purgeMessage")}
        confirmLabel={t("trash.deleteForever")}
        isPending={actions.pending}
        onConfirm={() => {
          if (!purging) return;
          void purge(purging).finally(() => setPurging(undefined));
        }}
      />

      <ConfirmDialog
        open={cleaningTrash}
        onOpenChange={setCleaningTrash}
        title={t("trash.cleanTitle")}
        message={t("trash.cleanMessage")}
        confirmLabel={t("trash.clean")}
        isPending={actions.pending}
        onConfirm={() => {
          void cleanTrash().finally(() => setCleaningTrash(false));
        }}
      />
    </Page>
  );
}
