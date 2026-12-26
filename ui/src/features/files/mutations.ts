import { type InfiniteData, type Query, useQueryClient } from "@tanstack/react-query";
import { $api } from "@/api/client";
import { ApiError, normalizeApiError, userMessage } from "@/api/errors";
import type { FileEntry, MoveConflictPolicy, NameConflictPolicy } from "@/api/types";
import { newIdempotencyKey } from "@/features/shared/idempotency";
import { useAppLocale } from "@/lib/locale";

/**
 * The keys of copies whose result is unknown. A direct retry repeats them, so that a copy the
 * server already made is not made twice. A new clipboard or dialog starts with none.
 */
export type CopyRetry = { parentId?: string; keys: Map<string, string> };

type FilePages = InfiniteData<{ items: FileEntry[]; nextCursor?: string }>;

function isTrashList({ queryKey }: Query) {
  const search = queryKey[3];
  return (
    queryKey[2] === "infinite" &&
    typeof search === "object" &&
    search !== null &&
    "status" in search &&
    search.status === "trashed"
  );
}

type CopyFailure = { file: FileEntry; error: ApiError };

export function copyFailureMessage(failed: CopyFailure[], count: number) {
  const messages = [...new Set(failed.map(({ error }) => userMessage(error)))].join(" ");
  if (count === 1) return messages;
  const names = failed.slice(0, 3).map(({ file }) => file.name);
  return `${names.join(", ")}${failed.length > 3 ? ", …" : ""}: ${messages}`;
}

export function useFileActions() {
  const queryClient = useQueryClient();
  const { t } = useAppLocale();
  // The server may have made the change before its answer was lost.
  const refresh = { onError: () => invalidateFiles() };
  // 409 refuses an entry of the trash as it is: nothing was changed.
  const refreshTrash = {
    onError: (error: unknown) =>
      normalizeApiError(error).status === 409 ? undefined : invalidateFiles(),
  };
  const createFolderMutation = $api.useMutation("post", "/v1/folders", refresh);
  const renameMutation = $api.useMutation("patch", "/v1/files/{fileId}", refresh);
  const moveMutation = $api.useMutation("post", "/v1/files/{fileId}/move", refresh);
  const copyMutation = $api.useMutation("post", "/v1/files/{fileId}/copy");
  const trashMutation = $api.useMutation("delete", "/v1/files/{fileId}", refresh);
  const restoreMutation = $api.useMutation("post", "/v1/files/{fileId}/restore", refreshTrash);
  const bulkRestoreMutation = $api.useMutation("post", "/v1/files/bulk/restore", refresh);
  const purgeMutation = $api.useMutation("delete", "/v1/files/{fileId}/purge", refreshTrash);

  const cleanTrashMutation = $api.useMutation("delete", "/v1/files/trash", refresh);
  const bulkMoveMutation = $api.useMutation("post", "/v1/files/bulk/move", refresh);
  const bulkTrashMutation = $api.useMutation("post", "/v1/files/bulk/trash", refresh);
  const bookmarkMutation = $api.useMutation("post", "/v1/files/bookmarks", refresh);
  const removeBookmarksMutation = $api.useMutation("delete", "/v1/files/bookmarks", refresh);

  async function invalidateFiles(predicate?: (query: Query) => boolean) {
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: ["get", "/v1/files"], predicate }),
      queryClient.invalidateQueries({ queryKey: ["get", "/v1/files/{fileId}"] }),
      queryClient.invalidateQueries({ queryKey: ["get", "/v1/files/statistics/drive"] }),
      queryClient.invalidateQueries({ queryKey: ["get", "/v1/storage/broken-files"] }),
    ]);
  }

  /**
   * Takes entries out of the loaded trash instead of loading it again: all pages of a large trash
   * are 50 requests and more.
   */
  async function removeFromTrash(gone: ReadonlySet<string>, olderCopies: FileEntry[] = []) {
    const trash = { queryKey: ["get", "/v1/files"], predicate: isTrashList };
    await queryClient.cancelQueries(trash); // a page on its way would bring the old rows back
    queryClient.setQueriesData<FilePages>(
      trash,
      (data) =>
        data && {
          ...data,
          pages: data.pages.map((page, index) => ({
            ...page,
            items: [
              ...(index === 0 ? olderCopies : []),
              ...page.items.filter((file) => !gone.has(file.id)),
            ],
          })),
        },
    );
    await invalidateFiles((query) => !isTrashList(query));
  }

  function nameTaken(cause: unknown): never {
    const error = normalizeApiError(cause);
    if (error.status !== 409) throw error;
    throw new ApiError({
      status: error.status,
      code: error.code,
      message: t("manager.conflictTitle"),
      requestId: error.requestId,
    });
  }

  async function createFolder(name: string, parentId?: string) {
    const result = await createFolderMutation
      .mutateAsync({
        params: { header: { "Idempotency-Key": newIdempotencyKey() } },
        body: { parentId, name, conflictPolicy: "fail" },
      })
      .catch(nameTaken);
    await invalidateFiles();
    return result;
  }

  async function rename(file: FileEntry, name: string) {
    const result = await renameMutation
      .mutateAsync({
        params: {
          path: { fileId: file.id },
          header: { "If-Match": `"${file.generation}"` },
        },
        body: { name },
      })
      .catch(nameTaken);
    await invalidateFiles();
    return result;
  }

  async function move(
    file: FileEntry,
    parentId?: string,
    conflictPolicy: MoveConflictPolicy = "fail",
  ) {
    const result = await moveMutation.mutateAsync({
      params: {
        path: { fileId: file.id },
        header: {
          "Idempotency-Key": newIdempotencyKey(),
          "If-Match": `"${file.generation}"`,
        },
      },
      body: { parentId, conflictPolicy },
    });
    await invalidateFiles();
    return result;
  }

  async function sendCopy(variables: Parameters<typeof copyMutation.mutateAsync>[0]) {
    try {
      return await copyMutation.mutateAsync(variables);
    } catch (error) {
      if (!(error instanceof ApiError) || error.code !== "copy_too_large") throw error;
      throw new ApiError({
        status: error.status,
        code: error.code,
        message: t("files.copyTooLarge"),
        requestId: error.requestId,
      });
    }
  }

  async function copy(
    file: FileEntry,
    parentId?: string,
    name?: string,
    conflictPolicy: NameConflictPolicy = "fail",
  ) {
    const result = await sendCopy({
      params: {
        path: { fileId: file.id },
        header: { "Idempotency-Key": newIdempotencyKey() },
      },
      body: { parentId, name, conflictPolicy },
    });
    await invalidateFiles();
    return result;
  }

  /** Copies each file on its own and returns the files that failed. */
  async function copyMany(
    files: FileEntry[],
    parentId: string | undefined,
    conflictPolicy: NameConflictPolicy,
    retry: CopyRetry,
  ): Promise<CopyFailure[]> {
    if (retry.parentId !== parentId) retry.keys.clear();
    retry.parentId = parentId;
    const send = async (file: FileEntry) => {
      const key = retry.keys.get(file.id) ?? newIdempotencyKey();
      try {
        await sendCopy({
          params: { path: { fileId: file.id }, header: { "Idempotency-Key": key } },
          body: { parentId, conflictPolicy },
        });
        retry.keys.delete(file.id);
      } catch (cause) {
        const error = normalizeApiError(cause);
        // A stored result or a copy that is gone: this key cannot succeed any more. Only a plain
        // conflict may mean that the first copy still runs.
        if (
          error.code === "copy_failed" ||
          ([404, 409, 422].includes(error.status) && error.code !== "conflict")
        )
          retry.keys.delete(file.id);
        else if (error.status === 0 || error.retryable) retry.keys.set(file.id, key);
        else if (error.code === "conflict" && retry.keys.has(file.id))
          throw new ApiError({
            status: error.status,
            code: error.code,
            message: t("files.copyUnfinished"),
            requestId: error.requestId,
          });
        throw error;
      }
    };
    const results = await Promise.allSettled(files.map(send));
    await invalidateFiles();
    return results.flatMap((result, index) =>
      result.status === "rejected" ? [{ file: files[index], error: result.reason }] : [],
    );
  }

  async function trash(fileId: string) {
    const result = await trashMutation.mutateAsync({ params: { path: { fileId } } });
    await invalidateFiles();
    return result;
  }

  async function restore(fileId: string) {
    const result = await restoreMutation.mutateAsync({
      params: {
        path: { fileId },
        header: { "Idempotency-Key": newIdempotencyKey() },
      },
    });
    await removeFromTrash(new Set([fileId]), result.olderCopies);
    return result;
  }

  /** Restores the entries on the server one by one and returns a result for each. */
  async function bulkRestore(fileIds: string[]) {
    const { results } = await bulkRestoreMutation.mutateAsync({
      params: { header: { "Idempotency-Key": newIdempotencyKey() } },
      body: { fileIds },
    });
    await removeFromTrash(
      new Set(
        results
          .filter(({ status }) => status === "restored" || status === "not_found")
          .map(({ fileId }) => fileId),
      ),
      results.flatMap(({ olderCopies = [] }) => olderCopies),
    );
    return results;
  }

  async function purge(fileId: string) {
    const result = await purgeMutation.mutateAsync({ params: { path: { fileId } } });
    // The server finds the next page by the last entry, so that one must not be gone.
    const isLast = queryClient
      .getQueriesData<FilePages>({ queryKey: ["get", "/v1/files"], predicate: isTrashList })
      .some(([, data]) => data?.pages.at(-1)?.items.at(-1)?.id === fileId);
    await (isLast ? invalidateFiles() : removeFromTrash(new Set([fileId])));
    return result;
  }

  async function cleanTrash() {
    const result = await cleanTrashMutation.mutateAsync({});
    await invalidateFiles();
    return result;
  }

  async function bulkMove(
    fileIds: string[],
    parentId?: string,
    conflictPolicy: MoveConflictPolicy = "fail",
  ) {
    const result = await bulkMoveMutation.mutateAsync({
      params: { header: { "Idempotency-Key": newIdempotencyKey() } },
      body: { fileIds, parentId, conflictPolicy },
    });
    await invalidateFiles();
    return result;
  }

  async function bulkTrash(fileIds: string[]) {
    const result = await bulkTrashMutation.mutateAsync({
      params: { header: { "Idempotency-Key": newIdempotencyKey() } },
      body: { fileIds },
    });
    await invalidateFiles();
    return result;
  }

  async function bookmarkFiles(fileIds: string[]) {
    const result = await bookmarkMutation.mutateAsync({ body: { fileIds } });
    await invalidateFiles();
    return result;
  }

  async function removeBookmarks(fileIds: string[]) {
    const result = await removeBookmarksMutation.mutateAsync({ body: { fileIds } });
    await invalidateFiles();
    return result;
  }

  const mutations = [
    createFolderMutation,
    renameMutation,
    moveMutation,
    copyMutation,
    trashMutation,
    restoreMutation,
    bulkRestoreMutation,
    purgeMutation,

    cleanTrashMutation,
    bulkMoveMutation,
    bulkTrashMutation,
    bookmarkMutation,
    removeBookmarksMutation,
  ];

  return {
    createFolder,
    rename,
    move,
    copy,

    copyMany,
    trash,
    restore,
    bulkRestore,
    purge,

    cleanTrash,
    bulkMove,
    bulkTrash,
    bookmarkFiles,
    removeBookmarks,
    pending: mutations.some((mutation) => mutation.isPending),
    error: mutations.find((mutation) => mutation.isError)?.error,
  };
}

export type ReturnTypeUseFileActions = ReturnType<typeof useFileActions>;
