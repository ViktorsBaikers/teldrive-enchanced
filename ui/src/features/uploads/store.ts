import { hashKey } from "@tanstack/react-query";
import { create } from "zustand";
import { apiFetch } from "@/api/client";
import { invalidResponse, normalizeApiError, userMessage } from "@/api/errors";
import type { components } from "@/api/schema";
import type { FileEntry, UploadSession, UserPreferences } from "@/api/types";
import { newClientId } from "@/features/shared/client-id";
import { newIdempotencyKey } from "@/features/shared/idempotency";
import { getQueryClient } from "@/lib/queryClient";
import { preferencesQueryKey, preferencesQueryOptions } from "@/lib/preferences";

export type UploadTaskStatus =
  | "queued"
  | "running"
  | "paused"
  | "failed"
  | "completed"
  | "cancelled";
export type UploadTask = {
  id: string;
  batchId: string;
  batchName: string;
  name: string;
  size: number;
  mimeType: string;
  modTime: number;
  parentId?: string;
  path: string;
  relativePath: string;
  status: UploadTaskStatus;
  progress: number;
  uploadedBytes: number;
  uploadId?: string;
  createKey: string;
  createPayload?: string;
  partSize?: number;
  fileId?: string;
  error?: string;
  createdAt: number;
};

// UploadItem is a file to upload, together with the path it should take inside
// the target directory. A folder picker sets webkitRelativePath on every file,
// but a dropped folder carries no such path, so a caller that walks a drop
// passes the path explicitly.
export type UploadItem = { file: File; relativePath: string };

// UploadSource is either a plain File, whose path comes from webkitRelativePath,
// or an UploadItem that names the path itself.
export type UploadSource = File | UploadItem;

type UploadState = {
  tasks: UploadTask[];
  enqueue: (sources: UploadSource[], parentId?: string, path?: string) => void;
  retry: (taskId: string) => void;
  pause: (taskId: string) => void;
  cancel: (taskId: string) => Promise<void>;
  remove: (taskId: string) => void;
  clearCompleted: () => void;
  patchTask: (taskId: string, patch: Partial<UploadTask>) => void;
};

const legacyStorageKey = "teldrive.uploads.v3";
const files = new Map<string, File>();
const controllers = new Map<string, AbortController>();
const folderResolutions = new Map<string, Promise<string>>();
let active = 0;

function discardLegacyPersistedTasks() {
  try {
    localStorage.removeItem(legacyStorageKey);
  } catch {
    // Storage can be unavailable in hardened browser contexts. The in-memory queue remains ephemeral.
  }
}
discardLegacyPersistedTasks();

function normalizeUploadSource(source: UploadSource): UploadItem {
  if ("file" in source) return source;
  return { file: source, relativePath: source.webkitRelativePath || source.name };
}

export const useUploadStore = create<UploadState>((set, get) => ({
  tasks: [],
  enqueue(input, parentId, path = "/") {
    const batchId = newClientId();
    const sources = input.map(normalizeUploadSource);
    const relativePaths = sources.map((source) => source.relativePath);
    const rootNames = new Set(relativePaths.map((relativePath) => relativePath.split("/")[0]));
    const isDirectory = relativePaths.some((relativePath) => relativePath.includes("/"));
    const batchName =
      isDirectory && rootNames.size === 1
        ? relativePaths[0].split("/")[0]
        : `${sources.length} ${sources.length === 1 ? "file" : "files"}`;
    const added = sources.map<UploadTask>(({ file, relativePath }) => {
      const id = newClientId();
      files.set(id, file);
      return {
        id,
        batchId,
        batchName,
        name: file.name,
        size: file.size,
        mimeType: file.type || "application/octet-stream",
        modTime: file.lastModified,
        parentId,
        createKey: newIdempotencyKey(),
        path,
        relativePath,
        status: "queued",
        progress: 0,
        uploadedBytes: 0,
        createdAt: Date.now(),
      };
    });
    const tasks = [...get().tasks, ...added];
    set({ tasks });
    queueMicrotask(schedule);
  },
  retry(taskId) {
    if (!files.has(taskId)) {
      get().patchTask(taskId, {
        status: "failed",
        error: "The original file is no longer available. Start the upload again.",
      });
      return;
    }
    get().patchTask(taskId, { status: "queued", error: undefined });
    queueMicrotask(schedule);
  },
  pause(taskId) {
    controllers.get(taskId)?.abort();
    get().patchTask(taskId, { status: "paused", error: undefined });
  },
  async cancel(taskId) {
    controllers.get(taskId)?.abort();
    const task = get().tasks.find((item) => item.id === taskId);
    if (task?.uploadId)
      await apiFetch(`/v1/uploads/${encodeURIComponent(task.uploadId)}`, {
        method: "DELETE",
      }).catch(() => undefined);
    files.delete(taskId);
    get().patchTask(taskId, { status: "cancelled", error: undefined });
  },
  remove(taskId) {
    files.delete(taskId);
    const tasks = get().tasks.filter((item) => item.id !== taskId);
    set({ tasks });
  },
  clearCompleted() {
    const tasks = get().tasks.filter(
      (item) => item.status !== "completed" && item.status !== "cancelled",
    );
    set({ tasks });
  },
  patchTask(taskId, patch) {
    const tasks = get().tasks.map((item) => (item.id === taskId ? { ...item, ...patch } : item));
    set({ tasks });
  },
}));

async function jsonRequest<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await apiFetch(path, init);
  return response.json() as Promise<T>;
}

type UploadCompleteRequest = components["schemas"]["UploadCompleteRequest"];

async function getOrCreateSession(task: UploadTask, signal: AbortSignal): Promise<UploadSession> {
  if (task.uploadId) {
    const existing = await jsonRequest<UploadSession>(
      `/v1/uploads/${encodeURIComponent(task.uploadId)}`,
      { signal },
    );
    if (!validUploadSession(existing))
      throw invalidResponse("The upload session response is malformed.");
    return existing;
  }
  let payload = task.createPayload;
  if (payload === undefined) {
    const { uploads } = await getQueryClient().ensureQueryData(preferencesQueryOptions());
    const parentId = await resolveTaskParent(task, signal);
    payload = JSON.stringify({
      parentId,
      name: task.name,
      size: task.size,
      mimeType: task.mimeType,
      modTime: new Date(task.modTime).toISOString(),
      encryption: uploads.encryption,
      conflictPolicy: uploads.conflictPolicy,
      preferredPartSize: uploads.preferredPartSize,
    });
    // Persist before sending: a lost response must replay this exact admission.
    useUploadStore.getState().patchTask(task.id, { createPayload: payload });
  }
  const created = await jsonRequest<UploadSession>("/v1/uploads", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Idempotency-Key": task.createKey,
    },
    body: payload,
    signal,
  });
  if (!validUploadSession(created))
    throw invalidResponse("The upload session response is malformed.");
  return created;
}

type UploadPartPage = { items: components["schemas"]["UploadPart"][]; nextCursor?: string };

// Parts stored while the server has uploads.hashing-enabled=false have no checksum. The
// server refuses them a second time because it cannot compare the bytes, so a resume skips them.
async function storedPartsWithoutChecksum(uploadId: string, signal: AbortSignal) {
  const parts = new Set<number>();
  let cursor: string | undefined;
  do {
    const query = cursor ? `?${new URLSearchParams({ cursor })}` : "";
    const page = await jsonRequest<UploadPartPage>(
      `/v1/uploads/${encodeURIComponent(uploadId)}/parts${query}`,
      { signal },
    );
    for (const part of page.items)
      if (part.state === "stored" && !part.checksum) parts.add(part.partNo);
    cursor = page.nextCursor;
  } while (cursor);
  return parts;
}

function escapeRegex(value: string) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

async function findExistingFolder(name: string, parentId: string | undefined, signal: AbortSignal) {
  const query = new URLSearchParams({
    kind: "folder",
    search: `^${escapeRegex(name)}$`,
    searchType: "regex",
    sort: "name",
    order: "asc",
    limit: "2",
  });
  if (parentId) query.set("parentId", parentId);
  const result = await jsonRequest<{ items: FileEntry[] }>(`/v1/files?${query}`, { signal });
  return result.items.find((item) => item.kind === "folder");
}

async function createOrMergeFolder(
  name: string,
  parentId: string | undefined,
  signal: AbortSignal,
) {
  try {
    return await jsonRequest<FileEntry>("/v1/folders", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Idempotency-Key": newIdempotencyKey(),
      },
      body: JSON.stringify({ parentId, name, conflictPolicy: "fail" }),
      signal,
    });
  } catch (error) {
    if (normalizeApiError(error).status !== 409) throw error;
    const existing = await findExistingFolder(name, parentId, signal);
    if (!existing) throw new Error(`"${name}" already exists and is not a folder.`);
    return existing;
  }
}

async function resolveTaskParent(task: UploadTask, signal: AbortSignal) {
  const segments = task.relativePath.split("/").filter(Boolean).slice(0, -1);
  if (segments.length === 0) return task.parentId;

  let parentId = task.parentId;
  let relativeFolderPath = "";
  for (const segment of segments) {
    relativeFolderPath = relativeFolderPath ? `${relativeFolderPath}/${segment}` : segment;
    const key = `${task.batchId}:${relativeFolderPath}`;
    let resolution = folderResolutions.get(key);
    if (!resolution) {
      const currentParentId = parentId;
      resolution = createOrMergeFolder(segment, currentParentId, signal).then(
        (folder) => folder.id,
      );
      folderResolutions.set(key, resolution);
    }
    try {
      parentId = await resolution;
    } catch (error) {
      folderResolutions.delete(key);
      throw error;
    }
  }
  return parentId;
}

// Resolves to whether the server stored a checksum of the part.
function uploadPart(
  uploadId: string,
  partNo: number,
  body: Blob,
  signal: AbortSignal,
  onProgress: (uploadedBytes: number) => void,
) {
  return new Promise<boolean>((resolve, reject) => {
    const request = new XMLHttpRequest();
    const abort = () => request.abort();
    request.open("PUT", `/api/v1/uploads/${encodeURIComponent(uploadId)}/parts/${partNo}`);
    request.setRequestHeader("Content-Type", "application/octet-stream");
    request.upload.addEventListener("progress", (event) => {
      if (event.lengthComputable) onProgress(Math.min(event.loaded, body.size));
    });
    request.addEventListener("load", () => {
      signal.removeEventListener("abort", abort);
      let responseBody: unknown;
      try {
        responseBody = JSON.parse(request.responseText);
      } catch {
        responseBody = undefined;
      }
      if (request.status >= 200 && request.status < 300) {
        onProgress(body.size);
        resolve(
          Boolean((responseBody as components["schemas"]["UploadPart"] | undefined)?.checksum),
        );
        return;
      }
      reject(
        normalizeApiError(
          responseBody,
          new Response(request.responseText, { status: request.status || 500 }),
        ),
      );
    });
    request.addEventListener("error", () => {
      signal.removeEventListener("abort", abort);
      reject(new Error("The upload part could not be transferred."));
    });
    request.addEventListener("abort", () => {
      signal.removeEventListener("abort", abort);
      reject(new DOMException("Upload paused", "AbortError"));
    });
    signal.addEventListener("abort", abort, { once: true });
    if (signal.aborted) {
      abort();
      return;
    }
    request.send(body);
  });
}

function validUploadSession(value: UploadSession) {
  return Boolean(
    value &&
      typeof value.id === "string" &&
      value.id.length > 0 &&
      value.requiresCompletionManifest === true &&
      Number.isSafeInteger(value.partSize) &&
      value.partSize > 0 &&
      value.partSize % (16 * 1024 * 1024) === 0 &&
      (value.state === "open" || value.state === "completed"),
  );
}

async function runTask(taskId: string) {
  const store = useUploadStore.getState();
  const task = store.tasks.find((item) => item.id === taskId);
  const file = files.get(taskId);
  if (!task || !file) {
    if (task) {
      store.patchTask(taskId, {
        status: "failed",
        error: "The original file is no longer available. Start the upload again.",
      });
    }
    return;
  }
  const controller = new AbortController();
  controllers.set(taskId, controller);
  store.patchTask(taskId, { status: "running", error: undefined });
  try {
    if (!Number.isSafeInteger(file.size) || file.size < 0)
      throw invalidResponse("The upload session response is malformed.");
    const session = await getOrCreateSession(task, controller.signal);
    if (Math.ceil(file.size / session.partSize) > 2147483647)
      throw invalidResponse("The upload session response is malformed.");
    store.patchTask(taskId, { uploadId: session.id, partSize: session.partSize });
    const skipped = task.uploadId
      ? await storedPartsWithoutChecksum(session.id, controller.signal)
      : new Set<number>();
    let hashed: boolean | undefined;
    let uploaded = 0;
    store.patchTask(taskId, {
      uploadedBytes: uploaded,
      progress: task.size ? Math.round((uploaded / task.size) * 100) : 100,
    });
    const totalParts = file.size === 0 ? 0 : Math.ceil(file.size / session.partSize);
    for (let partNo = 1; partNo <= totalParts; partNo++) {
      if (controller.signal.aborted) throw new DOMException("Upload paused", "AbortError");
      const start = (partNo - 1) * session.partSize;
      const end = Math.min(file.size, start + session.partSize);
      const blob = file.slice(start, end);
      const uploadedBeforePart = uploaded;
      let partHashed = false;
      if (!skipped.has(partNo))
        partHashed = await uploadPart(
          session.id,
          partNo,
          blob,
          controller.signal,
          (partUploadedBytes) => {
            const currentUploaded = uploadedBeforePart + partUploadedBytes;
            store.patchTask(taskId, {
              uploadedBytes: currentUploaded,
              progress: task.size ? Math.round((currentUploaded / task.size) * 100) : 100,
            });
          },
        );
      // The server never completes a mix, so do not send the rest of the file first.
      hashed ??= partHashed;
      if (hashed !== partHashed)
        throw invalidResponse(
          "The server's hashing setting changed during this upload. Cancel it and upload the file again.",
        );
      uploaded = uploadedBeforePart + blob.size;
      store.patchTask(taskId, {
        uploadedBytes: uploaded,
        progress: task.size ? Math.round((uploaded / task.size) * 100) : 100,
      });
    }
    const completed = await jsonRequest<FileEntry>(
      `/v1/uploads/${encodeURIComponent(session.id)}/complete`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "Idempotency-Key": newIdempotencyKey(),
        },
        body: JSON.stringify({ size: file.size } satisfies UploadCompleteRequest),
        signal: controller.signal,
      },
    );
    files.delete(taskId);
    store.patchTask(taskId, {
      status: "completed",
      progress: 100,
      uploadedBytes: task.size,
      fileId: completed.id,
      error: undefined,
    });
    void refreshUploadedFiles();
  } catch (error) {
    if (controller.signal.aborted) {
      const current = useUploadStore.getState().tasks.find((item) => item.id === taskId);
      if (current?.status === "running") store.patchTask(taskId, { status: "paused" });
    } else store.patchTask(taskId, { status: "failed", error: userMessage(error) });
  } finally {
    controllers.delete(taskId);
    active--;
    queueMicrotask(schedule);
  }
}

let listingsChanged = false;
let refreshingListings = false;

const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Refreshes active listings and marks other directories stale for the next visit: at once, then at
 * most once a second. The next upload does not cut off a refresh, or a long list would not load
 * before the last one; only a refresh without an answer is given up.
 */
async function refreshUploadedFiles() {
  listingsChanged = true;
  if (refreshingListings) return;
  refreshingListings = true;
  const queryClient = getQueryClient();
  while (listingsChanged) {
    // The first answer for a folder is not asked for again, and it can be older than the upload.
    listingsChanged =
      queryClient.isFetching({
        queryKey: ["get", "/v1/files"],
        predicate: (query) => query.state.data === undefined,
      }) > 0;
    // A failed refresh must not turn a completed upload into a failure.
    const refreshed = Promise.allSettled([
      queryClient.invalidateQueries({ queryKey: ["get", "/v1/files"] }),
      queryClient.invalidateQueries({ queryKey: ["get", "/v1/files/{fileId}"] }),
      queryClient.invalidateQueries({ queryKey: ["get", "/v1/files/statistics/drive"] }),
      queryClient.invalidateQueries({ queryKey: ["get", "/v1/storage/broken-files"] }),
    ]);
    await Promise.race([refreshed, wait(30_000)]);
    // Between two refreshes the list has time to load its next page.
    await wait(1000);
  }
  refreshingListings = false;
}

function schedule() {
  const queryClient = getQueryClient();
  const prefs = queryClient.getQueryData<UserPreferences>(preferencesQueryKey);
  if (!prefs) {
    // Concurrency comes only from the server preferences; never guess a default.
    queryClient.ensureQueryData(preferencesQueryOptions()).then(
      () => queueMicrotask(schedule),
      (error: unknown) => failQueued(error),
    );
    return;
  }
  while (active < prefs.uploads.concurrency) {
    const next = useUploadStore
      .getState()
      .tasks.find((task) => task.status === "queued" && files.has(task.id));
    if (!next) break;
    active++;
    void runTask(next.id);
  }
}

function failQueued(error: unknown) {
  const message = userMessage(error);
  const { tasks, patchTask } = useUploadStore.getState();
  for (const task of tasks) {
    if (task.status === "queued") patchTask(task.id, { status: "failed", error: message });
  }
}

// Raising concurrency (any cached preferences change) starts queued uploads.
getQueryClient()
  .getQueryCache()
  .subscribe((event) => {
    if (
      event.type === "updated" &&
      event.query.queryHash === hashKey(preferencesQueryKey) &&
      event.query.state.data !== undefined
    )
      queueMicrotask(schedule);
  });
