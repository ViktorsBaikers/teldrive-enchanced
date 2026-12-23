import { create } from "zustand";
import type { FileEntry } from "@/api/types";
import type { CopyRetry } from "./mutations";

export type FileClipboardMode = "copy" | "cut";
export type FileClipboardPane = "primary" | "secondary";

type FileClipboardState = {
  mode?: FileClipboardMode;
  items: FileEntry[];
  sourceParentId?: string;
  sourcePath?: string;
  sourcePane?: FileClipboardPane;
  copyRetry: CopyRetry;
  set: (
    mode: FileClipboardMode,
    items: FileEntry[],
    sourceParentId?: string,
    sourcePath?: string,
    sourcePane?: FileClipboardPane,
  ) => void;
  keep: (items: FileEntry[]) => void;
  clear: () => void;
};

export const useFileClipboardStore = create<FileClipboardState>((set) => ({
  items: [],
  copyRetry: { keys: new Map() },
  set: (mode, items, sourceParentId, sourcePath, sourcePane) =>
    set({
      mode,
      items: [...items],
      sourceParentId,
      sourcePath,
      sourcePane,
      copyRetry: { keys: new Map() },
    }),
  keep: (items) => set({ items }),
  clear: () =>
    set({
      mode: undefined,
      items: [],
      sourceParentId: undefined,
      sourcePath: undefined,
      sourcePane: undefined,
      copyRetry: { keys: new Map() },
    }),
}));
