import type { InboxState } from "@app/store/types";

/** One parked remote conflict row. */
export type ConflictRowView = {
  /** Path relative to the sync root. */
  path: string;

  /** What keep-both means for this row. */
  description: string;
};

/** One terminally-errored upload row. */
export type ErroredRowView = {
  /** Path relative to the sync root. */
  path: string;

  /** Error text, with a fallback when the engine reported none. */
  message: string;
};

/** Everything the Conflicts page renders from the inbox. */
export type ConflictsView = {
  /** Parked remote conflicts. */
  conflicts: readonly ConflictRowView[];

  /** Terminally-errored uploads. */
  errored: readonly ErroredRowView[];

  /** Whether both sections are empty. */
  empty: boolean;
};

const CONFLICT_DESCRIPTION =
  "Kept both versions — the local copy will be renamed with a conflict suffix and uploaded separately.";

const FALLBACK_ERROR = "Upload failed without a reported reason.";

/** Derives the Conflicts page from the pure inbox. */
export const conflictsView = (inbox: InboxState): ConflictsView => ({
  conflicts: inbox.conflicts.map((path) => ({
    path,
    description: CONFLICT_DESCRIPTION,
  })),
  errored: inbox.errored.map((item) => ({
    path: item.path,
    message: item.error === "" ? FALLBACK_ERROR : item.error,
  })),
  empty: inbox.conflicts.length === 0 && inbox.errored.length === 0,
});
