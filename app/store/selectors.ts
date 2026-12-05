import type { SyncMode } from "@app/features/engine/protocol";
import {
  formatActivityKind,
  formatBytes,
  formatCacheCap,
  formatClockTime,
  formatCount,
  formatDuration,
  formatMode,
  plural,
  pluralize,
} from "@app/utils/format";
import type { ActivityItem, AppState, EngineStatus } from "./types";

/** A semantic tone shared by badges, status dots, and activity pills. */
export const visualTone = {
  faint: "faint",
  muted: "muted",
  accent: "accent",
  success: "success",
  warning: "warning",
  danger: "danger",
} as const;

/** A semantic tone shared by badges, status dots, and activity pills. */
export type VisualTone = (typeof visualTone)[keyof typeof visualTone];

/** The shared status badge. */
export type Badge = {
  /** User-facing badge text. */
  text: string;

  /** Semantic color role. */
  tone: VisualTone;
};

/** The available activity filters, in display order. */
export const activityFilter = {
  all: "all",
  uploads: "uploads",
  downloads: "downloads",
  deletes: "deletes",
  conflicts: "conflicts",
  problems: "problems",
} as const;

/** The available activity filters, in display order. */
export type ActivityFilter =
  (typeof activityFilter)[keyof typeof activityFilter];

/** Filters in the order the Activity page shows them. */
export const activityFilters = [
  activityFilter.all,
  activityFilter.uploads,
  activityFilter.downloads,
  activityFilter.deletes,
  activityFilter.conflicts,
  activityFilter.problems,
] as const;

/** The tray commands the shell can carry out. */
export const trayCommand = {
  open: "open",
  openPreferences: "openPreferences",
  quit: "quit",
  pauseSyncing: "pauseSyncing",
  openSyncFolder: "openSyncFolder",
} as const;

/** The tray commands the shell can carry out. */
export type TrayCommand = (typeof trayCommand)[keyof typeof trayCommand];

/** One row of the tray menu, independent of the native menu type. */
export type TrayMenuEntry =
  | { type: "separator" }
  | {
      type: "item";
      command: TrayCommand;
      label: string;
      disabled: boolean;
    };

/** What the pause control does. */
export const pauseAction = {
  pause: "pause",
  resume: "resume",
  none: "none",
} as const;

/** What the pause control does. */
export type PauseAction = (typeof pauseAction)[keyof typeof pauseAction];

/** The pause control's label, action, and tone. */
export type PauseView = {
  /** Button or tray label. */
  label: string;

  /** Command the control sends. */
  action: PauseAction;

  /** Semantic color role. */
  tone: VisualTone;
};

/** The attention card's contents. */
export type AttentionView = {
  /** Conflicts plus failed uploads. */
  count: number;

  /** Parked remote conflicts. */
  conflicts: readonly string[];

  /** Terminally-errored uploads. */
  errored: AppState["inbox"]["errored"];

  /** Compact summary line. */
  summary: string;
};

/** The cache card's contents. */
export type CacheView = {
  /** Backing-cache usage in bytes. */
  used: string;

  /** Backing-cache cap in bytes; null means unlimited. */
  cap: string | null;

  /** Formatted usage. */
  usedLabel: string;

  /** Formatted cap. */
  capLabel: string;

  /** Combined `used / cap` text. */
  text: string;

  /** Whether the cap is unlimited. */
  unlimited: boolean;
};

/** The effective mode card's contents. */
export type ModeView = {
  /** Effective mode, or null before the first status. */
  mode: SyncMode | null;

  /** User-facing label. */
  label: string;

  /** Whether a mode is known. */
  known: boolean;

  /** Whether the on-demand placeholder mode is active. */
  placeholders: boolean;
};

const isRunning = (state: AppState) => state.session.phase === "running";

const status = (state: AppState): EngineStatus | null => state.engine.status;

/** The engine's normalized state, empty before the first status. */
export const engineState = (state: AppState): string =>
  status(state)?.state ?? "";

/** Whether the engine needs a fresh sign-in. */
export const signInRequired = (state: AppState): boolean =>
  isRunning(state) && status(state)?.needsSignIn === true;

/** Whether the Node sidecar is unavailable. */
export const sidecarUnavailable = (state: AppState): boolean =>
  isRunning(state) && status(state)?.sidecarUnavailable === true;

/** The account email, or a sign-in placeholder. */
export const accountLabel = (state: AppState): string =>
  state.session.email === "" ? "Not signed in" : state.session.email;

/** The shared status badge for the header, sidebar, and tray. */
export const badge = (state: AppState): Badge => {
  switch (state.session.phase) {
    case "starting":
      return { text: "Starting", tone: visualTone.faint };
    case "needsLogin":
      return { text: "Sign-in required", tone: visualTone.faint };
    case "failed":
      return { text: "Stopped", tone: visualTone.faint };
    case "running": {
      const current = status(state);
      if (current === null) {
        return { text: "Starting", tone: visualTone.faint };
      }
      if (current.needsSignIn) {
        return { text: "Sign-in required", tone: visualTone.warning };
      }
      if (current.sidecarUnavailable) {
        return { text: "Sidecar lost", tone: visualTone.warning };
      }
      switch (current.state) {
        case "running":
          return { text: "Syncing", tone: visualTone.success };
        case "paused":
          return { text: "Paused", tone: visualTone.warning };
        case "guard-paused":
          return { text: "Delete guard", tone: visualTone.danger };
        default:
          return { text: "Syncing", tone: visualTone.faint };
      }
    }
  }
};

/** The Overview headline; never claims up-to-date before a status. */
export const headline = (state: AppState): string => {
  const current = status(state);
  if (!isRunning(state) || current === null) {
    return "Waiting for the sync engine";
  }
  switch (current.state) {
    case "guard-paused":
      return "Syncing paused by the delete guard";
    case "paused":
      return "Sync is paused";
  }
  if (current.dirtyNodes !== "0") {
    const suffix = current.dirtyNodes === "1" ? "" : "s";
    return `Syncing ${formatCount(current.dirtyNodes)} pending item${suffix}`;
  }
  return "Everything is up to date";
};

/** The pause control's label and effect. */
export const pause = (state: AppState): PauseView => {
  const current = status(state);
  if (!isRunning(state) || current === null) {
    return {
      label: "Starting…",
      action: pauseAction.none,
      tone: visualTone.accent,
    };
  }
  switch (current.state) {
    case "running":
      return {
        label: "Pause syncing",
        action: pauseAction.pause,
        tone: visualTone.accent,
      };
    case "paused":
      return {
        label: "Resume syncing",
        action: pauseAction.resume,
        tone: visualTone.success,
      };
    case "guard-paused":
      return {
        label: "Review and resume",
        action: pauseAction.resume,
        tone: visualTone.warning,
      };
    default:
      return {
        label: "Starting…",
        action: pauseAction.none,
        tone: visualTone.accent,
      };
  }
};

/** The header's engine status line. */
export const headerStatus = (state: AppState): Badge => {
  if (!isRunning(state) || status(state) === null) {
    return { text: "Waiting for engine", tone: visualTone.faint };
  }
  switch (status(state)?.state) {
    case "running":
      return { text: "Sync is running", tone: visualTone.success };
    case "paused":
      return { text: "Sync is paused", tone: visualTone.warning };
    case "guard-paused":
      return { text: "Paused by delete guard", tone: visualTone.danger };
    default:
      return { text: "Waiting for engine", tone: visualTone.faint };
  }
};

/** Conflicts plus failed uploads, and their shared summary. */
export const attention = (state: AppState): AttentionView => {
  const conflicts = state.inbox.conflicts;
  const errored = state.inbox.errored;
  return {
    count: conflicts.length + errored.length,
    conflicts,
    errored,
    summary: `${conflicts.length} conflict${plural(conflicts.length)} · ${errored.length} failed upload${plural(errored.length)}`,
  };
};

/** Whether an activity kind belongs to a filter. */
export const activityFilterMatches = (
  filter: ActivityFilter,
  kind: string,
): boolean => {
  switch (filter) {
    case "all":
      return true;
    case "uploads":
      return kind === "Uploaded";
    case "downloads":
      return kind === "Downloaded";
    case "deletes":
      return kind === "Trashed";
    case "conflicts":
      return kind === "Conflict";
    case "problems":
      return (
        kind === "UploadErrored" ||
        kind === "DownloadErrored" ||
        kind === "ConnectionError" ||
        kind === "GuardPaused" ||
        kind === "Skipped" ||
        kind === "SignInRequired" ||
        kind === "SidecarUnavailable"
      );
  }
};

/** The activity rows matching `filter`, newest first. */
export const filteredActivity = (
  state: AppState,
  filter: ActivityFilter,
): ActivityItem[] => {
  if (filter === "all") return state.activity;
  return state.activity.filter((item) =>
    activityFilterMatches(filter, item.kind),
  );
};

/** How many activity rows a filter would show. */
export const activityCount = (
  state: AppState,
  filter: ActivityFilter,
): number =>
  filter === "all"
    ? state.activity.length
    : state.activity.reduce(
        (count, item) =>
          activityFilterMatches(filter, item.kind) ? count + 1 : count,
        0,
      );

/** The newest `limit` activity rows. */
export const recentActivity = (
  state: AppState,
  limit: number,
): ActivityItem[] =>
  state.activity.length <= limit
    ? state.activity
    : state.activity.slice(0, limit);

/** The activity filter's user-facing label. */
export const activityFilterLabel = (filter: ActivityFilter): string => {
  switch (filter) {
    case "all":
      return "All";
    case "uploads":
      return "Uploads";
    case "downloads":
      return "Downloads";
    case "deletes":
      return "Deletes";
    case "conflicts":
      return "Conflicts";
    case "problems":
      return "Problems";
  }
};

/** The semantic tone of an activity kind. */
export const activityKindTone = (kind: string): VisualTone => {
  switch (kind) {
    case "Uploaded":
      return visualTone.accent;
    case "Downloaded":
      return visualTone.success;
    case "Trashed":
      return visualTone.muted;
    case "Conflict":
      return visualTone.warning;
    case "GuardPaused":
    case "UploadErrored":
    case "DownloadErrored":
    case "SignInRequired":
    case "SidecarUnavailable":
      return visualTone.danger;
    case "ConnectionError":
    case "Skipped":
      return visualTone.warning;
    default:
      return visualTone.muted;
  }
};

/** The effective mode, or null before the first status. */
export const effectiveMode = (state: AppState): SyncMode | null =>
  status(state)?.mode ?? state.preferences.effectiveMode;

/** The mode card's contents. */
export const mode = (state: AppState): ModeView => {
  const value = effectiveMode(state);
  return {
    mode: value,
    label: formatMode(value),
    known: value !== null,
    placeholders: value === "placeholders",
  };
};

/** The cache card's contents, or null before the first status. */
export const cache = (state: AppState): CacheView | null => {
  const current = status(state);
  if (current === null) return null;
  const usedLabel = formatBytes(current.cacheUsed);
  const capLabel = formatCacheCap(current.cacheCap);
  return {
    used: current.cacheUsed,
    cap: current.cacheCap,
    usedLabel,
    capLabel,
    text:
      current.cacheCap === null
        ? `${usedLabel} used / unlimited`
        : `${usedLabel} used / ${capLabel} max`,
    unlimited: current.cacheCap === null,
  };
};

/** Cache cap presets offered by Settings. */
export const cachePresets = [
  { bytes: String(2 * 1024 * 1024 * 1024), label: "2 GB" },
  { bytes: String(5 * 1024 * 1024 * 1024), label: "5 GB" },
  { bytes: String(10 * 1024 * 1024 * 1024), label: "10 GB" },
  { bytes: String(25 * 1024 * 1024 * 1024), label: "25 GB" },
  { bytes: null, label: "Unlimited" },
] as const;

/** Whether a cache preset is the known effective cap. */
export const cachePresetActive = (
  state: AppState,
  bytes: string | null,
): boolean =>
  state.preferences.cacheCapKnown && state.preferences.cacheCap === bytes;

/** The status bar's counts, or null before the first status. */
export const statusCounts = (
  state: AppState,
): {
  synced: string;
  pending: string;
  deletes: string;
  text: string;
} | null => {
  const current = status(state);
  if (current === null) return null;
  return {
    synced: current.syncedNodes,
    pending: current.dirtyNodes,
    deletes: current.queuedTombstones,
    text: `${formatCount(current.syncedNodes)} synced · ${formatCount(current.dirtyNodes)} pending · ${formatCount(current.queuedTombstones)} deletes queued`,
  };
};

/** The tray tooltip shared with the status badge. */
export const trayTooltip = (state: AppState): string =>
  `Proton Drive Sync — ${badge(state).text}`;

/** The tray menu driven by the same state as the window. */
export const trayMenu = (state: AppState): readonly TrayMenuEntry[] => {
  const pauseView = pause(state);
  return [
    {
      type: "item",
      command: trayCommand.open,
      label: "Open Proton Drive Sync",
      disabled: false,
    },
    { type: "separator" },
    {
      type: "item",
      command: trayCommand.pauseSyncing,
      label: pauseView.label,
      disabled: pauseView.action === pauseAction.none,
    },
    {
      type: "item",
      command: trayCommand.openSyncFolder,
      label: "Open sync folder",
      disabled: false,
    },
    { type: "separator" },
    {
      type: "item",
      command: trayCommand.openPreferences,
      label: "Preferences…",
      disabled: false,
    },
    { type: "separator" },
    {
      type: "item",
      command: trayCommand.quit,
      label: "Quit Proton Drive Sync",
      disabled: false,
    },
  ];
};

export {
  formatActivityKind,
  formatBytes,
  formatCacheCap,
  formatClockTime,
  formatCount,
  formatDuration,
  formatMode,
  plural,
  pluralize,
};
