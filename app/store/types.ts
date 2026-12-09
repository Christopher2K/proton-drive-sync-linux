import type {
  ErroredItem,
  NativeEngineEvent,
  StopInfo,
  SyncMode,
} from "@app/features/engine/protocol";

/** A page the shell can show. Routing maps these to its own page ids. */
export const shellPage = {
  overview: "overview",
  activity: "activity",
  conflicts: "conflicts",
  settings: "settings",
} as const;

/** A page the shell can show. Routing maps these to its own page ids. */
export type ShellPage = (typeof shellPage)[keyof typeof shellPage];

/** The global UI phase. */
export const appPhase = {
  starting: "starting",
  needsLogin: "needsLogin",
  running: "running",
  failed: "failed",
} as const;

/** The global UI phase. */
export type AppPhase = (typeof appPhase)[keyof typeof appPhase];

/** The sign-in prompt state. */
export type LoginState =
  | { kind: "idle" }
  | { kind: "waiting" }
  | { kind: "url"; url: string; userCode: string }
  | { kind: "failed"; error: string };

/** An in-place workflow that must survive a session restart. */
export type SessionTransition =
  | { kind: "none" }
  | { kind: "signOut"; stage: "confirming" | "inProgress" }
  | { kind: "modeSwitch"; stage: "confirming" | "inProgress"; to: SyncMode }
  | { kind: "folderChange"; stage: "confirming" | "inProgress"; root: string };

/** Session state: phase, account, login prompt, fatal text, and navigation. */
export type SessionState = {
  /** Global UI phase. */
  phase: AppPhase;

  /** Signed-in account email, empty when unknown. */
  email: string;

  /** The current sign-in prompt. */
  login: LoginState;

  /** Fatal engine text shown on the failure surface. */
  fatal: string;

  /** Current page; navigation policy is decided by the reducer. */
  page: ShellPage;

  /** The explicit workflow in progress, if any. */
  transition: SessionTransition;
};

/** Engine status normalized into display-safe decimal strings. */
export type EngineStatus = {
  /** Engine state (`running`, `paused`, `guard-paused`). */
  state: string;

  /** Effective sync mode. */
  mode: SyncMode;

  /** Backing-cache cap in bytes; null means unlimited. */
  cacheCap: string | null;

  /** Backing-cache usage in bytes. */
  cacheUsed: string;

  /** Synced item count. */
  syncedNodes: string;

  /** Pending upload count. */
  dirtyNodes: string;

  /** Queued deletion count. */
  queuedTombstones: string;

  /** Errored item count. */
  erroredNodes: string;

  /** Conflicted item count. */
  conflictedNodes: string;

  /** Whether the engine needs a fresh sign-in. */
  needsSignIn: boolean;

  /** Whether the Node sidecar is unavailable. */
  sidecarUnavailable: boolean;
};

/** Retry bookkeeping from the native supervisor. */
export type RetryState = {
  /** One-based retry attempt. */
  attempt: number;

  /** Total attempts allowed. */
  maxAttempts: number;

  /** Delay before this retry starts, in milliseconds. */
  delayMs: number;

  /** Root cause of the restart, when known. */
  error: string | null;

  /** Whether the retry is still scheduled (not yet starting). */
  pending: boolean;

  /** Whether the retry budget is exhausted. */
  exhausted: boolean;
};

/** Engine slice: native fencing, protocol sequence, status, and notices. */
export type EngineSlice = {
  /** Native process generation. */
  generation: number;

  /** Last accepted native event sequence within `generation`. */
  nativeSeq: number;

  /** Engine process instance id; a change clears protocol state. */
  instance: string | null;

  /** Last accepted engine broadcast sequence, as a decimal string. */
  protocolSeq: string | null;

  /** Latest status; null until the engine sends one or after a reset. */
  status: EngineStatus | null;

  /** Latest retry state, if a restart was scheduled. */
  retry: RetryState | null;

  /** Latest process stop, if the generation stopped. */
  stop: StopInfo | null;

  /** Whether the engine reported a layout migration this session. */
  layoutMigrated: boolean;

  /** Mount fallback notice for this session. */
  mountError: string | null;

  /** Whether the engine reported `EngineStarted`. */
  engineStarted: boolean;
};

/** One activity feed entry. */
export type ActivityItem = {
  /** Unix timestamp in seconds. */
  atUnix: number;

  /** Engine activity kind. */
  kind: string;

  /** Path relative to the sync root. */
  path: string;

  /** Optional detail text. */
  detail: string;
};

/** The attention inbox. */
export type InboxState = {
  /** Parked remote conflicts. */
  conflicts: string[];

  /** Terminally-errored uploads. */
  errored: ErroredItem[];

  /** Dirty upload paths, ordered by path. */
  pending: string[];
};

/** User-visible preferences and the last known effective settings. */
export type PreferencesState = {
  /** Sync root path. */
  root: string;

  /** Effective mode; null until the engine reports a status. */
  effectiveMode: SyncMode | null;

  /** Known cache cap in bytes; null means unlimited. */
  cacheCap: string | null;

  /** Whether a status has supplied the cache cap. */
  cacheCapKnown: boolean;

  /** Whether autostart is enabled. */
  autostartEnabled: boolean;

  /** Last autostart update error. */
  autostartError: string;
};

/** The complete pure application state. */
export type AppState = {
  /** Session surface and navigation. */
  session: SessionState;

  /** Engine protocol and process state. */
  engine: EngineSlice;

  /** Activity feed, newest first. */
  activity: ActivityItem[];

  /** Conflicts and failed uploads. */
  inbox: InboxState;

  /** User preferences and effective settings. */
  preferences: PreferencesState;
};

/** Every action the store accepts. */
export type AppAction =
  | { type: "engine-event"; event: NativeEngineEvent }
  | { type: "navigate"; page: ShellPage }
  | { type: "preferences/root"; root: string }
  | { type: "preferences/autostart"; enabled: boolean }
  | { type: "preferences/autostartError"; error: string }
  | { type: "session/signOutBegin" }
  | { type: "session/signOutCancel" }
  | { type: "session/signOutConfirm" }
  | { type: "session/modeSwitchBegin"; mode: SyncMode }
  | { type: "session/modeSwitchCancel" }
  | { type: "session/modeSwitchConfirm" }
  | { type: "session/folderChangeBegin"; root: string }
  | { type: "session/folderChangeCancel" }
  | { type: "session/folderChangeConfirm" }
  | { type: "session/folderChangeFailure"; error: string };

/** Sends one action to the store. */
export type Dispatch = (action: AppAction) => void;
