import type { SyncMode } from "@app/features/engine/protocol";
import type { AppState } from "@app/store/types";

/** Errors owned by the parent/native layer, shown inside the matching dialog. */
export type SettingsErrors = {
  /** A folder save or engine-restart failure. */
  folder?: string;
  /** A failed sign-out. */
  signOut?: string;
  /** A failed sync-mode switch. */
  mode?: string;
};

/**
 * Every user intent the Settings screen reports. The screen never dispatches
 * or talks to native code; the caller owns all effects.
 */
export type SettingsActions = {
  /** Pause or resume syncing, according to the current status. */
  togglePause: () => void;
  /** Apply a backing-cache cap in bytes; null means unlimited. */
  setCacheCap: (bytes: string | null) => void;
  /** Ask for a sync-mode switch; the caller opens the confirmation modal. */
  requestMode: (mode: SyncMode) => void;
  /** Confirm the pending sync-mode switch. */
  confirmModeSwitch: () => void;
  /** Cancel the pending sync-mode switch. */
  cancelModeSwitch: () => void;
  /** Ask to sign out; the caller opens the confirmation modal. */
  requestSignOut: () => void;
  /** Confirm the pending sign-out. */
  confirmSignOut: () => void;
  /** Cancel the pending sign-out. */
  cancelSignOut: () => void;
  /** Persist a validated folder and restart the engine there. */
  saveFolder: (root: string) => void;
  /** Cancel a folder change. */
  cancelFolderChange: () => void;
  /** Open the current sync folder in the desktop file manager. */
  openFolder: () => void;
  /** Enable or disable start-at-login. */
  setAutostart: (enabled: boolean) => void;
  /** Quit the application after the caller stops the engine. */
  quit: () => void;
};

/** Settings screen properties. All state and effects are supplied by the caller. */
export type SettingsProps = {
  /** Explicit application state; the screen reads no store signals itself. */
  state: AppState;
  /** Typed intents; the caller owns dispatch, native commands, and persistence. */
  actions: SettingsActions;
  /** Application version shown in the About card. */
  version: string;
  /** True when PDS_SYNC_ROOT fixes the sync root for this environment. */
  rootLocked?: boolean;
  /** Explanation shown when `rootLocked`; defaults to the MyGo copy. */
  rootLockedMessage?: string;
  /** Parent/native errors shown inside the matching dialog. */
  errors?: SettingsErrors;
  /** Platform label shown in About; defaults to Linux. */
  platform?: string;
  /** Third-party disclosure; defaults to the required Proton notice. */
  disclosure?: string;
};
