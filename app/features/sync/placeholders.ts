import type { EngineBridge } from "@app/features/engine/bridge";
import { pause, pauseAction } from "@app/store/selectors";
import { getState } from "@app/store/store";

/** The Linux folder-opening slice the shell needs. */
export type SyncFolderLinux = {
  /** Opens `path` with FUSE-aware file-manager fallback. */
  openSyncFolder(path: string): void;
};

/**
 * Shared tray and dashboard sync commands. The Rust engine owns the state; this
 * module only translates the current store snapshot into one generation-
 * checked native command.
 */

/** Pauses or resumes the current engine generation, matching the shared badge. */
export const pauseSyncing = (engine: EngineBridge): void => {
  const state = getState();
  const view = pause(state);
  if (view.action === pauseAction.none) return;

  try {
    if (view.action === pauseAction.pause) {
      engine.pause(state.engine.generation);
    } else {
      engine.resume(state.engine.generation);
    }
  } catch (error) {
    console.error(
      "proton-drive-sync: could not change the sync pause state",
      error,
    );
  }
};

/** Opens the effective sync root in the user's file manager. */
export const openSyncFolder = (linux: SyncFolderLinux): void => {
  const root = getState().preferences.root;
  if (root === "") {
    console.warn("proton-drive-sync: no effective sync root to open yet");
    return;
  }

  try {
    linux.openSyncFolder(root);
  } catch (error) {
    console.error(
      `proton-drive-sync: could not open the sync folder ${root}`,
      error,
    );
  }
};
