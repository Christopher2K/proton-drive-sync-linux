import type { EngineBridge } from "@app/features/engine/bridge";
import {
  decodeEngineEvent,
  decodeStartResult,
  decodeSupervisorSnapshot,
} from "@app/features/engine/protocol";
import type {
  AutostartStatus,
  StartupState,
  SyncFolderValidation,
} from "pds-native";
import { Engine, Linux, Startup } from "pds-native";

const decodeOrThrow = <T>(
  result: { ok: true; value: T } | { ok: false; message: string },
  what: string,
): T => {
  if (result.ok) return result.value;
  throw new Error(`pds-native returned an invalid ${what}: ${result.message}`);
};

/** The checked bridge over the generated `pds-native` Engine module. */
export const nativeEngine: EngineBridge = {
  start: (root, socket) =>
    decodeOrThrow(
      decodeStartResult(Engine.start(root ?? null, socket ?? null)),
      "start result",
    ),

  stop: () => Engine.stop(),

  supervisorSnapshot: () =>
    decodeOrThrow(
      decodeSupervisorSnapshot(Engine.supervisorSnapshot()),
      "supervisor snapshot",
    ),

  startLogin: (generation) => Engine.startLogin(generation),
  pause: (generation) => Engine.pause(generation),
  resume: (generation) => Engine.resume(generation),
  signOut: (generation) => Engine.signOut(generation),
  setCacheCap: (generation, cap) => Engine.setCacheCap(generation, cap),
  retryUpload: (generation, path) => Engine.retryUpload(generation, path),
  deleteLocal: (generation, path) => Engine.deleteLocal(generation, path),
  setMode: (generation, mode) => Engine.setMode(generation, mode),

  on: (listener) =>
    Engine.on("event", (payload) => {
      const decoded = decodeEngineEvent(payload);
      if (!decoded.ok) {
        console.error(
          `proton-drive-sync: ignoring an invalid pds-native event: ${decoded.message}`,
        );
        return;
      }
      listener(decoded.value);
    }),
};

/**
 * First-launch flags and the persisted settings file. Read `state()` once at
 * module load, before the first window is created, so an autostart launch
 * never flashes a dashboard.
 */
export const nativeStartup = {
  /** The process arguments, effective sync root, and minimized policy. */
  state: (): StartupState => Startup.state(),

  /** The application version from the native crate metadata. */
  version: (): string => Startup.version(),

  /** Validates, creates, and persists a sync folder through settings.json. */
  saveSyncFolder: (path: string): SyncFolderValidation =>
    Startup.saveSyncFolder(path),
} as const;

/** The Linux gaps NSH does not own. */
export const nativeLinux = {
  /** Reads the canonical and legacy XDG autostart entries without changing them. */
  autostartStatus: (): AutostartStatus => Linux.autostartStatus(),

  /** Enables or disables start-at-login through the canonical XDG entry. */
  setAutostart: (enabled: boolean): AutostartStatus =>
    Linux.setAutostart(enabled),

  /** Upgrades legacy MyGo login entries to one minimized NSH entry. */
  migrateAutostart: (): AutostartStatus => Linux.migrateAutostart(),

  /** Opens the sync root with FUSE-aware file-manager fallback. */
  openSyncFolder: (path: string): void => Linux.openSyncFolder(path),
} as const;
