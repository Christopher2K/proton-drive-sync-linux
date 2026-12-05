import { mountShell } from "@app/features/lifecycle/app-shell";
import { nativeEngine, nativeLinux, nativeStartup } from "@app/native";
import { openUrl } from "nsh";

/**
 * The production entry point. `pds-native` is reached only through
 * `app/native.ts`; the startup state is read before the first window so an
 * autostart launch stays hidden. Tests mount `app-shell` with fakes instead.
 */
const startup = nativeStartup.state();

// Production-only, idempotent cutover from MyGo's login entry. Tests mount the
// shell with fakes instead, so this never touches their XDG configuration.
try {
  nativeLinux.migrateAutostart();
} catch (error) {
  console.error("proton-drive-sync: could not migrate legacy autostart", error);
}

mountShell({
  engine: nativeEngine,
  linux: nativeLinux,
  startup: {
    minimized: startup.minimized,
    syncRoot: startup.syncRoot,
    rootLocked: startup.syncRootSource === "env",
    version: nativeStartup.version(),
    saveSyncFolder: nativeStartup.saveSyncFolder,
  },
  openUrl,
});
