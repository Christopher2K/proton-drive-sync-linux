import trayIcon from "@app/assets/icon.png";
import { navigate } from "@app/routing";
import { effect, signal } from "nsh";
import { Application, type MenuItem, Tray, Window } from "nsh/desktop";
import {
  type TrayCommand,
  type TrayMenuEntry,
  trayMenuModel,
  trayTooltipModel,
} from "./tray-menu";

/** Native actions the window, tray, and quit path share. */
export type LifecycleActions = {
  /** Stops the Rust sync engine (and its Node sidecar) before an explicit quit. */
  stopEngine: () => Promise<void>;

  /** Pauses or resumes the current engine generation. */
  pauseSyncing: () => void;

  /** Opens the effective sync root in a file manager. */
  openSyncFolder: () => void;
};

const noActions: LifecycleActions = {
  stopEngine: () => Promise.resolve(),
  pauseSyncing: () => {},
  openSyncFolder: () => {},
};

let actions = noActions;

/** Whether the main window should be open; false for a minimized launch. */
const windowOpen = signal(true);

/** The shell's single main window, or null while it has not opened. */
const mainWindow = () => Window.get("main");

/**
 * Applies the first-launch visibility before the first frame. NSH must not
 * create a dashboard window just to hide it when autostart passed
 * `--minimized`.
 */
export const initializeWindow = (startMinimized: boolean): void => {
  windowOpen.set(!startMinimized);
};

/** Whether the main window is open (a hidden window is still open). */
export const windowVisible = (): boolean => windowOpen();

/** Brings the main window back from the tray, opening it after a hidden start. */
const showWindow = () => {
  windowOpen.set(true);
  const window = mainWindow();
  if (!window) return;
  window.show();
  window.focus();
};

/**
 * Hides the window without stopping the engine. NSH 0.7.2 exposes no
 * StatusNotifierItem host probe, so a desktop without a tray host can leave
 * the app running invisibly: packaging must ensure a host (or add a
 * no-tray fallback in a later phase). This is an explicit migration
 * limitation, not silent behavior.
 */
const hideToTray = () => {
  mainWindow()?.hide();
};

/** Shows the window on the Settings page. */
const openPreferences = () => {
  navigate("settings");
  showWindow();
};

let quitting = false;

/**
 * Explicit quit. The native engine stops first so it reaps its Node sidecar;
 * a failed or already-stopped engine still lets the application exit. Repeated
 * requests share one shutdown.
 */
const requestQuit = async (): Promise<void> => {
  if (quitting) return;
  quitting = true;

  try {
    await actions.stopEngine();
  } catch (error) {
    console.error(
      "proton-drive-sync: engine stop failed while quitting; leaving anyway",
      error,
    );
  } finally {
    try {
      Application.quit();
    } catch {
      // The host is already leaving.
    }
  }
};

const runTrayCommand = (command: TrayCommand) => {
  switch (command) {
    case "open":
      showWindow();
      break;
    case "openPreferences":
      openPreferences();
      break;
    case "quit":
      void requestQuit();
      break;
    case "pauseSyncing":
      actions.pauseSyncing();
      break;
    case "openSyncFolder":
      actions.openSyncFolder();
      break;
  }
};

const toMenuItem = (entry: TrayMenuEntry): MenuItem => {
  if (entry.type === "separator") {
    return { type: "separator" };
  }

  const { command, disabled, label } = entry;
  return {
    label,
    disabled,
    onSelect: () => runTrayCommand(command),
  };
};

let mounted = false;

/** Desktop lifecycle shared by the window, tray, and application events. */
export const AppLifecycle = {
  /** Configures explicit quit, close-to-tray, and reopen once. */
  mount: (nextActions: LifecycleActions = noActions) => {
    if (mounted) return;
    mounted = true;
    actions = nextActions;

    try {
      Application.setQuitMode("explicit");
      Application.setQuitRequestOptions({ system: true });
    } catch {
      // The manifest already declares explicit quit; other hosts may not
      // support quit-request options.
    }

    effect(() => {
      const menu = trayMenuModel();
      const tooltip = trayTooltipModel();

      try {
        Tray.set({
          icon: trayIcon,
          tooltip,
          menu: menu.map(toMenuItem),
          onClick: showWindow,
        });
      } catch (error) {
        // A host without a StatusNotifierItem keeps running window-only; see
        // the no-tray limitation documented on hideToTray.
        console.error("proton-drive-sync: tray unavailable", error);
      }

      // Tray.set updates the existing item in place. An effect cleanup would
      // run before every status refresh and unregister the item first.
    });

    try {
      Application.on("quitRequest", requestQuit);
      Application.on("reopen", showWindow);
      // Linux reports a later launch here; macOS delivers reopen instead.
      Application.on("secondInstance", showWindow);
    } catch {
      // Off the desktops these events never arrive.
    }
  },

  /** Hides the window without quitting. */
  hideToTray: () => hideToTray(),

  /** Stops the engine, then quits; safe to call more than once. */
  requestQuit: (): Promise<void> => requestQuit(),
} as const;
