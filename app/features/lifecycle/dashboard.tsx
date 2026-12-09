import { Sidebar } from "@app/components/sidebar";
import {
  ActivityPage,
  activityFilterSignal,
  setActivityFilter,
} from "@app/features/activity";
import { ConflictsPage } from "@app/features/conflicts";
import type { EngineBridge } from "@app/features/engine/bridge";
import { OverviewPage } from "@app/features/overview";
import {
  type SettingsActions,
  type SettingsErrors,
  SettingsPage,
} from "@app/features/settings";
import {
  openSyncFolder,
  pauseSyncing,
  type SyncFolderLinux,
} from "@app/features/sync/placeholders";
import { activePage, navigate } from "@app/routing";
import { dispatch, getState, select } from "@app/store/store";
import { signal, token, View } from "nsh";
import { AppLifecycle } from "./app-lifecycle";
import { type AutostartLinux, setAutostart } from "./autostart";

/** The saved-folder value the startup boundary returns. */
export type SavedSyncFolder = {
  /** Cleaned folder path. */
  path: string;

  /** Whether the folder already existed before saving. */
  existed: boolean;

  /** Whether `PDS_SYNC_ROOT` fixes the folder. */
  envLocked: boolean;
};

/** The native pieces the four-page dashboard acts through. */
export type DashboardDependencies = {
  /** The generation-checked native engine bridge. */
  engine: EngineBridge;

  /** Linux autostart and FUSE-aware folder opening. */
  linux: AutostartLinux & SyncFolderLinux;

  /** Startup facts and the native folder saver. */
  startup: {
    /** True when `PDS_SYNC_ROOT` fixes the sync folder. */
    rootLocked: boolean;

    /** Application version from the native crate metadata. */
    version: string;

    /** Persists a validated sync folder; synchronous, like the native call. */
    saveSyncFolder: (path: string) => SavedSyncFolder;
  };
};

const messageOf = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

/**
 * Parent/native errors shown inside the matching Settings dialog. Kept outside
 * the page component so a dialog survives navigation, like its transition.
 */
const settingsErrors = signal<SettingsErrors>({});

const setSettingsError = (key: keyof SettingsErrors, message: string): void => {
  settingsErrors.update((current) => ({ ...current, [key]: message }));
};

const clearSettingsError = (key: keyof SettingsErrors): void => {
  settingsErrors.update((current) => {
    if (current[key] === undefined) return current;
    const next = { ...current };
    delete next[key];
    return next;
  });
};

/** Reports a failed folder restart and returns the dialog to confirmation. */
const failFolderChange = (error: unknown): void => {
  const message = messageOf(error);
  setSettingsError("folder", message);
  dispatch({ type: "session/folderChangeFailure", error: message });
};

/**
 * The Settings actions, all built on the shared store and native dependencies.
 * Confirmations issue their synchronous native command first, so a failure
 * leaves the confirmation dialog and its error visible.
 */
export const createSettingsActions = (
  deps: DashboardDependencies,
): SettingsActions => {
  const restartInto = async (root: string): Promise<void> => {
    try {
      await deps.engine.stop();
    } catch (error) {
      failFolderChange(error);
      return;
    }

    try {
      const started = deps.engine.start(root, null);
      dispatch({
        type: "preferences/root",
        root: started.root !== "" ? started.root : root,
      });
    } catch (error) {
      failFolderChange(error);
    }
  };

  const saveFolder = (root: string): void => {
    const state = getState();
    if (
      state.session.phase !== "running" ||
      state.session.transition.kind !== "none"
    ) {
      return;
    }

    clearSettingsError("folder");

    // Begin the transition before native persistence: the dialog's local draft
    // closes first, and the transition keeps the dialog visible when the
    // synchronous native validation rejects the path.
    dispatch({ type: "session/folderChangeBegin", root });
    if (getState().session.transition.kind !== "folderChange") return;

    let saved: SavedSyncFolder;
    try {
      saved = deps.startup.saveSyncFolder(root);
    } catch (error) {
      setSettingsError("folder", messageOf(error));
      return;
    }

    dispatch({ type: "session/folderChangeConfirm" });
    void restartInto(saved.path !== "" ? saved.path : root);
  };

  return {
    togglePause: () => pauseSyncing(deps.engine),
    setCacheCap: (bytes) => {
      try {
        deps.engine.setCacheCap(getState().engine.generation, bytes);
      } catch (error) {
        console.error(
          "proton-drive-sync: could not change the cache cap",
          error,
        );
      }
    },
    requestMode: (mode) => {
      clearSettingsError("mode");
      dispatch({ type: "session/modeSwitchBegin", mode });
    },
    confirmModeSwitch: () => {
      const state = getState();
      const transition = state.session.transition;
      if (
        transition.kind !== "modeSwitch" ||
        transition.stage !== "confirming"
      ) {
        return;
      }
      try {
        deps.engine.setMode(state.engine.generation, transition.to);
        clearSettingsError("mode");
        dispatch({ type: "session/modeSwitchConfirm" });
      } catch (error) {
        setSettingsError("mode", messageOf(error));
      }
    },
    cancelModeSwitch: () => {
      clearSettingsError("mode");
      dispatch({ type: "session/modeSwitchCancel" });
    },
    requestSignOut: () => {
      clearSettingsError("signOut");
      dispatch({ type: "session/signOutBegin" });
    },
    confirmSignOut: () => {
      const state = getState();
      const transition = state.session.transition;
      if (transition.kind !== "signOut" || transition.stage !== "confirming") {
        return;
      }
      try {
        deps.engine.signOut(state.engine.generation);
        clearSettingsError("signOut");
        dispatch({ type: "session/signOutConfirm" });
      } catch (error) {
        setSettingsError("signOut", messageOf(error));
      }
    },
    cancelSignOut: () => {
      clearSettingsError("signOut");
      dispatch({ type: "session/signOutCancel" });
    },
    saveFolder,
    cancelFolderChange: () => {
      clearSettingsError("folder");
      dispatch({ type: "session/folderChangeCancel" });
    },
    openFolder: () => openSyncFolder(deps.linux),
    setAutostart: (enabled) => setAutostart(deps.linux, enabled),
    quit: () => {
      void AppLifecycle.requestQuit();
    },
  };
};

/** The four real product pages, wired to the shared store and native actions. */
export const Dashboard = (props: { deps: DashboardDependencies }) => {
  const actions = createSettingsActions(props.deps);
  const state = () => select((value) => value);

  return (
    <View
      style={{
        flex: 1,
        flexDirection: "row",
        backgroundColor: token("background"),
      }}
    >
      <Sidebar version={props.deps.startup.version} />
      <View style={{ flex: 1, minWidth: 0, height: "100%" }}>
        <If when={activePage() === "overview"}>
          <OverviewPage
            state={state()}
            onPause={actions.togglePause}
            onOpenFolder={actions.openFolder}
            onOpenAttention={() => navigate("conflicts")}
            onRetryUpload={(path) =>
              props.deps.engine.retryUpload(getState().engine.generation, path)
            }
            onDeleteLocal={(path) =>
              props.deps.engine.deleteLocal(getState().engine.generation, path)
            }
            onViewActivity={() => navigate("activity")}
          />
        </If>
        <If when={activePage() === "activity"}>
          <ActivityPage
            state={state()}
            filter={activityFilterSignal()}
            onFilterChange={setActivityFilter}
            onOpenSettings={() => navigate("settings")}
          />
        </If>
        <If when={activePage() === "conflicts"}>
          <ConflictsPage inbox={select((value) => value.inbox)} />
        </If>
        <If when={activePage() === "settings"}>
          <SettingsPage
            state={state()}
            actions={actions}
            version={props.deps.startup.version}
            rootLocked={props.deps.startup.rootLocked}
            errors={settingsErrors()}
          />
        </If>
      </View>
    </View>
  );
};
