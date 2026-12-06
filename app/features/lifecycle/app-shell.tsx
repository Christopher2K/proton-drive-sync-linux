import type { EngineBridge } from "@app/features/engine/bridge";
import {
  type EngineEffectsHandle,
  mountEngineEffects,
} from "@app/features/engine/effects";
import {
  AppLifecycle,
  initializeWindow,
  windowVisible,
} from "@app/features/lifecycle/app-lifecycle";
import {
  type AutostartLinux,
  readAutostart,
} from "@app/features/lifecycle/autostart";
import { Dashboard } from "@app/features/lifecycle/dashboard";
import type { FailureState } from "@app/features/startup";
import { Failure, Login, Splash } from "@app/features/startup";
import {
  openSyncFolder,
  pauseSyncing,
  type SyncFolderLinux,
} from "@app/features/sync/placeholders";
import { dispatch, getState, select } from "@app/store/store";
import { formatDuration } from "@app/utils/format";
import { effect, mount, token, View } from "nsh";
import { Window } from "nsh/desktop";

/** What opening the browser hand-off resolves to. */
export type ShellOpenUrl = (url: string) => Promise<{ opened: boolean }>;

/** The Linux slices the shell uses. */
export type ShellLinux = AutostartLinux & SyncFolderLinux;

/** The startup values read once before the first window. */
export type ShellStartup = {
  /** A login start; the window stays hidden on the first frame. */
  minimized: boolean;

  /** The effective sync root, after `PDS_SYNC_ROOT` precedence. */
  syncRoot: string;

  /** True when `PDS_SYNC_ROOT` fixes the sync root for this environment. */
  rootLocked: boolean;

  /** Application version reported by the native crate metadata. */
  version: string;

  /** Persists a validated sync folder through the native settings file. */
  saveSyncFolder: (path: string) => {
    /** Cleaned folder path. */
    path: string;

    /** Whether the folder already existed before saving. */
    existed: boolean;

    /** Whether `PDS_SYNC_ROOT` fixes the folder. */
    envLocked: boolean;
  };
};

/** The native boundary injected into the shell; tests provide fakes. */
export type ShellDependencies = {
  /** The generation-checked native engine bridge. */
  engine: EngineBridge;

  /** Linux autostart and FUSE-aware folder opening. */
  linux: ShellLinux;

  /** First-launch flags and effective settings. */
  startup: ShellStartup;

  /** NSH's external browser hand-off. */
  openUrl: ShellOpenUrl;
};

const messageOf = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

/** Reports a synchronous start failure through the normal stop surface. */
const reportStartFailure = (error: unknown): void => {
  const state = getState();
  dispatch({
    type: "engine-event",
    event: {
      generation: state.engine.generation,
      seq: state.engine.nativeSeq + 1,
      kind: "stopped",
      stop: {
        reason: "spawn",
        intentional: false,
        code: null,
        signal: null,
        stderr: "",
        error: `Could not start the sync engine: ${messageOf(error)}`,
      },
    },
  });
};

/** Starts the browser handoff for the current engine generation. */
const signIn = (engine: EngineBridge): void => {
  try {
    engine.startLogin(getState().engine.generation);
  } catch (error) {
    console.error("proton-drive-sync: could not start sign-in", error);
  }
};

/** Reopens the URL the engine is currently waiting on. */
const openCurrentLoginUrl = (openExternal: (url: string) => void): void => {
  const login = getState().session.login;
  if (login.kind === "url" && login.url !== "") openExternal(login.url);
};

const failureState = (): FailureState => {
  const retry = select((state) => state.engine.retry);
  if (retry?.exhausted) {
    return { kind: "exhausted", maxAttempts: retry.maxAttempts };
  }
  if (retry?.pending) {
    return {
      kind: "retrying",
      attempt: retry.attempt,
      maxAttempts: retry.maxAttempts,
      retryIn: formatDuration(retry.delayMs),
    };
  }
  return { kind: "failed" };
};

const PhaseSurface = (props: {
  deps: ShellDependencies;
  openExternal: (url: string) => void;
  onRetry: () => void;
}) => {
  const phase = () => select((state) => state.session.phase);
  const transition = () => select((state) => state.session.transition);

  // In-place workflow restarts (mode switch, folder change, sign-out) briefly
  // report `starting`. Keep the dashboard and its dialog mounted so the user
  // sees progress instead of a splash flash.
  const dashboardVisible = () =>
    phase() === "running" || transition().kind !== "none";
  const splashVisible = () =>
    phase() === "starting" && transition().kind === "none";

  return (
    <View
      style={{
        flex: 1,
        minHeight: 0,
        backgroundColor: token("background"),
      }}
    >
      <If when={splashVisible()}>
        <Splash />
      </If>
      <If when={phase() === "needsLogin"}>
        <Login
          state={select((state) => state.session.login)}
          onSignIn={() => signIn(props.deps.engine)}
          onOpenUrl={() => openCurrentLoginUrl(props.openExternal)}
        />
      </If>
      <If when={phase() === "failed"}>
        <Failure
          message={select((state) => state.session.fatal)}
          state={failureState()}
          onRetry={props.onRetry}
          onQuit={() => void AppLifecycle.requestQuit()}
        />
      </If>
      <If when={dashboardVisible()}>
        <Dashboard deps={props.deps} />
      </If>
    </View>
  );
};

function App(props: { deps: ShellDependencies }) {
  let engine: EngineEffectsHandle | null = null;
  const openedLoginUrls = new Set<string>();

  const openExternal = (url: string): void => {
    void props.deps
      .openUrl(url)
      .then((result) => {
        if (!result.opened) {
          console.warn(
            "proton-drive-sync: no application accepted the sign-in URL",
          );
        }
      })
      .catch((error) => {
        console.error(
          "proton-drive-sync: could not open the sign-in URL",
          error,
        );
      });
  };

  const startEngine = () => {
    if (engine) return;

    if (props.deps.startup.syncRoot !== "") {
      dispatch({
        type: "preferences/root",
        root: props.deps.startup.syncRoot,
      });
    }

    try {
      engine = mountEngineEffects(props.deps.engine, dispatch, {
        root: props.deps.startup.syncRoot || null,
      });
    } catch (error) {
      engine = null;
      reportStartFailure(error);
    }
  };

  const retryEngine = async (): Promise<void> => {
    engine?.dispose();
    engine = null;
    try {
      await props.deps.engine.stop();
    } catch (error) {
      console.warn(
        "proton-drive-sync: engine stop failed before a manual retry",
        error,
      );
    }
    startEngine();
  };

  AppLifecycle.mount({
    stopEngine: () => props.deps.engine.stop(),
    pauseSyncing: () => pauseSyncing(props.deps.engine),
    openSyncFolder: () => openSyncFolder(props.deps.linux),
  });

  // Component bodies live for the whole mounted shell, unlike the owner of a
  // one-shot effect. Engine.on must subscribe here so its native delivery task
  // has the same lifetime as the app.
  startEngine();
  readAutostart(props.deps.linux);

  effect(() => {
    const login = select((state) => state.session.login);
    if (login.kind !== "url" || login.url === "") return;
    if (openedLoginUrls.has(login.url)) return;
    openedLoginUrls.add(login.url);
    openExternal(login.url);
  });

  return (
    <Window
      id="main"
      title="Proton Drive Sync"
      defaultSize={{ width: 1080, height: 720 }}
      minSize={{ width: 900, height: 620 }}
      open={windowVisible()}
      closeOnPress={false}
      onClosePress={AppLifecycle.hideToTray}
    >
      <PhaseSurface
        deps={props.deps}
        openExternal={openExternal}
        onRetry={retryEngine}
      />
    </Window>
  );
}

/** Reads visibility once, then mounts the shell with its native boundary. */
export const mountShell = (deps: ShellDependencies): void => {
  initializeWindow(deps.startup.minimized);
  mount(() => <App deps={deps} />);
};
