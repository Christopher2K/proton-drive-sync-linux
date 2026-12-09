import type { EngineBridge } from "@app/features/engine/bridge";
import type {
  NativeEngineEvent,
  StartResult,
  SupervisorSnapshot,
} from "@app/features/engine/protocol";
import { host, Storage } from "nsh";
import { mountShell } from "./app-shell";

/**
 * Test harness: mounts the real shell with synchronous fake native modules and
 * exposes engine events through NSH's test host and native calls through app
 * storage. Production imports `pds-native` only in `app/native.ts`; tests never
 * spawn the engine or read/write real XDG state.
 */

type Params = {
  minimized?: boolean;
  rejectStop?: boolean;
  rejectMode?: boolean;
  rejectSignOut?: boolean;
  saveFolderError?: string | null;
  version?: string;
  rootLocked?: boolean;
};

type Record = {
  kind: "engine" | "linux" | "startup" | "openUrl";
  call: string;
  generation?: number;
  root?: string;
  value?: string | null;
};

const params = host.params as Params;
const RECORDS_KEY = "records";
const entries: Record[] = [];

const flush = () => Storage.setItem(RECORDS_KEY, JSON.stringify(entries));

const record = (entry: Record) => {
  entries.push(entry);
  void flush();
};

const createEngine = (options: Params) => {
  const listeners = new Set<(event: NativeEngineEvent) => void>();
  let starts = 0;
  let stops = 0;

  const startResult: StartResult = {
    generation: 1,
    binary: "/tmp/pds-fake-engine",
    root: "/tmp/pds-test-root",
    socket: "/tmp/pds-test-root/engine.sock",
    pid: 4242,
  };

  const supervisor: SupervisorSnapshot = {
    generation: 1,
    phase: "running",
    binary: startResult.binary,
    root: startResult.root,
    socket: startResult.socket,
    pid: startResult.pid,
    retryAttempt: 0,
    retryMax: 5,
    stderrTail: "",
    lastError: null,
  };

  const engine: EngineBridge = {
    start: (root, socket) => {
      starts += 1;
      record({ kind: "engine", call: "start", root: root ?? undefined });
      return {
        ...startResult,
        root: root || startResult.root,
        socket: socket || startResult.socket,
      };
    },
    stop: async () => {
      stops += 1;
      record({ kind: "engine", call: "stop" });
      await flush();
      if (options.rejectStop) throw new Error("engine refused to stop");
    },
    supervisorSnapshot: () => supervisor,
    startLogin: (generation) => {
      record({ kind: "engine", call: "startLogin", generation });
    },
    pause: (generation) => {
      record({ kind: "engine", call: "pause", generation });
    },
    resume: (generation) => {
      record({ kind: "engine", call: "resume", generation });
    },
    signOut: (generation) => {
      record({ kind: "engine", call: "signOut", generation });
      if (options.rejectSignOut) throw new Error("engine refused to sign out");
    },
    setCacheCap: (generation, cap) => {
      record({
        kind: "engine",
        call: "setCacheCap",
        generation,
        value: cap ?? null,
      });
    },
    retryUpload: (generation, path) => {
      record({ kind: "engine", call: "retryUpload", generation, value: path });
    },
    deleteLocal: (generation, path) => {
      record({ kind: "engine", call: "deleteLocal", generation, value: path });
    },
    setMode: (generation, mode) => {
      record({ kind: "engine", call: "setMode", generation, value: mode });
      if (options.rejectMode) throw new Error("engine refused the mode switch");
    },
    on: (listener) => {
      record({ kind: "engine", call: "on" });
      listeners.add(listener);
      return () => {
        record({ kind: "engine", call: "off" });
        listeners.delete(listener);
      };
    },
  };

  return {
    engine,
    emit: (event: NativeEngineEvent) => {
      for (const listener of [...listeners]) listener(event);
    },
    get starts() {
      return starts;
    },
    get stops() {
      return stops;
    },
    get listeners() {
      return listeners.size;
    },
  };
};

const createLinux = () => {
  let enabled = false;

  const status = () => ({
    enabled,
    present: true,
    disabled: false,
    path: "/tmp/pds-autostart/proton-drive-sync.desktop",
    exec: "/tmp/proton-drive-sync --minimized",
  });

  return {
    autostartStatus: () => {
      record({ kind: "linux", call: "autostartStatus" });
      return status();
    },
    setAutostart: (next: boolean) => {
      enabled = next;
      record({
        kind: "linux",
        call: "setAutostart",
        value: next ? "enabled" : "disabled",
      });
      return status();
    },
    migrateAutostart: () => {
      record({ kind: "linux", call: "migrateAutostart" });
      return status();
    },
    openSyncFolder: (path: string) => {
      record({ kind: "linux", call: "openSyncFolder", value: path });
    },
    isMountPoint: () => false,
    get enabled() {
      return enabled;
    },
  };
};

const createStartup = (options: Params) => {
  let root = "/tmp/pds-test-root";

  return {
    version: options.version ?? "0.6.4-test",
    rootLocked: options.rootLocked === true,
    saveSyncFolder: (path: string) => {
      record({ kind: "startup", call: "saveSyncFolder", value: path });
      if (options.saveFolderError) throw new Error(options.saveFolderError);
      root = path;
      return { path, existed: true, envLocked: false };
    },
    get root() {
      return root;
    },
  };
};

const engine = createEngine(params);
const linux = createLinux();
const startup = createStartup(params);

host.on<NativeEngineEvent>("engine", (event) => {
  engine.emit(event);
});

mountShell({
  engine: engine.engine,
  linux,
  startup: {
    minimized: params.minimized === true,
    syncRoot: startup.root,
    rootLocked: startup.rootLocked,
    version: startup.version,
    saveSyncFolder: startup.saveSyncFolder,
  },
  openUrl: (url) => {
    record({ kind: "openUrl", call: "openUrl", value: url });
    return Promise.resolve({ opened: true });
  },
});
