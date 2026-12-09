import type { EngineBridge } from "./bridge";
import type {
  NativeEngineEvent,
  StartResult,
  SupervisorSnapshot,
  SyncMode,
} from "./protocol";

/** One command recorded by the fake bridge. */
export type FakeCommand = {
  /** Bridge method name. */
  name:
    | "startLogin"
    | "pause"
    | "resume"
    | "signOut"
    | "setCacheCap"
    | "retryUpload"
    | "deleteLocal"
    | "setMode";

  /** Generation passed to the command. */
  generation: number;

  /** Cap or mode, when the command takes one. */
  value?: string | null;
};

/** A bridge that records calls and delivers manually emitted events. */
export type FakeEngineBridge = EngineBridge & {
  /** Serialized call order, including `on` and `start`. */
  readonly calls: string[];

  /** Recorded generation-checked commands. */
  readonly commands: FakeCommand[];

  /** Live listener count. */
  readonly listeners: number;

  /** Number of start calls. */
  readonly starts: number;

  /** Number of stop calls. */
  readonly stops: number;

  /** Delivers one event to every current listener. */
  emit(event: NativeEngineEvent): void;
};

/** Creates a deterministic in-memory engine bridge for pure tests. */
export const createFakeEngineBridge = (
  options: {
    /** Override the start result. */
    startResult?: StartResult;

    /** Override the initial supervisor snapshot. */
    supervisor?: SupervisorSnapshot;
  } = {},
): FakeEngineBridge => {
  const calls: string[] = [];
  const commands: FakeCommand[] = [];
  let listeners = 0;
  let starts = 0;
  let stops = 0;
  const current: ((event: NativeEngineEvent) => void)[] = [];

  const startResult: StartResult = options.startResult ?? {
    generation: 1,
    binary: "/tmp/fake-engine",
    root: "/tmp/fake-root",
    socket: "/tmp/fake-engine.sock",
    pid: 4242,
  };

  const supervisor: SupervisorSnapshot = options.supervisor ?? {
    generation: 1,
    phase: "running",
    binary: "/tmp/fake-engine",
    root: "/tmp/fake-root",
    socket: "/tmp/fake-engine.sock",
    pid: 4242,
    retryAttempt: 0,
    retryMax: 5,
    stderrTail: "",
    lastError: null,
  };

  return {
    get calls() {
      return calls;
    },
    get commands() {
      return commands;
    },
    get listeners() {
      return listeners;
    },
    get starts() {
      return starts;
    },
    get stops() {
      return stops;
    },

    start: () => {
      calls.push("start");
      starts += 1;
      return startResult;
    },

    stop: () => {
      calls.push("stop");
      stops += 1;
      return Promise.resolve();
    },

    supervisorSnapshot: () => supervisor,

    startLogin: (generation) => {
      calls.push("startLogin");
      commands.push({ name: "startLogin", generation });
    },

    pause: (generation) => {
      calls.push("pause");
      commands.push({ name: "pause", generation });
    },

    resume: (generation) => {
      calls.push("resume");
      commands.push({ name: "resume", generation });
    },

    signOut: (generation) => {
      calls.push("signOut");
      commands.push({ name: "signOut", generation });
    },

    setCacheCap: (generation, cap) => {
      calls.push("setCacheCap");
      commands.push({ name: "setCacheCap", generation, value: cap ?? null });
    },

    retryUpload: (generation, path) => {
      calls.push("retryUpload");
      commands.push({ name: "retryUpload", generation, value: path });
    },

    deleteLocal: (generation, path) => {
      calls.push("deleteLocal");
      commands.push({ name: "deleteLocal", generation, value: path });
    },

    setMode: (generation, value: SyncMode) => {
      calls.push("setMode");
      commands.push({ name: "setMode", generation, value });
    },

    on: (listener) => {
      calls.push("on");
      listeners += 1;
      current.push(listener);
      return () => {
        calls.push("off");
        listeners -= 1;
        const index = current.indexOf(listener);
        if (index >= 0) current.splice(index, 1);
      };
    },

    emit: (event) => {
      for (const listener of [...current]) listener(event);
    },
  };
};
