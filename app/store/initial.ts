import type { AppState } from "./types";

/** Builds a fresh initial state; arrays are never shared between stores. */
export const createInitialState = (): AppState => ({
  session: {
    phase: "starting",
    email: "",
    login: { kind: "idle" },
    fatal: "",
    page: "overview",
    transition: { kind: "none" },
  },
  engine: {
    generation: 0,
    nativeSeq: 0,
    instance: null,
    protocolSeq: null,
    status: null,
    retry: null,
    stop: null,
    layoutMigrated: false,
    mountError: null,
    engineStarted: false,
  },
  activity: [],
  inbox: {
    conflicts: [],
    errored: [],
    pending: [],
  },
  preferences: {
    root: "",
    effectiveMode: null,
    cacheCap: null,
    cacheCapKnown: false,
    autostartEnabled: false,
    autostartError: "",
  },
});

/** The store's first state. */
export const initialState = createInitialState();
