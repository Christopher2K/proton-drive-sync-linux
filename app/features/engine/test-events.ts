import type { NativeEngineEvent, Snapshot, UpdatePayload } from "./protocol";

/** Sample starting info for test events. */
const starting = {
  binary: "/tmp/fake-engine",
  source: "env",
  root: "/tmp/fake-root",
  socket: "/tmp/fake-engine.sock",
};

/** Builds a native `starting` event. */
export const startingEvent = (generation = 1, seq = 1): NativeEngineEvent => ({
  generation,
  seq,
  kind: "starting",
  starting,
});

/** Builds a native `update` event around one legacy update. */
export const updateEvent = (
  seq: number,
  update: string | UpdatePayload,
  fields: Omit<UpdatePayload, "update"> = {},
  options: {
    generation?: number;
    instance?: string | null;
    protocolSeq?: string | null;
  } = {},
): NativeEngineEvent => {
  const payload: UpdatePayload =
    typeof update === "string"
      ? {
          update,
          ...fields,
          instance: options.instance ?? "inst-1",
          seq: options.protocolSeq ?? String(seq),
        }
      : update;
  return {
    generation: options.generation ?? 1,
    seq,
    kind: "update",
    update: payload,
  };
};

/** Builds a native `snapshot` event. */
export const snapshotEvent = (
  seq: number,
  snapshot: Snapshot,
  generation = 1,
): NativeEngineEvent => ({
  generation,
  seq,
  kind: "snapshot",
  snapshot,
});

/** Builds the base running snapshot used by several tests. */
export const sampleSnapshot = (
  overrides: Partial<Snapshot> = {},
): Snapshot => ({
  protocol: 1,
  instance: "inst-1",
  seq: "10",
  phase: "running",
  auth: {
    state: "signed_in",
    email: "a@b.c",
    loginUrl: null,
    userCode: null,
    error: null,
  },
  status: {
    state: "running",
    mode: "placeholders",
    cacheCap: null,
    cacheUsed: "1073741824",
    needsSignIn: false,
    sidecarUnavailable: false,
    syncedNodes: "3",
    dirtyNodes: "2",
    queuedTombstones: "1",
    erroredNodes: "0",
    conflictedNodes: "1",
  },
  inbox: {
    conflicts: [],
    errored: [],
    pending: ["Documents/report.txt", "Photos/large.zip"],
  },
  lifecycle: {
    engineStarted: true,
    layoutMigrated: false,
    mountError: null,
    fatal: null,
  },
  ...overrides,
});

/** Builds a native `stopped` event. */
export const stoppedEvent = (
  seq: number,
  options: {
    generation?: number;
    intentional?: boolean;
    reason?: string;
    error?: string | null;
    stderr?: string;
  } = {},
): NativeEngineEvent => ({
  generation: options.generation ?? 1,
  seq,
  kind: "stopped",
  stop: {
    reason: options.reason ?? "exited",
    intentional: options.intentional ?? false,
    code: 1,
    signal: null,
    stderr: options.stderr ?? "",
    error: options.error ?? null,
  },
});

/** Builds a native `retry` event. */
export const retryEvent = (
  seq: number,
  attempt = 1,
  options: { generation?: number; error?: string | null } = {},
): NativeEngineEvent => ({
  generation: options.generation ?? 1,
  seq,
  kind: "retry",
  retry: {
    attempt,
    maxAttempts: 5,
    delayMs: 1000 * attempt,
    error: options.error ?? null,
  },
});

/** Builds a native `retryExhausted` event. */
export const retryExhaustedEvent = (
  seq: number,
  error:
    | string
    | null = "Sync engine stopped after 5 automatic restart attempts",
  generation = 1,
): NativeEngineEvent => ({
  generation,
  seq,
  kind: "retryExhausted",
  error,
});
