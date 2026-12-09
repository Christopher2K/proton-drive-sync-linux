import type {
  NativeEngineEvent,
  StartResult,
  SupervisorSnapshot,
  SyncMode,
} from "./protocol";

/** The narrow native engine surface the shell uses; tests replace it. */
export type EngineBridge = {
  /** Starts a generation, returning the resolved paths. */
  start(root?: string | null, socket?: string | null): StartResult;

  /** Stops the current process intentionally. */
  stop(): Promise<void>;

  /** Reads the supervisor once; live state arrives through `on`. */
  supervisorSnapshot(): SupervisorSnapshot;

  /** Starts the browser login flow for `generation`. */
  startLogin(generation: number): void;

  /** Pauses queues for `generation`. */
  pause(generation: number): void;

  /** Resumes queues for `generation`. */
  resume(generation: number): void;

  /** Signs out for `generation`. */
  signOut(generation: number): void;

  /** Applies a live cache cap; null means unlimited. */
  setCacheCap(generation: number, cap?: string | null): void;

  /** Retries one dirty upload by root-relative path. */
  retryUpload(generation: number, path: string): void;

  /** Deletes one dirty local file without touching its Drive copy. */
  deleteLocal(generation: number, path: string): void;

  /** Requests a sync-mode switch. */
  setMode(generation: number, mode: SyncMode): void;

  /** Subscribes to checked native events; returns an unsubscribe. */
  on(listener: (event: NativeEngineEvent) => void): () => void;
};
