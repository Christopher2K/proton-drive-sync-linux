import { Database } from "bun:sqlite";
import {
  chmodSync,
  cpSync,
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import {
  dumpLogicalDb,
  hashFilesystemTree,
  type FsObservation,
  type LogicalDbDump,
} from "./observe.ts";
import { ObservationNormalizer } from "./normalize.ts";
import { ManagedProcess } from "./process.ts";
import type { ScenarioCapture, ScenarioContext } from "./scenario.ts";
import { fakeSidecarEntry, typescriptRuntime, type FakeSidecarScript } from "./sidecar/script.ts";
import { EngineSocket, type WireUpdate } from "./socket.ts";
import { mountsUnder, type IsolatedWorkspace } from "./workspace.ts";
import {
  canonicalRoot,
  engineStateDir,
  externalStateDb,
  inRootStateDb,
  stateDbCandidates,
} from "./layout.ts";

/**
 * Multi-phase engine orchestration for W6 regression drills.
 *
 * `runScenario` deliberately owns one engine per workspace. Cross-engine
 * resume, crash/restart recovery, and rollback drills need to start several
 * engines on the same (or a copied) root while keeping the same cleanup
 * guarantees. This module provides that lower-level surface without changing
 * the single-phase scenario contract.
 */

export type FakeSidecarSetup = {
  scriptPath: string;
  transcriptPath: string;
  authGate: string;
  env: Record<string, string>;
};

export function prepareFakeSidecar(
  workspace: IsolatedWorkspace,
  script: FakeSidecarScript,
  options: { mode?: "mirror" | "placeholders" | null; name?: string } = {},
): FakeSidecarSetup {
  const suffix = options.name ? `-${options.name}` : "";
  const scriptPath = workspace.file(`sidecar-script${suffix}.json`);
  const transcriptPath = workspace.file(`sidecar-calls${suffix}.jsonl`);
  const authGate = workspace.file(`auth-gate${suffix}`);
  const payload = {
    ...script,
    auth: { ...script.auth, gateFile: authGate },
  };
  writeFileSync(scriptPath, `${JSON.stringify(payload, null, 2)}\n`);
  const env: Record<string, string> = {
    PDS_SIDECAR_CMD: `${typescriptRuntime()} ${fakeSidecarEntry()}`,
    PDS_FAKE_SIDECAR_SCRIPT: scriptPath,
    PDS_FAKE_SIDECAR_LOG: transcriptPath,
  };
  if (options.mode !== null && options.mode !== undefined) {
    env.PDS_SYNC_MODE = options.mode;
  }
  return { scriptPath, transcriptPath, authGate, env };
}

export function releaseAuth(setup: FakeSidecarSetup): void {
  writeFileSync(setup.authGate, "go");
}

export type EnginePhase = {
  process: ManagedProcess;
  socket: EngineSocket;
  transcriptPath: string;
  transcriptOffset: number;
};

export type StartPhaseOptions = {
  socketName?: string;
  transcriptPath: string;
  /** Root override for copied-root drills; defaults to `workspace.root`. */
  root?: string;
};

export async function startEnginePhase(
  workspace: IsolatedWorkspace,
  engine: { binary: string; label?: string; args?: string[]; env?: Record<string, string> },
  options: StartPhaseOptions,
): Promise<EnginePhase> {
  const transcriptOffset = transcriptSize(options.transcriptPath);
  const socketPath = workspace.socketPath(options.socketName);
  const env: Record<string, string> = {
    ...workspace.env,
    ...(engine.env ?? {}),
  };
  const args = [
    ...(engine.args ?? []),
    "--root",
    options.root ?? workspace.root,
    "--socket",
    socketPath,
  ];
  const process = workspace.track(
    new ManagedProcess(engine.binary, args, {
      cwd: workspace.dir,
      env,
      name: `${engine.label ?? engine.binary}:${options.socketName ?? "engine"}`,
    }),
  );
  const socket = await EngineSocket.connect(socketPath, 20_000);
  return {
    process,
    socket,
    transcriptPath: options.transcriptPath,
    transcriptOffset,
  };
}

export function transcriptSize(path: string): number {
  try {
    return statSync(path).size;
  } catch {
    return 0;
  }
}

export type TranscriptEvent = Record<string, unknown> & {
  direction?: string;
  method?: string;
  params?: Record<string, unknown>;
};

/** Parse transcript entries appended since `offset` bytes. */
export function transcriptSince(path: string, offset: number): TranscriptEvent[] {
  if (!existsSync(path)) return [];
  const bytes = readFileSync(path);
  const slice = offset > 0 ? bytes.subarray(offset) : bytes;
  const events: TranscriptEvent[] = [];
  for (const line of slice.toString("utf8").split("\n")) {
    if (line.trim() === "") continue;
    try {
      events.push(JSON.parse(line) as TranscriptEvent);
    } catch {
      // A partially written final line can be read while the sidecar is
      // writing; callers poll until the expected request appears.
    }
  }
  return events;
}

export function requestMethodsSince(path: string, offset: number): string[] {
  return transcriptSince(path, offset)
    .filter((event) => event.direction === "request")
    .map((event) => String(event.method ?? "<missing>"));
}

export function waitForStatus(
  socket: EngineSocket,
  predicate: (status: WireUpdate) => boolean,
  timeoutMs = 30_000,
): Promise<WireUpdate> {
  return socket.waitFor(
    (update) => update.update === "Status" && predicate(update),
    { timeoutMs },
  );
}

export async function waitForRequest(
  path: string,
  method: string,
  options: { offset?: number; timeoutMs?: number; count?: number } = {},
): Promise<TranscriptEvent[]> {
  const timeoutMs = options.timeoutMs ?? 20_000;
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const matches = transcriptSince(path, options.offset ?? 0).filter(
      (event) => event.direction === "request" && event.method === method,
    );
    if (matches.length >= (options.count ?? 1)) return matches;
    if (Date.now() > deadline) {
      throw new Error(
        `testkit drill: timed out waiting for ${method} request (saw ${matches.length}) in ${path}`,
      );
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
}

export async function shutdownPhase(
  phase: EnginePhase,
  timeoutMs = 20_000,
): Promise<void> {
  if (phase.socket.updates.some((update) => update.update === "Exited")) {
    phase.socket.close();
    await phase.process.waitForExit(timeoutMs).catch(() => null);
    return;
  }
  try {
    phase.socket.send({ cmd: "Shutdown" });
    await phase.socket.waitForUpdate("Exited", { timeoutMs });
  } catch {
    // Fall through to group termination; the caller can still inspect state.
  }
  phase.socket.close();
  await phase.process.waitForExit(timeoutMs).catch(() => null);
  await phase.process.terminate();
}

/** Simulate a crash: SIGKILL the whole process group without a Shutdown. */
export async function crashPhase(phase: EnginePhase): Promise<void> {
  phase.socket.close();
  phase.process.killGroup("SIGKILL");
  await phase.process.waitForExit(10_000).catch(() => null);
  // The sidecar shares the group; make sure no member survives before restart.
  for (let attempt = 0; attempt < 100 && phase.process.groupAlive; attempt += 1) {
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  if (phase.process.groupAlive) {
    phase.process.killGroup("SIGKILL");
  }
}

export type ExternalStateCapture = {
  /** External per-root state directory (`roots/<key>`). */
  stateDir: string;
  /** External state DB, when this layout uses one. */
  dbPath: string | null;
  /** Backing-cache tree (placeholder bytes and conversion marker). */
  backing: FsObservation | null;
  /** Canonical destination recorded in the `root` marker, normalized. */
  rootMarker: string | null;
  /** Direction-aware `.layout-converted` marker contents. */
  layoutMarker: string | null;
};

export type CapturedState = {
  db: LogicalDbDump | null;
  fs: FsObservation;
  dbPath: string | null;
  external: ExternalStateCapture | null;
};

/**
 * Capture the external per-root layout: DB selection, backing bytes, and the
 * root/layout markers. Placeholder rollback drills must compare this surface;
 * the sync root itself is empty while the mount is down.
 */
export async function captureExternalState(
  workspace: IsolatedWorkspace,
  root: string,
  normalizer: ObservationNormalizer,
): Promise<ExternalStateCapture | null> {
  const stateDir = engineStateDir(root, workspace.xdgData);
  if (!existsSync(stateDir)) return null;
  const backingDir = join(stateDir, "backing");
  const dbPath = externalStateDb(root, workspace.xdgData);
  const rootMarkerPath = join(stateDir, "root");
  const layoutMarkerPath = join(backingDir, ".layout-converted");
  return {
    stateDir,
    dbPath: existsSync(dbPath) ? dbPath : null,
    backing: existsSync(backingDir)
      ? await hashFilesystemTree(backingDir, { normalizer })
      : null,
    rootMarker: existsSync(rootMarkerPath)
      ? (normalizer.normalizeValue(
          readFileSync(rootMarkerPath, "utf8").trim(),
          ["root"],
        ) as string)
      : null,
    layoutMarker: existsSync(layoutMarkerPath)
      ? readFileSync(layoutMarkerPath, "utf8").trim()
      : null,
  };
}

/** Capture the logical DB, filesystem, and external layout of one root. */
export async function captureState(
  workspace: IsolatedWorkspace,
  options: { dbPath?: string; fsRoot?: string; redactWorkspace?: boolean } = {},
): Promise<CapturedState> {
  const root = options.fsRoot ?? workspace.root;
  const candidates = options.dbPath
    ? [options.dbPath]
    : stateDbCandidates(root, workspace.xdgData);
  const dbPath = candidates.find((candidate) => existsSync(candidate)) ?? null;
  const normalizer = new ObservationNormalizer({
    workspaceDir: workspace.dir,
    root: canonicalRoot(root),
    stateDir: join(workspace.xdgData, "proton-drive-sync"),
    home: workspace.home,
    tmpDir: workspace.tmpDir,
  });
  return {
    db: dbPath ? await dumpLogicalDb(dbPath, normalizer) : null,
    fs: await hashFilesystemTree(root, {
      normalizer,
      exclude: [".pds", ".pds-vfs-backing"],
    }),
    dbPath,
    external: await captureExternalState(workspace, root, normalizer),
  };
}

/** Mountpoints attached to a root (or any copied root below it). */
export function rootMounts(root: string): string[] {
  return mountsUnder(root);
}

/**
 * Fold a stopped engine's WAL back into its state DB. Test-only helper used to
 * distinguish a schema/compatibility failure from the separate legacy-adoption
 * WAL truncation bug: a checkpointed root must resume everywhere.
 */
export function checkpointStateDb(root: string, xdgData: string): string | null {
  const dbPath =
    stateDbCandidates(root, xdgData).find((candidate) => existsSync(candidate)) ?? null;
  if (!dbPath) return null;
  const db = new Database(dbPath);
  try {
    db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
  } finally {
    db.close();
  }
  return dbPath;
}

export function captureFrom(workspace: IsolatedWorkspace): ScenarioCapture {
  return {
    dbPath: inRootStateDb(workspace.root),
    dbPathFallbacks: [externalStateDb(workspace.root, workspace.xdgData)],
    fsRoot: workspace.root,
    fsExclude: [".pds", ".pds-vfs-backing"],
  };
}

/**
 * Copy a sync root and its per-root external state into a fresh root path.
 *
 * The destination root gets a fresh external state directory keyed by its own
 * canonical path, so the two copies are isolated: running the other engine on
 * one cannot touch the other. The engine rewrites the `root` marker on open.
 * The advisory lock file is intentionally not copied (it is process-scoped).
 */
export function copyRootWithState(
  workspace: IsolatedWorkspace,
  destinationRoot: string,
): { destinationRoot: string; copiedExternalState: boolean } {
  const sourceRoot = canonicalRoot(workspace.root);
  const sourceStateDir = engineStateDir(sourceRoot, workspace.xdgData);
  if (existsSync(destinationRoot)) {
    rmSync(destinationRoot, { recursive: true, force: true, maxRetries: 3 });
  }
  mkdirSync(destinationRoot, { recursive: true });
  cpSync(sourceRoot, destinationRoot, {
    recursive: true,
    preserveTimestamps: true,
    force: true,
  });
  const canonicalDestination = canonicalRoot(destinationRoot);
  const destinationStateDir = engineStateDir(canonicalDestination, workspace.xdgData);
  let copiedExternalState = false;
  if (existsSync(sourceStateDir)) {
    mkdirSync(destinationStateDir, { recursive: true });
    cpSync(sourceStateDir, destinationStateDir, {
      recursive: true,
      preserveTimestamps: true,
      force: true,
    });
    // The lock belongs to a process, never to a copied root snapshot.
    try {
      rmSync(join(destinationStateDir, "engine.lock"), { force: true });
    } catch {
      // Best effort; a fresh inode is enough for the next process.
    }
    writeFileSync(join(destinationStateDir, "root"), canonicalDestination);
    copiedExternalState = true;
  }
  return { destinationRoot: canonicalDestination, copiedExternalState };
}

/**
 * Wrapper executable that chooses the engine through `PDS_ENGINE_BIN`, the
 * production selection mechanism. Tests pass `PDS_ENGINE_BIN` in the engine
 * environment, so a missing or ignored override fails the phase.
 */
export function createEngineSelector(workspace: IsolatedWorkspace): string {
  const path = workspace.file("engine-selector.sh");
  writeFileSync(
    path,
    [
      "#!/bin/sh",
      "set -eu",
      ': "${PDS_ENGINE_BIN:?PDS_ENGINE_BIN must name the engine binary}"',
      'exec "$PDS_ENGINE_BIN" "$@"',
      "",
    ].join("\n"),
  );
  chmodSync(path, 0o755);
  return path;
}

/** Wait for the auth gate release and the engine-started boundary. */
export async function waitForReady(
  ctx: Pick<ScenarioContext, "socket" | "workspace">,
  setup: FakeSidecarSetup,
  options: { timeoutMs?: number } = {},
): Promise<"started" | "mount-unavailable"> {
  const timeoutMs = options.timeoutMs ?? 30_000;
  releaseAuth(setup);
  const update = await ctx.socket.waitFor(
    (candidate) =>
      candidate.update === "EngineStarted" ||
      candidate.update === "MountUnavailable" ||
      candidate.update === "Failed",
    { timeoutMs },
  );
  if (update.update === "EngineStarted") return "started";
  if (update.update === "MountUnavailable") return "mount-unavailable";
  throw new Error(`testkit drill: engine failed before starting: ${JSON.stringify(update)}`);
}
