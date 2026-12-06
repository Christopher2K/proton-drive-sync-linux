import { createHash } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import {
  captureState,
  checkpointStateDb,
  copyRootWithState,
  createEngineSelector,
  prepareFakeSidecar,
  releaseAuth,
  requestMethodsSince,
  rootMounts,
  shutdownPhase,
  startEnginePhase,
  waitForStatus,
  type CapturedState,
  type ExternalStateCapture,
  type FakeSidecarSetup,
} from "./drill.ts";
import { engineStateDir } from "./layout.ts";
import type { FsObservation, LogicalDbDump } from "./observe.ts";
import { DEFAULT_ROOT, type FakeNode } from "./sidecar/script.ts";
import { IsolatedWorkspace } from "./workspace.ts";

/**
 * Bidirectional cross-engine resume / rollback drill.
 *
 * The engines are always launched through an `exec "$PDS_ENGINE_BIN" "$@"`
 * selector, so every phase exercises the production binary-selection
 * mechanism. Roots are copied together with their external per-root state and
 * re-keyed for the destination path. A resume phase fails when the engine
 * issues any `drive.download`: the state and bytes on disk must be reused.
 */

export type DrillEngine = {
  label: string;
  binary: string;
};

export type DrillFile = {
  uid: string;
  name: string;
  content: string;
};

export type PhaseState = {
  db: LogicalDbDump | null;
  fs: FsObservation;
  external: ExternalStateCapture | null;
};

export type ResumePhaseReport = {
  engine: string;
  root: string;
  downloads: string[];
  noReDownload: boolean;
  dbEqual: boolean;
  fsEqual: boolean;
  /** Backing bytes and external markers survived the engine transition. */
  externalEqual: boolean;
  /** Real FUSE mounts observed while the phase ran (placeholder evidence). */
  mountsDuring: string[];
  /** Mounts still attached immediately after the phase shut down. */
  mountsAfterShutdown: string[];
  before: PhaseState;
  after: PhaseState;
};

export type RollbackDrillReport = {
  seedDownloads: string[];
  seedMountsDuring: string[];
  phases: ResumePhaseReport[];
  copiedExternalState: boolean[];
  cleanup: {
    workspaceRemoved: boolean;
    childrenReaped: boolean;
    mountsLeft: string[];
  };
};

type Row = Record<string, unknown>;

function strip(row: Row, keys: string[]): Row {
  const copy: Row = { ...row };
  for (const key of keys) delete copy[key];
  return copy;
}

function sorted(rows: Row[], key: (row: Row) => string): Row[] {
  return [...rows].sort((left, right) => key(left).localeCompare(key(right)));
}

/** Internal rowids and wall-clock bookkeeping are not logical state. */
export function logicalDb(db: LogicalDbDump | null): Record<string, Row[]> {
  if (!db) return {};
  const out: Record<string, Row[]> = {};
  for (const table of db.tables) {
    const rows = table.rows.map((row) => {
      switch (table.name) {
        case "nodes":
          return strip(row, ["__rowid", "mtime"]);
        case "transfers":
          return strip(row, ["__rowid", "updated_at"]);
        case "tombstones":
          return strip(row, ["__rowid", "deleted_at"]);
        default:
          return strip(row, ["__rowid"]);
      }
    });
    out[table.name] = sorted(rows, (row) => {
      if (table.name === "nodes" || table.name === "tombstones") {
        return String(row.local_path ?? "");
      }
      if (table.name === "meta") return String(row.key ?? "");
      if (table.name === "transfers") return String(row.transfer_id ?? "");
      if (table.name === "event_cursor") return String(row.scope_id ?? "");
      return JSON.stringify(row);
    });
  }
  return out;
}

export function logicalFs(fs: FsObservation): unknown {
  return fs.entries.map((entry) => ({
    path: entry.path,
    type: entry.type,
    mode: entry.mode,
    size: entry.size,
    sha256: entry.sha256,
  }));
}

export function logicalExternal(external: ExternalStateCapture | null): unknown {
  if (!external) return null;
  return {
    backing: external.backing?.entries ?? null,
    rootMarker: external.rootMarker,
    layoutMarker: external.layoutMarker,
  };
}

export function stateEqual(left: PhaseState, right: PhaseState): {
  dbEqual: boolean;
  fsEqual: boolean;
  externalEqual: boolean;
} {
  return {
    dbEqual:
      JSON.stringify(logicalDb(left.db)) === JSON.stringify(logicalDb(right.db)),
    fsEqual: JSON.stringify(logicalFs(left.fs)) === JSON.stringify(logicalFs(right.fs)),
    externalEqual:
      JSON.stringify(logicalExternal(left.external)) ===
      JSON.stringify(logicalExternal(right.external)),
  };
}

function fakeNode(file: DrillFile): FakeNode {
  return {
    uid: file.uid,
    parentUid: "root",
    name: file.name,
    type: "file",
    size: Buffer.byteLength(file.content),
    mtime: 1_700_000_000,
    sha1: createHash("sha1").update(file.content).digest("hex"),
    treeEventScopeId: "scope-main",
  };
}

export function drillSidecarScript(files: DrillFile[]) {
  const contents: Record<string, string> = {};
  for (const file of files) contents[file.uid] = file.content;
  return {
    root: { ...DEFAULT_ROOT },
    children: { root: files.map(fakeNode) },
    methods: {
      "drive.download": [
        {
          downloadContents: contents,
          result: { transferId: "download-resume" },
          after: [
            {
              method: "transfer.done",
              params: { transferId: "download-resume" },
            },
          ],
        },
      ],
    },
  };
}

/**
 * Hydrate placeholder files through the real mount and prove the bytes landed
 * in the external backing cache. A missing mount is a hard prerequisite
 * failure, never a silent skipped phase.
 */
export async function hydrateThroughMount(
  workspace: IsolatedWorkspace,
  root: string,
  files: DrillFile[],
): Promise<void> {
  const mounts = rootMounts(root);
  if (mounts.length === 0) {
    throw new Error(
      "testkit placeholder drill: PREREQUISITE UNMET — the sync root is not a live FUSE mount; " +
        "real placeholder hydration requires /dev/fuse and setuid fusermount3 on native disk",
    );
  }
  const backingDir = join(engineStateDir(root, workspace.xdgData), "backing");
  for (const file of files) {
    const path = join(root, file.name);
    const content = readFileSync(path, "utf8");
    if (content !== file.content) {
      throw new Error(
        `testkit placeholder drill: ${file.name} hydrated ${JSON.stringify(content)}, ` +
          `expected ${JSON.stringify(file.content)}`,
      );
    }
    const backingPath = join(backingDir, file.name);
    if (!existsSync(backingPath) || readFileSync(backingPath, "utf8") !== file.content) {
      throw new Error(
        `testkit placeholder drill: ${file.name} was not installed in the backing cache at ${backingPath}`,
      );
    }
  }
}

function hydrateInteraction(
  workspace: IsolatedWorkspace,
  root: string,
  mode: "mirror" | "placeholders" | null,
  files: DrillFile[],
  hydrate: string[] | undefined,
): (() => Promise<void>) | undefined {
  if (mode !== "placeholders" || !hydrate || hydrate.length === 0) return undefined;
  const selected = files.filter((file) => hydrate.includes(file.name));
  return () => hydrateThroughMount(workspace, root, selected);
}

async function prime(
  workspace: IsolatedWorkspace,
  root: string,
  engine: DrillEngine,
  setup: FakeSidecarSetup,
  expectedSynced: number,
  selector: string,
  interact?: () => Promise<void>,
): Promise<{
  state: CapturedState;
  methods: string[];
  mountsDuring: string[];
  mountsAfterShutdown: string[];
}> {
  const phase = await startEnginePhase(
    workspace,
    {
      binary: selector,
      label: `prime:${engine.label}`,
      env: { ...(setup.env ?? {}), PDS_ENGINE_BIN: engine.binary },
    },
    { transcriptPath: setup.transcriptPath, root, socketName: `prime-${engine.label}` },
  );
  let mountsDuring: string[] = [];
  try {
    releaseAuth(setup);
    await waitForStatus(
      phase.socket,
      (status) => Number(status.synced_nodes ?? 0) >= expectedSynced,
      60_000,
    );
    mountsDuring = rootMounts(root);
    await interact?.();
  } finally {
    await shutdownPhase(phase);
  }
  return {
    state: await captureState(workspace, { fsRoot: root }),
    methods: requestMethodsSince(setup.transcriptPath, phase.transcriptOffset),
    mountsDuring,
    mountsAfterShutdown: rootMounts(root),
  };
}

async function resume(
  workspace: IsolatedWorkspace,
  root: string,
  engine: DrillEngine,
  setup: FakeSidecarSetup,
  expectedSynced: number,
  selector: string,
): Promise<ResumePhaseReport> {
  const before = await captureState(workspace, { fsRoot: root });
  const phase = await startEnginePhase(
    workspace,
    {
      binary: selector,
      label: `resume:${engine.label}`,
      env: { ...(setup.env ?? {}), PDS_ENGINE_BIN: engine.binary },
    },
    { transcriptPath: setup.transcriptPath, root, socketName: `resume-${engine.label}` },
  );
  let mountsDuring: string[] = [];
  try {
    releaseAuth(setup);
    await waitForStatus(
      phase.socket,
      (status) => Number(status.synced_nodes ?? 0) >= expectedSynced,
      60_000,
    );
    mountsDuring = rootMounts(root);
  } finally {
    await shutdownPhase(phase);
  }
  const mountsAfterShutdown = rootMounts(root);
  const methods = requestMethodsSince(setup.transcriptPath, phase.transcriptOffset);
  const downloads = methods.filter((method) => method === "drive.download");
  const after = await captureState(workspace, { fsRoot: root });
  const { dbEqual, fsEqual, externalEqual } = stateEqual(before, after);
  return {
    engine: engine.label,
    root,
    downloads,
    noReDownload: downloads.length === 0,
    dbEqual,
    fsEqual,
    externalEqual,
    mountsDuring,
    mountsAfterShutdown,
    before: { db: before.db, fs: before.fs, external: before.external },
    after: { db: after.db, fs: after.fs, external: after.external },
  };
}

export type RollbackDrillOptions = {
  label?: string;
  files: DrillFile[];
  mode?: "mirror" | "placeholders" | null;
  seed: DrillEngine;
  second: DrillEngine;
  third: DrillEngine;
  /** Placeholder files to hydrate through the real mount in the seed phase. */
  hydrate?: string[];
  /** Fold a stopped seed WAL into the DB before copying (diagnostic variant). */
  checkpointBeforeCopy?: boolean;
};

/**
 * Resume the same isolated root with each engine in order. This is the direct
 * cross-engine open/resume check (no copies): every engine after the seed must
 * reuse the persisted state and bytes.
 */
export async function runCrossEngineResume(options: {
  label?: string;
  files: DrillFile[];
  mode?: "mirror" | "placeholders" | null;
  engines: DrillEngine[];
  hydrate?: string[];
  checkpointBeforeResume?: boolean;
}): Promise<{
  seedDownloads: string[];
  phases: ResumePhaseReport[];
  seedMountsDuring: string[];
  cleanup: { workspaceRemoved: boolean; childrenReaped: boolean; mountsLeft: string[] };
}> {
  const workspace = await IsolatedWorkspace.create(options.label ?? "w6-resume");
  const mode = options.mode === undefined ? "mirror" : options.mode;
  try {
    const setup = prepareFakeSidecar(workspace, drillSidecarScript(options.files), { mode });
    const selector = createEngineSelector(workspace);
    const [seed, ...resumers] = options.engines;
    if (!seed) throw new Error("testkit rollback: at least one engine is required");
    const seeded = await prime(
      workspace,
      workspace.root,
      seed,
      setup,
      options.files.length,
      selector,
      hydrateInteraction(workspace, workspace.root, mode, options.files, options.hydrate),
    );
    const seedDownloads = seeded.methods.filter((method) => method === "drive.download");
    if (options.checkpointBeforeResume) {
      checkpointStateDb(workspace.root, workspace.xdgData);
    }
    const phases: ResumePhaseReport[] = [];
    for (const engine of resumers) {
      phases.push(
        await resume(workspace, workspace.root, engine, setup, options.files.length, selector),
      );
    }
    const cleanup = await workspace.cleanup();
    return {
      seedDownloads,
      phases,
      seedMountsDuring: seeded.mountsDuring,
      cleanup: {
        workspaceRemoved: cleanup.workspaceRemoved,
        childrenReaped: cleanup.childrenReaped,
        mountsLeft: cleanup.mountsLeft,
      },
    };
  } catch (error) {
    await workspace.cleanup().catch(() => null);
    throw error;
  }
}

/**
 * Seed one root, copy it for the second engine, then copy that result for the
 * third (rollback) engine. Every transition must reuse state and bytes.
 */
export async function runRollbackDrill(
  options: RollbackDrillOptions,
): Promise<RollbackDrillReport> {
  const workspace = await IsolatedWorkspace.create(options.label ?? "w6-rollback");
  const mode = options.mode === undefined ? "mirror" : options.mode;
  try {
    const setup = prepareFakeSidecar(workspace, drillSidecarScript(options.files), {
      mode,
    });
    const selector = createEngineSelector(workspace);
    const phases: ResumePhaseReport[] = [];
    const copiedExternalState: boolean[] = [];

    const seeded = await prime(
      workspace,
      workspace.root,
      options.seed,
      setup,
      options.files.length,
      selector,
      hydrateInteraction(workspace, workspace.root, mode, options.files, options.hydrate),
    );
    const seedDownloads = seeded.methods.filter((method) => method === "drive.download");
    if (options.checkpointBeforeCopy) checkpointStateDb(workspace.root, workspace.xdgData);

    const secondRoot = join(workspace.dir, "copies", "second", "root");
    copiedExternalState.push(
      copyRootWithState(workspace, secondRoot).copiedExternalState,
    );
    phases.push(
      await resume(workspace, secondRoot, options.second, setup, options.files.length, selector),
    );

    const thirdRoot = join(workspace.dir, "copies", "third", "root");
    // Roll back from the *second* engine's result, not the seed snapshot.
    copiedExternalState.push(
      copyRootBetween(workspace, secondRoot, thirdRoot).copiedExternalState,
    );
    phases.push(
      await resume(workspace, thirdRoot, options.third, setup, options.files.length, selector),
    );

    const cleanup = await workspace.cleanup();
    return {
      seedDownloads,
      seedMountsDuring: seeded.mountsDuring,
      phases,
      copiedExternalState,
      cleanup: {
        workspaceRemoved: cleanup.workspaceRemoved,
        childrenReaped: cleanup.childrenReaped,
        mountsLeft: cleanup.mountsLeft,
      },
    };
  } catch (error) {
    await workspace.cleanup().catch(() => null);
    throw error;
  }
}

/**
 * Placeholder-mode cross-engine resume on one root. The seed hydrates every
 * remote file through the real mount (populating `backing/`), then each engine
 * must reuse the external DB, backing bytes, and markers without a download.
 */
export async function runPlaceholderCrossEngineResume(options: {
  label?: string;
  files: DrillFile[];
  engines: DrillEngine[];
}): Promise<Awaited<ReturnType<typeof runCrossEngineResume>>> {
  return runCrossEngineResume({
    label: options.label ?? "w6-placeholder-resume",
    files: options.files,
    mode: "placeholders",
    engines: options.engines,
    hydrate: options.files.map((file) => file.name),
  });
}

/**
 * Placeholder-mode bidirectional copied-root rollback. Each copy includes the
 * external per-root state (`state.db`, `backing/`, `root` marker), so a
 * rollback engine must serve the same placeholders and backing bytes without a
 * re-download or rehydration.
 */
export async function runPlaceholderRollbackDrill(options: {
  label?: string;
  files: DrillFile[];
  seed: DrillEngine;
  second: DrillEngine;
  third: DrillEngine;
}): Promise<RollbackDrillReport> {
  return runRollbackDrill({
    label: options.label ?? "w6-placeholder-rollback",
    files: options.files,
    mode: "placeholders",
    seed: options.seed,
    second: options.second,
    third: options.third,
    hydrate: options.files.map((file) => file.name),
  });
}

/** Copy an arbitrary source root (with its external state) to a destination. */
export function copyRootBetween(
  workspace: IsolatedWorkspace,
  sourceRoot: string,
  destinationRoot: string,
): { destinationRoot: string; copiedExternalState: boolean } {
  // `copyRootWithState` is keyed off `workspace.root`; view the source through
  // a lightweight proxy instead of mutating the shared workspace.
  const proxy = Object.create(workspace) as IsolatedWorkspace;
  Object.defineProperty(proxy, "root", { value: sourceRoot, configurable: true });
  return copyRootWithState(proxy, destinationRoot);
}
