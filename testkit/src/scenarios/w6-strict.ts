import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readFileSync,
  utimesSync,
  writeFileSync,
} from "node:fs";
import { dirname, join } from "node:path";
import { externalStateDb, inRootStateDb, stateDbCandidates } from "../layout.ts";
import type { ScenarioDefinition } from "../scenario.ts";
import { prepareFakeSidecar, releaseAuth } from "../drill.ts";
import {
  DEFAULT_ROOT,
  type FakeNode,
  type FakeRule,
} from "../sidecar/script.ts";
import type { EngineSocket } from "../socket.ts";
import type { IsolatedWorkspace } from "../workspace.ts";

/**
 * Deterministic strict-observation scenarios for the W6 gate.
 *
 * These deliberately keep their whole capture window (no `resetCapture`) so
 * the socket payloads, not just the final DB/FS state, participate in
 * `compareObservations`. Fixtures are pinned where the runtime would otherwise
 * inject wall-clock values (local file mtimes), and both engine-internal
 * directories are created up front so startup reserved-name reporting is
 * deterministic instead of depending on which engine materializes the backing
 * dir first.
 *
 * The local-upload window is intentionally **not** compared with a single
 * global order: Go's Activity pump and the Inbox/Status projection pumps are
 * independent schedulers, so the relative position of `Activity` versus
 * `Inbox`/`Status` is not stable (the same caveat the Rust runtime's own unit
 * test records). `w6-strict-local.test.ts` compares the two streams
 * separately, preserving order inside each stream and all payloads.
 */

const MIRROR_ENV = "mirror" as const;

function fakeFile(uid: string, name: string, content: string): FakeNode {
  return {
    uid,
    parentUid: "root",
    name,
    type: "file",
    size: Buffer.byteLength(content),
    mtime: 1_700_000_000,
    sha1: createHash("sha1").update(content).digest("hex"),
    treeEventScopeId: "scope-main",
  };
}

function uploadRule(transferId: string, nodeUid: string | null): FakeRule {
  return {
    result: { transferId },
    after: [
      {
        method: "transfer.done",
        params: { transferId, ...(nodeUid === null ? {} : { nodeUid }) },
      },
    ],
  };
}

function captureFor(workspace: IsolatedWorkspace, transcriptPath: string) {
  return {
    dbPath: inRootStateDb(workspace.root),
    dbPathFallbacks: [externalStateDb(workspace.root, workspace.xdgData)],
    fsRoot: workspace.root,
    fsExclude: [".pds", ".pds-vfs-backing"],
    sidecarTranscript: transcriptPath,
  };
}

function prepare(
  workspace: IsolatedWorkspace,
  script: Parameters<typeof prepareFakeSidecar>[1],
  mode: "mirror" | "placeholders" | null,
) {
  const setup = prepareFakeSidecar(workspace, script, { mode });
  return { env: setup.env, capture: captureFor(workspace, setup.transcriptPath), setup };
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Wait until the fake-sidecar transcript shows a request for `method`.
 * `drive.events.start` is emitted after initial sync; the live watcher attaches
 * right after it, so local writes are debounced watcher events rather than
 * first-run scan leftovers.
 */
async function waitForSidecarRequest(
  transcriptPath: string,
  method: string,
  timeoutMs = 30_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (existsSync(transcriptPath)) {
      for (const line of readFileSync(transcriptPath, "utf8").split("\n")) {
        if (line.trim() === "") continue;
        try {
          const event = JSON.parse(line) as { direction?: string; method?: string };
          if (event.direction === "request" && event.method === method) return;
        } catch {
          // Partial line while the sidecar writes; retry.
        }
      }
    }
    if (Date.now() > deadline) {
      throw new Error(`w6-strict: ${method} was never requested`);
    }
    await sleep(25);
  }
}

async function waitForWatcherReady(transcriptPath: string): Promise<void> {
  await waitForSidecarRequest(transcriptPath, "drive.events.start");
  await sleep(500);
}

function latestStatus(socket: EngineSocket): Record<string, unknown> | null {
  for (let index = socket.updates.length - 1; index >= 0; index -= 1) {
    const update = socket.updates[index];
    if (update.update === "Status") return update;
  }
  return null;
}

async function waitForStatus(
  socket: EngineSocket,
  predicate: (status: Record<string, unknown>) => boolean,
  timeoutMs = 30_000,
): Promise<Record<string, unknown>> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const status = latestStatus(socket);
    if (status && predicate(status)) return status;
    if (Date.now() > deadline) {
      throw new Error(`w6-strict: status predicate not met: ${JSON.stringify(status)}`);
    }
    await sleep(25);
  }
}

async function waitStarted(socket: EngineSocket): Promise<void> {
  await socket.waitFor(
    (update) => update.update === "EngineStarted" || update.update === "Failed",
    { timeoutMs: 30_000 },
  );
  const failed = socket.updates.find((update) => update.update === "Failed");
  if (failed) throw new Error(`w6-strict: engine failed before starting: ${JSON.stringify(failed)}`);
}

/**
 * Pre-create both engine-internal directories. Go's layout conversion
 * materializes `.pds-vfs-backing` even for a plain mirror root while Rust does
 * not, so an unprimed root would report a different number of reserved-name
 * skips. Creating both makes the reserved-name behavior, not incidental dir
 * creation, the strict subject.
 */
function primeInternalDirs(workspace: IsolatedWorkspace): void {
  mkdirSync(join(workspace.root, ".pds"), { recursive: true });
  mkdirSync(join(workspace.root, ".pds-vfs-backing"), { recursive: true });
}

function writeFixedMtime(path: string, content: string, mtime: number): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, content);
  utimesSync(path, mtime, mtime);
}

/**
 * First launch without `PDS_SYNC_MODE`. Both engines must resolve the
 * placeholder default and use the external state layout. This window has no
 * local writes; lifecycle order and every projection payload are deterministic,
 * while independent Activity/Inbox/Status pumps are compared per stream. A host
 * without FUSE reports the same MountUnavailable notice on both engines.
 */
export const strictFirstRunStartupScenario: ScenarioDefinition = {
  name: "w6-strict-first-run-startup",
  prepare(workspace) {
    return prepare(workspace, { root: { ...DEFAULT_ROOT }, children: { root: [] } }, null);
  },
  async run({ workspace, socket }) {
    const setup = prepareFakeSidecar(
      workspace,
      { root: { ...DEFAULT_ROOT }, children: { root: [] } },
      { mode: null },
    );
    releaseAuth(setup);
    await waitStarted(socket);
    await waitForStatus(socket, (status) => status.state === "running");
    await sleep(250);
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited", { timeoutMs: 15_000 }).catch(() => null);
  },
};

/**
 * Mirror first launch with both internal directories already present. The
 * reserved-name skips, Inbox, Status, and lifecycle boundary are asserted with
 * exact per-stream ordering and payloads.
 */
export const strictMirrorStartupScenario: ScenarioDefinition = {
  name: "w6-strict-mirror-startup",
  prepare(workspace) {
    primeInternalDirs(workspace);
    return prepare(
      workspace,
      { root: { ...DEFAULT_ROOT }, children: { root: [] } },
      MIRROR_ENV,
    );
  },
  async run({ workspace, socket }) {
    primeInternalDirs(workspace);
    const setup = prepareFakeSidecar(
      workspace,
      { root: { ...DEFAULT_ROOT }, children: { root: [] } },
      { mode: MIRROR_ENV },
    );
    releaseAuth(setup);
    await waitStarted(socket);
    await waitForStatus(socket, (status) => status.state === "running");
    await sleep(250);
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited", { timeoutMs: 15_000 }).catch(() => null);
  },
};

/**
 * A local-only file with a pinned mtime uploads once. The upload is written
 * after startup settles and the capture window is reset, so the observation
 * covers only the transfer window. Exact cross-pump interleaving is not strict
 * (see the file comment); the payload streams are.
 */
export const strictLocalUploadScenario: ScenarioDefinition = {
  name: "w6-strict-local-upload",
  prepare(workspace) {
    primeInternalDirs(workspace);
    return prepare(
      workspace,
      {
        root: { ...DEFAULT_ROOT },
        children: { root: [] },
        methods: { "drive.upload": [uploadRule("upload-fixed", "node-fixed")] },
      },
      MIRROR_ENV,
    );
  },
  async run({ workspace, socket }) {
    primeInternalDirs(workspace);
    const setup = prepareFakeSidecar(
      workspace,
      {
        root: { ...DEFAULT_ROOT },
        children: { root: [] },
        methods: { "drive.upload": [uploadRule("upload-fixed", "node-fixed")] },
      },
      { mode: MIRROR_ENV },
    );
    releaseAuth(setup);
    await waitStarted(socket);
    await waitForWatcherReady(setup.transcriptPath);

    socket.resetCapture();
    writeFixedMtime(join(workspace.root, "fixed.txt"), "local fixed", 1_700_000_123);
    await waitForStatus(socket, (status) => Number(status.synced_nodes ?? 0) === 1);
    await sleep(300);
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited", { timeoutMs: 15_000 }).catch(() => null);
  },
};

/**
 * A non-retryable upload failure surfaces as one `UploadErrored` activity and
 * an errored row. The file is written after startup and the capture window is
 * reset, so this covers only the transfer-failure window.
 */
export const strictUploadErrorScenario: ScenarioDefinition = {
  name: "w6-strict-upload-error",
  prepare(workspace) {
    primeInternalDirs(workspace);
    return prepare(
      workspace,
      {
        root: { ...DEFAULT_ROOT },
        children: { root: [] },
        methods: {
          "drive.upload": [
            {
              result: { transferId: "upload-fail" },
              after: [
                {
                  method: "transfer.error",
                  params: {
                    transferId: "upload-fail",
                    code: 1099,
                    message: "fatal",
                    retryable: false,
                  },
                },
              ],
            },
          ],
        },
      },
      MIRROR_ENV,
    );
  },
  async run({ workspace, socket }) {
    primeInternalDirs(workspace);
    const setup = prepareFakeSidecar(
      workspace,
      {
        root: { ...DEFAULT_ROOT },
        children: { root: [] },
        methods: {
          "drive.upload": [
            {
              result: { transferId: "upload-fail" },
              after: [
                {
                  method: "transfer.error",
                  params: {
                    transferId: "upload-fail",
                    code: 1099,
                    message: "fatal",
                    retryable: false,
                  },
                },
              ],
            },
          ],
        },
      },
      { mode: MIRROR_ENV },
    );
    releaseAuth(setup);
    await waitStarted(socket);
    await waitForWatcherReady(setup.transcriptPath);

    socket.resetCapture();
    writeFixedMtime(join(workspace.root, "doomed.txt"), "will fail", 1_700_000_124);
    await waitForStatus(socket, (status) => Number(status.errored_nodes ?? 0) === 1);
    await sleep(250);
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited", { timeoutMs: 15_000 }).catch(() => null);
  },
};

/**
 * Seed a pre-0.3 mirror state DB at the legacy in-root location. The schema
 * matches `fixtures/state/schema.json` (and `w3-local` recovery) exactly; it
 * intentionally has no `sync_mode` key so adoption exercises the legacy
 * mirror default.
 */
function seedLegacyMirrorDb(workspace: IsolatedWorkspace): void {
  const dbPath = inRootStateDb(workspace.root);
  mkdirSync(dirname(dbPath), { recursive: true });
  const db = new Database(dbPath);
  try {
    db.exec(`
      CREATE TABLE nodes (
        local_path TEXT PRIMARY KEY, node_uid TEXT NOT NULL UNIQUE,
        parent_uid TEXT, name TEXT NOT NULL,
        kind TEXT NOT NULL CHECK (kind IN ('file','folder')),
        size INTEGER, sha1 TEXT, mtime INTEGER, mode INTEGER,
        sync_state TEXT NOT NULL CHECK (sync_state IN ('synced','dirty','uploading','downloading')),
        pinned INTEGER NOT NULL DEFAULT 0, synced_sha1 TEXT,
        retry_count INTEGER NOT NULL DEFAULT 0, last_error TEXT,
        remote_conflicted INTEGER NOT NULL DEFAULT 0
      );
      CREATE TABLE tombstones (
        local_path TEXT PRIMARY KEY, node_uid TEXT NOT NULL, deleted_at INTEGER NOT NULL
      );
      CREATE TABLE transfers (
        transfer_id TEXT PRIMARY KEY,
        kind TEXT NOT NULL CHECK (kind IN ('upload','download')),
        local_path TEXT, node_uid TEXT, bytes INTEGER NOT NULL DEFAULT 0,
        total INTEGER, state TEXT NOT NULL, error TEXT, updated_at INTEGER NOT NULL
      );
      CREATE TABLE event_cursor (scope_id TEXT PRIMARY KEY, event_id TEXT NOT NULL);
      CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
    `);
    db.query("INSERT INTO meta (key, value) VALUES (?, ?), (?, ?), (?, ?)").run(
      "root_uid",
      "root",
      "initial_sync_done",
      "1",
      "materialized_for_mirror",
      "1",
    );
  } finally {
    db.close();
  }
}

/**
 * Legacy in-root DB adoption. Both engines must adopt it into the external
 * `roots/<key>/` layout, emit `LayoutMigrated` before `EngineStarted`, and
 * project `lifecycle.layout_migrated = true` in a Hello Snapshot. The capture
 * window is reset to the adoption Snapshot so the periodic Status pump cannot
 * make the strict comparison timing-dependent; the lifecycle ordering is
 * asserted explicitly before the reset.
 */
export const strictLegacyAdoptionScenario: ScenarioDefinition = {
  name: "w6-strict-legacy-adoption",
  prepare(workspace) {
    seedLegacyMirrorDb(workspace);
    return prepare(workspace, { root: { ...DEFAULT_ROOT }, children: { root: [] } }, null);
  },
  async run({ workspace, socket, engine }) {
    const setup = prepareFakeSidecar(
      workspace,
      { root: { ...DEFAULT_ROOT }, children: { root: [] } },
      { mode: null },
    );
    releaseAuth(setup);
    await waitStarted(socket);

    const layoutIndex = socket.updates.findIndex((update) => update.update === "LayoutMigrated");
    const startedIndex = socket.updates.findIndex((update) => update.update === "EngineStarted");
    if (layoutIndex < 0) throw new Error("w6-strict-adoption: no LayoutMigrated update");
    if (socket.updates.filter((update) => update.update === "LayoutMigrated").length !== 1) {
      throw new Error("w6-strict-adoption: LayoutMigrated was emitted more than once");
    }
    if (!(layoutIndex < startedIndex)) {
      throw new Error(
        `w6-strict-adoption: LayoutMigrated (#${layoutIndex}) did not precede EngineStarted (#${startedIndex})`,
      );
    }
    if (!existsSync(externalStateDb(workspace.root, workspace.xdgData))) {
      throw new Error("w6-strict-adoption: legacy DB was not adopted into external state");
    }
    if (existsSync(inRootStateDb(workspace.root))) {
      throw new Error("w6-strict-adoption: legacy in-root DB survived adoption");
    }

    // Compare only the adoption Snapshot payload: Status pumps are periodic.
    socket.resetCapture();
    socket.captureUntilUpdate("Snapshot");
    socket.send({ cmd: "Hello", protocol: 1 });
    const snapshot = await socket.waitForUpdate("Snapshot", { timeoutMs: 10_000 });
    const lifecycle = (snapshot.lifecycle ?? {}) as Record<string, unknown>;
    if (lifecycle.layout_migrated !== true) {
      throw new Error(
        `w6-strict-adoption: Snapshot lifecycle.layout_migrated is ${JSON.stringify(lifecycle.layout_migrated)}`,
      );
    }
    // Capture is stopped at the Snapshot, so wait on the process, not the
    // (intentionally ignored) later Exited line.
    socket.send({ cmd: "Shutdown" });
    await engine.waitForExit(15_000).catch(() => null);
  },
};

/** Resolve the DB path the scenario actually used (adoption moves it). */
export function adoptedDbPath(workspace: IsolatedWorkspace): string | null {
  return (
    stateDbCandidates(workspace.root, workspace.xdgData).find((candidate) =>
      existsSync(candidate),
    ) ?? null
  );
}
