import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  writeFileSync,
} from "node:fs";
import { dirname, join } from "node:path";
import { externalStateDb, stateDbCandidates } from "../layout.ts";
import type { ScenarioDefinition } from "../scenario.ts";
import { DEFAULT_ROOT, fakeSidecarEntry, typescriptRuntime, type FakeNode } from "../sidecar/script.ts";
import type { EngineSocket, WireUpdate } from "../socket.ts";

/**
 * Wave 3 local-pipeline differential scenarios.
 *
 * These freeze the current Go bootstrap/initial-sync/watcher/local-upload
 * behavior that `engine-rs/src/engine/{bootstrap,initial_sync,watcher,
 * local_upload}.rs` port:
 *
 * - first-run remote enumeration plus local-only upload (empty local root is
 *   also proven to never trash remote content),
 * - reserved/temp filtering during the recursive local scan,
 * - watcher readiness before local writes and the debounced create→edit
 *   revision pipeline,
 * - non-retryable upload failure surfacing as an errored node.
 *
 * They run against the Go reference today; the definitions are the future
 * Rust comparison through `runDifferentialScenario` once the engine adapter
 * exists.
 */

const MIRROR_ENV = { PDS_SYNC_MODE: "mirror" } as const;

function fakeFile(uid: string, name: string, content: string): FakeNode {
  return {
    uid,
    parentUid: "root",
    name,
    type: "file",
    size: content.length,
    mtime: 1_700_000_000,
    sha1: createHash("sha1").update(content).digest("hex"),
    treeEventScopeId: "scope-main",
  };
}

function writeAll(path: string, content: string): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, content);
}

function prepareFakeSidecar(
  workspace: Parameters<ScenarioDefinition["prepare"]>[0],
  script: Record<string, unknown>,
): string {
  const scriptPath = workspace.file("sidecar-script.json");
  const transcriptPath = workspace.file("sidecar-calls.jsonl");
  const gateFile = workspace.file("auth-gate");
  const payload = {
    ...script,
    auth: { loggedIn: true, email: "fixture@example.invalid", gateFile },
  };
  writeFileSync(scriptPath, `${JSON.stringify(payload, null, 2)}\n`);
  return transcriptPath;
}

function sidecarEnv(scriptPath: string, transcriptPath: string): Record<string, string> {
  return {
    ...MIRROR_ENV,
    PDS_SIDECAR_CMD: `${typescriptRuntime()} ${fakeSidecarEntry()}`,
    PDS_FAKE_SIDECAR_SCRIPT: scriptPath,
    PDS_FAKE_SIDECAR_LOG: transcriptPath,
  };
}

function uploadRule(transferId: string, nodeUid: string) {
  return {
    result: { transferId },
    after: [{ method: "transfer.done", params: { transferId, nodeUid } }],
  };
}

function waitStatus(
  socket: EngineSocket,
  predicate: (status: WireUpdate) => boolean,
  timeoutMs = 30_000,
): Promise<WireUpdate> {
  return socket.waitFor(
    (update) => update.update === "Status" && predicate(update),
    { timeoutMs },
  );
}

export type UploadRequest = {
  name?: unknown;
  path?: unknown;
  parentUid?: unknown;
  nodeUid?: unknown;
  size?: unknown;
  sha1?: unknown;
  mtime?: unknown;
};

export function uploadRequests(transcriptPath: string): UploadRequest[] {
  if (!existsSync(transcriptPath)) return [];
  const requests: UploadRequest[] = [];
  for (const line of readFileSync(transcriptPath, "utf8").split("\n")) {
    if (line.trim() === "") continue;
    let event: Record<string, unknown>;
    try {
      event = JSON.parse(line) as Record<string, unknown>;
    } catch {
      continue;
    }
    if (event.direction === "request" && event.method === "drive.upload") {
      requests.push((event.params ?? {}) as UploadRequest);
    }
  }
  return requests;
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitRowSynced(
  workspace: Parameters<ScenarioDefinition["prepare"]>[0],
  rel: string,
  sha1: string,
  timeoutMs = 20_000,
): Promise<void> {
  const dbPaths = stateDbCandidates(workspace.root, workspace.xdgData);
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    for (const dbPath of dbPaths) {
      try {
        const db = new Database(dbPath, { readonly: true });
        try {
          const row = db
            .query("SELECT sync_state, sha1 FROM nodes WHERE local_path = ?")
            .get(rel) as { sync_state?: string; sha1?: string } | null;
          if (row?.sync_state === "synced" && row.sha1 === sha1) return;
        } finally {
          db.close();
        }
      } catch {
        // The engine may be between WAL checkpoints; retry.
      }
    }
    if (Date.now() > deadline) {
      throw new Error(`w3-local: row ${rel} did not reach synced with the new digest`);
    }
    await sleep(50);
  }
}

async function waitForUploads(transcriptPath: string, count: number, timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const requests = uploadRequests(transcriptPath);
    if (requests.length >= count) return requests;
    if (Date.now() > deadline) {
      throw new Error(`w3-local: expected ${count} upload(s), saw ${requests.length}`);
    }
    await sleep(50);
  }
}

function capture(workspace: Parameters<ScenarioDefinition["prepare"]>[0], transcriptPath: string) {
  return {
    env: sidecarEnv(workspace.file("sidecar-script.json"), transcriptPath),
    capture: {
      dbPath: join(workspace.root, ".pds", "state.db"),
      dbPathFallbacks: [externalStateDb(workspace.root, workspace.xdgData)],
      fsRoot: workspace.root,
      fsExclude: [".pds", ".pds-vfs-backing"],
      sidecarTranscript: transcriptPath,
    },
  };
}

/**
 * A pre-seeded in-root DB is adopted into the external state layout on first
 * open. Copy it back after a clean shutdown so the observation captures the
 * adopted state (including WAL sidecars).
 */
function restoreAdoptedDb(workspace: Parameters<ScenarioDefinition["prepare"]>[0]): void {
  const target = join(workspace.root, ".pds", "state.db");
  if (existsSync(target)) return;
  const roots = join(workspace.xdgData, "proton-drive-sync", "roots");
  if (!existsSync(roots)) return;
  for (const entry of readdirSync(roots)) {
    const source = join(roots, entry, "state.db");
    if (!existsSync(source)) continue;
    mkdirSync(dirname(target), { recursive: true });
    for (const suffix of ["", "-wal", "-shm"]) {
      if (existsSync(source + suffix)) copyFileSync(source + suffix, target + suffix);
    }
    return;
  }
}

/** First run over an empty remote with one pre-existing local-only file. */
export const firstRunLocalUploadScenario: ScenarioDefinition = {
  name: "w3-local-first-run-upload",
  prepare(workspace) {
    writeFileSync(join(workspace.root, "mine.txt"), "local first-run");
    const transcriptPath = prepareFakeSidecar(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      methods: { "drive.upload": [uploadRule("upload-1", "node-mine")] },
    });
    return capture(workspace, transcriptPath);
  },
  async run({ workspace, socket }) {
    writeFileSync(join(workspace.logsDir, "auth-gate"), "go");
    await socket.waitForUpdate("AuthOk");
    await socket.waitForUpdate("EngineStarted", { timeoutMs: 30_000 });
    await waitStatus(socket, (status) => Number(status.synced_nodes) === 1);

    socket.resetCapture();
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited");
    // The empty remote plus one local file must never delete remote content.
    if (existsSync(join(workspace.root, "mine.txt")) === false) {
      throw new Error("first-run: local file missing");
    }
  },
};

/** Reserved engine dirs and transient temps are skipped by the local scan. */
export const reservedAndTempFilterScenario: ScenarioDefinition = {
  name: "w3-local-reserved-temp-filter",
  prepare(workspace) {
    writeFileSync(join(workspace.root, "visible.md"), "visible");
    // The engine state dir may already be created by the harness; writing a
    // sibling inside it must still be ignored.
    writeAll(join(workspace.root, ".pds", "ignored.txt"), "reserved");
    writeAll(join(workspace.root, ".pds-vfs-backing", "ignored.txt"), "reserved");
    const transcriptPath = prepareFakeSidecar(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      methods: { "drive.upload": [uploadRule("upload-visible", "node-visible")] },
    });
    return capture(workspace, transcriptPath);
  },
  async run({ workspace, socket }) {
    writeFileSync(join(workspace.logsDir, "auth-gate"), "go");
    await socket.waitForUpdate("AuthOk");
    await socket.waitForUpdate("EngineStarted", { timeoutMs: 30_000 });
    await waitStatus(socket, (status) => Number(status.synced_nodes) === 1);

    // Temps are filtered by the watcher pipeline (the first-run scan only
    // excludes engine-internal paths, matching the Go reference). Create one
    // after startup and prove it never reaches `drive.upload`. Only the exact
    // engine-owned `.pds-<40 lowercase hex>.pds-part` shape is a temp; a bare
    // `.pds-part` suffix is a normal user file and must sync.
    writeFileSync(join(workspace.root, ".pds-da39a3ee5e6b4b0d3255bfef95601890afd80709.pds-part"), "temp");
    await sleep(1_200);

    socket.resetCapture();
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited");
  },
};

/** Watcher readiness, debounced create, then a revision edit (same node). */
export const watcherCreateEditScenario: ScenarioDefinition = {
  name: "w3-local-watcher-create-edit",
  prepare(workspace) {
    const transcriptPath = prepareFakeSidecar(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      // The fake sidecar has no upload store: expose the node the first
      // transfer reports so the revision precondition sees the v1 head.
      nodes: [fakeFile("node-watch", "watch.txt", "v1")],
      methods: {
        "drive.upload": [
          uploadRule("upload-create", "node-watch"),
          uploadRule("upload-revision", "node-watch"),
        ],
      },
    });
    return capture(workspace, transcriptPath);
  },
  async run({ workspace, socket }) {
    writeFileSync(join(workspace.logsDir, "auth-gate"), "go");
    await socket.waitForUpdate("AuthOk");
    // EngineStarted follows WaitForWatcher in the Go runtime, so writes below
    // are guaranteed to be observed by inotify.
    await socket.waitForUpdate("EngineStarted", { timeoutMs: 30_000 });
    const transcriptPath = workspace.file("sidecar-calls.jsonl");

    const target = join(workspace.root, "watch.txt");
    writeFileSync(target, "v1");
    await waitForUploads(transcriptPath, 1);
    await waitStatus(socket, (status) => Number(status.synced_nodes) === 1);

    writeFileSync(target, "v2");
    const requests = await waitForUploads(transcriptPath, 2);
    await waitRowSynced(
      workspace,
      "watch.txt",
      createHash("sha1").update("v2").digest("hex"),
    );
    if (
      requests[0]?.parentUid !== "root" ||
      requests[1]?.nodeUid !== "node-watch"
    ) {
      throw new Error(
        `watcher-create-edit: unexpected upload shape ${JSON.stringify(requests)}`,
      );
    }

    socket.resetCapture();
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited");
  },
};

/**
 * Crash recovery: a row left `uploading` by a previous run returns to `dirty`
 * and re-syncs; stale `*.pds-part` temps are swept before the watcher starts.
 *
 * The state DB is seeded with the shared schema (no prior engine run needed).
 */
export const recoveryUploadScenario: ScenarioDefinition = {
  name: "w3-local-recovery-upload",
  prepare(workspace) {
    const content = "recovered";
    const sha1 = createHash("sha1").update(content).digest("hex");
    const dbPath = join(workspace.root, ".pds", "state.db");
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
      db.query(
        `INSERT INTO nodes
         (local_path, node_uid, parent_uid, name, kind, size, sha1, mtime, mode,
          sync_state, pinned, synced_sha1)
         VALUES (?, ?, ?, ?, 'file', ?, ?, ?, ?, 'uploading', 0, NULL)`,
      ).run("stuck.txt", "pending:stuck.txt", "root", "stuck.txt", content.length, sha1, 1_700_000_000, 0o644);
    } finally {
      db.close();
    }
    writeFileSync(join(workspace.root, "stuck.txt"), content);
    // Startup sweeping only recognizes the exact engine-owned temp shape
    // (`.pds-<40 lowercase hex>.pds-part`); `.pds-abc123.pds-part` is a user
    // file by design.
    writeFileSync(
      join(workspace.root, ".pds-da39a3ee5e6b4b0d3255bfef95601890afd80709.pds-part"),
      "stale",
    );
    const transcriptPath = prepareFakeSidecar(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      methods: { "drive.upload": [uploadRule("upload-recovered", "node-recovered")] },
    });
    return capture(workspace, transcriptPath);
  },
  async run({ workspace, socket }) {
    writeFileSync(join(workspace.logsDir, "auth-gate"), "go");
    await socket.waitForUpdate("AuthOk");
    await socket.waitForUpdate("EngineStarted", { timeoutMs: 30_000 });
    await waitStatus(socket, (status) => Number(status.synced_nodes) === 1);
    if (existsSync(join(workspace.root, ".pds-da39a3ee5e6b4b0d3255bfef95601890afd80709.pds-part"))) {
      throw new Error("recovery: stale transfer temp was not swept");
    }
    socket.resetCapture();
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited");
    restoreAdoptedDb(workspace);
  },
};

/** A non-retryable upload failure is recorded once, not hot-looped. */
export const uploadErrorScenario: ScenarioDefinition = {
  name: "w3-local-upload-error",
  prepare(workspace) {
    writeFileSync(join(workspace.root, "doomed.txt"), "will fail");
    const transcriptPath = prepareFakeSidecar(workspace, {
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
    });
    return capture(workspace, transcriptPath);
  },
  async run({ workspace, socket }) {
    writeFileSync(join(workspace.logsDir, "auth-gate"), "go");
    await socket.waitForUpdate("AuthOk");
    await socket.waitForUpdate("EngineStarted", { timeoutMs: 30_000 });
    await waitStatus(socket, (status) => Number(status.errored_nodes) === 1);

    const transcriptPath = workspace.file("sidecar-calls.jsonl");
    if (uploadRequests(transcriptPath).length !== 1) {
      throw new Error("upload-error: node was retried after a non-retryable failure");
    }
    socket.resetCapture();
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited");
  },
};
