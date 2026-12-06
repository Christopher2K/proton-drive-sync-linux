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
import type { ScenarioDefinition } from "../scenario.ts";
import {
  DEFAULT_ROOT,
  fakeSidecarEntry,
  typescriptRuntime,
  type FakeNode,
} from "../sidecar/script.ts";
import type { EngineSocket, WireUpdate } from "../socket.ts";

/**
 * Wave 4 placeholder differential scenarios.
 *
 * These exercise the surfaces the Rust `engine/{placeholder,write_through,
 * store_drain}.rs` modules port, through the real Go reference engine and its
 * FUSE mount:
 *
 * - on-demand hydration of a remote placeholder (an empty remote file, because
 *   the fake sidecar completes transfers but writes no bytes),
 * - an in-place revision write through the mount (same remote node, one
 *   revision) and a write-through create,
 * - `SetCacheCap` applying live and dehydrating synced backing content,
 * - mirror→placeholders layout conversion adopting an untracked root file into
 *   the backing cache as a pending upload.
 *
 * They are Linux + FUSE only. When the host probe reports `MountUnavailable`
 * the scenario returns after a clean shutdown; the differential gate reruns it
 * on a machine with a working mount instead of asserting a degraded session.
 */

const PLACEHOLDER_ENV = { PDS_SYNC_MODE: "placeholders" } as const;

/**
 * A placeholder whose remote hash is the empty-file hash.
 *
 * The fake sidecar completes downloads but writes no bytes, leaving the
 * engine's pre-created temp empty. Declaring a non-zero size keeps a plain
 * `stat` from being answered as a zero-byte file and forces an actual open/read
 * through the mount, while the SHA-1 contract still verifies.
 */
function fakeHydratableEmptyFile(uid: string, name: string): FakeNode {
  return {
    uid,
    parentUid: "root",
    name,
    type: "file",
    size: 1,
    mtime: 1_700_000_000,
    sha1: createHash("sha1").update("").digest("hex"),
    treeEventScopeId: "scope-main",
  };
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

function placeholderEnv(
  workspace: Parameters<ScenarioDefinition["prepare"]>[0],
  transcriptPath: string,
): Record<string, string> {
  const scriptPath = workspace.file("sidecar-script.json");
  return {
    ...PLACEHOLDER_ENV,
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

function downloadRule(transferId: string, nodeUid: string) {
  return {
    result: { transferId },
    after: [{ method: "transfer.done", params: { transferId, nodeUid } }],
  };
}

/** External state root created by the desktop placeholder layout. */
function externalState(workspace: Parameters<ScenarioDefinition["prepare"]>[0]) {
  const roots = join(workspace.xdgData, "proton-drive-sync", "roots");
  if (!existsSync(roots)) return null;
  for (const entry of readdirSync(roots)) {
    const dir = join(roots, entry);
    if (existsSync(join(dir, "state.db"))) {
      return { dir, dbPath: join(dir, "state.db"), backing: join(dir, "backing") };
    }
  }
  return null;
}

/**
 * Copy the external DB back under the sync root so the shared capture can dump
 * it. Call after the engine exited and the mount is gone.
 */
function restoreExternalDb(workspace: Parameters<ScenarioDefinition["prepare"]>[0]): void {
  const state = externalState(workspace);
  if (!state) return;
  const target = join(workspace.root, ".pds", "state.db");
  mkdirSync(dirname(target), { recursive: true });
  for (const suffix of ["", "-wal", "-shm"]) {
    const source = state.dbPath + suffix;
    if (existsSync(source)) copyFileSync(source, target + suffix);
  }
}

function uploadRequests(transcriptPath: string) {
  if (!existsSync(transcriptPath)) return [];
  const requests: { name?: unknown; nodeUid?: unknown }[] = [];
  for (const line of readFileSync(transcriptPath, "utf8").split("\n")) {
    if (line.trim() === "") continue;
    let event: Record<string, unknown>;
    try {
      event = JSON.parse(line) as Record<string, unknown>;
    } catch {
      continue;
    }
    if (event.direction === "request" && event.method === "drive.upload") {
      requests.push((event.params ?? {}) as { name?: unknown; nodeUid?: unknown });
    }
  }
  return requests;
}

function downloadRequests(transcriptPath: string): string[] {
  if (!existsSync(transcriptPath)) return [];
  const uids: string[] = [];
  for (const line of readFileSync(transcriptPath, "utf8").split("\n")) {
    if (line.trim() === "") continue;
    let event: Record<string, unknown>;
    try {
      event = JSON.parse(line) as Record<string, unknown>;
    } catch {
      continue;
    }
    if (event.direction === "request" && event.method === "drive.download") {
      const params = (event.params ?? {}) as { nodeUid?: unknown };
      if (params.nodeUid) uids.push(String(params.nodeUid));
    }
  }
  return uids;
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForStatus(
  socket: EngineSocket,
  predicate: (status: WireUpdate) => boolean,
  timeoutMs = 30_000,
): Promise<WireUpdate> {
  return socket.waitFor(
    (update) => update.update === "Status" && predicate(update),
    { timeoutMs },
  );
}


async function waitForReady(
  socket: EngineSocket,
  workspace: Parameters<ScenarioDefinition["prepare"]>[0],
): Promise<"engine" | "mount-unavailable"> {
  const update = await socket.waitFor(
    (candidate) =>
      candidate.update === "EngineStarted" ||
      candidate.update === "MountUnavailable" ||
      candidate.update === "Failed",
    { timeoutMs: 30_000 },
  );
  if (update.update === "EngineStarted") return "engine";
  if (update.update === "MountUnavailable") return "mount-unavailable";
  throw new Error(`w4-placeholder: engine failed before mounting: ${JSON.stringify(update)}`);
}

async function shutdown(socket: EngineSocket): Promise<void> {
  if (socket.updates.some((update) => update.update === "Exited")) return;
  try {
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited", { timeoutMs: 15_000 });
  } catch {
    // The harness terminates the process group after a failed body; the
    // finally must not mask the original error.
  }
}

async function waitForRow(
  workspace: Parameters<ScenarioDefinition["prepare"]>[0],
  rel: string,
  predicate: (row: Record<string, unknown>) => boolean,
  timeoutMs = 30_000,
): Promise<Record<string, unknown>> {
  // Imported lazily so the scenario file stays usable without bun:sqlite in
  // non-test tooling contexts.
  const { Database } = await import("bun:sqlite");
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const state = externalState(workspace);
    if (state) {
      try {
        const db = new Database(state.dbPath, { readonly: true });
        try {
          const row = db
            .query("SELECT * FROM nodes WHERE local_path = ?")
            .get(rel) as Record<string, unknown> | null;
          if (row && predicate(row)) return row;
        } finally {
          db.close();
        }
      } catch {
        // The engine may be between WAL checkpoints; retry.
      }
    }
    if (Date.now() > deadline) {
      throw new Error(`w4-placeholder: row ${rel} did not reach the expected state`);
    }
    await sleep(50);
  }
}

/** Hydrate, revise, write-through create, then evict with a live cap change. */
export const placeholderHydrateWriteCapScenario: ScenarioDefinition = {
  name: "w4-placeholder-hydrate-write-cap",
  prepare(workspace) {
    const transcriptPath = prepareFakeSidecar(workspace, {
      root: { ...DEFAULT_ROOT },
      // The fake sidecar writes no download bytes, so the remote hash is the
      // empty-file hash and the engine's empty temp verifies. size=1 forces a
      // real read through the mount instead of a pure stat answer.
      children: { root: [fakeHydratableEmptyFile("node-empty", "empty.txt")] },
      methods: {
        "drive.download": [downloadRule("download-1", "node-empty")],
        "drive.upload": [
          uploadRule("upload-revision", "node-empty"),
          uploadRule("upload-create", "node-new"),
        ],
      },
    });
    return {
      env: placeholderEnv(workspace, transcriptPath),
      capture: {
        dbPath: join(workspace.root, ".pds", "state.db"),
        fsRoot: workspace.root,
        fsExclude: [".pds", ".pds-vfs-backing"],
        sidecarTranscript: transcriptPath,
      },
    };
  },
  async run({ workspace, socket }) {
    writeFileSync(join(workspace.logsDir, "auth-gate"), "go");
    try {
      await socket.waitForUpdate("AuthOk");
      const ready = await waitForReady(socket, workspace);
      if (ready !== "engine") return;
      await waitForStatus(socket, (status) => Number(status.synced_nodes) === 1);
      const transcriptPath = workspace.file("sidecar-calls.jsonl");

      // Reading the placeholder hydrates it on demand (empty content).
      const hydrated = readFileSync(join(workspace.root, "empty.txt"));
      if (hydrated.length !== 0) {
        throw new Error("w4-placeholder: empty placeholder hydrated with content");
      }
      if (
        downloadRequests(transcriptPath).filter((uid) => uid === "node-empty")
          .length !== 1
      ) {
        throw new Error("w4-placeholder: placeholder read did not request a download");
      }

      // Revision write: same node, one upload.
      writeFileSync(join(workspace.root, "empty.txt"), "v2 revision");
      await waitForRow(
        workspace,
        "empty.txt",
        (row) =>
          row.sync_state === "synced" &&
          row.sha1 === createHash("sha1").update("v2 revision").digest("hex"),
      );
      const revisionUploads = uploadRequests(transcriptPath).filter(
        (request) => request.nodeUid === "node-empty",
      );
      if (revisionUploads.length !== 1) {
        throw new Error(
          `w4-placeholder: expected one revision upload, got ${JSON.stringify(revisionUploads)}`,
        );
      }

      // Write-through create: a brand-new local file reaches the remote.
      writeFileSync(join(workspace.root, "new.txt"), "fresh bytes");
      await waitForRow(
        workspace,
        "new.txt",
        (row) =>
          row.sync_state === "synced" &&
          row.sha1 === createHash("sha1").update("fresh bytes").digest("hex"),
      );
      const createUpload = uploadRequests(transcriptPath).find(
        (request) => request.name === "new.txt",
      );
      if (!createUpload || createUpload.nodeUid !== undefined) {
        throw new Error(
          `w4-placeholder: expected a create upload without nodeUid, got ${JSON.stringify(createUpload)}`,
        );
      }

      // Live cap change: 0 evicts synced, closed, unpinned hydrated content.
      // A write-through-created file is served from the backing dir but the
      // Go store's hydration LRU only learns about opened paths, so the pass
      // reclaims the opened/revised placeholder and leaves that newest backing
      // file until it is next opened. The scenario asserts the Go surface:
      // the cap applies live and the LRU-visible placeholder is dehydrated.
      socket.send({ cmd: "SetCacheCap", cap: 0 });
      const deadline = Date.now() + 30_000;
      for (;;) {
        const statuses = socket.updates.filter((update) => update.update === "Status");
        const last = statuses[statuses.length - 1] ?? null;
        const state = externalState(workspace);
        const emptyGone =
          !state || !existsSync(join(state.backing, "empty.txt"));
        if (last && String(last.cache_cap ?? "") === "0" && emptyGone) {
          break;
        }
        if (Date.now() > deadline) {
          throw new Error(
            `w4-placeholder: live cap did not apply: ${JSON.stringify(statuses.slice(-3))}`,
          );
        }
        await sleep(100);
      }

      socket.resetCapture();
    } finally {
      await shutdown(socket);
      restoreExternalDb(workspace);
    }
  },
};

/** A legacy mirror-root file is adopted into the backing cache and uploaded. */
export const placeholderLayoutConversionScenario: ScenarioDefinition = {
  name: "w4-placeholder-layout-conversion",
  prepare(workspace) {
    writeFileSync(join(workspace.root, "legacy.txt"), "local legacy");
    const transcriptPath = prepareFakeSidecar(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      methods: {
        "drive.upload": [uploadRule("upload-legacy", "node-legacy")],
      },
    });
    return {
      env: placeholderEnv(workspace, transcriptPath),
      capture: {
        dbPath: join(workspace.root, ".pds", "state.db"),
        fsRoot: workspace.root,
        fsExclude: [".pds", ".pds-vfs-backing"],
        sidecarTranscript: transcriptPath,
      },
    };
  },
  async run({ workspace, socket }) {
    writeFileSync(join(workspace.logsDir, "auth-gate"), "go");
    try {
      await socket.waitForUpdate("AuthOk");
      const ready = await waitForReady(socket, workspace);
      if (ready !== "engine") return;
      await waitForRow(
        workspace,
        "legacy.txt",
        (row) =>
          row.sync_state === "synced" &&
          row.sha1 === createHash("sha1").update("local legacy").digest("hex"),
      );
      const transcriptPath = workspace.file("sidecar-calls.jsonl");
      if (
        !uploadRequests(transcriptPath).some(
          (request) => request.name === "legacy.txt",
        )
      ) {
        throw new Error("w4-placeholder: adopted file was not uploaded");
      }
      // Through the mount the path is now a placeholder (it intentionally
      // remains visible); the unmounted filesystem observation proves the
      // real file left the root.
      const state = externalState(workspace);
      if (!state) throw new Error("w4-placeholder: external state dir missing");
      const backing = join(state.backing, "legacy.txt");
      if (!existsSync(backing) || readFileSync(backing, "utf8") !== "local legacy") {
        throw new Error(
          "w4-placeholder: conversion did not move content into the backing cache",
        );
      }
      socket.resetCapture();
    } finally {
      await shutdown(socket);
      restoreExternalDb(workspace);
    }
  },
};
