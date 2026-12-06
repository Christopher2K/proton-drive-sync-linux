import { createHash } from "node:crypto";
import { existsSync, readFileSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { externalStateDb } from "../layout.ts";
import type { ScenarioDefinition } from "../scenario.ts";
import {
  DEFAULT_ROOT,
  fakeSidecarEntry,
  typescriptRuntime,
  type FakeNode,
} from "../sidecar/script.ts";
import type { EngineSocket, WireUpdate } from "../socket.ts";

/**
 * Wave 3 transfer/trash differential scenarios.
 *
 * These codify the current Go behavior the Rust `download`/`transfer`/`trash`
 * modules port. They run against the Go reference today; the same definitions
 * are the future Rust comparison through `runDifferentialScenario`.
 *
 * The fake sidecar has no content engine, but it can complete/fail downloads
 * and record trash calls, which is exactly the observable surface these
 * scenarios compare: transfer notification correlation, retry after a failed
 * download, durable guard trip/approval/re-trip, and Trash-only deletes.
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

function prepareFakeSidecar(
  workspace: Parameters<ScenarioDefinition["prepare"]>[0],
  script: Record<string, unknown>,
): string {
  const scriptPath = workspace.file("sidecar-script.json");
  const transcriptPath = workspace.file("sidecar-calls.jsonl");
  const gateFile = workspace.file("auth-gate");
  const payload = {
    ...script,
    auth: {
      loggedIn: true,
      email: "fixture@example.invalid",
      gateFile,
    },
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

function latestStatus(socket: EngineSocket): WireUpdate | null {
  for (let index = socket.updates.length - 1; index >= 0; index -= 1) {
    const update = socket.updates[index];
    if (update.update === "Status") return update;
  }
  return null;
}

function trashCalls(transcriptPath: string): string[] {
  if (!existsSync(transcriptPath)) return [];
  const lines = readFileSync(transcriptPath, "utf8").split("\n").filter(Boolean);
  const uids: string[] = [];
  for (const line of lines) {
    let event: Record<string, unknown>;
    try {
      event = JSON.parse(line) as Record<string, unknown>;
    } catch {
      continue;
    }
    if (event.direction !== "request" || event.method !== "drive.trash") continue;
    const params = (event.params ?? {}) as { uids?: unknown };
    if (Array.isArray(params.uids)) uids.push(...params.uids.map(String));
  }
  return uids;
}

function downloadCalls(transcriptPath: string): string[] {
  if (!existsSync(transcriptPath)) return [];
  const lines = readFileSync(transcriptPath, "utf8").split("\n").filter(Boolean);
  const uids: string[] = [];
  for (const line of lines) {
    let event: Record<string, unknown>;
    try {
      event = JSON.parse(line) as Record<string, unknown>;
    } catch {
      continue;
    }
    if (event.direction !== "request" || event.method !== "drive.download") continue;
    const params = (event.params ?? {}) as { nodeUid?: unknown };
    if (params.nodeUid) uids.push(String(params.nodeUid));
  }
  return uids;
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Guard thresholds, explicit-resume approval, re-trip, and Trash-only drain.
 *
 * 30 remote files sync, 10 are deleted locally. The guard trips partway
 * through (ratio limb), pauses with pending tombstones, and only an explicit
 * Resume approves and drains the batch. Six new deletes then re-trip the
 * guard against the smaller synced set. Every remote action must be Trash.
 */
export const guardTripResumeScenario: ScenarioDefinition = {
  name: "w3-transfer-guard-trip-resume",
  prepare(workspace) {
    const files = Array.from({ length: 30 }, (_, index) =>
      fakeFile(`node-f${String(index).padStart(2, "0")}`, `f${String(index).padStart(2, "0")}.txt`, "x"),
    );
    const transcriptPath = prepareFakeSidecar(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: files },
      methods: {
        "drive.download": [
          {
            result: { transferId: "transfer-1" },
            after: [
              {
                method: "transfer.done",
                params: { transferId: "transfer-1" },
              },
            ],
          },
        ],
      },
    });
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
  },
  async run({ workspace, socket }) {
    writeFileSync(join(workspace.logsDir, "auth-gate"), "go");
    await socket.waitForUpdate("AuthOk");
    await socket.waitForUpdate("EngineStarted", { timeoutMs: 30_000 });
    await waitStatus(socket, (status) => Number(status.synced_nodes) === 30);

    for (let index = 0; index < 10; index += 1) {
      unlinkSync(join(workspace.root, `f${String(index).padStart(2, "0")}.txt`));
    }
    await waitStatus(socket, (status) => status.state === "guard-paused");

    const transcriptPath = workspace.file("sidecar-calls.jsonl");
    const deadline = Date.now() + 20_000;
    for (;;) {
      const status = latestStatus(socket);
      const trashed = trashCalls(transcriptPath).length;
      const queued = status ? Number(status.queued_tombstones ?? 0) : 0;
      if (status && trashed + queued === 10) break;
      if (Date.now() > deadline) {
        throw new Error(`guard-trip: deletes not accounted (trashed=${trashed}, queued=${queued})`);
      }
      await sleep(100);
    }

    socket.send({ cmd: "Resume" });
    const resumed = Date.now() + 20_000;
    for (;;) {
      const status = latestStatus(socket);
      if (
        status &&
        status.state === "running" &&
        Number(status.queued_tombstones ?? 0) === 0 &&
        trashCalls(transcriptPath).length === 10
      ) {
        break;
      }
      if (Date.now() > resumed) {
        throw new Error("guard-trip: resume did not drain the approved batch");
      }
      await sleep(100);
    }

    // New deletes beyond the approved set re-trip against 20 remaining nodes.
    for (let index = 10; index < 16; index += 1) {
      unlinkSync(join(workspace.root, `f${String(index).padStart(2, "0")}.txt`));
    }
    await waitStatus(
      socket,
      (status) => status.state === "guard-paused" && Number(status.queued_tombstones ?? 0) > 0,
    );
    const reTrip = Date.now() + 20_000;
    for (;;) {
      const status = latestStatus(socket);
      const trashed = trashCalls(transcriptPath).length;
      const queued = status ? Number(status.queued_tombstones ?? 0) : 0;
      if (status && trashed + queued === 16) break;
      if (Date.now() > reTrip) {
        throw new Error(`guard-trip: re-trip deletes not accounted (trashed=${trashed})`);
      }
      await sleep(100);
    }

    socket.send({ cmd: "Resume" });
    const drained = Date.now() + 20_000;
    for (;;) {
      const status = latestStatus(socket);
      if (
        status &&
        status.state === "running" &&
        Number(status.queued_tombstones ?? 0) === 0 &&
        trashCalls(transcriptPath).length === 16
      ) {
        break;
      }
      if (Date.now() > drained) {
        throw new Error("guard-trip: second resume did not drain the re-tripped batch");
      }
      await sleep(100);
    }

    // Keep the recorded protocol window small and deterministic for the
    // future Go↔Rust comparison; the assertions above already proved the
    // intermediate guard transitions.
    socket.resetCapture();
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited");
  },
};

/**
 * A failed download keeps the destination absent, records an errored node,
 * then retries and completes through the `transfer.error` correlation path.
 *
 * The fake sidecar never writes content, so completion is proven by the
 * second download request, the synced row, and the created destination file.
 */
export const failedDownloadRetryScenario: ScenarioDefinition = {
  name: "w3-transfer-failed-download-retry",
  prepare(workspace) {
    const file = fakeFile("node-flaky", "flaky.txt", "eventual");
    const transcriptPath = prepareFakeSidecar(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [file] },
      methods: {
        "drive.download": [
          {
            result: { transferId: "transfer-err" },
            after: [
              {
                method: "transfer.error",
                params: {
                  transferId: "transfer-err",
                  code: 1003,
                  message: "rate limited",
                  retryable: true,
                  retryAfter: 0.05,
                },
              },
            ],
          },
          {
            result: { transferId: "transfer-ok" },
            after: [
              {
                method: "transfer.done",
                params: { transferId: "transfer-ok" },
              },
            ],
          },
        ],
      },
    });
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
  },
  async run({ workspace, socket }) {
    writeFileSync(join(workspace.logsDir, "auth-gate"), "go");
    await socket.waitForUpdate("AuthOk");
    await socket.waitForUpdate("EngineStarted", { timeoutMs: 30_000 });

    const transcriptPath = workspace.file("sidecar-calls.jsonl");
    const target = join(workspace.root, "flaky.txt");
    await waitStatus(socket, (status) => Number(status.synced_nodes) === 1, 60_000);
    const attempts = downloadCalls(transcriptPath);
    if (attempts.length < 2) {
      throw new Error(`failed-download: expected a retry, got ${attempts.length} attempt(s)`);
    }
    if (!existsSync(target)) {
      throw new Error("failed-download: retry did not install the destination");
    }

    // The failed attempt must surface as a transfer.error before the retry.
    const events = readFileSync(transcriptPath, "utf8")
      .split("\n")
      .filter(Boolean)
      .map((line) => JSON.parse(line) as Record<string, unknown>);
    const errorIndex = events.findIndex((event) => event.method === "transfer.error");
    const secondDownload = events.findIndex(
      (event, index) =>
        index > errorIndex && event.direction === "request" && event.method === "drive.download",
    );
    if (errorIndex < 0 || secondDownload < 0) {
      throw new Error("failed-download: transfer.error did not precede the retry");
    }

    // Deterministic final protocol window for the future Go↔Rust comparison.
    socket.resetCapture();
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited");
  },
};
