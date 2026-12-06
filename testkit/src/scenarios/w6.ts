import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import {
  existsSync,
  readFileSync,
  renameSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { engineStateDir, stateDbCandidates } from "../layout.ts";
import type { ScenarioDefinition } from "../scenario.ts";
import {
  DEFAULT_ROOT,
  type FakeNode,
  type FakeRule,
} from "../sidecar/script.ts";
import type { EngineSocket } from "../socket.ts";
import type { IsolatedWorkspace } from "../workspace.ts";
import { prepareFakeSidecar, releaseAuth, rootMounts } from "../drill.ts";

/**
 * Wave 6 regression scenarios for the fix-before-default gate.
 *
 * They cover the gaps left by the Go-only W3/W4 batteries:
 * - no-environment first-run metadata (default placeholder layout),
 * - physical mirror-layout parity (in-root `.pds` state),
 * - local edit/delete/rename while an upload is in flight,
 * - the same scenarios then run Go-vs-Rust through the differential tests.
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

function uploadRule(
  transferId: string,
  nodeUid: string | null,
  options: { gateFile?: string } = {},
): FakeRule {
  return {
    ...(options.gateFile ? { gateFile: options.gateFile } : {}),
    result: { transferId },
    after: [
      {
        method: "transfer.done",
        params: {
          transferId,
          ...(nodeUid === null ? {} : { nodeUid }),
        },
      },
    ],
  };
}

function captureFor(workspace: IsolatedWorkspace, transcriptPath: string) {
  return {
    env: {},
    capture: {
      dbPath: join(workspace.root, ".pds", "state.db"),
      dbPathFallbacks: stateDbCandidates(workspace.root, workspace.xdgData).slice(1),
      fsRoot: workspace.root,
      fsExclude: [".pds", ".pds-vfs-backing"],
      sidecarTranscript: transcriptPath,
    },
  };
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

/** Wait until the fake-sidecar transcript shows one request for `method`. */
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
      throw new Error(`w6: ${method} was never requested`);
    }
    await sleep(25);
  }
}

/**
 * Wait for bootstrap/initial sync and watcher attachment before a mid-transfer
 * mutation. Go broadcasts `EngineStarted` before `eng.Run` finishes bootstrap in
 * mirror mode, so a write immediately after that event can be picked up by the
 * first-run local scan instead of the live watcher. `drive.events.start` is
 * emitted after initial sync in both engines; Go attaches its inotify watcher
 * right after it, so allow a beat for the watch before writing.
 */
async function waitForWatcherReady(transcriptPath: string): Promise<void> {
  await waitForSidecarRequest(transcriptPath, "drive.events.start");
  await sleep(500);
}

async function waitForRow(
  workspace: IsolatedWorkspace,
  rel: string,
  predicate: (row: Record<string, unknown>) => boolean,
  timeoutMs = 30_000,
): Promise<Record<string, unknown>> {
  const dbPaths = stateDbCandidates(workspace.root, workspace.xdgData);
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    for (const dbPath of dbPaths) {
      if (!existsSync(dbPath)) continue;
      try {
        const db = new Database(dbPath, { readonly: true });
        try {
          const row = db
            .query("SELECT * FROM nodes WHERE local_path = ?")
            .get(rel) as Record<string, unknown> | null;
          if (row && predicate(row)) return row;
        } finally {
          db.close();
        }
      } catch {
        // WAL checkpoint in progress; retry.
      }
    }
    if (Date.now() > deadline) {
      throw new Error(`w6: row ${rel} did not reach the expected state`);
    }
    await sleep(50);
  }
}

async function waitForRowAbsent(
  workspace: IsolatedWorkspace,
  rel: string,
  timeoutMs = 30_000,
): Promise<void> {
  const dbPaths = stateDbCandidates(workspace.root, workspace.xdgData);
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    let found = false;
    for (const dbPath of dbPaths) {
      if (!existsSync(dbPath)) continue;
      try {
        const db = new Database(dbPath, { readonly: true });
        try {
          const row = db
            .query("SELECT local_path FROM nodes WHERE local_path = ?")
            .get(rel) as { local_path?: string } | null;
          if (row) found = true;
        } finally {
          db.close();
        }
      } catch {
        // retry
      }
    }
    if (!found) return;
    if (Date.now() > deadline) {
      throw new Error(`w6: row ${rel} still present`);
    }
    await sleep(50);
  }
}

function uploadRequests(transcriptPath: string): Record<string, unknown>[] {
  if (!existsSync(transcriptPath)) return [];
  const out: Record<string, unknown>[] = [];
  for (const line of readFileSync(transcriptPath, "utf8").split("\n")) {
    if (line.trim() === "") continue;
    try {
      const event = JSON.parse(line) as Record<string, unknown>;
      if (event.direction === "request" && event.method === "drive.upload") {
        out.push((event.params ?? {}) as Record<string, unknown>);
      }
    } catch {
      // Partial line while the sidecar writes; the caller polls.
    }
  }
  return out;
}

async function waitForUploads(
  transcriptPath: string,
  count: number,
  timeoutMs = 30_000,
): Promise<Record<string, unknown>[]> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const requests = uploadRequests(transcriptPath);
    if (requests.length >= count) return requests;
    if (Date.now() > deadline) {
      throw new Error(`w6: expected ${count} upload(s), saw ${requests.length}`);
    }
    await sleep(25);
  }
}

function trashCalls(transcriptPath: string): string[] {
  if (!existsSync(transcriptPath)) return [];
  const uids: string[] = [];
  for (const line of readFileSync(transcriptPath, "utf8").split("\n")) {
    if (line.trim() === "") continue;
    try {
      const event = JSON.parse(line) as {
        direction?: string;
        method?: string;
        params?: { uids?: unknown };
      };
      if (event.direction !== "request" || event.method !== "drive.trash") continue;
      if (Array.isArray(event.params?.uids)) {
        uids.push(...event.params.uids.map(String));
      }
    } catch {
      // retry
    }
  }
  return uids;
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
      throw new Error(`w6: status predicate not met: ${JSON.stringify(status)}`);
    }
    await sleep(25);
  }
}

async function startAndWait(
  socket: EngineSocket,
  setup: ReturnType<typeof prepareFakeSidecar>,
): Promise<"started" | "mount-unavailable"> {
  releaseAuth(setup);
  const ready = await socket.waitFor(
    (update) =>
      update.update === "EngineStarted" ||
      update.update === "MountUnavailable" ||
      update.update === "Failed",
    { timeoutMs: 30_000 },
  );
  if (ready.update === "EngineStarted") return "started";
  if (ready.update === "MountUnavailable") {
    console.warn(
      "testkit: FUSE mount unavailable; placeholder scenario ran without a kernel mount " +
        "(host prerequisite: setuid fusermount3). Non-mount metadata assertions still ran.",
    );
    return "mount-unavailable";
  }
  throw new Error(`w6: engine failed before starting: ${JSON.stringify(ready)}`);
}

async function shutdown(socket: EngineSocket): Promise<void> {
  socket.resetCapture();
  socket.send({ cmd: "Shutdown" });
  await socket.waitForUpdate("Exited", { timeoutMs: 15_000 });
}

function prepare(
  workspace: IsolatedWorkspace,
  script: Parameters<typeof prepareFakeSidecar>[1],
  mode: "mirror" | "placeholders" | null = MIRROR_ENV,
) {
  const setup = prepareFakeSidecar(workspace, script, { mode });
  return { ...captureFor(workspace, setup.transcriptPath), env: setup.env, setup };
}

/**
 * First run without `PDS_SYNC_MODE`: both engines must resolve the new-root
 * default (placeholders), use the external state layout, and persist the same
 * metadata. FUSE is not required for this assertion; a host without a mount
 * records `MountUnavailable` and still shuts down cleanly.
 */
export const noEnvFirstRunScenario: ScenarioDefinition = {
  name: "w6-no-env-first-run-metadata",
  prepare(workspace) {
    return prepare(
      workspace,
      { root: { ...DEFAULT_ROOT }, children: { root: [] } },
      null,
    );
  },
  async run({ workspace, socket }) {
    const setup = prepareFakeSidecar(
      workspace,
      { root: { ...DEFAULT_ROOT }, children: { root: [] } },
      { mode: null },
    );
    await startAndWait(socket, setup);
    socket.resetCapture();
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited", { timeoutMs: 15_000 });
  },
};

/**
 * A plain mirror root keeps its state at `<root>/.pds/state.db`. This scenario
 * intentionally captures only that path: a fallback would hide a layout drift.
 */
export const mirrorFirstRunLayoutScenario: ScenarioDefinition = {
  name: "w6-mirror-first-run-layout",
  prepare(workspace) {
    const setup = prepareFakeSidecar(
      workspace,
      { root: { ...DEFAULT_ROOT }, children: { root: [] } },
      { mode: MIRROR_ENV },
    );
    return {
      env: setup.env,
      capture: {
        dbPath: join(workspace.root, ".pds", "state.db"),
        fsRoot: workspace.root,
        fsExclude: [".pds", ".pds-vfs-backing"],
        sidecarTranscript: setup.transcriptPath,
      },
    };
  },
  async run({ workspace, socket }) {
    const setup = prepareFakeSidecar(
      workspace,
      { root: { ...DEFAULT_ROOT }, children: { root: [] } },
      { mode: MIRROR_ENV },
    );
    await startAndWait(socket, setup);
    await shutdown(socket);
  },
};

/** A local edit lands while the create upload is gated in flight. */
export const midTransferEditScenario: ScenarioDefinition = {
  name: "w6-mid-transfer-edit",
  prepare(workspace) {
    const gate = workspace.file("upload-gate");
    return prepare(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      nodes: [fakeFile("node-mid", "mid.txt", "v1")],
      methods: {
        "drive.upload": [
          uploadRule("upload-create", "node-mid", { gateFile: gate }),
          uploadRule("upload-revision", "node-mid"),
        ],
      },
    });
  },
  async run({ workspace, socket }) {
    const setup = prepareFakeSidecar(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      nodes: [fakeFile("node-mid", "mid.txt", "v1")],
      methods: {
        "drive.upload": [
          uploadRule("upload-create", "node-mid", { gateFile: workspace.file("upload-gate") }),
          uploadRule("upload-revision", "node-mid"),
        ],
      },
    });
    if ((await startAndWait(socket, setup)) !== "started") return;

    // Ensure the live watcher (not the first-run scan) observes the mutation.
    await waitForWatcherReady(setup.transcriptPath);
    const transcript = setup.transcriptPath;
    writeFileSync(join(workspace.root, "mid.txt"), "v1");
    await waitForUploads(transcript, 1);
    // The sidecar is parked on the gate, so the first upload is in flight.
    writeFileSync(join(workspace.root, "mid.txt"), "v2");
    // Let the watcher's 500 ms debounce flush while the transfer is held.
    // Releasing immediately races the completion ahead of the delete/edit
    // batch (the Go regression tests hold for 1.2 s for the same reason).
    await sleep(1_200);
    writeFileSync(workspace.file("upload-gate"), "go");

    const requests = await waitForUploads(transcript, 2);
    await waitForRow(
      workspace,
      "mid.txt",
      (row) =>
        row.sync_state === "synced" &&
        row.sha1 === createHash("sha1").update("v2").digest("hex"),
    );
    if (requests[0]?.nodeUid !== undefined) {
      throw new Error("w6-edit: first upload unexpectedly carried a nodeUid");
    }
    if (requests[1]?.nodeUid !== "node-mid") {
      throw new Error("w6-edit: revision upload did not target the created node");
    }
    await shutdown(socket);
  },
};

/** A local delete lands while the create upload is gated in flight. */
export const midTransferDeleteScenario: ScenarioDefinition = {
  name: "w6-mid-transfer-delete",
  prepare(workspace) {
    return prepare(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      methods: {
        "drive.upload": [
          uploadRule("upload-create", "node-gone", {
            gateFile: workspace.file("upload-gate"),
          }),
        ],
      },
    });
  },
  async run({ workspace, socket }) {
    const setup = prepareFakeSidecar(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      methods: {
        "drive.upload": [
          uploadRule("upload-create", "node-gone", {
            gateFile: workspace.file("upload-gate"),
          }),
        ],
      },
    });
    if ((await startAndWait(socket, setup)) !== "started") return;

    // Ensure the live watcher (not the first-run scan) observes the mutation.
    await waitForWatcherReady(setup.transcriptPath);
    const transcript = setup.transcriptPath;
    const target = join(workspace.root, "gone.txt");
    writeFileSync(target, "doomed");
    await waitForUploads(transcript, 1);
    // Delete while the upload is in flight, then let the debounce flush
    // before the transfer completes.
    unlinkSync(target);
    await sleep(1_200);
    writeFileSync(workspace.file("upload-gate"), "go");

    // The tiny tree trips the durable guard on a single delete.
    const deadline = Date.now() + 30_000;
    let resumed = false;
    for (;;) {
      const status = latestStatus(socket);
      if (status?.state === "guard-paused" && !resumed) {
        socket.send({ cmd: "Resume" });
        resumed = true;
      }
      if (trashCalls(transcript).includes("node-gone")) break;
      if (Date.now() > deadline) {
        throw new Error("w6-delete: delete was not trashed after the in-flight upload");
      }
      await sleep(50);
    }
    await waitForRowAbsent(workspace, "gone.txt");
    if (existsSync(target)) {
      throw new Error("w6-delete: local delete was resurrected by the transfer");
    }
    await shutdown(socket);
  },
};

/** A local rename lands while the revision upload is gated in flight. */
export const midTransferRenameScenario: ScenarioDefinition = {
  name: "w6-mid-transfer-rename",
  prepare(workspace) {
    return prepare(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      nodes: [fakeFile("node-ren", "old.txt", "v1")],
      methods: {
        "drive.upload": [
          uploadRule("upload-create", "node-ren"),
          uploadRule("upload-revision", "node-ren", {
            gateFile: workspace.file("upload-gate"),
          }),
          uploadRule("upload-renamed", "node-ren-renamed"),
        ],
      },
    });
  },
  async run({ workspace, socket }) {
    const setup = prepareFakeSidecar(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      nodes: [fakeFile("node-ren", "old.txt", "v1")],
      methods: {
        "drive.upload": [
          uploadRule("upload-create", "node-ren"),
          uploadRule("upload-revision", "node-ren", {
            gateFile: workspace.file("upload-gate"),
          }),
          uploadRule("upload-renamed", "node-ren-renamed"),
        ],
      },
    });
    if ((await startAndWait(socket, setup)) !== "started") return;

    // Ensure the live watcher (not the first-run scan) observes the mutation.
    await waitForWatcherReady(setup.transcriptPath);
    const transcript = setup.transcriptPath;
    const oldPath = join(workspace.root, "old.txt");
    const newPath = join(workspace.root, "renamed.txt");
    writeFileSync(oldPath, "v1");
    await waitForUploads(transcript, 1);
    await waitForRow(
      workspace,
      "old.txt",
      (row) => row.sync_state === "synced" && row.node_uid === "node-ren",
    );

    writeFileSync(oldPath, "v2");
    await waitForUploads(transcript, 2);
    // The revision upload owns the fd; the path can still be renamed.
    renameSync(oldPath, newPath);
    // Flush the rename batch while the revision transfer is still held.
    await sleep(1_200);
    writeFileSync(workspace.file("upload-gate"), "go");

    const deadline = Date.now() + 30_000;
    let resumed = false;
    for (;;) {
      const status = latestStatus(socket);
      if (status?.state === "guard-paused" && !resumed) {
        socket.send({ cmd: "Resume" });
        resumed = true;
      }
      try {
        await waitForRow(
          workspace,
          "renamed.txt",
          (row) =>
            row.sync_state === "synced" &&
            row.sha1 === createHash("sha1").update("v2").digest("hex"),
          1_000,
        );
        break;
      } catch {
        if (Date.now() > deadline) {
          throw new Error("w6-rename: renamed path did not converge");
        }
      }
    }
    const oldDeadline = Date.now() + 30_000;
    for (;;) {
      const status = latestStatus(socket);
      if (status?.state === "guard-paused") {
        socket.send({ cmd: "Resume" });
      }
      try {
        await waitForRowAbsent(workspace, "old.txt", 1_000);
        break;
      } catch {
        if (Date.now() > oldDeadline) {
          throw new Error("w6-rename: old path row did not disappear");
        }
      }
    }
    if (existsSync(oldPath)) {
      throw new Error("w6-rename: old path still exists");
    }
    await shutdown(socket);
  },
};

/**
 * Native-disk real-FUSE default-mode battery. No `PDS_SYNC_MODE` is set, so a
 * new root must resolve to placeholders and mount the sync root. A missing
 * mount or a `MountUnavailable`/`Failed` notice is a loud failure: placeholder
 * evidence is impossible without a real kernel mount.
 */
export const defaultModeFuseBatteryScenario: ScenarioDefinition = {
  name: "w6-default-mode-fuse-battery",
  prepare(workspace) {
    const content = "default-mode placeholder payload";
    return prepare(workspace, {
      root: { ...DEFAULT_ROOT },
      children: { root: [fakeFile("node-default", "default.txt", content)] },
      methods: {
        "drive.download": [
          {
            downloadContents: { "node-default": content },
            result: { transferId: "download-default" },
            after: [
              { method: "transfer.done", params: { transferId: "download-default" } },
            ],
          },
        ],
        "drive.upload": [uploadRule("upload-created", "node-created")],
      },
    }, null);
  },
  async run({ workspace, socket }) {
    const content = "default-mode placeholder payload";
    const setup = prepareFakeSidecar(
      workspace,
      {
        root: { ...DEFAULT_ROOT },
        children: { root: [fakeFile("node-default", "default.txt", content)] },
        methods: {
          "drive.download": [
            {
              downloadContents: { "node-default": content },
              result: { transferId: "download-default" },
              after: [
                { method: "transfer.done", params: { transferId: "download-default" } },
              ],
            },
          ],
          "drive.upload": [uploadRule("upload-created", "node-created")],
        },
      },
      { mode: null },
    );
    releaseAuth(setup);
    const ready = await socket.waitFor(
      (update) =>
        update.update === "EngineStarted" ||
        update.update === "MountUnavailable" ||
        update.update === "Failed",
      { timeoutMs: 30_000 },
    );
    if (ready.update !== "EngineStarted") {
      throw new Error(
        "w6 default-mode battery: PREREQUISITE UNMET — the engine did not start a real " +
          `placeholder mount: ${JSON.stringify(ready)}`,
      );
    }
    await waitForStatus(socket, (status) => Number(status.synced_nodes ?? 0) >= 1);

    const mounts = rootMounts(workspace.root);
    if (mounts.length !== 1) {
      throw new Error(
        `w6 default-mode battery: expected one real FUSE mount, observed ${JSON.stringify(mounts)}`,
      );
    }

    const hydrated = readFileSync(join(workspace.root, "default.txt"), "utf8");
    if (hydrated !== content) {
      throw new Error(
        `w6 default-mode battery: hydrated ${JSON.stringify(hydrated)}, expected ${JSON.stringify(content)}`,
      );
    }
    const backing = join(engineStateDir(workspace.root, workspace.xdgData), "backing", "default.txt");
    if (!existsSync(backing) || readFileSync(backing, "utf8") !== content) {
      throw new Error("w6 default-mode battery: hydrated bytes are missing from the backing cache");
    }

    writeFileSync(join(workspace.root, "created.txt"), "created through the mount");
    await waitForRow(
      workspace,
      "created.txt",
      (row) =>
        row.sync_state === "synced" &&
        row.sha1 === createHash("sha1").update("created through the mount").digest("hex"),
    );
    const uploads = await waitForUploads(setup.transcriptPath, 1);
    if (!uploads.some((request) => request.name === "created.txt")) {
      throw new Error("w6 default-mode battery: write-through create was not uploaded");
    }

    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited", { timeoutMs: 15_000 });
    const leftover = rootMounts(workspace.root);
    if (leftover.length > 0) {
      throw new Error(
        `w6 default-mode battery: shutdown left a FUSE mount behind: ${JSON.stringify(leftover)}`,
      );
    }
  },
};

/**
 * One controlled Status payload for strict cross-engine comparison. After the
 * startup projection settles, the capture window starts at `SetCacheCap`, so
 * only the resulting Status (instance, seq, mode, cap, state) is observed.
 */
export const strictCapStatusScenario: ScenarioDefinition = {
  name: "w6-strict-cap-status",
  prepare(workspace) {
    return prepare(workspace, { root: { ...DEFAULT_ROOT }, children: { root: [] } });
  },
  async run({ workspace, socket }) {
    const setup = prepareFakeSidecar(
      workspace,
      { root: { ...DEFAULT_ROOT }, children: { root: [] } },
      { mode: MIRROR_ENV },
    );
    await startAndWait(socket, setup);
    await waitForStatus(socket, (status) => status.state === "running");
    await sleep(1_000);
    socket.resetCapture();
    socket.captureUntilUpdate("Status");
    socket.send({ cmd: "SetCacheCap", cap: 123456 });
    await waitForStatus(socket, (status) => String(status.cache_cap ?? "") === "123456");
    // Capture already stopped at the status; keep it in the observation. The
    // Exited line is intentionally ignored by the stopped capture window.
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited", { timeoutMs: 15_000 }).catch(() => null);
  },
};

/**
 * One Activity payload for strict vocabulary parity. A symlink is skipped by
 * both engines; the legacy wire vocabulary is PascalCase (`Skipped`), which is
 * what the shell's filters and labels match against.
 */
export const activityVocabularyScenario: ScenarioDefinition = {
  name: "w6-activity-vocabulary",
  prepare(workspace) {
    return prepare(workspace, { root: { ...DEFAULT_ROOT }, children: { root: [] } });
  },
  async run({ workspace, socket }) {
    const setup = prepareFakeSidecar(
      workspace,
      { root: { ...DEFAULT_ROOT }, children: { root: [] } },
      { mode: MIRROR_ENV },
    );
    await startAndWait(socket, setup);
    await waitForWatcherReady(setup.transcriptPath);

    socket.resetCapture();
    socket.captureUntilUpdate("Activity");
    symlinkSync("missing-target", join(workspace.root, "link.txt"));
    await socket.waitForUpdate("Activity", { timeoutMs: 20_000 });
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited", { timeoutMs: 15_000 }).catch(() => null);
  },
};

export const w6Scenarios = [
  noEnvFirstRunScenario,
  mirrorFirstRunLayoutScenario,
  midTransferEditScenario,
  midTransferDeleteScenario,
  midTransferRenameScenario,
];
