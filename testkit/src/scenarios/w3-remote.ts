import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { existsSync, readFileSync, readdirSync, utimesSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { externalStateDb, stateDbCandidates } from "../layout.ts";
import type { ScenarioDefinition } from "../scenario.ts";
import {
  DEFAULT_ROOT,
  fakeSidecarEntry,
  typescriptRuntime,
  type FakeNode,
  type FakeNotification,
  type FakeSidecarScript,
} from "../sidecar/script.ts";
import type { IsolatedWorkspace } from "../workspace.ts";

const TIMEOUT_MS = 15_000;

function folder(uid: string, parentUid: string, name: string): FakeNode {
  return {
    uid,
    parentUid,
    name,
    type: "folder",
    size: null,
    mtime: 1_700_000_000,
    sha1: null,
    treeEventScopeId: "scope-main",
  };
}

function file(uid: string, parentUid: string, name: string, content: string): FakeNode {
  return {
    uid,
    parentUid,
    name,
    type: "file",
    size: Buffer.byteLength(content),
    mtime: 1_700_000_000,
    sha1: createHash("sha1").update(content).digest("hex"),
    treeEventScopeId: "scope-main",
  };
}

function event(params: {
  eventId: string;
  type: string;
  nodeUid?: string;
  parentNodeUid?: string;
  isTrashed?: boolean;
}): FakeNotification {
  return {
    method: "drive.event",
    params: {
      scopeId: "scope-main",
      eventId: params.eventId,
      type: params.type,
      ...(params.nodeUid === undefined ? {} : { nodeUid: params.nodeUid }),
      ...(params.parentNodeUid === undefined ? {} : { parentNodeUid: params.parentNodeUid }),
      ...(params.isTrashed === undefined ? {} : { isTrashed: params.isTrashed }),
    },
  };
}

function prepareWith(workspace: IsolatedWorkspace, script: FakeSidecarScript) {
  const scriptPath = workspace.file("sidecar-script.json");
  const transcriptPath = workspace.file("sidecar-calls.jsonl");
  const authGate = join(workspace.logsDir, "auth-gate");
  writeFileSync(scriptPath, `${JSON.stringify({
    ...script,
    auth: { ...script.auth, gateFile: authGate },
  }, null, 2)}\n`);
  return {
    env: {
      PDS_SYNC_MODE: "mirror",
      PDS_SIDECAR_CMD: `${typescriptRuntime()} ${fakeSidecarEntry()}`,
      PDS_FAKE_SIDECAR_SCRIPT: scriptPath,
      PDS_FAKE_SIDECAR_LOG: transcriptPath,
    },
    capture: {
      dbPath: join(workspace.root, ".pds", "state.db"),
      dbPathFallbacks: [externalStateDb(workspace.root, workspace.xdgData)],
      fsRoot: workspace.root,
      fsExclude: [".pds", ".pds-vfs-backing"],
      sidecarTranscript: transcriptPath,
    },
  };
}

function releaseAuth(workspace: IsolatedWorkspace): void {
  writeFileSync(join(workspace.logsDir, "auth-gate"), "go");
}

async function waitUntil(
  predicate: () => boolean,
  description: string,
  timeoutMs = TIMEOUT_MS,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`testkit: timed out waiting for ${description}`);
}

function conflictEntry(root: string, base: string): string | undefined {
  return readdirSync(root).find((name) => name.startsWith(`${base} (conflict `));
}

/** Waits until the engine persisted the event cursor for the scope. */
async function waitForCursor(
  workspace: IsolatedWorkspace,
  eventId: string,
): Promise<void> {
  const dbPaths = stateDbCandidates(workspace.root, workspace.xdgData);
  await waitUntil(() => {
    for (const dbPath of dbPaths) {
      if (!existsSync(dbPath)) continue;
      try {
        const db = new Database(dbPath, { readonly: true });
        try {
          const row = db
            .query("SELECT event_id FROM event_cursor WHERE scope_id = ?")
            .get("scope-main") as { event_id?: string } | null;
          if (row?.event_id === eventId) return true;
        } finally {
          db.close();
        }
      } catch {
        // The engine may be mid-write; retry until the deadline.
      }
    }
    return false;
  }, `event cursor ${eventId}`);
}

/** Returns whether the row is parked as a stale-base remote conflict. */
function isParked(workspace: IsolatedWorkspace, rel: string): boolean {
  const rootsDir = join(workspace.xdgData, "proton-drive-sync", "roots");
  const legacy = join(workspace.root, ".pds", "state.db");
  const candidates = existsSync(rootsDir)
    ? readdirSync(rootsDir).map((key) => join(rootsDir, key, "state.db"))
    : [];
  if (existsSync(legacy)) candidates.push(legacy);
  for (const dbPath of candidates) {
    try {
      const db = new Database(dbPath, { readonly: true });
      try {
        const row = db
          .query("SELECT remote_conflicted FROM nodes WHERE local_path = ?")
          .get(rel) as { remote_conflicted?: number } | null;
        if (row?.remote_conflicted === 1) return true;
      } finally {
        db.close();
      }
    } catch {
      // The engine may be mid-write; retry until the deadline.
    }
  }
  return false;
}

/** Waits until the fake sidecar transcript contains a method request. */
async function waitForSidecarMethod(workspace: IsolatedWorkspace, method: string): Promise<void> {
  const transcript = workspace.file("sidecar-calls.jsonl");
  await waitUntil(
    () => existsSync(transcript) && readFileSync(transcript, "utf8").includes(`"method":"${method}"`),
    `sidecar ${method} request`,
  );
}

async function startAndStop(ctx: {
  workspace: IsolatedWorkspace;
  socket: import("../socket.ts").EngineSocket;
}): Promise<void> {
  ctx.socket.captureUntilUpdate("EngineStarted");
  releaseAuth(ctx.workspace);
  await ctx.socket.waitForUpdate("EngineStarted", { timeoutMs: 30_000 });
}

async function shutdown(ctx: {
  socket: import("../socket.ts").EngineSocket;
  engine: import("../process.ts").ManagedProcess;
}): Promise<void> {
  ctx.socket.send({ cmd: "Shutdown" });
  await ctx.engine.waitForExit(TIMEOUT_MS);
}

/** F6: a remote trash event removes the local folder and advances the cursor. */
export const remoteDeleteScenario: ScenarioDefinition = {
  name: "w3-remote-delete",
  prepare(workspace) {
    return prepareWith(workspace, {
      auth: { loggedIn: true, email: "fixture@example.invalid" },
      root: { ...DEFAULT_ROOT },
      children: { root: [folder("node-trash", "root", "TrashMe")] },
      eventsStart: {
        notifications: [
          event({ eventId: "evt-del-1", type: "node_deleted", nodeUid: "node-trash" }),
        ],
      },
    });
  },
  async run(ctx) {
    await startAndStop(ctx);
    await waitForCursor(ctx.workspace, "evt-del-1");
    await waitUntil(
      () => !existsSync(join(ctx.workspace.root, "TrashMe")),
      "remote delete to remove TrashMe",
    );
    await shutdown(ctx);
  },
};

/** F6: remote rename then move, each resolved by node UID and rekeyed. */
export const remoteRenameMoveScenario: ScenarioDefinition = {
  name: "w3-remote-rename-move",
  prepare(workspace) {
    const renamed = folder("node-docs", "root", "Docs2");
    const moved = folder("node-docs", "node-archive", "Docs2");
    return prepareWith(workspace, {
      auth: { loggedIn: true, email: "fixture@example.invalid" },
      root: { ...DEFAULT_ROOT },
      children: {
        root: [folder("node-docs", "root", "Documents"), folder("node-archive", "root", "Archive")],
      },
      methods: {
        "drive.getNode": [{ result: renamed }, { result: moved }],
      },
      eventsStart: {
        notifications: [
          event({ eventId: "evt-rename", type: "node_updated", nodeUid: "node-docs" }),
          event({ eventId: "evt-move", type: "node_updated", nodeUid: "node-docs" }),
        ],
      },
    });
  },
  async run(ctx) {
    await startAndStop(ctx);
    await waitForCursor(ctx.workspace, "evt-move");
    await waitUntil(
      () =>
        existsSync(join(ctx.workspace.root, "Archive", "Docs2")) &&
        !existsSync(join(ctx.workspace.root, "Documents")),
      "rename then move to materialize Archive/Docs2",
    );
    await shutdown(ctx);
  },
};

/** F6/TG-02: child update before its moved parent lands at the final path. */
export const remoteChildBeforeParentScenario: ScenarioDefinition = {
  name: "w3-remote-child-before-parent",
  prepare(workspace) {
    return prepareWith(workspace, {
      auth: { loggedIn: true, email: "fixture@example.invalid" },
      root: { ...DEFAULT_ROOT },
      children: {
        root: [folder("node-docs", "root", "Documents")],
        "node-docs": [folder("node-nested", "node-docs", "Nested")],
      },
      methods: {
        "drive.getNode": [
          { result: folder("node-nested", "node-docs", "Nested") },
          { result: folder("node-docs", "node-outer", "Documents") },
          { result: folder("node-outer", "root", "Outer") },
        ],
      },
      eventsStart: {
        notifications: [
          event({ eventId: "evt-child", type: "node_updated", nodeUid: "node-nested" }),
          event({ eventId: "evt-parent", type: "node_updated", nodeUid: "node-docs" }),
        ],
      },
    });
  },
  async run(ctx) {
    await startAndStop(ctx);
    await waitForCursor(ctx.workspace, "evt-parent");
    await waitUntil(
      () =>
        existsSync(join(ctx.workspace.root, "Outer", "Documents", "Nested")) &&
        !existsSync(join(ctx.workspace.root, "Documents")),
      "moved parent to rekey the previously updated child",
    );
    await shutdown(ctx);
  },
};

/** F6 cursor: replaying an event is harmless and the marker advances the cursor. */
export const remoteCursorReplayScenario: ScenarioDefinition = {
  name: "w3-remote-cursor-replay",
  prepare(workspace) {
    return prepareWith(workspace, {
      auth: { loggedIn: true, email: "fixture@example.invalid" },
      root: { ...DEFAULT_ROOT },
      children: {
        root: [folder("node-a", "root", "A"), folder("node-b", "root", "B")],
      },
      eventsStart: {
        notifications: [
          event({ eventId: "evt-1", type: "node_deleted", nodeUid: "node-a" }),
          // Replay of the same event must not duplicate work.
          event({ eventId: "evt-1", type: "node_deleted", nodeUid: "node-a" }),
          event({ eventId: "evt-3", type: "fast_forward" }),
        ],
      },
    });
  },
  async run(ctx) {
    await startAndStop(ctx);
    await waitForCursor(ctx.workspace, "evt-3");
    await waitUntil(
      () =>
        !existsSync(join(ctx.workspace.root, "A")) && existsSync(join(ctx.workspace.root, "B")),
      "replayed delete to leave B intact",
    );
    await shutdown(ctx);
  },
};

/**
 * F7: a remote folder lands on a path already used by another remote node.
 * The existing local item is renamed aside (keep-both), never overwritten.
 */
export const remoteConflictScenario: ScenarioDefinition = {
  name: "w3-remote-conflict",
  prepare(workspace) {
    return prepareWith(workspace, {
      auth: { loggedIn: true, email: "fixture@example.invalid" },
      root: { ...DEFAULT_ROOT },
      children: {
        root: [folder("node-a", "root", "A"), folder("node-b", "root", "B")],
      },
      methods: {
        "drive.getNode": [{ result: folder("node-b", "root", "A") }],
      },
      eventsStart: {
        notifications: [
          event({ eventId: "evt-collision", type: "node_updated", nodeUid: "node-b" }),
        ],
      },
    });
  },
  async run(ctx) {
    await startAndStop(ctx);
    await waitForCursor(ctx.workspace, "evt-collision");
    await waitUntil(
      () => conflictEntry(ctx.workspace.root, "A") !== undefined,
      "the displaced local folder to get a conflict name",
    );
    await waitUntil(
      () => !existsSync(join(ctx.workspace.root, "B")),
      "the moved remote folder to leave its old path",
    );
    await shutdown(ctx);
  },
};

/**
 * F7 stale-base: a revision upload rejected with 409 is parked exactly once,
 * without a retry loop or a premature conflict copy. The initial download is
 * gated so the scenario can install the deterministic temp file the fake
 * sidecar cannot write itself; healing is covered by the focused Rust tests.
 */
export const remoteStaleBaseParkScenario: ScenarioDefinition = {
  name: "w3-remote-stale-base-park",
  prepare(workspace) {
    const base = "remote base";
    const downloadGate = join(workspace.logsDir, "download-gate");
    return prepareWith(workspace, {
      auth: { loggedIn: true, email: "fixture@example.invalid" },
      root: { ...DEFAULT_ROOT },
      children: { root: [file("node-hello", "root", "hello.txt", base)] },
      methods: {
        "drive.download": [
          {
            gateFile: downloadGate,
            result: { transferId: "t-download" },
            after: [
              {
                method: "transfer.done",
                params: { transferId: "t-download", nodeUid: "node-hello" },
              },
            ],
          },
        ],
        "drive.upload": [
          {
            error: {
              code: 1005,
              message: "POST /revisions 409 'Current revision is no longer up to date'",
            },
          },
        ],
      },
    });
  },
  async run(ctx) {
    ctx.socket.captureUntilUpdate("EngineStarted");
    releaseAuth(ctx.workspace);
    await waitForSidecarMethod(ctx.workspace, "drive.download");
    // The engine truncated the transfer temp; install the bytes the fake
    // sidecar would have written, then release its response.
    const tempName = `.pds-${createHash("sha1").update("hello.txt").digest("hex")}.pds-part`;
    writeFileSync(join(ctx.workspace.root, tempName), "remote base");
    writeFileSync(join(ctx.workspace.logsDir, "download-gate"), "go");

    await ctx.socket.waitForUpdate("EngineStarted", { timeoutMs: 30_000 });
    // EngineStarted precedes watcher attachment in mirror mode; keep touching
    // the file until a post-attach write reaches the upload path and parks.
    const deadline = Date.now() + 10_000;
    while (!isParked(ctx.workspace, "hello.txt")) {
      if (Date.now() >= deadline) {
        throw new Error("testkit: stale-base parking never observed");
      }
      writeFileSync(join(ctx.workspace.root, "hello.txt"), "local edit");
      utimesSync(join(ctx.workspace.root, "hello.txt"), 1_700_000_500, 1_700_000_500);
      // Give the 500 ms debounce time to settle before the next attempt.
      await new Promise((resolve) => setTimeout(resolve, 750));
    }
    // Parked means no conflict copy and no second attempt.
    if (conflictEntry(ctx.workspace.root, "hello") !== undefined) {
      throw new Error("testkit: conflict copy created while the upload was parked");
    }
    await shutdown(ctx);
  },
};

/** F6: an auth failure parks the event and never advances the cursor. */
export const remoteAuthParkScenario: ScenarioDefinition = {
  name: "w3-remote-auth-park",
  prepare(workspace) {
    return prepareWith(workspace, {
      auth: { loggedIn: true, email: "fixture@example.invalid" },
      root: { ...DEFAULT_ROOT },
      children: { root: [] },
      methods: {
        "drive.getNode": [
          { error: { code: 1001, message: "authentication required" } },
          { error: { code: 1001, message: "authentication required" } },
        ],
      },
      eventsStart: {
        notifications: [
          event({ eventId: "evt-auth", type: "node_created", nodeUid: "node-late" }),
          event({ eventId: "evt-after-auth", type: "fast_forward" }),
        ],
      },
    });
  },
  async run(ctx) {
    // The auth failure is surfaced through the normal auth-required path; the
    // buffered events are then replayed only after a successful sign-in.
    ctx.socket.captureUntilUpdate("EngineStarted");
    releaseAuth(ctx.workspace);
    await ctx.socket.waitForUpdate("EngineStarted", { timeoutMs: 30_000 });
    // Give the event stream time to attempt the gated node fetch so the
    // observation proves the auth failure parked the event.
    await waitForSidecarMethod(ctx.workspace, "drive.getNode");
    await new Promise((resolve) => setTimeout(resolve, 300));
    await shutdown(ctx);
  },
};

export const w3RemoteScenarios = [
  remoteDeleteScenario,
  remoteRenameMoveScenario,
  remoteChildBeforeParentScenario,
  remoteCursorReplayScenario,
  remoteConflictScenario,
  remoteStaleBaseParkScenario,
  remoteAuthParkScenario,
];
