import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { existsSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { externalStateDb, inRootStateDb, stateDbCandidates } from "../layout.ts";
import type { ScenarioDefinition } from "../scenario.ts";
import { prepareFakeSidecar, releaseAuth } from "../drill.ts";
import { DEFAULT_ROOT, type FakeNode, type FakeNotification } from "../sidecar/script.ts";
import type { EngineSocket } from "../socket.ts";
import type { IsolatedWorkspace } from "../workspace.ts";

/**
 * Mid-transfer self-event regression.
 *
 * A local create uploads `v1`; while that upload is gated open, the user
 * writes `v2`. When the first transfer completes, the sidecar echoes the
 * upload to the event stream (`node_created`, `node_updated`, `tree_refresh`)
 * *before* the debounced local edit uploads the follow-up revision.
 *
 * A correct engine recognises the echo as its own head (remote SHA-1 equals
 * the just-uploaded `synced_sha1`), leaves the newer local `v2` pending, and
 * uploads it as the next revision. It must not treat the local edit as a
 * remote conflict, must not create a `(conflict …)` copy, must not re-download
 * its own head over `v2`, and must converge on one node whose final content is
 * the newest bytes.
 */

const MIRROR_ENV = "mirror" as const;

function sha1(content: string): string {
  return createHash("sha1").update(content).digest("hex");
}

function selfNode(content: string): FakeNode {
  return {
    uid: "node-self",
    parentUid: "root",
    name: "self.txt",
    type: "file",
    size: Buffer.byteLength(content),
    mtime: 1_700_000_000,
    sha1: sha1(content),
    treeEventScopeId: "scope-main",
  };
}

function driveEvent(eventId: string, type: string, nodeUid?: string): FakeNotification {
  return {
    method: "drive.event",
    params: {
      scopeId: "scope-main",
      eventId,
      type,
      ...(nodeUid === undefined ? {} : { nodeUid }),
    },
  };
}

function script(workspace: IsolatedWorkspace, uploaded: string) {
  return {
    root: { ...DEFAULT_ROOT },
    children: { root: [] },
    nodes: [selfNode(uploaded)],
    methods: {
      "drive.upload": [
        {
          gateFile: workspace.file("upload-gate"),
          result: { transferId: "upload-create" },
          after: [
            {
              method: "transfer.done",
              params: { transferId: "upload-create", nodeUid: "node-self" },
            },
            // The same upload echoed back as a remote change, plus a tree
            // refresh, before the follow-up revision is allowed to start.
            driveEvent("evt-self-created", "node_created", "node-self"),
            driveEvent("evt-self-updated", "node_updated", "node-self"),
            driveEvent("evt-self-refresh", "tree_refresh"),
          ],
        },
        {
          result: { transferId: "upload-revision" },
          after: [
            {
              method: "transfer.done",
              params: { transferId: "upload-revision", nodeUid: "node-self" },
            },
          ],
        },
      ],
      // Before the local create, the remote root is empty. The tree_refresh
      // that follows the echo sees the uploaded node.
      "drive.listChildren": [
        { result: { nodes: [] } },
        { result: { nodes: [selfNode(uploaded)] } },
      ],
      // Give the engine real bytes if it (incorrectly) re-downloads its own
      // head; the inspection then observes v1 replacing the newer v2 on disk.
      "drive.download": [
        {
          downloadContents: { "node-self": uploaded },
          result: { transferId: "download-self" },
          after: [
            {
              method: "transfer.done",
              params: { transferId: "download-self", nodeUid: "node-self" },
            },
          ],
        },
      ],
    },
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

function prepare(workspace: IsolatedWorkspace) {
  const setup = prepareFakeSidecar(workspace, script(workspace, "v1"), {
    mode: MIRROR_ENV,
  });
  return { env: setup.env, capture: captureFor(workspace, setup.transcriptPath) };
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

function transcriptRequests(transcriptPath: string, method: string): Record<string, unknown>[] {
  if (!existsSync(transcriptPath)) return [];
  const out: Record<string, unknown>[] = [];
  for (const line of readFileSync(transcriptPath, "utf8").split("\n")) {
    if (line.trim() === "") continue;
    try {
      const event = JSON.parse(line) as {
        direction?: string;
        method?: string;
        params?: Record<string, unknown>;
      };
      if (event.direction === "request" && event.method === method) {
        out.push((event.params ?? {}) as Record<string, unknown>);
      }
    } catch {
      // Partial line while the sidecar writes; the caller polls.
    }
  }
  return out;
}

async function waitForRequest(
  transcriptPath: string,
  method: string,
  count: number,
  timeoutMs = 30_000,
): Promise<Record<string, unknown>[]> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const requests = transcriptRequests(transcriptPath, method);
    if (requests.length >= count) return requests;
    if (Date.now() > deadline) {
      throw new Error(
        `w6-self-event: expected ${count} ${method} request(s), saw ${requests.length}`,
      );
    }
    await sleep(25);
  }
}

async function waitForWatcherReady(transcriptPath: string): Promise<void> {
  await waitForRequest(transcriptPath, "drive.events.start", 1);
  // Go attaches its inotify watcher immediately after events.start; leave one
  // beat so the write is a live watcher event, not a first-run scan leftover.
  await sleep(500);
}

function readNodeRows(workspace: IsolatedWorkspace): Record<string, unknown>[] {
  const dbPath = stateDbCandidates(workspace.root, workspace.xdgData).find((candidate) =>
    existsSync(candidate),
  );
  if (!dbPath) return [];
  const db = new Database(dbPath, { readonly: true });
  try {
    return db.query("SELECT * FROM nodes").all() as Record<string, unknown>[];
  } finally {
    db.close();
  }
}

/**
 * Drive the deterministic ordering and assert the user-visible invariants.
 * The whole check lives inside `run` because `runScenario` removes the
 * workspace before the caller sees the observation; the thrown message carries
 * the exact final state for the failure report.
 */
export const midTransferSelfEventScenario: ScenarioDefinition = {
  name: "w6-mid-transfer-self-event",
  prepare,
  async run({ workspace, socket }) {
    const setup = prepareFakeSidecar(workspace, script(workspace, "v1"), {
      mode: MIRROR_ENV,
    });
    releaseAuth(setup);
    await socket.waitFor(
      (update) => update.update === "EngineStarted" || update.update === "Failed",
      { timeoutMs: 30_000 },
    );
    if (socket.updates.some((update) => update.update === "Failed")) {
      throw new Error("w6-self-event: engine failed before starting");
    }
    await waitForWatcherReady(setup.transcriptPath);

    const target = join(workspace.root, "self.txt");
    writeFileSync(target, "v1");
    await waitForRequest(setup.transcriptPath, "drive.upload", 1);
    // The create upload is gated in flight. The local edit reaches the disk
    // while the engine is blocked in the transfer, so the echo is applied
    // while newer content is already present.
    writeFileSync(target, "v2");
    await sleep(250);
    writeFileSync(workspace.file("upload-gate"), "go");

    // Wait for the follow-up upload (the revision on the good path, the
    // conflict copy on the buggy path) so the scenario has progressed before
    // inspecting. A timeout is not thrown here: the invariants below explain
    // the real outcome.
    await waitForRequest(setup.transcriptPath, "drive.upload", 2).catch(() => []);
    await sleep(750);
    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited", { timeoutMs: 15_000 }).catch(() => null);
    await sleep(100);

    const rootEntries = readdirSync(workspace.root).sort();
    const content = existsSync(target) ? readFileSync(target, "utf8") : null;
    const rows = readNodeRows(workspace);
    const uploadNames = transcriptRequests(setup.transcriptPath, "drive.upload").map((params) =>
      String(params.name ?? ""),
    );
    const downloadUids = transcriptRequests(setup.transcriptPath, "drive.download").map((params) =>
      String(params.nodeUid ?? ""),
    );
    const activities = socket.updates
      .filter((update) => update.update === "Activity")
      .map((update) => ({ kind: update.kind, path: update.path }));

    const problems: string[] = [];
    if (rows.length !== 1) {
      problems.push(`expected one DB node row, saw ${rows.length}: ${JSON.stringify(rows)}`);
    }
    const row = rows[0];
    if (row && row.local_path !== "self.txt") {
      problems.push(`node row path is ${String(row.local_path)}, expected self.txt`);
    }
    if (row && row.node_uid !== "node-self") {
      problems.push(`node row uid is ${String(row.node_uid)}, expected node-self`);
    }
    if (row && row.sync_state !== "synced") {
      problems.push(`node row sync_state is ${String(row.sync_state)}, expected synced`);
    }
    if (content !== "v2") {
      problems.push(`final local content is ${JSON.stringify(content)}, expected "v2"`);
    }
    if (row && row.sha1 !== sha1("v2")) {
      problems.push(`node row sha1 is ${String(row.sha1)}, expected the v2 digest`);
    }
    if (row && row.synced_sha1 !== sha1("v2")) {
      problems.push(`node row synced_sha1 is ${String(row.synced_sha1)}, expected the v2 digest`);
    }
    const conflicts = rootEntries.filter((name) => /\(conflict /.test(name));
    if (conflicts.length > 0) {
      problems.push(`conflict copy created: ${JSON.stringify(conflicts)}`);
    }
    if (downloadUids.includes("node-self")) {
      problems.push(`own head was re-downloaded: drive.download ${JSON.stringify(downloadUids)}`);
    }
    if (problems.length > 0) {
      throw new Error(
        [
          "w6-self-event: mid-transfer self-event was not coalesced",
          ...problems.map((problem) => `- ${problem}`),
          `state: ${JSON.stringify({ rootEntries, content, rows, uploadNames, downloadUids, activities })}`,
        ].join("\n"),
      );
    }
  },
};
