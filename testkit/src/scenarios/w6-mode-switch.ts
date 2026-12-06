import { createHash } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { prepareFakeSidecar, releaseAuth } from "../drill.ts";
import { stateDbCandidates } from "../layout.ts";
import type { ScenarioDefinition } from "../scenario.ts";
import {
  DEFAULT_ROOT,
  type FakeNode,
  type FakeRule,
} from "../sidecar/script.ts";
import type { EngineSocket, WireUpdate } from "../socket.ts";
import type { IsolatedWorkspace } from "../workspace.ts";

/**
 * Live placeholders → mirror `SetMode` regression.
 *
 * The first session starts in the default placeholder layout, so bootstrap
 * records `materialized_for_mirror = 0` without downloading. A `SetMode`
 * switch then rebuilds the session in mirror mode and enters the post-initial
 * materialization branch (`initial_sync_done = 1`, `materialized_for_mirror !=
 * 1`) — the path that must not abort bootstrap into a `getRoot`/`listChildren`
 * re-enumeration loop.
 *
 * The scripted sidecar fails the first `flaky.txt` download and succeeds on
 * the retry, while the second remote node has a 260-byte name component. The
 * scenario asserts:
 *
 * - `ModeSwitched`, a second `AuthOk`, and `EngineStarted` still arrive,
 * - the retried download installs the file without another tree enumeration,
 * - `drive.events.start` runs for the rebuilt session,
 * - the overlong path produces one `Skipped` activity and no transfer.
 */

const LONG_COMPONENT = `${"l".repeat(256)}.txt`;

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

function failedThenOkDownloads(): FakeRule[] {
  return [
    {
      result: { transferId: "download-failed" },
      after: [
        {
          method: "transfer.error",
          params: {
            transferId: "download-failed",
            code: 1003,
            message: "rate limited",
            retryable: true,
            retryAfter: 0.05,
          },
        },
      ],
    },
    {
      result: { transferId: "download-ok" },
      after: [
        {
          method: "transfer.done",
          params: { transferId: "download-ok" },
        },
      ],
      downloadContent: "eventual",
    },
  ];
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForUpdate(
  socket: EngineSocket,
  predicate: (update: WireUpdate) => boolean,
  label: string,
  timeoutMs = 30_000,
): Promise<WireUpdate> {
  try {
    return await socket.waitFor(predicate, { timeoutMs });
  } catch (error) {
    throw new Error(
      `w6-mode-switch: timed out waiting for ${label}: ${String(error)}`,
    );
  }
}

async function waitUntil(
  predicate: () => boolean,
  label: string,
  timeoutMs = 30_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (predicate()) return;
    if (Date.now() > deadline) {
      throw new Error(`w6-mode-switch: timed out waiting for ${label}`);
    }
    await sleep(50);
  }
}

function captureFor(workspace: IsolatedWorkspace, transcriptPath: string) {
  return {
    dbPath: join(workspace.root, ".pds", "state.db"),
    dbPathFallbacks: stateDbCandidates(workspace.root, workspace.xdgData).slice(1),
    fsRoot: workspace.root,
    fsExclude: [".pds", ".pds-vfs-backing"],
    sidecarTranscript: transcriptPath,
  };
}

function transcriptRequests(
  transcriptPath: string,
): { method?: string; params?: Record<string, unknown> }[] {
  if (!existsSync(transcriptPath)) return [];
  return readFileSync(transcriptPath, "utf8")
    .split("\n")
    .filter((line) => line.trim() !== "")
    .flatMap((line) => {
      try {
        const event = JSON.parse(line) as {
          direction?: string;
          method?: string;
          params?: Record<string, unknown>;
        };
        return event.direction === "request" ? [event] : [];
      } catch {
        return [];
      }
    });
}

export const placeholderToMirrorSetModeScenario: ScenarioDefinition = {
  name: "w6-mode-switch-placeholders-to-mirror",
  prepare(workspace) {
    const setup = prepareFakeSidecar(
      workspace,
      {
        root: { ...DEFAULT_ROOT },
        children: {
          root: [
            fakeFile("node-flaky", "flaky.txt", "eventual"),
            fakeFile("node-long", LONG_COMPONENT, "unreachable"),
          ],
        },
        methods: { "drive.download": failedThenOkDownloads() },
      },
      // No PDS_SYNC_MODE: a brand-new root defaults to placeholders, and the
      // persisted `SetMode` switch below is what selects mirror.
      { mode: null },
    );
    return {
      env: setup.env,
      capture: captureFor(workspace, setup.transcriptPath),
    };
  },
  async run({ workspace, socket }) {
    writeFileSync(join(workspace.logsDir, "auth-gate"), "go");
    try {
      await waitForUpdate(
        socket,
        (update) => update.update === "AuthOk",
        "AuthOk (placeholder session)",
      );
      await waitForUpdate(
        socket,
        (update) => update.update === "EngineStarted",
        "EngineStarted (placeholder session)",
      );
      if (socket.updates.some((update) => update.update === "MountUnavailable")) {
        throw new Error(
          "w6-mode-switch: FUSE was unavailable; the placeholder session was downgraded",
        );
      }

      socket.send({ cmd: "SetMode", mode: "mirror" });
      await waitForUpdate(
        socket,
        (update) => update.update === "ModeSwitched",
        "ModeSwitched",
      );
      await waitForUpdate(
        socket,
        (update) => update.update === "AuthOk",
        "AuthOk (mirror session)",
      );
      await waitForUpdate(
        socket,
        (update) => update.update === "EngineStarted",
        "EngineStarted (mirror session)",
      );

      const target = join(workspace.root, "flaky.txt");
      await waitUntil(
        () =>
          existsSync(target) && readFileSync(target, "utf8") === "eventual",
        "the retried mirror download",
      );
      if (existsSync(join(workspace.root, LONG_COMPONENT))) {
        throw new Error(
          "w6-mode-switch: the overlong remote path was materialized",
        );
      }

      const transcriptPath = workspace.file("sidecar-calls.jsonl");
      const requests = transcriptRequests(transcriptPath);
      const count = (method: string): number =>
        requests.filter((request) => request.method === method).length;
      const downloads = (uid: string): number =>
        requests.filter(
          (request) =>
            request.method === "drive.download" &&
            request.params?.nodeUid === uid,
        ).length;

      if (count("drive.listChildren") !== 1) {
        throw new Error(
          `w6-mode-switch: expected exactly one tree enumeration, saw ${count(
            "drive.listChildren",
          )}`,
        );
      }
      if (count("drive.getRoot") !== 2) {
        throw new Error(
          `w6-mode-switch: expected one getRoot per session, saw ${count(
            "drive.getRoot",
          )} (bootstrap re-enumeration loop)`,
        );
      }
      if (count("drive.events.start") < 2) {
        throw new Error(
          `w6-mode-switch: the mirror session never started the event stream (${count(
            "drive.events.start",
          )})`,
        );
      }
      if (downloads("node-flaky") !== 2) {
        throw new Error(
          `w6-mode-switch: expected the failed download plus one retry, saw ${downloads(
            "node-flaky",
          )}`,
        );
      }
      if (downloads("node-long") !== 0) {
        throw new Error(
          `w6-mode-switch: the overlong path triggered ${downloads(
            "node-long",
          )} transfer(s)`,
        );
      }
    } finally {
      if (!socket.updates.some((update) => update.update === "Exited")) {
        try {
          socket.send({ cmd: "Shutdown" });
          await socket.waitForUpdate("Exited", { timeoutMs: 15_000 });
        } catch {
          // The harness terminates the process group if shutdown fails.
        }
      }
    }
  },
};
