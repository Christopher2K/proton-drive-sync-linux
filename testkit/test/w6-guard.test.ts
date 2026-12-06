import { afterAll, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { existsSync, readFileSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import {
  crashPhase,
  prepareFakeSidecar,
  releaseAuth,
  requestMethodsSince,
  shutdownPhase,
  startEnginePhase,
  waitForStatus,
} from "../src/drill.ts";
import {
  cleanupReferenceGoEngine,
  cleanupReferenceRustEngine,
  ensureReferenceGoEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { DEFAULT_ROOT, type FakeNode, type FakeSidecarScript } from "../src/sidecar/script.ts";
import { IsolatedWorkspace } from "../src/workspace.ts";

afterAll(async () => {
  await cleanupReferenceGoEngine();
  await cleanupReferenceRustEngine();
});

function fakeFile(index: number): FakeNode {
  const name = `f${String(index).padStart(2, "0")}.txt`;
  const content = `payload-${index}`;
  return {
    uid: `node-f${String(index).padStart(2, "0")}`,
    parentUid: "root",
    name,
    type: "file",
    size: content.length,
    mtime: 1_700_000_000,
    sha1: createHash("sha1").update(content).digest("hex"),
    treeEventScopeId: "scope-main",
  };
}

function scriptFor(files: FakeNode[], content: string): FakeSidecarScript {
  return {
    root: { ...DEFAULT_ROOT },
    children: { root: files },
    methods: {
      "drive.download": [
        {
          downloadContent: content,
          result: { transferId: "download-guard" },
          after: [{ method: "transfer.done", params: { transferId: "download-guard" } }],
        },
      ],
    },
  };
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
      if (Array.isArray(event.params?.uids)) uids.push(...event.params.uids.map(String));
    } catch {
      // retry while the sidecar writes
    }
  }
  return uids;
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

type GuardRecoveryReport = {
  guardBeforeCrash: boolean;
  guardAfterRestart: boolean;
  trashedAtRestart: number;
  trashedAfterIdle: number;
  trashedAfterResume: number;
  downloadsAfterRestart: number;
  cleanup: { workspaceRemoved: boolean; childrenReaped: boolean; mountsLeft: string[] };
};

async function runGuardCrashRecovery(engine: {
  label: string;
  binary: string;
}): Promise<GuardRecoveryReport> {
  const workspace = await IsolatedWorkspace.create(`w6-guard-${engine.label}`);
  const files = Array.from({ length: 30 }, (_, index) => fakeFile(index));
  const setup = prepareFakeSidecar(workspace, scriptFor(files, "payload"), { mode: "mirror" });
  try {
    const first = await startEnginePhase(
      workspace,
      { binary: engine.binary, label: engine.label, env: setup.env },
      { transcriptPath: setup.transcriptPath, socketName: "first" },
    );
    releaseAuth(setup);
    await waitForStatus(first.socket, (status) => Number(status.synced_nodes ?? 0) === 30, 60_000);

    for (let index = 0; index < 10; index += 1) {
      unlinkSync(join(workspace.root, files[index]!.name));
    }
    await waitForStatus(first.socket, (status) => status.state === "guard-paused", 30_000);
    const guardBeforeCrash = true;

    // Durable guard: the paused batch may have drained a prefix already; the
    // rest stays queued until explicit resume.
    const accountDeadline = Date.now() + 30_000;
    for (;;) {
      const status =
        [...first.socket.updates].reverse().find((update) => update.update === "Status") ?? null;
      const queued = Number(status?.queued_tombstones ?? 0);
      if (trashCalls(setup.transcriptPath).length + queued === 10) break;
      if (Date.now() > accountDeadline) {
        throw new Error("w6 guard: deletes were not accounted before the crash");
      }
      await sleep(50);
    }

    await crashPhase(first);

    // A real trash removes the node from the remote listing. Keep the fake
    // remote consistent across the restart so the guard, not a phantom
    // re-download, is what this test observes.
    const remaining = files.slice(10);
    writeFileSync(setup.scriptPath, `${JSON.stringify(scriptFor(remaining, "payload"), null, 2)}\n`);

    const second = await startEnginePhase(
      workspace,
      { binary: engine.binary, label: engine.label, env: setup.env },
      { transcriptPath: setup.transcriptPath, socketName: "second" },
    );
    releaseAuth(setup);
    const status = await waitForStatus(
      second.socket,
      (candidate) => candidate.state === "guard-paused",
      30_000,
    ).catch(() => null);
    const guardAfterRestart = status?.state === "guard-paused";
    const trashedAtRestart = trashCalls(setup.transcriptPath).length;
    // Give a non-durable guard time to drain without an explicit resume.
    await sleep(1_200);
    const trashedAfterIdle = trashCalls(setup.transcriptPath).length;

    second.socket.send({ cmd: "Resume" });
    await waitForStatus(
      second.socket,
      (candidate) => candidate.state === "running" && Number(candidate.queued_tombstones ?? 0) === 0,
      30_000,
    );
    await sleep(300);
    const trashedAfterResume = trashCalls(setup.transcriptPath).length;
    const downloadsAfterRestart = requestMethodsSince(
      setup.transcriptPath,
      second.transcriptOffset,
    ).filter((method) => method === "drive.download").length;

    await shutdownPhase(second);
    const cleanup = await workspace.cleanup();
    return {
      guardBeforeCrash,
      guardAfterRestart,
      trashedAtRestart,
      trashedAfterIdle,
      trashedAfterResume,
      downloadsAfterRestart,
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

for (const label of ["rust", "go"] as const) {
  test(
    `crash/restart keeps the durable guard paused (${label})`,
    async () => {
      const binary =
        label === "rust" ? await ensureReferenceRustEngine() : await ensureReferenceGoEngine();
      const report = await runGuardCrashRecovery({ label, binary });
      expect(report.cleanup).toEqual({
        workspaceRemoved: true,
        childrenReaped: true,
        mountsLeft: [],
      });
      expect(report.guardBeforeCrash).toBe(true);
      expect(report.guardAfterRestart).toBe(true);
      // The durable pause must not drain anything before an explicit resume.
      expect(report.trashedAfterIdle).toBe(report.trashedAtRestart);
      expect(report.trashedAfterResume).toBe(10);
      expect(report.downloadsAfterRestart).toBe(0);
    },
    300_000,
  );
}
