import { writeFileSync } from "node:fs";
import { join } from "node:path";
import type { ScenarioDefinition } from "../scenario.ts";
import { DEFAULT_ROOT, fakeSidecarEntry, typescriptRuntime } from "../sidecar/script.ts";
import type { EngineSocket, WireUpdate } from "../socket.ts";

async function helloUntil(
  socket: EngineSocket,
  predicate: (snapshot: WireUpdate) => boolean,
  timeoutMs = 15_000,
): Promise<WireUpdate> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    socket.send({ cmd: "Hello" });
    const snapshot = await socket.waitForSnapshot(() => true, {
      timeoutMs: Math.max(100, deadline - Date.now()),
    });
    if (predicate(snapshot)) return snapshot;
    if (Date.now() >= deadline) {
      throw new Error("testkit: Hello snapshot did not reach the expected state in time");
    }
  }
}

/**
 * Protocol startup through the explicit no-sidecar fallback path:
 * AuthRequired → Hello/Snapshot → StartLogin ordering → Shutdown/Exited.
 *
 * The handshake window is drained first because the stub emits AuthRequired
 * while the socket is being bound; the scenario's compared window starts after
 * the snapshot proves that update was folded into the authoritative state.
 */
export const protocolStartupScenario: ScenarioDefinition = {
  name: "protocol-startup",
  prepare(workspace) {
    return {
      env: {
        PDS_SYNC_MODE: "mirror",
        // A deliberately absent command makes main fall back to the
        // protocol-identical stub backend (no DB, no sidecar).
        PDS_SIDECAR_CMD: join(workspace.dir, "missing-sidecar"),
      },
      capture: {
        fsRoot: workspace.root,
        fsExclude: [".pds", ".pds-vfs-backing"],
      },
    };
  },
  async run({ engine, socket }) {
    await helloUntil(socket, (snapshot) => {
      const auth = snapshot.auth as Record<string, unknown> | undefined;
      return auth?.state === "signed_out";
    });

    socket.resetCapture();
    socket.send({ cmd: "Hello" });
    await socket.waitForSnapshot(() => true);

    socket.send({ cmd: "StartLogin" });
    await socket.waitForUpdate("LoginStarted");
    await socket.waitForUpdate("LoginFailed");

    socket.send({ cmd: "Shutdown" });
    await socket.waitForUpdate("Exited");
    await engine.waitForExit(15_000);
  },
};

/**
 * Simple fake-sidecar interaction: a gated auth.status keeps the engine from
 * starting until the test has connected, so AuthOk/EngineStarted cannot race
 * the client connection. Capture stops immediately after EngineStarted so the
 * independently-scheduled status/inbox pumps cannot make the observation
 * ordering flaky.
 */
export const fakeSidecarStartupScenario: ScenarioDefinition = {
  name: "fake-sidecar-startup",
  prepare(workspace) {
    const scriptPath = workspace.file("sidecar-script.json");
    const transcriptPath = workspace.file("sidecar-calls.jsonl");
    const gateFile = workspace.file("auth-gate");
    const script = {
      auth: {
        loggedIn: true,
        email: "fixture@example.invalid",
        gateFile,
      },
      root: {
        ...DEFAULT_ROOT,
        mtime: 1_700_000_000,
      },
      children: { root: [] },
    };
    writeFileSync(scriptPath, `${JSON.stringify(script, null, 2)}\n`);

    return {
      env: {
        PDS_SYNC_MODE: "mirror",
        PDS_SIDECAR_CMD: `${typescriptRuntime()} ${fakeSidecarEntry()}`,
        PDS_FAKE_SIDECAR_SCRIPT: scriptPath,
        PDS_FAKE_SIDECAR_LOG: transcriptPath,
      },
      capture: {
        dbPath: join(workspace.root, ".pds", "state.db"),
        fsRoot: workspace.root,
        fsExclude: [".pds", ".pds-vfs-backing"],
        sidecarTranscript: transcriptPath,
      },
    };
  },
  async run({ workspace, engine, socket }) {
    socket.captureUntilUpdate("EngineStarted");

    // The fake sidecar waits for this file before answering auth.status, so
    // the client is guaranteed to be connected before the first update.
    writeFileSync(join(workspace.logsDir, "auth-gate"), "go");

    await socket.waitForUpdate("AuthOk", { timeoutMs: 15_000 });
    await socket.waitForUpdate("EngineStarted", { timeoutMs: 30_000 });

    socket.send({ cmd: "Shutdown" });
    await engine.waitForExit(15_000);
  },
};
