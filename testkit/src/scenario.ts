import { existsSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import { ManagedProcess } from "./process.ts";
import {
  dumpLogicalDb,
  hashFilesystemTree,
  normalizeSidecar,
  readSidecarTranscript,
  type FsObservation,
  type LogicalDbDump,
  type SidecarObservation,
} from "./observe.ts";
import { ObservationNormalizer, stableStringify } from "./normalize.ts";
import { EngineSocket } from "./socket.ts";
import { IsolatedWorkspace, type CleanupReport } from "./workspace.ts";

export type EngineCommand = {
  label: string;
  binary: string;
  args?: string[];
  env?: Record<string, string>;
};

export type ScenarioCapture = {
  /** SQLite state DB to dump after the engine exits. */
  dbPath?: string;
  /**
   * Additional DB paths to try, in order, when `dbPath` is absent. This lets a
   * scenario observe the logical state regardless of which on-disk layout the
   * engine selected. Physical-layout assertions must pass an explicit
   * `dbPath` instead.
   */
  dbPathFallbacks?: string[];
  /** Sync root to hash. */
  fsRoot?: string;
  /** Basenames or root-relative paths to exclude from the filesystem hash. */
  fsExclude?: string[];
  /** JSONL transcript written by the fake sidecar. */
  sidecarTranscript?: string;
  includeMtime?: boolean;
};

export type ScenarioPrepare = {
  env?: Record<string, string>;
  args?: string[];
  capture?: ScenarioCapture;
};

export type ScenarioContext = {
  workspace: IsolatedWorkspace;
  engine: ManagedProcess;
  socket: EngineSocket;
};

export type ScenarioDefinition = {
  name: string;
  prepare: (workspace: IsolatedWorkspace) => ScenarioPrepare | Promise<ScenarioPrepare>;
  run: (ctx: ScenarioContext) => Promise<void>;
};

export type ScenarioObservation = {
  scenario: string;
  engine: string;
  socket: {
    updates: Record<string, unknown>[];
    commands: Record<string, unknown>[];
    protocolErrors: string[];
  };
  sidecar: SidecarObservation;
  db: LogicalDbDump | null;
  fs: FsObservation | null;
  cleanup: CleanupReport;
};

/**
 * Run one scenario against one engine implementation. Always terminates the
 * process group and removes the workspace; a cleanup failure is a test failure.
 */
export async function runScenario(
  scenario: ScenarioDefinition,
  engine: EngineCommand,
): Promise<ScenarioObservation> {
  const workspace = await IsolatedWorkspace.create(scenario.name);
  let prepared: ScenarioPrepare;
  try {
    prepared = await scenario.prepare(workspace);
  } catch (error) {
    await workspace.cleanup();
    throw error;
  }

  const socketPath = workspace.socketPath();
  const env: Record<string, string> = {
    ...workspace.env,
    ...(prepared.env ?? {}),
    ...(engine.env ?? {}),
  };
  const args = [...(engine.args ?? []), ...(prepared.args ?? []), "--root", workspace.root, "--socket", socketPath];
  const process = workspace.track(
    new ManagedProcess(engine.binary, args, {
      cwd: workspace.dir,
      env,
      name: `${engine.label}:${scenario.name}`,
    }),
  );

  let socket: EngineSocket | null = null;
  let runError: Error | null = null;
  try {
    socket = await EngineSocket.connect(socketPath, 15_000);
    await scenario.run({ workspace, engine: process, socket });
  } catch (error) {
    runError = error instanceof Error ? error : new Error(String(error));
  } finally {
    socket?.close();
    const reaped = await process.terminate();
    if (!reaped) {
      runError ??= new Error(`testkit: engine process group ${process.pid} did not exit`);
    }
  }

  let observation: ScenarioObservation | null = null;
  try {
    if (!runError) {
      const normalizer = new ObservationNormalizer({
        workspaceDir: workspace.dir,
        root: workspace.root,
        stateDir: `${workspace.xdgData}/proton-drive-sync`,
        socketPath,
        home: workspace.home,
        tmpDir: workspace.tmpDir,
      });
      const capture = prepared.capture ?? {};
      const dbCandidates = [capture.dbPath, ...(capture.dbPathFallbacks ?? [])].filter(
        (candidate): candidate is string => typeof candidate === "string" && candidate.length > 0,
      );
      const selectedDb = dbCandidates.find((candidate) => existsSync(candidate));
      observation = {
        scenario: scenario.name,
        engine: engine.label,
        socket: {
          updates: socket?.updates.map((update) => normalizer.normalizeUpdate(update)) ?? [],
          commands:
            socket?.commands.map((command) => normalizer.normalizeValue(command) as Record<string, unknown>) ??
            [],
          protocolErrors: socket?.protocolErrors ?? [],
        },
        sidecar: normalizeSidecar(
          capture.sidecarTranscript ? readSidecarTranscript(capture.sidecarTranscript) : [],
          normalizer,
        ),
        db: selectedDb ? await dumpLogicalDb(selectedDb, normalizer) : null,
        fs: capture.fsRoot
          ? await hashFilesystemTree(capture.fsRoot, {
              normalizer,
              exclude: capture.fsExclude ?? [".pds", ".pds-vfs-backing"],
              includeMtime: capture.includeMtime ?? false,
            })
          : null,
        cleanup: await workspace.cleanup(),
      };
    }
  } finally {
    if (!observation) {
      await workspace.cleanup();
    }
  }

  if (runError) {
    const stderr = process.stderrTail(60);
    const stdout = process.stdoutTail(20);
    throw new Error(
      [
        `testkit: scenario ${scenario.name} failed on ${engine.label}: ${runError.message}`,
        stdout ? `--- stdout ---\n${stdout}` : "",
        stderr ? `--- stderr ---\n${stderr}` : "",
      ]
        .filter(Boolean)
        .join("\n"),
    );
  }
  if (!observation) throw new Error(`testkit: scenario ${scenario.name} produced no observation`);
  return observation;
}

/** Persist a captured reference observation (already normalized). */
export async function writeObservationFile(
  path: string,
  observation: ScenarioObservation,
): Promise<void> {
  await writeFile(path, `${JSON.stringify(observation, null, 2)}\n`);
}

/** Stable fingerprint for differential comparison; strips the engine label. */
export function observationFingerprint(observation: ScenarioObservation): string {
  const { engine: _engine, ...rest } = observation;
  return stableStringify(rest);
}

export type ObservationComparison = {
  equal: boolean;
  left: string;
  right: string;
};

export function compareObservations(
  left: ScenarioObservation,
  right: ScenarioObservation,
): ObservationComparison {
  const leftFingerprint = observationFingerprint(left);
  const rightFingerprint = observationFingerprint(right);
  return { equal: leftFingerprint === rightFingerprint, left: leftFingerprint, right: rightFingerprint };
}

/**
 * Run a scenario against several engines sequentially and compare normalized
 * observations. This is the seam the Rust engine will plug into.
 */
export async function runDifferentialScenario(
  scenario: ScenarioDefinition,
  engines: EngineCommand[],
): Promise<{ observations: ScenarioObservation[]; comparison: ObservationComparison }> {
  const observations: ScenarioObservation[] = [];
  for (const engine of engines) {
    observations.push(await runScenario(scenario, engine));
  }
  return {
    observations,
    comparison: compareObservations(observations[0], observations[observations.length - 1]),
  };
}
