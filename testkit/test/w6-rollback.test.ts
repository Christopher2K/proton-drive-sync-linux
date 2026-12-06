import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import {
  runCrossEngineResume,
  runRollbackDrill,
  type DrillEngine,
  type DrillFile,
  type ResumePhaseReport,
} from "../src/rollback.ts";

afterAll(async () => {
  await cleanupReferenceRustEngine();
});

async function rust(): Promise<DrillEngine> {
  return { label: "rust", binary: await ensureReferenceRustEngine() };
}

const FILES: DrillFile[] = [
  { uid: "node-alpha", name: "alpha.txt", content: "alpha content" },
  { uid: "node-bravo", name: "bravo.txt", content: "bravo content" },
  { uid: "node-charlie", name: "charlie.txt", content: "charlie content" },
];

function expectReused(phase: ResumePhaseReport): void {
  expect({
    engine: phase.engine,
    downloads: phase.downloads,
    noReDownload: phase.noReDownload,
    dbEqual: phase.dbEqual,
    fsEqual: phase.fsEqual,
  }).toEqual({
    engine: phase.engine,
    downloads: [],
    noReDownload: true,
    dbEqual: true,
    fsEqual: true,
  });
}

function expectCleanup(report: {
  cleanup: { workspaceRemoved: boolean; childrenReaped: boolean; mountsLeft: string[] };
}): void {
  expect(report.cleanup).toEqual({
    workspaceRemoved: true,
    childrenReaped: true,
    mountsLeft: [],
  });
}

test(
  "restart/resume: a second Rust phase reuses state without re-download",
  async () => {
    const engine = await rust();
    const report = await runCrossEngineResume({
      label: "w6-resume-rust",
      files: FILES,
      mode: "mirror",
      engines: [engine, engine],
    });
    expectCleanup(report);
    expect(report.seedDownloads).toHaveLength(FILES.length);
    expect(report.phases.map((phase) => phase.engine)).toEqual(["rust"]);
    for (const phase of report.phases) expectReused(phase);
  },
  300_000,
);

test(
  "rollback drill: Rust -> Rust -> Rust copies reuse state without re-download",
  async () => {
    const engine = await rust();
    const report = await runRollbackDrill({
      label: "w6-rollback-rust",
      files: FILES,
      mode: "mirror",
      seed: engine,
      second: engine,
      third: engine,
    });
    expectCleanup(report);
    expect(report.seedDownloads).toHaveLength(FILES.length);
    expect(report.copiedExternalState).toEqual([true, true]);
    expect(report.phases.map((phase) => phase.engine)).toEqual(["rust", "rust"]);
    for (const phase of report.phases) expectReused(phase);
  },
  300_000,
);

test(
  "diagnostic: a checkpointed Rust mirror root resumes without re-download",
  async () => {
    const engine = await rust();
    const report = await runRollbackDrill({
      label: "w6-rollback-rust-checkpointed",
      files: FILES,
      mode: "mirror",
      seed: engine,
      second: engine,
      third: engine,
      checkpointBeforeCopy: true,
    });
    expectCleanup(report);
    expect(report.seedDownloads).toHaveLength(FILES.length);
    expect(report.copiedExternalState).toEqual([true, true]);
    for (const phase of report.phases) expectReused(phase);
  },
  300_000,
);
