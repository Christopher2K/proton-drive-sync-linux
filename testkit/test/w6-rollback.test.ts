import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceGoEngine,
  cleanupReferenceRustEngine,
  ensureReferenceGoEngine,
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
  await cleanupReferenceGoEngine();
  await cleanupReferenceRustEngine();
});

async function engines(): Promise<{ go: DrillEngine; rust: DrillEngine }> {
  return {
    go: { label: "go", binary: await ensureReferenceGoEngine() },
    rust: { label: "rust", binary: await ensureReferenceRustEngine() },
  };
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
  "cross-engine root resume: Go seed, Rust and Go reuse state without re-download",
  async () => {
    const { go, rust } = await engines();
    const report = await runCrossEngineResume({
      label: "w6-resume-go-rust-go",
      files: FILES,
      mode: "mirror",
      engines: [go, rust, go],
    });
    expectCleanup(report);
    expect(report.seedDownloads).toHaveLength(FILES.length);
    expect(report.phases.map((phase) => phase.engine)).toEqual(["rust", "go"]);
    for (const phase of report.phases) expectReused(phase);
  },
  300_000,
);

test(
  "bidirectional rollback drill: Go -> Rust -> Go copies reuse state without re-download",
  async () => {
    const { go, rust } = await engines();
    const report = await runRollbackDrill({
      label: "w6-rollback-go-rust-go",
      files: FILES,
      mode: "mirror",
      seed: go,
      second: rust,
      third: go,
    });
    expectCleanup(report);
    expect(report.seedDownloads).toHaveLength(FILES.length);
    expect(report.copiedExternalState).toEqual([true, true]);
    expect(report.phases.map((phase) => phase.engine)).toEqual(["rust", "go"]);
    for (const phase of report.phases) expectReused(phase);
  },
  300_000,
);

test(
  "diagnostic: a checkpointed Go mirror root resumes in Rust without re-download",
  async () => {
    const { go, rust } = await engines();
    const report = await runRollbackDrill({
      label: "w6-rollback-go-rust-go-checkpointed",
      files: FILES,
      mode: "mirror",
      seed: go,
      second: rust,
      third: go,
      checkpointBeforeCopy: true,
    });
    expectCleanup(report);
    expect(report.seedDownloads).toHaveLength(FILES.length);
    expect(report.copiedExternalState).toEqual([true, true]);
    for (const phase of report.phases) expectReused(phase);
  },
  300_000,
);

test(
  "bidirectional rollback drill: Rust -> Go -> Rust copies reuse state without re-download",
  async () => {
    const { go, rust } = await engines();
    const report = await runRollbackDrill({
      label: "w6-rollback-rust-go-rust",
      files: FILES,
      mode: "mirror",
      seed: rust,
      second: go,
      third: rust,
    });
    expectCleanup(report);
    expect(report.seedDownloads).toHaveLength(FILES.length);
    expect(report.copiedExternalState).toEqual([true, true]);
    expect(report.phases.map((phase) => phase.engine)).toEqual(["go", "rust"]);
    for (const phase of report.phases) expectReused(phase);
  },
  300_000,
);
