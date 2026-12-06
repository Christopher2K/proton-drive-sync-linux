import { afterAll, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import {
  runPlaceholderCrossEngineResume,
  runPlaceholderRollbackDrill,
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

function expectCleanup(report: {
  cleanup: { workspaceRemoved: boolean; childrenReaped: boolean; mountsLeft: string[] };
}): void {
  expect(report.cleanup).toEqual({
    workspaceRemoved: true,
    childrenReaped: true,
    mountsLeft: [],
  });
}

/**
 * Placeholder resume must reuse the external DB, backing bytes, and markers.
 * A download, a lost backing file, or a drifted root/layout marker fails here.
 */
function expectPlaceholderReused(phase: ResumePhaseReport): void {
  expect({
    engine: phase.engine,
    downloads: phase.downloads,
    noReDownload: phase.noReDownload,
    dbEqual: phase.dbEqual,
    fsEqual: phase.fsEqual,
    externalEqual: phase.externalEqual,
    mountsDuring: phase.mountsDuring.length > 0,
    mountsAfterShutdown: phase.mountsAfterShutdown,
  }).toEqual({
    engine: phase.engine,
    downloads: [],
    noReDownload: true,
    dbEqual: true,
    fsEqual: true,
    externalEqual: true,
    mountsDuring: true,
    mountsAfterShutdown: [],
  });

  expect(phase.before.external).not.toBeNull();
  expect(phase.after.external).not.toBeNull();
  expect(phase.after.external?.layoutMarker).toBe("placeholders");
  expect(phase.after.external?.rootMarker).toBe("<sync-root>");
  const backing = phase.after.external?.backing?.entries ?? [];
  expect(backing.map((entry) => entry.path)).toEqual([
    ".layout-converted",
    ...FILES.map((file) => file.name).sort(),
  ]);
  for (const file of FILES) {
    expect(backing.find((entry) => entry.path === file.name)).toMatchObject({
      type: "file",
      size: Buffer.byteLength(file.content),
      sha256: createHash("sha256").update(file.content).digest("hex"),
    });
  }
}

test(
  "placeholder restart/resume: a hydrated Rust root reuses backing without a download",
  async () => {
    const engine = await rust();
    const report = await runPlaceholderCrossEngineResume({
      label: "w6-placeholder-resume-rust",
      files: FILES,
      engines: [engine, engine],
    });
    expectCleanup(report);
    // Every file was hydrated through the real mount during the seed.
    expect(report.seedDownloads).toHaveLength(FILES.length);
    expect(report.seedMountsDuring).toHaveLength(1);
    expect(report.phases.map((phase) => phase.engine)).toEqual(["rust"]);
    for (const phase of report.phases) expectPlaceholderReused(phase);
  },
  300_000,
);

test(
  "placeholder rollback drill: Rust -> Rust copies reuse external state, backing, and mounts",
  async () => {
    const engine = await rust();
    const report = await runPlaceholderRollbackDrill({
      label: "w6-placeholder-rollback-rust",
      files: FILES,
      seed: engine,
      second: engine,
      third: engine,
    });
    expectCleanup(report);
    expect(report.seedDownloads).toHaveLength(FILES.length);
    expect(report.seedMountsDuring).toHaveLength(1);
    expect(report.copiedExternalState).toEqual([true, true]);
    expect(report.phases.map((phase) => phase.engine)).toEqual(["rust", "rust"]);
    for (const phase of report.phases) expectPlaceholderReused(phase);
  },
  300_000,
);
