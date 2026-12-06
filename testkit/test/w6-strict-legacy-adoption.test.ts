import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { compareObservations, runScenario, type ScenarioObservation } from "../src/scenario.ts";
import { strictLegacyAdoptionScenario } from "../src/scenarios/w6-strict.ts";

afterAll(async () => {
  await cleanupReferenceRustEngine();
});

async function rust() {
  return { label: "rust", binary: await ensureReferenceRustEngine() };
}

function expectClean(observation: ScenarioObservation): void {
  expect(observation.socket.protocolErrors).toEqual([]);
  expect(observation.cleanup).toEqual({
    workspaceRemoved: true,
    childrenReaped: true,
    mountsLeft: [],
    socketsRemoved: 0,
  });
}

/**
 * Legacy in-root adoption is strict: exactly one `LayoutMigrated` arrives
 * before `EngineStarted`, the DB physically moves to `roots/<key>/`, and a
 * Hello Snapshot projects `lifecycle.layout_migrated = true`. The captured
 * observation is then the adoption Snapshot plus the DB/FS/sidecar surfaces,
 * compared between two runs to prove the result is repeatable.
 */
test("strict legacy adoption: LayoutMigrated precedes EngineStarted and Snapshot projects it", async () => {
  const engine = await rust();
  const first = await runScenario(strictLegacyAdoptionScenario, engine);
  const second = await runScenario(strictLegacyAdoptionScenario, engine);
  expectClean(first);
  expectClean(second);

  for (const observation of [first, second]) {
    const snapshots = observation.socket.updates.filter((update) => update.update === "Snapshot");
    expect(snapshots).toHaveLength(1);
    const snapshot = snapshots[0];
    expect(snapshot).toMatchObject({
      update: "Snapshot",
      lifecycle: {
        engine_started: true,
        layout_migrated: true,
        mount_error: null,
        fatal: null,
      },
    });
    // The adopted row lives in the external state DB, not the removed
    // in-root one; the scenario captures the external file after shutdown.
    expect(observation.db).not.toBeNull();
    const meta = new Map(
      (observation.db?.tables.find((table) => table.name === "meta")?.rows ?? []).map((row) => [
        String(row.key),
        String(row.value),
      ]),
    );
    expect(meta.get("root_uid")).toBe("root");
    expect(meta.get("initial_sync_done")).toBe("1");
    // A pre-0.3 legacy DB has no sync_mode; adoption keeps the mirror default
    // but moves the state outside the root.
    expect(meta.get("sync_mode")).toBe("mirror");
  }

  const comparison = compareObservations(
    adoptionProjection(first),
    adoptionProjection(second),
  );
  if (!comparison.equal) {
    let index = 0;
    while (
      index < comparison.left.length &&
      index < comparison.right.length &&
      comparison.left[index] === comparison.right[index]
    ) {
      index += 1;
    }
    throw new Error(
      `strict legacy-adoption observation mismatch at byte ${index}:\n` +
        `first:  ...${comparison.left.slice(Math.max(0, index - 200), index + 400)}\n` +
        `second: ...${comparison.right.slice(Math.max(0, index - 200), index + 400)}`,
    );
  }
  expect(comparison.equal).toBe(true);
}, 180_000);

/**
 * Keep every non-socket surface plus commands/protocol errors. The exact
 * `Snapshot` payload's `seq` and whether a `status` section won the race
 * before the Hello response depend on pump scheduling, so the lifecycle and
 * Snapshot payload are asserted directly inside the scenario; the repeatability
 * comparison covers the adopted DB, filesystem, sidecar transcript, commands,
 * protocol errors, and cleanup.
 */
function adoptionProjection(observation: ScenarioObservation): ScenarioObservation {
  return {
    ...observation,
    socket: {
      ...observation.socket,
      updates: [],
    },
  };
}
