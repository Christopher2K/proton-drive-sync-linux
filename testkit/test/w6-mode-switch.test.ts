import { afterAll, expect, test } from "bun:test";
import { requireRealFuse } from "../src/fuse.ts";
import {
  cleanupReferenceGoEngine,
  cleanupReferenceRustEngine,
  ensureReferenceGoEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario, type ScenarioObservation } from "../src/scenario.ts";
import { placeholderToMirrorSetModeScenario } from "../src/scenarios/w6-mode-switch.ts";

afterAll(async () => {
  await cleanupReferenceGoEngine();
  await cleanupReferenceRustEngine();
});

function table(observation: ScenarioObservation, name: string) {
  return observation.db?.tables.find((candidate) => candidate.name === name);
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

function expectPostSwitchState(
  observation: ScenarioObservation,
  options: { expectSkip: boolean },
): void {
  const meta = new Map(
    (table(observation, "meta")?.rows ?? []).map((row) => [
      String(row.key),
      row.value,
    ]),
  );
  expect(meta.get("materialized_for_mirror")).toBe("1");

  const nodes = table(observation, "nodes")?.rows ?? [];
  expect(nodes.find((row) => row.local_path === "flaky.txt")).toMatchObject({
    node_uid: "node-flaky",
    sync_state: "synced",
  });
  const overlong = nodes.find((row) => String(row.local_path).length > 255);
  expect(overlong).toBeDefined();
  expect(overlong?.sync_state).toBe("synced");

  expect(table(observation, "tombstones")?.rows).toEqual([]);
  const skipped = observation.socket.updates.some(
    (update) =>
      update.update === "Activity" &&
      update.kind === "Skipped" &&
      String(update.path).length > 255,
  );
  if (options.expectSkip) {
    // The Rust fix surfaces a permanent path rejection that Go's stat-based
    // `remoteFilesNeedingDownload` silently drops (ENAMETOOLONG is not
    // `IsNotExist`). The skip must be reported once and never retried.
    expect(skipped).toBe(true);
  }
}

test(
  "Go reference: placeholders to mirror SetMode retries, skips, and does not re-enumerate",
  async () => {
    requireRealFuse();
    const binary = await ensureReferenceGoEngine();
    const observation = await runScenario(placeholderToMirrorSetModeScenario, {
      label: "go",
      binary,
    });
    expectClean(observation);
    expectPostSwitchState(observation, { expectSkip: false });
  },
  300_000,
);

test(
  "Rust live: placeholders to mirror SetMode retries, skips, and does not re-enumerate",
  async () => {
    requireRealFuse();
    const binary = await ensureReferenceRustEngine();
    const observation = await runScenario(placeholderToMirrorSetModeScenario, {
      label: "rust",
      binary,
    });
    expectClean(observation);
    expectPostSwitchState(observation, { expectSkip: true });
  },
  300_000,
);
