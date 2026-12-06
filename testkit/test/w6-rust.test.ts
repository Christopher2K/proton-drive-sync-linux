import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario, type ScenarioObservation } from "../src/scenario.ts";
import {
  midTransferDeleteScenario,
  midTransferEditScenario,
  midTransferRenameScenario,
  mirrorFirstRunLayoutScenario,
  noEnvFirstRunScenario,
} from "../src/scenarios/w6.ts";

afterAll(async () => {
  await cleanupReferenceRustEngine();
});

async function rust() {
  return { label: "rust", binary: await ensureReferenceRustEngine() };
}

function rows(observation: ScenarioObservation, name: string): Record<string, unknown>[] {
  return observation.db?.tables.find((table) => table.name === name)?.rows ?? [];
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

test("Rust no-env first run persists placeholder defaults and external state", async () => {
  const observation = await runScenario(noEnvFirstRunScenario, await rust());
  expectClean(observation);

  const meta = new Map(
    rows(observation, "meta").map((row) => [String(row.key), String(row.value)]),
  );
  expect(meta.get("root_uid")).toBe("root");
  expect(meta.get("initial_sync_done")).toBe("1");
  expect(meta.get("materialized_for_mirror")).toBe("0");
  expect(meta.get("sync_mode")).toBe("placeholders");
  // The placeholder default uses the external per-root state layout.
  expect(observation.db).not.toBeNull();
}, 180_000);

test("Rust mirror first run keeps in-root state", async () => {
  const observation = await runScenario(mirrorFirstRunLayoutScenario, await rust());
  expectClean(observation);
  // Captured explicitly at <root>/.pds/state.db: null means the engine
  // selected a different physical layout.
  expect(observation.db).not.toBeNull();
}, 180_000);

for (const scenario of [
  midTransferEditScenario,
  midTransferDeleteScenario,
  midTransferRenameScenario,
]) {
  test(`Rust mid-transfer local mutation: ${scenario.name}`, async () => {
    const observation = await runScenario(scenario, await rust());
    expectClean(observation);
  }, 180_000);
}
