import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceGoEngine,
  cleanupReferenceRustEngine,
  ensureReferenceGoEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import {
  compareObservations,
  runScenario,
  type ScenarioObservation,
} from "../src/scenario.ts";
import { w3RemoteScenarios } from "../src/scenarios/w3-remote.ts";
import { strictCapStatusScenario } from "../src/scenarios/w6.ts";

afterAll(async () => {
  await cleanupReferenceGoEngine();
  await cleanupReferenceRustEngine();
});

function firstDifference(left: string, right: string): string {
  let index = 0;
  while (index < left.length && index < right.length && left[index] === right[index]) {
    index += 1;
  }
  return [
    `first difference at byte ${index}`,
    `go:   ...${left.slice(Math.max(0, index - 200), index + 400)}`,
    `rust: ...${right.slice(Math.max(0, index - 200), index + 400)}`,
  ].join("\n");
}

/**
 * Full normalized observation equality: socket update payloads (including
 * instance/seq/lifecycle/Status), sidecar transcript, logical DB, filesystem,
 * and cleanup. No projection drops any payload for these scenarios.
 */
function expectStrictParity(goObservation: ScenarioObservation, rustObservation: ScenarioObservation): void {
  const comparison = compareObservations(goObservation, rustObservation);
  if (!comparison.equal) {
    throw new Error(
      `strict cross-engine observation mismatch for ${goObservation.scenario}:\n` +
        firstDifference(comparison.left, comparison.right),
    );
  }
  expect(comparison.equal).toBe(true);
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

async function engines() {
  return {
    go: { label: "go", binary: await ensureReferenceGoEngine() },
    rust: { label: "rust", binary: await ensureReferenceRustEngine() },
  };
}

for (const scenario of w3RemoteScenarios) {
  test(`strict observation parity: ${scenario.name}`, async () => {
    const { go, rust } = await engines();
    const goObservation = await runScenario(scenario, go);
    const rustObservation = await runScenario(scenario, rust);
    expectClean(goObservation);
    expectClean(rustObservation);

    // Prove the captured wire window carries payloads, not just names.
    expect(goObservation.socket.updates.length).toBeGreaterThan(0);
    for (const update of goObservation.socket.updates) {
      expect(typeof update.instance).toBe("string");
      expect(String(update.seq)).toMatch(/^<seq:\d+>$/);
    }
    // The captured window includes the lifecycle boundary update, not just
    // names: instance/seq already asserted above are part of its payload.
    expect(
      goObservation.socket.updates.some((update) => update.update === "EngineStarted"),
    ).toBe(true);

    expectStrictParity(goObservation, rustObservation);
  }, 180_000);
}

test("strict observation parity: one Status payload after SetCacheCap", async () => {
  const { go, rust } = await engines();
  const goObservation = await runScenario(strictCapStatusScenario, go);
  const rustObservation = await runScenario(strictCapStatusScenario, rust);
  expectClean(goObservation);
  expectClean(rustObservation);

  expect(goObservation.socket.updates).toHaveLength(1);
  expect(goObservation.socket.updates[0]).toMatchObject({
    update: "Status",
    state: "running",
    mode: "mirror",
    cache_cap: 123456,
  });
  expect(typeof goObservation.socket.updates[0]?.instance).toBe("string");
  expect(String(goObservation.socket.updates[0]?.seq)).toMatch(/^<seq:\d+>$/);

  expectStrictParity(goObservation, rustObservation);
}, 180_000);
