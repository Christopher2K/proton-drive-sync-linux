import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceRustEngine,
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
  await cleanupReferenceRustEngine();
});

async function rust() {
  return { label: "rust", binary: await ensureReferenceRustEngine() };
}

function firstDifference(left: string, right: string): string {
  let index = 0;
  while (index < left.length && index < right.length && left[index] === right[index]) {
    index += 1;
  }
  return [
    `first difference at byte ${index}`,
    `first:  ...${left.slice(Math.max(0, index - 200), index + 400)}`,
    `second: ...${right.slice(Math.max(0, index - 200), index + 400)}`,
  ].join("\n");
}

/**
 * Full normalized observation equality between two identical Rust runs: socket
 * update payloads (including instance/seq/lifecycle/Status), sidecar
 * transcript, logical DB, filesystem, and cleanup. No projection drops any
 * payload for these scenarios.
 */
function expectStrictRepeatable(
  first: ScenarioObservation,
  second: ScenarioObservation,
): void {
  const comparison = compareObservations(first, second);
  if (!comparison.equal) {
    throw new Error(
      `strict observation mismatch across runs for ${first.scenario}:\n` +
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

for (const scenario of w3RemoteScenarios) {
  test(`strict observation: ${scenario.name}`, async () => {
    const engine = await rust();
    const first = await runScenario(scenario, engine);
    const second = await runScenario(scenario, engine);
    expectClean(first);
    expectClean(second);

    // Prove the captured wire window carries payloads, not just names.
    expect(first.socket.updates.length).toBeGreaterThan(0);
    for (const update of first.socket.updates) {
      expect(typeof update.instance).toBe("string");
      expect(String(update.seq)).toMatch(/^<seq:\d+>$/);
    }
    // The captured window includes the lifecycle boundary update, not just
    // names: instance/seq already asserted above are part of its payload.
    expect(
      first.socket.updates.some((update) => update.update === "EngineStarted"),
    ).toBe(true);

    expectStrictRepeatable(first, second);
  }, 180_000);
}

test("strict observation: one Status payload after SetCacheCap", async () => {
  const engine = await rust();
  const first = await runScenario(strictCapStatusScenario, engine);
  const second = await runScenario(strictCapStatusScenario, engine);
  expectClean(first);
  expectClean(second);

  expect(first.socket.updates).toHaveLength(1);
  expect(first.socket.updates[0]).toMatchObject({
    update: "Status",
    state: "running",
    mode: "mirror",
    cache_cap: 123456,
  });
  expect(typeof first.socket.updates[0]?.instance).toBe("string");
  expect(String(first.socket.updates[0]?.seq)).toMatch(/^<seq:\d+>$/);

  expectStrictRepeatable(first, second);
}, 180_000);
