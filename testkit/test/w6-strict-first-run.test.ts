import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario, type ScenarioObservation } from "../src/scenario.ts";
import {
  strictFirstRunStartupScenario,
  strictMirrorStartupScenario,
} from "../src/scenarios/w6-strict.ts";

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

function startupProjection(observation: ScenarioObservation) {
  const { engine: _engine, ...rest } = observation;
  const updates = observation.socket.updates;
  const project = (selected: Record<string, unknown>[]) =>
    selected.map((update, index) => ({
      ...update,
      // Global sequence values encode the independent pumps' interleaving.
      // Compare each stream by position and validate the global sequence
      // separately.
      ...(update.seq === undefined ? {} : { seq: String(index + 1) }),
    }));
  const ofKind = (kind: string) => project(updates.filter((update) => update.update === kind));
  return {
    ...rest,
    socket: {
      ...observation.socket,
      updates: {
        lifecycle: project(
          updates.filter(
            (update) => !["Activity", "Inbox", "Status"].includes(String(update.update)),
          ),
        ),
        activity: ofKind("Activity"),
        inbox: ofKind("Inbox"),
        status: ofKind("Status"),
      },
    },
  };
}

/**
 * Full startup windows. Every payload, side effect, and per-stream order is
 * asserted, and the same scenario is run twice to prove the observation is
 * repeatable. Independent Activity/Inbox/Status pumps have no stable global
 * interleaving under scheduler load, so those streams are compared separately.
 */
function expectStrictRepeatable(observation: ScenarioObservation): void {
  const updates = observation.socket.updates;
  expect(updates.every((update) => update.seq !== undefined)).toBe(true);
  expect(updates.map((update) => String(update.seq))).toEqual(
    updates.map((_, index) => `<seq:${index + 1}>`),
  );
  const instance = updates[0]?.instance;
  expect(updates.every((update) => update.instance === instance)).toBe(true);
}

test("strict first-run startup: default placeholder root matches every payload and stream", async () => {
  const engine = await rust();
  const first = await runScenario(strictFirstRunStartupScenario, engine);
  const second = await runScenario(strictFirstRunStartupScenario, engine);
  expectClean(first);
  expectClean(second);

  for (const observation of [first, second]) {
    const names = observation.socket.updates.map((update) => update.update);
    for (const kind of ["AuthOk", "EngineStarted", "Inbox", "Status", "Exited"]) {
      expect(names).toContain(kind);
    }
    expect(names.indexOf("EngineStarted")).toBeLessThan(names.indexOf("Inbox"));
    expect(names.indexOf("EngineStarted")).toBeLessThan(names.indexOf("Status"));
    expectStrictRepeatable(observation);
  }

  expect(startupProjection(second)).toEqual(startupProjection(first));
}, 180_000);

test("strict mirror startup: reserved-name skips, Inbox and Status match in order", async () => {
  const engine = await rust();
  const first = await runScenario(strictMirrorStartupScenario, engine);
  const second = await runScenario(strictMirrorStartupScenario, engine);
  expectClean(first);
  expectClean(second);

  for (const observation of [first, second]) {
    const activities = observation.socket.updates
      .filter((update) => update.update === "Activity")
      .map((update) => ({ kind: update.kind, path: update.path }));
    expect(activities).toEqual([
      { kind: "Skipped", path: ".pds" },
      { kind: "Skipped", path: ".pds-vfs-backing" },
    ]);
    expectStrictRepeatable(observation);
  }

  expect(startupProjection(second)).toEqual(startupProjection(first));
}, 180_000);
