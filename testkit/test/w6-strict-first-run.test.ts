import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceGoEngine,
  cleanupReferenceRustEngine,
  ensureReferenceGoEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario, type ScenarioObservation } from "../src/scenario.ts";
import {
  strictFirstRunStartupScenario,
  strictMirrorStartupScenario,
} from "../src/scenarios/w6-strict.ts";

afterAll(async () => {
  await cleanupReferenceGoEngine();
  await cleanupReferenceRustEngine();
});

async function engines() {
  return {
    go: { label: "go", binary: await ensureReferenceGoEngine() },
    rust: { label: "rust", binary: await ensureReferenceRustEngine() },
  };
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
      // separately in expectStrictParity.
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

function expectStrictParity(
  goObservation: ScenarioObservation,
  rustObservation: ScenarioObservation,
): void {
  // Activity, Inbox, and Status have independent projection pumps. Preserve
  // every payload and the order inside each stream without asserting a
  // scheduler-dependent global order between those streams.
  for (const observation of [goObservation, rustObservation]) {
    const updates = observation.socket.updates;
    expect(updates.every((update) => update.seq !== undefined)).toBe(true);
    expect(updates.map((update) => String(update.seq))).toEqual(
      updates.map((_, index) => `<seq:${index + 1}>`),
    );
    const instance = updates[0]?.instance;
    expect(updates.every((update) => update.instance === instance)).toBe(true);
  }
  expect(startupProjection(rustObservation)).toEqual(startupProjection(goObservation));
}

/**
 * Full startup windows. Every payload, side effect, and per-stream order is
 * asserted. Independent Activity/Inbox/Status pumps have no stable global
 * interleaving under scheduler load, so those streams are compared separately.
 */
test("strict first-run startup: default placeholder root matches every payload and stream", async () => {
  const { go, rust } = await engines();
  const goObservation = await runScenario(strictFirstRunStartupScenario, go);
  const rustObservation = await runScenario(strictFirstRunStartupScenario, rust);
  expectClean(goObservation);
  expectClean(rustObservation);

  for (const observation of [goObservation, rustObservation]) {
    const names = observation.socket.updates.map((update) => update.update);
    for (const kind of ["AuthOk", "EngineStarted", "Inbox", "Status", "Exited"]) {
      expect(names).toContain(kind);
    }
    expect(names.indexOf("EngineStarted")).toBeLessThan(names.indexOf("Inbox"));
    expect(names.indexOf("EngineStarted")).toBeLessThan(names.indexOf("Status"));
  }

  expectStrictParity(goObservation, rustObservation);
}, 180_000);

test("strict mirror startup: reserved-name skips, Inbox and Status match in order", async () => {
  const { go, rust } = await engines();
  const goObservation = await runScenario(strictMirrorStartupScenario, go);
  const rustObservation = await runScenario(strictMirrorStartupScenario, rust);
  expectClean(goObservation);
  expectClean(rustObservation);

  const activities = goObservation.socket.updates
    .filter((update) => update.update === "Activity")
    .map((update) => ({ kind: update.kind, path: update.path }));
  expect(activities).toEqual([
    { kind: "Skipped", path: ".pds" },
    { kind: "Skipped", path: ".pds-vfs-backing" },
  ]);

  expectStrictParity(goObservation, rustObservation);
}, 180_000);
