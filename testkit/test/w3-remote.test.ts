import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { observationFingerprint, runScenario, type ScenarioDefinition } from "../src/scenario.ts";
import { w3RemoteScenarios } from "../src/scenarios/w3-remote.ts";

afterAll(async () => {
  await cleanupReferenceRustEngine();
});

type Tables = NonNullable<Awaited<ReturnType<typeof runScenario>>["db"]>["tables"];
type Rows = Tables[number]["rows"];

function table(observation: Awaited<ReturnType<typeof runScenario>>, name: string): Rows {
  return observation.db?.tables.find((entry) => entry.name === name)?.rows ?? [];
}

function paths(observation: Awaited<ReturnType<typeof runScenario>>): string[] {
  return table(observation, "nodes")
    .map((row) => String(row.local_path))
    .sort();
}

function cursor(observation: Awaited<ReturnType<typeof runScenario>>): string | undefined {
  const rows = table(observation, "event_cursor");
  return rows.length === 0 ? undefined : String(rows[0].event_id);
}

async function runDeterministically(scenario: ScenarioDefinition) {
  const binary = await ensureReferenceRustEngine();
  const engine = { label: "rust", binary };
  const first = await runScenario(scenario, engine);
  const second = await runScenario(scenario, engine);
  expect(observationFingerprint(second)).toBe(observationFingerprint(first));
  expect(first.socket.protocolErrors).toEqual([]);
  expect(first.cleanup.workspaceRemoved).toBe(true);
  expect(first.cleanup.childrenReaped).toBe(true);
  expect(first.cleanup.mountsLeft).toEqual([]);
  return first;
}

test(
  "w3 remote: delete removes the local folder and persists the cursor",
  async () => {
    const observation = await runDeterministically(w3RemoteScenarios[0]);
    expect(paths(observation)).toEqual([]);
    expect(cursor(observation)).toBe("evt-del-1");
    expect(observation.fs?.entries.map((entry) => entry.path)).not.toContain("TrashMe");
  },
  120_000,
);

test(
  "w3 remote: rename then move resolves by UID and rekeys",
  async () => {
    const observation = await runDeterministically(w3RemoteScenarios[1]);
    expect(paths(observation)).toEqual(["Archive", "Archive/Docs2"]);
    expect(cursor(observation)).toBe("evt-move");
  },
  120_000,
);

test(
  "w3 remote: child update before moved parent lands at the final path",
  async () => {
    const observation = await runDeterministically(w3RemoteScenarios[2]);
    expect(paths(observation)).toEqual(["Outer", "Outer/Documents", "Outer/Documents/Nested"]);
    expect(cursor(observation)).toBe("evt-parent");
    expect(observation.fs?.entries.map((entry) => entry.path)).toContain(
      "Outer/Documents/Nested",
    );
  },
  120_000,
);

test(
  "w3 remote: replayed events do not duplicate work and the marker advances the cursor",
  async () => {
    const observation = await runDeterministically(w3RemoteScenarios[3]);
    expect(paths(observation)).toEqual(["B"]);
    expect(cursor(observation)).toBe("evt-3");
  },
  120_000,
);

test(
  "w3 remote: a path collision keeps both versions under a conflict name",
  async () => {
    const observation = await runDeterministically(w3RemoteScenarios[4]);
    const nodePaths = paths(observation);
    expect(nodePaths).toContain("A");
    expect(nodePaths.some((path) => path.startsWith("A (conflict "))).toBe(true);
    expect(nodePaths).not.toContain("B");
    const conflictPath = nodePaths.find((path) => path.startsWith("A (conflict "))!;
    expect(observation.fs?.entries.map((entry) => entry.path)).toEqual(
      expect.arrayContaining(["A", conflictPath]),
    );
  },
  120_000,
);

test(
  "w3 remote: a 409 stale-base upload parks once without a conflict copy",
  async () => {
    const observation = await runDeterministically(w3RemoteScenarios[5]);
    const rows = table(observation, "nodes");
    const hello = rows.find((row) => row.local_path === "hello.txt");
    expect(hello).toMatchObject({
      node_uid: "node-hello",
      remote_conflicted: 1,
      sync_state: "dirty",
    });
    expect(rows.some((row) => String(row.local_path).startsWith("hello (conflict "))).toBe(
      false,
    );
    expect(observation.fs?.entries.map((entry) => entry.path)).toEqual(["hello.txt"]);
    expect(
      observation.sidecar.requestMethods.filter((method) => method === "drive.upload"),
    ).toHaveLength(1);
  },
  120_000,
);

test(
  "w3 remote: an auth failure parks the event and leaves the cursor untouched",
  async () => {
    const observation = await runDeterministically(w3RemoteScenarios[6]);
    expect(cursor(observation)).toBeUndefined();
    expect(paths(observation)).not.toContain("late");
    expect(observation.sidecar.requestMethods).toContain("drive.getNode");
    // The parked event must not be mistaken for a delivered cursor.
    expect(table(observation, "event_cursor")).toEqual([]);
  },
  120_000,
);
