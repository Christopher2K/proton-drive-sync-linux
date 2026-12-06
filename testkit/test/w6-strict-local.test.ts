import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario, type ScenarioObservation } from "../src/scenario.ts";
import { strictLocalUploadScenario } from "../src/scenarios/w6-strict.ts";

afterAll(async () => {
  await cleanupReferenceRustEngine();
});

async function rust() {
  return { label: "rust", binary: await ensureReferenceRustEngine() };
}

function rows(observation: ScenarioObservation, name: string): Record<string, unknown>[] {
  return observation.db?.tables.find((table) => table.name === name)?.rows ?? [];
}

function uploads(observation: ScenarioObservation): Record<string, unknown>[] {
  return observation.sidecar.events
    .filter((event) => event.direction === "request" && event.method === "drive.upload")
    .map((event) => (event.params ?? {}) as Record<string, unknown>);
}

/**
 * A full-observation projection that keeps every payload and the order within
 * the two independent pump streams, but not their cross-stream interleaving.
 *
 * The Activity pump and the Inbox/Status projection pumps are separate
 * schedulers, so the relative order of Status and Inbox is scheduler-dependent.
 * Observed drift is only `Activity:Uploaded` moving across `Inbox`/`Status`;
 * every update name, payload, sidecar request, DB row, FS entry, and cleanup
 * value must still match exactly across runs.
 */
function pumpStreamProjection(observation: ScenarioObservation) {
  const { engine: _engine, socket, ...rest } = observation;
  const project = (updates: Record<string, unknown>[]) =>
    updates.map((update, index) => ({
      ...update,
      ...(update.seq === undefined ? {} : { seq: String(index + 1) }),
    }));
  const activities = project(socket.updates.filter((update) => update.update === "Activity"));
  const pumpUpdates = project(
    socket.updates
      .filter((update) => update.update !== "Activity")
      .filter((update, index, updates) => {
        if (update.update !== "Status" || index === 0) return true;
        const previous = updates[index - 1];
        if (previous.update !== "Status") return true;
        // The periodic Status pump may repeat the same payload under load.
        // Collapse only consecutive, byte-identical repeats, never a state change.
        return JSON.stringify({ ...update, seq: null }) !==
          JSON.stringify({ ...previous, seq: null });
      }),
  );
  return {
    ...rest,
    socket: {
      commands: socket.commands,
      protocolErrors: socket.protocolErrors,
      activities,
      pumpUpdates,
    },
  };
}

function expectContiguousSequence(observation: ScenarioObservation): void {
  const updates = observation.socket.updates;
  expect(updates.every((update) => update.seq !== undefined)).toBe(true);
  expect(updates.map((update) => String(update.seq))).toEqual(
    updates.map((_, index) => `<seq:${index + 1}>`),
  );
  const instance = updates[0]?.instance;
  expect(updates.every((update) => update.instance === instance)).toBe(true);
}

test("strict local upload: deterministic payloads and per-stream order (mtime pinned)", async () => {
  const engine = await rust();
  const first = await runScenario(strictLocalUploadScenario, engine);
  const second = await runScenario(strictLocalUploadScenario, engine);

  for (const observation of [first, second]) {
    expectContiguousSequence(observation);
    expect(observation.socket.protocolErrors).toEqual([]);
    expect(observation.cleanup).toEqual({
      workspaceRemoved: true,
      childrenReaped: true,
      mountsLeft: [],
      socketsRemoved: 0,
    });

    // Payload-level assertions are independent of pump interleaving.
    const activities = observation.socket.updates
      .filter((update) => update.update === "Activity")
      .map((update) => ({ kind: update.kind, path: update.path }));
    expect(activities).toContainEqual({ kind: "Uploaded", path: "fixed.txt" });

    const node = rows(observation, "nodes").find((row) => row.local_path === "fixed.txt");
    expect(node).toMatchObject({
      node_uid: "node-fixed",
      kind: "file",
      size: 11,
      mtime: 1_700_000_123,
      mode: 0o644,
      sync_state: "synced",
    });
    expect(node?.sha1).toBe("ed8edac3421ee7f4acbee6e5236f0a56b0d09ee4");
    expect(node?.synced_sha1).toBe(node?.sha1);

    expect(observation.fs?.entries.map((entry) => entry.path)).toEqual(["fixed.txt"]);
    expect(uploads(observation)).toMatchObject([
      {
        name: "fixed.txt",
        parentUid: "root",
        size: 11,
        mtime: 1_700_000_123,
        sha1: "ed8edac3421ee7f4acbee6e5236f0a56b0d09ee4",
      },
    ]);
  }

  expect(pumpStreamProjection(second)).toEqual(pumpStreamProjection(first));
}, 180_000);
