import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceGoEngine,
  cleanupReferenceRustEngine,
  ensureReferenceGoEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario, type ScenarioObservation } from "../src/scenario.ts";
import { strictLocalUploadScenario } from "../src/scenarios/w6-strict.ts";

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
 * the two independent Go/Rust pump streams, but not their cross-stream
 * interleaving.
 *
 * Precise reason: the Activity pump and the Inbox/Status projection pumps are
 * separate schedulers in Go (the Rust runtime's own `mirror_startup_*` test
 * says the relative order of Status and Inbox is scheduler-dependent in Go).
 * Observed drift is only `Activity:Uploaded` moving across `Inbox`/`Status`;
 * every update name, payload, sidecar request, DB row, FS entry, and cleanup
 * value must still match exactly.
 */
function pumpStreamProjection(observation: ScenarioObservation) {
  const { engine: _engine, socket, ...rest } = observation;
  return {
    ...rest,
    socket: {
      commands: socket.commands,
      protocolErrors: socket.protocolErrors,
      activities: socket.updates.filter((update) => update.update === "Activity"),
      pumpUpdates: socket.updates.filter((update) => update.update !== "Activity"),
    },
  };
}

test("strict local upload: deterministic payloads and per-stream order (mtime pinned)", async () => {
  const { go, rust } = await engines();
  const goObservation = await runScenario(strictLocalUploadScenario, go);
  const rustObservation = await runScenario(strictLocalUploadScenario, rust);

  for (const observation of [goObservation, rustObservation]) {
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

  expect(pumpStreamProjection(rustObservation)).toEqual(pumpStreamProjection(goObservation));
}, 180_000);
