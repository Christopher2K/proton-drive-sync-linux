import { afterAll, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { requireMountedObservation, requireRealFuse } from "../src/fuse.ts";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario } from "../src/scenario.ts";
import {
  placeholderHydrateWriteCapScenario,
  placeholderLayoutConversionScenario,
} from "../src/scenarios/w4-placeholder.ts";

afterAll(async () => {
  await cleanupReferenceRustEngine();
});

function table(observation: Awaited<ReturnType<typeof runScenario>>, name: string) {
  return observation.db?.tables.find((candidate) => candidate.name === name);
}

test(
  "Rust: placeholder hydration, revision, write-through, and live cap",
  async () => {
    requireRealFuse();
    const binary = await ensureReferenceRustEngine();
    const observation = await runScenario(placeholderHydrateWriteCapScenario, {
      label: "rust",
      binary,
    });
    expect(observation.socket.protocolErrors).toEqual([]);
    expect(observation.cleanup).toEqual({
      workspaceRemoved: true,
      childrenReaped: true,
      mountsLeft: [],
      socketsRemoved: 0,
    });
    requireMountedObservation(observation);

    const nodes = table(observation, "nodes")?.rows ?? [];
    const empty = nodes.find((row) => row.local_path === "empty.txt");
    const created = nodes.find((row) => row.local_path === "new.txt");
    expect(empty).toMatchObject({ node_uid: "node-empty", sync_state: "synced" });
    expect(created).toMatchObject({ node_uid: "node-new", sync_state: "synced" });
    expect(table(observation, "tombstones")?.rows).toEqual([]);

    const downloads = observation.sidecar.events.filter(
      (event) => event.direction === "request" && event.method === "drive.download",
    ) as { params?: Record<string, unknown> }[];
    expect(downloads).toHaveLength(1);
    expect(downloads[0]?.params).toMatchObject({ nodeUid: "node-empty" });

    const uploads = observation.sidecar.events.filter(
      (event) => event.direction === "request" && event.method === "drive.upload",
    ) as { params?: Record<string, unknown> }[];
    expect(uploads).toHaveLength(2);
    expect(uploads.filter((upload) => upload.params?.nodeUid === "node-empty")).toHaveLength(1);
    expect(uploads.find((upload) => upload.params?.name === "new.txt")?.params?.nodeUid).toBeUndefined();

    // The mount is unmounted before the observation; only engine-internal
    // state and the empty placeholder tree remain.
    const files = observation.fs?.entries.filter((entry) => entry.type === "file") ?? [];
    expect(files).toEqual([]);
  },
  180_000,
);

test(
  "Rust: layout conversion adopts root content into the backing cache",
  async () => {
    requireRealFuse();
    const binary = await ensureReferenceRustEngine();
    const observation = await runScenario(placeholderLayoutConversionScenario, {
      label: "rust",
      binary,
    });
    expect(observation.socket.protocolErrors).toEqual([]);
    expect(observation.cleanup).toEqual({
      workspaceRemoved: true,
      childrenReaped: true,
      mountsLeft: [],
      socketsRemoved: 0,
    });
    requireMountedObservation(observation);

    const nodes = table(observation, "nodes")?.rows ?? [];
    const legacy = nodes.find((row) => row.local_path === "legacy.txt");
    expect(legacy).toMatchObject({ node_uid: "node-legacy", sync_state: "synced" });
    expect(legacy?.sha1).toBe(
      createHash("sha1").update("local legacy").digest("hex"),
    );

    const uploads = observation.sidecar.events.filter(
      (event) => event.direction === "request" && event.method === "drive.upload",
    ) as { params?: Record<string, unknown> }[];
    expect(uploads).toHaveLength(1);
    expect(uploads[0]?.params).toMatchObject({ name: "legacy.txt", parentUid: "root" });

    const files = observation.fs?.entries.filter((entry) => entry.type === "file") ?? [];
    expect(files).toEqual([]);
  },
  180_000,
);
