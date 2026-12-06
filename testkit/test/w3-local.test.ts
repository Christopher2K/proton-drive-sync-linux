import { afterAll, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario } from "../src/scenario.ts";
import {
  firstRunLocalUploadScenario,
  recoveryUploadScenario,
  reservedAndTempFilterScenario,
  uploadErrorScenario,
  watcherCreateEditScenario,
} from "../src/scenarios/w3-local.ts";

afterAll(async () => {
  await cleanupReferenceRustEngine();
});

function table(observation: Awaited<ReturnType<typeof runScenario>>, name: string) {
  return observation.db?.tables.find((candidate) => candidate.name === name);
}

function uploads(observation: Awaited<ReturnType<typeof runScenario>>) {
  return observation.sidecar.events.filter(
    (event) =>
      event.direction === "request" && (event as { method?: string }).method === "drive.upload",
  ) as { params?: Record<string, unknown> }[];
}

function meta(
  observation: Awaited<ReturnType<typeof runScenario>>,
): Map<string, string> {
  const rows = table(observation, "meta")?.rows ?? [];
  return new Map(rows.map((row) => [String(row.key), String(row.value)]));
}

test(
  "Rust: first run enumerates the remote tree and uploads local-only files",
  async () => {
    const binary = await ensureReferenceRustEngine();
    const observation = await runScenario(firstRunLocalUploadScenario, {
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

    const requests = uploads(observation);
    expect(requests).toHaveLength(1);
    const content = "local first-run";
    expect(requests[0]?.params).toMatchObject({
      name: "mine.txt",
      parentUid: "root",
      size: content.length,
      sha1: createHash("sha1").update(content).digest("hex"),
    });
    expect(typeof requests[0]?.params?.mtime).toBe("number");

    const values = meta(observation);
    expect(values.get("root_uid")).toBe("root");
    expect(values.get("initial_sync_done")).toBe("1");
    expect(values.get("materialized_for_mirror")).toBe("1");

    const nodes = table(observation, "nodes")?.rows ?? [];
    expect(nodes).toHaveLength(1);
    expect(nodes[0]).toMatchObject({
      local_path: "mine.txt",
      node_uid: "node-mine",
      kind: "file",
      sync_state: "synced",
      synced_sha1: createHash("sha1").update(content).digest("hex"),
    });
    const transfers = table(observation, "transfers")?.rows ?? [];
    expect(transfers.map((row) => row.state)).toEqual(["done"]);
    expect(table(observation, "tombstones")?.rows).toEqual([]);

    const files = observation.fs?.entries.filter((entry) => entry.type === "file") ?? [];
    expect(files.map((entry) => entry.path)).toEqual(["mine.txt"]);
    expect(files[0]?.size).toBe(content.length);
  },
  120_000,
);

test(
  "Rust: reserved dirs and transient temps never upload",
  async () => {
    const binary = await ensureReferenceRustEngine();
    const observation = await runScenario(reservedAndTempFilterScenario, {
      label: "rust",
      binary,
    });

    const requests = uploads(observation);
    expect(requests).toHaveLength(1);
    expect(requests[0]?.params).toMatchObject({ name: "visible.md", parentUid: "root" });

    const nodes = table(observation, "nodes")?.rows ?? [];
    expect(nodes.map((row) => row.local_path)).toEqual(["visible.md"]);
    const values = meta(observation);
    expect(values.get("initial_sync_done")).toBe("1");
    expect(table(observation, "tombstones")?.rows).toEqual([]);
  },
  120_000,
);

test(
  "Rust: watcher create then edit reuses the node (debounced pipeline)",
  async () => {
    const binary = await ensureReferenceRustEngine();
    const observation = await runScenario(watcherCreateEditScenario, {
      label: "rust",
      binary,
    });

    const requests = uploads(observation);
    expect(requests).toHaveLength(2);
    expect(requests[0]?.params).toMatchObject({
      name: "watch.txt",
      parentUid: "root",
      sha1: createHash("sha1").update("v1").digest("hex"),
    });
    expect(requests[1]?.params).toMatchObject({
      name: "watch.txt",
      nodeUid: "node-watch",
      sha1: createHash("sha1").update("v2").digest("hex"),
    });
    expect(requests[1]?.params?.parentUid).toBeUndefined();

    const nodes = table(observation, "nodes")?.rows ?? [];
    expect(nodes).toHaveLength(1);
    expect(nodes[0]).toMatchObject({
      local_path: "watch.txt",
      node_uid: "node-watch",
      sync_state: "synced",
      sha1: createHash("sha1").update("v2").digest("hex"),
    });
    const transfers = table(observation, "transfers")?.rows ?? [];
    expect(transfers.map((row) => row.state)).toEqual(["done", "done"]);
  },
  120_000,
);

test(
  "Rust: crash recovery resets an uploading row, re-syncs it, and sweeps temps",
  async () => {
    const binary = await ensureReferenceRustEngine();
    const observation = await runScenario(recoveryUploadScenario, {
      label: "rust",
      binary,
    });

    const requests = uploads(observation);
    expect(requests).toHaveLength(1);
    expect(requests[0]?.params).toMatchObject({
      name: "stuck.txt",
      parentUid: "root",
      sha1: createHash("sha1").update("recovered").digest("hex"),
    });
    const nodes = table(observation, "nodes")?.rows ?? [];
    expect(nodes).toHaveLength(1);
    expect(nodes[0]).toMatchObject({
      local_path: "stuck.txt",
      node_uid: "node-recovered",
      sync_state: "synced",
    });
    expect(table(observation, "tombstones")?.rows).toEqual([]);
    const files = observation.fs?.entries.filter((entry) => entry.type === "file") ?? [];
    expect(files.map((entry) => entry.path)).toEqual(["stuck.txt"]);
  },
  120_000,
);

test(
  "Rust: non-retryable upload failure is recorded once and surfaced",
  async () => {
    const binary = await ensureReferenceRustEngine();
    const observation = await runScenario(uploadErrorScenario, {
      label: "rust",
      binary,
    });

    expect(uploads(observation)).toHaveLength(1);
    const nodes = table(observation, "nodes")?.rows ?? [];
    expect(nodes).toHaveLength(1);
    expect(nodes[0]).toMatchObject({
      local_path: "doomed.txt",
      sync_state: "dirty",
      last_error: "fatal",
    });
    const transfers = table(observation, "transfers")?.rows ?? [];
    expect(transfers.map((row) => ({ state: row.state, error: row.error }))).toEqual([
      { state: "error", error: "rpc error 1099: fatal" },
    ]);
    expect(table(observation, "tombstones")?.rows).toEqual([]);
  },
  120_000,
);
