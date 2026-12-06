import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario } from "../src/scenario.ts";
import {
  failedDownloadRetryScenario,
  guardTripResumeScenario,
} from "../src/scenarios/w3-transfer.ts";

afterAll(async () => {
  await cleanupReferenceRustEngine();
});

function table(observation: Awaited<ReturnType<typeof runScenario>>, name: string) {
  return observation.db?.tables.find((candidate) => candidate.name === name);
}

test(
  "Rust: guard trips, one resume approves, new deletes re-trip, only Trash is used",
  async () => {
    const binary = await ensureReferenceRustEngine();
    const observation = await runScenario(guardTripResumeScenario, {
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

    const trashRequests = observation.sidecar.events.filter(
      (event) =>
        event.direction === "request" && (event as { method?: string }).method === "drive.trash",
    );
    const trashUids = trashRequests.flatMap((event) => {
      const params = (event as { params?: { uids?: unknown } }).params;
      return Array.isArray(params?.uids) ? params.uids.map(String) : [];
    });
    expect(trashUids).toHaveLength(16);
    expect(new Set(trashUids).size).toBe(16);
    expect(new Set(trashUids)).toEqual(
      new Set(Array.from({ length: 16 }, (_, index) => `node-f${String(index).padStart(2, "0")}`)),
    );

    const uploads = observation.sidecar.events.filter(
      (event) =>
        event.direction === "request" && (event as { method?: string }).method === "drive.upload",
    );
    expect(uploads).toEqual([]);

    const nodes = table(observation, "nodes");
    expect(nodes?.rows).toHaveLength(14);
    expect(table(observation, "tombstones")?.rows).toEqual([]);
    const meta = table(observation, "meta");
    expect(meta?.rows.some((row) => row.key === "guard_paused")).toBe(false);

    const files = observation.fs?.entries.filter((entry) => entry.type === "file") ?? [];
    expect(files).toHaveLength(14);
    expect(files.map((entry) => entry.path)).toEqual(
      Array.from({ length: 14 }, (_, index) => `f${String(index + 16).padStart(2, "0")}.txt`),
    );
  },
  120_000,
);

test(
  "Rust: failed download keeps the destination absent and retries to completion",
  async () => {
    const binary = await ensureReferenceRustEngine();
    const observation = await runScenario(failedDownloadRetryScenario, {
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

    const downloads = observation.sidecar.events.filter(
      (event) =>
        event.direction === "request" && (event as { method?: string }).method === "drive.download",
    );
    expect(downloads).toHaveLength(2);

    const nodes = table(observation, "nodes");
    expect(nodes?.rows).toHaveLength(1);
    const node = nodes?.rows[0];
    expect(node).toMatchObject({
      local_path: "flaky.txt",
      node_uid: "node-flaky",
      kind: "file",
      sync_state: "synced",
      last_error: null,
    });

    const transfers = table(observation, "transfers");
    expect(
      transfers?.rows.map((row) => ({ state: row.state, error: row.error })).sort((left, right) => {
        const leftKey = `${left.state}:${left.error}`;
        const rightKey = `${right.state}:${right.error}`;
        return leftKey.localeCompare(rightKey);
      }),
    ).toEqual([
      { error: "", state: "done" },
      { error: "rpc error 1003: rate limited", state: "error" },
    ]);

    expect(observation.fs?.entries.map((entry) => entry.path)).toEqual(["flaky.txt"]);
    expect(table(observation, "tombstones")?.rows).toEqual([]);
  },
  120_000,
);
