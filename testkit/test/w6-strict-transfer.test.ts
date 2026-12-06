import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario, type ScenarioObservation } from "../src/scenario.ts";
import {
  failedDownloadRetryScenario,
  guardTripResumeScenario,
} from "../src/scenarios/w3-transfer.ts";
import { strictUploadErrorScenario } from "../src/scenarios/w6-strict.ts";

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

function inboxErrors(observation: ScenarioObservation): string[] {
  return observation.socket.updates
    .filter((update) => update.update === "Inbox")
    .flatMap((update) => {
      const errored = update.errored;
      if (!Array.isArray(errored)) return [];
      return errored.map((item) => {
        const entry = item as { path?: unknown; error?: unknown };
        return `${String(entry.path)}:${String(entry.error)}`;
      });
    });
}

test("strict transfer failure payload: upload-error activity, row, and inbox match", async () => {
  const observation = await runScenario(strictUploadErrorScenario, await rust());
  expectClean(observation);

  const activities = observation.socket.updates
    .filter((update) => update.update === "Activity")
    .map((update) => ({ kind: update.kind, path: update.path }));
  expect(activities).toContainEqual({ kind: "UploadErrored", path: "doomed.txt" });
  const node = observation.db?.tables
    .find((table) => table.name === "nodes")
    ?.rows.find((row) => row.local_path === "doomed.txt");
  expect(node).toMatchObject({
    sync_state: "dirty",
    last_error: "fatal",
    mtime: 1_700_000_124,
    mode: 0o644,
  });

  // Assert the failure is actually present, not an empty inbox: a failure
  // landing before the first post-EngineStarted tick must still be emitted.
  expect(inboxErrors(observation)).toContain("doomed.txt:fatal");
}, 180_000);

test("strict transfer guard: trip, resume, and re-trip use Trash exactly once per file", async () => {
  const observation = await runScenario(guardTripResumeScenario, await rust());
  expectClean(observation);

  const trashed = observation.sidecar.events
    .filter((event) => event.direction === "request" && event.method === "drive.trash")
    .flatMap((event) => {
      const params = (event as { params?: { uids?: unknown } }).params;
      return Array.isArray(params?.uids) ? params.uids.map(String) : [];
    });
  expect(trashed).toHaveLength(16);
  expect(new Set(trashed).size).toBe(16);
  expect(
    observation.db?.tables.find((table) => table.name === "nodes")?.rows,
  ).toHaveLength(14);
}, 180_000);

test("transfer retry payload: one node, two downloads, same logical rows and updates", async () => {
  const observation = await runScenario(failedDownloadRetryScenario, await rust());
  expectClean(observation);

  const downloads = observation.sidecar.events.filter(
    (event) => event.direction === "request" && event.method === "drive.download",
  );
  expect(downloads).toHaveLength(2);
  const node = observation.db?.tables
    .find((table) => table.name === "nodes")
    ?.rows.find((row) => row.local_path === "flaky.txt");
  expect(node).toMatchObject({
    node_uid: "node-flaky",
    sync_state: "synced",
    last_error: null,
  });
  expect(observation.fs?.entries.map((entry) => entry.path)).toEqual(["flaky.txt"]);
}, 180_000);

/**
 * The scheduled retry must not trigger another root/tree enumeration between
 * the failed download and the retry.
 */
test("strict transfer retry transcript: no re-enumeration before the retry download", async () => {
  const observation = await runScenario(failedDownloadRetryScenario, await rust());
  expectClean(observation);

  const requests = observation.sidecar.requestMethods;
  const downloadIndices = requests.reduce<number[]>((indices, method, index) => {
    if (method === "drive.download") indices.push(index);
    return indices;
  }, []);
  expect(downloadIndices).toHaveLength(2);
  const between = requests.slice(downloadIndices[0]! + 1, downloadIndices[1]!);
  expect(between).not.toContain("drive.getRoot");
  expect(between).not.toContain("drive.listChildren");
}, 180_000);
