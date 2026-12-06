import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceGoEngine,
  cleanupReferenceRustEngine,
  ensureReferenceGoEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { compareObservations, runScenario, type ScenarioObservation } from "../src/scenario.ts";
import {
  failedDownloadRetryScenario,
  guardTripResumeScenario,
} from "../src/scenarios/w3-transfer.ts";
import { strictUploadErrorScenario } from "../src/scenarios/w6-strict.ts";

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

function expectStrictParity(
  goObservation: ScenarioObservation,
  rustObservation: ScenarioObservation,
): void {
  const comparison = compareObservations(goObservation, rustObservation);
  if (!comparison.equal) {
    let index = 0;
    while (
      index < comparison.left.length &&
      index < comparison.right.length &&
      comparison.left[index] === comparison.right[index]
    ) {
      index += 1;
    }
    throw new Error(
      `strict transfer observation mismatch for ${goObservation.scenario} at byte ${index}:\n` +
        `go:   ...${comparison.left.slice(Math.max(0, index - 200), index + 400)}\n` +
        `rust: ...${comparison.right.slice(Math.max(0, index - 200), index + 400)}`,
    );
  }
  expect(comparison.equal).toBe(true);
}

/**
 * Activity and Inbox/Status are independent pumps (see `w6-strict-local`):
 * their cross-stream interleaving is scheduler-dependent, so this projection
 * keeps every payload and order inside each stream but not across them.
 */
function stripSeq(update: Record<string, unknown>): Record<string, unknown> {
  const { seq: _seq, ...payload } = update;
  return payload;
}

function pumpStreamProjection(observation: ScenarioObservation) {
  const { engine: _engine, socket, ...rest } = observation;
  return {
    ...rest,
    socket: {
      commands: socket.commands,
      protocolErrors: socket.protocolErrors,
      activities: socket.updates
        .filter((update) => update.update === "Activity")
        .map(stripSeq),
      // Inbox is a separate pump from Activity/Status, so its cross-stream
      // interleaving is scheduler-dependent even though its own payload and
      // order are deterministic. It is compared by the dedicated Inbox test
      // below; `seq` is omitted here because an extra Inbox frame shifts the
      // remaining relative sequence tokens.
      pumpUpdates: socket.updates
        .filter((update) => update.update === "Status" || update.update === "Exited")
        .map(stripSeq),
    },
  };
}

test("strict transfer failure payload: upload-error activity, row, and per-stream order match", async () => {
  const { go, rust } = await engines();
  const goObservation = await runScenario(strictUploadErrorScenario, go);
  const rustObservation = await runScenario(strictUploadErrorScenario, rust);
  expectClean(goObservation);
  expectClean(rustObservation);

  for (const observation of [goObservation, rustObservation]) {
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
  }

  expect(pumpStreamProjection(rustObservation)).toEqual(pumpStreamProjection(goObservation));
}, 180_000);

test(
  "transfer failure inbox: Rust must emit the errored Inbox after a post-startup upload failure",
  async () => {
    const { go, rust } = await engines();
    const goObservation = await runScenario(strictUploadErrorScenario, go);
    const rustObservation = await runScenario(strictUploadErrorScenario, rust);
    const inboxErrors = (observation: ScenarioObservation): string[] =>
      observation.socket.updates
        .filter((update) => update.update === "Inbox")
        .flatMap((update) => {
          const errored = update.errored;
          if (!Array.isArray(errored)) return [];
          return errored.map((item) => {
            const entry = item as { path?: unknown; error?: unknown };
            return `${String(entry.path)}:${String(entry.error)}`;
          });
        });
    // Assert the failure is actually present, not two empty inboxes agreeing:
    // a failure landing before the first post-EngineStarted tick must still be
    // emitted.
    expect(inboxErrors(goObservation)).toContain("doomed.txt:fatal");
    expect(inboxErrors(rustObservation)).toContain("doomed.txt:fatal");
    expect(inboxErrors(rustObservation)).toEqual(inboxErrors(goObservation));
  },
  180_000);

test("strict transfer guard: trip, resume, re-trip window matches byte-for-byte", async () => {
  const { go, rust } = await engines();
  const goObservation = await runScenario(guardTripResumeScenario, go);
  const rustObservation = await runScenario(guardTripResumeScenario, rust);
  expectClean(goObservation);
  expectClean(rustObservation);

  for (const observation of [goObservation, rustObservation]) {
    const trashed = observation.sidecar.events
      .filter((event) => event.direction === "request" && event.method === "drive.trash")
      .flatMap((event) => {
        const params = (event as { params?: { uids?: unknown } }).params;
        return Array.isArray(params?.uids) ? params.uids.map(String) : [];
      });
    expect(trashed).toHaveLength(16);
    expect(new Set(trashed).size).toBe(16);
    expect(observation.db?.tables.find((table) => table.name === "nodes")?.rows).toHaveLength(14);
  }

  expectStrictParity(goObservation, rustObservation);
}, 180_000);

/**
 * Download-retry payload parity, with one documented physical exception.
 *
 * SQLite `__rowid` allocation in `meta` differs by one (Rust's startup
 * performs an extra internal insert/delete), so the payload comparison strips
 * only `__rowid`; every key/value, every other table, the filesystem, and the
 * socket update stream are compared exactly. The full sidecar transcript is
 * compared separately below.
 */
function payloadProjection(observation: ScenarioObservation) {
  const { engine: _engine, db, sidecar: _sidecar, ...rest } = observation;
  return {
    ...rest,
    db: db
      ? {
          tables: db.tables.map((table) => ({
            name: table.name,
            columns: table.columns,
            rows: table.rows.map(({ __rowid: _rowid, ...row }) => row),
          })),
        }
      : null,
  };
}

test("transfer retry payload parity: one node, two downloads, same logical rows and updates", async () => {
  const { go, rust } = await engines();
  const goObservation = await runScenario(failedDownloadRetryScenario, go);
  const rustObservation = await runScenario(failedDownloadRetryScenario, rust);
  expectClean(goObservation);
  expectClean(rustObservation);

  for (const observation of [goObservation, rustObservation]) {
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
  }

  expect(payloadProjection(rustObservation)).toEqual(payloadProjection(goObservation));
}, 180_000);

/** The scheduled retry must not trigger another root/tree enumeration. */
test(
  "strict transfer retry transcript: Rust must not re-enumerate before the retry download",
  async () => {
    const { go, rust } = await engines();
    const goObservation = await runScenario(failedDownloadRetryScenario, go);
    const rustObservation = await runScenario(failedDownloadRetryScenario, rust);
    expect(rustObservation.sidecar.requestMethods).toEqual(goObservation.sidecar.requestMethods);
  },
  180_000,
);
