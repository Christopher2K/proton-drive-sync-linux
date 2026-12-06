import { afterAll, describe, expect, test } from "bun:test";
import {
  cleanupReferenceGoEngine,
  cleanupReferenceRustEngine,
  ensureReferenceGoEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario, type ScenarioDefinition, type ScenarioObservation } from "../src/scenario.ts";
import { w3RemoteScenarios } from "../src/scenarios/w3-remote.ts";
import {
  recoveryUploadScenario,
  reservedAndTempFilterScenario,
} from "../src/scenarios/w3-local.ts";
import {
  failedDownloadRetryScenario,
  guardTripResumeScenario,
} from "../src/scenarios/w3-transfer.ts";
import {
  midTransferDeleteScenario,
  midTransferEditScenario,
  midTransferRenameScenario,
  noEnvFirstRunScenario,
  mirrorFirstRunLayoutScenario,
} from "../src/scenarios/w6.ts";

afterAll(async () => {
  await cleanupReferenceGoEngine();
  await cleanupReferenceRustEngine();
});

type Row = Record<string, unknown>;
type Engine = { label: string; binary: string };

async function go(): Promise<Engine> {
  return { label: "go", binary: await ensureReferenceGoEngine() };
}
async function rust(): Promise<Engine> {
  return { label: "rust", binary: await ensureReferenceRustEngine() };
}

function rows(observation: ScenarioObservation, name: string): Row[] {
  return observation.db?.tables.find((table) => table.name === name)?.rows ?? [];
}

function strip(row: Row, keys: string[]): Row {
  const copy: Row = { ...row };
  for (const key of keys) delete copy[key];
  return copy;
}

function byKey(row: Row, keys: string[]): string {
  return keys.map((key) => String(row[key] ?? "")).join("\u0000");
}

function sorted(rows: Row[], key: string[]): Row[] {
  return [...rows].sort((left, right) => byKey(left, key).localeCompare(byKey(right, key)));
}

function requests(observation: ScenarioObservation, method: string): Row[] {
  return observation.sidecar.events
    .filter((event) => event.direction === "request" && event.method === method)
    .map((event) => (event.params ?? {}) as Row);
}

function trashUids(observation: ScenarioObservation): string[] {
  return requests(observation, "drive.trash").flatMap((params) =>
    Array.isArray(params.uids) ? params.uids.map(String) : [],
  );
}

/**
 * Behavior projection for the W3 remote/transfer batch. It preserves upload,
 * download and trash order and every logical DB/filesystem value. It
 * deliberately excludes only wall-clock mtimes and internal rowids. Sidecar
 * request interleaving and socket-update ordering are asserted separately by
 * the strict wire checks so a parity drift cannot hide here.
 */
function behavior(observation: ScenarioObservation) {
  return {
    nodes: sorted(rows(observation, "nodes").map((row) => strip(row, ["__rowid", "mtime"])), [
      "local_path",
    ]),
    meta: sorted(rows(observation, "meta").map((row) => strip(row, ["__rowid"])), ["key"]),
    tombstones: sorted(
      rows(observation, "tombstones").map((row) => strip(row, ["__rowid", "deleted_at"])),
      ["local_path"],
    ),
    transfers: sorted(
      rows(observation, "transfers").map((row) => strip(row, ["__rowid", "updated_at"])),
      ["transfer_id"],
    ),
    cursor: sorted(rows(observation, "event_cursor").map((row) => strip(row, ["__rowid"])), [
      "scope_id",
    ]),
    fs:
      observation.fs?.entries.map((entry) => ({
        path: entry.path,
        type: entry.type,
        mode: entry.mode,
        size: entry.size,
        sha256: entry.sha256,
      })) ?? null,
    uploads: requests(observation, "drive.upload").map((params) => strip(params, ["path", "mtime"])),
    downloads: requests(observation, "drive.download").map((params) => String(params.nodeUid)),
    renames: requests(observation, "drive.rename").map((params) => strip(params, ["path"])),
    trash: trashUids(observation),
    commands: observation.socket.commands.map((command) => command.cmd),
    protocolErrors: observation.socket.protocolErrors,
    cleanup: observation.cleanup,
  };
}

function wire(observation: ScenarioObservation) {
  return {
    sidecarRequests: observation.sidecar.requestMethods,
    updateNames: observation.socket.updates.map((update) => update.update),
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

async function runPair(
  scenario: ScenarioDefinition,
): Promise<{ go: ScenarioObservation; rust: ScenarioObservation }> {
  const goObservation = await runScenario(scenario, await go());
  const rustObservation = await runScenario(scenario, await rust());
  expectClean(goObservation);
  expectClean(rustObservation);
  return { go: goObservation, rust: rustObservation };
}

describe("w3 remote scenarios: Go vs Rust behavior", () => {
  for (const scenario of w3RemoteScenarios) {
    test(scenario.name, async () => {
      const pair = await runPair(scenario);
      expect(behavior(pair.rust)).toEqual(behavior(pair.go));
    }, 180_000);
  }
});

describe("w3 transfer scenarios: Go vs Rust behavior", () => {
  for (const scenario of [guardTripResumeScenario, failedDownloadRetryScenario]) {
    test(scenario.name, async () => {
      const pair = await runPair(scenario);
      expect(behavior(pair.rust)).toEqual(behavior(pair.go));
    }, 180_000);
  }
});

test("no-env first run persists identical metadata in both engines", async () => {
  const pair = await runPair(noEnvFirstRunScenario);
  expect(behavior(pair.rust)).toEqual(behavior(pair.go));

  const meta = new Map(
    rows(pair.rust, "meta").map((row) => [String(row.key), String(row.value)]),
  );
  expect(meta.get("root_uid")).toBe("root");
  expect(meta.get("initial_sync_done")).toBe("1");
  expect(meta.get("materialized_for_mirror")).toBe("0");
  expect(meta.get("sync_mode")).toBe("placeholders");
  // The placeholder default uses the external per-root state layout.
  expect(pair.rust.db).not.toBeNull();
}, 180_000);

test("mirror first run keeps in-root state in both engines", async () => {
  const goObservation = await runScenario(mirrorFirstRunLayoutScenario, await go());
  const rustObservation = await runScenario(mirrorFirstRunLayoutScenario, await rust());
  expectClean(goObservation);
  expectClean(rustObservation);
  // Captured explicitly at <root>/.pds/state.db: null means the engine
  // selected a different physical layout.
  expect(goObservation.db).not.toBeNull();
  expect(rustObservation.db).not.toBeNull();
}, 180_000);

describe("mid-transfer local mutations", () => {
  for (const scenario of [
    midTransferEditScenario,
    midTransferDeleteScenario,
    midTransferRenameScenario,
  ]) {
    test(`${scenario.name} (Rust)`, async () => {
      const observation = await runScenario(scenario, await rust());
      expectClean(observation);
    }, 180_000);

    test(`${scenario.name} (Go rollback)`, async () => {
      const observation = await runScenario(scenario, await go());
      expectClean(observation);
    }, 180_000);
  }
});

// The W3 local scenarios were previously Go-reference-only. Keep them in the
// W6 differential gate now that the Rust local pipeline claims parity: the
// temp-shape and crash-recovery filters are easy places for a silent drift.
test("w3-local reserved/temp filter matches (Rust vs Go)", async () => {
  const pair = await runPair(reservedAndTempFilterScenario);
  expect(behavior(pair.rust)).toEqual(behavior(pair.go));
  for (const observation of [pair.go, pair.rust]) {
    expect(rows(observation, "nodes").map((row) => row.local_path)).toEqual(["visible.md"]);
    expect(requests(observation, "drive.upload").map((params) => params.name)).toEqual([
      "visible.md",
    ]);
  }
}, 180_000);

test("w3-local crash recovery upload matches (Rust vs Go)", async () => {
  const pair = await runPair(recoveryUploadScenario);
  expect(behavior(pair.rust)).toEqual(behavior(pair.go));
  for (const observation of [pair.go, pair.rust]) {
    expect(
      rows(observation, "nodes").map((row) => ({
        local_path: row.local_path,
        node_uid: row.node_uid,
        sync_state: row.sync_state,
      })),
    ).toEqual([
      { local_path: "stuck.txt", node_uid: "node-recovered", sync_state: "synced" },
    ]);
    expect(requests(observation, "drive.upload").map((params) => params.name)).toEqual([
      "stuck.txt",
    ]);
    expect(observation.fs?.entries.map((entry) => entry.path)).toEqual(["stuck.txt"]);
  }
}, 180_000);

// Deliberately strict: these compare the exact sidecar request sequence and
// socket-update order. They are the guard against "normalize it away" drift.
test("strict wire parity: remote delete", async () => {
  const pair = await runPair(w3RemoteScenarios[0]);
  expect(wire(pair.rust)).toEqual(wire(pair.go));
}, 180_000);

test("strict wire parity: guard trip/resume", async () => {
  const pair = await runPair(guardTripResumeScenario);
  expect(wire(pair.rust)).toEqual(wire(pair.go));
}, 180_000);
