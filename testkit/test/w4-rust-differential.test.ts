import { afterAll, expect, test } from "bun:test";
import { requireMountedObservation, requireRealFuse } from "../src/fuse.ts";
import {
  cleanupReferenceGoEngine,
  cleanupReferenceRustEngine,
  ensureReferenceGoEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario } from "../src/scenario.ts";
import {
  firstRunLocalUploadScenario,
  watcherCreateEditScenario,
} from "../src/scenarios/w3-local.ts";
import {
  placeholderHydrateWriteCapScenario,
  placeholderLayoutConversionScenario,
} from "../src/scenarios/w4-placeholder.ts";

afterAll(async () => {
  await cleanupReferenceGoEngine();
  await cleanupReferenceRustEngine();
});

/**
 * Rust-vs-Go differential coverage through the same process/socket boundary
 * (`EngineCommand`: binary + args + environment). The Go engine is the
 * behavioral reference; both run the identical scenario definitions against
 * equivalent isolated roots and the same scripted fake sidecar.
 *
 * Some observations legitimately differ between the engines without changing
 * behavior: local wall-clock mtimes, and the position of `drive.events.start`
 * relative to the first watcher-driven upload (the Rust actor starts the
 * event stream during bootstrap). The semantic projection keeps logical state,
 * sidecar traffic, filesystem output, and lifecycle updates while dropping
 * those two incidental ordering/timestamp differences.
 */
async function engines() {
  return {
    go: { label: "go", binary: await ensureReferenceGoEngine() },
    rust: { label: "rust", binary: await ensureReferenceRustEngine() },
  };
}

type Observation = Awaited<ReturnType<typeof runScenario>>;
type Row = Record<string, unknown>;

function table(observation: Observation, name: string): Row[] {
  return observation.db?.tables.find((candidate) => candidate.name === name)?.rows ?? [];
}

function stripRow(row: Row, keys: string[]): Row {
  const copy: Row = { ...row };
  for (const key of keys) delete copy[key];
  return copy;
}

function semantic(observation: Observation) {
  const nodes = table(observation, "nodes")
    .map((row) => stripRow(row, ["__rowid", "mtime"]))
    .sort((left, right) => String(left.local_path).localeCompare(String(right.local_path)));
  const transfers = table(observation, "transfers")
    .map((row) => stripRow(row, ["__rowid", "updated_at"]))
    .sort((left, right) =>
      String(left.transfer_id).localeCompare(String(right.transfer_id)),
    );
  const meta = table(observation, "meta").map((row) => stripRow(row, ["__rowid"]));
  const tombstones = table(observation, "tombstones").map((row) =>
    stripRow(row, ["__rowid", "deleted_at"]),
  );
  const requests = (method: string) =>
    observation.sidecar.events
      .filter((event) => event.direction === "request" && event.method === method)
      .map((event) => event.params ?? {});
  return {
    nodes,
    transfers,
    meta,
    tombstones,
    uploads: requests("drive.upload").map((params) =>
      stripRow(params, ["path", "mtime"]),
    ),
    downloads: requests("drive.download").map((params) => stripRow(params, ["path"])),
    fs: observation.fs,
    commands: observation.socket.commands.map((command) => command.cmd),
    protocolErrors: observation.socket.protocolErrors,
    cleanup: observation.cleanup,
  };
}

test(
  "differential: first-run remote enumeration and local upload match",
  async () => {
    const { go, rust } = await engines();
    const goObservation = await runScenario(firstRunLocalUploadScenario, go);
    const rustObservation = await runScenario(firstRunLocalUploadScenario, rust);
    expect(semantic(rustObservation)).toEqual(semantic(goObservation));
    expect(rustObservation.cleanup).toEqual({
      workspaceRemoved: true,
      childrenReaped: true,
      mountsLeft: [],
      socketsRemoved: 0,
    });
  },
  300_000,
);

test(
  "differential: watcher create/edit debounce matches",
  async () => {
    const { go, rust } = await engines();
    const goObservation = await runScenario(watcherCreateEditScenario, go);
    const rustObservation = await runScenario(watcherCreateEditScenario, rust);
    expect(semantic(rustObservation)).toEqual(semantic(goObservation));
  },
  300_000,
);

test(
  "differential: placeholder hydration/revision/live-cap matches",
  async () => {
    requireRealFuse();
    const { go, rust } = await engines();
    const goObservation = await runScenario(placeholderHydrateWriteCapScenario, go);
    const rustObservation = await runScenario(placeholderHydrateWriteCapScenario, rust);
    requireMountedObservation(goObservation);
    requireMountedObservation(rustObservation);
    expect(semantic(rustObservation)).toEqual(semantic(goObservation));
  },
  300_000,
);

test(
  "differential: layout conversion into the backing cache matches",
  async () => {
    requireRealFuse();
    const { go, rust } = await engines();
    const goObservation = await runScenario(placeholderLayoutConversionScenario, go);
    const rustObservation = await runScenario(placeholderLayoutConversionScenario, rust);
    requireMountedObservation(goObservation);
    requireMountedObservation(rustObservation);
    expect(semantic(rustObservation)).toEqual(semantic(goObservation));
  },
  300_000,
);
