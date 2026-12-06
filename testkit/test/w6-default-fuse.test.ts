import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { requireRealFuse } from "../src/fuse.ts";
import { runScenario } from "../src/scenario.ts";
import { defaultModeFuseBatteryScenario } from "../src/scenarios/w6.ts";

afterAll(async () => {
  await cleanupReferenceRustEngine();
});

function meta(observation: Awaited<ReturnType<typeof runScenario>>): Map<string, string> {
  const rows =
    observation.db?.tables.find((table) => table.name === "meta")?.rows ?? [];
  return new Map(rows.map((row) => [String(row.key), String(row.value)]));
}

test(
  "native-disk real-FUSE default-mode battery: Rust mounts, hydrates, and writes through",
  async () => {
    // Throws PREREQUISITE UNMET on hosts without setuid fusermount3 or on a
    // non-native filesystem; never a silent skip.
    requireRealFuse();

    const engine = { label: "rust", binary: await ensureReferenceRustEngine() };
    const observation = await runScenario(defaultModeFuseBatteryScenario, engine);
    expect(observation.socket.protocolErrors).toEqual([]);
    expect(observation.cleanup).toEqual({
      workspaceRemoved: true,
      childrenReaped: true,
      mountsLeft: [],
      socketsRemoved: 0,
    });
    const mountFailure = observation.socket.updates.find(
      (update) => update.update === "MountUnavailable" || update.update === "Failed",
    );
    expect({
      mountFailure: mountFailure ?? null,
      started: observation.socket.updates.some((update) => update.update === "EngineStarted"),
    }).toEqual({ mountFailure: null, started: true });
    expect(meta(observation).get("sync_mode")).toBe("placeholders");
  },
  300_000,
);
