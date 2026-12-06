import { afterAll, test } from "bun:test";
import {
  cleanupReferenceGoEngine,
  cleanupReferenceRustEngine,
  ensureReferenceGoEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario } from "../src/scenario.ts";
import { midTransferSelfEventScenario } from "../src/scenarios/w6-self-event.ts";

afterAll(async () => {
  await cleanupReferenceGoEngine();
  await cleanupReferenceRustEngine();
});

/**
 * Both engines must recognize echoes of their own uploads while a newer local
 * edit is pending, without a conflict copy or a download of the older head.
 * Assertions live in `testkit/src/scenarios/w6-self-event.ts`: one node, newest
 * final content v2, and no `drive.download` of `node-self`.
 */
test(
  "mid-transfer self-event (Go): echo of own upload must not conflict with a pending edit",
  async () => {
    const observation = await runScenario(midTransferSelfEventScenario, {
      label: "go",
      binary: await ensureReferenceGoEngine(),
    });
    // Reaching here means the engine coalesced the echo correctly.
    if (observation.socket.protocolErrors.length > 0) {
      throw new Error(`protocol errors: ${JSON.stringify(observation.socket.protocolErrors)}`);
    }
  },
  180_000,
);

test(
  "mid-transfer self-event (Rust): echo of own upload must not conflict with a pending edit",
  async () => {
    const observation = await runScenario(midTransferSelfEventScenario, {
      label: "rust",
      binary: await ensureReferenceRustEngine(),
    });
    if (observation.socket.protocolErrors.length > 0) {
      throw new Error(`protocol errors: ${JSON.stringify(observation.socket.protocolErrors)}`);
    }
  },
  180_000,
);
