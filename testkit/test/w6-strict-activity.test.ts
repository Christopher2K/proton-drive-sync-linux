import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceGoEngine,
  cleanupReferenceRustEngine,
  ensureReferenceGoEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { compareObservations, runScenario } from "../src/scenario.ts";
import { activityVocabularyScenario } from "../src/scenarios/w6.ts";

afterAll(async () => {
  await cleanupReferenceGoEngine();
  await cleanupReferenceRustEngine();
});

/**
 * The Activity `kind` vocabulary is part of the shell contract: the Go engine
 * maps its internal kebab-case kinds to PascalCase (`Skipped`, `Uploaded`, …)
 * for the legacy update. A differing spelling is protocol drift, not a
 * normalization detail.
 */
test("strict activity vocabulary parity: a skipped symlink uses the legacy kind", async () => {
  const goObservation = await runScenario(activityVocabularyScenario, {
    label: "go",
    binary: await ensureReferenceGoEngine(),
  });
  const rustObservation = await runScenario(activityVocabularyScenario, {
    label: "rust",
    binary: await ensureReferenceRustEngine(),
  });

  const goActivity = goObservation.socket.updates.find((update) => update.update === "Activity");
  const rustActivity = rustObservation.socket.updates.find(
    (update) => update.update === "Activity",
  );
  expect(goActivity).toMatchObject({ update: "Activity", path: "link.txt", kind: "Skipped" });
  expect(rustActivity).toMatchObject({ update: "Activity", path: "link.txt" });
  // Both engines project the legacy PascalCase vocabulary for the shell
  // (Rust via the runtime activity adapter, Go via backend.shellActivityKind).
  // A differing spelling here is protocol drift, not a normalization detail.
  expect(rustActivity?.kind).toBe(goActivity?.kind);

  const comparison = compareObservations(goObservation, rustObservation);
  expect({ equal: comparison.equal }).toEqual({ equal: true });
}, 180_000);
