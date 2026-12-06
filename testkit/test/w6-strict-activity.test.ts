import { afterAll, expect, test } from "bun:test";
import {
  cleanupReferenceRustEngine,
  ensureReferenceRustEngine,
} from "../src/reference.ts";
import { runScenario } from "../src/scenario.ts";
import { activityVocabularyScenario } from "../src/scenarios/w6.ts";

afterAll(async () => {
  await cleanupReferenceRustEngine();
});

/**
 * The Activity `kind` vocabulary is part of the shell contract: the engine maps
 * its internal kebab-case kinds to PascalCase (`Skipped`, `Uploaded`, …) for
 * the legacy update. A differing spelling is protocol drift, not a
 * normalization detail.
 */
test("strict activity vocabulary: a skipped symlink uses the legacy kind", async () => {
  const observation = await runScenario(activityVocabularyScenario, {
    label: "rust",
    binary: await ensureReferenceRustEngine(),
  });

  const activity = observation.socket.updates.find((update) => update.update === "Activity");
  expect(activity).toMatchObject({
    update: "Activity",
    path: "link.txt",
    kind: "Skipped",
  });
  expect(observation.socket.protocolErrors).toEqual([]);
}, 180_000);
