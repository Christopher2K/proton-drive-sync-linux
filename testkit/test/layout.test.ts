import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  engineStateDir,
  externalStateDb,
  inRootStateDb,
  rootKey,
  stateDbCandidates,
} from "../src/layout.ts";

const REPO_ROOT = fileURLToPath(new URL("../..", import.meta.url));
const FIXTURE = join(REPO_ROOT, "testkit", "fixtures", "root-key", "vectors.json");

type Fixture = { vectors: { path: string; key: string }[] };

test("root key matches the shared Rust/Go fixture", () => {
  const fixture = JSON.parse(readFileSync(FIXTURE, "utf8")) as Fixture;
  for (const vector of fixture.vectors) {
    expect(rootKey(vector.path), `root key for ${JSON.stringify(vector.path)}`).toBe(vector.key);
  }
});

test("state path helpers mirror the shared layout template", () => {
  const xdgData = "/tmp/xdg/data";
  const root = "/home/u/ProtonDrive";
  const stateDir = join(xdgData, "proton-drive-sync", "roots", rootKey(root));
  expect(engineStateDir(root, xdgData)).toBe(stateDir);
  expect(externalStateDb(root, xdgData)).toBe(join(stateDir, "state.db"));
  expect(inRootStateDb(root)).toBe(join(root, ".pds", "state.db"));
  expect(stateDbCandidates(root, xdgData)).toEqual([
    join(root, ".pds", "state.db"),
    join(stateDir, "state.db"),
  ]);
});
