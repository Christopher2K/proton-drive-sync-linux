import { existsSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { stat } from "node:fs/promises";
import { runCommand } from "./process.ts";

const REPO_ROOT = fileURLToPath(new URL("../..", import.meta.url));
const ENGINE_RS_DIR = join(REPO_ROOT, "engine-rs");

let rustCached: { path: string; buildDir: string } | null = null;

/**
 * Resolve the Rust engine. `PDS_REFERENCE_RUST_ENGINE` skips the build;
 * otherwise build once per test process into the repository target dir.
 */
export async function ensureReferenceRustEngine(): Promise<string> {
  const explicit = process.env.PDS_REFERENCE_RUST_ENGINE;
  if (explicit) {
    if (!existsSync(explicit)) {
      throw new Error(`PDS_REFERENCE_RUST_ENGINE does not exist: ${explicit}`);
    }
    return explicit;
  }
  if (rustCached) return rustCached.path;

  const result = await runCommand(
    "cargo",
    ["build", "--bin", "pds-engine", "--quiet"],
    { cwd: ENGINE_RS_DIR, timeoutMs: 300_000 },
  );
  if (result.code !== 0) {
    throw new Error(
      `testkit: cargo build failed (exit ${result.code})\n${result.stdout}\n${result.stderr}`,
    );
  }
  const output = join(ENGINE_RS_DIR, "target", "debug", "pds-engine");
  await stat(output);
  rustCached = { path: output, buildDir: ENGINE_RS_DIR };
  return output;
}

export async function cleanupReferenceRustEngine(): Promise<void> {
  // The Cargo target directory is shared and intentionally kept between runs.
  rustCached = null;
}
