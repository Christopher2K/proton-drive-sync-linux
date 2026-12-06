import { existsSync } from "node:fs";
import { mkdtemp, rm, stat } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { runCommand } from "./process.ts";
import { testkitTmpBase } from "./workspace.ts";

const REPO_ROOT = fileURLToPath(new URL("../..", import.meta.url));
const ENGINE_GO_DIR = join(REPO_ROOT, "engine-go");
const ENGINE_RS_DIR = join(REPO_ROOT, "engine-rs");

let cached: { path: string; buildDir: string } | null = null;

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

let rustCached: { path: string; buildDir: string } | null = null;

export async function cleanupReferenceRustEngine(): Promise<void> {
  // The Cargo target directory is shared and intentionally kept between runs.
  rustCached = null;
}

/**
 * Resolve the Go reference engine. `PDS_REFERENCE_ENGINE` skips the build;
 * otherwise build once per test process into an isolated temp directory.
 */
export async function ensureReferenceGoEngine(): Promise<string> {
  const explicit = process.env.PDS_REFERENCE_ENGINE;
  if (explicit) {
    if (!existsSync(explicit)) {
      throw new Error(`PDS_REFERENCE_ENGINE does not exist: ${explicit}`);
    }
    return explicit;
  }
  if (cached) return cached.path;

  const buildDir = await mkdtemp(join(testkitTmpBase(), "pds-testkit-engine-"));
  const output = join(buildDir, "pds-engine-go");
  const result = await runCommand("go", ["build", "-o", output, "./cmd/pds-engine-go"], {
    cwd: ENGINE_GO_DIR,
    timeoutMs: 180_000,
  });
  if (result.code !== 0) {
    await rm(buildDir, { recursive: true, force: true });
    throw new Error(
      `testkit: go build failed (exit ${result.code})\n${result.stdout}\n${result.stderr}`,
    );
  }
  await stat(output);
  cached = { path: output, buildDir };
  return output;
}

export async function cleanupReferenceGoEngine(): Promise<void> {
  if (!cached) return;
  const { buildDir } = cached;
  cached = null;
  await rm(buildDir, { recursive: true, force: true, maxRetries: 3 });
}
