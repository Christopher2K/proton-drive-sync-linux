import { spawnSync } from "node:child_process";
import { existsSync, readFileSync, realpathSync, statSync } from "node:fs";
import { join } from "node:path";
import { testkitTmpBase } from "./workspace.ts";

/**
 * Real-FUSE prerequisite helpers. These never return a silent pass: callers
 * either get a named unmet prerequisite or a thrown assertion failure.
 */

/** Why a real kernel mount is impossible on this host, if it is. */
export function fusePrerequisite(): string | null {
  if (!existsSync("/dev/fuse")) {
    return "/dev/fuse is not present; real-kernel placeholder evidence is impossible";
  }
  const dirs = [
    ...(process.env.PATH ?? "").split(":").filter(Boolean),
    "/run/wrappers/bin",
    "/usr/bin",
    "/bin",
  ];
  for (const helper of ["fusermount3", "fusermount"]) {
    for (const dir of dirs) {
      const path = join(dir, helper);
      if (!existsSync(path)) continue;
      const mode = statSync(path).mode;
      if ((mode & 0o4000) === 0) continue;
      const probe = spawnSync(path, ["--version"], { stdio: "ignore" });
      if (probe.status === 0) return null;
    }
  }
  return "no setuid fusermount3/fusermount helper on PATH; real-kernel placeholder evidence is impossible";
}

type MountInfo = {
  mountPoint: string;
  fstype: string;
};

/** The nearest mount covering `path`, from /proc/self/mountinfo. */
export function mountInfoFor(path: string): MountInfo | null {
  let target: string;
  try {
    target = realpathSync(path);
  } catch {
    return null;
  }
  let data: string;
  try {
    data = readFileSync("/proc/self/mountinfo", "utf8");
  } catch {
    return null;
  }
  let best: MountInfo | null = null;
  for (const line of data.split("\n")) {
    if (line.trim() === "") continue;
    const fields = line.split(" ");
    const separator = fields.indexOf("-");
    if (separator < 0 || fields.length < separator + 2) continue;
    const mountPoint = fields[4];
    if (!mountPoint) continue;
    const prefix = mountPoint.endsWith("/") ? mountPoint : `${mountPoint}/`;
    if (target !== mountPoint && !target.startsWith(prefix)) continue;
    if (best && best.mountPoint.length >= mountPoint.length) continue;
    best = { mountPoint, fstype: fields[separator + 1] ?? "unknown" };
  }
  return best;
}

const UNSUPPORTED_FILESYSTEMS = new Set([
  "fuse",
  "fuse3",
  "fuseblk",
  "virtiofs",
  "9p",
  "overlay",
  "nfs",
  "nfs4",
  "cifs",
  "smb3",
  "sshfs",
]);

/** Native disk is required: FUSE-over-FUSE or a share is not an oracle. */
export function nativeDiskPrerequisite(path = testkitTmpBase()): string | null {
  const info = mountInfoFor(path);
  if (!info) return `cannot read mountinfo for ${path}`;
  if (UNSUPPORTED_FILESYSTEMS.has(info.fstype) || info.fstype.startsWith("fuse.")) {
    return `testkit temp ${path} is on ${info.fstype} at ${info.mountPoint}; run on native disk`;
  }
  return null;
}

/** Throw an explicit unmet-prerequisite error instead of passing silently. */
export function requireRealFuse(options: { nativeDisk?: boolean; path?: string } = {}): void {
  const reason =
    fusePrerequisite() ??
    (options.nativeDisk === false ? null : nativeDiskPrerequisite(options.path));
  if (reason) throw new Error(`PREREQUISITE UNMET: ${reason}`);
}

type ObservationLike = {
  scenario?: string;
  socket: { updates: Record<string, unknown>[] };
};

/**
 * Fail loudly when a scenario reported `MountUnavailable`/`Failed`. A degraded
 * mount is not placeholder evidence and must not let a test pass quietly.
 */
export function requireMountedObservation(observation: ObservationLike): void {
  const failure = observation.socket.updates.find(
    (update) => update.update === "MountUnavailable" || update.update === "Failed",
  );
  if (failure) {
    throw new Error(
      `PREREQUISITE UNMET: ${observation.scenario ?? "scenario"} did not get a real FUSE mount: ` +
        JSON.stringify(failure),
    );
  }
}
