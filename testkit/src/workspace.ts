import { randomBytes } from "node:crypto";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
} from "node:fs";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { ManagedProcess } from "./process.ts";

/**
 * Preferred temp base for all testkit artifacts. The environment asks for
 * `/tmp/opencode`; fall back to the OS temp dir only when that is unavailable.
 */
export function testkitTmpBase(): string {
  const configured = process.env.PDS_TESTKIT_TMP;
  if (configured) {
    mkdirSync(configured, { recursive: true, mode: 0o700 });
    return resolve(configured);
  }
  const preferred = "/tmp/opencode";
  try {
    if (statSync(preferred).isDirectory()) return preferred;
  } catch {
    // fall through
  }
  return tmpdir();
}

const FILTERED_ENV = new Set([
  "HOME",
  "TMPDIR",
  "TMP",
  "TEMP",
  "XDG_DATA_HOME",
  "XDG_CONFIG_HOME",
  "XDG_CACHE_HOME",
  "XDG_RUNTIME_DIR",
  "PDS_SYNC_ROOT",
  "PDS_SYNC_MODE",
  "PDS_CACHE_CAP",
  "PDS_SIDECAR_CMD",
  "PDS_SIDECAR_DIR",
  "PDS_ENGINE_BIN",
  "PDS_ENGINE_GO_SOCK",
]);

export type CleanupReport = {
  workspaceRemoved: boolean;
  childrenReaped: boolean;
  mountsLeft: string[];
  socketsRemoved: number;
};

/**
 * One isolated process/root/socket environment. Nothing in here points at a
 * production root, socket, XDG directory, account, or sidecar.
 */
export class IsolatedWorkspace {
  readonly dir: string;
  readonly root: string;
  readonly home: string;
  readonly tmpDir: string;
  readonly socketsDir: string;
  readonly logsDir: string;
  readonly xdgData: string;
  readonly xdgConfig: string;
  readonly xdgCache: string;
  readonly xdgRuntime: string;
  readonly env: Record<string, string>;

  private readonly children = new Set<ManagedProcess>();
  private cleaned = false;
  private cleanupReport: CleanupReport | null = null;

  private constructor(dir: string) {
    this.dir = dir;
    this.root = join(dir, "root");
    this.home = join(dir, "home");
    this.tmpDir = join(dir, "tmp");
    this.socketsDir = join(dir, "sockets");
    this.logsDir = join(dir, "logs");
    this.xdgData = join(dir, "xdg", "data");
    this.xdgConfig = join(dir, "xdg", "config");
    this.xdgCache = join(dir, "xdg", "cache");
    this.xdgRuntime = join(dir, "xdg", "runtime");

    for (const path of [
      this.root,
      this.home,
      this.tmpDir,
      this.socketsDir,
      this.logsDir,
      this.xdgData,
      this.xdgConfig,
      this.xdgCache,
      this.xdgRuntime,
    ]) {
      mkdirSync(path, { recursive: true, mode: 0o700 });
    }
    chmodSync(this.xdgRuntime, 0o700);

    this.env = buildIsolatedEnv(this);
  }

  static async create(label: string): Promise<IsolatedWorkspace> {
    const safeLabel = label.replace(/[^a-zA-Z0-9_.-]+/g, "-").slice(0, 32);
    const dir = await mkdtemp(join(testkitTmpBase(), `pds-testkit-${safeLabel}-`));
    chmodSync(dir, 0o700);
    return new IsolatedWorkspace(dir);
  }

  /** A short Unix socket path inside the workspace. */
  socketPath(name = "engine"): string {
    return join(this.socketsDir, `${name}.sock`);
  }

  /** A unique workspace path for logs/transcripts/scripts. */
  file(name: string): string {
    return join(this.logsDir, name);
  }

  track(proc: ManagedProcess): ManagedProcess {
    this.children.add(proc);
    return proc;
  }

  async cleanup(): Promise<CleanupReport> {
    if (this.cleanupReport) return this.cleanupReport;
    if (this.cleaned) {
      return {
        workspaceRemoved: !existsSync(this.dir),
        childrenReaped: true,
        mountsLeft: [],
        socketsRemoved: 0,
      };
    }
    this.cleaned = true;

    let childrenReaped = true;
    for (const child of this.children) {
      const reaped = await child.terminate();
      if (!reaped) childrenReaped = false;
    }

    const sockets = findSocketFiles(this.dir);
    const mounts = mountsUnder(this.dir);

    try {
      rmSync(this.dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
    } catch {
      // Leave the report to describe what remains.
    }

    const report: CleanupReport = {
      workspaceRemoved: !existsSync(this.dir),
      childrenReaped,
      mountsLeft: mounts,
      socketsRemoved: sockets.length,
    };
    this.cleanupReport = report;
    if (!report.workspaceRemoved) {
      throw new Error(`testkit: workspace ${this.dir} was not removed`);
    }
    if (report.mountsLeft.length > 0) {
      throw new Error(`testkit: mounts left under ${this.dir}: ${report.mountsLeft.join(", ")}`);
    }
    if (!report.childrenReaped) {
      throw new Error(`testkit: child process group did not exit under ${this.dir}`);
    }
    return report;
  }
}

function buildIsolatedEnv(ws: IsolatedWorkspace): Record<string, string> {
  const env: Record<string, string> = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (value === undefined) continue;
    if (FILTERED_ENV.has(key)) continue;
    if (key.startsWith("XDG_")) continue;
    if (key.startsWith("PDS_")) continue;
    env[key] = value;
  }
  env.HOME = ws.home;
  env.TMPDIR = ws.tmpDir;
  env.TMP = ws.tmpDir;
  env.TEMP = ws.tmpDir;
  env.XDG_DATA_HOME = ws.xdgData;
  env.XDG_CONFIG_HOME = ws.xdgConfig;
  env.XDG_CACHE_HOME = ws.xdgCache;
  env.XDG_RUNTIME_DIR = ws.xdgRuntime;
  env.TZ = "UTC";
  env.LANG = "C.UTF-8";
  env.LC_ALL = "C.UTF-8";
  env.PDS_TESTKIT_WORKSPACE = ws.dir;
  // A stable, non-random token so accidental leakage into observations is
  // caught rather than normalized away.
  env.PDS_TESTKIT_NONCE = randomBytes(4).toString("hex");
  return env;
}

/** Recursively find Unix sockets; used by the cleanup assertions. */
export function findSocketFiles(dir: string): string[] {
  const out: string[] = [];
  const walk = (current: string): void => {
    let entries: ReturnType<typeof readdirSync>;
    try {
      entries = readdirSync(current, { withFileTypes: true });
    } catch {
      return;
    }
    for (const entry of entries) {
      const path = join(current, entry.name);
      try {
        const st = statSync(path);
        if (st.isSocket()) out.push(path);
        else if (entry.isDirectory()) walk(path);
      } catch {
        // entries can disappear while shutting down
      }
    }
  };
  walk(dir);
  return out.sort();
}

function decodeMountField(value: string): string {
  return value.replace(/\\([0-7]{3})/g, (_, oct) => String.fromCharCode(Number.parseInt(oct, 8)));
}

/** Mountpoints at or below `path` from /proc/self/mountinfo (Linux only). */
export function mountsUnder(path: string): string[] {
  const absolute = resolve(path);
  let data: string;
  try {
    data = readFileSync("/proc/self/mountinfo", "utf8");
  } catch {
    return [];
  }
  const found: string[] = [];
  for (const line of data.split("\n")) {
    if (!line) continue;
    const fields = line.split(" ");
    if (fields.length < 5) continue;
    const mountPoint = decodeMountField(fields[4]);
    if (mountPoint === absolute || mountPoint.startsWith(`${absolute}/`)) {
      found.push(mountPoint);
    }
  }
  return found.sort();
}
