import { spawn, type ChildProcess } from "node:child_process";

export type ExitInfo = {
  code: number | null;
  signal: NodeJS.Signals | null;
};

export type SpawnOptions = {
  cwd?: string;
  env?: Record<string, string>;
  name?: string;
};

/**
 * A child process owned as a process group. `terminate` signals the whole
 * group so a Go engine's Node sidecar cannot be orphaned.
 */
export class ManagedProcess {
  readonly child: ChildProcess;
  readonly pid: number;
  readonly name: string;
  readonly stdout: string[] = [];
  readonly stderr: string[] = [];
  readonly exit: Promise<ExitInfo>;

  private readonly groupPid: number;
  private exitInfo: ExitInfo | null = null;
  private stdoutBuffer = "";
  private stderrBuffer = "";
  private terminating = false;

  constructor(file: string, args: string[] = [], opts: SpawnOptions = {}) {
    this.name = opts.name ?? file;
    this.child = spawn(file, args, {
      cwd: opts.cwd,
      env: opts.env ?? process.env,
      detached: true,
      stdio: ["ignore", "pipe", "pipe"],
    });
    if (this.child.pid === undefined) {
      throw new Error(`testkit: failed to spawn ${file}`);
    }
    this.pid = this.child.pid;
    this.groupPid = this.pid;

    this.child.stdout?.setEncoding("utf8");
    this.child.stderr?.setEncoding("utf8");
    this.child.stdout?.on("data", (chunk: string) => {
      this.stdoutBuffer = appendLines(this.stdout, this.stdoutBuffer, chunk);
    });
    this.child.stderr?.on("data", (chunk: string) => {
      this.stderrBuffer = appendLines(this.stderr, this.stderrBuffer, chunk);
    });

    this.exit = new Promise<ExitInfo>((resolve) => {
      const finish = (code: number | null, signal: NodeJS.Signals | null): void => {
        if (this.exitInfo) return;
        this.flushBuffers();
        const info = { code, signal };
        this.exitInfo = info;
        resolve(info);
      };
      this.child.once("exit", finish);
      this.child.once("error", () => finish(null, null));
    });
  }

  get alive(): boolean {
    return this.exitInfo === null;
  }

  get groupAlive(): boolean {
    try {
      process.kill(-this.groupPid, 0);
      return true;
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      return code === "EPERM";
    }
  }

  async waitForExit(timeoutMs = 10_000): Promise<ExitInfo> {
    if (this.exitInfo) return this.exitInfo;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<"timeout">((resolve) => {
      timer = setTimeout(() => resolve("timeout"), timeoutMs);
    });
    const result = await Promise.race([this.exit, timeout]);
    if (timer) clearTimeout(timer);
    if (result === "timeout") {
      throw new Error(
        `testkit: ${this.name} (pid ${this.pid}) did not exit within ${timeoutMs}ms\n${this.stderrTail()}`,
      );
    }
    return result;
  }

  /**
   * Stop the process group: SIGTERM, bounded wait, SIGKILL, then verify the
   * group is gone. Returns true when no member of the group remains.
   */
  async terminate(graceMs = 3_000): Promise<boolean> {
    if (this.terminating) {
      await this.waitForExit(graceMs + 2_000).catch(() => null);
      return !this.groupAlive;
    }
    this.terminating = true;

    if (this.alive) {
      this.signalGroup("SIGTERM");
      const exited = await this.waitForExit(graceMs)
        .then(() => true)
        .catch(() => false);
      if (!exited) {
        this.signalGroup("SIGKILL");
        await this.waitForExit(2_000).catch(() => null);
      }
    }

    // The leader can be gone while a sidecar still shares the group.
    if (this.groupAlive) {
      this.signalGroup("SIGTERM");
      if (!(await waitUntil(() => !this.groupAlive, 1_000))) {
        this.signalGroup("SIGKILL");
        await waitUntil(() => !this.groupAlive, 1_000);
      }
    }
    return !this.groupAlive;
  }

  /** Signal the whole process group (tests use SIGKILL to simulate a crash). */
  killGroup(signal: NodeJS.Signals = "SIGKILL"): void {
    this.signalGroup(signal);
  }

  stderrTail(lines = 40): string {
    return this.stderr.slice(-lines).join("\n");
  }

  stdoutTail(lines = 40): string {
    return this.stdout.slice(-lines).join("\n");
  }

  private signalGroup(signal: NodeJS.Signals): void {
    try {
      process.kill(-this.groupPid, signal);
    } catch {
      // ESRCH: already gone.
    }
  }

  private flushBuffers(): void {
    if (this.stdoutBuffer) this.stdout.push(this.stdoutBuffer);
    if (this.stderrBuffer) this.stderr.push(this.stderrBuffer);
    this.stdoutBuffer = "";
    this.stderrBuffer = "";
  }
}

function appendLines(sink: string[], buffer: string, chunk: string): string {
  const combined = buffer + chunk;
  const parts = combined.split("\n");
  const rest = parts.pop() ?? "";
  for (const line of parts) {
    if (line.length > 0) sink.push(line);
  }
  return rest;
}

async function waitUntil(predicate: () => boolean, timeoutMs: number): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return true;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  return predicate();
}

export type CommandResult = {
  code: number | null;
  stdout: string;
  stderr: string;
};

/** Run a short-lived command (builds, tooling) and collect its output. */
export async function runCommand(
  file: string,
  args: string[],
  opts: SpawnOptions & { timeoutMs?: number } = {},
): Promise<CommandResult> {
  return new Promise<CommandResult>((resolve, reject) => {
    const child = spawn(file, args, {
      cwd: opts.cwd,
      env: opts.env ?? process.env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    let timer: ReturnType<typeof setTimeout> | undefined;
    if (opts.timeoutMs) {
      timer = setTimeout(() => {
        child.kill("SIGKILL");
        reject(new Error(`${file} ${args.join(" ")} timed out`));
      }, opts.timeoutMs);
    }
    child.stdout?.setEncoding("utf8");
    child.stderr?.setEncoding("utf8");
    child.stdout?.on("data", (chunk: string) => {
      stdout += chunk;
    });
    child.stderr?.on("data", (chunk: string) => {
      stderr += chunk;
    });
    child.once("error", (error) => {
      if (timer) clearTimeout(timer);
      reject(error);
    });
    child.once("close", (code) => {
      if (timer) clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
  });
}
