import { connect, type Socket } from "node:net";

export type WireUpdate = Record<string, unknown> & { update?: string };
export type WireCommand = Record<string, unknown> & { cmd?: string };

type Waiter = {
  predicate: (update: WireUpdate) => boolean;
  resolve: (update: WireUpdate) => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout>;
};

export type WaitOptions = { timeoutMs?: number };

/**
 * Client for the JSON-line engine control socket. It keeps every observed
 * update (unless a capture window stops it) and exposes a sequential cursor so
 * scenario code can wait for ordered protocol transitions without polling.
 */
export class EngineSocket {
  readonly path: string;
  readonly updates: WireUpdate[] = [];
  readonly commands: WireCommand[] = [];
  readonly protocolErrors: string[] = [];

  private readonly socket: Socket;
  private buffer = "";
  private cursor = 0;
  private waiters: Waiter[] = [];
  private closed = false;
  private closeError: Error | null = null;
  private captureStopped = false;
  private captureUntil: ((update: WireUpdate) => boolean) | null = null;

  private constructor(path: string, socket: Socket) {
    this.path = path;
    this.socket = socket;
    socket.setEncoding("utf8");
    socket.on("data", (chunk: string) => this.onData(chunk));
    socket.on("error", (error) => this.onClosed(error));
    socket.on("close", () => this.onClosed(new Error("control socket closed")));
  }

  static async connect(path: string, timeoutMs = 10_000): Promise<EngineSocket> {
    await waitForSocket(path, timeoutMs);
    return new Promise<EngineSocket>((resolve, reject) => {
      const socket = connect(path);
      const timer = setTimeout(() => {
        socket.destroy();
        reject(new Error(`testkit: timed out connecting to ${path}`));
      }, timeoutMs);
      socket.once("connect", () => {
        clearTimeout(timer);
        resolve(new EngineSocket(path, socket));
      });
      socket.once("error", (error) => {
        clearTimeout(timer);
        reject(error);
      });
    });
  }

  /** Send one command and record it for the observation. */
  send(command: WireCommand): void {
    this.commands.push(command);
    this.socket.write(`${JSON.stringify(command)}\n`);
  }

  /**
   * Clear captured updates/commands and reset the cursor. Use after an
   * explicit handshake when only the later protocol window is the scenario.
   */
  resetCapture(): void {
    this.updates.length = 0;
    this.commands.length = 0;
    this.cursor = 0;
    this.captureStopped = false;
    this.captureUntil = null;
  }

  /**
   * Stop capturing after `update` (inclusive). Lines that arrive in the same
   * chunk are discarded synchronously, so pump races after a chosen boundary
   * cannot make the observation non-deterministic.
   */
  captureUntilUpdate(name: string): void {
    this.captureUntil = (update) => update.update === name;
  }

  async waitForUpdate(name: string, opts: WaitOptions = {}): Promise<WireUpdate> {
    return this.waitFor((update) => update.update === name, opts);
  }

  async waitForSnapshot(
    predicate: (snapshot: WireUpdate) => boolean,
    opts: WaitOptions = {},
  ): Promise<WireUpdate> {
    return this.waitFor(
      (update) => update.update === "Snapshot" && predicate(update),
      opts,
    );
  }

  async waitFor(
    predicate: (update: WireUpdate) => boolean,
    opts: WaitOptions = {},
  ): Promise<WireUpdate> {
    const timeoutMs = opts.timeoutMs ?? 10_000;
    const existing = this.find(predicate);
    if (existing) return existing;

    return new Promise<WireUpdate>((resolve, reject) => {
      const waiter: Waiter = {
        predicate,
        resolve,
        reject,
        timer: setTimeout(() => {
          this.waiters = this.waiters.filter((item) => item !== waiter);
          reject(
            new Error(
              `testkit: timed out waiting for socket update on ${this.path}\n` +
                `captured: ${this.updates.map((u) => String(u.update)).join(", ") || "<none>"}`,
            ),
          );
        }, timeoutMs),
      };
      if (this.closed) {
        clearTimeout(waiter.timer);
        reject(this.closeError ?? new Error("control socket closed"));
        return;
      }
      this.waiters.push(waiter);
    });
  }

  close(): void {
    this.onClosed(new Error("control socket closed by testkit"));
    try {
      this.socket.destroy();
    } catch {
      // already closed
    }
  }

  private find(predicate: (update: WireUpdate) => boolean): WireUpdate | null {
    while (this.cursor < this.updates.length) {
      const update = this.updates[this.cursor];
      this.cursor += 1;
      if (predicate(update)) return update;
    }
    return null;
  }

  private onData(chunk: string): void {
    this.buffer += chunk;
    for (;;) {
      const newline = this.buffer.indexOf("\n");
      if (newline < 0) break;
      const line = this.buffer.slice(0, newline);
      this.buffer = this.buffer.slice(newline + 1);
      if (line.trim() === "") continue;
      if (this.captureStopped) continue;

      let value: unknown;
      try {
        value = JSON.parse(line);
      } catch (error) {
        this.protocolErrors.push(`invalid JSON line: ${line.slice(0, 200)}`);
        continue;
      }
      if (typeof value !== "object" || value === null || Array.isArray(value)) {
        this.protocolErrors.push(`non-object line: ${line.slice(0, 200)}`);
        continue;
      }
      const update = value as WireUpdate;
      this.updates.push(update);
      this.notifyWaiters();

      if (this.captureUntil && this.captureUntil(update)) {
        this.captureStopped = true;
      }
    }
  }

  private notifyWaiters(): void {
    if (this.waiters.length === 0) return;
    const remaining: Waiter[] = [];
    for (const waiter of this.waiters) {
      const match = this.find(waiter.predicate);
      if (match) {
        clearTimeout(waiter.timer);
        waiter.resolve(match);
      } else {
        remaining.push(waiter);
      }
    }
    this.waiters = remaining;
  }

  private onClosed(error: Error): void {
    if (this.closed) return;
    this.closed = true;
    this.closeError = error;
    for (const waiter of this.waiters) {
      clearTimeout(waiter.timer);
      waiter.reject(error);
    }
    this.waiters = [];
  }
}

/** Wait until a Unix socket accepts a connection. */
export async function waitForSocket(path: string, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastError: Error | null = null;
  while (Date.now() < deadline) {
    const ok = await new Promise<boolean>((resolve) => {
      const socket = connect(path);
      const done = (result: boolean): void => {
        socket.removeAllListeners();
        socket.destroy();
        resolve(result);
      };
      socket.once("connect", () => done(true));
      socket.once("error", (error) => {
        lastError = error;
        done(false);
      });
    });
    if (ok) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(
    `testkit: socket ${path} did not appear within ${timeoutMs}ms` +
      (lastError ? `: ${lastError.message}` : ""),
  );
}
