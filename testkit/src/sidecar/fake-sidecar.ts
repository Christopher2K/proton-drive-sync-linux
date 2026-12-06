/**
 * Scripted fake Proton Drive sidecar for engine regression tests.
 *
 * Speaks the real NDJSON JSON-RPC 2.0 protocol on stdin/stdout (see
 * docs/protocol.md) and records every request, response, and notification to
 * a JSONL transcript. It never contacts Proton and owns no account/session.
 *
 *   PDS_FAKE_SIDECAR_SCRIPT=/path/to/script.json
 *   PDS_FAKE_SIDECAR_LOG=/path/to/calls.jsonl
 *
 * stdout is protocol-only; diagnostics go to stderr.
 */
import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import {
  type FakeNode,
  type FakeNotification,
  type FakeRule,
  type FakeSidecarScript,
  resolveScript,
} from "./script.ts";

const script: FakeSidecarScript = loadScript();
const transcriptPath = process.env.PDS_FAKE_SIDECAR_LOG ?? "";
const ruleCounters = new Map<string, number>();
const nodeIndex = new Map<string, FakeNode>();
for (const node of [script.root, ...Object.values(script.children ?? {}).flat(), ...(script.nodes ?? [])]) {
  if (node) nodeIndex.set(node.uid, node);
}

let buffer = "";
let closed = false;
let chain: Promise<void> = Promise.resolve();

process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk: string) => {
  buffer += chunk;
  for (;;) {
    const newline = buffer.indexOf("\n");
    if (newline < 0) break;
    const line = buffer.slice(0, newline);
    buffer = buffer.slice(newline + 1);
    if (line.trim() === "") continue;
    chain = chain.then(() => handleLine(line));
  }
});
process.stdin.on("end", () => {
  closed = true;
  void chain.finally(() => process.exit(0));
});
process.stdout.on("error", () => process.exit(0));
process.on("SIGTERM", () => process.exit(0));
process.on("SIGINT", () => process.exit(0));

function loadScript(): FakeSidecarScript {
  const path = process.env.PDS_FAKE_SIDECAR_SCRIPT;
  if (!path) return resolveScript(undefined);
  try {
    return resolveScript(JSON.parse(readFileSync(path, "utf8")) as FakeSidecarScript);
  } catch (error) {
    process.stderr.write(`fake-sidecar: cannot load script ${path}: ${String(error)}\n`);
    process.exit(2);
  }
}

type Request = {
  jsonrpc?: unknown;
  id?: unknown;
  method?: unknown;
  params?: Record<string, unknown>;
};

async function handleLine(line: string): Promise<void> {
  let request: Request;
  try {
    request = JSON.parse(line) as Request;
  } catch {
    writeLine({ jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } });
    return;
  }
  if (request.jsonrpc !== "2.0" || typeof request.method !== "string") {
    writeLine({
      jsonrpc: "2.0",
      id: request.id ?? null,
      error: { code: -32600, message: "Invalid JSON-RPC request" },
    });
    return;
  }
  if (request.id === undefined || request.id === null) {
    // Client notifications are not part of the protocol; ignore like the
    // real sidecar.
    return;
  }

  const id = request.id;
  const method = request.method;
  const params = request.params ?? {};
  record({ direction: "request", id, method, params });

  const rule = nextRule(method, params);
  if (rule.gateFile) {
    const released = await waitForGate(rule.gateFile);
    if (!released) return;
  }

  if (method === "drive.download") {
    const nodeUid = typeof params.nodeUid === "string" ? params.nodeUid : "";
    const content =
      rule.downloadContents?.[nodeUid] ??
      (typeof rule.downloadContent === "string" ? rule.downloadContent : undefined);
    const target = typeof params.path === "string" ? params.path : "";
    if (content !== undefined && target !== "") {
      mkdirSync(dirname(target), { recursive: true });
      writeFileSync(target, content);
    }
  }

  for (const notification of rule.before ?? []) notify(notification);
  if (rule.error) {
    record({ direction: "response", id, error: rule.error });
    writeLine({ jsonrpc: "2.0", id, error: rule.error });
  } else {
    const result = rule.result === undefined ? {} : rule.result;
    record({ direction: "response", id, result });
    writeLine({ jsonrpc: "2.0", id, result });
  }
  for (const notification of rule.after ?? []) notify(notification);
}

function nextRule(method: string, params: Record<string, unknown>): FakeRule {
  const rules = script.methods?.[method];
  if (rules && rules.length > 0) {
    const count = ruleCounters.get(method) ?? 0;
    ruleCounters.set(method, count + 1);
    return rules[Math.min(count, rules.length - 1)];
  }
  return defaultRule(method, params);
}

function defaultRule(method: string, params: Record<string, unknown>): FakeRule {
  switch (method) {
    case "auth.status": {
      const loggedIn = script.auth?.loggedIn !== false;
      return {
        gateFile: script.auth?.gateFile,
        result: {
          loggedIn,
          ...(loggedIn && script.auth?.email ? { email: script.auth.email } : {}),
        },
      };
    }
    case "auth.loginFork":
      return {
        gateFile: script.auth?.gateFile,
        before: [
          {
            method: "auth.signInUrl",
            params: {
              url: "https://account.proton.me/desktop/login?fake=1",
              userCode: "FAKE-CODE",
            },
          },
        ],
        result: { email: script.auth?.loginEmail ?? script.auth?.email ?? "fixture@example.invalid" },
      };
    case "auth.logout":
      return { result: {} };
    case "drive.getRoot":
      return script.root
        ? { result: script.root }
        : { error: { code: 1099, message: "fake sidecar: no root fixture" } };
    case "drive.listChildren": {
      const parentUid = typeof params.parentUid === "string" ? params.parentUid : "";
      return { result: { nodes: script.children?.[parentUid] ?? [] } };
    }
    case "drive.getNode": {
      const uid = typeof params.uid === "string" ? params.uid : "";
      const node = nodeIndex.get(uid);
      return node
        ? { result: node }
        : { error: { code: -32602, message: `fake sidecar: no node ${uid}` } };
    }
    case "drive.rename": {
      const uid = typeof params.nodeUid === "string" ? params.nodeUid : "";
      const node = nodeIndex.get(uid);
      if (!node) {
        return { error: { code: -32602, message: `fake sidecar: no node ${uid}` } };
      }
      const name = typeof params.newName === "string" ? params.newName : node.name;
      return { result: { node: { ...node, name } } };
    }
    case "drive.events.start":
      return { result: {}, after: script.eventsStart?.notifications ?? [] };
    case "drive.events.stop":
      return { result: {} };
    case "drive.getAvailableName":
      return { result: { name: typeof params.name === "string" ? params.name : "unnamed" } };
    case "drive.trash":
    case "drive.restore": {
      const uids = Array.isArray(params.uids) ? params.uids : [];
      return {
        result: {
          results: uids.map((uid) => ({ uid, ok: true })),
        },
      };
    }
    case "transfer.pause":
    case "transfer.resume":
    case "transfer.cancel":
      return { result: {} };
    default:
      return { error: { code: -32601, message: `Unknown method ${method}` } };
  }
}

function notify(notification: FakeNotification): void {
  const params = notification.params ?? {};
  record({ direction: "notification", method: notification.method, params });
  writeLine({ jsonrpc: "2.0", method: notification.method, params });
}

function record(event: Record<string, unknown>): void {
  if (!transcriptPath) return;
  try {
    appendFileSync(transcriptPath, `${JSON.stringify(event)}\n`);
  } catch (error) {
    process.stderr.write(`fake-sidecar: transcript write failed: ${String(error)}\n`);
    process.exit(2);
  }
}

function writeLine(message: unknown): void {
  process.stdout.write(`${JSON.stringify(message)}\n`);
}

async function waitForGate(path: string): Promise<boolean> {
  while (!closed) {
    if (existsSync(path)) return true;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  return false;
}
