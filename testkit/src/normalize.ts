import { createHash } from "node:crypto";

export type NormalizerPaths = {
  workspaceDir?: string;
  root?: string;
  stateDir?: string;
  socketPath?: string;
  home?: string;
  tmpDir?: string;
};

export type NormalizerOptions = NormalizerPaths & {
  /** Extra wall-clock field names to mask. mtime is deliberately not one. */
  timeKeys?: string[];
};

const DEFAULT_TIME_KEYS = new Set([
  "at_unix",
  "at",
  "timestamp",
  "time",
  "created_at",
  "createdAt",
  "updated_at",
  "updatedAt",
  "deleted_at",
  "deletedAt",
  "last_seen",
  "last_seen_at",
  "lastSeen",
  "lastSeenAt",
  "started_at",
  "startedAt",
  "ended_at",
  "endedAt",
]);

const HASH_KEYS = new Set(["sha1", "sha256", "synced_sha1", "syncedSha1", "hash", "contentHash"]);

const CONFLICT_STAMP = /(conflict\s+)\d{4}-\d{2}-\d{2}\s+\d{4}/gi;
const ISO_TIMESTAMP = /\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?\b/g;
const UUID = /\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi;
const LONG_HEX = /\b[0-9a-f]{16,}\b/gi;
const TRANSFER_ID = /\btransfer-\d+\b/g;
const EVENT_ID = /\bevent-\d+\b/g;
const PART_TEMP = /^(.+?)\.[A-Za-z0-9_-]{6,}\.pds-part$/;
const GENERIC_TEMP = /(^|[./_-])(?:tmp|temp)[.-][A-Za-z0-9]{6,}/gi;

/**
 * Normalizes inherently non-deterministic observation values while retaining
 * order, identity relationships, sequence gaps, and error/response ordering.
 */
export class ObservationNormalizer {
  private readonly pathTokens: { from: string; to: string }[];
  private readonly timeKeys: Set<string>;
  private readonly instanceTokens = new Map<string, string>();
  private readonly seqFirst = new Map<string, number>();
  private readonly seqTokens = new Map<string, string>();
  private readonly randomTokens = new Map<string, string>();
  private readonly randomCounters = new Map<string, number>();
  private readonly rpcIdTokens = new Map<string, string>();

  constructor(options: NormalizerOptions = {}) {
    const paths: { from: string; to: string }[] = [];
    if (options.root) paths.push({ from: options.root, to: "<sync-root>" });
    if (options.stateDir) paths.push({ from: options.stateDir, to: "<state-dir>" });
    if (options.socketPath) paths.push({ from: options.socketPath, to: "<socket>" });
    if (options.home) paths.push({ from: options.home, to: "<home>" });
    if (options.tmpDir) paths.push({ from: options.tmpDir, to: "<tmp>" });
    if (options.workspaceDir) {
      paths.push({ from: options.workspaceDir, to: "<workspace>" });
    }
    this.pathTokens = paths.sort((a, b) => b.from.length - a.from.length);
    this.timeKeys = new Set([...DEFAULT_TIME_KEYS, ...(options.timeKeys ?? [])]);
  }

  /** Normalize one engine socket update. */
  normalizeUpdate(update: Record<string, unknown>): Record<string, unknown> {
    const instanceRaw = typeof update.instance === "string" ? update.instance : null;
    const instanceToken = instanceRaw ? this.instanceToken(instanceRaw) : null;

    const out: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(update)) {
      if (key === "instance" && typeof value === "string") {
        out[key] = instanceToken;
        continue;
      }
      if (key === "seq" && instanceToken) {
        out[key] = this.seqToken(instanceToken, value);
        continue;
      }
      out[key] = this.normalizeValue(value, [key]);
    }
    return out;
  }

  /** Normalize a sidecar protocol event while preserving its direction/order. */
  normalizeSidecarEvent(event: Record<string, unknown>): Record<string, unknown> {
    const out: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(event)) {
      if (key === "id") {
        out[key] = value === null || value === undefined ? null : this.rpcIdToken(value);
      } else if (key === "params" || key === "result" || key === "data") {
        out[key] = this.normalizeValue(value, [key]);
      } else if (key === "error" && value && typeof value === "object") {
        const error = value as Record<string, unknown>;
        out[key] = {
          ...error,
          ...(error.data === undefined ? {} : { data: this.normalizeValue(error.data, ["error", "data"]) }),
        };
      } else {
        out[key] = this.normalizeValue(value, [key]);
      }
    }
    return out;
  }

  /** Normalize one SQLite cell, using the column name for time/hash policy. */
  normalizeDbValue(column: string, value: unknown): unknown {
    return this.normalizeValue(value, [column]);
  }

  normalizeValue(value: unknown, keyPath: string[] = []): unknown {
    if (value === null || value === undefined) return value;
    if (typeof value === "bigint") return value.toString();
    if (typeof value === "number") {
      if (isTimeKey(this.timeKeys, keyPath)) return "<timestamp>";
      return value;
    }
    if (typeof value === "boolean") return value;
    if (typeof value === "string") {
      return this.normalizeString(value, keyPath);
    }
    if (Array.isArray(value)) {
      return value.map((item, index) => this.normalizeValue(item, [...keyPath, String(index)]));
    }
    if (value instanceof Uint8Array) {
      return `<blob:sha256:${createHash("sha256").update(value).digest("hex")}>`;
    }
    if (typeof value === "object") {
      const out: Record<string, unknown> = {};
      for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
        out[key] = this.normalizeValue(item, [...keyPath, key]);
      }
      return out;
    }
    return value;
  }

  /** Normalize a relative path for filesystem observations. */
  normalizePath(path: string): string {
    const parts = path.split("/");
    const normalized = parts.map((part) => this.normalizeString(part, ["path"]));
    return normalized.join("/");
  }

  private normalizeString(value: string, keyPath: string[]): string {
    let out = value;
    for (const token of this.pathTokens) {
      if (out === token.from) return token.to;
      if (out.startsWith(`${token.from}/`)) {
        out = token.to + out.slice(token.from.length);
        break;
      }
      if (out.includes(token.from)) {
        out = out.split(token.from).join(token.to);
      }
    }

    out = out.replace(CONFLICT_STAMP, "$1<conflict-timestamp>");
    out = out.replace(ISO_TIMESTAMP, "<timestamp>");

    const lastKey = keyPath[keyPath.length - 1] ?? "";
    if (HASH_KEYS.has(lastKey)) return out;

    if (TRANSFER_ID.test(out)) {
      TRANSFER_ID.lastIndex = 0;
      out = out.replace(TRANSFER_ID, (match) => this.randomToken("transfer", match));
    }
    TRANSFER_ID.lastIndex = 0;
    if (EVENT_ID.test(out)) {
      EVENT_ID.lastIndex = 0;
      out = out.replace(EVENT_ID, (match) => this.randomToken("event", match));
    }
    EVENT_ID.lastIndex = 0;

    if (UUID.test(out)) {
      UUID.lastIndex = 0;
      out = out.replace(UUID, (match) => this.randomToken("uuid", match));
    }
    UUID.lastIndex = 0;

    // Long hex IDs only. SHA-1 fields are excluded above; content hashes in
    // filesystem observations are separate fields and never pass through here.
    if (LONG_HEX.test(out)) {
      LONG_HEX.lastIndex = 0;
      out = out.replace(LONG_HEX, (match) => this.randomToken("hex-id", match));
    }
    LONG_HEX.lastIndex = 0;

    const partMatch = PART_TEMP.exec(out);
    if (partMatch) {
      out = `${partMatch[1]}.<tmp>.pds-part`;
    }
    out = out.replace(GENERIC_TEMP, (match, prefix: string) => {
      return `${prefix}${this.randomToken("tmp", match)}`;
    });

    return out;
  }

  private instanceToken(raw: string): string {
    const existing = this.instanceTokens.get(raw);
    if (existing) return existing;
    const token = `<instance:${this.instanceTokens.size + 1}>`;
    this.instanceTokens.set(raw, token);
    return token;
  }

  private seqToken(instanceToken: string, raw: unknown): string {
    const text = typeof raw === "string" ? raw : String(raw);
    const numeric = Number(text);
    const key = `${instanceToken}\u0000${text}`;
    const existing = this.seqTokens.get(key);
    if (existing) return existing;

    let token: string;
    if (Number.isSafeInteger(numeric) && numeric >= 0) {
      const first = this.seqFirst.get(instanceToken);
      if (first === undefined) {
        this.seqFirst.set(instanceToken, numeric);
        token = "<seq:1>";
      } else {
        token = `<seq:${numeric - first + 1}>`;
      }
    } else {
      token = "<seq:?>";
    }
    this.seqTokens.set(key, token);
    return token;
  }

  private randomToken(kind: string, raw: string): string {
    const key = `${kind}\u0000${raw}`;
    const existing = this.randomTokens.get(key);
    if (existing) return existing;
    const next = (this.randomCounters.get(kind) ?? 0) + 1;
    this.randomCounters.set(kind, next);
    const token = `<${kind}:${next}>`;
    this.randomTokens.set(key, token);
    return token;
  }

  private rpcIdToken(raw: unknown): string {
    const key = `${typeof raw}:${String(raw)}`;
    const existing = this.rpcIdTokens.get(key);
    if (existing) return existing;
    const token = `<rpc-id:${this.rpcIdTokens.size + 1}>`;
    this.rpcIdTokens.set(key, token);
    return token;
  }
}

function isTimeKey(timeKeys: Set<string>, keyPath: string[]): boolean {
  for (let i = keyPath.length - 1; i >= 0; i -= 1) {
    if (timeKeys.has(keyPath[i])) return true;
  }
  return false;
}

/** Stable JSON with sorted object keys; array order is preserved. */
export function stableStringify(value: unknown): string {
  return JSON.stringify(sortKeys(value));
}

function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value as Record<string, unknown>).sort()) {
      out[key] = sortKeys((value as Record<string, unknown>)[key]);
    }
    return out;
  }
  return value;
}
