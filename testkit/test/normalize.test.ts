import { expect, test } from "bun:test";
import { ObservationNormalizer, stableStringify } from "../src/normalize.ts";

test("normalizes instance and seq without hiding gaps or order", () => {
  const normalizer = new ObservationNormalizer();
  const first = normalizer.normalizeUpdate({
    update: "Status",
    instance: "9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f",
    seq: "10",
    state: "running",
  });
  const second = normalizer.normalizeUpdate({
    update: "Status",
    instance: "9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f",
    seq: "12",
    state: "running",
  });
  const otherInstance = normalizer.normalizeUpdate({
    update: "Status",
    instance: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    seq: "1",
    state: "running",
  });

  expect(first.instance).toBe("<instance:1>");
  expect(first.seq).toBe("<seq:1>");
  expect(second.instance).toBe("<instance:1>");
  expect(second.seq).toBe("<seq:3>");
  expect(otherInstance.instance).toBe("<instance:2>");
  expect(otherInstance.seq).toBe("<seq:1>");
});

test("masks wall-clock times but keeps file mtimes and hashes", () => {
  const normalizer = new ObservationNormalizer();
  const normalized = normalizer.normalizeUpdate({
    update: "Activity",
    at_unix: 1_765_000_000,
    timestamp: "2026-12-05T17:32:33Z",
    mtime: 1_700_000_000,
    sha1: "0123456789abcdef0123456789abcdef01234567",
    synced_sha1: "89abcdef0123456789abcdef0123456789abcdef",
  });

  expect(normalized.at_unix).toBe("<timestamp>");
  expect(normalized.timestamp).toBe("<timestamp>");
  expect(normalized.mtime).toBe(1_700_000_000);
  expect(normalized.sha1).toBe("0123456789abcdef0123456789abcdef01234567");
  expect(normalized.synced_sha1).toBe("89abcdef0123456789abcdef0123456789abcdef");
});

test("masks random IDs and temp/conflict names without losing identity", () => {
  const normalizer = new ObservationNormalizer();
  const first = normalizer.normalizeValue({
    transferId: "transfer-7",
    eventId: "event-4",
    path: "report (conflict 2026-12-05 1732).txt",
    temp: "upload.abc123xyz.pds-part",
    other: "upload.qqq999zzz.pds-part",
  }) as Record<string, unknown>;

  expect(first.transferId).toBe("<transfer:1>");
  expect(first.eventId).toBe("<event:1>");
  expect(first.path).toBe("report (conflict <conflict-timestamp>).txt");
  expect(first.temp).toBe("upload.<tmp>.pds-part");
  expect(first.other).toBe("upload.<tmp>.pds-part");

  const repeated = normalizer.normalizeValue({ transferId: "transfer-7" }) as Record<string, unknown>;
  expect(repeated.transferId).toBe("<transfer:1>");
});

test("normalizes paths with workspace tokens and keeps unknown text", () => {
  const normalizer = new ObservationNormalizer({
    workspaceDir: "/tmp/opencode/pds-testkit-example",
    root: "/tmp/opencode/pds-testkit-example/root",
    stateDir: "/tmp/opencode/pds-testkit-example/xdg/data/proton-drive-sync",
    home: "/tmp/opencode/pds-testkit-example/home",
  });

  expect(normalizer.normalizePath("Documents/hello.txt")).toBe("Documents/hello.txt");
  expect(
    normalizer.normalizeValue("/tmp/opencode/pds-testkit-example/root/a.txt", ["path"]),
  ).toBe("<sync-root>/a.txt");
  expect(
    normalizer.normalizeValue("/tmp/opencode/pds-testkit-example/xdg/data/proton-drive-sync/roots/x/state.db", [
      "path",
    ]),
  ).toBe("<state-dir>/roots/x/state.db");
  expect(normalizer.normalizeValue("ordinary text", ["detail"])).toBe("ordinary text");
});

test("stableStringify sorts object keys but preserves array order", () => {
  const left = { b: 1, a: [2, 1], c: { z: 1, y: 2 } };
  const right = { a: [2, 1], c: { y: 2, z: 1 }, b: 1 };
  expect(stableStringify(left)).toBe(stableStringify(right));
  expect(stableStringify({ a: [1, 2] })).not.toBe(stableStringify({ a: [2, 1] }));
});
