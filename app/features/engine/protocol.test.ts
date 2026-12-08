import { expect, test } from "nsh/test";
import {
  decodeEngineEvent,
  decodeSnapshot,
  decodeStartResult,
  decodeSupervisorSnapshot,
  decodeUpdate,
} from "./protocol";
import {
  retryEvent,
  sampleSnapshot,
  snapshotEvent,
  startingEvent,
  stoppedEvent,
  updateEvent,
} from "./test-events";

test("decodes each native event kind", () => {
  expect(decodeEngineEvent(startingEvent()).ok).toBe(true);
  expect(
    decodeEngineEvent(updateEvent(2, "Status", { state: "running" })).ok,
  ).toBe(true);
  expect(decodeEngineEvent(snapshotEvent(3, sampleSnapshot())).ok).toBe(true);
  expect(decodeEngineEvent(stoppedEvent(4)).ok).toBe(true);
  expect(decodeEngineEvent(retryEvent(5)).ok).toBe(true);
  expect(
    decodeEngineEvent({
      generation: 1,
      seq: 6,
      kind: "retryExhausted",
      error: "done",
    }).ok,
  ).toBe(true);
});

test("keeps omitted update fields absent", () => {
  const decoded = decodeUpdate({
    update: "Status",
    state: "running",
    instance: "inst-1",
    seq: "42",
  });
  expect(decoded.ok).toBe(true);
  if (!decoded.ok) return;
  expect(decoded.value.dirtyNodes).toBeUndefined();
  expect(decoded.value.cacheCap).toBeUndefined();
  expect(decoded.value.instance).toBe("inst-1");
  expect(decoded.value.seq).toBe("42");
});

test("decodes pending inbox paths and defaults older snapshots to empty", () => {
  const update = decodeUpdate({
    update: "Inbox",
    conflicts: [],
    errored: [],
    pending: ["Documents/report.txt"],
  });
  expect(update.ok).toBe(true);
  if (update.ok) expect(update.value.pending).toEqual(["Documents/report.txt"]);

  const snapshot = sampleSnapshot();
  const legacySnapshot = {
    ...snapshot,
    inbox: { conflicts: [], errored: [] },
  };
  const decoded = decodeSnapshot(legacySnapshot);
  expect(decoded.ok).toBe(true);
  if (decoded.ok) expect(decoded.value.inbox.pending).toEqual([]);
});

test("rejects unknown event kinds and malformed sequence strings", () => {
  expect(
    decodeEngineEvent({ generation: 1, seq: 1, kind: "teleported" }).ok,
  ).toBe(false);
  expect(
    decodeEngineEvent({
      generation: 1,
      seq: 1,
      kind: "update",
      update: { update: "Status", seq: "12x" },
    }).ok,
  ).toBe(false);
  expect(
    decodeEngineEvent({
      generation: "1",
      seq: 1,
      kind: "starting",
    }).ok,
  ).toBe(false);
});

test("decodes a snapshot whose status is still null", () => {
  const snapshot = sampleSnapshot({ status: null, phase: "starting" });
  const decoded = decodeSnapshot(snapshot);
  expect(decoded.ok).toBe(true);
  if (!decoded.ok) return;
  expect(decoded.value.status).toBeNull();
  expect(decoded.value.phase).toBe("starting");
});

test("rejects a snapshot with a non-decimal byte count", () => {
  const snapshot = sampleSnapshot();
  const invalid = {
    ...snapshot,
    status: {
      ...snapshot.status,
      cacheUsed: "1073741824.5",
    },
  };
  const decoded = decodeSnapshot(invalid);
  expect(decoded.ok).toBe(false);
  if (decoded.ok) return;
  expect(decoded.message).toMatch("cacheUsed");
});

test("checks start results and supervisor snapshots", () => {
  const start = decodeStartResult({
    generation: 1,
    binary: "/tmp/engine",
    root: "/tmp/root",
    socket: "/tmp/sock",
    pid: 7,
  });
  expect(start.ok).toBe(true);

  const supervisor = decodeSupervisorSnapshot({
    generation: 1,
    phase: "running",
    binary: "/tmp/engine",
    root: "/tmp/root",
    socket: "/tmp/sock",
    pid: 7,
    retryAttempt: 0,
    retryMax: 5,
    stderrTail: "",
    lastError: null,
  });
  expect(supervisor.ok).toBe(true);
  expect(decodeStartResult({ generation: 1 }).ok).toBe(false);
});
