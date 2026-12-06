import { afterAll, expect, test } from "bun:test";
import { cleanupReferenceGoEngine, ensureReferenceGoEngine } from "../src/reference.ts";
import { observationFingerprint, runScenario } from "../src/scenario.ts";
import {
  fakeSidecarStartupScenario,
  protocolStartupScenario,
} from "../src/scenarios/go-reference.ts";

afterAll(async () => {
  await cleanupReferenceGoEngine();
});

test(
  "Go reference: protocol startup is deterministic",
  async () => {
    const binary = await ensureReferenceGoEngine();
    const engine = { label: "go", binary };

    const first = await runScenario(protocolStartupScenario, engine);
    const second = await runScenario(protocolStartupScenario, engine);

    expect(observationFingerprint(second)).toBe(observationFingerprint(first));
    expect(first.socket.protocolErrors).toEqual([]);
    expect(first.socket.updates.map((update) => update.update)).toEqual([
      "Snapshot",
      "LoginStarted",
      "LoginFailed",
      "Exited",
    ]);
    expect(first.socket.commands).toEqual([
      { cmd: "Hello" },
      { cmd: "StartLogin" },
      { cmd: "Shutdown" },
    ]);

    const snapshot = first.socket.updates[0];
    expect(snapshot).toMatchObject({
      update: "Snapshot",
      protocol: 1,
      instance: "<instance:1>",
      phase: "login",
      auth: {
        state: "signed_out",
        email: null,
        login_url: null,
        user_code: null,
        error: null,
      },
      inbox: { conflicts: [], errored: [] },
      lifecycle: {
        engine_started: false,
        layout_migrated: false,
        mount_error: null,
        fatal: null,
      },
    });
    expect(snapshot.status).toBeUndefined();
    expect(first.socket.updates[1]).toEqual({
      update: "LoginStarted",
      instance: "<instance:1>",
      seq: "<seq:2>",
    });
    expect(first.socket.updates[2]).toEqual({
      update: "LoginFailed",
      error: "Go engine skeleton: login not implemented yet (Phase 2 step 3)",
      instance: "<instance:1>",
      seq: "<seq:3>",
    });
    expect(first.socket.updates[3]).toEqual({
      update: "Exited",
      reason: "shutdown",
      instance: "<instance:1>",
      seq: "<seq:4>",
    });

    expect(first.sidecar).toEqual({ events: [], requestMethods: [] });
    expect(first.db).toBeNull();
    expect(first.fs).toEqual({ entries: [] });
    expect(first.cleanup).toEqual({
      workspaceRemoved: true,
      childrenReaped: true,
      mountsLeft: [],
      socketsRemoved: 0,
    });
  },
  120_000,
);

test(
  "Go reference: gated fake sidecar startup is deterministic",
  async () => {
    const binary = await ensureReferenceGoEngine();
    const engine = { label: "go", binary };

    const first = await runScenario(fakeSidecarStartupScenario, engine);
    const second = await runScenario(fakeSidecarStartupScenario, engine);

    expect(observationFingerprint(second)).toBe(observationFingerprint(first));
    expect(first.socket.protocolErrors).toEqual([]);
    expect(first.socket.updates.map((update) => update.update)).toEqual(["AuthOk", "EngineStarted"]);
    expect(first.socket.updates[0]).toMatchObject({
      update: "AuthOk",
      email: "fixture@example.invalid",
      instance: "<instance:1>",
      seq: "<seq:1>",
    });
    expect(first.socket.updates[1]).toMatchObject({
      update: "EngineStarted",
      instance: "<instance:1>",
      seq: "<seq:2>",
    });
    expect(first.socket.commands).toEqual([{ cmd: "Shutdown" }]);

    expect(first.sidecar.requestMethods).toEqual([
      "auth.status",
      "drive.getRoot",
      "drive.listChildren",
      "drive.events.start",
      "drive.events.stop",
    ]);
    expect(first.sidecar.events.map((event) => event.direction)).toEqual([
      "request",
      "response",
      "request",
      "response",
      "request",
      "response",
      "request",
      "response",
      "request",
      "response",
    ]);
    expect(first.sidecar.events[0]).toMatchObject({
      direction: "request",
      id: "<rpc-id:1>",
      method: "auth.status",
      params: {},
    });
    expect(first.sidecar.events[2]).toMatchObject({
      direction: "request",
      id: "<rpc-id:2>",
      method: "drive.getRoot",
    });
    expect(first.sidecar.events[4]).toMatchObject({
      direction: "request",
      id: "<rpc-id:3>",
      method: "drive.listChildren",
      params: { parentUid: "root" },
    });
    expect(first.sidecar.events[6]).toMatchObject({
      direction: "request",
      id: "<rpc-id:4>",
      method: "drive.events.start",
      params: { scopeId: "scope-main" },
    });
    expect(first.sidecar.events[8]).toMatchObject({
      direction: "request",
      id: "<rpc-id:5>",
      method: "drive.events.stop",
      params: { scopeId: "scope-main" },
    });

    const db = first.db;
    expect(db).not.toBeNull();
    const tables = new Map(db?.tables.map((table) => [table.name, table]) ?? []);
    expect([...tables.keys()]).toEqual(["event_cursor", "meta", "nodes", "tombstones", "transfers"]);
    expect(tables.get("nodes")?.rows).toEqual([]);
    expect(tables.get("tombstones")?.rows).toEqual([]);
    expect(tables.get("transfers")?.rows).toEqual([]);
    expect(tables.get("event_cursor")?.rows).toEqual([]);

    expect(tables.get("meta")?.rows).toEqual([
      { __rowid: 1, key: "root_uid", value: "root" },
      { __rowid: 2, key: "initial_sync_done", value: "1" },
      { __rowid: 3, key: "materialized_for_mirror", value: "1" },
    ]);
    const meta = new Map(
      (tables.get("meta")?.rows ?? []).map((row) => [String(row.key), String(row.value)]),
    );
    // PDS_SYNC_MODE is a session-only override and must not be persisted.
    expect(meta.has("sync_mode")).toBe(false);
    expect(meta.get("root_uid")).toBe("root");

    expect(first.fs).toEqual({ entries: [] });
    expect(first.cleanup).toEqual({
      workspaceRemoved: true,
      childrenReaped: true,
      mountsLeft: [],
      socketsRemoved: 0,
    });
  },
  120_000,
);
