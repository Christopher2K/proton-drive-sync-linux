import type {
  NativeEngineEvent,
  UpdatePayload,
} from "@app/features/engine/protocol";
import {
  retryEvent,
  retryExhaustedEvent,
  sampleSnapshot,
  snapshotEvent,
  startingEvent,
  stoppedEvent,
  updateEvent,
} from "@app/features/engine/test-events";
import { expect, test } from "nsh/test";
import { createInitialState } from "./initial";
import { ACTIVITY_LIMIT, reduce } from "./reducer";
import type { AppAction, AppState } from "./types";

const eventAction = (event: NativeEngineEvent): AppAction => ({
  type: "engine-event",
  event,
});

const run = (state: AppState, ...events: NativeEngineEvent[]): AppState =>
  events.reduce((current, event) => reduce(current, eventAction(event)), state);

const start = (): AppState =>
  reduce(createInitialState(), eventAction(startingEvent(1, 1)));

const running = (): AppState => run(start(), updateEvent(2, "EngineStarted"));

const statusUpdate = (
  seq: number,
  fields: Omit<UpdatePayload, "update"> = {},
) =>
  updateEvent(seq, "Status", {
    state: "running",
    mode: "placeholders",
    cacheUsed: "1024",
    syncedNodes: 3,
    dirtyNodes: 2,
    queuedTombstones: 1,
    erroredNodes: 0,
    conflictedNodes: 1,
    needsSignIn: false,
    sidecarUnavailable: false,
    ...fields,
  });

test("starts with no status and no invented mode", () => {
  const state = createInitialState();
  expect(state.session.phase).toBe("starting");
  expect(state.engine.status).toBeNull();
  expect(state.preferences.effectiveMode).toBeNull();
  expect(state.preferences.cacheCapKnown).toBe(false);
});

test("fences stale generations, future non-starting events, and duplicate seqs", () => {
  const first = reduce(createInitialState(), eventAction(startingEvent(2, 5)));
  expect(first.engine.generation).toBe(2);
  expect(first.engine.nativeSeq).toBe(5);

  const stale = run(first, startingEvent(1, 6));
  expect(stale).toBe(first);

  const futureUpdate = run(first, {
    ...updateEvent(6, "EngineStarted"),
    generation: 3,
  });
  expect(futureUpdate).toBe(first);

  const duplicate = run(first, updateEvent(5, "EngineStarted"));
  expect(duplicate).toBe(first);

  const next = run(first, startingEvent(3, 10));
  expect(next.engine.generation).toBe(3);
  expect(next.engine.nativeSeq).toBe(10);
});

test("starting a newer generation clears protocol and status state", () => {
  const withStatus = run(
    running(),
    statusUpdate(3),
    updateEvent(4, "Inbox", { conflicts: ["old.txt"] }),
    updateEvent(5, "Activity", { kind: "Uploaded", path: "old.txt" }),
  );
  expect(withStatus.engine.status?.state).toBe("running");

  const restarted = run(withStatus, startingEvent(2, 20));
  expect(restarted.engine.generation).toBe(2);
  expect(restarted.engine.status).toBeNull();
  expect(restarted.engine.instance).toBeNull();
  expect(restarted.engine.protocolSeq).toBeNull();
  expect(restarted.preferences.effectiveMode).toBeNull();
  expect(restarted.inbox.conflicts).toEqual([]);
  expect(restarted.activity).toEqual([]);
});

test("ignores duplicate engine sequences but still advances native fencing", () => {
  let state = running();
  state = run(
    state,
    updateEvent(
      3,
      "Activity",
      {
        kind: "Uploaded",
        path: "a.txt",
        atUnix: 10,
      },
      { protocolSeq: "10" },
    ),
  );
  expect(state.activity.length).toBe(1);

  state = run(
    state,
    updateEvent(
      4,
      "Activity",
      {
        kind: "Uploaded",
        path: "b.txt",
        atUnix: 11,
      },
      { protocolSeq: "10" },
    ),
  );
  expect(state.activity.length).toBe(1);
  expect(state.engine.nativeSeq).toBe(4);
  expect(state.engine.protocolSeq).toBe("10");
});

test("a changed engine instance clears protocol state before applying the update", () => {
  let state = running();
  state = run(state, statusUpdate(3));
  expect(state.engine.status).not.toBeNull();

  state = run(
    state,
    updateEvent(
      4,
      "Activity",
      {
        kind: "Uploaded",
        path: "new.txt",
        atUnix: 12,
      },
      { instance: "inst-2", protocolSeq: "1" },
    ),
  );
  expect(state.engine.instance).toBe("inst-2");
  expect(state.engine.protocolSeq).toBe("1");
  expect(state.engine.status).toBeNull();
  expect(state.preferences.cacheCapKnown).toBe(false);
  expect(state.activity[0]?.path).toBe("new.txt");
});

test("snapshot replaces auth, status, inbox, lifecycle, and navigation", () => {
  let state = running();
  const snapshot = sampleSnapshot({
    phase: "running",
    auth: {
      state: "signed_in",
      email: "new@example.com",
      loginUrl: null,
      userCode: null,
      error: null,
    },
    inbox: {
      pending: [],
      conflicts: ["docs/report.txt"],
      errored: [{ path: "photo.jpg", error: "denied" }],
    },
    lifecycle: {
      engineStarted: true,
      layoutMigrated: true,
      mountError: "mount failed",
      fatal: null,
    },
  });
  state = run(state, snapshotEvent(3, snapshot));

  expect(state.session.phase).toBe("running");
  expect(state.session.email).toBe("new@example.com");
  expect(state.engine.status?.syncedNodes).toBe("3");
  expect(state.engine.layoutMigrated).toBe(true);
  expect(state.engine.mountError).toBe("mount failed");
  expect(state.inbox.conflicts).toEqual(["docs/report.txt"]);
  expect(state.inbox.errored[0]?.path).toBe("photo.jpg");
  expect(state.preferences.effectiveMode).toBe("placeholders");
  expect(state.preferences.cacheCapKnown).toBe(true);
});

test("a snapshot with a null status leaves status unknown", () => {
  const state = run(
    running(),
    snapshotEvent(3, sampleSnapshot({ status: null, phase: "starting" })),
  );
  expect(state.engine.status).toBeNull();
  expect(state.preferences.effectiveMode).toBeNull();
  expect(state.preferences.cacheCapKnown).toBe(false);
});

test("status stays null until a Status update and resets on session changes", () => {
  let state = running();
  expect(state.engine.status).toBeNull();

  state = run(state, statusUpdate(3));
  expect(state.engine.status?.dirtyNodes).toBe("2");

  state = run(state, updateEvent(4, "ModeSwitched", { mode: "mirror" }));
  expect(state.engine.status).toBeNull();
  expect(state.session.phase).toBe("starting");
  expect(state.session.transition).toEqual({
    kind: "modeSwitch",
    stage: "inProgress",
    to: "mirror",
  });

  state = run(state, updateEvent(5, "AuthOk", { email: "a@b.c" }));
  expect(state.engine.status).toBeNull();
  expect(state.session.phase).toBe("starting");
  expect(state.session.email).toBe("a@b.c");
});

test("status updates default omitted counters and keep decimal strings", () => {
  const state = run(running(), updateEvent(3, "Status", { state: "running" }));
  expect(state.engine.status).toEqual({
    state: "running",
    mode: "placeholders",
    cacheCap: null,
    cacheUsed: "0",
    syncedNodes: "0",
    dirtyNodes: "0",
    queuedTombstones: "0",
    erroredNodes: "0",
    conflictedNodes: "0",
    needsSignIn: false,
    sidecarUnavailable: false,
  });
  expect(state.preferences.cacheCap).toBeNull();
  expect(state.preferences.cacheCapKnown).toBe(true);
});

test("activity is newest-first and capped at 500", () => {
  let state = running();
  for (let index = 0; index <= ACTIVITY_LIMIT; index += 1) {
    state = run(
      state,
      updateEvent(index + 3, "Activity", {
        kind: "Uploaded",
        path: String(index),
        atUnix: index,
      }),
    );
  }
  expect(state.activity.length).toBe(ACTIVITY_LIMIT);
  expect(state.activity[0]?.path).toBe(String(ACTIVITY_LIMIT));
  expect(state.activity[ACTIVITY_LIMIT - 1]?.path).toBe("1");

  state = run(state, updateEvent(ACTIVITY_LIMIT + 4, "SignedOut"));
  expect(state.activity).toEqual([]);
});

test("inbox updates replace every list", () => {
  let state = running();
  state = run(
    state,
    updateEvent(3, "Inbox", {
      conflicts: ["a.txt"],
      errored: [{ path: "b.txt", error: "denied" }],
      pending: ["a.txt", "b.txt"],
    }),
  );
  expect(state.inbox.conflicts).toEqual(["a.txt"]);
  expect(state.inbox.errored.length).toBe(1);
  expect(state.inbox.pending).toEqual(["a.txt", "b.txt"]);

  state = run(state, updateEvent(4, "Inbox", { conflicts: ["c.txt"] }));
  expect(state.inbox.conflicts).toEqual(["c.txt"]);
  expect(state.inbox.errored).toEqual([]);
  expect(state.inbox.pending).toEqual([]);
});

test("sign-out transitions are explicit and reset the session", () => {
  let state = run(
    running(),
    statusUpdate(3),
    updateEvent(4, "Activity", { kind: "Uploaded", path: "a.txt" }),
  );

  state = reduce(state, { type: "session/signOutBegin" });
  expect(state.session.transition).toEqual({
    kind: "signOut",
    stage: "confirming",
  });
  state = reduce(state, { type: "session/signOutCancel" });
  expect(state.session.transition).toEqual({ kind: "none" });

  state = reduce(state, { type: "session/signOutBegin" });
  state = reduce(state, { type: "session/signOutConfirm" });
  expect(state.session.transition).toEqual({
    kind: "signOut",
    stage: "inProgress",
  });

  state = run(state, updateEvent(5, "SignedOut"));
  expect(state.session.phase).toBe("needsLogin");
  expect(state.session.transition).toEqual({ kind: "none" });
  expect(state.session.email).toBe("");
  expect(state.engine.status).toBeNull();
  expect(state.activity).toEqual([]);
  expect(state.session.page).toBe("overview");
});

test("mode switches retain Settings through the in-process restart", () => {
  let state = running();
  state = reduce(state, { type: "navigate", page: "settings" });
  state = reduce(state, {
    type: "session/modeSwitchBegin",
    mode: "mirror",
  });
  expect(state.session.transition).toEqual({
    kind: "modeSwitch",
    stage: "confirming",
    to: "mirror",
  });

  state = reduce(state, { type: "session/modeSwitchConfirm" });
  expect(state.session.transition).toEqual({
    kind: "modeSwitch",
    stage: "inProgress",
    to: "mirror",
  });

  state = run(state, updateEvent(3, "ModeSwitched", { mode: "mirror" }));
  state = run(state, updateEvent(4, "EngineStarted"));
  expect(state.session.phase).toBe("running");
  expect(state.session.page).toBe("settings");
  expect(state.session.transition).toEqual({ kind: "none" });
});

test("a starting snapshot preserves an in-place transition until it settles", () => {
  let state = running();
  state = reduce(state, { type: "navigate", page: "settings" });
  state = reduce(state, {
    type: "session/modeSwitchBegin",
    mode: "mirror",
  });
  state = reduce(state, { type: "session/modeSwitchConfirm" });
  state = run(state, updateEvent(3, "ModeSwitched", { mode: "mirror" }));

  state = run(
    state,
    snapshotEvent(
      4,
      sampleSnapshot({
        phase: "starting",
        status: null,
        lifecycle: {
          engineStarted: false,
          layoutMigrated: false,
          mountError: null,
          fatal: null,
        },
      }),
    ),
  );
  expect(state.session.transition).toEqual({
    kind: "modeSwitch",
    stage: "inProgress",
    to: "mirror",
  });
  expect(state.session.page).toBe("settings");

  state = run(state, snapshotEvent(5, sampleSnapshot({ seq: "11" })));
  expect(state.session.transition).toEqual({ kind: "none" });
});

test("folder-change transitions clear on failure and success", () => {
  let state = running();
  state = reduce(state, { type: "navigate", page: "settings" });
  state = reduce(state, {
    type: "session/folderChangeBegin",
    root: "/tmp/new-root",
  });
  state = reduce(state, { type: "session/folderChangeConfirm" });
  expect(state.session.transition).toEqual({
    kind: "folderChange",
    stage: "inProgress",
    root: "/tmp/new-root",
  });

  state = run(state, updateEvent(3, "Failed", { error: "bad root" }));
  expect(state.session.transition).toEqual({ kind: "none" });
  expect(state.session.phase).toBe("failed");
  expect(state.session.fatal).toBe("bad root");
});

test("an intentional stop keeps a folder change in progress until the new engine starts", () => {
  let state = running();
  state = reduce(state, { type: "navigate", page: "settings" });
  state = reduce(state, {
    type: "session/folderChangeBegin",
    root: "/tmp/new-root",
  });
  state = reduce(state, { type: "session/folderChangeConfirm" });

  state = run(
    state,
    stoppedEvent(3, { intentional: true, reason: "shutdown" }),
  );
  expect(state.session.transition).toEqual({
    kind: "folderChange",
    stage: "inProgress",
    root: "/tmp/new-root",
  });
  expect(state.session.phase).toBe("running");
  expect(state.session.page).toBe("settings");

  state = run(state, startingEvent(2, 4));
  expect(state.session.transition).toEqual({
    kind: "folderChange",
    stage: "inProgress",
    root: "/tmp/new-root",
  });

  state = run(state, updateEvent(5, "EngineStarted", {}, { generation: 2 }));
  expect(state.session.transition).toEqual({ kind: "none" });
  expect(state.session.phase).toBe("running");
  expect(state.session.page).toBe("settings");
});

test("a folder-change failure returns progress to confirmation with its target", () => {
  let state = running();
  state = reduce(state, {
    type: "session/folderChangeBegin",
    root: "/tmp/new-root",
  });
  state = reduce(state, { type: "session/folderChangeConfirm" });

  state = reduce(state, {
    type: "session/folderChangeFailure",
    error: "engine refused to stop",
  });
  expect(state.session.transition).toEqual({
    kind: "folderChange",
    stage: "confirming",
    root: "/tmp/new-root",
  });
  expect(state.session.phase).toBe("running");
});

test("Failed text takes precedence over a generic process exit", () => {
  let state = running();
  state = run(state, updateEvent(3, "Failed", { error: "policy denied" }));
  state = run(
    state,
    stoppedEvent(20, { error: "sync engine exited unexpectedly" }),
  );
  expect(state.session.phase).toBe("failed");
  expect(state.session.fatal).toBe("policy denied");

  const generic = run(
    running(),
    stoppedEvent(3, { error: "socket closed", stderr: "boom" }),
  );
  expect(generic.session.fatal).toBe("socket closed");
});

test("unexpected exits enter failure and schedule retries", () => {
  let state = run(
    running(),
    stoppedEvent(3, { error: "boom" }),
    retryEvent(4, 1, { error: "boom" }),
  );
  expect(state.session.phase).toBe("failed");
  expect(state.engine.retry).toEqual({
    attempt: 1,
    maxAttempts: 5,
    delayMs: 1000,
    error: "boom",
    pending: true,
    exhausted: false,
  });

  state = run(state, retryExhaustedEvent(5));
  expect(state.engine.retry?.pending).toBe(false);
  expect(state.engine.retry?.exhausted).toBe(true);
  expect(state.session.phase).toBe("failed");
  expect(state.session.fatal).toBe("boom");

  const retrying = run(state, startingEvent(2, 6));
  expect(retrying.engine.retry?.attempt).toBe(1);
  expect(retrying.engine.retry?.pending).toBe(false);
  expect(retrying.engine.retry?.exhausted).toBe(false);

  const recovered = run(
    retrying,
    updateEvent(7, "EngineStarted", {}, { generation: 2 }),
  );
  expect(recovered.session.phase).toBe("running");
  expect(recovered.engine.retry).toBeNull();
});

test("intentional stops do not become failures", () => {
  const state = run(
    running(),
    stoppedEvent(3, { intentional: true, reason: "shutdown" }),
  );
  expect(state.session.phase).toBe("running");
  expect(state.session.fatal).toBe("");
  expect(state.engine.retry).toBeNull();
});

test("navigation only moves to Overview on initial start or sign-in", () => {
  let state = run(createInitialState(), startingEvent(1, 1));
  state = run(state, updateEvent(2, "AuthRequired"));
  expect(state.session.page).toBe("overview");
  expect(state.session.phase).toBe("needsLogin");

  state = run(state, updateEvent(3, "AuthOk", { email: "a@b.c" }));
  state = run(state, updateEvent(4, "EngineStarted"));
  expect(state.session.phase).toBe("running");
  expect(state.session.page).toBe("overview");

  state = reduce(state, { type: "navigate", page: "settings" });
  state = run(state, updateEvent(5, "EngineStarted"));
  expect(state.session.page).toBe("settings");
});

test("login, migration, and mount updates transition explicitly", () => {
  let state = run(running(), updateEvent(3, "LoginStarted"));
  expect(state.session.login).toEqual({ kind: "waiting" });
  expect(state.session.phase).toBe("needsLogin");

  state = run(
    state,
    updateEvent(4, "LoginUrl", {
      url: "https://example.com/login",
      userCode: "ABCD",
    }),
  );
  expect(state.session.login).toEqual({
    kind: "url",
    url: "https://example.com/login",
    userCode: "ABCD",
  });

  state = run(state, updateEvent(5, "LoginFailed", { error: "nope" }));
  expect(state.session.login).toEqual({ kind: "failed", error: "nope" });

  state = run(
    state,
    updateEvent(6, "LayoutMigrated"),
    updateEvent(7, "MountUnavailable", { error: "fuse unavailable" }),
  );
  expect(state.engine.layoutMigrated).toBe(true);
  expect(state.engine.mountError).toBe("fuse unavailable");

  state = run(state, updateEvent(8, "EngineStarted"));
  expect(state.engine.mountError).toBe("fuse unavailable");
});

test("preference actions update root and autostart without touching engine state", () => {
  const initial = createInitialState();
  const rooted = reduce(initial, {
    type: "preferences/root",
    root: "/home/user/ProtonDrive",
  });
  expect(rooted.preferences.root).toBe("/home/user/ProtonDrive");
  expect(rooted.engine).toBe(initial.engine);

  const autostart = reduce(rooted, {
    type: "preferences/autostart",
    enabled: true,
  });
  expect(autostart.preferences.autostartEnabled).toBe(true);

  const failed = reduce(autostart, {
    type: "preferences/autostartError",
    error: "denied",
  });
  expect(failed.preferences.autostartError).toBe("denied");
});

test("unknown and duplicate events preserve state identity", () => {
  const state = running();
  expect(reduce(state, eventAction(updateEvent(2, "EngineStarted")))).toBe(
    state,
  );
  const unknown = reduce(state, eventAction(updateEvent(3, "Mystery")));
  expect(unknown.session).toBe(state.session);
  expect(unknown.activity).toBe(state.activity);
  expect(unknown.engine.nativeSeq).toBe(3);
  expect(reduce(state, { type: "navigate", page: "overview" })).toBe(state);
});
