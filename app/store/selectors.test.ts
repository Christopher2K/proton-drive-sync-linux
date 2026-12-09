import { expect, test } from "nsh/test";
import { createInitialState } from "./initial";
import {
  accountLabel,
  activityCount,
  activityFilter,
  activityFilterLabel,
  activityFilters,
  activityKindTone,
  attention,
  badge,
  cache,
  cachePresetActive,
  effectiveMode,
  engineState,
  filteredActivity,
  headerStatus,
  headline,
  mode,
  pause,
  pauseAction,
  recentActivity,
  sidecarUnavailable,
  signInRequired,
  statusCounts,
  trayCommand,
  trayMenu,
  trayTooltip,
  visualTone,
} from "./selectors";
import type { ActivityItem, AppState, EngineStatus } from "./types";

const baseStatus: EngineStatus = {
  state: "running",
  mode: "placeholders",
  cacheCap: null,
  cacheUsed: "1073741824",
  syncedNodes: "12",
  dirtyNodes: "0",
  queuedTombstones: "0",
  erroredNodes: "0",
  conflictedNodes: "0",
  needsSignIn: false,
  sidecarUnavailable: false,
};

const stateWithStatus = (
  overrides: Partial<EngineStatus> = {},
  base: AppState = createInitialState(),
): AppState => ({
  ...base,
  session: { ...base.session, phase: "running" },
  engine: {
    ...base.engine,
    status: { ...baseStatus, ...overrides },
  },
});

const activity = (
  items: readonly [kind: string, path: string][],
): ActivityItem[] =>
  items.map(([kind, path], index) => ({
    atUnix: index,
    kind,
    path,
    detail: "",
  }));

test("badges distinguish status, pause, guard, and sign-in states", () => {
  expect(badge(createInitialState())).toEqual({
    text: "Starting",
    tone: visualTone.faint,
  });
  expect(
    badge({
      ...createInitialState(),
      session: { ...createInitialState().session, phase: "needsLogin" },
    }).text,
  ).toBe("Sign-in required");
  expect(
    badge({
      ...createInitialState(),
      session: { ...createInitialState().session, phase: "failed" },
    }).text,
  ).toBe("Stopped");

  const runningWithoutStatus = {
    ...createInitialState(),
    session: { ...createInitialState().session, phase: "running" as const },
  };
  expect(badge(runningWithoutStatus)).toEqual({
    text: "Starting",
    tone: visualTone.faint,
  });

  expect(badge(stateWithStatus())).toEqual({
    text: "Syncing",
    tone: visualTone.success,
  });
  expect(badge(stateWithStatus({ state: "paused" }))).toEqual({
    text: "Paused",
    tone: visualTone.warning,
  });
  expect(badge(stateWithStatus({ state: "guard-paused" }))).toEqual({
    text: "Delete guard",
    tone: visualTone.danger,
  });
  expect(badge(stateWithStatus({ needsSignIn: true }))).toEqual({
    text: "Sign-in required",
    tone: visualTone.warning,
  });
  expect(badge(stateWithStatus({ sidecarUnavailable: true }))).toEqual({
    text: "Sidecar lost",
    tone: visualTone.warning,
  });
});

test("headline never claims up-to-date before a status", () => {
  const runningWithoutStatus = {
    ...createInitialState(),
    session: { ...createInitialState().session, phase: "running" as const },
  };
  expect(headline(runningWithoutStatus)).toBe("Waiting for the sync engine");
  expect(headline(stateWithStatus())).toBe("Everything is up to date");
  expect(headline(stateWithStatus({ dirtyNodes: "1" }))).toBe(
    "Syncing 1 pending item",
  );
  expect(headline(stateWithStatus({ dirtyNodes: "3" }))).toBe(
    "Syncing 3 pending items",
  );
  expect(headline(stateWithStatus({ dirtyNodes: "9007199254740993" }))).toBe(
    "Syncing 9007199254740993 pending items",
  );
  expect(headline(stateWithStatus({ state: "paused" }))).toBe("Sync is paused");
  expect(headline(stateWithStatus({ state: "guard-paused" }))).toBe(
    "Syncing paused by the delete guard",
  );
});

test("pause controls map to the right command", () => {
  expect(pause(createInitialState())).toEqual({
    label: "Starting…",
    action: pauseAction.none,
    tone: visualTone.accent,
  });
  expect(pause(stateWithStatus()).action).toBe(pauseAction.pause);
  expect(pause(stateWithStatus({ state: "paused" }))).toEqual({
    label: "Resume syncing",
    action: pauseAction.resume,
    tone: visualTone.success,
  });
  expect(pause(stateWithStatus({ state: "guard-paused" }))).toEqual({
    label: "Review and resume",
    action: pauseAction.resume,
    tone: visualTone.warning,
  });
  expect(pause(stateWithStatus({ state: "unknown" })).action).toBe(
    pauseAction.none,
  );
});

test("attention summarizes conflicts and failed uploads", () => {
  const base = createInitialState();
  const state: AppState = {
    ...base,
    inbox: {
      pending: [],
      conflicts: ["a", "b"],
      errored: [{ path: "c", error: "denied" }],
    },
  };
  expect(attention(state)).toMatchObject({
    count: 3,
    summary: "2 conflicts · 1 failed upload",
  });
});

test("activity filters and counts stay newest-first", () => {
  const base = createInitialState();
  const state: AppState = {
    ...base,
    activity: activity([
      ["Uploaded", "a"],
      ["Downloaded", "b"],
      ["Trashed", "c"],
      ["Conflict", "d"],
      ["ConnectionError", "e"],
    ]),
  };

  expect(activityFilters).toEqual([
    activityFilter.all,
    activityFilter.uploads,
    activityFilter.downloads,
    activityFilter.deletes,
    activityFilter.conflicts,
    activityFilter.problems,
  ]);
  expect(filteredActivity(state, activityFilter.all)).toBe(state.activity);
  expect(activityCount(state, activityFilter.all)).toBe(5);
  expect(activityCount(state, activityFilter.uploads)).toBe(1);
  expect(activityCount(state, activityFilter.problems)).toBe(1);
  expect(
    filteredActivity(state, activityFilter.conflicts).map((item) => item.path),
  ).toEqual(["d"]);
  expect(activityFilterLabel(activityFilter.downloads)).toBe("Downloads");
  expect(recentActivity(state, 2)).toEqual(state.activity.slice(0, 2));
  expect(recentActivity(state, 50)).toBe(state.activity);
  expect(activityKindTone("Uploaded")).toBe(visualTone.accent);
  expect(activityKindTone("GuardPaused")).toBe(visualTone.danger);
});

test("mode and cache are unknown until a status arrives", () => {
  const initial = createInitialState();
  expect(effectiveMode(initial)).toBeNull();
  expect(mode(initial)).toEqual({
    mode: null,
    label: "Waiting for engine",
    known: false,
    placeholders: false,
  });
  expect(cache(initial)).toBeNull();

  const placeholders = stateWithStatus();
  expect(mode(placeholders)).toEqual({
    mode: "placeholders",
    label: "On demand (placeholders)",
    known: true,
    placeholders: true,
  });
  expect(cache(placeholders)).toMatchObject({
    cap: null,
    capLabel: "Unlimited",
    unlimited: true,
  });
  expect(cache(placeholders)?.text).toBe("1.0 GB used / unlimited");

  const capped = stateWithStatus({ cacheCap: String(10 * 1024 ** 3) });
  expect(cache(capped)?.text).toBe("1.0 GB used / 10.0 GB max");
});

test("cache presets only match a known cap", () => {
  const initial = createInitialState();
  expect(cachePresetActive(initial, null)).toBe(false);

  const known: AppState = {
    ...initial,
    preferences: {
      ...initial.preferences,
      cacheCapKnown: true,
      cacheCap: String(10 * 1024 ** 3),
    },
  };
  expect(cachePresetActive(known, String(10 * 1024 ** 3))).toBe(true);
  expect(cachePresetActive(known, null)).toBe(false);
});

test("tray menu shares pause state and exposes real commands", () => {
  const initialMenu = trayMenu(createInitialState());
  const initialPause = initialMenu.find(
    (entry) =>
      entry.type === "item" && entry.command === trayCommand.pauseSyncing,
  );
  expect(initialPause).toMatchObject({
    type: "item",
    label: "Starting…",
    disabled: true,
  });

  const paused = trayMenu(stateWithStatus({ state: "paused" }));
  expect(
    paused.find(
      (entry) =>
        entry.type === "item" && entry.command === trayCommand.pauseSyncing,
    ),
  ).toMatchObject({ label: "Resume syncing", disabled: false });

  expect(trayTooltip(stateWithStatus())).toBe("Proton Drive Sync — Syncing");
  expect(
    paused.some(
      (entry) =>
        entry.type === "item" && entry.command === trayCommand.openSyncFolder,
    ),
  ).toBe(true);
});

test("status and header selectors stay honest without a status", () => {
  const initial = createInitialState();
  expect(statusCounts(initial)).toBeNull();
  expect(headerStatus(initial)).toEqual({
    text: "Waiting for engine",
    tone: visualTone.faint,
  });
  expect(engineState(initial)).toBe("");
  expect(accountLabel(initial)).toBe("Not signed in");
  expect(signInRequired(initial)).toBe(false);
  expect(sidecarUnavailable(initial)).toBe(false);

  const state = stateWithStatus({ dirtyNodes: "2" });
  expect(statusCounts(state)?.text).toBe(
    "12 synced · 2 pending · 0 deletes queued",
  );
  expect(headerStatus(state)).toEqual({
    text: "Sync is running",
    tone: visualTone.success,
  });
  expect(engineState(state)).toBe("running");
  expect(signInRequired(stateWithStatus({ needsSignIn: true }))).toBe(true);
  expect(
    sidecarUnavailable(stateWithStatus({ sidecarUnavailable: true })),
  ).toBe(true);
});
