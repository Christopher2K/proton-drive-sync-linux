import type { App } from "nsh/test";
import { expect, open, test } from "nsh/test";
import { createFakeEngineBridge } from "./features/engine/fake-bridge";
import type { NativeEngineEvent } from "./features/engine/protocol";
import {
  retryEvent,
  retryExhaustedEvent,
  sampleSnapshot,
  snapshotEvent,
  startingEvent,
  stoppedEvent,
  updateEvent,
} from "./features/engine/test-events";
import { trayMenuModel } from "./features/lifecycle/tray-menu";
import { DEFAULT_ROOT_LOCKED_MESSAGE } from "./features/settings";
import { openSyncFolder, pauseSyncing } from "./features/sync/placeholders";
import { dispatch } from "./store/store";

type Record = {
  kind: "engine" | "linux" | "startup" | "openUrl";
  call: string;
  generation?: number;
  root?: string;
  value?: string | null;
};

type OpenOptions = {
  minimized?: boolean;
  rejectStop?: boolean;
  rejectMode?: boolean;
  rejectSignOut?: boolean;
  saveFolderError?: string | null;
  version?: string;
  rootLocked?: boolean;
};

const openApp = async (
  options: OpenOptions = {},
  trayUpdates?: (unknown | null)[],
) => {
  const app = await open("./features/lifecycle/host-fixture.tsx", {
    platform: "linux",
    modules: trayUpdates
      ? {
          "nsh/desktop": {
            "Tray.set": (update: unknown | null) => {
              trayUpdates.push(update);
            },
          },
        }
      : undefined,
    host: {
      params: {
        minimized: options.minimized ?? false,
        rejectStop: options.rejectStop ?? false,
        rejectMode: options.rejectMode ?? false,
        rejectSignOut: options.rejectSignOut ?? false,
        saveFolderError: options.saveFolderError ?? null,
        version: options.version,
        rootLocked: options.rootLocked ?? false,
      },
    },
  });

  const send = (event: NativeEngineEvent) => app.host.send("engine", event);
  return { app, send };
};

const records = (app: App): Record[] => {
  const raw = app.storage().records;
  if (!raw) return [];
  try {
    return JSON.parse(raw) as Record[];
  } catch {
    return [];
  }
};

const engineCalls = (app: App): string[] =>
  records(app)
    .filter((entry) => entry.kind === "engine")
    .map((entry) => entry.call);

const linuxCalls = (app: App): string[] =>
  records(app)
    .filter((entry) => entry.kind === "linux")
    .map((entry) => entry.call);

const openedUrls = (app: App): string[] =>
  records(app)
    .filter((entry) => entry.kind === "openUrl")
    .map((entry) => entry.value ?? "");

const startupCalls = (app: App): string[] =>
  records(app)
    .filter((entry) => entry.kind === "startup")
    .map((entry) => entry.call);

const engineCommand = (app: App, name: string): Record | undefined =>
  records(app).find((entry) => entry.kind === "engine" && entry.call === name);

const captureScreenshot = async (app: App, path: string): Promise<void> => {
  try {
    await app.screenshot(path);
  } catch (error) {
    if (!String(error).includes("a screenshot needs a real platform")) {
      throw error;
    }
  }
};

test("shows the splash while the engine starts, without spawning twice", async () => {
  const { app } = await openApp();

  expect(app.texts()).toContain("Proton Drive Sync");
  expect(app.texts()).toContain("Starting the sync engine…");
  expect(app.texts()).toContain(
    "This is a third-party application not officially supported by Proton.",
  );
  await app.waitUntil(() => engineCalls(app).length >= 2);
  expect(engineCalls(app).filter((call) => call === "start")).toHaveLength(1);
  expect(engineCalls(app).slice(0, 2)).toEqual(["on", "start"]);
});

test("a running snapshot opens the four-page dashboard at the effective root", async () => {
  const { app, send } = await openApp();

  await send(startingEvent(1, 1));
  await send(snapshotEvent(2, sampleSnapshot()));

  await app.waitFor("id:nav-overview");
  expect(app.texts()).toContain("Overview");
  expect(app.texts()).toContain("Activity");
  expect(app.texts()).toContain("Conflicts");
  expect(app.texts()).toContain("Settings");
  expect(app.texts()).toContain("Your sync status at a glance");
  expect(app.texts()).toContain("Syncing 2 pending items");
  expect(app.texts()).toContain("a@b.c");
  expect(engineCalls(app).filter((call) => call === "start")).toHaveLength(1);
});

test("pending uploads support retry and confirmed local deletion", async () => {
  const { app, send } = await openApp();

  await send(startingEvent(1, 1));
  await send(snapshotEvent(2, sampleSnapshot()));
  await app.waitFor("id:pending-uploads");

  expect(app.texts()).toContain("Documents/report.txt");
  expect(app.texts()).toContain("Photos/large.zip");
  expect(app.texts()).toContain("Retry sync");
  await captureScreenshot(app, "/tmp/opencode/pending-uploads-overview.png");

  await app.press("id:pending-retry-Documents/report.txt");
  await app.waitUntil(() => engineCommand(app, "retryUpload") !== undefined);
  expect(engineCommand(app, "retryUpload")).toMatchObject({
    generation: 1,
    value: "Documents/report.txt",
  });

  await app.press("id:pending-delete-Photos/large.zip");
  await app.waitFor("id:pending-delete-dialog");
  expect(app.texts()).toContain(
    "This deletes the local file and removes its pending upload. Any copy already in Drive is kept.",
  );
  await captureScreenshot(app, "/tmp/opencode/pending-uploads-delete.png");
  await app.press("id:pending-delete-confirm");
  await app.waitUntil(() => engineCommand(app, "deleteLocal") !== undefined);
  expect(engineCommand(app, "deleteLocal")).toMatchObject({
    generation: 1,
    value: "Photos/large.zip",
  });
  expect(app.shows("id:pending-uploads")).toBe(true);

  await send(updateEvent(3, "Inbox", { pending: [] }, { protocolSeq: "11" }));
  await app.waitUntil(() => !app.shows("id:pending-uploads"));
});

test("a minimized launch keeps the window hidden until reopen", async () => {
  const { app } = await openApp({ minimized: true });
  const main = app.window("main");

  expect(main.state()?.visible ?? false).toBe(false);
  await app.waitUntil(
    () => engineCalls(app).filter((call) => call === "start").length === 1,
  );

  await app.reopen();
  expect(main.state()?.visible).toBe(true);
  expect(main.state()?.focused).toBe(true);
  expect(main.state()?.bounds.size.width).toBe(1080);
});

test("closing hides without quitting, and reopen restores focus", async () => {
  const { app } = await openApp();
  const main = app.window("main");

  expect(main.state()?.visible).toBe(true);
  expect(main.state()?.bounds.size.height).toBe(720);
  await main.pressClose();
  expect(main.state()?.visible).toBe(false);
  expect(app.quit()).toBe(false);

  await app.reopen();
  expect(main.state()?.visible).toBe(true);
  expect(main.state()?.focused).toBe(true);
  await app.waitUntil(
    () => engineCalls(app).filter((call) => call === "start").length === 1,
  );
});

test("tray status updates keep the icon registered", async () => {
  const trayUpdates: (unknown | null)[] = [];
  const { send } = await openApp({}, trayUpdates);

  expect(trayUpdates).toHaveLength(1);
  await send(startingEvent(1, 1));
  await send(snapshotEvent(2, sampleSnapshot()));

  expect(trayUpdates.length > 1).toBe(true);
  expect(trayUpdates).not.toContain(null);
});

test("login starts the browser flow and auto-opens each URL once", async () => {
  const { app, send } = await openApp();

  await send(startingEvent(1, 1));
  await send(updateEvent(2, "AuthRequired"));
  await app.waitFor("text:Sign in with Proton");

  await app.press("Sign in with Proton");
  await app.waitUntil(() =>
    records(app).some(
      (entry) =>
        entry.kind === "engine" &&
        entry.call === "startLogin" &&
        entry.generation === 1,
    ),
  );

  const first = "https://account.proton.me/desktop/login#payload=first";
  await send(updateEvent(3, "LoginStarted"));
  await send(updateEvent(4, "LoginUrl", { url: first, userCode: "ABCD-EFGH" }));
  await app.waitUntil(() => openedUrls(app).length === 1);
  expect(openedUrls(app)).toEqual([first]);

  await send(updateEvent(5, "LoginStarted"));
  await send(updateEvent(6, "LoginUrl", { url: first, userCode: "ABCD-EFGH" }));
  await app.wait(10);
  expect(openedUrls(app)).toEqual([first]);

  const second = "https://account.proton.me/desktop/login#payload=second";
  await send(
    updateEvent(7, "LoginUrl", { url: second, userCode: "IJKL-MNOP" }),
  );
  await app.waitUntil(() => openedUrls(app).length === 2);
  expect(openedUrls(app)[1]).toBe(second);

  await app.press("Open sign-in page again");
  await app.waitUntil(() => openedUrls(app).length === 3);
  expect(openedUrls(app)[2]).toBe(second);
});

test("a manual retry restarts the engine after automatic retries run out", async () => {
  const { app, send } = await openApp();

  await send(startingEvent(1, 1));
  await send(retryEvent(2, 1, { error: "engine exited" }));
  await app.waitFor("text:Retrying automatically in 1s (attempt 1 of 5)…");

  await send(retryExhaustedEvent(3));
  await app.waitFor(
    "text:Automatic retries exhausted after 5 attempts. Use Try again to restart manually.",
  );

  await app.press("Try again");
  await app.waitUntil(
    () => engineCalls(app).filter((call) => call === "start").length === 2,
  );
  const calls = engineCalls(app);
  expect(calls.filter((call) => call === "on")).toHaveLength(2);
  expect(calls.filter((call) => call === "off")).toHaveLength(1);
});

test("an explicit quit stops the engine before the app exits", async () => {
  const { app } = await openApp();

  await app.quitRequest();
  expect(app.quit()).toBe(true);
  expect(engineCalls(app)).toContain("stop");
});

test("quit still exits when the engine stop fails", async () => {
  const { app } = await openApp({ rejectStop: true });

  await app.quitRequest();
  expect(app.quit()).toBe(true);
  expect(engineCalls(app)).toContain("stop");
});

test("settings read and toggle autostart without migrating legacy entries", async () => {
  const { app, send } = await openApp();

  await send(startingEvent(1, 1));
  await send(snapshotEvent(2, sampleSnapshot()));
  await app.waitFor("id:nav-settings");
  await app.press("id:nav-settings");
  await app.waitFor("text:Start at login");
  await app.waitUntil(() => linuxCalls(app).includes("autostartStatus"));

  await app.press("id:settings-autostart");
  await app.waitUntil(() => linuxCalls(app).includes("setAutostart"));
  expect(
    records(app).some(
      (entry) =>
        entry.kind === "linux" &&
        entry.call === "setAutostart" &&
        entry.value === "enabled",
    ),
  ).toBe(true);
  expect(linuxCalls(app)).not.toContain("migrateAutostart");
});

test("the dashboard renders the real product pages and native version", async () => {
  const { app, send } = await openApp();

  await send(startingEvent(1, 1));
  await send(
    snapshotEvent(
      2,
      sampleSnapshot({
        inbox: { conflicts: ["Reports/Q3.xlsx"], errored: [], pending: [] },
      }),
    ),
  );

  await app.waitFor("id:nav-overview");
  expect(app.texts()).toContain("Your sync status at a glance");
  expect(app.texts()).toContain("v0.6.4-test");

  await app.press("id:nav-activity");
  await app.waitFor("text:Recent uploads, downloads, and remote changes");

  await app.press("id:nav-conflicts");
  await app.waitFor("text:Items that need your attention");
  expect(app.texts()).toContain("Reports/Q3.xlsx");

  await app.press("id:nav-settings");
  await app.waitFor("text:Preferences");
  expect(app.texts()).toContain("Proton Drive Sync 0.6.4-test");
});

test("pause, cache, mode, and sign-out commands use the current generation", async () => {
  const { app, send } = await openApp();

  await send(startingEvent(2, 1));
  await send(snapshotEvent(2, sampleSnapshot(), 2));
  await app.waitFor("id:nav-overview");

  await app.press("id:overview-pause");
  await app.waitUntil(() => engineCommand(app, "pause") !== undefined);
  expect(engineCommand(app, "pause")?.generation).toBe(2);

  await app.press("id:nav-settings");
  await app.waitFor("text:Preferences");

  await app.press("id:settings-cache-2gb");
  await app.waitUntil(() => engineCommand(app, "setCacheCap") !== undefined);
  expect(engineCommand(app, "setCacheCap")).toMatchObject({
    generation: 2,
    value: "2147483648",
  });

  await app.press("id:settings-mode-mirror");
  await app.waitFor("id:settings-mode-dialog");
  await app.press("id:settings-mode-confirm");
  await app.waitUntil(() => engineCommand(app, "setMode") !== undefined);
  expect(engineCommand(app, "setMode")).toMatchObject({
    generation: 2,
    value: "mirror",
  });

  await send(
    updateEvent(
      3,
      "ModeSwitched",
      { mode: "mirror" },
      {
        generation: 2,
        protocolSeq: "11",
      },
    ),
  );
  await send(
    updateEvent(
      4,
      "EngineStarted",
      {},
      {
        generation: 2,
        protocolSeq: "12",
      },
    ),
  );
  await app.waitUntil(() => app.enabled("id:settings-sign-out"));

  await app.press("id:settings-sign-out");
  await app.waitFor("id:settings-sign-out-dialog");
  await app.press("id:settings-sign-out-confirm");
  await app.waitUntil(() => engineCommand(app, "signOut") !== undefined);
  expect(engineCommand(app, "signOut")?.generation).toBe(2);
});

test("activity navigation and filtering keep the selected filter", async () => {
  const { app, send } = await openApp();

  await send(startingEvent(1, 1));
  await send(snapshotEvent(2, sampleSnapshot()));
  await send(
    updateEvent(
      3,
      "Activity",
      { kind: "Uploaded", path: "Uploads/a.txt", atUnix: 10 },
      { protocolSeq: "11" },
    ),
  );
  await send(
    updateEvent(
      4,
      "Activity",
      { kind: "Downloaded", path: "Downloads/b.txt", atUnix: 11 },
      { protocolSeq: "12" },
    ),
  );

  await app.waitFor("id:nav-activity");
  await app.press("id:nav-activity");
  await app.waitFor("text:Recent uploads, downloads, and remote changes");
  expect(app.shows("text:Uploads/a.txt")).toBe(true);
  expect(app.shows("text:Downloads/b.txt")).toBe(true);

  await app.press("id:activity-filter-downloads");
  await app.waitUntil(() => !app.shows("text:Uploads/a.txt"));
  expect(app.shows("text:Downloads/b.txt")).toBe(true);

  await app.press("id:nav-overview");
  await app.press("id:overview-view-activity");
  await app.waitFor("text:Recent uploads, downloads, and remote changes");
  expect(app.shows("text:Uploads/a.txt")).toBe(false);
  expect(app.shows("text:Downloads/b.txt")).toBe(true);
});

test("mode and sign-out native failures keep their confirmation and error", async () => {
  const { app, send } = await openApp({
    rejectMode: true,
    rejectSignOut: true,
  });

  await send(startingEvent(1, 1));
  await send(snapshotEvent(2, sampleSnapshot()));
  await app.waitFor("id:nav-overview");
  await app.press("id:nav-settings");
  await app.waitFor("text:Preferences");

  await app.press("id:settings-mode-mirror");
  await app.waitFor("id:settings-mode-dialog");
  await app.press("id:settings-mode-confirm");
  await app.waitFor(
    "text:Could not switch mode: engine refused the mode switch",
  );
  expect(app.shows("id:settings-mode-dialog")).toBe(true);

  await app.press("id:settings-mode-cancel");
  await app.press("id:settings-sign-out");
  await app.waitFor("id:settings-sign-out-dialog");
  await app.press("id:settings-sign-out-confirm");
  await app.waitFor("text:Could not sign out: engine refused to sign out");
  expect(app.shows("id:settings-sign-out-dialog")).toBe(true);
});

test("a native folder validation failure stays visible after the draft closes", async () => {
  const { app, send } = await openApp({
    saveFolderError: "That path is a file, not a folder.",
  });

  await send(startingEvent(1, 1));
  await send(snapshotEvent(2, sampleSnapshot()));
  await app.waitFor("id:nav-overview");
  await app.press("id:nav-settings");
  await app.waitFor("text:Preferences");

  await app.press("id:settings-change-folder");
  await app.clear("id:settings-folder-input");
  await app.type("id:settings-folder-input", "/tmp/not-a-dir");
  await app.press("id:settings-folder-save");

  await app.waitFor("text:That path is a file, not a folder.");
  expect(app.shows("id:settings-folder-dialog")).toBe(true);
  expect(app.value("id:settings-folder-input")).toBe("/tmp/not-a-dir");
  expect(startupCalls(app)).toContain("saveSyncFolder");
  expect(engineCalls(app)).not.toContain("stop");
});

test("an intentional stop keeps folder-change progress until the restart", async () => {
  const { app, send } = await openApp();

  await send(startingEvent(1, 1));
  await send(snapshotEvent(2, sampleSnapshot()));
  await app.waitFor("id:nav-overview");
  await app.press("id:nav-settings");
  await app.waitFor("text:Preferences");

  await app.press("id:settings-change-folder");
  await app.clear("id:settings-folder-input");
  await app.type("id:settings-folder-input", "/tmp/pds-next-root");
  await app.press("id:settings-folder-save");
  await app.waitUntil(() => engineCalls(app).includes("stop"));

  await send(stoppedEvent(3, { intentional: true, reason: "shutdown" }));
  await app.waitFor("text:Restarting the sync engine in the new folder…");
  expect(app.shows("id:settings-folder-dialog")).toBe(true);

  await send(startingEvent(2, 4));
  await send(snapshotEvent(5, sampleSnapshot({ seq: "20" }), 2));
  await app.waitUntil(
    () => !app.shows("text:Restarting the sync engine in the new folder…"),
  );
});

test("a successful folder change restarts the engine on the new root", async () => {
  const { app, send } = await openApp();

  await send(startingEvent(1, 1));
  await send(snapshotEvent(2, sampleSnapshot()));
  await app.waitFor("id:nav-overview");
  await app.press("id:nav-settings");
  await app.waitFor("text:Preferences");

  await app.press("id:settings-change-folder");
  await app.clear("id:settings-folder-input");
  await app.type("id:settings-folder-input", "/tmp/pds-next-root");
  await app.press("id:settings-folder-save");

  await app.waitUntil(() => engineCalls(app).includes("stop"));
  await app.waitUntil(() =>
    records(app).some(
      (entry) =>
        entry.kind === "engine" &&
        entry.call === "start" &&
        entry.root === "/tmp/pds-next-root",
    ),
  );
  expect(startupCalls(app)).toContain("saveSyncFolder");
  expect(
    records(app).some(
      (entry) =>
        entry.kind === "startup" &&
        entry.call === "saveSyncFolder" &&
        entry.value === "/tmp/pds-next-root",
    ),
  ).toBe(true);
  await app.waitUntil(() => app.texts().includes("/tmp/pds-next-root"));

  await send(startingEvent(2, 3));
  await send(snapshotEvent(4, sampleSnapshot({ seq: "20" }), 2));
  await app.waitUntil(
    () => !app.shows("text:Restarting the sync engine in the new folder…"),
  );
  expect(app.texts()).toContain("/tmp/pds-next-root");
});

test("a PDS_SYNC_ROOT-locked startup keeps its folder controls locked", async () => {
  const { app, send } = await openApp({ rootLocked: true });

  await send(startingEvent(1, 1));
  await send(snapshotEvent(2, sampleSnapshot()));
  await app.waitFor("id:nav-overview");
  await app.press("id:nav-settings");
  await app.waitFor("text:Preferences");

  expect(app.texts()).toContain(DEFAULT_ROOT_LOCKED_MESSAGE);
  expect(app.enabled("id:settings-change-folder")).toBe(false);
});

test("the tray menu uses real commands once the engine is running", () => {
  dispatch({ type: "engine-event", event: startingEvent(1, 1) });
  dispatch({ type: "engine-event", event: snapshotEvent(2, sampleSnapshot()) });

  const items = trayMenuModel();
  const realCommands = items
    .filter((item) => item.type === "item" && !item.disabled)
    .map((item) => (item.type === "item" ? item.command : undefined));

  expect(realCommands).toEqual([
    "open",
    "pauseSyncing",
    "openSyncFolder",
    "openPreferences",
    "quit",
  ]);
});

test("tray sync commands use the current generation and effective root", () => {
  dispatch({ type: "engine-event", event: startingEvent(2, 1) });
  dispatch({
    type: "engine-event",
    event: snapshotEvent(2, sampleSnapshot(), 2),
  });
  dispatch({ type: "preferences/root", root: "/tmp/pds-test-root" });

  const bridge = createFakeEngineBridge();
  pauseSyncing(bridge);
  expect(bridge.commands).toContainEqual({ name: "pause", generation: 2 });

  const opened: string[] = [];
  openSyncFolder({
    openSyncFolder: (path) => {
      opened.push(path);
    },
  });
  expect(opened).toEqual(["/tmp/pds-test-root"]);
});
