import { expect, open, test } from "nsh/test";
import {
  DEFAULT_ROOT_LOCKED_MESSAGE,
  validateFolderPath,
} from "./folder-validation";

const openSettings = () => open("./test-fixture.tsx", { platform: "linux" });

test("folder validation trims input and honors a locked root", () => {
  expect(validateFolderPath("  /tmp/sync  ")).toEqual({
    ok: true,
    root: "/tmp/sync",
  });
  expect(validateFolderPath("   ")).toEqual({
    ok: false,
    message: "Enter a valid folder path.",
  });
  expect(validateFolderPath("/tmp/sync", { locked: true })).toEqual({
    ok: false,
    message: DEFAULT_ROOT_LOCKED_MESSAGE,
  });
});

test("placeholders mode shows the cache text, presets, and mode request", async () => {
  const app = await openSettings();

  expect(app.texts()).toContain("On demand (recommended)");
  expect(app.texts()).toContain("Active");
  expect(app.texts()).toContain("Local cache");
  expect(app.texts()).toContain("5.0 GB used / 10.0 GB max");
  expect(app.texts()).toContain(
    "Files you open are stored locally up to this size; the least-used are cleaned automatically. Pinned files are never cleaned.",
  );

  await app.press("id:settings-cache-unlimited");
  expect(app.texts()).toContain("Events: cache:unlimited");

  await app.press("id:settings-cache-2gb");
  expect(app.texts()).toContain("Events: cache:unlimited, cache:2147483648");

  await app.press("id:settings-mode-mirror");
  expect(app.texts()).toContain(
    "Events: cache:unlimited, cache:2147483648, request-mode:mirror",
  );
});

test("mirror mode marks itself active and hides the cache block", async () => {
  const app = await openSettings();

  await app.press("id:scenario-mirror");
  expect(app.texts()).toContain("Mirror everything");
  expect(app.texts()).toContain("Active");
  expect(app.texts()).toContain(
    "Everything in this folder is mirrored to Proton Drive",
  );
  expect(app.shows("text:Local cache")).toBe(false);

  await app.press("id:settings-mode-placeholders");
  expect(app.texts()).toContain("Events: request-mode:placeholders");
});

test("an unknown status invents neither a mode nor cache usage", async () => {
  const app = await openSettings();

  await app.press("id:scenario-unknown");
  expect(app.texts()).toContain(
    "Waiting for the sync engine to report the current mode.",
  );
  expect(app.texts()).toContain(
    "Waiting for the sync engine to report the folder layout",
  );
  expect(app.shows("text:Active")).toBe(false);
  expect(app.shows("text:Local cache")).toBe(false);
  expect(app.enabled("id:settings-pause")).toBe(false);
  expect(app.enabled("id:settings-mode-mirror")).toBe(false);
  expect(app.enabled("id:settings-mode-placeholders")).toBe(false);
  expect(app.enabled("id:settings-sign-out")).toBe(false);
});

test("mode-switch and mount fallback notices use the MyGo copy", async () => {
  const switching = await openSettings();

  await switching.press("id:scenario-mode-progress");
  expect(switching.texts()).toContain("Switching sync mode…");
  expect(switching.texts()).toContain(
    "The sync engine is restarting with your new setting. This notice clears when the new mode is active.",
  );

  const mount = await openSettings();
  await mount.press("id:scenario-mount-error");
  expect(mount.texts()).toContain("On-demand view unavailable this session");
  expect(mount.texts()).toContain(
    "The placeholder filesystem could not be mounted (/dev/fuse is unavailable). Files are being materialized in the sync folder instead; the on-demand view returns next time the app starts.",
  );
});

test("start-at-login toggles and surfaces its error", async () => {
  const app = await openSettings();

  await app.press("id:settings-autostart");
  expect(app.texts()).toContain("Events: autostart:false");

  const errored = await openSettings();
  await errored.press("id:scenario-autostart-error");
  expect(errored.texts()).toContain(
    "Could not update the login entry: permission denied",
  );
});

test("sign-out confirmation reports confirm and cancel", async () => {
  const app = await openSettings();

  await app.press("id:scenario-sign-out-confirm");
  expect(app.texts()).toContain("Sign out of a@b.c?");
  expect(app.texts()).toContain(
    "Sync will stop and the saved session will be deleted. Files on disk are kept, and you can sign back in at any time.",
  );

  await app.press("id:settings-sign-out-confirm");
  expect(app.texts()).toContain("Events: confirm-signout");

  await app.press("id:settings-sign-out-cancel");
  expect(app.texts()).toContain("Events: confirm-signout, cancel-signout");
});

test("sign-out progress and error paths are shown", async () => {
  const progress = await openSettings();

  await progress.press("id:scenario-sign-out-progress");
  expect(progress.texts()).toContain("Signing out…");
  expect(progress.shows("id:settings-sign-out-confirm")).toBe(false);

  const error = await openSettings();
  await error.press("id:scenario-sign-out-error");
  expect(error.texts()).toContain("Could not sign out: Network unavailable.");
});

test("mode dialogs show target-specific copy and report actions", async () => {
  const mirror = await openSettings();

  await mirror.press("id:scenario-mode-mirror");
  expect(mirror.texts()).toContain("Download everything to this folder?");
  expect(mirror.texts()).toContain(
    "Switching to mirror materializes every file in your sync folder. Files already on disk are kept; the rest download from Drive once. Your Drive is never deleted.",
  );
  await mirror.press("id:settings-mode-confirm");
  expect(mirror.texts()).toContain("Events: confirm-mode");
  await mirror.press("id:settings-mode-cancel");
  expect(mirror.texts()).toContain("Events: confirm-mode, cancel-mode");

  const placeholders = await openSettings();
  await placeholders.press("id:scenario-mode-placeholders");
  expect(placeholders.texts()).toContain("Switch to on-demand placeholders?");
  expect(placeholders.texts()).toContain(
    "Files in your sync folder become placeholders at ~0 bytes. Content stays on Drive; opening a file fetches it on demand and the local cache is capped (LRU eviction). Nothing is deleted from Drive.",
  );
});

test("mode progress and error paths are shown", async () => {
  const progress = await openSettings();

  await progress.press("id:scenario-mode-progress");
  expect(progress.texts()).toContain("Switching…");
  expect(progress.shows("id:settings-mode-confirm")).toBe(false);

  const error = await openSettings();
  await error.press("id:scenario-mode-error");
  expect(error.texts()).toContain(
    "Could not switch mode: The engine refused the restart.",
  );
});

test("folder dialog validates, saves a new root, and cancels", async () => {
  const app = await openSettings();

  await app.press("id:settings-change-folder");
  expect(app.texts()).toContain("Change sync folder");
  expect(app.value("id:settings-folder-input")).toBe("/home/me/ProtonDrive");

  await app.clear("id:settings-folder-input");
  await app.press("id:settings-folder-save");
  expect(app.texts()).toContain("Enter a valid folder path.");
  expect(app.texts()).toContain("Events: none");

  await app.type("id:settings-folder-input", "/home/me/NextDrive");
  await app.press("id:settings-folder-save");
  expect(app.texts()).toContain("Events: save-folder:/home/me/NextDrive");
  expect(app.shows("text:Change sync folder")).toBe(false);

  await app.press("id:settings-change-folder");
  await app.press("id:settings-folder-cancel");
  expect(app.texts()).toContain(
    "Events: save-folder:/home/me/NextDrive, cancel-folder",
  );
  expect(app.shows("text:Change sync folder")).toBe(false);
});

test("folder progress, save errors, and a locked root are honored", async () => {
  const progress = await openSettings();

  await progress.press("id:scenario-folder-progress");
  expect(progress.texts()).toContain(
    "Restarting the sync engine in the new folder…",
  );
  expect(progress.shows("id:settings-folder-save")).toBe(false);

  const error = await openSettings();
  await error.press("id:scenario-folder-error");
  expect(error.texts()).toContain(
    "Could not create that folder: Permission denied.",
  );
  expect(error.value("id:settings-folder-input")).toBe("/home/me/NextDrive");

  const locked = await openSettings();
  await locked.press("id:scenario-locked");
  expect(locked.texts()).toContain(DEFAULT_ROOT_LOCKED_MESSAGE);
  expect(locked.enabled("id:settings-change-folder")).toBe(false);
});

test("open folder, pause, and quit report their intents", async () => {
  const app = await openSettings();

  await app.press("id:settings-open-folder");
  expect(app.texts()).toContain("Events: open-folder");

  await app.press("id:settings-pause");
  expect(app.texts()).toContain("Events: open-folder, pause");

  await app.press("id:settings-quit");
  expect(app.texts()).toContain("Events: open-folder, pause, quit");
});
