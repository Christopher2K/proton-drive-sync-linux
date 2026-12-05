import { expect, open, test } from "nsh/test";

test("overview shows status, stats, recent activity, and actions", async () => {
  const app = await open("./overview.test-fixture.tsx", { platform: "linux" });

  expect(app.texts()).toContain("Everything is up to date");
  expect(app.texts()).toContain("user@example.com");
  expect(app.texts()).toContain("Syncing");
  expect(app.texts()).toContain("Synced items");
  expect(app.texts()).toContain("42");
  expect(app.texts()).toContain("Pending uploads");
  expect(app.texts()).toContain("Documents/notes.txt");
  expect(app.shows("text:Too many deletes in a short window")).toBe(false);
  expect(app.shows("text:Conflicts and failed uploads")).toBe(false);

  await app.press("id:overview-pause");
  await app.press("id:overview-open-folder");
  await app.press("id:overview-view-activity");
  expect(app.texts()).toContain("Events: pause, open-folder, view-activity");
});

test("overview waits honestly before the first status", async () => {
  const app = await open("./overview.test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-waiting");
  expect(app.texts()).toContain("Waiting for the sync engine");
  expect(app.texts()).toContain("Collecting the first status snapshot…");
  expect(app.texts()).toContain("Starting…");
  expect(app.shows("text:Everything is up to date")).toBe(false);
  expect(app.accessibility("id:overview-pause")?.disabled).toBe(true);
});

test("overview shows the delete-guard banner and resume action", async () => {
  const app = await open("./overview.test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-guard");
  expect(app.texts()).toContain("Too many deletes in a short window");
  expect(app.texts()).toContain(
    "Syncing is paused to protect your Drive. Review the pending deletions, then resume to approve them.",
  );
  expect(app.texts()).toContain("Syncing paused by the delete guard");
  expect(app.texts()).toContain("Review and resume");
  expect(app.texts()).toContain("Delete guard");
  expect(app.texts()).toContain("120");

  await app.press("id:overview-pause");
  expect(app.texts()).toContain("Events: pause");
});

test("overview surfaces attention and opens the conflicts inbox", async () => {
  const app = await open("./overview.test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-attention");
  expect(app.texts()).toContain("Needs attention");
  expect(app.texts()).toContain("2 conflicts · 1 failed upload");
  expect(app.texts()).toContain("Review");

  await app.press("id:overview-review");
  expect(app.texts()).toContain("Events: attention");
});

test("overview shows an empty recent-activity state", async () => {
  const app = await open("./overview.test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-empty");
  expect(app.texts()).toContain("Everything is up to date");
  expect(app.texts()).toContain("No activity yet");
  expect(app.texts()).toContain(
    "Uploads, downloads, deletions, and conflicts will appear here.",
  );
});
