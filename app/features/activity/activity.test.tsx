import { expect, open, test } from "nsh/test";
import {
  activityFilterSignal,
  resetActivityFilter,
  setActivityFilter,
} from "./filter-state";

test("activity shows six filters with counts and switches rows", async () => {
  const app = await open("./activity.test-fixture.tsx", { platform: "linux" });

  expect(app.texts()).toContain("All 6");
  expect(app.texts()).toContain("Uploads 2");
  expect(app.texts()).toContain("Downloads 1");
  expect(app.texts()).toContain("Deletes 1");
  expect(app.texts()).toContain("Conflicts 1");
  expect(app.texts()).toContain("Problems 1");
  expect(app.texts()).toContain("6 events");
  expect(app.texts()).toContain("Uploads/first.txt");

  await app.press("id:activity-filter-uploads");
  expect(app.texts()).toContain("Events: filter:uploads");
  expect(app.texts()).toContain("2 events");
  expect(app.accessibility("id:activity-filter-uploads")?.selected).toBe(true);
  expect(app.texts()).toContain("Uploads/first.txt");
  expect(app.shows("text:Downloads/report.pdf")).toBe(false);

  await app.press("id:activity-filter-problems");
  expect(app.texts()).toContain("1 event");
  expect(app.texts()).toContain("Network/offline.txt");

  await app.press("id:activity-settings");
  expect(app.texts()).toContain(
    "Events: filter:uploads, filter:problems, settings",
  );
});

test("activity keeps a bounded list for long feeds", async () => {
  const app = await open("./activity.test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-long");
  expect(app.texts()).toContain("40 events");
  expect(app.texts()).toContain("folder/file-00.txt");
  expect(app.shows("text:folder/file-39.txt")).toBe(false);

  await app.scroll("id:activity-list", 5000);
  await app.waitFor("text:folder/file-39.txt");
});

test("activity shows an empty filtered list", async () => {
  const app = await open("./activity.test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-empty");
  expect(app.texts()).toContain("0 events");
  expect(app.texts()).toContain("Nothing here yet");
  expect(app.texts()).toContain(
    "Sync activity will show up as files move in either direction.",
  );
});

test("activity filter state persists outside the page", () => {
  resetActivityFilter();
  expect(activityFilterSignal()).toBe("all");

  setActivityFilter("problems");
  expect(activityFilterSignal()).toBe("problems");

  resetActivityFilter();
  expect(activityFilterSignal()).toBe("all");
});
