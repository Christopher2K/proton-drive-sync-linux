import { expect, open, test } from "nsh/test";

test("conflicts shows the clean empty state", async () => {
  const app = await open("./conflicts.test-fixture.tsx", {
    platform: "linux",
  });

  expect(app.texts()).toContain("Items that need your attention");
  expect(app.texts()).toContain("Everything is in sync");
  expect(app.texts()).toContain(
    "No conflicts or failed uploads. Keep-both copies and upload errors will show up here.",
  );
  expect(
    app.shows("text:The remote copy changed while a local edit was pending"),
  ).toBe(false);
  expect(
    app.shows("text:These files stay local until the next successful retry"),
  ).toBe(false);
});

test("conflicts lists parked conflicts and failed uploads", async () => {
  const app = await open("./conflicts.test-fixture.tsx", {
    platform: "linux",
  });

  await app.press("id:scenario-both");
  expect(app.texts()).toContain("Reports/Q3.xlsx");
  expect(app.texts()).toContain("Notes/todo.md");
  expect(app.texts()).toContain(
    "Kept both versions — the local copy will be renamed with a conflict suffix and uploaded separately.",
  );
  expect(app.texts()).toContain("Photos/big.png");
  expect(app.texts()).toContain("Quota exceeded");
});

test("conflicts can show only one section", async () => {
  const app = await open("./conflicts.test-fixture.tsx", {
    platform: "linux",
  });

  await app.press("id:scenario-conflicts");
  expect(app.texts()).toContain("Reports/Q3.xlsx");
  expect(app.shows("text:Failed uploads")).toBe(false);

  await app.press("id:scenario-errors");
  expect(app.texts()).toContain("Photos/big.png");
  expect(app.texts()).toContain("Upload failed without a reported reason.");
  expect(app.shows("text:Reports/Q3.xlsx")).toBe(false);
});
