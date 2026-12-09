import { expect, open, test } from "nsh/test";

test("reusable primitives keep caller styles last", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  expect(app.spanStyle("text:Caller typography").color).toMatch(/^#ff0000/i);
  expect(app.viewStyle("id:button-caller")?.backgroundColor).toMatch(
    /^#00ff00/i,
  );
  expect(app.viewStyle("id:card-caller")?.backgroundColor).toMatch(/^#0000ff/i);
  expect(app.viewStyle("id:banner-caller")?.backgroundColor).toMatch(
    /^#00ffff/i,
  );
  expect(app.viewStyle("id:pill-caller")?.backgroundColor).toMatch(/^#ff00ff/i);
  expect(app.viewStyle("id:dot-caller")?.backgroundColor).toMatch(/^#ff8800/i);
  expect(app.viewStyle("id:field-caller")?.backgroundColor).toMatch(
    /^#8800ff/i,
  );
  expect(app.viewStyle("id:empty-caller")?.backgroundColor).toMatch(
    /^#008800/i,
  );
});

test("card renders its optional header content", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  expect(app.texts()).toContain("Card title");
  expect(app.texts()).toContain("Card description");
  expect(app.texts()).toContain("Card body");
  expect(app.texts()).toContain("Ready");
});

test("button forwards rest props and merges caller hover styles", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  expect(app.accessibility("id:button-rest")).toMatchObject({
    role: "link",
    label: "Rest label",
  });

  expect(app.viewStyle("id:button-hover")?.backgroundColor).toMatch(
    /^#111111/i,
  );
  await app.hover("id:button-hover");
  expect(app.viewStyle("id:button-hover")?.backgroundColor).toMatch(
    /^#123456/i,
  );
});

test("reactive props update labels and styles in place", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  expect(app.texts()).toContain("Reactive one");
  expect(app.viewStyle("id:reactive")?.backgroundColor).toMatch(/^#224466/i);

  await app.press("id:advance");
  expect(app.texts()).toContain("Reactive two");

  await app.press("id:recolor");
  expect(app.viewStyle("id:reactive")?.backgroundColor).toMatch(/^#ff6600/i);
});

test("modal shows its content, caller style, and closes", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  expect(app.shows("text:Modal title")).toBe(false);

  await app.press("id:open-modal");
  await app.waitFor("text:Modal title");
  expect(app.texts()).toContain("Modal body");
  expect(app.texts()).toContain("Modal description");
  const root = app.layout("id:component-fixture");
  const dialog = app.layout("id:modal");
  if (!root || !dialog) throw new Error("modal layout is unavailable");
  expect(
    Math.abs(dialog.x + dialog.width / 2 - (root.x + root.width / 2)) < 0.01,
  ).toBe(true);
  expect(
    Math.abs(dialog.y + dialog.height / 2 - (root.y + root.height / 2)) < 0.01,
  ).toBe(true);

  await app.keyboard.press("escape");
  await app.waitFor("text:Modal title", { state: "gone" });
});
