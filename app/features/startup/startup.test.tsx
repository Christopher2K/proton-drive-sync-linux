import { expect, open, test } from "nsh/test";

test("splash shows startup status and the Proton disclosure", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  expect(app.texts()).toContain("Proton Drive Sync");
  expect(app.texts()).toContain("Unofficial Linux client");
  expect(app.texts()).toContain("Starting the sync engine…");
  expect(app.texts()).toContain(
    "This is a third-party application not officially supported by Proton.",
  );
});

test("failure reports a scheduled retry and calls both actions", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-failure-retry");
  expect(app.texts()).toContain("Sync is stopped");
  expect(app.texts()).toContain("Engine exited unexpectedly.");
  expect(app.texts()).toContain(
    "Retrying automatically in 4s (attempt 2 of 5)…",
  );

  await app.press("Try again");
  expect(app.texts()).toContain("Events: retry");

  await app.press("Quit");
  expect(app.texts()).toContain("Events: retry, quit");
});

test("failure without an automatic retry offers only manual recovery", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-failure-manual");
  expect(app.shows("text:Try again")).toBe(true);
  expect(app.shows("text:Retrying automatically")).toBe(false);
  expect(app.shows("text:Automatic retries exhausted")).toBe(false);

  await app.press("Try again");
  expect(app.texts()).toContain("Events: retry");
});

test("failure reports a retry already starting", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-failure-now");
  expect(app.texts()).toContain("Retrying now (attempt 2 of 5)…");
  expect(app.shows("text:Quit")).toBe(false);
});

test("failure reports exhausted automatic retries", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-failure-exhausted");
  expect(app.texts()).toContain(
    "Automatic retries exhausted after 5 attempts. Use Try again to restart manually.",
  );

  await app.press("Try again");
  expect(app.texts()).toContain("Events: retry");
});

test("login idle starts the browser flow", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-login-idle");
  expect(app.texts()).toContain(
    "Sign in with your Proton account to start syncing. Your browser handles the sign-in — this app never sees your password.",
  );
  expect(app.texts()).toContain(
    "This is a third-party application not officially supported by Proton.",
  );

  await app.press("Sign in with Proton");
  expect(app.texts()).toContain("Events: sign-in");
});

test("login waiting explains the browser handoff", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-login-waiting");
  expect(app.texts()).toContain("Opening the Proton sign-in page…");
  expect(app.texts()).toContain(
    "If nothing happens, check that a browser is available.",
  );
});

test("login url shows the code, link, and reopens the page", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-login-url");
  expect(app.texts()).toContain(
    "Finish signing in in the browser window that just opened.",
  );
  expect(app.texts()).toContain("Verification code");
  expect(app.texts()).toContain("ABCD-EFGH");
  expect(app.texts()).toContain(
    "https://account.proton.me/desktop/login#payload=test",
  );
  expect(app.texts()).toContain("Waiting for sign-in…");

  await app.press("Open sign-in page again");
  expect(app.texts()).toContain("Events: open-url");
});

test("login failed reports the error and retries", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-login-failed");
  expect(app.texts()).toContain("Sign-in failed: The sign-in session expired.");

  await app.press("Try again");
  expect(app.texts()).toContain("Events: sign-in");
});

test("login updates reactively when its state prop changes", async () => {
  const app = await open("./test-fixture.tsx", { platform: "linux" });

  await app.press("id:scenario-login-reactive");
  expect(app.shows("text:Sign in with Proton")).toBe(true);

  await app.press("id:advance-login");
  expect(app.texts()).toContain("Opening the Proton sign-in page…");
  expect(app.shows("text:Sign in with Proton")).toBe(false);
});
