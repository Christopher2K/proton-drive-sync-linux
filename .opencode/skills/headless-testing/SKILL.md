---
name: Headless UI testing
description: Drive the NSH TSX shell headlessly with nsh test — open the real app against a fake native bridge, click/type/assert, and take target-host screenshots; the former MyGo ui.NewTester workflow is gone
---

Interact with the production shell **without a display server and without
touching the user's session** using NSH's built-in test host. `nsh test` runs
each `*.test.tsx`/`*.test.ts` file that imports `nsh/test`, on an engine of its
own, and `nsh test --target linux` can render a real GTK window when needed.

The old MyGo `ui.NewTester` / `go test` workflow is **gone** with `mygo-shell/`
(removed in R8). Do not add Go tests or use the MyGo Tester.

## Run

```sh
nsh test                                  # all app tests, headless
nsh test app/app.test.tsx --filter "login" # one file / matching names
nsh check                                 # TSX type and contract checks
```

`devenv test` includes `nsh check` + `nsh test` alongside the Rust/native,
sidecar, and testkit suites. Use focused filters while iterating; use the full
suite before handoff.

## How the shell is opened

Tests mount the **real shell** with synchronous fake native modules. The
fixture lives at `app/features/lifecycle/host-fixture.tsx`; production still
imports `pds-native` only in `app/native.ts`. Example from `app/app.test.tsx`:

```tsx
import type { App } from "nsh/test";
import { expect, open, test } from "nsh/test";

const app = await open("./features/lifecycle/host-fixture.tsx", {
  platform: "linux",
  host: { params: { minimized: false, version: "0.6.4" } },
});

await app.waitFor("id:nav-overview");
expect(app.texts()).toContain("Overview");
await app.press("id:nav-settings");
await app.press("id:settings-autostart");
await app.waitUntil(() => /* fake bridge recorded the call */ true);
```

The fixture exposes fake engine/linux/startup/openUrl calls and pushes engine
events through NSH's host. Read
`app/features/lifecycle/host-fixture.tsx` and
`app/features/engine/fake-bridge.ts` before adding a new interaction.

## Selecting and acting

- `app.waitFor("id:…")` / `app.waitFor("text:…")` waits for the element.
- `app.press("id:…")` or `app.press("Visible label")` clicks it.
- `app.type("id:…", "…")` enters text in that field; `app.hover("id:…")` for
  hover styles.
- `app.texts()` returns every visible string — use it in failure messages.
- `app.waitUntil(() => condition)` is the only wait mechanism; never sleep.
- `app.enabled("id:…")` checks disabled state.
- `app.window("main").state()` reads `visible`, `focused`, and `bounds`;
  `main.pressClose()`, `app.reopen()`, `app.quitRequest()` cover lifecycle.
- `app.storage().records` is how the host fixture exposes recorded native
  calls to assertions.

Keep tests deterministic: drive state through the fake bridge rather than
waiting on real timers, and prefer `testID`s (`id:…`) over visible copy for
selectors unless the copy is the behavior under test.

## Screenshots and visual checks

Headless runs **draw nothing**, so `app.screenshot()` only produces pixels
under a real target host:

```sh
nsh test app/app.test.tsx --target linux --filter "overview"
```

Inside the test, `await app.screenshot("/tmp/opencode/overview.png")` saves the
window. The test host runs windows in the background by default; add
`--foreground` only when the run must behave like an active app. Screenshots
from `--target linux` are real GTK/WebKit frames; use them for visual proof.
For a packaged app rather than the test host, follow the screenshots skill
(no focus stealing; `niri msg action screenshot-window`).

## Boundaries and dead ends

- Never spawn the real engine, read/write real XDG state, or use a production
  sync root in a UI test; the fixture exists for exactly this reason.
- Do not use the removed `mygo-shell` or `pds-engine-go`; there is no Go test
  leg.
- `agent-device`'s Linux backend is X11-only and fails on Wayland. `ydotool`
  injects into whatever the user has focused — forbidden.
- Headless sway/wlrctl input was tested before the NSH migration and does not
  reach this app; don't repeat it. Use `nsh test` for interaction and
  `nsh test --target linux` for rendered checks.
