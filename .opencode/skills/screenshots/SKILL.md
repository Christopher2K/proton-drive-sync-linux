---
name: Screenshots
description: How to capture and show screenshots of the NSH app/desktop on this machine (Wayland/niri, grim) whenever a change needs visual verification
---

Take a real screenshot and embed it in the reply **every time** a UI change
should be shown or verified — never claim a visual fix without one. Never use
`browser.preview` or `html_preview` for native app work; they cannot show this
app.

For **interaction** (clicking, typing, state assertions) use `nsh test` instead
— see the headless-testing skill. Screenshots only verify rendering.

## Tool: grim (Wayland)

The machine runs niri on Wayland. `grim` is not on `$PATH`; resolve it fresh
each time (nix store paths are garbage-collected):

```sh
GRIM=$(ls /nix/store/*/bin/grim 2>/dev/null | head -1)
```

If empty, fetch it: `nix shell nixpkgs#grim` then use
`$(ls /nix/store/*/bin/grim | head -1)`.

## Capture — prefer per-window, never steal focus (IMPORTANT)

The user works in parallel; do NOT focus or raise the app window to
screenshot it — that yanks their view to the app. niri 26.04 can capture a
window by ID directly, **without focusing it**, wherever it sits:

```sh
export XDG_RUNTIME_DIR=/run/user/1000 NIRI_SOCKET=/run/user/1000/niri.wayland-1.1777.sock
# Find the window id (NSH test/dev instance: App ID "proton-drive-sync")
niri msg windows | grep -B4 '"proton-drive-sync"'
# Capture just that window; focus stays wherever the user left it
niri msg action screenshot-window --id <ID>
# Newest file lands in ~/Pictures/Screenshots/ — copy it to /tmp/opencode
cp "$(ls -t "$HOME/Pictures/Screenshots"/Screenshot*.png | head -1)" /tmp/opencode/shot-name.png
```

**Never use `niri msg action focus-window` for screenshots.** Only reach for
`grim` full-screen captures when the user has explicitly asked to see the
whole desktop — and say so before doing it.

## Capture (full screen, only when asked)

Full screen (verify `$WAYLAND_DISPLAY`/`XDG_RUNTIME_DIR` match the session the
app runs in — the test app runs with `XDG_RUNTIME_DIR=/run/user/1000`,
`WAYLAND_DISPLAY=wayland-1`):

```sh
WAYLAND_DISPLAY=wayland-1 XDG_RUNTIME_DIR=/run/user/1000 $GRIM /tmp/opencode/shot-name.png && echo OK
```

A single output:

```sh
OUT=$(nix shell nixpkgs#sway -c swaymsg -s <ipc-sock> -t get_outputs -r | grep -o '"name": "[^"]*"' | head -1 | cut -d'"' -f4)
WAYLAND_DISPLAY=wayland-1 XDG_RUNTIME_DIR=/run/user/1000 $GRIM -o "$OUT" /tmp/opencode/shot.png
```

(Sway's `swaymsg` works against niri's IPC only if an IPC socket env var is
set; the plain full-screen form is usually enough.)

## Show the result

Embed the PNG in the reply with its absolute path:

```markdown
![screenshot](/tmp/opencode/shot-name.png)
```

Then **read the image back yourself** (the `read` tool renders images) and
actually verify the claim before finishing — a screenshot that wasn't
inspected proves nothing. Compare against the reference design, not against
"looks plausible".

## Headless UI automation (BEST: nsh test, no display needed)

For **interacting** with the app (clicking buttons, typing, asserting UI
states) don't use a compositor at all. NSH ships a headless test host:

```tsx
import { expect, open, test } from "nsh/test";

const app = await open("./features/lifecycle/host-fixture.tsx", {
  platform: "linux",
  host: { params: {} },
});
await app.waitFor("id:nav-settings");
await app.press("id:nav-settings");
expect(app.texts()).toContain("Preferences");
```

Run `nsh test` (see the headless-testing skill). Headless runs draw nothing;
for a rendered test window use `nsh test --target linux`, which can save a real
GTK frame with `app.screenshot(path)`. Screenshots of the real app window still
matter when GTK/font/tray fidelity is the point.

## App-specific workflow (proton-drive-sync)

1. Build the engine if changes warrant it:
   `./scripts/build-engine-rs-musl.sh` (portable) or a local
   `cargo build --release --bin pds-engine` for tests.
2. Run an isolated instance. For the dev host:
   `PDS_SYNC_ROOT=/tmp/pds-user-test-root PDS_ENGINE_BIN="$PWD/engine-rs/target/release/pds-engine" nsh run .`
3. Use only the test instance and a scratch account at most. Never touch the
   user's production root (`~/ProtonDrive`), its engine process, or its
   installed app.
4. Wait for the window and the expected state; screenshot the window by ID
   (no focus — see above), read it, embed it.
5. For packaged smoke, use the staged launcher and its isolated
   `PDS_SYNC_ROOT`/`PDS_APP_DIR`; do not run an installed production instance.

## Dead ends (tested before the NSH migration, don't repeat)

- **Headless sway** (`WLR_BACKENDS=headless`): runs an app and grim screenshots
  work, but input injection (`swaymsg seat seat0 cursor …`, `wlrctl`,
  `wtype`) never reaches this app. Not usable for interaction.
- **agent-device MCP**: its Linux backend is X11-only (needs xdotool /
  AT-SPI; errors out on Wayland).
- **ydotool on the user's session**: injects at kernel level → lands on
  whatever the user has focused. Forbidden.
