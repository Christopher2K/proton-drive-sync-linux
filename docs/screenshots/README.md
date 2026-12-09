# Screenshots

Canonical runtime screenshots live here. The top-level [README.md](../../README.md)
uses the NSH images below; keep the filenames stable so those links don't break.

## Current UI (NSH 0.7.2)

| File | What it shows |
|---|---|
| `nsh-shell-login-runtime.png` | Sign-in screen (no Proton session). |
| `nsh-shell-overview-runtime.png` | Overview: status, counters, attention items, recent activity. |
| `nsh-shell-version-footer.png` | Overview with the aligned application version and platform footer. |

## Feature verification (NSH test host)

| File | What it shows |
|---|---|
| `nsh-shell-pending-uploads-test.png` | Pending uploads with per-file Retry sync and Delete actions. |
| `nsh-shell-pending-delete-test.png` | Confirmation for deleting a pending local file while keeping its Drive copy. |

These two frames come from `app/app.test.tsx` under `nsh test --target linux`, using the fake native bridge and no real account or sync root.

## Historical: MyGo rollback shell (removed in R8)

These are from the former MyGo shell, which R8 removed together with the Go
engine and every rollback path. They are **not** the current UI and must not be
presented as current. They stay only as historical design records.

| File | What it shows |
|---|---|
| `mygo-shell-login-runtime.png` | MyGo sign-in screen. |
| `mygo-shell-overview-runtime.png` | MyGo Overview. |
| `mygo-shell-activity-runtime.png` | MyGo Activity: filterable event log. |
| `mygo-shell-conflicts-runtime.png` | MyGo Conflicts: keep-both copies and failed uploads. |
| `mygo-shell-settings-runtime.png` | MyGo Settings: account, sync mode, cache cap, sync folder. |
| `mygo-shell-runtime.png` | MyGo engine failure card. |

## How the NSH shots were made

Captured from the **packaged NSH release tree** (the staged
`lib/proton-drive-sync` runner + `nsh/` bundle + Rust `pds-engine` + vendored
sidecar) through its production entry point. The Login shot is the real login
surface with no Proton session. The Overview shot ran against an isolated fake
UI engine with demo account data (`demo@example.com`, demo counters) so no live
Proton account or real sync was involved. These are production-entry smoke
shots, not component-test snapshots.

The shell is GTK4/WebKitGTK 6.0; capture on a host with those libraries and a
working GTK renderer (these shots used Wayland; the Nix packaged smoke also
covered Broadway). Verify text and chrome actually rendered before committing —
a blank or textless frame is a capture failure, not a valid screenshot.
