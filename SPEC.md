# Proton Drive Sync — Product Specification (v0.2)

## 1. Product summary

A **Linux** desktop app that syncs a Proton Drive account into a local folder. Built as an **NSH 0.7.2 desktop shell** (`app/`, TSX) with a **thin Rust native adapter** (`ext/pds-native/`) driving the feature-complete, code-accepted Rust sync engine `pds-engine` (`engine-rs/`), which calls the **official Proton Drive TypeScript SDK** running in an embedded Node.js sidecar. (macOS and Windows were dropped in v0.2; the desktop app defaults to **on-demand placeholders** — the sync root is a FUSE view that hydrates on open — with a full materialized mirror available in Settings, see F5. R8 removed the former MyGo shell and Go engine; they exist only in historical research.)

## 2. Goals / non-goals

**Goals**

- G1: One Proton account, one sync root folder.
- G2: Files copied into the folder upload automatically.
- G3: Files deleted locally are trashed remotely — conservatively, never irreversibly.
- G4: Pause / resume sync at any time, resumable transfers.
- G5: On-demand placeholder files (M3): near-zero SSD usage until a file is opened or pinned.
- G6: Event-based remote change detection (mandated by Proton's usage guidelines — no polling or recursive scans).

**Non-goals (v1)**

- macOS support, multiple accounts, multiple sync roots, share-link management, file versioning UI, mobile.

## 3. Architecture

Three components:

| Component | Tech | Role |
|---|---|---|
| **Host app (UI + orchestrator)** | NSH 0.7.2 shell (`app/`, TSX) + `pds-native` (`ext/pds-native/`, Rust) | Single main window, drives the engine through a typed native bridge; tray/autostart/single-instance |
| **Sync engine** | Rust `engine-rs/` (`pds-engine`) | Owns state DB, sync engine, upload/download queues, VFS store, and the Node sidecar. `PDS_ENGINE_BIN` only overrides the binary path; there is no second engine. |
| **SDK sidecar** | Node.js + `ProtonDriveApps/sdk` (client module) | All Drive traffic: auth session, listing, up/download, trash, event stream |
| **VFS (M3 ✅)** | Rust `fuser` (`engine-rs/src/vfs/`) | Placeholder view of the remote tree — mounted at the sync root by the engine, or at a separate mountpoint by the shell; reads hydrate, writes queue uploads |

- **IPC:** TSX ↔ `pds-native` over generation-checked typed commands and subscribed events; `pds-native` ↔ engine over a JSON-line Unix socket (additive `Hello`/`Snapshot` on connect, plus legacy push updates); engine ↔ Node sidecar over JSON-RPC on stdio.
- **Engine implementation:** there is one engine, Rust `pds-engine`, feature-complete and independently code-accepted. It preserves the established process boundary, socket commands, SQLite schema/layout, sidecar contract, and safety invariants. R8 (2026-12-06) removed the former Go engine, the MyGo shell, and all Go toolchain/build/test/release/rollback paths; R7's 83-test testkit battery remains the historical acceptance record, and the current harness keeps the Rust protocol/state/FUSE cases. Linux x86_64 only.
- **State:** SQLite in the engine — node map (local path ↔ Drive node UID), pins, tombstones, transfer queue, eviction metadata, event cursor (resume token).
- **Auth:** The SDK *deliberately excludes* login. The sidecar implements Proton auth (browser session-fork; SRP kept behind `PDS_AUTH=srp`) against official endpoints, modeled on how first-party clients wire it. The session is a `0600` file (`session.json`) under `$XDG_DATA_HOME/proton-drive-sync/`. Login screen shows the mandated disclosure: *"This is a third-party application not officially supported by Proton."*

**Why the sidecar:** the official SDK is the only implementation guaranteed to track the **2026/27 cryptographic migration**. Upgrading the sidecar's npm dependency is our migration strategy — no client-side crypto to rewrite.

## 4. Feature specifications

### F1 — Initial setup

Login (browser session-fork, 2FA supported) → sync root (default `~/ProtonDrive`) → remote tree materializes → event cursor stored. **First-run rule: an empty local folder is never interpreted as "delete everything."**

**Reserved names:** `.pds` (engine state: SQLite DB, control socket) and `.pds-vfs-backing` (placeholder backing cache) at the sync root are engine-internal. The sync pipeline never uploads, trashes, or adopts them. If a user item uses either name it is left untouched and surfaced **once** as *Skipped* in Activity ("reserved engine-internal name"), never silently invisible.

### F2 — Upload on new/changed file

Filesystem watcher reports create/close-write → hash → upload via sidecar (SDK handles block splitting/encryption) → SQLite mapping updated. Debounce rapid writes; retry with exponential backoff; resumable block uploads for large files. **M4 ✅:** exponential schedule verified (`base·2ⁿ` capped at 5 min, unit-tested); a server `Retry-After` hint (rate-limit 1003 → `transfer.error.retryAfter`) is honored in place of the computed schedule; explicit resume drops pending backoffs ("try now"); a terminally errored node heals on a fresh local edit.

**Pending-item recovery:** the Overview lists every dirty upload by root-relative path. **Retry sync** clears that item's failure/backoff and uses the normal guarded upload pipeline without globally resuming sync. **Delete** requires confirmation, deletes the local file and pending row only, and never trashes the Drive copy (including a dirty revision with an existing remote UID). Placeholder deletion also discards overlay/open-write state so the item cannot be re-queued.

**Metadata fidelity (D6/D2):** the upload carries the file's own mtime (not the wall clock at upload time), and the local row records it. Downloads apply the remote mtime to the local file in both mirror and placeholder modes, including after eviction/rehydration. POSIX permission bits are persisted **locally only** (`nodes.mode`, owner-exec included) and reapplied on download/hydration; Drive's node metadata has no mode field, so mode is never sent remotely. A timestamp-only `setattr` updates SQLite and the VFS snapshot but deliberately does **not** queue a revision — the content hash is unchanged, so uploading would be pure metadata churn; the stored mtime rides along on the next real content edit instead of being lost.

### F3 — Trash on local delete (conservative)

1. Only propagate deletes for nodes **previously confirmed synced** (present in SQLite). Unknown/never-synced items deleted locally are simply removed locally.
2. Remote action is always **Trash** (recoverable in Proton Drive), never permanent delete.
3. **Mass-deletion guard:** >20 deletes or >25% of synced nodes within a short window → auto-pause + user confirmation dialog. The ratio limb is strict: one delete trips on a 2-node tree (1 > 0.5) but is allowed on a 4-node tree (1 > 1.0). The pause is **durable** (`meta.guard_paused`): a restart comes back guard-paused and requires the same explicit resume before any queued tombstone drains, so a fresh in-memory window can never quietly finish a blocked deletion wave.
4. Offline deletes are recorded as tombstones and applied on resume/reconnect — same guard applies.

### F4 — Pause / resume

Pause: freezes upload + download queues mid-transfer (block-level resume), stops event application (cursor kept), watcher keeps buffering changes. Resume: drains tombstones (with guard), then uploads, then applies pending remote events.

### F5 — On-demand placeholders (SSD bloat control; M3, desktop default)

- All remote items visible in the sync root at ~0 bytes locally.
- **Desktop app (M3.4 ✅ 2026-10-30):** placeholder mode is the **default for new sync roots**. The app mounts the FUSE view **at the sync root itself** (`~/ProtonDrive` *is* the placeholder view), so users find files where they expect them. The engine's state (SQLite DB, backing cache) lives under `$XDG_DATA_HOME/proton-drive-sync/roots/<hash>/`, outside the root — a directory cannot serve both its real contents and a mount over it, and running the DB through the mount would risk corruption. The mount goes up only after the engine's initial sync (the first-run local scan must see the real folder). If FUSE is unavailable the app falls back to a materialized session and says so in Settings. A **Settings → Sync mode** toggle switches between *On demand* and *Mirror* (confirm dialog; the engine restarts into the new mode). Mode is persisted per root in the DB's `meta` table (`sync_mode`); `$PDS_SYNC_MODE` overrides for one session; roots with a legacy (pre-0.3) in-root state DB default to mirror so upgrades change nothing for existing users.
- **Conversion:** switching modes moves existing content instead of re-transferring — mirror→placeholders moves every tracked file into the backing cache (hydrated, no download; untracked leftovers become dirty pending-uploads so nothing is stranded under the mount), placeholders→mirror moves hydrated files back into the root (never evicted content re-downloads via the normal materialization pass). Idempotent, crash-restartable, never deletes.
- **Hydration:** on file open (FUSE read), content is fetched on demand.
- **Write-through (M3.2 ✅ 2026-10-29):** files created through the mount upload on close (`release`/`fsync`); `mkdir`/`unlink`/`rmdir` mirror remotely (trash path). Backing content lives in `.pds-vfs-backing/`; uploads reuse the standard engine machinery (F7 collision check, retries, pause buffering). The mount itself is RW.
- **Revision writes (M3.3 ✅ 2026-10-29):** snapshot-backed files open RW through the mount; the open waits (bounded) for hydration, edits land on the backing file, and `release`/`fsync` upload the revision against the existing `node_uid` (F7 `check_remote_head` guards stale heads). `O_TRUNC` (e.g. a truncating open/write) works: the FUSE layer does not negotiate `ATOMIC_O_TRUNC`, so truncation arrives as `setattr(size, fh)` and defers to the open handle's `release` — one upload per write sequence, no empty intermediate. `truncate(2)` outside a handle queues the upload directly.
- **Pin/unpin (M3.2 ✅ 2026-10-29):** `pds pin <folder> <path>` marks the row pinned in the DB and hydrates it immediately; folder paths pin recursively. Pinned files are never evicted.
- **Eviction (M3.2 ✅ 2026-10-29):** LRU cache with a configurable size cap. Never evicts pinned, dirty (un-uploaded), or open files, nor the file that just hydrated. Runs on the engine's idle path after hydrations; the snapshot flips `content_ready` back so the placeholder reappears immediately. **Cap (M3.5 ✅ 2026-10-30):** configurable on three surfaces — a per-root persisted Settings choice (Settings → Sync mode → Local cache, presets 2/5/10/25 GB or Unlimited), `$PDS_CACHE_CAP` (session-only), and `pds mount --cache-cap <SIZE>` (one invocation) — with precedence flag > env > Settings > the 10 GiB default. Settings changes apply **live** via `Command::SetEvictionCap` (immediate eviction pass when the new cap is already exceeded); `unlimited` disables eviction on every surface.
- **POSIX semantics (✅ 2026-11-04):** open descriptors are authoritative. `mmap` reads work for hydrated files and hydrate placeholders on the faulting read; `O_APPEND`, offset writes (`pwrite`), truncate-grow, rename-over-open, and unlink-while-open all follow POSIX: an fd keeps the inode it opened even after its path is replaced or removed, while the path converges on the new content and uploads exactly one revision. `statvfs` reports the backing filesystem's real non-zero capacity (walking to an existing ancestor, then the state dir, then a synthetic 1 TiB), never zeros. Special files are never followed, opened, hashed, or uploaded: symlinks, FIFOs, sockets, and device nodes are skipped and surfaced once per path as `Skipped` in the activity feed. Hardlinks (`nlink > 1`) are ordinary regular files: each name uploads as an independent node and the link relationship is not preserved.

M3 progress (2026-10-29): placeholder mount, hydration, write-through, pins, LRU eviction, and in-place revision writes all work end-to-end (engine tests + real-kernel FUSE E2E in the VM). M3 is complete; M4/M5 and the NSH shell migration are recorded in the milestone log below.

### F6 — Remote → local reconciliation

Sidecar consumes the SDK event stream; host applies create/update/trash events to the local tree. Cursor persisted so restarts catch up without full scans.

### F7 — Conflicts

Keep-both: the losing version is renamed `name (conflict YYYY-MM-DD HHmm).ext`; no silent overwrites in either direction. The timestamp is generated in UTC so a DST fold or a backwards clock correction cannot reuse a name; dedup is existence-based, so conflict copies from older local-time builds remain valid and are never overwritten. If the stamped name (or `… (2)`, `… (3)`, …) is already taken by a user file or another conflict copy, the next free sibling is used — the search advances monotonically and never reuses or overwrites an existing path, including when the conflicting item's own name already looks like a conflict copy.

### F8 — Background service, start at login, tray (M5 ✅ 2026-10-31; NSH shell ✅ 2026-12-05)

The desktop app is the long-running sync service; there is no separate daemon.

- **Start at login:** an XDG autostart entry
  (`$XDG_CONFIG_HOME/autostart/proton-drive-sync.desktop`) launches the packaged
  launcher with `--minimized` after the graphical session comes up. The
  dashboard window is not opened: the process runs window-only (with a tray
  icon when a StatusNotifierItem host exists) and creates the window on first
  use (tray click, menu action, or a second launch). Systemd user units are not
  used: the tray needs the session and the FUSE mount must share the process
  lifetime. Installing the app does not create the entry; `Settings → Startup`
  toggles it, and a disabled entry (`Hidden=true` or
  `X-GNOME-Autostart-enabled=false`) is never silently re-enabled. `pds-native`
  migrates a legacy MyGo-era login entry on first launch for upgrade
  compatibility (the MyGo shell itself was removed in R8). `Exec=` preserves
  distribution wrappers via `PDS_AUTOSTART_EXE` so Nix/Node environment
  injection survives.
- **Tray icon:** NSH's StatusNotifierItem tray. The current icon is the app icon
  with a status tooltip; menu items are Open Dashboard, Pause/Resume, Open Sync
  Folder, Preferences…, Quit; primary activation opens the dashboard. Dynamic
  status-dot icons are a deferred enhancement, not current behavior.
- **Window lifecycle:** NSH runs in explicit-quit mode. A login start
  (`--minimized`) opens no dashboard window; it is created on first use.
  Closing the window hides it while sync continues. `Quit` (tray or Settings)
  stops the engine and its sidecar, then quits.
- **Single instance:** the NSH manifest enables single-instance locking before
  the app entry and engine start. A later launch asks the running instance to
  show its dashboard and exits, so two engines can never share one SQLite DB /
  FUSE mount.
- **No-tray limitation:** NSH 0.7.2 exposes no StatusNotifierItem host probe.
  Without a tray host the tray call fails and the app keeps running
  window-only; closing the window then leaves it running with no visible icon,
  so relaunching `proton-drive-sync` is the way back. GNOME needs the
  AppIndicator extension; bare compositors need a panel (waybar etc.). A
  graceful no-tray fallback is deferred.
- Explicitly **not** done: syncing while nobody is logged in (no system
  daemon), multiple instances, GNOME's built-in tray (it has none), broad
  keyboard shortcut/command-registry expansion, and dynamic tray status icons.

## 5. Compliance requirements (from Proton's SDK terms)

- `x-pm-appversion: external-drive-{name}@{semver}-{channel}` — honest, non-spoofed.
- Event-based sync only; SDK-grade caching, parallelism limits, exponential backoff.
- No Proton logos/branding; clearly unofficial; credential-prompt disclosure text.

## 6. UI outline (NSH, Linux)

One NSH main window: sidebar navigation (**Overview / Activity / Conflicts / Settings**) · account + engine-state badge · big pause/resume toggle · pending-upload paths with per-file retry and confirmed local-only delete · activity/event log · conflicts + failed-uploads inbox (from the state DB) · settings for the sync root, the **sync mode** (on-demand placeholders ⇄ mirror, with a confirm dialog and one-time layout notices), the local cache cap, and **start at login**. Browser-based sign-in with the mandated disclosure; sign-out confirmation modal. Controls are accessible and labelled; a broader keyboard shortcut/command-registry expansion is deliberately deferred.

A tray icon mirrors the engine state through its tooltip and menu: Open Dashboard / Pause-Resume / Open Sync Folder / Preferences / Quit (F8). Closing the window keeps the service running; the dashboard is one click away when a tray host exists (see the no-tray limitation in F8).

## 7. Milestones

- **M0 — Spike:** headless Node script proving auth + list/upload/download/trash + event stream via the SDK. *Go/no-go gate.* ✅ 2026-10-23.
- **M1 — Headless sync engine (CLI):** local folder ↔ Drive, F2/F3/F4/F7 with real files (no VFS yet), SQLite state. ✅ 2026-10-24 (live E2E).
- **M2 — GPUI desktop shell (Linux):** single-window app; login, overview, activity, conflicts, settings, sign-out. ✅ 2026-10-29 (rewritten from the v0.1 tray shell when the project went Linux-only).
- **M3 — Linux VFS:** FUSE mount, placeholders, hydration (M3.1 ✅ 2026-10-29), write-through + pins + LRU eviction (M3.2 ✅ 2026-10-29, E2E-proven in the VM), revision writes (M3.3 ✅ 2026-10-29), desktop integration: placeholder mode as the app default, mount at the sync root, external engine state, mode setting + safe conversion (M3.4 ✅ 2026-10-30).
- **M4 — Hardening:** conflict soak tests, backoff/rate-limit validation, SDK upgrade rehearsal (M4 ✅ 2026-10-30 — see `docs/sdk-upgrade-rehearsal.md`; soak found + fixed the F7 remote-delete race, crash-interrupted transfers now recover on startup).
- **M5 — Background service, login start, tray (F8):** ✅ 2026-10-31 — XDG autostart with a persisted toggle, StatusNotifierItem tray with status icon and actions, close-to-tray window lifecycle, single-instance socket, no-tray-host fallback. *(MyGo shell behavior at that milestone; current NSH behavior and limitations are in F8/M6.)*
- **M6 — NSH shell migration:** ✅ implementation and packaging 2026-12-05 — NSH 0.7.2 TSX shell (`app/`) + thin `pds-native` Rust bridge over the sync engine and Node sidecar; additive `Hello`/`Snapshot`; Nix release-artifact packaging with `PDS_ARTIFACT` override; Ubuntu 24.04 GTK4/WebKitGTK 6.0 staging; real packaged Login/Overview smoke. At that milestone the engine could still be Rust `pds-engine` or Go `pds-engine-go`; R8 removed Go. Tagged-release acceptance still pending: pin the published artifact hash and run the release workflow (R7's clean-machine package and installed-app acceptance already passed).
- **R6 — Packaged coexistence and opt-in (complete, historical):** both `pds-engine` (Rust) and `pds-engine-go` (Go) were staged and independently executable/help-checked; `PDS_ENGINE_BIN` selected the implementation. This coexistence record is retained for migration history; R8 removed the Go engine and the selection/rollback path.
- **R7 — Rust default and rollback release (accepted 2026-12-06, historical):** independent code review ACCEPT; the default flip; a bidirectional packaged rollback drill on copies of the same root (no re-download or DB drift); Nix/tar/deb/rpm smoke; clean Ubuntu 24.04 package and installed-app acceptance; authenticated scratch-account upload/trash/sign-out; portable static Rust and Go engines. The working tree defaulted the launcher, Nix wrapper, staging/install/check/smoke, CI/release assertions, and metadata to Rust, with `pds-engine-go` kept for one release as the explicit rollback until R8. Tagged-release acceptance is still pending; do not call the project production-ready before it passes.
- **R8 — Remove MyGo and Go (complete 2026-12-06):** deleted `mygo-shell/` and `engine-go/` and removed the Go toolchain, module, build, test, package, CI, release, and rollback references. The repository is NSH + Rust `pds-engine` + `pds-native` + Node sidecar only. Historical research, screenshots, and compatibility shims are explicitly marked; they are not build targets or supported paths.

## 8. Key risks

1. **Auth is DIY** — biggest unknown; de-risked in M0 (reference: first-party clients, `proton-sdk-rs2`).
2. **Crypto migration (end 2026/early 2027)** — mitigated by pinning to the official SDK and tracking releases.
3. **SDK interface churn** — isolate all SDK calls behind one sidecar module.
4. **NSH on Linux** — the shell needs GTK4/WebKitGTK 6.0 (Ubuntu 24.04 baseline), and GPU/WebKit rendering varies by distro; the packaged app must start (or degrade cleanly) under software rendering and pass packaged smoke tests on amd64 and a clean machine.

## 9. Open questions

- ~~FUSE mountpoint UX: M3.1 ships the **parallel mount** (`pds mount <folder> <mountpoint>`); whether to also bind-mount into the real root is deferred until desktop-app UX decides where users look for files.~~ **Resolved (M3.4):** the desktop app mounts the placeholder view **at the sync root** and keeps all engine state (SQLite, backing cache) in `$XDG_DATA_HOME/proton-drive-sync/roots/<hash>/` outside it; the parallel `pds mount` remains for CLI use.
- ~~FUSE write-through (M3.2): direct vs through-the-watcher~~ **Resolved (M3.2):** neither — the VFS queues writes in the engine↔VFS `Store` (`record_write`/`record_mkdir`/`record_delete`) and the engine's main loop drains them through the same upload/delete machinery the watcher uses (F7 precondition, retries, pause buffering). No watcher noise from the backing dir; no duplicate dedup logic in the FUSE layer.
- ~~Local name/path fidelity: how to treat case-only renames and names the filesystem cannot hold~~ **Resolved (TG-12/TG-14):** a case-only local rename reuses the node identity (filesystem inode pairing), so it mirrors as a rename instead of trash + re-upload. Folder depth is not artificially capped; the OS `PATH_MAX`/`NAME_MAX` are the boundary, and a remote path beyond them is surfaced once as a `Skipped` activity and left out of the mirror — no partial directory chain and no retry loop, while the rest of the sync continues. The Rust engine implements that report; the former Go engine's silent `ENAMETOOLONG` drop was a historical R6/R7 coexistence gap and no longer exists.
- Exact mass-deletion guard thresholds after real-world usage data.

## 10. Historical R6/R7 coexistence differences (Go engine removed in R8)

Retained as migration history only. The Go engine and the rollback path are gone,
so none of these is observable in the current tree:

- **Overlong remote paths:** Rust emits one `Skipped` activity and never transfers the path; the former Go engine dropped `ENAMETOOLONG` in `remoteFilesNeedingDownload` (not `IsNotExist`) and left the node `synced` without that activity.
- **Plain-read mode persistence:** reading a hydrated placeholder after resume made the former Go engine persist `nodes.mode` from the backing file; Rust leaves the column `NULL`.
- **In-root backing directory:** in plain mirror mode the former Go engine materialized the in-root `.pds-vfs-backing` directory; Rust does not. The strict reserved-name fixtures pre-create both internal directories.
- **Projection scheduling:** Activity and Inbox/Status are independent pumps, so their relative order can vary. Strict startup tests compare the streams separately while asserting every payload, per-stream order, sidecar request, DB row, and filesystem entry exactly; scheduler-dependent global ordering is not part of the compatibility contract.

## 11. R8 definition of done (complete 2026-12-06)

- [x] `mygo-shell/` and `engine-go/` are removed.
- [x] No Go compiler, module, build, cache, test, packaging, CI, release, or rollback path remains outside clearly marked historical notes.
- [x] The product stack is NSH TSX (`app/`) + Rust `pds-native` (`ext/pds-native/`) + Rust `pds-engine` (`engine-rs/`, the only engine) + Node sidecar (`sidecar/`), Linux x86_64 only.
- [x] Protocol, SQLite schema/layout, sidecar contract, and upgrade compatibility are unchanged for existing roots; `Hello`/`Snapshot` and legacy updates keep working.
- [x] Documentation separates current build/run/test/install instructions from historical Go/MyGo research and screenshots.
- [x] Focused tests and `nsh check`/`nsh test`/Cargo/sidecar/testkit checks remain the release gate; tagged-release acceptance is still the outstanding product gate.
