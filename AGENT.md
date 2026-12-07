# AGENT.md — Working notes for coding agents

## What this project is

A **Linux** desktop app that syncs Proton Drive into a local folder. **Read `SPEC.md` first** — it is the source of truth for features, architecture, and milestones. macOS and Windows support was dropped in v0.2; do not reintroduce platform-conditional code without asking.

## Tech stack

- **Host UI shell:** NSH 0.7.2 — `app/` is the production TSX desktop shell (Overview/Activity/Conflicts/Settings, login, tray, autostart, single instance)
- **Native bridge:** Rust — `ext/pds-native/` (NSH native adapter: engine supervision, Unix-socket transport, typed commands/events, first-launch flags, XDG compatibility, FUSE-aware folder opening)
- **Sync engine:** Rust `engine-rs/` (`pds-engine`) is feature-complete, independently code-accepted, and the **only** engine. It is a child process behind a JSON-line Unix socket and owns the Node sidecar
- **Drive SDK sidecar:** Node.js + official [`ProtonDriveApps/sdk`](https://github.com/ProtonDriveApps/sdk) (TypeScript client module), spawned as a child process, JSON-RPC over stdio
- **VFS:** FUSE via `fuser` (`engine-rs/src/vfs/`)
- **State:** SQLite

R8 removed `mygo-shell/`, `engine-go/`, and every Go toolchain/build/test/package/rollback path. The NSH shell, `pds-native`, `pds-engine`, and the Node sidecar are the complete stack. The old Rust sync-engine workspace (`crates/` + the root `Cargo.toml`) was removed after the 2026 Go port; `engine-rs/` is a new standalone Rust sync engine crate, not that removed workspace. The small `ext/pds-native/` Rust crate is the NSH bridge, not a sync engine — do not put sync, SQLite, FUSE, or sidecar-ownership logic there. Historical research and screenshots may name the removed shells/engines; mark them historical and never use them as current build instructions.

## Hard rules (non-negotiable)

1. **Conservative deletes.** Remote deletes are always Trash (never permanent), only for nodes previously confirmed synced in SQLite, and subject to the mass-deletion guard (SPEC.md F3). An empty local folder must never wipe the Drive.
2. **Proton compliance.** Event-based sync only (no polling, no recursive tree scans). Set an honest `x-pm-appversion` header in the `external-drive-{name}@{semver}-{channel}` format. No Proton branding. Login UI must show: *"This is a third-party application not officially supported by Proton."*
3. **All Drive API traffic goes through the Node sidecar.** Never call Proton endpoints from either engine directly — the sidecar isolates SDK churn and the upcoming 2026/27 crypto migration.
4. **Keep-both on conflicts** — never silently overwrite in either direction.
5. **Never evict** pinned, dirty (un-uploaded), or open files from the local cache.

## Current status

- [x] Product specification written (`SPEC.md`, v0.2 Linux-only)
- [x] M0 — Spike: **PASSED 2026-10-23** against a real account — fork auth, key unlock, SDK bootstrap, list, upload, verified download, trash, event cursor (FastForward). Go decision confirmed.
- [x] M1 — Headless sync engine: **PASSED live E2E 2026-10-24** (scratch account) — F1–F4, F6, F7 all verified against real Proton Drive. 54/54 Rust tests, sidecar smoke + event-loop tests green. E2E bugs found & fixed: telemetry-on-stdout, F7 stale-base race (server 409 → parked → event-path keep-both), guard cascade, CLI per-root resolution, event-stream polling (sidecar now polls /events/{cursor} every ~30s).
- [x] M2 — GPUI shell: **done 2026-10-24** (tray app). **Rewritten 2026-10-29** as a single-window Linux desktop app (sidebar + Overview/Activity/Conflicts/Settings, login screen, sign-out modal) when macOS support was dropped; `gpui-tray` removed.
- [x] M3.1 — FUSE placeholders: **done 2026-10-29** — `pds mount` with on-demand hydration; engine placeholder mode (`placeholders: true` → VFS store, backing dir `.pds-vfs-backing/`, no materialization); real-kernel E2E in the VM (3 MB file read through the mount).
- [x] M3.2 — FUSE write-through: **done 2026-10-29** — `create`→upload on close, `mkdir`/`unlink`/`rmdir` mirror remotely; store write-queues drained by the engine main loop (reuses F7/retry/pause machinery); write overlay + `reconcile_overlay` keep pre-upload files visible without double-listing; snapshot-backed files stay RO (revision writes = M3.3). E2E covers create→upload→read-back→mkdir→nested upload→unlink→trash. Pins + LRU eviction next (same milestone).
- [x] M3.2 — FUSE write-through + pins + LRU eviction: **done 2026-10-29** — write-through (see previous entry); `pds pin/unpin <folder> <path>` via the control socket (folders recursive, immediate hydration); LRU eviction (`EngineConfig::eviction_cap`, default 10 GiB in `pds mount`) on the engine idle path — skips pinned/dirty/open/just-hydrated files, publishes the snapshot so placeholders reappear. Tests: store LRU/open-handle unit tests + two engine eviction tests + full FUSE E2E. Revision writes = M3.3.
- [x] M3.3 — FUSE revision writes: **done 2026-10-29** — snapshot-backed files open RW (open waits bounded for hydration, fd on the backing file); `release`/`fsync` upload the revision preserving `node_uid` (F7 `check_remote_head` still guards stale heads); `O_TRUNC` = `setattr(size, fh)` (fuser never negotiates `ATOMIC_O_TRUNC`) → marks the handle dirty, upload deferred to `release` so `open(O_TRUNC)`→write→close is ONE upload, no empty intermediate; bare `truncate(2)` queues via `record_write`. Prerequisite bug fixed: the watcher/initial scan did not exclude `.pds-vfs-backing/`, so hydration/eviction/revision events re-entered the pipeline as phantom uploads/deletes — `is_internal_path()` now guards all three filter sites (+ regression tests). Revision-handle bookkeeping: open-handle tracked (evict-protected), `write`/`fsync`/`release` use the handle's authoritative `rel`. E2E covers revision write (head bytes replaced, tail preserved, same node, one upload), `fs::write` O_TRUNC rewrite, and full M3.2 flow.
- [x] M3.4 — Desktop placeholder integration: **done 2026-10-30** — the app defaults NEW sync roots to placeholder mode and mounts the FUSE view **at the sync root** (`~/ProtonDrive` is the placeholder view). Key decisions: (1) all engine state (SQLite DB, VFS backing cache, `root` marker) lives under `$XDG_DATA_HOME/proton-drive-sync/roots/<hash>/` — OUTSIDE the root — because mounting over the root shadows everything under it and running the DB through FUSE would risk corruption; the then-Rust `crates/core/src/mode.rs` owned these paths (`engine_state_dir`, `root_key`). (2) The app **probes FUSE with a throwaway temp-dir mount BEFORE building the engine** — the engine consumes the sidecar's single notification stream, so a post-hoc mirror fallback would be deaf to remote events; probe failure downgrades the session to mirror (`MountUnavailable` notice in Settings). (3) The real mount goes up **only after `wait_for_watcher`** — the engine's first-run local scan and the layout conversion must see the real folder (the mount serves an empty tree until the first snapshot publish, which would hide every pre-existing local file). (4) Mode is a persisted per-root setting (`meta.sync_mode`, `$PDS_SYNC_MODE` override); Settings toggle → confirm modal → persist → restart the engine thread. Legacy in-root state DBs are adopted into the external dir (copy, original removed after success) and default to mirror so upgrades change nothing. (5) `convert_layout` (engine, runs in `Engine::new` when `backing_dir` is external): mirror→placeholders moves tracked files into the backing cache (hydrated, no re-download) AND adopts untracked leftovers as dirty pending-uploads (nothing stranded under the mount); placeholders→mirror moves hydrated content back; idempotent via a DIRECTION-AWARE `.layout-converted` marker (records which layout it produced — a ran-once marker would strand content on the second toggle), never deletes. (6) Placeholder-mode bug fixed while tracing content paths: F7 conflict renames and remote-name-collision renames wrote into the VISIBLE root instead of the backing dir — all content paths now flow through `content_dir()`. (7) Self-review hardening: `$PDS_SYNC_MODE` is session-only (never rewrites the persisted `sync_mode`); legacy in-root DBs are removed only after the adopted copy verifies as a readable SQLite DB; the app's mount gets an EMPTY `.pds` proxy dir (the fs's state-dir proxy would otherwise serve the live DB + backing cache inside the user-facing mount); the engine never unlinks visible paths in placeholder mode when the root is the mount (an unlink would round-trip through FUSE into a spurious store delete — placeholders vanish via snapshot refresh instead); e2e regression proves mounting over a non-empty root shadows leftovers and preserves every byte. Tests: mode unit tests (incl. env-session-only), `convert_layout` round-trips, `Engine::new` mode-resolution, external-backing adoption integration test, non-empty-root FUSE e2e; full `devenv test` green (Rust + sidecar) plus headless GUI smoke.
- [x] M3.5 — Configurable cache cap: **done 2026-10-30** — the placeholder backing-cache cap (until now hardwired to `EVICTION_CAP_DEFAULT`, 10 GiB) is user-configurable on three surfaces with precedence **`pds mount --cache-cap <SIZE>` > `$PDS_CACHE_CAP` (session-only, never rewrites the persisted value — same rule as `PDS_SYNC_MODE`) > the persisted per-root Settings choice > 10 GiB default**. `unlimited` (no eviction) is expressible on all three. Sizes parse as bytes with an optional binary `K`/`M`/`G`/`T` suffix (`parse_cache_cap`; `0`/`none`/`off`/`unlimited` → unlimited; invalid values are ignored with a warning, never silently disabling eviction). Persistence: meta key `cache_cap_bytes` (Unlimited stored as the literal `unlimited`; unset key = never configured → default). **Settings applies live**: `Command::SetEvictionCap(Option<u64>)` mutates the running engine's cap and runs an immediate `maybe_evict` pass when the new cap is already exceeded (no restart, unlike the mode toggle); `EngineStatus.cache_cap` feeds the Settings chips (2/5/10/25 GB + Unlimited on the Sync mode card, with a `$PDS_CACHE_CAP`-override notice). App engine build resolves env > persisted > default; `pds sync`/`pds mount` resolve the same way (mount additionally honoring the flag). Tests: parse/precedence/persistence unit tests, live `set_cache_cap` integration test (immediate eviction on shrink, no eviction after re-widening to unlimited); full `devenv test` green incl. real-kernel FUSE e2e.
- [x] M4 — Hardening: **done 2026-10-30** — (1) crash recovery: rows stuck `Uploading` from a previous run reset to Dirty at startup (re-uploaded through the full F7/retry machinery; vanished files tombstone pre-approved so the guard never trips on recovery); stale `*.pds-part` temps swept from both content roots. (2) Rate limits: `transfer.error` now carries `data.retryAfter` (sidecar + Rust decode) and the engine honors the server hint over the computed backoff; `retry_backoff` unit-tested. (3) Soak battery (`tests/soak.rs`): repeated simultaneous edits, remote-delete-vs-edit, remote burst convergence, conflict-copy churn — **found a real F7 hole**: `apply_remote_delete` trusted `sync_state` alone, so a local write inside the watcher debounce window was DESTROYED by a concurrent remote delete; now hashes on-disk content first (mirrors `apply_node_upsert`). (4) Test-flake root fix: `EngineHandle::wait_for_watcher` — fixtures synchronized on initial-sync completion, which can precede watcher attach, losing inotify events for immediate writes (the "rotating flake" across engine tests). (5) SDK rehearsal documented (`docs/sdk-upgrade-rehearsal.md`); current stack verified green (SDK 0.23.0, crypto 2.2.0 + openpgp patch, Node 22).
- [x] M5 — Background service, login start, tray: **done 2026-10-31**
- [x] MyGo migration Option B: **done 2026-11-05** — `crates/engine-headless/` is promoted to the production background sync service; `mygo-shell/` is a full MyGo-native UI replacement that replicates the GPUI Overview/Activity/Conflicts/Settings surface, tray, XDG autostart, single-instance lock, and `--minimized` start. The engine process loops across sign-out and sync-mode switches instead of exiting. The existing GPUI app, CLI, FUSE, and sidecar are untouched. See `docs/research/mygo-migration-poc.md`.
- [x] MyGo migration Phase 2 (engine → Go): **done 2026-11-08** — plan in `docs/research/go-engine-migration.md`; FUSE-on-Go validated with a real kernel mount (go-fuse v2.12.1); `engine-go/` speaks the socket protocol (`pds-engine-go` binary) and the Go engine reached parity with the then-current Rust engine. The old Rust workspace (`crates/`, `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`) was **removed**: at that milestone the tree was the Go engine + MyGo shell + Node sidecar, and `devenv test` was green with zero cargo references left. The later NSH shell migration and the new standalone `engine-rs/` crate are recorded below.
- [x] NSH shell migration: **implemented and packaged 2026-12-05** — `app/` (NSH 0.7.2 TSX) replaces the former MyGo dashboard; `ext/pds-native/` is the thin, generation-checked Rust bridge to the sync engine and the unchanged Node sidecar. At the migration gate the engine could still be Rust `pds-engine` or Go `pds-engine-go`; R8 later removed the Go option. The protocol gained additive `Hello`/`Snapshot` (authoritative auth/status/inbox/lifecycle, instance/sequence fencing) while legacy MyGo-era updates stay compatible. Packaging uses the Nix release-artifact model (pinned NSH tarball + `PDS_ARTIFACT` local override), Ubuntu 24.04 GTK4/WebKitGTK 6.0 staging, and a self-contained `/usr/lib/proton-drive-sync` tree. Real packaged Login/Overview smoke passed. At the migration gate the shell had 108 app tests; the current tree runs 180 passing + 1 skipped, alongside 72 passing native tests (1 ignored real-engine smoke). See `docs/research/nsh-migration.md` (historical migration record).
- [x] Rust engine (`engine-rs/`, `pds-engine`): **feature-complete, independently code-accepted, and the only engine** — same process/socket boundary the former Go engine used, same SQLite/layout/sidecar contract, mirror + placeholder engines, real-kernel FUSE, strict differential parity, and bidirectional placeholder rollback. R7's required battery was 83 testkit tests (`bun test testkit/test`); after R8 the harness keeps the Rust protocol/state/FUSE cases, while cross-engine differential cases are historical. See `docs/research/rust-engine-migration.md` and `engine-rs/README.md`.
- [x] R7 release acceptance: **accepted 2026-12-06** — independent code review ACCEPT, 83 required testkit tests, clean Ubuntu 24.04 package and installed-app acceptance, authenticated scratch-account upload/trash/sign-out, packaged bidirectional rollback, and portable static Rust and Go engines. The default flip was applied in the working tree: launcher, Nix `--set-default`, staging/install/check/smoke, CI/release assertions, and metadata defaulted to Rust `pds-engine`, with the Go engine as a one-release rollback until R8.
- [x] R8 cleanup: **complete 2026-12-06** — `mygo-shell/` and `engine-go/` are deleted; Go toolchain, module, build, test, package, CI, release, and rollback references are removed. The repository is NSH + Rust `pds-engine` + `pds-native` + Node sidecar only, with Linux x86_64 as the only target. `PDS_ENGINE_BIN` remains only a binary-path override for development/testing; there is no second engine to select.
- [ ] Tagged-release acceptance still pending — publish and pin the amd64 NSH artifact hash in `nix/release.nix`, then run the release workflow and smoke the published package without a repository checkout. Do not describe the project as production-ready before this passes.

The R6/R7 cross-engine differences (overlong remote paths, plain-read mode persistence, in-root backing directory, projection order) are **historical**; there is no Go engine to differ from anymore. They are retained in `SPEC.md` §10 and `docs/research/rust-engine-migration.md` as migration records, not current behavior.

## Linux development

The host Mac is not a build target — the NSH shell, native bridge, engine, and Node sidecar target **Linux x86_64 only**. CI and release builds use **Ubuntu 24.04**, because NSH needs GTK4 and WebKitGTK 6.0 (newer than Ubuntu 22.04's GTK 4.6). Build and test inside the pinned devenv on Linux x86_64:

```sh
ssh pds-linux@orb
cd /Users/christopher/Developer/proton-drive-sync   # repo is shared into the VM
devenv shell                                      # NSH 0.7.2, Bun, Rust, Node 22, GTK4/WebKitGTK6
bun install --frozen-lockfile
nsh check
nsh test
(cd ext/pds-native && cargo fmt --check && cargo test --all-targets)
(cd engine-rs && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked --all-targets)
(cd sidecar && npm ci --no-audit --no-fund && npm run typecheck && npm test)
bun test testkit/test
```

`devenv test` runs the same legs (Rust engine `fmt`/`clippy`/tests, sidecar typecheck/tests, the `bun test testkit/test` harness, `nsh check`, `nsh test`, native `cargo fmt --check` + `cargo check --all-targets`) in the pinned environment; install Nix/devenv once, then it matches CI. Kernel-FUSE tests need the host's setuid `fusermount3` (`fuse3`), which Nix cannot provide. Strict startup tests compare every payload and per-stream order while keeping independent Activity/Inbox/Status pump streams separate; do not introduce scheduler-dependent global-order assertions.

The NSH runner links GTK4 and loads WebKitGTK 6.0 and the tray library at runtime. Keep `gtk4`, `webkitgtk_6_0`, `glib`, `gdk-pixbuf`, `gsettings-desktop-schemas`, `libayatana-appindicator`, and the rest of `runtimeLibs` explicit in `nix/package.nix`, `nix/devshell.nix`, and `devenv.nix`; missing runtime libs fail before a window is created. Node.js >= 20 is a runtime requirement for the sidecar (devenv pins Node 22).

Build and run:

```sh
(cd engine-rs && cargo build --release --bin pds-engine)          # fast GNU dev build for tests
./scripts/build-engine-rs-musl.sh                                 # portable release engine (the only packaged engine)
nsh run .                                         # hot-reload dev host
nsh package --target linux -o .nsh/out .          # self-contained app tree
sudo packaging/linux/install.sh                   # or PREFIX=$HOME/.local …
```

`nsh run .` lets `pds-native` discover an engine from the repository tree; when `PDS_ENGINE_BIN` is unset, discovery looks for `engine-rs/target/{debug,release}/pds-engine` (the portable musl binary at `engine-rs/target/x86_64-unknown-linux-musl/release/pds-engine` is not in that list; select it explicitly with `PDS_ENGINE_BIN`). The engine finds the repository `sidecar/` through its discovery paths. For a packaged tree, the launcher sets `PDS_ENGINE_BIN`/`PDS_SIDECAR_DIR` to the siblings; it defaults `PDS_ENGINE_BIN` to the single `pds-engine` binary. `PDS_ENGINE_BIN` is now only a path override, not an engine-selection or rollback switch. `PDS_ARTIFACT` builds the Nix package from an unpublished local artifact (see `nix/release.nix`).

Notes:

- The repo may sit on a virtiofs share in the VM: **inotify events are unreliable there**, so the `notify`-based engine tests can flake under load (`cargo test` in `engine-rs/`). They pass on VM-native disk (copy the tree to `~/pds-src`).
- The NSH shell is a GTK4/WebKitGTK app, not a Go/MyGo frame. The former `ui.NewTester` screenshot workflow belonged to the removed MyGo shell and must not be used; run `nsh test` for headless assertions and capture packaged runtime screenshots for visual evidence (see `docs/screenshots/README.md` and `.opencode/skills/`).
- `mygo-shell/` and `engine-go/` are removed. Do not reintroduce a second shell or engine, Go toolchain steps, or a rollback path. Compatibility names that survive in code (for example the legacy engine socket variable) are upgrade shims, not evidence that Go is supported.

## Engine timing gotchas (Rust, carried over from the migration)

These invariants were learned before the Go port and were preserved through it; they now live in `engine-rs/` and its tests. Trust the current code, not old type names.

- **Tests must synchronize on the watcher, not initial sync.** A fixture that returns when initial-sync materializes files can beat the watcher attach (step 3 of `run()`); any file written immediately after is invisible to inotify. That was the "rotating flake" hitting a different engine test each run under VM load. Fix: `EngineHandle::wait_for_watcher` (Arc<AtomicBool> flipped right after `start_watcher`).
- **`apply_remote_delete` cannot trust `sync_state`** — a local write inside the 500 ms debounce window leaves the row `Synced` while the disk content is already new. Hash before deleting (same discipline as `apply_node_upsert`). Found by the soak battery.
- **Attempt counting races failure bookkeeping**: `upload_attempts` increments when the transfer STARTS; the backoff is scheduled when the `transfer.error` is processed. Tests that act between the two (e.g. resume clearing backoffs) must wait for the row to come back Dirty first.
- **Mass-delete guard tests must let the deletes land first.** The watcher's ~500 ms debounce can split a burst of removals into several batches under CI load; a guard-paused engine keeps recording tombstones but drains nothing, so a resume issued after the first batch approves only part of the set and the late ones legitimately re-trip the guard. Synchronize on "every delete accounted for" (`wait_for_deletes_accounted`: pending tombstones + trashed == total) before resuming — CI flake, 2026-10-31.

## Historical Rust-era fuser / FUSE gotchas (M3.1; old workspace removed 2026-11-08)

Kept as history only. Current FUSE code is `fuser` under `engine-rs/src/vfs/`; the former Go `go-fuse` implementation was removed in R8. Do not reintroduce the removed `crates/` workspace, the Go engine, or Rust VFS code from it.

- **A `Filesystem` method that never replies wedges the kernel caller** (not just that request): `read_dir` hangs with no error, no panic. Every path must consume `reply` exactly once.
- **A reply with the wrong data can fail silently at the mount level.** The M3.1 bug: `Tree::node("")` returned `None` for the root (`""` is not in `by_path`), so root `getattr` answered ENOENT; the kernel then failed *all* `read_dir` on the mountpoint with ENOENT while `mount | grep` still showed the fs present and `init`/`getattr` logs looked healthy. Test the root-inode path explicitly.
- **fuser 0.18 API**: trait methods take `&self` (not `&mut self`); `readdir` offset is `u64` (1 = "after entry 0"); `ReplyDirectory::add(ino, offset, kind, name)` returns `true` when the buffer is full; `ReplyStatfs::statfs` takes 8 args (blocks, bfree, bavail, files, ffree, bsize, namelen, frsize); errors are `fuser::Errno::ENOENT`-style constants; `Config` is `#[non_exhaustive]` — mutate `cfg.mount_options` after `Config::default()`, no struct literal.
- `editions = 2024`: `gen` is a reserved keyword — don't name struct fields or locals `gen`.
- Panic in a fuser session thread is swallowed (session thread dies, callers get ENOENT/EIO). Wrap suspect methods with `std::panic::catch_unwind` + `eprintln` when debugging; a custom panic hook also works.

## Historical Rust-era FUSE gotchas (M3.2)

- **Inodes the kernel holds must keep resolving.** After `create` replies with an overlay inode, the kernel caches that dentry (attr TTL). If the engine's snapshot then covers the path and the overlay drops its inode mapping, a later `open(overlay_ino)` fails ENOENT. Fix: overlay keeps a `ino → rel` alias (`retire`, not `remove`) so cached dentries resolve; only unlink drops the alias.
- **`write` trait signature (fuser 0.18)** takes 10 params: `_req, ino, fh, offset, data, WriteFlags, OpenFlags, Option<LockOwner>, reply` — easy to under-declare; the compiler error names the trait signature.
- **RW mounts need the flag dropped at the kernel level.** `MountOption::RO` blocks `open(O_CREAT)` before the fs code runs (fs-level EROFS is never asked). Mount RW and enforce per-file RO in `open`/`setattr` instead.
- **The test's tracing filter ignores RUST_LOG** when `with_env_filter("literal")` is hardcoded — read `RUST_LOG` with a fallback or VFS debug logs never show up in `cargo test -- --nocapture`.
- **No `FUSE_ATOMIC_O_TRUNC` (M3.3).** fuser's `INIT_FLAGS` is just `ASYNC_READ | BIG_WRITES`, so `open(O_TRUNC)` never truncates atomically — the kernel follows up with a separate `setattr(size, fh)` *after* `open`. Truncate handling must therefore cover `setattr` with a passed fh, and defer the upload to `release` or `open(O_TRUNC)`→write→close double-uploads (an empty intermediate revision first).
- **Mock default tree (M3.3 E2E).** `MockSidecar::new()` already seeds `hello.txt`; `remote_create_file("root", "hello.txt", …)` in a test creates a DUPLICATE node, and `find_uid` may resolve to the one the engine never touched. Check `child_names` for surprises before asserting on `file_content`.

## Historical Rust-era FUSE gotchas (M3.4 app wiring)

- **`listxattr` must choose the reply form from `size`.** `ReplyXattr::size`
  is only valid for the size query (`size == 0`). Answering a request that
  supplied a buffer with the size form makes the kernel fail the caller with
  EIO — symptom: `ls -l` errors on every entry while plain `ls` (names only)
  works.
- **Create the sync root before canonicalizing it.** `prepare_layout`
  canonicalized `~/ProtonDrive` first, so first launch on a fresh machine
  failed before the engine started. `create_dir_all` precedes the
  `canonicalize` now.

(The `Session::new`-without-`spawn()` freeze is covered by the upstream
`fix(app): serve the placeholder FUSE session` commit and its probe test.)

## Standing instructions from the user

- **Every PR must include screenshot/video proof.** Before opening or marking a PR ready, attach visual proof of the change: screenshots for UI changes, a screen recording for flows/interactions, or terminal output for CLI/engine work. If the change isn't visually verifiable, say so explicitly in the PR description.
- **Auto-approve subagent permission prompts** (user's directive, 2026-10-23): when Herdr subagents block on permission dialogs, approve them without asking, as long as the request is research/build-scoped and non-destructive.
- Research reports live in `docs/research/` — consult them before touching auth or SDK code.

## Sidecar gotchas (learned in M0)

- `@protontech/crypto` ships raw TypeScript → always run via `tsx`, tsconfig uses Bundler resolution + `allowImportingTsExtensions`.
- `Uint8Array` base64/hex polyfill must be the first import (`src/polyfill.ts`); types live in `src/types/uint8array-encoding.d.ts`.
- `openpgp/lightweight` has no Node export → patched via `patch-package` (see `sidecar/patches/`), applied by `postinstall`.
- SDK deep imports need the `dist/` prefix: `@protontech/drive-sdk/dist/cache`.
- Never run the spike repeatedly with wrong credentials — `/auth/*` is the most rate-limited/CAPTCHA-prone path in the API.
- **Password-SRP `POST /auth/v4` is rejected for `external-drive-*` clients** (422 code 2028 "This version of the app is no longer supported", observed 2026-10-23). The browser session-fork flow (`src/fork.ts`, same as Proton's own CLI and pdcli) is the primary auth path: no password handling, no CAPTCHA risk, key password arrives in the fork payload. SRP code in `src/auth.ts` is kept for reference behind `PDS_AUTH=srp`.
- Fork sign-in URL format: `https://account.proton.me/desktop/login?app=drive&pv=3#payload=0:{UserCode}:{base64-AES-key}:external-drive`; poll `GET /auth/v4/sessions/forks/{selector}` (422 = not ready).

## Repo layout

```
proton-drive-sync/
├── SPEC.md                 # Product spec — source of truth
├── AGENT.md                # This file
├── nsh.json / nsh.lock     # NSH 0.7.2 manifest, window/app metadata, pinned local deps
├── app/                    # Production TSX UI (NSH 0.7.2)
├── ext/pds-native/         # Thin Rust native bridge (engine host, socket, XDG, autostart)
├── engine-rs/              # Rust sync engine (pds-engine; the only engine)
├── sidecar/                # Node.js + official Proton Drive SDK
├── testkit/                # Rust protocol/state/FUSE/rollback harness
├── nix/                    # Flake package/devshell, NSH pin, release-artifact pins
├── packaging/linux/        # Launcher, staging, install script, desktop/appstream/icon
└── docs/                   # Research (historical where marked), screenshots, runbooks
```

The pre-Go-port Rust workspace (`crates/`) was removed in Phase 2 (2026-11-08), the Go engine and MyGo shell were removed in R8 (2026-12-06), and the remaining Rust is `ext/pds-native/` (NSH bridge) and `engine-rs/` (the standalone sync engine).

## Conventions

- Dev environment: `devenv.nix` (pinned by `devenv.lock`) is the source of truth for
  toolchains and native deps; CI runs `devenv test`. Add new libraries there, not as
  ad-hoc apt/brew installs. NSH is pinned in `nix/nsh.nix`, `nsh.json`, and the
  workflow env — `scripts/check-versions.sh` checks the pin.
- Shell: `nsh check` and `nsh test` clean; Biome is available for formatting/linting
  (`bun run lint`). Only `app/native.ts` may import `pds-native`.
- Native bridge: `cargo fmt --check` and `cargo check --all-targets` (or
  `cargo test --all-targets`) clean; keep sync/auth/FUSE/sidecar ownership in the
  engine process (`engine-rs/`), never in `pds-native`.
- Rust engine: `cargo fmt --check`, `cargo clippy --locked --all-targets -- -D warnings`,
  and `cargo test --locked --all-targets` clean in `engine-rs/`; the release gate
  adds the testkit battery and real-kernel FUSE on native disk.
  Release/staging binaries come from `scripts/build-engine-rs-musl.sh`
  (`x86_64-unknown-linux-musl`, static), never from the devenv GNU build: a
  `/nix/store` interpreter cannot execute after `dpkg -i` on a clean Ubuntu
  host. Keep normal GNU fmt/clippy/tests and the Nix `pds-engine` package
  semantics unchanged.
- Source comments: historical Go/MyGo comparisons may stay for migration context
  (for example "matches the former Go pump order"), but never describe Go as a
  present implementation, build target, or rollback. New comments should say
  "the former Go engine" or drop the comparison. Do not add `engine-go/`,
  `mygo-shell/`, `go.mod`, Go test/build steps, or any second-engine discovery.
- Sidecar: TypeScript, strict mode, ESM. SDK version pinned exactly in `package.json`.
- Commit messages: conventional commits (`feat:`, `fix:`, `chore:` …) — they
  drive the changelog (`cliff.toml`), so keep scopes meaningful.
- Releases: single product version (`version` in `sidecar/package.json`);
  `scripts/release.sh` mirrors it to the sidecar `APP_VERSION`,
  `engine-rs/Cargo.toml`/`Cargo.lock`, Nix derivations, `nsh.json`/`nsh.lock`, and
  `ext/pds-native`. Cut releases
  only via `scripts/release.sh <major|minor|patch>` — it bumps every version
  site, regenerates `CHANGELOG.md` (git-cliff), and opens a `release/vX.Y.Z` PR.
  `main` is protected: merge it by PR, never push the bump directly. After the
  merge, `.github/workflows/tag-release.yml` reads the new version, tags
  `vX.Y.Z`, and dispatches `.github/workflows/release.yml` (Ubuntu 24.04,
  amd64, tarball + deb + rpm); tags pushed by CI do not fire
  `push: tags`, hence the explicit dispatch. After publishing, `release.yml`
  verifies the amd64 tarball, updates `nix/release.nix` on a branch, opens its
  hash-pin PR, and dispatches CI explicitly. Merge that PR to complete the Nix
  release. `scripts/check-release-hash.sh` verifies the current published pin
  in CI, and `release.sh` requires the current release's pin to verify before
  allowing another bump. `scripts/check-versions.sh` runs
  in CI to catch drift. `actionlint` + `shellcheck` are in the devenv — run
  them after touching workflows or release scripts. Release smoke checks must
  test the `pds-engine` binary with its own `test -x`; passing multiple paths
  to one `test -x` is invalid.
- Packaging is the **Nix release-artifact model**: `nix/package.nix` installs
  the pinned NSH tarball (runner + `nsh/`) and adds the Nix-built Rust engine
  and the sidecar; `nix/release.nix` holds the
  URLs/hashes, and
  `PDS_ARTIFACT` overrides them for local builds. The release tree is
  self-contained under `/usr/lib/proton-drive-sync` with a
  `bin/proton-drive-sync` launcher; autostart points at that launcher via
  `PDS_AUTOSTART_EXE`. `packaging/linux/check-staging.sh` rejects Nix-store
  ELF interpreters/dependencies and requires the staged `pds-engine` to be
  static unless `PDS_ALLOW_NIX_STORE=1` is set for an intentional Nix-store
  tree. There is no alternative engine or rollback binary to stage.
- NSH release acceptance is not finished until the published amd64 artifact hash
  is pinned and the packaged app passes a clean-machine smoke run. Do not claim
  production readiness before then.
- When a milestone is completed, check it off above and note any spec deviations in `SPEC.md` §9.
