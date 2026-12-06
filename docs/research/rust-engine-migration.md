# Rust engine migration and Go removal plan

**Status:** Rust engine cutover and R7 release acceptance independently accepted: aggregate `devenv test` green (83 required testkit tests), clean Ubuntu 24.04 package and installed-app acceptance, authenticated scratch-account upload/trash/sign-out, and packaged bidirectional rollback. The R7 default flip is applied in the working tree (Rust packaged default, Go one-release rollback). R8 removal and both rollback windows are pending; no production-ready claim until the actual tagged release passes acceptance.  
**Baseline:** `6ae78ce` — NSH shell migration  
**Target:** Linux x86_64 only. No arm64 work.  
**Goal:** replace the Go sync engine with Rust behind the unchanged process/socket boundary, keep Go as the packaged rollback engine during release acceptance, then remove all Go code and build/toolchain references, including the MyGo rollback shell, only after the rollback windows close.

## 1. Decision

Replace the engine **behind the existing process and socket boundary**:

```text
NSH TSX (`app/`)
  ↕ typed native calls + events
`pds-native` (`ext/pds-native/`, transport/supervision only)
  ↕ JSON lines over a Unix socket
`pds-engine` (`engine-rs/`, Rust child process)
  ↕ JSON-RPC over stdio
Node + official Proton SDK sidecar (`sidecar/`, unchanged)
```

Do not put the engine, SQLite, FUSE, or Node-sidecar ownership in `pds-native`
or the NSH process. The engine remains a child process so synchronization,
filesystem work, and shutdown cannot block the UI or break background operation.

The current Go implementation and its tests were the behavioral specification
for the port. Historical Rust at `4ad2ccf^` is a reference for structure, FUSE
plumbing, and JSON-RPC only. It predates current correctness fixes and must not
be restored as a unit.

## 1a. Current state (2026-12-06)

- `engine-rs/` is a standalone crate; its `pds-engine` binary implements the
  same child-process/control-socket contract, SQLite schema and layout,
  sidecar contract, mirror engine, placeholder engine, and FUSE surface as Go.
- The code cutover received an independent ACCEPT. The aggregate `devenv test`
  is green, including the 83-test testkit battery: differential scenarios,
  strict wire/Activity/startup parity, real-kernel FUSE, and bidirectional
  placeholder rollback.
- R6 staging exists: both binaries are built/staged and checked; Nix and the
  launcher use `--set-default`/an overridable `PDS_ENGINE_BIN`.
- R7 release acceptance received an independent ACCEPT: clean Ubuntu 24.04
  package and installed-app acceptance, authenticated scratch-account
  upload/trash/sign-out, packaged bidirectional rollback, and portable static
  Rust and Go engines.
- **The R7 default flip is applied in the working tree:** the packaged launcher,
  Nix wrapper, install/staging scripts, CI/release assertions, and metadata
  default to Rust `pds-engine`; the Go `pds-engine-go` binary stays staged for
  one release as the explicit rollback. The flip is not yet part of a tagged
  release.
- R8 and the MyGo/Go rollback windows remain pending. No production-readiness
  or release claim is implied until the actual tagged release passes acceptance.

## 2. Non-negotiable invariants

### Product and data safety

- Remote deletes are always Trash, never permanent.
- Only previously synced nodes propagate local deletion.
- The durable mass-deletion guard and explicit resume semantics stay intact.
- Conflicts keep both versions and never silently overwrite or reuse a name.
- Never evict pinned, dirty, write-pending, open, or just-hydrated content.
- Local writes win over late hydration; failed downloads never replace local
  content with empty or partial bytes.
- All Proton traffic stays in the Node sidecar.

### Compatibility during coexistence

- Same JSON-line commands and updates, including `Hello`/`Snapshot`.
- Same legacy omission/null behavior, machine values, Activity vocabulary, and
  decimal-string Snapshot counts/sequences.
- One process-scoped `instance`; monotonic process-scoped `seq`, including across
  sign-out and mode-switch session restarts.
- Same SQLite schema, migration order, WAL/busy timeout, event cursor, metadata,
  and per-root state directory.
- Same root-key algorithm and external layout:
  `$XDG_DATA_HOME/proton-drive-sync/roots/<key>/`.
- Same sidecar JSON-RPC and environment/discovery overrides.
- Same process lifecycle: sign-out and mode switch restart sessions internally;
  only quit/fatal failures terminate the process.
- No behavioral changes in `app/` and no sync logic added to `pds-native`.

### Deliberate cleanup decisions

- The new executable is named `pds-engine`; Go remains `pds-engine-go` during
  coexistence.
- Existing socket paths/environment names stay unchanged during migration.
- `PDS_ENGINE_BIN` selects the implementation. No UI toggle.
- Nix uses `--set-default PDS_ENGINE_BIN`, not `--set`, so rollback works.
- Production Rust startup fails loudly when the sidecar is unavailable. A stub
  engine is available only as an explicit test mode, not an accidental fallback.
- The Rust engine binds the control socket before starting the sidecar or doing
  auth, satisfying the adapter's three-second connection window.
- An advisory per-root lock prevents two engines with different sockets from
  opening the same SQLite/FUSE root.

## 3. Implemented codebase layout

Use one standalone crate. This avoids a root Cargo workspace conflict with the
NSH-generated workspace and keeps versioning/builds simple.

```text
engine-rs/
  Cargo.toml
  Cargo.lock
  src/
    main.rs                 # CLI and process startup only
    cli.rs                  # existing flags/env compatibility
    wire/
      mod.rs                # command/update DTOs
      snapshot.rs           # Snapshot sections and numeric representation
      golden.rs             # test helpers
    control/
      mod.rs                # Unix listener and command dispatch
      client.rs             # per-client bounded writer/readers
      snapshot_hub.rs       # instance/seq, authoritative folding, late failure
    runtime/
      mod.rs                # top-level process coordination
      auth.rs               # auth gate and browser fork flow
      session.rs            # sign-out/mode-switch restart loop
      pumps.rs              # Status/Inbox/Activity projection
    sidecar/
      mod.rs                # public client boundary
      jsonrpc.rs            # request correlation and notifications
      spawn.rs              # discovery, child lifecycle, process group
      mock.rs               # scripted test implementation
    domain/
      path.rs               # relative paths, reserved/temp names, path limits
      conflict.rs           # UTC keep-both names
      guard.rs              # sliding-window durable deletion guard
      retry.rs              # retry/backoff/error classification
      clock.rs              # deterministic test clock
    state/
      db.rs                 # SQLite connection/owner and schema
      migrations.rs         # exact additive migration order
      queries.rs            # nodes, tombstones, transfers, inbox, cursor
    layout/
      mod.rs                # XDG paths, root key, mode/cache precedence
      convert.rs            # legacy adoption and direction-aware conversion
    store/
      mod.rs                # Store public API and wake notification
      snapshot.rs           # VFS snapshot/content readiness
      queue.rs              # ordered work, rename merging, priority
      hydration.rs          # generation fencing and install/adopt decisions
      handles.rs            # open-handle and write-pending bookkeeping
      eviction.rs           # pin/dirty/open-safe LRU
    engine/
      mod.rs                # Engine owner, Handle, actor select loop
      bootstrap.rs          # root/bootstrap/recovery/readiness ordering
      initial_sync.rs       # remote enumeration and local-only scan
      watcher.rs            # notify watcher and 500 ms debounce
      local_upload.rs       # local create/edit/hash/upload path
      download.rs           # safe download/install/retry path
      remote_events.rs      # cursor, ancestors, upsert/delete, rename/rekey
      conflicts.rs          # keep-both selection and remote/local copies
      trash.rs              # tombstones, guard approval, drain ordering
      transfer.rs           # sidecar transfer correlation and pause/cancel
      placeholder.rs        # publish, pins, hydration, eviction
      write_through.rs      # VFS write upload and vanished-file grace
      store_drain.rs        # exact store-work priority and dispatch
    vfs/
      mod.rs                # fuser session boundary
      tree.rs               # stable inodes and path aliases
      overlay.rs            # write overlay and retirement/reconciliation
      handles.rs            # POSIX read/write/release/fsync semantics
      mount.rs              # preflight, probe, mount, unmount, stale recovery
  tests/
    protocol_golden.rs
    db_compat.rs
    sidecar_contract.rs
    differential.rs
    mirror.rs
    placeholder.rs
    fuse_kernel.rs
```

This is a module boundary, not a request to create many Cargo packages. Keep
workflow modules focused; do not recreate the historical 5,548-line `engine.rs`
or the current 2,751-line `sync.go` as one Rust file.

The implemented tree follows this boundary and adds `runtime/mirror.rs`,
`runtime/notifications.rs`, `engine/integration.rs`, `engine/kernel_tests.rs`,
and `vfs/fs.rs`. Shared wire/state fixtures live in `testkit/fixtures/` rather
than a `wire/golden.rs` module.

## 4. Runtime ownership model

- **One engine actor** owns synchronization state, retry scheduling, guard state,
  queue ordering, and DB writes. Commands use bounded channels and oneshot
  replies.
- **One DB owner/connection** preserves the current serialization rule. Blocking
  SQLite work runs off Tokio runtime workers, using a dedicated thread or an
  equivalent bounded blocking boundary.
- **One sidecar notification consumer** follows the runtime owner through login
  and engine sessions. Never fan out Drive events through a lossy broadcast.
- **FUSE runs on dedicated OS threads.** Callbacks communicate only with Store;
  they do not call the actor, access SQLite, or hold locks across async work.
- **The watcher** sends debounced batches into the actor. Store wake uses an
  async-friendly `Notify` rather than a polling/forwarder loop.
- **Blocking filesystem operations** such as hashing, recursive scans, layout
  conversion, and large renames use bounded blocking tasks.
- **No lock is held across `.await`.** Enable relevant Clippy lints and review
  all mutex/condvar boundaries.
- **Shutdown** uses one cancellation path for command and SIGINT/SIGTERM: stop
  actor and watcher, stop events, unmount, close/reap sidecar, flush `Exited`,
  remove the socket, and exit within the adapter's five-second window.

## 5. Compatibility surfaces

### Wire and control

Commands: `Hello`, `StartLogin`, `Pause`, `Resume`, `SignOut`, `SetCacheCap`,
`SetMode`, `Shutdown`. Accept the existing object shapes and indexed
compatibility spellings; do not reintroduce serde tuple-variant decoding bugs.

Snapshot rules are golden-tested:

- `Hello` responds only to the requesting client and does not advance `seq`.
- Every broadcast update carries `instance` and decimal-string `seq`.
- Snapshot is replace-only for auth/status/inbox/lifecycle.
- Status is null before the first real Status and after specified resets.
- `AuthRequired`, `AuthOk`, `SignedOut`, and `ModeSwitched` reset exactly the
  sections they reset in Go.
- Mount notices survive `EngineStarted`.
- Last `Failed` replays to late clients.
- Slow-client queues stay bounded and sequence gaps remain detectable.
- Legacy Status counts remain JSON numbers; Snapshot counts/bytes remain strings.

### State and layout

Use `rusqlite` with bundled SQLite and the current schema/PRAGMAs. Freeze schema
changes while Go rollback exists. Test both engines opening copies of each
other's state and resuming without re-downloading.

Preserve:

- Fixed migration order and non-clobbering row updates.
- Root key golden vectors.
- `sync_mode`, cache cap, root UID, initial sync, guard, and conversion metadata.
- External state adoption and direction-aware `.layout-converted` markers.
- Reserved names and exact temporary-file naming rules.
- CLI flag > `PDS_CACHE_CAP` > persisted > default precedence.
- `PDS_SYNC_MODE` as session-only override.

### Sidecar and process

- Spawn once per engine process and reuse across internal session restarts.
- Preserve `PDS_SIDECAR_CMD`, `--sidecar-cmd`, `PDS_SIDECAR_DIR`, executable
  sibling/share/XDG/repo discovery, cwd, and `node`/`npx tsx` selection.
- Keep the Node child in the engine's process group so adapter cleanup covers it.
- Close stdin, wait briefly, then kill and reap on shutdown.
- Sidecar notification EOF is a terminal engine error; the adapter may restart
  the engine process. Do not silently spawn a second sidecar in-process.
- Logs go to stderr as plain text; stdout is protocol-only.

### FUSE

Use `fuser` on Linux. Historical Rust can guide the plumbing, but current Go VFS
behavior is authoritative: stable inodes, overlay retirement, pending sizes,
open-handle identity, hydration fencing, revision writes, rename/unlink while
open, statfs, special-file refusal, and mount preflight/recovery.

Mount ordering remains:

1. Inspect/preflight the mountpoint.
2. Probe FUSE with a throwaway served mount before engine startup.
3. Prepare/convert layout.
4. Bootstrap/initial scan and attach the watcher.
5. Mount the real view only after watcher readiness.
6. Unmount before sign-out/mode-switch/process exit.

## 6. Differential verification harness

Build this before the sync port. While Go exists, it is the strongest protection
against subtle ordering regressions.

For each scripted scenario, run both engines against equivalent fresh fixture
roots and the same deterministic fake-sidecar script. Compare normalized:

- Socket updates and Snapshot state.
- Sidecar method/parameter ordering.
- Logical SQLite dump.
- Filesystem tree, content hashes, modes, and mtimes.
- Final event cursor, retry state, guard state, and Inbox.

Normalize instance IDs, sequences, timestamps, temp names, and randomized IDs.
Do not normalize away ordering differences or error precedence.

Initial scenarios:

- First run and restored session.
- Initial sync and local-only scan.
- Upload, download, revision, and interrupted transfer.
- Local delete, remote delete, guard trip, approval, and re-trip.
- Remote/local conflicts and conflict-copy churn.
- Rename, case-only rename, directory rename, overwrite rename.
- Pause/resume and sidecar outage.
- Crash/restart and durable recovery.
- Placeholder hydration, local mutation during hydration, pin, eviction,
  write-through, and mode conversion.

Run timing-sensitive batteries on native disk; the existing virtiofs/inotify
flake is not an acceptable differential oracle.

## 7. Implementation phases and gates

### R0 — Freeze contracts and build the harness

Deliver:

- Shared command/update/Snapshot, sidecar, schema, and root-key fixtures.
- Go tests and `pds-native` decoders consume the same fixtures.
- Differential scenario runner and normalized observation format.
- Advisory root lock design and tests; ideally add the same lock to Go during
  coexistence.
- Explicit binary-selection and rollback layout.

**Gate:** the current Go engine passes the harness reproducibly; all existing
Go/NSH/native tests pass; fixture changes require deliberate review.

### R1 — Rust process, wire, and control skeleton

Deliver:

- `engine-rs/` crate, CLI, logging, CI formatting/Clippy/tests.
- Socket bind before sidecar, single-instance probe, bounded clients.
- Commands, legacy updates, Snapshot hub, late failure, signal cleanup.
- Explicit test-only stub mode; no silent production stub fallback.

**Gate:** `pds-native` real-engine smoke passes with the Rust binary; NSH opens
against it; `Hello` works; SIGTERM and `Shutdown` leave no process/mount/socket.

### R2 — Sidecar and auth/runtime lifecycle

Deliver:

- JSON-RPC correlation, cancellation, notifications, and scripted mock.
- Sidecar spawn/discovery/reaping.
- Auth gate, browser login URL/code forwarding, login failure and cancellation.
- Sign-out and mode-switch runtime loop with correct in-process semantics.

**Gate:** sidecar contract tests and runtime tests pass; Node never survives
engine shutdown; Snapshot state matches goldens. Scratch-account
login/sign-out/sign-in is a named R6 packaged-acceptance check rather than a
routine implementation-loop test.

### R3 — State, layout, and mirror engine

Deliver:

- DB, migrations, queries, root paths, mode/cache resolution, conversion.
- Actor/bootstrap/recovery/watcher.
- Mirror initial sync, local upload, safe download, remote events, cursor,
  trash/guard, conflicts, renames, transfer pause/retry, crash recovery.
- Mirror differential scenarios and soak tests.

**Gate:** all current mirror engine behavior has ported or differential coverage;
live scratch-account mirror E2E passes; crash/recovery and event ordering pass;
Go and Rust roots are interchangeable.

### R4 — Store and placeholder engine

Deliver:

- Snapshot/store queues, hydration generations, open handles, LRU, pins.
- Publish/hydrate/evict/write-through and exact work priority.
- Placeholder conversion integration and differential scenarios.

**Gate:** store/placeholder tests, hydration-race tests, cache-cap live changes,
guard across mode switch, and placeholder soak all pass.

### R5 — VFS and real-kernel FUSE

Deliver:

- `fuser` filesystem and mount lifecycle.
- Overlay, handles, revision writes, metadata, special files, mount recovery.
- Full kernel battery on native disk with setuid `fusermount3`.

**Gate:** hydration, write-through, revision, `O_TRUNC`, `O_APPEND`, offset
writes, mmap, truncate-grow, rename-over-open, unlink-while-open, statfs,
hardlinks/special files, stale/live mount, SIGTERM unmount all pass.

### R6 — Packaged coexistence and opt-in

**Status: implemented and accepted.** Both binaries are staged, the
launcher/Nix selection uses `PDS_ENGINE_BIN`, and Nix uses `--set-default`.
The packaged default is now Rust under the applied R7 flip; Go remains the
explicit one-release rollback.

Deliver:

- Stage both `pds-engine` and `pds-engine-go` with independent executable/help
  checks.
- Build release/staging `pds-engine` as a static
  `x86_64-unknown-linux-musl` binary through
  `scripts/build-engine-rs-musl.sh`. A GNU build from the Nix devenv carries a
  `/nix/store/.../ld-linux-x86-64.so.2` interpreter and fails after
  `dpkg -i` on a clean Ubuntu host; the portable build fixes that R6 blocker
  without changing engine defaults or the Nix `pds-engine` package.
  `packaging/linux/check-staging.sh` rejects Nix-store/nonportable
  interpreters and dependencies and requires both engines to be static
  (`PDS_ALLOW_NIX_STORE=1` opts out for intentional Nix-store trees).
- Launcher/Nix `PDS_ENGINE_BIN` selection; Nix uses `--set-default`.
- Development docs/scripts set `PDS_ENGINE_BIN` explicitly; optionally add
  additive `pds-engine` discovery to `pds-native` with tests.
- Version synchronization for `engine-rs/Cargo.toml` and lockfile.

**Gate:** the unchanged NSH suite and both-engine testkit pass in the pinned
environment (covered by the accepted code cutover). Remaining release checks:
packaged opt-in works on clean Ubuntu 24.04 x86_64, and the Rust engine needs no
repository or Go development dependency at runtime.

### R7 — Rust default and rollback release

**Status: accepted; default flip applied in the working tree.** Independent
review accepted the 83-test battery, clean Ubuntu 24.04 package and
installed-app acceptance, authenticated scratch-account upload/trash/sign-out,
packaged bidirectional rollback, and portable static Rust and Go engines. This
tree defaults the packaged launcher, Nix wrapper, and release staging to Rust,
with Go kept for one release as the explicit rollback. The flip becomes
release-visible only with the next tagged release.

Deliver:

- Default packaged engine is Rust, with Go staged for one release. ✅
- Rollback drill in both directions on copies of the same root. ✅
- Full visual and scratch-account acceptance. ✅

**Gate:** no re-download or DB drift on rollback; Nix/tar/deb/rpm smoke passes;
clean-machine acceptance and visual proof are attached. The combined release
still needs the pending NSH tagged-release acceptance before any
production-ready claim. ✅ for R7 evidence.

### R8 — Remove MyGo and all Go

**Status: pending.** Both rollback windows are still open; no removal has
started.

Remove MyGo once its NSH rollback window and acceptance are complete:

- Delete `mygo-shell/` and its version sites.
- Keep legacy MyGo autostart migration for the promised upgrade window.
- Mark old screenshots/research historical; remove obsolete MyGo workflows.

Then remove the Go engine after the Rust rollback window:

- Delete `engine-go/`, `go.mod`, and `go.sum`.
- Remove `go_1_27`, Go test scripts, `setup-go`, Go build/cache steps, and
  `buildGoModule` from devenv, Nix, CI, and release workflows.
- Replace Nix engine packaging with `rustPlatform.buildRustPackage` and the
  `engine-rs` lockfile.
- Change the flake app export from `pds-engine-go` to `pds-engine`.
- Make staging/install/check scripts verify only `pds-engine`.
- Update AGENT.md, SPEC.md, README, protocol documentation, and migration status.

**Gate:** no Go toolchain/build references remain outside clearly historical
notes; `devenv test`, `nsh check`, `nsh test`, native/engine Cargo tests, Nix
checks, and full release staging pass; clean-machine smoke passes.

## 8. Dependencies

Rust dependencies (pinned in `engine-rs/Cargo.lock`):

- `tokio`: actor, Unix socket, process, timers, signals, bounded channels.
- `serde` / `serde_json`: wire and sidecar protocols.
- `rusqlite` with bundled SQLite.
- `notify` and a minimal debounce mechanism.
- `fuser` and `libc`.
- `sha1` and `chrono`.
- `getrandom` for process/instance identifiers.
- `thiserror` / `anyhow` at library/application boundaries.
- `tracing` or plain stderr logging, without ANSI/TTY assumptions.
- `tempfile` and test-only fixture utilities.

No Proton HTTP library, custom cryptography, or replacement for the Node SDK.

## 9. Main risks

1. **FUSE/POSIX parity:** use the complete kernel battery and historical Rust
   only as plumbing reference.
2. **Hydration supersession:** port current generation fencing and race tests;
   never port the older pre-hardening behavior.
3. **Protocol drift:** shared goldens and strict `pds-native` decode tests.
4. **Sidecar notification loss/cancellation:** single consumer and contract
   tests covering login and long-running transfers.
5. **DB rollback incompatibility:** schema freeze and bidirectional root tests.
6. **Duplicate engines:** app single instance plus per-root advisory lock.
7. **Stale mounts/orphan processes:** bind early, signal cleanup, process-group
   ownership, stale-mount recovery, and teardown assertions.
8. **Silent broken installations:** production sidecar failures are fatal and
   visible; test stubs are explicit.
9. **Scope creep:** no new sync/UI features while the migration is in progress.

## 10. Final definition of done

- Rust is the only engine implementation and MyGo/Go rollback windows are over.
- `engine-go/` and `mygo-shell/` are removed.
- No Go compiler, module, build, cache, test, or release reference remains except
  clearly marked historical documentation.
- The NSH UI and `pds-native` contracts remain stable.
- All protocol, differential, sidecar, mirror, placeholder, VFS, and kernel tests
  pass on supported Linux x86_64 hosts.
- Existing roots upgrade without re-download or loss of queued/guard/conflict
  state.
- No duplicate engine, orphan Node process, or stale FUSE mount remains after
  the tested lifecycle/crash matrix.
- Nix, tarball, deb, and rpm release paths pass clean-machine acceptance.

## 11. Known non-blocking engine differences (R6/R7 coexistence)

Recorded rather than hidden. None block code acceptance, and the rollback
drills do not rely on the differing probes:

- **Overlong remote paths:** Rust reports one `Skipped` activity and never
  transfers the path. Go's stat-based `remoteFilesNeedingDownload` silently
  drops `ENAMETOOLONG` (it is not `IsNotExist`), so Go leaves the node `synced`
  without that activity entry.
- **Plain-read mode persistence:** reading a hydrated placeholder after resume
  makes Go persist `nodes.mode` from the backing file; Rust leaves the column
  `NULL`. The rollback drills deliberately do not read after resume.
- **In-root backing directory:** in plain mirror mode Go materializes the
  in-root `.pds-vfs-backing` directory; Rust does not. Strict reserved-name
  fixtures pre-create both internal directories so this incidental difference
  is not mistaken for protocol drift.
- **Projection scheduling:** Activity and Inbox/Status come from independent
  pumps, so their relative order can vary under load. Strict startup tests
  compare those streams separately while asserting every payload, per-stream
  order, sidecar request, DB row, and filesystem entry exactly. Scheduler-
  dependent global ordering is not part of the compatibility contract.

## 12. Release-acceptance checklist (current)

- [x] Rust engine feature-complete and independently code-accepted.
- [x] Aggregate `devenv test` green, including the 83 required testkit tests.
- [x] Both engines staged and independently executable/help-checked.
- [x] Portable static-musl Rust engine for release/staging, with staging
  rejection of Nix-store interpreters/dependencies.
- [x] `PDS_ENGINE_BIN` selection; Nix uses `--set-default`; the packaged
  launcher and Nix wrapper now default to Rust.
- [x] R7 packaged default flip to Rust applied in the working tree (launcher,
  Nix, staging/install/check/smoke, CI/release assertions, metadata).
- [x] Packaged clean-machine smoke on Ubuntu 24.04 x86_64 without a checkout:
  the Ubuntu-built NSH runner and static engines passed staging/AppStream
  validation, tar/deb/rpm inspection, installed-engine smoke, and rendered
  installed-app launch in an isolated Xvfb desktop for Rust and Go rollback.
  After the R7 flip, the reinstalled deb also started `pds-engine` with no
  override and exited cleanly without a mount, process, or socket left behind.
- [x] Installed-app visual smoke: both engines show the signed-out Proton login
  view and shut down cleanly (`/tmp/opencode/pds-ubuntu2404/pds-{rust,go}.png`).
- [x] Interactive scratch-account authenticated and visual acceptance:
  upload/trash/sign-out passed against the scratch account.
- [x] Bidirectional packaged rollback drill on copies of the same root: the
  staged static Rust and Go engines passed all 8 mirror/placeholder resume and
  copied-root rollback tests with zero re-download and equal logical state.
- [ ] R8 MyGo/Go removal after both rollback windows.
