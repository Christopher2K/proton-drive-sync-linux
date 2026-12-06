# pds-engine

Standalone Rust sync engine for Proton Drive Sync (`engine-rs/`, binary
`pds-engine`). It implements the same child-process and JSON-line control-socket
contract as the Go engine (`engine-go/`, binary `pds-engine-go`) and owns
synchronization, SQLite state, FUSE, and the Node sidecar. `app/` and
`ext/pds-native/` remain the UI and transport/supervision boundary; the Node
sidecar remains the only Proton transport.

```text
NSH TSX (`app/`)
  ↕ typed native calls + events
`pds-native` (`ext/pds-native/`, transport/supervision only)
  ↕ JSON lines over a Unix socket
`pds-engine` (`engine-rs/`, this crate)
  ↕ JSON-RPC over stdio
Node + official Proton SDK sidecar (`sidecar/`, unchanged)
```

## Status

The Rust engine is **feature-complete and independently code-accepted**. It has
passed the required 83-test testkit battery: differential scenarios against Go,
strict wire/Activity/startup parity, real-kernel FUSE, and bidirectional
placeholder rollback. The aggregate `devenv test` run is green.

Release acceptance is recorded. **This crate is the packaged default**: the
R7 flip is applied in the working tree, while `pds-engine-go` stays staged for
one release as the explicit rollback. R7 evidence covers the independent code
review, the 83-test battery, clean Ubuntu 24.04 package and installed-app
acceptance, authenticated scratch-account upload/trash/sign-out, and packaged
bidirectional rollback. The R8 removal of MyGo/Go and the rollback windows are
still pending; nothing here is production-ready or a release announcement until
the actual tagged release passes acceptance.

## Behavior and compatibility

The Rust engine is a drop-in process implementation, not a new sync model:

- Same control commands (`Hello`, `StartLogin`, `Pause`, `Resume`, `SignOut`,
  `SetCacheCap`, `SetMode`, `Shutdown`) and the same legacy updates plus
  authoritative `Hello`/`Snapshot`.
- Same SQLite schema, migrations, WAL/busy timeout, event cursor, metadata, and
  per-root state directory (`$XDG_DATA_HOME/proton-drive-sync/roots/<key>/`).
- Same root-key algorithm and external layout, including legacy in-root DB
  adoption and direction-aware `.layout-converted` conversion.
- Same sidecar JSON-RPC, discovery overrides (`PDS_SIDECAR_DIR`,
  `PDS_SIDECAR_CMD`, `--sidecar-cmd`), process-group cleanup, and
  protocol-only stdout.
- Same safety rules: conservative Trash deletes, durable mass-deletion guard,
  keep-both conflicts, no eviction of pinned/dirty/open/just-hydrated content,
  and no Proton traffic outside the Node sidecar.

Implemented engine surfaces include mirror sync, local upload/download and
recovery, remote events and cursor, retries/backoff/rate limits, trash and
guard, conflicts and renames, placeholders and hydration, pins and LRU
eviction, write-through and revision writes, POSIX open-handle semantics,
`statvfs`, special-file refusal, and mode conversion. FUSE uses `fuser` and the
same mount ordering as Go: preflight, probe, layout preparation, bootstrap and
watcher readiness, then the real mount.

A process-lifetime advisory per-root lock rejects a second engine that shares a
root but uses a different socket. The control socket binds before the sidecar is
spawned, so `pds-native` can connect inside its three-second window. A
production sidecar failure is fatal; there is no silent stub fallback (the stub
is test-only).

## Build and test

Run inside the pinned devenv on Linux x86_64:

```sh
(cd engine-rs && cargo fmt --check)
(cd engine-rs && cargo clippy --locked --all-targets -- -D warnings)
(cd engine-rs && cargo test --locked --all-targets)

# Portable release/staging binary (static musl, no Nix-store dependencies)
./scripts/build-engine-rs-musl.sh
```

A plain `cargo build --release` is the fast GNU development build and is fine
for local runs and tests, but a Nix devenv binary carries a `/nix/store`
interpreter and cannot execute on a clean Ubuntu host after installation.
`scripts/build-engine-rs-musl.sh` builds
`engine-rs/target/x86_64-unknown-linux-musl/release/pds-engine` with
`--locked`, using rustup's musl target plus `musl-gcc` on Ubuntu or
`nix build .#pds-engine-musl` (`pkgsCross.musl64`) in a local Nix checkout.

The crate is intentionally standalone (`[workspace]` in `Cargo.toml`) so it
does not conflict with the NSH-generated workspace. `cargo test` self-skips
kernel-FUSE cases when `/dev/fuse` or a setuid `fusermount3` is unavailable;
the real release gate runs them on native disk.

The central differential/release harness lives in `testkit/`:

```sh
bun test testkit/test
```

It builds or reuses both engines, runs the same isolated scenarios against
them, and checks normalized socket/SQLite/filesystem/sidecar observations,
strict payload parity, real-FUSE placeholders, and cross-engine rollback. Do not
run timing-sensitive batteries on a virtiofs share.

## Run and select

`PDS_ENGINE_BIN` selects the implementation; there is no UI toggle:

```sh
# Direct invocation (the adapter supplies --root/--socket in normal use)
engine-rs/target/release/pds-engine \
  --root "$HOME/ProtonDrive" \
  --socket "${XDG_RUNTIME_DIR:-/tmp}/pds-engine-go.sock"

# Select Rust in a development run
PDS_ENGINE_BIN="$PWD/engine-rs/target/release/pds-engine" nsh run .

# Use the packaged default (Rust)
proton-drive-sync

# One-release Go rollback from the packaged tree
PDS_ENGINE_BIN=/usr/lib/proton-drive-sync/pds-engine-go proton-drive-sync
```

CLI: `--root <PATH>`, `--socket <PATH>`, `--sidecar-cmd <COMMAND>`,
`--cache-cap <BYTES|unlimited>`, and `-h`/`--help`. `PDS_SYNC_ROOT`,
`PDS_SYNC_MODE`, `PDS_CACHE_CAP`, and the sidecar environment variables keep
their existing precedence.

When `PDS_ENGINE_BIN` is unset, `pds-native` discovery prefers `pds-engine`
over `pds-engine-go` in development build directories. The **packaged launcher
sets `PDS_ENGINE_BIN` to `pds-engine`**, so a package defaults to Rust for this
release; roll back to Go by overriding that variable with the sibling
`pds-engine-go`.

## Known non-blocking differences from Go

These are recorded rather than hidden. They do not block code acceptance and
are outside the rollback no-download/DB-drift assertions:

- **Overlong remote paths:** Rust reports one `Skipped` Activity entry and
  never transfers the path. Go's stat-based `remoteFilesNeedingDownload`
  silently drops `ENAMETOOLONG` (it is not `IsNotExist`), so Go leaves the node
  `synced` without that Activity entry.
- **Plain-read mode persistence:** reading a hydrated placeholder after resume
  makes Go persist `nodes.mode` from the backing file; Rust leaves the column
  `NULL`. Rollback drills deliberately do not read after resume.
- **In-root backing directory:** in plain mirror mode Go materializes the
  in-root `.pds-vfs-backing` directory; Rust does not. The strict reserved-name
  checks pre-create both internal directories so this incidental difference is
  not mistaken for protocol drift.
- **Projection scheduling:** Activity and Inbox/Status come from independent
  pumps, so their relative order can differ. Strict startup tests compare those
  streams separately while asserting every payload, per-stream order, sidecar
  request, DB row, and filesystem entry exactly.

## Documentation

- `docs/research/rust-engine-migration.md` — plan, phases, gates, and current
  release-acceptance state.
- `docs/research/rust-engine-orchestration.md` — execution/orchestration plan.
- `testkit/README.md` — harness, strictness scope, and remaining probe-level
  drift.
