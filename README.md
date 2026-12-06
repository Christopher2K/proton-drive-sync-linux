# Proton Drive Sync

> **Experimental, unofficial, and used at your own risk.** Not affiliated with
> Proton. Built for my own personal use case; I am not responsible for any data
> loss. See [Read this first](#read-this-first-important).

A **Linux** desktop app that syncs a folder with [Proton Drive](https://proton.me/drive).

![Sign in screen](docs/screenshots/nsh-shell-login-runtime.png)

- Your whole Drive appears in `~/ProtonDrive` at ~0 bytes.
- Files hydrate when opened.
- A capped local cache keeps SSD usage near zero.
- Prefer everything offline? A Settings toggle switches the same folder to full **mirror** mode.

![Overview](docs/screenshots/nsh-shell-overview-runtime.png)

- **Product spec:** [SPEC.md](SPEC.md) — source of truth
- **Agent notes:** [AGENT.md](AGENT.md)
- **Rust engine:** [engine-rs/README.md](engine-rs/README.md) · [migration plan](docs/research/rust-engine-migration.md)
- **NSH migration plan and status:** [docs/research/nsh-migration.md](docs/research/nsh-migration.md)

Stack: NSH 0.7.2 TSX desktop shell (`app/`) · thin Rust native bridge (`ext/pds-native/`) · Rust sync engine `pds-engine` (`engine-rs/`, feature-complete, independently code-accepted, and the packaged default) plus the Go `pds-engine-go` (`engine-go/`, one-release rollback), selected by `PDS_ENGINE_BIN` · Node.js sidecar running the official [Proton Drive SDK](https://github.com/ProtonDriveApps/sdk) · SQLite state. Linux x86_64 only; macOS and Windows were supported in an earlier iteration and have been dropped. MyGo (`mygo-shell/`) remains in the tree as the one-release rollback shell.

> **Engine status:** the Rust engine is feature-complete and code-accepted, and the aggregate `devenv test` is green (83 testkit tests: differential, strict parity, real FUSE, and bidirectional placeholder rollback). The **R7 default flip is applied in the working tree**: the packaged launcher, Nix wrapper, install/staging scripts, and release checks all default to Rust `pds-engine` on Linux x86_64. The Go engine stays packaged for one release as the explicit rollback (`PDS_ENGINE_BIN=…/pds-engine-go`). R8 MyGo/Go removal and the rollback windows are still pending, and this is not a production-readiness or release claim until the actual tagged release passes acceptance.

## Read this first (important)

- **Experimental.** This project is a work in progress and is **not** ready for
  production or for data you cannot afford to lose. Expect bugs, sync edge
  cases, and breaking changes.
- **Not affiliated with Proton.** This is an independent, third-party project.
  It is not endorsed by, supported by, or connected to Proton AG in any way,
  and it is not an official Proton product.
- **Personal project.** I built this for my own personal use case. With Proton
  Drive now having an [official SDK](https://github.com/ProtonDriveApps/sdk), I
  wanted to build a Linux desktop sync client on top of it for fun and for my
  own workflow. Your needs may differ.
- **Use at your own risk.** I am **not** responsible for any data loss or
  corruption caused by using this software. Keep independent backups of
  anything important before pointing this at a folder.

If any of that is a dealbreaker, please use the official Proton Drive apps
instead.

## Features

### On-demand placeholders by default

The sync root is a FUSE view of your Drive. Every file is visible at ~0 bytes,
hydrating on open, with an LRU-capped local cache (default 10 GiB). Nothing
downloads until you use it.

### Switch to mirror mode at any time

**Settings → Sync mode** switches the same folder between *On demand* and
*Mirror everything*. Switching moves existing content (no re-download) and never
deletes from Drive.

### Two-way sync with conservative deletes

- Upload on new/changed files.
- Local deletes are sent to the Proton Drive Trash, never permanently deleted.
- A mass-deletion guard pauses sync when too many files are deleted at once.

### Native desktop integration

- Single NSH main window with **Overview**, **Activity**, **Conflicts**, and **Settings** pages.
- Optional **start at login** via an XDG autostart entry that launches the app with `--minimized`.
- **Tray icon** with pause/resume, open folder, preferences, and quit. The current icon is the app icon with a status tooltip; dynamic status-dot icons are a deferred enhancement.
- Closing the dashboard hides the window; sync keeps running. Quit is explicit and stops the engine first.
- **No-tray-host limitation:** NSH 0.7.2 exposes no StatusNotifierItem host probe. Without a tray host (for example a bare compositor with no panel, or GNOME without the AppIndicator extension), the app keeps running window-only, but closing the window leaves no visible icon — relaunch `proton-drive-sync` to show the dashboard again. A graceful no-tray fallback is deferred.

### Headless engine

Both engines are headless child processes of the NSH shell, which controls the
running one over a JSON-line Unix socket. The engine owns the Node sidecar.
`PDS_ENGINE_BIN` selects the implementation: the packaged launcher and Nix
package default to Rust `pds-engine`, while Go `pds-engine-go` stays staged
beside it as the one-release rollback. The old `pds` CLI was removed with the
original Rust workspace.

## Install

Ubuntu 24.04 is the release baseline: the NSH shell needs GTK4 and WebKitGTK 6.0, and the Node sidecar needs Node.js >= 20. Tarballs and Nix packages carry the sidecar dependencies; `.deb`/`.rpm` packages expect the distro's Node.js and npm.

### Nix

The Nix package consumes the pinned, self-contained NSH release tarball (runner + `nsh/` bundle) and adds the Rust default engine, the Go rollback engine, and the Node sidecar — it does not rebuild the NSH runtime in the Nix sandbox. Once the artifact for a version is published and its hash is pinned in `nix/release.nix`:

```sh
# Try without installing
nix run .#proton-drive-sync

# Install app + engine + sidecar into a profile
nix profile install .#default

# Or install straight from GitHub
nix profile install github:Christopher2K/proton-drive-sync-linux
```

For an unpublished or local NSH build, bypass the pinned URL with `PDS_ARTIFACT`:

```sh
nsh package --target linux -o .nsh/out .
(cd engine-go && go build -o pds-engine-go ./cmd/pds-engine-go)
(cd engine-rs && cargo build --release --bin pds-engine)
PDS_ARTIFACT="$PWD/.nsh/out/Proton Drive Sync" \
  nix build --impure .#proton-drive-sync
```

### From source

```sh
# 1. Enter the pinned development environment (NSH 0.7.2, Bun, Rust, Go, Node)
devenv shell

# 2. Install the shell's JS dependencies
bun install --frozen-lockfile

# 3. Build both sync engines (Rust is the packaged default; Go is the
#    one-release rollback). Use the portable static musl build for the Rust
#    engine; a plain `cargo build` in the Nix devenv produces a binary with a
#    /nix/store interpreter that only runs on this machine.
./scripts/build-engine-rs-musl.sh
(cd engine-go && go build -o pds-engine-go ./cmd/pds-engine-go)

# 4. Build the NSH app tree
nsh package --target linux -o .nsh/out .

# 5. Install system-wide (or PREFIX=$HOME/.local for a user install)
sudo packaging/linux/install.sh
```

`install.sh` stages the same layout as the release tarball: the launcher in `$PREFIX/bin`, and the runner, `nsh/` bundle, both engines, and vendored sidecar under `$PREFIX/lib/proton-drive-sync/`. The launcher defaults `PDS_ENGINE_BIN` to the Rust `pds-engine`; set it to the sibling `pds-engine-go` for the one-release rollback.

### From a release tarball

Download `proton-drive-sync-<version>-<arch>.tar.xz` from
[GitHub Releases](https://github.com/Christopher2K/proton-drive-sync-linux/releases),
then run:

```sh
tar -xJf proton-drive-sync-*.tar.xz
sudo proton-drive-sync-*/install.sh
```

`.deb` and `.rpm` packages are also published on releases. They require GTK4,
WebKitGTK 6.0, Node.js >= 20, and npm at runtime; FUSE 3 is recommended for
on-demand placeholders. Release archives carry both `pds-engine` and
`pds-engine-go`; the launcher defaults to Rust, with Go available as the
one-release rollback.

## First launch

1. Open **Proton Drive Sync** from your application menu.
2. Click **Sign in with Proton**. Your browser handles login; the app never sees
   your password.
3. Choose your sync folder (default: `~/ProtonDrive`).
4. The app starts syncing in the background. Closing the window hides it to the
   tray (see the no-tray-host limitation above).

## Development environment (devenv)

The NSH 0.7.2 toolchain, Bun, Rust, Go, Node.js 22, and the Linux GTK4/WebKitGTK
6.0 and FUSE libraries are declared in `devenv.nix` and locked in `devenv.lock`,
so local development and CI build against the same environment. The NSH pin
lives in `nix/nsh.nix` and `nsh.json`.

Install [Nix](https://nixos.org/download) and [devenv](https://devenv.sh/getting-started/)
once, then from the repository root:

```sh
devenv shell        # enter the environment
# or, with direnv installed: direnv allow
```

`devenv test` runs the Go engine tests (`-short`), the Rust engine's
formatting/lints/tests, the sidecar typecheck/tests, the 83-test testkit
differential harness (`bun test testkit/test`), `nsh check`/`nsh test`, and the
native adapter's Rust formatting/compile checks. Kernel-FUSE tests additionally
need the host's setuid `fusermount3` (package `fuse3`), which Nix cannot
provide. Strict startup tests compare every payload and per-stream order while
keeping independent Activity/Inbox/Status pump streams separate, so scheduler
load does not create false cross-pump ordering failures.

## Build and run (Linux)

```sh
# Rust sync engine (packaged default). This is the portable static musl
# build used by release/staging.
./scripts/build-engine-rs-musl.sh

# Go sync engine (one-release rollback)
(cd engine-go && go build -o pds-engine-go ./cmd/pds-engine-go)

# Development run (NSH host with hot reload)
nsh run .

# Production-style app tree
nsh package --target linux -o .nsh/out .
```

`scripts/build-engine-rs-musl.sh` writes
`engine-rs/target/x86_64-unknown-linux-musl/release/pds-engine` and rejects
Nix-store interpreters/shared dependencies. On Ubuntu it uses rustup's musl
target plus `musl-gcc` (`musl-tools`); in a Nix checkout without rustup it
builds the pinned cross derivation `nix build .#pds-engine-musl`. Plain
`cargo build --release` stays the fast GNU development build for tests.

`nsh run .` lets `pds-native` discover an engine from the repository tree. When
`PDS_ENGINE_BIN` is unset, discovery prefers a built
`engine-rs/target/{debug,release}/pds-engine` over
`engine-go/pds-engine-go`; the musl path is not in that discovery list, so
select it explicitly with
`PDS_ENGINE_BIN="$PWD/engine-rs/target/x86_64-unknown-linux-musl/release/pds-engine" nsh run .`.
The engine finds the repository `sidecar/` through
its discovery paths. For a packaged or relocated tree, use the generated
launcher, or point `PDS_ENGINE_BIN` and `PDS_SIDECAR_DIR` at the binaries
explicitly. The packaged launcher defaults `PDS_ENGINE_BIN` to
`pds-engine`; use the sibling `pds-engine-go` to roll back to Go for this
release.

Environment knobs:

| Var | Meaning |
|---|---|
| `PDS_SYNC_ROOT` | Sync folder (default: `~/ProtonDrive`) |
| `PDS_SYNC_MODE` | `placeholders` (on demand) or `mirror` (materialize everything); session-only override of the persisted Settings choice (never rewrites it) |
| `PDS_CACHE_CAP` | Backing-cache cap: bytes with an optional `K`/`M`/`G`/`T` suffix (`500M`, `10G`) or `unlimited`; session-only override of the persisted Settings choice (never rewrites it) |
| `PDS_ENGINE_BIN` | Engine binary override: `pds-engine` (Rust, default) or `pds-engine-go` (Go, one-release rollback). The packaged launcher defaults to Rust. |
| `PDS_SIDECAR_DIR` | Sidecar directory override for discovery |
| `PDS_SIDECAR_CMD` | Sidecar command override, e.g. `node sidecar/dist/index.js` |
| `PDS_AUTOSTART_EXE` | Executable path written to the XDG autostart entry (packaging points this at the launcher) |
| `PDS_APP_DIR` | Packaged app tree override used by the launcher |
| `PDS_ARTIFACT` | Build-time Nix override: path to a local NSH app tarball or `nsh package` output |

## Background service and tray

The app **is** the sync service: the NSH shell supervises the selected sync
engine (`pds-engine` Rust or `pds-engine-go` Go) as a child process, and the
engine owns the Node sidecar.
Closing the dashboard hides the window and sync keeps running; **Quit** stops
the engine and sidecar before the app exits.

- **Start at login** is opt-in: `Settings → Startup` toggles the XDG entry at
  `~/.config/autostart/proton-drive-sync.desktop`, which launches
  `proton-drive-sync --minimized`. Installing the app does not create the entry;
  an existing MyGo login entry is migrated on first launch. `--minimized` keeps
  the dashboard hidden until you open it from the tray or launch it again.
- **Tray icon:** NSH's StatusNotifierItem tray shows the app icon, a status
  tooltip, and the menu (*Open Dashboard*, *Pause/Resume syncing*, *Open Sync
  Folder*, *Preferences…*, *Quit*). Left-clicking the icon opens the dashboard.
  The icon is currently static, not a colored status dot — that enhancement is
  deliberately deferred.
- **No tray host?** GNOME needs the AppIndicator extension; some bare
  compositors (e.g. niri) need a panel such as waybar with a tray module. NSH
  0.7.2 cannot probe for a StatusNotifierItem host. Without one, tray creation
  logs an error and the app runs window-only: closing the window leaves it
  running invisibly, so relaunch `proton-drive-sync` to bring the dashboard
  back. The graceful no-tray fallback is still deferred.
- **One instance only:** `nsh.json` enables NSH's single-instance lock before
  the app entry and engine start. Launching `proton-drive-sync` again asks the
  running instance to show its dashboard and exits, protecting the SQLite state
  and the FUSE mount from two writers.

## Releases

Releases are versioned as a single product (`MAJOR.MINOR.PATCH`, semver while
pre-1.0: breaking changes bump the minor). One version is shared by the shell,
both engines, sidecar, NSH manifest/lock, and Nix packages —
`scripts/check-versions.sh` enforces this in CI.

To cut a release (inside the devenv shell, so `git-cliff` and `gh` are
available):

```sh
scripts/release.sh minor        # or: patch | major
```

The script bumps every version site, regenerates `CHANGELOG.md` from
conventional commits, and opens a `release/vX.Y.Z` PR titled
`chore(release: vX.Y.Z)` (review and squash-merge it like any other change —
`main` is protected). Once the PR merges, the Tag Release workflow
(`.github/workflows/tag-release.yml`) sees the new product version, tags
`vX.Y.Z`, and dispatches the release workflow. That workflow builds on **Ubuntu
24.04** (GTK4/WebKitGTK 6.0 baseline) for amd64, builds the Rust engine as a
statically linked musl binary (so installed packages never depend on a Nix
store), stages the self-contained `/usr/lib/proton-drive-sync` app tree, and
publishes:

- `proton-drive-sync-<version>-<arch>.tar.xz` — launcher, NSH runner + `nsh/`
  bundle, both engines (`pds-engine` Rust default, `pds-engine-go` Go
  one-release rollback), vendored sidecar, and `install.sh`
- `.deb` / `.rpm` packages (runtime GTK4/WebKitGTK 6.0, Node.js >= 20, npm)
- `checksums.txt` (sha256)

The Nix package pins the published NSH tarball rather than rebuilding it; the
artifact URLs and SRI hashes live in `nix/release.nix`, and `PDS_ARTIFACT`
overrides them for local builds.

**Release acceptance is not complete yet.** R7 engine acceptance has passed:
independent code review, the 83-test battery, clean Ubuntu 24.04 package and
installed-app acceptance, authenticated scratch-account upload/trash/sign-out,
packaged bidirectional rollback, and portable static Rust and Go engines. The
default flip is applied in this tree — the packaged launcher, Nix wrapper, and
release staging default to Rust `pds-engine`, with `pds-engine-go` kept as the
explicit one-release rollback. What remains is the actual tagged release: pin
the published amd64 NSH artifact hash in `nix/release.nix`, run the release
workflow, and smoke the published packages. R8 MyGo/Go removal and the rollback
windows are still pending. Do not treat this as production-ready until that
tagged release passes acceptance.

## Testing

```sh
devenv test                     # all legs below, in the pinned environment
bun test testkit/test           # 83-test differential/strict/FUSE/rollback battery
nsh check                       # TSX type/contract checks
nsh test                        # NSH app tests (component/headless)
(cd ext/pds-native && cargo test --all-targets)
(cd engine-rs && cargo test --locked --all-targets)
(cd engine-go && go vet ./... && go test ./... -short)
(cd sidecar && npm ci && npm run typecheck && npm test)
```

The current tree passes 180 shell tests (1 skipped), 72 native `pds-native`
tests (1 ignored real-engine smoke), the Go/sidecar suites, and the 83-test
testkit battery. The shell tests run through NSH's headless host; they are not a
substitute for packaged smoke. Known non-blocking engine differences (overlong
paths, plain-read mode persistence, in-root backing-directory creation, and
projection order) are recorded in [SPEC.md](SPEC.md) §10 and
[testkit/README.md](testkit/README.md).

Notes for VM development (OrbStack et al.): inotify over shared folders is
unreliable — run the engine tests on VM-native disk. See [AGENT.md](AGENT.md)
for details.

## License

[MIT](LICENSE)
