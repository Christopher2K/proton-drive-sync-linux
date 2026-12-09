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

Stack: NSH 0.7.2 TSX desktop shell (`app/`) · thin Rust native bridge (`ext/pds-native/`) · Rust sync engine `pds-engine` (`engine-rs/`, the only engine) · Node.js sidecar running the official [Proton Drive SDK](https://github.com/ProtonDriveApps/sdk) · SQLite state. Linux x86_64 only; macOS and Windows were supported in an earlier iteration and have been dropped. R8 removed the former MyGo shell and Go engine; they remain only as historical research.

> **Engine status:** the Rust engine is feature-complete, code-accepted, and the only engine. R8 (2026-12-06) deleted `mygo-shell/` and `engine-go/` and removed the Go toolchain, build, test, packaging, CI, release, and rollback paths. `PDS_ENGINE_BIN` is only a binary-path override now, not an engine selector. Tagged-release acceptance is still pending, so this is not a production-readiness or release claim until the actual tagged release passes.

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

### Pending-file recovery

The Overview lists pending uploads by path. Retry one file without resuming everything else, or confirm a local-only delete; any copy already in Drive is kept.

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

The engine is a headless child process of the NSH shell, which controls it over
a JSON-line Unix socket. The engine owns the Node sidecar. There is now one
engine: the Rust `pds-engine`. The former Go engine was removed in R8, and
`PDS_ENGINE_BIN` only overrides the binary path. The old `pds` CLI was removed
with the original Rust workspace.

## Install

Ubuntu 24.04 is the release baseline: the NSH shell needs GTK4 and WebKitGTK 6.0, and the Node sidecar needs Node.js >= 20. Tarballs and Nix packages carry the sidecar dependencies; `.deb`/`.rpm` packages expect the distro's Node.js and npm.

### Nix

The Nix package consumes the pinned, self-contained NSH release tarball (runner + `nsh/` bundle) and adds the Rust engine and the Node sidecar — it does not rebuild the NSH runtime in the Nix sandbox. Once the artifact for a version is published and its hash is pinned in `nix/release.nix`:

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
(cd engine-rs && cargo build --release --bin pds-engine)
PDS_ARTIFACT="$PWD/.nsh/out/Proton Drive Sync" \
  nix build --impure .#proton-drive-sync
```

### From source

```sh
# 1. Enter the pinned development environment (NSH 0.7.2, Bun, Rust, Node)
devenv shell

# 2. Install the shell's JS dependencies
bun install --frozen-lockfile

# 3. Build the sync engine. Use the portable static musl build for release
#    staging; a plain `cargo build` in the Nix devenv produces a binary with a
#    /nix/store interpreter that only runs on this machine.
./scripts/build-engine-rs-musl.sh

# 4. Build the NSH app tree
nsh package --target linux -o .nsh/out .

# 5. Install system-wide (or PREFIX=$HOME/.local for a user install)
sudo packaging/linux/install.sh
```

`install.sh` stages the same layout as the release tarball: the launcher in `$PREFIX/bin`, and the runner, `nsh/` bundle, Rust engine, and vendored sidecar under `$PREFIX/lib/proton-drive-sync/`. The launcher points `PDS_ENGINE_BIN` at the single `pds-engine` binary; there is no rollback engine.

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
on-demand placeholders. Release archives carry the Rust `pds-engine`; the
former Go engine and its rollback path were removed in R8.

## First launch

1. Open **Proton Drive Sync** from your application menu.
2. Click **Sign in with Proton**. Your browser handles login; the app never sees
   your password.
3. Choose your sync folder (default: `~/ProtonDrive`).
4. The app starts syncing in the background. Closing the window hides it to the
   tray (see the no-tray-host limitation above).

## Development environment (devenv)

The NSH 0.7.2 toolchain, Bun, Rust, Node.js 22, and the Linux GTK4/WebKitGTK
6.0 and FUSE libraries are declared in `devenv.nix` and locked in `devenv.lock`,
so local development and CI build against the same environment. The NSH pin
lives in `nix/nsh.nix` and `nsh.json`.

Install [Nix](https://nixos.org/download) and [devenv](https://devenv.sh/getting-started/)
once, then from the repository root:

```sh
devenv shell        # enter the environment
# or, with direnv installed: direnv allow
```

`devenv test` runs the Rust engine's formatting/lints/tests, the sidecar
typecheck/tests, the testkit harness (`bun test testkit/test`), `nsh check`/`nsh test`,
and the native adapter's Rust formatting/compile checks. Kernel-FUSE tests additionally
need the host's setuid `fusermount3` (package `fuse3`), which Nix cannot
provide. Strict startup tests compare every payload and per-stream order while
keeping independent Activity/Inbox/Status pump streams separate, so scheduler
load does not create false cross-pump ordering failures.

## Build and run (Linux)

```sh
# Rust sync engine. This is the portable static musl build used by
# release/staging, and the only engine in the tree.
./scripts/build-engine-rs-musl.sh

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
`PDS_ENGINE_BIN` is unset, discovery looks for
`engine-rs/target/{debug,release}/pds-engine`; the musl path is not in that
discovery list, so select it explicitly with
`PDS_ENGINE_BIN="$PWD/engine-rs/target/x86_64-unknown-linux-musl/release/pds-engine" nsh run .`.
The engine finds the repository `sidecar/` through
its discovery paths. For a packaged or relocated tree, use the generated
launcher, or point `PDS_ENGINE_BIN` and `PDS_SIDECAR_DIR` at the binaries
explicitly. `PDS_ENGINE_BIN` is now only a path override; there is no second
engine or Go rollback to select.

Environment knobs:

| Var | Meaning |
|---|---|
| `PDS_SYNC_ROOT` | Sync folder (default: `~/ProtonDrive`) |
| `PDS_SYNC_MODE` | `placeholders` (on demand) or `mirror` (materialize everything); session-only override of the persisted Settings choice (never rewrites it) |
| `PDS_CACHE_CAP` | Backing-cache cap: bytes with an optional `K`/`M`/`G`/`T` suffix (`500M`, `10G`) or `unlimited`; session-only override of the persisted Settings choice (never rewrites it) |
| `PDS_ENGINE_BIN` | Engine binary path override. Defaults to the packaged `pds-engine`; there is no second engine or rollback selection. |
| `PDS_SIDECAR_DIR` | Sidecar directory override for discovery |
| `PDS_SIDECAR_CMD` | Sidecar command override, e.g. `node sidecar/dist/index.js` |
| `PDS_AUTOSTART_EXE` | Executable path written to the XDG autostart entry (packaging points this at the launcher) |
| `PDS_APP_DIR` | Packaged app tree override used by the launcher |
| `PDS_ARTIFACT` | Build-time Nix override: path to a local NSH app tarball or `nsh package` output |

## Background service and tray

The app **is** the sync service: the NSH shell supervises the Rust `pds-engine`
as a child process, and the engine owns the Node sidecar.
Closing the dashboard hides the window and sync keeps running; **Quit** stops
the engine and sidecar before the app exits.

- **Start at login** is opt-in: `Settings → Startup` toggles the XDG entry at
  `~/.config/autostart/proton-drive-sync.desktop`, which launches
  `proton-drive-sync --minimized`. Installing the app does not create the entry;
  a legacy MyGo-era login entry is migrated on first launch for upgrade
  compatibility (the MyGo shell itself was removed in R8). `--minimized` keeps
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
engine, sidecar, NSH manifest/lock, and Nix packages —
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
  bundle, the Rust `pds-engine`, vendored sidecar, and `install.sh`
- `.deb` / `.rpm` packages (runtime GTK4/WebKitGTK 6.0, Node.js >= 20, npm)
- `checksums.txt` (sha256)

The Nix package pins the published NSH tarball rather than rebuilding it; the
artifact URLs and SRI hashes live in `nix/release.nix`, and `PDS_ARTIFACT`
overrides them for local builds. After publishing a release, the workflow opens
a hash-pin PR automatically and dispatches CI for it. Merge that PR to make the
new version available to Nix users. `scripts/release.sh` also refuses to start
another release until the current published archive matches its Nix pin, and CI
re-verifies the current published pin.

**Release acceptance is not complete yet.** R7 engine acceptance passed:
independent code review, the 83-test battery, clean Ubuntu 24.04 package and
installed-app acceptance, authenticated scratch-account upload/trash/sign-out,
packaged bidirectional rollback, and portable static Rust and Go engines. R8
then removed the Go engine and its rollback path, leaving `pds-engine` as the
only shipped engine. What remains is the actual tagged release: pin the
published amd64 NSH artifact hash in `nix/release.nix`, run the release
workflow, and smoke the published packages. Do not treat this as
production-ready until that tagged release passes acceptance.

## Testing

```sh
devenv test                     # all legs below, in the pinned environment
bun test testkit/test           # testkit protocol/state/FUSE/rollback battery
nsh check                       # TSX type/contract checks
nsh test                        # NSH app tests (component/headless)
(cd ext/pds-native && cargo test --all-targets)
(cd engine-rs && cargo test --locked --all-targets)
(cd sidecar && npm ci && npm run typecheck && npm test)
```

The current tree passes 180 shell tests (1 skipped), 72 native `pds-native`
tests (1 ignored real-engine smoke), the sidecar suite, and the testkit battery.
The shell tests run through NSH's headless host; they are not a substitute for
packaged smoke. The testkit retains the Rust protocol/state/FUSE/rollback cases;
cross-engine differential cases from R6/R7 are historical because the Go engine
was removed. Historical Go/MyGo notes are in `docs/research/` and
[SPEC.md](SPEC.md) §10; they are not current behavior.

Notes for VM development (OrbStack et al.): inotify over shared folders is
unreliable — run the engine tests on VM-native disk. See [AGENT.md](AGENT.md)
for details.

## License

[MIT](LICENSE)
