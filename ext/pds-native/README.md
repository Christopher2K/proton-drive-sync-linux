# pds-native

Thin NSH 0.7.2 native bridge to the Rust sync engine `pds-engine`
(`engine-rs/`). `PDS_ENGINE_BIN` is an optional override for a custom Rust
engine. This crate owns only the engine host and the small
Linux gaps the NSH runtime does not cover: discovery/spawn, Unix-socket JSON
lines, Hello and reconnect, generation/sequence envelopes, typed legacy
commands, a bounded stderr tail, retries, graceful stop/reap, first-launch
flags, the existing XDG settings file, XDG autostart, and FUSE-aware folder
opening. Sync, auth, SQLite, FUSE, and the Node sidecar stay in the engine
process. Browser URLs stay with NSH's `openUrl`.

R8 removed the former Go engine. Legacy names in this crate
(`PDS_ENGINE_GO_SOCK`, the `pds-engine-go.sock` default, the MyGo settings shape,
and the MyGo autostart migration) are intentional upgrade-compatibility shims,
not supported Go or MyGo paths.

## TS contract

```ts
import { Engine, Linux, Startup } from "pds-native";

const started = Engine.start(root, socket); // StartResult
const stopListening = Engine.on("event", (event) => { /* pure reducer */ });

const startup = Startup.state();
const version = Startup.version(); // from CARGO_PKG_VERSION
const autostart = Linux.autostartStatus();

await Engine.stop();
```

Commands are generation-checked. Send the generation from the latest
`starting` event:

```ts
Engine.startLogin(generation);
Engine.pause(generation);
Engine.resume(generation);
Engine.signOut(generation);
Engine.setCacheCap(generation, "10737418240"); // null / "unlimited" = no cap
Engine.setMode(generation, "mirror" | "placeholders");
```

`Engine.supervisorSnapshot()` is the initial native read (generation, phase,
binary, root, socket, pid, retry attempt, stderr tail). Live state arrives only
through `on("event")`; there is no queue-polling API.

### Event envelope

```ts
type EngineEvent = {
  generation: number; // new process generation, including retries
  seq: number;        // monotonic within the generation
  kind: "starting" | "update" | "snapshot" | "stopped" | "retry" | "retryExhausted";
  starting?: { binary: string; source: string; root: string; socket: string };
  update?: EngineUpdate;   // legacy wire update, fields absent when not sent
  snapshot?: Snapshot;     // authoritative engine snapshot
  stop?: { reason: string; intentional: boolean; code: number | null;
           signal: string | null; stderr: string; error: string | null };
  retry?: { attempt: number; maxAttempts: number; delayMs: number; error: string | null };
  error?: string;
};
```

Only a `starting` event may advance the reducer to a newer generation.
Stale generations and duplicate `seq` values are ignored by the reducer.
Commands targeting a non-current generation fail with
`ERR_ENGINE_STALE_GENERATION`; commands before the socket connects fail with
`ERR_ENGINE_NOT_CONNECTED`. Other command errors are
`ERR_ENGINE_ALREADY_RUNNING`, `ERR_ENGINE_NOT_RUNNING`, `ERR_ENGINE_IO`, and
`ERR_ENGINE_INVALID_CACHE_CAP`.

**Subscribe before starting.** Events use a broadcast channel: a subscription
created after `start` can miss the `starting` event (and therefore cannot
advance generations). The app entry point should register `on("event")` once,
then start the engine.

### Numeric normalization

Legacy `uint64` fields (`cache_used`, `cache_cap`) and Snapshot `seq`, byte
counts, and Status counts are exposed as decimal strings so QuickJS never
rounds values above `2^53-1`. `cache_cap: null` means unlimited. A Snapshot
whose `status` section is absent/null exposes `status: null` until the engine
produces its first Status. Legacy `Status` counters remain numbers on the
legacy update path; their wire shape is otherwise unchanged. Fields the engine
omits are absent (`undefined`), not zero: a reducer that replaces the whole
status object should default missing counters to 0, matching the legacy MyGo
behavior.

## Startup: flags and settings

Read this **before creating the first window** so a login start never flashes
a dashboard.

```ts
const state = Startup.state();
// {
//   minimized: boolean;          // --minimized or --mygo-opened-at-login
//   openedAtLogin: boolean;      // same decision, named for the shell
//   syncRoot: string;            // PDS_SYNC_ROOT > settings > ~/ProtonDrive
//   syncRootSource: "env" | "settings" | "default";
//   settingsPath: string | null;
//   settingsSyncFolder: string | null;
// }

Startup.startMinimized();      // boolean
Startup.syncRoot();            // string
Startup.settings();            // { path, syncFolder }
Startup.version();             // string, from CARGO_PKG_VERSION
```

`syncRootSource: "env"` is what the shell turns into a locked folder control;
`PDS_SYNC_ROOT` wins and `Startup.saveSyncFolder` refuses to persist a change.

`--minimized` is the current autostart argument. `--mygo-opened-at-login` is
the legacy argument written by the former MyGo shell's `App.SetOpenAtLogin`;
both mean "hide the window". No other argument is interpreted.

The settings file keeps the legacy MyGo shape for upgrade compatibility:

```json
{ "sync_folder": "/home/me/ProtonDrive" }
```

Path: `$XDG_CONFIG_HOME/proton-drive-sync/settings.json`, falling back to
`~/.config/...`. `PDS_SYNC_ROOT` wins over `sync_folder`; `sync_folder` wins
over `~/ProtonDrive`. Reading an absent or malformed file yields defaults,
matching the legacy MyGo shell. Unknown JSON keys are preserved when the
module saves.

```ts
const checked = Startup.validateSyncFolder("/home/me/ProtonDrive");
// { path, existed, envLocked } — does not create or persist anything

const saved = Startup.saveSyncFolder("/home/me/ProtonDrive");
// validates, creates a missing directory (0755), then atomically saves
```

Validation matches the legacy MyGo change-folder dialog: clean the path lexically,
reject an empty path or a file at the path, create a missing directory only on
save, and refuse changes while `PDS_SYNC_ROOT` fixes the root. Errors:

| Code | Meaning |
|---|---|
| `ERR_SYNC_FOLDER_INVALID` | Empty path, or the path is a file. |
| `ERR_SYNC_FOLDER_ENV_LOCKED` | `PDS_SYNC_ROOT` fixes the folder. |
| `ERR_SYNC_FOLDER_IO` | Inspecting/creating the folder failed. |
| `ERR_SETTINGS_IO` | The settings file could not be written. |

Saves use a same-directory temporary file plus `rename(2)`, so a crash never
leaves a half-written `settings.json`.

## Linux: autostart and folder opening

```ts
const status = Linux.autostartStatus();
// { enabled, present, disabled, path, exec }

Linux.setAutostart(true);    // writes --minimized, removes legacy entries
Linux.setAutostart(false);   // removes every managed/legacy entry
Linux.migrateAutostart();    // idempotent upgrade, safe on every launch
Linux.openSyncFolder(state.syncRoot);
Linux.isMountPoint(state.syncRoot); // boolean
```

### Autostart

The managed entry is
`$XDG_CONFIG_HOME/autostart/proton-drive-sync.desktop`:

```ini
[Desktop Entry]
Type=Application
Name=Proton Drive Sync
Exec="/path/to/proton-drive-sync" --minimized
...
X-GNOME-Autostart-enabled=true
```

`Exec=` uses `PDS_AUTOSTART_EXE` when set. Otherwise an absolute `argv[0]` is
preserved (Nix and other wrappers `exec -a "$0"` the real binary), falling
back to `current_exe()`. This is the launcher override packaging needs.

Migration handles:

- the former MyGo `Proton-Drive-Sync.desktop` with `--mygo-opened-at-login`;
- older `proton-drive-sync.desktop` entries without `--minimized`;
- both entries existing at once.

Exactly one entry remains afterwards. Legacy entries are removed before the
canonical entry is written, so a session can never launch two login copies.
An entry the user disabled (`Hidden=true` or `X-GNOME-Autostart-enabled=false`)
is reported as `enabled: false` and is **not** re-enabled by migration; only
an explicit `setAutostart(true)` overrides that choice.

`ERR_AUTOSTART_UNAVAILABLE` means no launcher could be determined (set
`PDS_AUTOSTART_EXE`); `ERR_AUTOSTART_IO` means an XDG path or file operation
failed.

### Opening the sync folder

`openSyncFolder` mirrors the legacy MyGo shell's action:

- A FUSE mount point (device differs from its parent) skips `xdg-open`, whose
  `inode/mount-point` MIME type has no handler, and tries `nautilus`,
  `dolphin`, `thunar`, `nemo`, `pcmanfm`, `caja`, then `kitty +open`.
- An ordinary directory honours `xdg-open` only when `xdg-mime query default
  inode/directory` names a known file manager; otherwise it tries the same
  managers before falling back to `xdg-open`.
- The path is checked before spawning. Missing paths and files produce
  `ERR_OPEN_FOLDER` messages naming the path; if every program is missing the
  error lists what was tried and what to install.

Folder launches are detached (`stdin`/`stdout`/`stderr` null) so a slow or
absent desktop handler never blocks the UI.

## Supervisor behavior

- `PDS_ENGINE_BIN` wins; otherwise `pds-engine` is discovered next to the app,
  in development build directories, or on `PATH`. The packaged launcher sets
  `PDS_ENGINE_BIN` to the Rust sibling; the override exists only for a custom
  Rust engine.
- The child gets the full inherited environment plus explicit `--root` and
  `--socket` arguments.
- Each spawn gets a new generation. The initial connect window is 3 seconds.
- Hello is sent on every socket connect/reconnect. Reconnects reuse the same
  child; they never spawn a duplicate.
- Every broadcast carries an `instance` and `seq`. A detected `seq` gap sends
  Hello for a fresh per-client Snapshot; missed auth/status is never inferred.
- A live socket is never unlinked. A stale socket is removed after a failed
  liveness probe.
- Five unexpected-exit retries at 1/2/4/8/16 seconds. The budget resets only
  after 30 seconds of process stability.
- `Failed` wire diagnostics take precedence over the generic exit message.
- `Engine.stop()` sends `Shutdown`, waits five seconds, then kills the process
  group and reaps it. Missing executables and intentional stops never retry.
- The engine runs in its own process group with `PR_SET_PDEATHSIG(SIGTERM)`.
  The thread that spawns also waits, so the safeguard tracks app death rather
  than a short-lived retry thread.

## Protocol boundary

The engine answers `Hello` with an authoritative `Snapshot` and continues to
emit the legacy push updates the reducers already consume. The bridge sends
Hello on every connect/reconnect and forwards both shapes, so
auth/status/inbox/lifecycle arrive either as Snapshot sections or as legacy
updates without a native-side protocol change. The control socket keeps the
legacy `pds-engine-go.sock` filename so upgrades resume on the same endpoint.

## Verification

From the repository root inside the pinned devenv:

```sh
cargo fmt --manifest-path ext/pds-native/Cargo.toml -- --check
cargo check --manifest-path ext/pds-native/Cargo.toml --all-targets
cargo test --manifest-path ext/pds-native/Cargo.toml --all-targets
cargo clippy --manifest-path ext/pds-native/Cargo.toml --all-targets -- -D warnings
```

The devenv provides Rust 1.99 and NSH 0.7.2. Tests compile a std-only fake
engine from `tests/fixtures/fake_engine.rs` with `rustc` at test runtime.
Startup and Linux tests inject temporary XDG paths directly; they never read or
write the developer's real `~/.config`. The ignored real-engine smoke accepts a
Rust `pds-engine` through `PDS_REAL_ENGINE_BIN` and runs against an isolated
root with a scripted sidecar, never a production account or state.
