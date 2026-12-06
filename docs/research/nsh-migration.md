# NSH migration plan

**Status:** migration complete; historical migration record. NSH is the production shell and the former MyGo shell, Go engine, and rollback path were removed in R8 (2026-12-06).
**Scope:** replaced `mygo-shell/` with an NSH TSX desktop shell and a thin Rust
native adapter. At migration time the Go sync engine and Node Proton SDK sidecar
were retained; R8 later replaced/removed the Go engine and deleted the MyGo
shell. Linux only.

**Implementation status:** Phases 0A–5 are complete. Phase 4 is packaged on
Ubuntu 24.04 with the Nix release-artifact model and `PDS_ARTIFACT` local
override; Phase 5 removal is complete under R8. Remaining product acceptance:
pin the published amd64 artifact hash in `nix/release.nix`, then run a
clean-machine packaged smoke test. References to Go below describe the
migration's starting point and are historical, not current instructions.

## 1. Decision

This is a **shell migration**, not another engine migration.

```text
NSH / TSX
  windows, screens, components, navigation, UI state, tray
                         │ typed commands + subscribed events
                         ▼
Rust `pds-native`
  engine process supervision, Unix-socket transport, first-launch flags,
  XDG compatibility, FUSE-aware folder opening
                         │ JSON lines over Unix socket
                         ▼
Rust `pds-engine` (`engine-rs/`)
  auth, sync, conflicts, SQLite, FUSE, retries, settings owned by the engine
                         │ JSON-RPC over stdio
                         ▼
Node Proton SDK sidecar
```

At migration time the lower two boxes were the Go `pds-engine-go`; R8 replaced
that dependency with the Rust engine and removed the Go code. Polyglot is the
reference for NSH feature/component/style boundaries and reactivity conventions.
It is **not** a reason to move this application's core into Rust: Polyglot needs
a Rust application core, while this repository already had a tested Go core
during the port.

The migration was additive until the NSH shell passed parity and packaged
acceptance; MyGo remained the production rollback path for one release and was
then removed in R8.

## 2. Non-goals

Original shell-migration non-goals. A separate migration later replaced the Go
engine with Rust, and R8 removed Go entirely; these constraints still describe
what the shell migration itself did not change:

- No Rust sync engine, SQLite, file watcher, FUSE, conflict, or queue logic.
- No Proton HTTP traffic outside the Node sidecar.
- No shell-owned Node sidecar lifecycle; the engine keeps that ownership.
- No macOS or Windows support.
- No systemd service or change to the app-as-background-service model.
- No visual redesign, light theme, or broad product-feature expansion.
- No artifact-only Nix packaging rewrite unless a separate spike proves the
  current source-built approach untenable.
- No simultaneous MyGo and NSH instances against the same root, database,
  socket, or FUSE mount.

## 3. Ownership boundaries

### 3.1 TSX owns

- Window, routing, all screens, dialogs, components, icons, and styling.
- Global UI phases: starting, login, running, failed.
- Typed protocol decoding, UI reducer, signals, and pure selectors.
- Activity filter, Settings dialogs, folder draft, and other transient UI state.
- Tray model and desktop lifecycle through NSH built-ins where sufficient.
- User-facing labels, formatting, and presentation errors.
- One command/action implementation shared by buttons and tray items.

TSX must not calculate sync business state that the engine already owns.

### 3.2 Rust owns only native gaps

1. **Engine host**
   - `PDS_ENGINE_BIN` and packaged/development binary discovery.
   - Spawn with full environment inheritance and deliberate cwd.
   - Unix-socket connect, reconnect, JSON-line framing, and typed wire DTOs.
   - Process generation, connection fencing, bounded stderr tail, retry policy.
   - Graceful `Shutdown`, timeout, kill/reap, and parent-death safeguards.
   - Socket liveness check before removing a stale socket.

2. **Linux integration**
   - First-launch `--minimized` and legacy login-launch flags.
   - Existing `$XDG_CONFIG_HOME/proton-drive-sync/settings.json` compatibility,
     including `PDS_SYNC_ROOT` precedence.
   - Custom XDG autostart with `--minimized` and legacy-entry migration.
   - Existing FUSE/mount-point-aware file-manager opening.

Rust may decode and normalize protocol values, especially `uint64`, but must not
turn that decoding into domain decisions. No Rust UI components are planned.

### 3.3 Engine and Node ownership

- During the migration, `engine-go/` was the only sync engine and the owner of
  the Node sidecar; R8 replaced that with Rust `engine-rs/` and deleted the Go
  engine.
- Existing SQLite state, FUSE layout, auth/session loop, and sync semantics stay.
- Protocol changes must be additive for the NSH client, apart from correcting
  concrete wire regressions such as `Status.mode`.
- Existing engine, sidecar, protocol, soak, and kernel-FUSE tests are the safety
  net throughout the migration; after R8 the Rust engine owns those contracts.

## 4. Target layout

```text
nsh.json
nsh.lock
app/
  app.tsx                       # window, top-level phase, navigation
  native.ts                     # ONLY TS module importing `pds-native`
  routing.ts
  store/
    types.ts
    initial.ts
    reducer.ts                  # pure root and slice reducers
    selectors.ts                # pure presentation selectors
    store.ts                    # private slice signals + dispatch
  features/
    engine/
      protocol.ts               # checked runtime decoding, no native import
      effects.ts                # subscription and command effects
    lifecycle/
      app-lifecycle.ts          # tray, close, reopen, quit
      autostart.ts
    login/
    startup/
    overview/
    activity/
    conflicts/
    settings/
  components/                   # reusable presentational wrappers
  styles/                       # semantic NSH theme and typography tokens
  utils/                        # byte/time/plural formatting

ext/pds-native/
  Cargo.toml
  Cargo.lock
  src/
    lib.rs                      # registrations only
    engine.rs                   # public native engine API
    supervisor.rs               # spawn/retry/stop/reap
    connection.rs               # socket framing/reconnect/subscription
    protocol.rs                 # wire DTO normalization only
    discovery.rs
    startup.rs                  # argv and compatible settings
    linux.rs                    # autostart and folder opening

engine-rs/                      # Rust sync engine (current; replaced Go)
sidecar/                        # existing Node/Proton SDK sidecar
# mygo-shell/                   # removed in R8 (was one-release rollback)
```

The implementation adds `nsh.json`/`nsh.lock`, `nix/nsh.nix`, and
`nix/release.nix`; packaging stages the NSH runner, `nsh/` bundle, Rust
`pds-engine`, and vendored sidecar together under `/usr/lib/proton-drive-sync`.
At migration time that slot held the Go engine; R8 removed it.

Only `app/native.ts` may contain `from "pds-native"`. Add a CI check enforcing
that boundary.

## 5. UI architecture

### 5.1 State

Use independent signals for slices so a status update does not invalidate every
binding:

- `session`: phase, account, login, fatal error, active transition.
- `engine`: native generation, protocol instance/sequence, status, retry,
  mount/layout notices.
- `activity`: newest-first, capped at 500.
- `inbox`: conflicts and errored uploads.
- `preferences`: root, effective mode, cache cap, autostart state/error.

The root reducer is pure. Slice reducers preserve object identity when nothing
changed. `dispatch` updates changed slice signals inside one `batch`.

Feature-local state remains outside disposed page components where it must
survive navigation, notably the Activity filter and Settings dialog state.

### 5.2 Event flow

```text
Engine update (Go during migration; Rust after R8)
  → Rust connection
  → NSH `Engine.on("event", listener)` callback posted to TSX
  → checked decoder
  → pure reducer
  → changed slice signals
  → TSX bindings

User intent
  → shared TSX action
  → generation-checked native command
  → engine
```

Use NSH's documented `on(event, listener) -> Stop` subscription and
`Callback.post`/equivalent UI delivery. Do not introduce queue polling, a
`nextEngineEvent()` loop, or per-screen status timers. Create the subscription
from the mounted component body (or an equivalently long-lived owner), not from
a one-shot `effect`: the native delivery task inherits its owner's lifetime and
otherwise silently stops before the engine starts. This is covered by the real
production-entry smoke, not only fake-bridge tests.

Every native event carries:

- `generation`: changes for each supervised engine process generation.
- `seq`: native event ordering within that generation.
- A typed payload: starting, engine update, stopped, retry, retry exhausted.

Only a `starting` event may advance the reducer to a newer generation. Older
generations and duplicate sequences are ignored. Commands carry the generation
they target and stale commands are rejected by Rust.

Process stop reasons are explicit. Only quit and folder change intentionally
stop the process. Sign-out and mode switch restart engine sessions **inside the
same process** and must not poison later unexpected-crash retries.

### 5.3 Components and styling

Follow Polyglot's NSH conventions:

- Component bodies run once; use signals and fine-grained JSX bindings.
- Shared wrappers use reactive `split`, forward remaining native props, and put
  caller styles last.
- Reuse `nsh/base` controls rather than implementing Rust or bare-view controls.
- Use semantic theme tokens, typography variants, and shared geometry.
- Keep effects and I/O outside reducers and presentational components.
- Preserve focus states, accessible labels, and text equivalents for status.

Port the current dark palette into NSH semantic tokens. Do not add a light
palette or visual redesign during cutover. Preserve the current 1080×720 window,
900×620 minimum, sidebar/page structure, copy, dialogs, and activity cap.

Prefer `List` for the 500-entry activity surface rather than mounting every row
in one `Scroll`.

## 6. Original engine protocol work (historical; delivered by the former Go engine)

This section records the protocol work the migration needed before the NSH
shell could reach parity. It was implemented in the then-current Go engine and
is now maintained by Rust `engine-rs/`; the Go code itself was removed in R8.

The protocol at migration time was push-only and had no general snapshot. One-shot updates
can be lost before the UI connects, and socket EOF previously left the old MyGo UI with a
frozen UI. NSH needed a reliable additive boundary before feature parity work.

### 6.1 Correct existing wire regressions

1. `Status.mode` must emit `"mirror"` or `"placeholders"`, not display labels.
2. Restore a DB-backed `Inbox` producer:
   - parked remote conflicts from `remote_conflicted` rows;
   - errored uploads and their error text;
   - initial empty/non-empty emission and periodic/change updates;
   - matching Status counts;
   - no confusion with keep-both Activity conflict entries.
3. Reset inbox/status appropriately for a genuinely new engine session.

These are small boundary fixes, not sync-algorithm changes.

### 6.2 Add `Hello` / `Snapshot`

Request immediately after every native socket connect or reconnect:

```json
{"cmd":"Hello","protocol":1}
```

Response to that client only:

```json
{
  "update": "Snapshot",
  "protocol": 1,
  "instance": "engine-instance-id",
  "seq": "812",
  "phase": "running",
  "auth": {
    "state": "signed_in",
    "email": "a@b.c",
    "login_url": null,
    "user_code": null,
    "error": null
  },
  "status": {
    "state": "running",
    "mode": "placeholders",
    "cache_cap": null,
    "cache_used": "10737418240",
    "needs_sign_in": false,
    "sidecar_unavailable": false
  },
  "inbox": {"conflicts": [], "errored": []},
  "lifecycle": {
    "engine_started": true,
    "layout_migrated": false,
    "mount_error": null,
    "fatal": null
  }
}
```

The full Status payload retains its existing counts; they are abbreviated above
only for readability.

Semantics:

- Snapshot is authoritative and replace-only for auth/status/inbox/lifecycle.
- `status` is `null` until the engine produces a real Status and after a session
  reset; the UI must not invent an up-to-date mode or zero counts while waiting.
- `instance` changes for each engine process instance. A changed instance clears
  previous protocol state.
- `seq` identifies the last included engine update. Later updates advance it;
  a detected gap causes reconnect/`Hello`, not inference of missed auth state.
- Login URL/code and mount/fatal notices must be represented so late clients can
  recover one-shot updates.
- Snapshot excludes Activity initially. Activity remains a best-effort live UI
  feed and is retained across a same-process socket reconnect.
- MyGo never sends `Hello` and keeps its legacy stream behavior.
- Snapshot-capable clients must not silently lose critical lifecycle updates;
  disconnect/resnapshot is preferable to an undetected drop. Legacy client
  behavior need not change.
- `StartLogin` must flow through the same session snapshot/cache path as other
  updates.

Do not add command acknowledgements, watcher-readiness APIs, or broad protocol
versioning machinery unless the implementation shows they are necessary.

### 6.3 Numeric compatibility

QuickJS JSON numbers cannot safely represent every Go `uint64`.

- New Snapshot byte/count sequence fields that can exceed `2^53-1` use decimal
  strings; `cache_cap: null` means unlimited.
- Rust decodes legacy numeric `uint64` fields as `u64` and exposes strings to TSX.
- TSX uses strings or `BigInt` and converts to `Number` only after a safe-range
  check.
- Existing MyGo wire fields remain compatible.
- Bound Snapshot/Inbox payload sizes and raise the native line-buffer limit; do
  not retain the old Scanner-style 64 KiB ceiling.

## 7. Supervisor behavior to preserve or correct

Preserve:

- `PDS_ENGINE_BIN` precedence and packaged executable-adjacent discovery.
- Explicit `--root` and `--socket` arguments.
- Full environment inheritance, including `PDS_SIDECAR_*`, `PDS_SYNC_*`,
  `PDS_CACHE_CAP`, `XDG_*`, and `PATH`.
- 3-second initial socket-connect window, watching early process exit.
- One owner for wait/reap and a per-generation bounded 16 KiB stderr tail.
- Specific `Failed` diagnostics taking precedence over generic process exit.
- Five unexpected-exit retries with 1/2/4/8/16-second delays.
- Graceful `Shutdown`, then kill after 5 seconds if needed.
- No automatic retry for intentional process stops or missing executable.

Correct rather than port:

- Probe socket liveness before unlinking; never remove a live engine's socket.
- Reconnect after socket EOF while the child remains alive; do not spawn a
  duplicate engine.
- Reset the retry budget only after a stability window, not immediately on
  `EngineStarted`.
- Fence both process generation and individual socket connection.
- Clear every folder-change terminal transition, including failure.
- Keep sign-out/mode-switch separate from intentional process shutdown.
- Keep mount fallback notices until the session that created them ends.
- Investigate Linux process-group/parent-death cleanup in the spike; quit must
  not leave the engine or Node sidecar running.

SIGTERM engine hardening, sidecar queue semantics, and command acknowledgements
are separate engine follow-ups unless a spike proves them necessary for safe
NSH shutdown.

## 8. NSH versus Rust capability decisions

| Capability | Owner | Required proof |
|---|---|---|
| Window, hide/show/focus, close interception | NSH TSX | Close never stops sync; tray restores |
| Tray icon/menu/tooltip | NSH TSX | Works with SNI host and fails gracefully without one |
| Explicit quit and quit request | TSX + Rust stop | Engine stops before `Application.quit()` |
| Second instance/reopen | NSH TSX | Second launch focuses first, starts no engine |
| Packaged single instance | NSH manifest | Lock is effective before app entry/engine spawn |
| Browser login URL | NSH `openUrl` | Works from packaged/autostart launch |
| Engine spawn/env/cwd and Unix socket | Rust | Overrides and framing/reconnect tests |
| First-launch `--minimized` | Rust startup flags | No window flash; manual launch still shows |
| Autostart with hidden launch | Rust XDG helper | Entry uses launcher and `--minimized` |
| Existing settings.json | Rust or small platform helper | Upgrade preserves root and env override |
| FUSE-aware open folder | Rust | Placeholder root opens a file manager |
| Node sidecar discovery | Rust engine | Sibling package and overrides work unchanged |

NSH's built-in login-item writer is not sufficient if it cannot preserve the
required `--minimized` argument. Do not infer “opened at login” from whether
autostart is enabled.

The no-tray-host close policy must never strand the user with an invisible app.
A dynamic status-dot tray icon, primary-click behavior, new keyboard shortcuts,
and other SPEC enhancements are product decisions separate from basic parity.

## 9. Implementation phases and delegation lanes

### Phase 0A — Engine boundary corrections (✅ implemented; historical Go work)

Deliver:

- Status mode regression fix and tests.
- DB-backed Inbox producer and tests.
- `Hello`/Snapshot with auth/status/inbox/lifecycle, instance, and sequence.
- Legacy MyGo compatibility tests.
- Numeric and large-payload contract fixtures.

Gate: the then-current engine protocol/session/backend tests and new contract
tests passed; Rust `engine-rs/` now owns the same contract.

### Phase 0B — NSH/Rust lifecycle spike (✅ implemented)

Deliver:

- Pin NSH 0.7.2 consistently with Polyglot.
- Minimal `nsh.json`, TSX window/tray shell, and `ext/pds-native` scaffold.
- NSH subscription proof using `Callback.post` and automatic `Stop` cleanup.
- Native fake-engine supervisor tests for framing, generations, retries,
  reconnect, stderr, and shutdown.
- Real-engine smoke against an isolated root/socket once Phase 0A is available.
- `--minimized`, second-instance, custom autostart, and FUSE folder-open spikes.
- Early packaged directory smoke containing runner, `nsh/`, engine, and sidecar.

Gate: one packaged engine starts, emits a snapshot, hides/reopens, and quits
without orphan processes. Feature-screen implementation does not start before
this gate.

### Phase 1 — Pure TS core and design system (✅ implemented)

After the Phase 0 contracts stabilize, split into non-overlapping lanes:

1. **State lane:** protocol decoders, reducer, selectors, formatting, fake
   bridge, reducer/selector tests.
2. **UI foundation lane:** native theme tokens, shared components, routing,
   splash/failure/chrome, component tests and baseline screenshots.
3. **Lifecycle integration lane:** real native subscription, tray, close/reopen,
   second instance, autostart, startup flags, and graceful quit.

Gate: fake-engine end-to-end state tests plus a real read-only Overview.

### Phase 2 — Read-only surfaces and authentication (✅ implemented)

Port in order:

1. Splash, failure/retry, and application chrome.
2. Overview.
3. Activity with six filters, counts, and bounded list.
4. Conflicts after Inbox is available.
5. Login idle/waiting/URL/failed states and browser handoff.

Correct the current premature “up to date” state before the first Status and
use one shared badge/status selector across header, sidebar, and tray.

### Phase 3 — Commands and stateful workflows (✅ implemented; no-tray fallback deferred)

1. Pause/Resume, including guard-paused resume.
2. Cache cap.
3. Sign-out confirmation/reset.
4. Mode-switch confirmation and in-process session restart.
5. Folder validation, persistence, process restart, and failure recovery.
6. Autostart and minimized/single-instance behavior. The graceful no-tray
   close policy/host probe is deferred (see §12).

Do not navigate to Overview on every `EngineStarted`; retain Settings during
in-place mode/session restarts. Only initial startup/login chooses Overview.

### Phase 4 — Packaging and opt-in cutover (✅ implemented and packaged; acceptance pending)

- Stage a self-contained app directory containing the NSH runner, `nsh/`,
  Rust `pds-engine`, vendored `sidecar/`, licenses, and metadata. (At migration
  time this staged the Go engine; R8 removed it.)
- Keep engine and sidecar discovery sibling-based with environment overrides.
- Autostart points to the wrapper/launcher, never an unwrapped Nix binary.
- Move distro release builds to a platform satisfying NSH's GTK4/WebKitGTK
  requirements — the release workflow now uses Ubuntu 24.04 (GTK 4.6 on 22.04
  was insufficient).
- Update Nix, tarball, nfpm deb/rpm, install script, desktop metadata, release
  workflow, and version checks without unnecessarily replacing the Nix model.
  Implemented as the Nix release-artifact model: the package installs the
  pinned NSH tarball and adds the engine/sidecar; `PDS_ARTIFACT` overrides
  the pinned URL for local builds. (The engine is Rust `pds-engine` after R8.)
- Verify clean-machine startup without a repository checkout. (Pending.)
- Make NSH the default only after full acceptance; keep MyGo for one release.
  (NSH became the default; MyGo was removed in R8; clean-machine acceptance is
  still pending.)

### Phase 5 — Cleanup (✅ complete in R8)

- Remove `mygo-shell/` and obsolete MyGo-only dependencies/toolchain notes.
- Update `AGENT.md`, `SPEC.md`, README, screenshots, and release documentation.
- Record any SPEC-versus-implementation decisions explicitly.

Current state: docs are updated, NSH is the production shell, and R8 removed
`mygo-shell/`, `engine-go/`, and all Go build/rollback paths. Historical
research/screenshots are marked as such.

## 10. Verification strategy

### Existing safety net

The then-current engine, sidecar, protocol, soak, and FUSE tests stayed green via
`devenv test`. At the migration gate: 168 app tests passing + 1 skipped, and 60
`pds-native` tests passing + 1 ignored real-engine smoke. The current tree runs
180 app tests passing + 1 skipped and 72 native tests passing + 1 ignored;
R8 removed the Go leg, so those suites and the Rust engine are now the safety
net.

### New tests

- Engine protocol (originally Go, now Rust): Snapshot reconstruction for early
  events, reconnect, multi-client, sequence gaps, Inbox, mode enum, legacy
  goldens, large payloads.
- Rust: early exit/stderr, connect timeout, crash retries, stability window,
  stale generations/connections, EOF reconnect, stale/live socket, framing,
  invalid JSON, payload limits, intentional stops, shutdown timeout.
- TS pure: every update/phase, activity cap/filter, inbox replacement, retry
  precedence, all transitions, safe integer formatting, selectors.
- NSH component/headless: all login states, pages, dialogs, navigation, style
  forwarding, accessible labels, tray/window actions with a fake native bridge.
- Packaged: two launches produce one engine; hidden autostart; browser handoff;
  FUSE folder opening; engine/sidecar sibling discovery; no repo dependence.

### Visual and live acceptance

Current NSH runtime screenshots live in `docs/screenshots/` (packaged Login and
Overview); MyGo baselines remain historical only. Attach screenshots for visual
changes and recordings for login, pause/resume, mode switch, sign-out, folder
change, close/reopen, and failure recovery, as required by `AGENT.md`.

Run real acceptance with a scratch account and isolated root. Avoid repeated
Proton login attempts. Verify initial sync, upload, conflict/Inbox, pause/resume,
mode conversion, sign-out/sign-in, FUSE mount/unmount, crash recovery, and quit.
Packaged Login/Overview smoke has passed; clean-machine acceptance remains
pending.

## 11. Cutover definition of done

- [x] All Phase 0 gates and existing engine/sidecar tests pass.
- [x] NSH covers every current workflow and named correctness correction.
- [x] No duplicate engine can be started by reconnect, second instance, or old/new
  shell development workflows.
- [x] Hiding never interrupts sync; explicit quit leaves no engine/sidecar process.
- [x] Existing XDG settings and engine data survive upgrade.
- [ ] Packaged Nix/tar/deb/rpm paths pass their smoke tests. Nix/tar/deb/rpm
  staging passes in CI, but the published artifact hash and clean-machine smoke
  remain.
- [x] Packaged Login/Overview smoke and runtime screenshots are attached to the
  documentation; full scratch-account acceptance is still tracked separately.
- [x] Rollback to MyGo was available through the transition release; R8 removed
  it after the rollback window closed.

## 12. Deferred product/engine follow-ups

These findings are real but are not silently included in migration scope:

- **No tray-host probe in NSH 0.7.2.** `Tray.set` fails without a session
  StatusNotifierItem host, but the app cannot detect that before hiding. It
  keeps running window-only; closing the window leaves no visible icon, so the
  user must relaunch the app. A graceful no-tray close policy and a host probe
  are deferred.
- Keyboard shortcut/command-registry expansion beyond accessible controls.
- Dynamic tray status icons and other SPEC tray enhancements; the current tray
  is the app icon with a status tooltip and menu.
- Layout-migration notice and Activity.detail presentation.
- Guard-paused deletion review surface.
- Command acknowledgement protocol.
- Engine SIGTERM shutdown hardening and sidecar parent-death/queue hardening.
- Additional DB indexes or status/inbox polling optimization.
- Broader protocol redesign or a compiled/bundled Node sidecar.
