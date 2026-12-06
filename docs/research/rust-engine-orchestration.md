# Rust engine migration — subagent orchestration plan

**Purpose:** execution plan and historical orchestration record for `docs/research/rust-engine-migration.md`.  
**Orchestrator:** this chat.  
**Mode:** complete historical record. R7 release acceptance was independently accepted, the Rust `pds-engine` became the packaged default, and R8 (2026-12-06) removed `engine-go/`, `mygo-shell/`, and every Go build/test/release/rollback path. Rust is the only engine. Tagged-release acceptance remains the outstanding product gate; no production-ready claim until it passes.
**Target:** Linux x86_64 only. No arm64 work.

## 1. Orchestration rules

1. **Go behavior was the specification during the port.** Agents ported the
   current tests and invariants, not the historical Rust wholesale. The ported
   Rust engine is independently code-accepted and was the packaged default; R8
   then removed the Go reference implementation and all rollback paths.
2. **One owner per file.** Every task lists paths it may edit. Shared files are
   owned by the orchestrator unless explicitly assigned.
3. **Contracts before parallelism.** Agents do not invent interfaces needed by
   another lane. The orchestrator lands or approves the interface first.
4. **No nested delegation.** Agents do the assigned work themselves and start no
   subagents.
5. **No autonomous git mutations.** No commit, push, branch, rebase, or release
   without an explicit user request.
6. **No production state.** Tests use isolated roots, sockets, XDG directories,
   fake sidecars, or a scratch account only at a named live gate.
7. **No UI rewrite.** `app/` is unchanged. `pds-native` changes are limited to
   additive engine discovery/verification.
8. **Small verified increments.** Each agent returns a compilable slice, focused
   tests, exact API changes, and unresolved integration issues.
9. **Fresh review tasks.** Cross-boundary review is a separate read-only task.
   Small review fixes are handled by the orchestrator; larger rework gets a new
   implementation task.
10. **Bounded machine use.** At most three implementation lanes run concurrently.
    Agents run focused checks; the orchestrator runs full builds. Cargo builds
    are serialized or use lane-specific target directories with a disk budget.
    Generated targets are cleaned before another full build.

## 1a. Current state (historical completion record)

The wave plan below is the historical execution record. As of R8:

- W0–W5 implementation and W6 independent code review are complete; the Rust
  engine is feature-complete and code-accepted.
- The aggregate `devenv test` is green, including the R7 testkit battery
  (differential, strict parity, real-kernel FUSE, bidirectional placeholder
  rollback). Cross-engine differential cases became historical in R8.
- W6 cutover/default and rollback are complete: R7 was independently accepted
  (clean Ubuntu 24.04 package and installed-app acceptance, authenticated
  scratch-account upload/trash/sign-out, packaged bidirectional rollback,
  portable static Rust and Go engines).
- W7 removal is complete. R8 deleted `engine-go/`, `mygo-shell/`, and all Go
  toolchain/build/test/package/rollback references. Rust `pds-engine` is the
  only engine. Do not claim production readiness or a release until the actual
  tagged release passes acceptance.

## 2. Ownership retained by the orchestrator

The orchestrator owns coordination and shared integration surfaces:

- `docs/research/rust-engine-migration.md` status and phase gates.
- `engine-rs/Cargo.toml`, `Cargo.lock`, `src/main.rs`, `src/cli.rs`, and module
  roots unless one lane explicitly owns them during initial scaffolding.
- `src/engine/mod.rs`: actor ownership and integration between workflow modules.
- `src/runtime/mod.rs`: top-level runtime wiring.
- Cross-lane API resolution and integration test runs.
- `app/`, final `pds-native` review, release defaults, and rollback switches.
- Final removal of `engine-go/`, `mygo-shell/`, and Go build references
  (completed in R8).
- Full `devenv test`, NSH/native suites, release staging, clean-machine and
  scratch-account acceptance.
- Conflict resolution, final commits only when explicitly requested, and user
  reporting.

Agents receive source context, owned paths, upstream contracts, required tests,
and explicit forbidden paths. They do not modify shared module roots to make a
local slice “fit”; they report the needed integration change instead.

## 3. Agent result contract

Every implementation agent returns:

1. Files changed and confirmation of path ownership.
2. Exported types/functions and semantics added or changed.
3. Tests added and commands run, with exact results.
4. Protocol/state/safety implications.
5. Integration steps required from the orchestrator.
6. Known gaps or rejected scope.

Every review agent returns findings ordered by severity, with absolute file
references and a recommended gate decision: accept, fix-before-integration, or
reject. A successful typecheck alone is not phase acceptance.

## 4. Dependency graph

```text
W0 Contracts + differential harness
  ├─ W1A Wire/control
  ├─ W1B State/layout/domain
  └─ W1C Sidecar/process
        └─ W2A Runtime/auth/session
  └─ W2B Store + actor API
        ├─ W3A Bootstrap/watcher/local writes
        ├─ W3B Remote events/conflicts/renames
        ├─ W3C Transfers/retry/trash/guard
        └─ W4B VFS plumbing (after Store API; kernel gate waits for W4A)
              └─ W4A Placeholder/write-through
                    └─ W4C Full FUSE integration
                          └─ W5 Packaged coexistence
                                └─ W6 Review/default/rollback
                                      └─ W7 MyGo and Go removal
```

W1 lanes are parallel after W0. W3 lanes are parallel only after the actor and
Store interfaces are integrated. Packaging starts only after real-kernel FUSE
passes. Final deletions are sequential and never parallelized.

## 5. Execution waves

### W0 — Contract and safety foundation

**Goal:** R0 complete before `engine-rs` behavior expands.

| Agent | Assignment | Exclusive paths |
|---|---|---|
| **Contract agent** | Shared command/update/Snapshot fixtures, DB schema/root-key vectors, Go and pds-native fixture consumers | `testkit/fixtures/**`, specifically assigned Go test files, `ext/pds-native` test files only |
| **Harness agent** | Deterministic fake-sidecar runner, scenario format, normalized observations, Go reference capture | `testkit/**` except `testkit/fixtures/**` |
| **Safety agent** | Per-root advisory lock design and minimal Go implementation/tests; coexistence threat model | specifically assigned Go lock files/tests and `docs/research/` safety note |

Orchestrator responsibilities:

- Create the initial `engine-rs/` skeleton only if needed by the harness.
- Reconcile fixture naming and ensure tests never use a production root.
- Run the complete existing Go/NSH/native suites.

**W0 gate:** Go reference scenarios pass repeatedly on native disk; fixtures are
stable; both current consumers validate them; root locking is tested.

### W1 — Independent foundation lanes

| Agent | Assignment | Exclusive paths |
|---|---|---|
| **Wire/control agent** | Command/update DTOs, Snapshot hub, Unix listener, bounded clients, late failure, instance/seq, Hello, control tests | `engine-rs/src/wire/**`, `engine-rs/src/control/**`, corresponding control tests |
| **State agent** | Domain paths/conflict/guard/retry/clock, SQLite/migrations/queries, root key, mode/cache/layout conversion | `engine-rs/src/domain/**`, `state/**`, `layout/**`, corresponding tests |
| **Sidecar agent** | JSON-RPC correlation/cancellation, notification stream, discovery/spawn/reap, scripted mock | `engine-rs/src/sidecar/**`, sidecar contract tests |

The orchestrator owns CLI/main/module roots and integrates all three. The Rust
engine binds the socket before sidecar startup. Production sidecar failure is
fatal; stub mode is explicit and test-only.

**W1 gate:** shared wire goldens, DB bidirectional compatibility, root-key and
layout vectors, sidecar contract tests, signal cleanup, and pds-native smoke.

### W2 — Runtime and Store contracts

| Agent | Assignment | Exclusive paths |
|---|---|---|
| **Runtime agent** | Auth gate, login URL/code flow, sign-out ordering, mode-switch loop, status/inbox/activity pumps | `engine-rs/src/runtime/**`, runtime tests |
| **Store agent** | Store API, snapshots, queues/priority, hydration generations, handles, pin/open/dirty-safe LRU, wake notification | `engine-rs/src/store/**`, Store tests |
| **Actor architect** | Engine command/handle API, actor event sources, cancellation/readiness, module boundaries; no sync workflows yet | `engine-rs/src/engine/mod.rs`, actor tests only |

The actor architect is optional: if the surface is small, the orchestrator owns
it directly. Runtime and Store must not modify the actor to resolve dependencies.

**W2 gate:** runtime auth/restart tests, complete Store battery, actor cancellation
and command tests, and no orphan Node process. Live scratch-account acceptance is
deferred to packaged opt-in instead of blocking the mirror implementation.

### W3 — Mirror engine workflow lanes

The orchestrator first integrates actor + Store + runtime. Only then launch:

| Agent | Assignment | Exclusive paths |
|---|---|---|
| **Local pipeline agent** | Bootstrap/recovery, initial sync/local scan, watcher/debounce, local create/edit/hash/upload | `engine/bootstrap.rs`, `initial_sync.rs`, `watcher.rs`, `local_upload.rs`, named tests |
| **Remote pipeline agent** | Cursor/event application, ancestors, remote delete/rename/rekey, keep-both conflict paths/copies | `engine/remote_events.rs`, `conflicts.rs`, named tests |
| **Transfer/policy agent** | Download/install safety, transfer correlation/pause/cancel, retry/error classification, trash/guard/drain | `engine/download.rs`, `transfer.rs`, `trash.rs`, named tests |

The orchestrator owns `engine/mod.rs`, resolves event ordering, and runs the
differential harness after each lane. No lane changes shared actor semantics
without returning to integration first.

**W3 gate:** every current mirror behavior is covered by ported or differential
tests; mirror soak and crash recovery pass; live scratch-account mirror E2E
passes; Go/Rust roots remain interchangeable.

### W4 — Placeholder and VFS lanes

| Agent | Assignment | Exclusive paths | Start condition |
|---|---|---|---|
| **Placeholder agent** | Publish, hydration, pins, eviction, write-through, vanished grace, Store drain, conversion integration | `engine/placeholder.rs`, `write_through.rs`, `store_drain.rs`, placeholder tests | W3 accepted |
| **VFS agent** | fuser tree/overlay/handles and mount preflight using historical Rust only as plumbing reference | `engine-rs/src/vfs/**`, VFS unit tests | Store API frozen; may overlap W3/W4A |
| **FUSE integration agent** | Backend probe/mount ordering, real-kernel scenarios, signal/stale-mount recovery | specifically assigned runtime mount adapter/tests, no VFS internals | W4A + VFS unit review accepted |

**W4 gate:** placeholder/differential suites and full real-kernel FUSE battery
pass on native disk: hydration races, revision writes, O_TRUNC/O_APPEND, offset
writes, mmap, truncate-grow, rename-over-open, unlink-while-open, statfs,
special files, stale mounts, SIGTERM cleanup.

### W5 — Packaging and coexistence

**Status:** historical. During coexistence both binaries were staged and
checked, and the R7 flip made Rust the packaged default with Go retained for the
one-release rollback. R8 removed the Go engine and now stages only `pds-engine`.

| Agent | Assignment | Exclusive paths |
|---|---|---|
| **Adapter agent** | Additive `pds-engine` discovery if desired, PDS_ENGINE_BIN tests, real Rust-engine smoke; no app changes | `ext/pds-native/src/discovery.rs`, discovery/supervisor smoke tests |
| **Nix agent** | Rust engine build, both-engine staging, `--set-default`, flake/devshell/version integration | `nix/**`, `flake.nix`, `devenv.nix`, specifically assigned version scripts |
| **Release agent** | CI/release Rust build, dual-engine stage/install/check, nfpm and clean-machine package harness | `.github/workflows/**`, `packaging/**` |
| **Documentation agent** | Opt-in/rollback instructions and acceptance evidence | `README.md`, `docs/**`; no AGENT/SPEC status until the orchestrator accepts the gate |

No agent flips the default in W5. Both engines were staged and independently
verified. `app/` remains untouched.

**W5 gate:** unchanged NSH tests against both engines; Nix/tar/deb/rpm opt-in;
clean Ubuntu 24.04 x86_64 package smoke; visual/terminal evidence.

### W6 — Default, rollback, and independent review

**Status:** complete. Independent review/code acceptance passed, the packaged
default flipped to Rust with the Go rollback retained, the bidirectional
packaged rollback drill passed, and R7 release acceptance was independently
accepted.

Run sequentially:

1. **Review agent:** read-only safety/correctness review of the complete Rust
   engine, differential gaps, protocol drift, lifecycle, and unsafe code.
2. **Cutover agent:** default Rust while retaining Go rollback, if review accepts.
3. **Rollback agent:** explicit bidirectional root and packaged rollback drill,
   preferably as a separate verification-only task.
4. **Orchestrator:** acceptance decision and documentation status update.

**W6 gate:** no review blockers; no re-download/DB drift; no orphan process or
stale mount; full release acceptance and required visual evidence.

### W7 — Removal

**Status: complete in R8 (2026-12-06).** The NSH and Rust rollback windows and
acceptance closed; removal was sequential, with no parallel removal agents.

1. Orchestrator removed `mygo-shell/` after its NSH rollback window.
2. Orchestrator removed `engine-go/` after the Rust rollback window.
3. One cleanup agent handled mechanical toolchain/reference removal after the
   deletion decision, with an explicit file list.
4. One fresh reviewer checked for remaining Go/MyGo build references and missing
   documentation updates.

**W7 gate:** only clearly historical references remain; full devenv/NSH/Cargo/Nix
and clean-machine release checks pass.

## 6. Prompt template

Each delegated task receives this structure:

```text
Goal: <one gate or workflow>
Baseline: <current accepted commit/state>
Read: AGENT.md, SPEC.md, docs/research/rust-engine-migration.md,
      docs/research/rust-engine-orchestration.md
Owned paths: <exact paths>
Upstream contracts: <accepted APIs/fixtures>
Required behavior: <specific invariants>
Forbidden: other paths, nested agents, git mutations, production roots/accounts
Tests: <focused tests and expected gate>
Return: files, API, tests/results, integration needs, unresolved issues
```

Do not send an agent a whole phase without a concrete path/API assignment. Do not
reuse a completed review thread for a new review; create a fresh review task with
current findings and objections.

## 7. Resource and safety controls

- Maximum three concurrent implementation agents; fewer while integrating shared
  actor code.
- Focused tests run in the agent's lane. Full Cargo/NSH builds run centrally or
  serially to avoid target locks and disk pressure.
- Use isolated roots under the approved temporary area and unique sockets/XDG
  paths per lane. Never run Go and Rust against the same live root concurrently.
- Clean generated target directories between heavy waves; do not let parallel
  agents fill the disk.
- Live auth happens only at named gates with a scratch account. Never repeatedly
  exercise rate-limited login endpoints for routine checks.
- FUSE tests run on native disk with the required setuid helper and explicit
  cleanup. Failed cleanup is a gate failure.
- Every PR receives screenshots/video or terminal/differential evidence according
  to AGENT.md. No commits or releases are implied by completing a wave.

## 8. Initial launch — completed

Wave 0 was executed with three DeepSeek V4.1 Flash lanes:

1. Contract fixtures and current consumers — implemented and reviewed.
2. Differential harness and deterministic fake sidecar — implemented and reviewed.
3. Per-root locking and coexistence safety — implemented and reviewed.

The full W0 gate was accepted: sidecar, testkit, NSH, and native checks passed,
with 171 passing tests plus one skipped. One known Go timing assertion failed in
the loaded full run and passed in isolation; it is recorded rather than hidden.
The rewrite continued through the later waves and reached independent code
acceptance; R6/R7 acceptance is recorded and R8 removal is tracked in the
migration plan's current-state and checklist sections.
