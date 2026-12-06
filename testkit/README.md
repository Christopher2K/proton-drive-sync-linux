# testkit — differential harness foundation (Wave 0)

Deterministic, isolated test foundation for the planned Rust engine rewrite
(`docs/research/rust-engine-migration.md` §6, `rust-engine-orchestration.md` W0).
The current Go engine is the behavioural reference: scenarios run it in an
isolated temp root with a fake or absent sidecar and record normalized
observations. Fixtures under `testkit/fixtures/` are owned by the Contract
agent and are intentionally not referenced or written here.

**Runtime:** Bun + TypeScript only. No npm dependencies were added.

```sh
bun test testkit/test
```

Set `PDS_REFERENCE_ENGINE=/path/to/pds-engine-go` and
`PDS_REFERENCE_RUST_ENGINE=/path/to/pds-engine` to reuse existing binaries;
otherwise the harness builds `engine-go/cmd/pds-engine-go` and
`engine-rs` (`cargo build --bin pds-engine`) once per process. Use freshly built
current binaries for the W6 gate.

## What is here

| Module | Purpose |
| --- | --- |
| `src/workspace.ts` | Unique temp workspace: sync root, state/XDG dirs, home, sockets, `TMPDIR`. Filters production `PDS_*`/XDG env. Owns cleanup assertions (no child groups, mounts, or sockets left). |
| `src/process.ts` | Process-group aware child wrapper: SIGTERM → wait → SIGKILL, no orphan sidecars. |
| `src/socket.ts` | Engine control socket client/collector with an explicit capture window (`resetCapture`, `captureUntilUpdate`). |
| `src/normalize.ts` | Normalizes instance IDs, sequence values (preserving gaps and order), timestamps, conflict timestamps, temp names and random IDs. Hashes (SHA-1/SHA-256) and ordering are not normalized. |
| `src/observe.ts` | Normalized socket updates, sidecar transcript, logical SQLite dump, filesystem tree hash. |
| `src/sidecar/fake-sidecar.ts` | Scripted NDJSON JSON-RPC sidecar (stdin/stdout) that records a transcript to a file. |
| `src/sidecar/script.ts` | Fake-sidecar script schema/defaults and path helper. |
| `src/scenario.ts` | Scenario contract + runner that starts an engine, wires observations, and always cleans up. `dbPathFallbacks` lets behavior scenarios find the DB in either layout; physical-layout assertions pass an explicit `dbPath`. |
| `src/reference.ts` | Locates/builds the Go reference and Rust engine binaries. |
| `src/layout.ts` | Rust-compatible per-root key, external state paths, and in-root/external DB candidates (validated against `fixtures/root-key`). |
| `src/drill.ts` | Multi-phase engine orchestration: scripted sidecar setup, start/shutdown/crash, transcript windows, state capture, root+state copying, and the `PDS_ENGINE_BIN` selector wrapper. `captureState` now also records external `roots/<key>/state.db`, `backing/`, and the `root`/`.layout-converted` markers. |
| `src/rollback.ts` | Cross-engine resume and bidirectional rollback drills (copied roots, no-re-download check, logical DB/filesystem/external-state comparison). Placeholder helpers hydrate through the real mount so `backing/` is non-empty before every transition. |
| `src/fuse.ts` | Real-FUSE prerequisites: `/dev/fuse`, setuid `fusermount3`/`fusermount`, native-disk classification, and loud `MountUnavailable`/`Failed` rejection. |
| `src/scenarios/go-reference.ts` | The two Wave-0 proof scenarios. |
| `src/scenarios/w3-remote.ts`, `w3-transfer.ts` | Remote-event, conflict, cursor, guard, trash, and download-retry scenarios. |
| `src/scenarios/w6.ts` | No-env first-run metadata, physical mirror layout, mid-transfer edit/delete/rename, default-mode FUSE battery, strict Status payload, and Activity vocabulary scenarios. |
| `src/scenarios/w6-strict.ts` | Deterministic full-window strict scenarios: default first-run startup, primed mirror startup, pinned-mtime local upload, non-retryable upload failure, and legacy in-root DB adoption (`LayoutMigrated` before `EngineStarted`, Snapshot `lifecycle.layout_migrated`). |
| `src/scenarios/w6-self-event.ts` | Mid-transfer self-event regression: the sidecar echoes the first upload (`node_created`/`node_updated`/`tree_refresh`) while a newer edit is pending, before the follow-up revision; asserts one node, no conflict copy, newest content, no own-head download. |

## Scenario contract

```ts
type ScenarioDefinition = {
  name: string;
  prepare(ws: IsolatedWorkspace): ScenarioPrepare | Promise<ScenarioPrepare>;
  run(ctx: ScenarioContext): Promise<void>;
};
```

`prepare` returns extra env (`PDS_SIDECAR_CMD`, script paths), extra engine args,
and what to capture (`dbPath`, `fsRoot`, `sidecarTranscript`, exclusions).
`run` drives the socket through `ctx.socket` (`send`, `waitForUpdate`,
`waitForSnapshot`, `resetCapture`, `captureUntilUpdate`). The runner always
terminates the process group and removes the workspace, then attaches a
`CleanupReport` to the observation.

An observation is:

```ts
{
  scenario, engine,
  socket: { updates, commands, protocolErrors },
  sidecar: { events, requestMethods },
  db: { tables: [{ name, columns, rows }] } | null,
  fs: { entries: [{ path, type, mode, size, sha256, ... }] } | null,
  cleanup: { workspaceRemoved, childrenReaped, mountsLeft, socketsRemoved }
}
```

`compareObservations` / `runDifferentialScenario` are the seam for running the
Go and Rust engines against the same scenario and comparing normalized output.

## Normalization policy

- **Instance IDs** become `<instance:1>`, `<instance:2>`, … in first-seen order,
  so an instance change remains visible.
- **`seq`** becomes `<seq:N>` relative to the first sequence seen for that
  instance. Gaps are preserved (`<seq:1>`, `<seq:3>`); array order is never
  sorted.
- **Timestamps** (`at_unix`, `updated_at`, `deleted_at`, ISO strings) become
  `<timestamp>`; conflict-copy stamps become `<conflict-timestamp>`.
- **Temp names / random transfer IDs / UUIDs / long hex IDs** become stable
  per-run tokens (`<tmp:1>`, `<transfer:1>`, `<uuid:1>`); identical raw values
  map to the same token.
- **Not normalized:** content hashes (`sha1`, `sha256`, `synced_sha1`), node UIDs
  supplied by fixtures, update order, command order, sidecar request order, or
  error/response interleaving.

## Multi-phase drills and host prerequisites

`runScenario` owns one engine per workspace. `src/drill.ts` and `src/rollback.ts`
add the surfaces the W6 gate needs without weakening the single-phase contract:

- **Cross-engine resume** runs several engines on the same isolated root.
- **Bidirectional rollback** copies a root *and* its per-root external state to a
  fresh path, re-keys it, and resumes through an `exec "$PDS_ENGINE_BIN" "$@"`
  wrapper — the production selection mechanism.
- A resume phase fails on any `drive.download`; logical DB rows, filesystem
  content, backing bytes, and the `root`/`.layout-converted` markers must also
  match the pre-resume capture.
- **Placeholder drills** (`runPlaceholderCrossEngineResume`,
  `runPlaceholderRollbackDrill`) hydrate every remote file through the real
  mount in the seed phase, then require each subsequent engine to reuse the
  external DB and backing bytes with zero downloads. Each phase records the
  live mount and asserts it is gone after shutdown.
- Crash drills SIGKILL the whole process group and restart on a new socket.

Mirror drills need no FUSE. Real-FUSE placeholder gates call
`requireRealFuse()`; a missing `/dev/fuse`, non-setuid helper, or non-native
filesystem throws `PREREQUISITE UNMET` instead of passing silently, and a
scenario that reports `MountUnavailable`/`Failed` fails via
`requireMountedObservation()`. Run timing-sensitive batteries on native disk,
never a virtiofs share.

## Current limitations

- Fake-sidecar defaults cover startup/auth/root/list/get/events + transfer
  controls. Upload/download/trash/rename responses must be scripted via
  `methods` (see `src/sidecar/script.ts`).
- Mirror scenarios run no FUSE mount. `w6-default-fuse` is the native-disk
  real-FUSE default-mode battery; `w4-placeholder` now fails loudly instead of
  returning early when a real mount is unavailable.
- **Known strict-parity failure:** none for the strict Activity vocabulary.
  `w6-strict-activity` passes: the Rust runtime now projects the legacy
  PascalCase Activity vocabulary (`Skipped`, `Uploaded`, …) exactly like Go's
  `backend.shellActivityKind`; both engines send `kind: "Skipped"` for a
  reserved/special path. Treat any change here as protocol drift, not a
  normalization detail.
- **Strict observation scope (deliberately not "full lifecycle"):**
  - Byte-for-byte (`compareObservations`, no projection) covers the W3 remote
    scenarios, the `SetCacheCap` Status payload, Activity vocabulary, the guard
    trip/resume/final window, and the legacy-adoption state surfaces.
  - First-run/mirror startup, local upload, and transfer-failure windows use
    per-stream payload strictness (`w6-strict-first-run`, `w6-strict-local`,
    `w6-strict-transfer`): the Activity pump and
    the Inbox/Status projection pumps are independent schedulers, so the
    relative position of `Activity` versus `Inbox`/`Status` is not stable
    (Rust's own `mirror_startup_*` test records the same Go caveat). Every
    payload, the order inside each stream, the sidecar requests, DB rows, and
    filesystem entries are still asserted exactly. This is a documented
    scheduler boundary, not "normalize the clock/order and compare nothing".
  - The transfer-failure Inbox regression covers a failure landing before the
    first post-ready pump tick; both engines must emit the same errored item
    exactly once rather than swallowing it as part of the initial snapshot.
  - Local-file mtimes are pinned in those scenarios; mtime is **not** added to
    the normalizer. Startup reserved-name coverage pre-creates both `.pds` and
    `.pds-vfs-backing` because Go materializes the in-root backing dir in plain
    mirror mode while Rust does not; the strict subject is reserved-name
    reporting, not which engine creates the dir. That incidental creation
    difference is recorded below rather than hidden.
  - The strict failed-download retry test compares the complete sidecar
    transcript as well as logical rows and updates; neither engine may rerun
    root/tree enumeration before the scheduled retry.
  - The mid-transfer self-event regression runs against both engines. Echoes of
    engine-uploaded heads (`node_created`/`node_updated`/`tree_refresh`) must
    preserve a newer pending edit, avoid conflict copies and own-head
    downloads, and converge on the newest content.
  - **Adoption Snapshot:** `LayoutMigrated` before `EngineStarted` and
    `lifecycle.layout_migrated = true` are asserted directly on both engines.
    The cross-engine comparison for legacy adoption covers the adopted DB,
    filesystem, sidecar transcript, commands, and cleanup; the Hello Snapshot's
    exact `seq`/`status` sections are not compared because whether a pump frame
    wins the race before the Hello response is scheduler-dependent.
- Additional probe-level drift: reading a hydrated placeholder after resume
  makes Go persist `nodes.mode` (e.g. `420`) from the backing file; Rust leaves
  it `NULL`. The rollback drills intentionally do not read after resume, so
  this does not weaken their no-download/DB/FS assertions.
- Only the control socket and sidecar stdio are observed. Filesystem watches,
  network calls, and in-process state are not.
- Logical DB dumps read a live-closed SQLite file (WAL-aware fallback copy).
  They exclude SQLite internals and do not assert physical page layout.
- The differential comparator expects both engines to accept the same CLI
  (`--root`, `--socket`) and sidecar env/command contract. A Rust engine adapter
  can be added as another `EngineCommand` without changing scenarios.
- Slow-client sequence gaps are not exercised yet; numeric gaps are preserved
  but the scenario window ends before pump races.
