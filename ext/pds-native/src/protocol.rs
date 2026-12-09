//! Wire decode and native event envelopes.
//!
//! The engine speaks the legacy JSON-line protocol: an update line has an
//! `update` name and optional flattened fields. A `Hello` command returns a
//! `Snapshot` update. This module decodes both without making domain
//! decisions: auth/status/inbox/lifecycle stay as the engine sent them.
//!
//! QuickJS numbers cannot represent every engine `uint64`. Legacy numeric
//! `uint64` fields are decoded with serde into `u64` and exposed to TSX as
//! decimal strings (`cache_cap`, `cache_used`, Snapshot `seq`).

use nsh_core::prelude::{JsObject, PropEnum};
use serde::{Deserialize, Deserializer, de};

/// One terminally-errored upload from the legacy `Inbox` update.
#[derive(Debug, Clone, Default, Deserialize, JsObject)]
pub struct ErroredItem {
    /// Path relative to the sync root.
    pub path: String,
    /// Engine-provided error text.
    pub error: String,
}

/// A decoded legacy update, forwarded to TSX.
///
/// Every optional field is absent (`undefined` in TSX) when the engine did
/// not send it, so the reducer can distinguish "unchanged" from "cleared".
#[derive(Debug, Clone, Default, JsObject)]
pub struct UpdatePayload {
    /// Update name (`Status`, `AuthOk`, `Failed`, ...).
    pub update: String,
    /// Signed-in account email (`AuthOk`).
    #[prop(skip_none)]
    pub email: Option<String>,
    /// Fork-login URL (`LoginUrl`).
    #[prop(skip_none)]
    pub url: Option<String>,
    /// Fork-login user code (`LoginUrl`).
    #[prop(skip_none)]
    pub user_code: Option<String>,
    /// Failure or notice text (`Failed`, `LoginFailed`, `MountUnavailable`).
    #[prop(skip_none)]
    pub error: Option<String>,
    /// Stop reason (`Exited`).
    #[prop(skip_none)]
    pub reason: Option<String>,

    /// Engine state (`running`, `paused`, `guard-paused`).
    #[prop(skip_none)]
    pub state: Option<String>,
    /// Count of synced nodes.
    #[prop(skip_none)]
    pub synced_nodes: Option<i64>,
    /// Count of dirty nodes.
    #[prop(skip_none)]
    pub dirty_nodes: Option<i64>,
    /// Count of queued tombstones.
    #[prop(skip_none)]
    pub queued_tombstones: Option<i64>,
    /// Count of errored nodes.
    #[prop(skip_none)]
    pub errored_nodes: Option<i64>,
    /// Count of conflicted nodes.
    #[prop(skip_none)]
    pub conflicted_nodes: Option<i64>,
    /// Effective sync mode (`mirror` or `placeholders`).
    #[prop(skip_none)]
    pub mode: Option<String>,
    /// Backing-cache cap in bytes as a decimal string; null/absent means
    /// unlimited.
    #[prop(skip_none)]
    pub cache_cap: Option<String>,
    /// Backing-cache usage in bytes as a decimal string.
    #[prop(skip_none)]
    pub cache_used: Option<String>,
    /// Whether the engine needs a sign-in.
    #[prop(skip_none)]
    pub needs_sign_in: Option<bool>,
    /// Whether the Node sidecar is unavailable.
    #[prop(skip_none)]
    pub sidecar_unavailable: Option<bool>,

    /// Engine process instance id; changes when the engine process
    /// restarts.
    #[prop(skip_none)]
    pub instance: Option<String>,
    /// Engine broadcast sequence, as a decimal string. A gap makes
    /// the bridge request a fresh Snapshot.
    #[prop(skip_none)]
    pub seq: Option<String>,

    /// Activity timestamp (Unix seconds).
    #[prop(skip_none)]
    pub at_unix: Option<i64>,
    /// Activity kind.
    #[prop(skip_none)]
    pub kind: Option<String>,
    /// Activity path.
    #[prop(skip_none)]
    pub path: Option<String>,
    /// Activity detail.
    #[prop(skip_none)]
    pub detail: Option<String>,

    /// Parked remote conflicts (`Inbox`).
    #[prop(skip_none)]
    pub conflicts: Option<Vec<String>>,
    /// Terminally-errored uploads (`Inbox`).
    #[prop(skip_none)]
    pub errored: Option<Vec<ErroredItem>>,
    /// Dirty upload paths (`Inbox`).
    #[prop(skip_none)]
    pub pending: Option<Vec<String>>,
}

/// Authority state from a `Snapshot`.
#[derive(Debug, Clone, Default, Deserialize, JsObject)]
#[serde(default)]
pub struct SnapshotAuth {
    /// `signed_in`, `signed_out`, `waiting`, ...
    pub state: String,
    /// Signed-in account email.
    pub email: Option<String>,
    /// Pending fork-login URL.
    pub login_url: Option<String>,
    /// Pending fork-login user code.
    pub user_code: Option<String>,
    /// Last auth failure.
    pub error: Option<String>,
}

/// Status from a `Snapshot`. Counts mirror the legacy Status payload as
/// decimal strings.
#[derive(Debug, Clone, Default, Deserialize, JsObject)]
#[serde(default)]
pub struct SnapshotStatus {
    /// Engine state.
    pub state: String,
    /// Effective sync mode (`mirror` or `placeholders`).
    pub mode: String,
    /// Backing-cache cap as a decimal string; null means unlimited.
    #[serde(deserialize_with = "de_opt_u64_string")]
    pub cache_cap: Option<String>,
    /// Backing-cache usage as a decimal string.
    #[serde(deserialize_with = "de_u64_string")]
    pub cache_used: String,
    /// Whether the engine needs a sign-in.
    pub needs_sign_in: bool,
    /// Whether the Node sidecar is unavailable.
    pub sidecar_unavailable: bool,
    /// Count of synced nodes, as a decimal string.
    #[serde(deserialize_with = "de_u64_string")]
    pub synced_nodes: String,
    /// Count of dirty nodes, as a decimal string.
    #[serde(deserialize_with = "de_u64_string")]
    pub dirty_nodes: String,
    /// Count of queued tombstones, as a decimal string.
    #[serde(deserialize_with = "de_u64_string")]
    pub queued_tombstones: String,
    /// Count of errored nodes, as a decimal string.
    #[serde(deserialize_with = "de_u64_string")]
    pub errored_nodes: String,
    /// Count of conflicted nodes, as a decimal string.
    #[serde(deserialize_with = "de_u64_string")]
    pub conflicted_nodes: String,
}

/// Inbox from a `Snapshot`.
#[derive(Debug, Clone, Default, Deserialize, JsObject)]
#[serde(default)]
pub struct SnapshotInbox {
    /// Parked remote conflicts.
    pub conflicts: Vec<String>,
    /// Terminally-errored uploads.
    pub errored: Vec<ErroredItem>,
    /// Dirty upload paths.
    pub pending: Vec<String>,
}

/// Lifecycle notices from a `Snapshot`.
#[derive(Debug, Clone, Default, Deserialize, JsObject)]
#[serde(default)]
pub struct SnapshotLifecycle {
    /// The engine reached its started state.
    pub engine_started: bool,
    /// A layout migration ran in this session.
    pub layout_migrated: bool,
    /// Mount fallback notice, kept for this session.
    pub mount_error: Option<String>,
    /// Fatal engine error, if any.
    pub fatal: Option<String>,
}

/// Authoritative engine snapshot.
#[derive(Debug, Clone, Default, Deserialize, JsObject)]
#[serde(default)]
pub struct Snapshot {
    /// Protocol version answered by this snapshot.
    pub protocol: u32,
    /// Engine process instance id; a change clears prior protocol state.
    pub instance: String,
    /// Last engine update included in the snapshot, as a decimal string.
    #[serde(deserialize_with = "de_u64_string")]
    pub seq: String,
    /// Engine phase (`starting`, `running`, `failed`, ...).
    pub phase: String,
    /// Auth state.
    pub auth: SnapshotAuth,
    /// Status state; null/absent until the engine produces its first Status.
    pub status: Option<SnapshotStatus>,
    /// Inbox state.
    pub inbox: SnapshotInbox,
    /// Lifecycle notices.
    pub lifecycle: SnapshotLifecycle,
}

/// What a decoded line contains.
#[derive(Debug, Clone)]
pub(crate) enum Incoming {
    /// A full authoritative snapshot.
    Snapshot(Snapshot),
    /// A legacy push update.
    Update(UpdatePayload),
}

/// Decodes one JSON line. Invalid JSON is rejected; a Snapshot that fails
/// its extended decode is surfaced as an `Update` with `update: "Snapshot"`
/// and an `error`, so an integration mismatch is visible rather than silent.
pub(crate) fn decode_line(line: &str) -> Result<Incoming, serde_json::Error> {
    let value: serde_json::Value = serde_json::from_str(line)?;
    if value.get("update").and_then(serde_json::Value::as_str) == Some("Snapshot") {
        return match serde_json::from_value::<Snapshot>(value) {
            Ok(snapshot) => Ok(Incoming::Snapshot(snapshot)),
            Err(error) => Ok(Incoming::Update(UpdatePayload {
                update: "Snapshot".to_owned(),
                error: Some(format!("Snapshot decode failed: {error}")),
                ..UpdatePayload::default()
            })),
        };
    }
    let wire: WireUpdate = serde_json::from_value(value)?;
    Ok(Incoming::Update(UpdatePayload::from(wire)))
}

/// The legacy wire shape, before `u64` normalization.
#[derive(Debug, Default, Deserialize)]
struct WireUpdate {
    update: String,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    user_code: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    reason: Option<String>,

    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    synced_nodes: Option<i64>,
    #[serde(default)]
    dirty_nodes: Option<i64>,
    #[serde(default)]
    queued_tombstones: Option<i64>,
    #[serde(default)]
    errored_nodes: Option<i64>,
    #[serde(default)]
    conflicted_nodes: Option<i64>,
    #[serde(default)]
    mode: Option<String>,
    #[serde(default, deserialize_with = "de_opt_u64_string")]
    cache_cap: Option<String>,
    #[serde(default, deserialize_with = "de_opt_u64_string")]
    cache_used: Option<String>,
    #[serde(default)]
    needs_sign_in: Option<bool>,
    #[serde(default)]
    sidecar_unavailable: Option<bool>,
    #[serde(default)]
    instance: Option<String>,
    #[serde(default, deserialize_with = "de_opt_u64_string")]
    seq: Option<String>,

    #[serde(default)]
    at_unix: Option<i64>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    detail: Option<String>,

    #[serde(default)]
    conflicts: Option<Vec<String>>,
    #[serde(default)]
    errored: Option<Vec<ErroredItem>>,
    #[serde(default)]
    pending: Option<Vec<String>>,
}

impl From<WireUpdate> for UpdatePayload {
    fn from(wire: WireUpdate) -> Self {
        Self {
            update: wire.update,
            email: wire.email,
            url: wire.url,
            user_code: wire.user_code,
            error: wire.error,
            reason: wire.reason,
            state: wire.state,
            synced_nodes: wire.synced_nodes,
            dirty_nodes: wire.dirty_nodes,
            queued_tombstones: wire.queued_tombstones,
            errored_nodes: wire.errored_nodes,
            conflicted_nodes: wire.conflicted_nodes,
            mode: wire.mode,
            cache_cap: wire.cache_cap,
            cache_used: wire.cache_used,
            needs_sign_in: wire.needs_sign_in,
            sidecar_unavailable: wire.sidecar_unavailable,
            instance: wire.instance,
            seq: wire.seq,
            at_unix: wire.at_unix,
            kind: wire.kind,
            path: wire.path,
            detail: wire.detail,
            conflicts: wire.conflicts,
            errored: wire.errored,
            pending: wire.pending,
        }
    }
}

/// A `u64` sent as a JSON number or as a decimal string.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Numeric {
    Number(u64),
    Text(String),
}

impl Numeric {
    fn into_u64(self) -> Result<u64, String> {
        match self {
            Numeric::Number(value) => Ok(value),
            Numeric::Text(text) => text
                .parse::<u64>()
                .map_err(|_| format!("`{text}` is not a non-negative 64-bit integer")),
        }
    }
}

fn de_u64_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Numeric::deserialize(deserializer)?;
    value
        .into_u64()
        .map(|n| n.to_string())
        .map_err(de::Error::custom)
}

fn de_opt_u64_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<Numeric>::deserialize(deserializer)?;
    match value {
        None => Ok(None),
        Some(value) => value
            .into_u64()
            .map(|n| Some(n.to_string()))
            .map_err(de::Error::custom),
    }
}

/// Sync mode accepted by `SetMode`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PropEnum)]
pub enum SyncMode {
    /// Files are materialized in the root.
    #[default]
    #[prop(rename = "mirror")]
    Mirror,
    /// The root is a FUSE placeholder view.
    #[prop(rename = "placeholders")]
    Placeholders,
}

/// Typed commands sent to the engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WireCommand {
    /// Protocol handshake requesting a Snapshot.
    Hello,
    /// Begins the fork-login flow.
    StartLogin,
    /// Freezes queues and event application.
    Pause,
    /// Resumes queues and event application.
    Resume,
    /// Signs out and clears the session.
    SignOut,
    /// Applies a live cache cap; `None` means unlimited.
    SetCacheCap(Option<u64>),
    /// Retries one dirty upload by root-relative path.
    RetryUpload(String),
    /// Deletes one dirty local file by root-relative path.
    DeleteLocal(String),
    /// Requests a sync-mode switch.
    SetMode(SyncMode),
    /// Intentional engine shutdown.
    Shutdown,
}

impl WireCommand {
    /// The JSON line, including its trailing newline.
    pub(crate) fn line(&self) -> String {
        let value = match self {
            WireCommand::Hello => serde_json::json!({"cmd": "Hello", "protocol": 1}),
            WireCommand::StartLogin => serde_json::json!({"cmd": "StartLogin"}),
            WireCommand::Pause => serde_json::json!({"cmd": "Pause"}),
            WireCommand::Resume => serde_json::json!({"cmd": "Resume"}),
            WireCommand::SignOut => serde_json::json!({"cmd": "SignOut"}),
            WireCommand::SetCacheCap(cap) => serde_json::json!({"cmd": "SetCacheCap", "cap": cap}),
            WireCommand::RetryUpload(path) => {
                serde_json::json!({"cmd": "RetryUpload", "path": path})
            }
            WireCommand::DeleteLocal(path) => {
                serde_json::json!({"cmd": "DeleteLocal", "path": path})
            }
            WireCommand::SetMode(mode) => {
                let mode = match mode {
                    SyncMode::Mirror => "mirror",
                    SyncMode::Placeholders => "placeholders",
                };
                serde_json::json!({"cmd": "SetMode", "mode": mode})
            }
            WireCommand::Shutdown => serde_json::json!({"cmd": "Shutdown"}),
        };
        let mut line = value.to_string();
        line.push('\n');
        line
    }
}

// --- Native envelopes -------------------------------------------------------

/// The payload kind of a native engine event.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PropEnum)]
pub enum EngineEventKind {
    /// A new supervised process generation is starting.
    #[default]
    Starting,
    /// One legacy engine update.
    Update,
    /// An authoritative Snapshot (after Hello/reconnect).
    Snapshot,
    /// The supervised process stopped.
    Stopped,
    /// An unexpected exit scheduled a retry.
    Retry,
    /// The retry budget is exhausted.
    RetryExhausted,
}

/// What a `starting` event names.
#[derive(Debug, Clone, Default, JsObject)]
pub struct StartingInfo {
    /// Resolved engine executable.
    pub binary: String,
    /// How the executable was resolved (`env`, `adjacent`, `path`, `repo`).
    pub source: String,
    /// Explicit `--root` argument.
    pub root: String,
    /// Explicit `--socket` argument.
    pub socket: String,
}

/// What a `stopped` event names.
#[derive(Debug, Clone, Default, JsObject)]
pub struct StopInfo {
    /// `shutdown` for an intentional stop, `exited` otherwise.
    pub reason: String,
    /// Whether the stop was requested through `Engine.stop`.
    pub intentional: bool,
    /// Exit status, when the process exited normally.
    pub code: Option<i32>,
    /// Signal that ended the process, when one did (`SIGKILL`, ...).
    pub signal: Option<String>,
    /// Bounded stderr tail from this generation.
    pub stderr: String,
    /// Root cause: the engine's `Failed` text when it sent one, else the
    /// socket/exit diagnostic.
    pub error: Option<String>,
}

/// What a `retry` event names.
#[derive(Debug, Clone, Default, JsObject)]
pub struct RetryInfo {
    /// One-based retry attempt.
    pub attempt: u32,
    /// Total attempts allowed before exhaustion.
    pub max_attempts: u32,
    /// Delay before the retry starts.
    pub delay_ms: u64,
    /// Root cause of the exit.
    pub error: Option<String>,
}

/// One native engine event. `generation` changes for every supervised
/// process generation (including retries); `seq` is monotonic within that
/// generation. Stale generations and duplicate sequences are the reducer's
/// to ignore.
#[derive(Debug, Clone, Default, JsObject)]
pub struct EngineEvent {
    /// Process generation.
    pub generation: u64,
    /// Native event ordering within the generation.
    pub seq: u64,
    /// Payload kind.
    pub kind: EngineEventKind,
    /// Present on `starting`.
    #[prop(skip_none)]
    pub starting: Option<StartingInfo>,
    /// Present on `update`.
    #[prop(skip_none)]
    pub update: Option<UpdatePayload>,
    /// Present on `snapshot`.
    #[prop(skip_none)]
    pub snapshot: Option<Snapshot>,
    /// Present on `stopped`.
    #[prop(skip_none)]
    pub stop: Option<StopInfo>,
    /// Present on `retry`.
    #[prop(skip_none)]
    pub retry: Option<RetryInfo>,
    /// A retry-exhausted or other non-stop diagnostic.
    #[prop(skip_none)]
    pub error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_u64_fields_become_decimal_strings() {
        let decoded = decode_line(
            r#"{"update":"Status","state":"running","cache_used":9007199254740993,"cache_cap":18446744073709551615}"#,
        )
        .expect("valid status");
        let Incoming::Update(update) = decoded else {
            panic!("expected an update");
        };
        assert_eq!(update.cache_used.as_deref(), Some("9007199254740993"));
        assert_eq!(update.cache_cap.as_deref(), Some("18446744073709551615"));
    }

    #[test]
    fn status_accepts_string_u64_fields() {
        let decoded = decode_line(
            r#"{"update":"Status","cache_used":"12345678901234567890","cache_cap":"42"}"#,
        )
        .expect("valid status");
        let Incoming::Update(update) = decoded else {
            panic!("expected an update");
        };
        assert_eq!(update.cache_used.as_deref(), Some("12345678901234567890"));
        assert_eq!(update.cache_cap.as_deref(), Some("42"));
    }

    #[test]
    fn snapshot_decodes_without_domain_decisions() {
        let line = r#"{
            "update":"Snapshot","protocol":1,"instance":"inst-1","seq":812,
            "phase":"running",
            "auth":{"state":"signed_in","email":"a@b.c","login_url":null,"user_code":null,"error":null},
            "status":{"state":"running","mode":"placeholders","cache_cap":null,
                      "cache_used":9007199254740993,"needs_sign_in":false,
                      "sidecar_unavailable":false,"synced_nodes":"3","dirty_nodes":"2",
                      "queued_tombstones":"1","errored_nodes":"0","conflicted_nodes":"1"},
            "inbox":{"conflicts":["a/b"],"errored":[{"path":"c","error":"nope"}]},
            "lifecycle":{"engine_started":true,"layout_migrated":false,
                         "mount_error":null,"fatal":null}
        }"#;
        let decoded = decode_line(line).expect("valid snapshot");
        let Incoming::Snapshot(snapshot) = decoded else {
            panic!("expected a snapshot");
        };
        assert_eq!(snapshot.seq, "812");
        assert_eq!(snapshot.instance, "inst-1");
        assert_eq!(snapshot.phase, "running");
        let status = snapshot.status.expect("status section");
        assert_eq!(status.mode, "placeholders");
        assert_eq!(status.cache_cap, None);
        assert_eq!(status.cache_used, "9007199254740993");
        assert_eq!(status.synced_nodes, "3");
        assert_eq!(snapshot.inbox.conflicts, ["a/b"]);
        assert_eq!(snapshot.inbox.errored[0].path, "c");
        assert!(snapshot.lifecycle.engine_started);
    }

    #[test]
    fn snapshot_accepts_a_null_status_before_the_first_status() {
        let decoded =
            decode_line(r#"{"update":"Snapshot","status":null}"#).expect("valid snapshot");
        let Incoming::Snapshot(snapshot) = decoded else {
            panic!("expected a snapshot");
        };
        assert!(snapshot.status.is_none());
    }

    #[test]
    fn broadcast_updates_expose_instance_and_engine_sequence() {
        let decoded =
            decode_line(r#"{"update":"Status","instance":"inst-1","seq":"42","cache_used":"10"}"#)
                .expect("valid status");
        let Incoming::Update(update) = decoded else {
            panic!("expected an update");
        };
        assert_eq!(update.instance.as_deref(), Some("inst-1"));
        assert_eq!(update.seq.as_deref(), Some("42"));
    }

    #[test]
    fn malformed_snapshot_is_surfaced() {
        let decoded =
            decode_line(r#"{"update":"Snapshot","status":{"cache_used":"not-a-number"}}"#)
                .expect("outer decode works");
        let Incoming::Update(update) = decoded else {
            panic!("expected the fallback update");
        };
        assert_eq!(update.update, "Snapshot");
        assert!(
            update
                .error
                .as_deref()
                .is_some_and(|error| error.starts_with("Snapshot decode failed"))
        );
    }

    #[test]
    fn command_lines_match_the_legacy_wire_shape() {
        assert_eq!(
            WireCommand::SetCacheCap(Some(10)).line(),
            "{\"cap\":10,\"cmd\":\"SetCacheCap\"}\n"
        );
        assert_eq!(
            WireCommand::SetCacheCap(None).line(),
            "{\"cap\":null,\"cmd\":\"SetCacheCap\"}\n"
        );
        assert_eq!(
            WireCommand::SetMode(SyncMode::Placeholders).line(),
            "{\"cmd\":\"SetMode\",\"mode\":\"placeholders\"}\n"
        );
        assert_eq!(
            WireCommand::Hello.line(),
            "{\"cmd\":\"Hello\",\"protocol\":1}\n"
        );
    }

    #[test]
    fn invalid_json_is_rejected() {
        assert!(decode_line("{not json").is_err());
    }

    // --- Shared language-neutral fixtures (testkit/fixtures) -----------------

    const COMMAND_FIXTURES: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../testkit/fixtures/protocol/commands.json"
    ));
    const UPDATE_FIXTURES: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../testkit/fixtures/protocol/updates.json"
    ));
    const SNAPSHOT_FIXTURES: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../testkit/fixtures/protocol/snapshots.json"
    ));

    #[derive(Debug, Deserialize)]
    struct CommandFixtures {
        format: String,
        kind: String,
        cases: Vec<CommandFixture>,
    }

    #[derive(Debug, Deserialize)]
    struct CommandFixture {
        name: String,
        canonical_line: String,
        #[serde(default)]
        pds_native: Option<NativeCommand>,
    }

    #[derive(Debug, Deserialize)]
    struct NativeCommand {
        variant: String,
        #[serde(default)]
        mode: Option<String>,
        #[serde(default)]
        path: Option<String>,
        #[serde(default)]
        cap: Option<u64>,
    }

    #[test]
    fn command_fixtures_match_wire_command_lines() {
        let fixtures: CommandFixtures =
            serde_json::from_str(COMMAND_FIXTURES).expect("valid command fixtures");
        assert_eq!(fixtures.format, "pds-fixture/v1");
        assert_eq!(fixtures.kind, "protocol-commands");

        let mut seen = std::collections::HashSet::new();
        for case in &fixtures.cases {
            assert!(seen.insert(case.name.clone()), "duplicate {}", case.name);
            let Some(native) = &case.pds_native else {
                continue;
            };
            let command = match native.variant.as_str() {
                "Hello" => WireCommand::Hello,
                "StartLogin" => WireCommand::StartLogin,
                "Pause" => WireCommand::Pause,
                "Resume" => WireCommand::Resume,
                "SignOut" => WireCommand::SignOut,
                "Shutdown" => WireCommand::Shutdown,
                "SetCacheCap" => WireCommand::SetCacheCap(native.cap),
                "RetryUpload" => {
                    WireCommand::RetryUpload(native.path.clone().expect("RetryUpload fixture path"))
                }
                "DeleteLocal" => {
                    WireCommand::DeleteLocal(native.path.clone().expect("DeleteLocal fixture path"))
                }
                "SetMode" => WireCommand::SetMode(match native.mode.as_deref() {
                    Some("mirror") => SyncMode::Mirror,
                    Some("placeholders") => SyncMode::Placeholders,
                    other => panic!("{}: unsupported SetMode fixture {other:?}", case.name),
                }),
                other => panic!("{}: unsupported command fixture {other}", case.name),
            };
            assert_eq!(
                command.line(),
                format!("{}\n", case.canonical_line),
                "{} command line drifted",
                case.name
            );
        }
    }

    #[derive(Debug, Deserialize)]
    struct UpdateFixtures {
        format: String,
        kind: String,
        cases: Vec<UpdateFixture>,
    }

    #[derive(Debug, Deserialize)]
    struct UpdateFixture {
        name: String,
        line: String,
        update: String,
        pds_native: NativeUpdateSection,
    }

    #[derive(Debug, Default, Deserialize)]
    #[serde(default)]
    struct NativeUpdateSection {
        expect: NativeUpdateExpect,
        absent: Vec<String>,
    }

    #[derive(Debug, Default, Deserialize)]
    #[serde(default)]
    struct NativeUpdateExpect {
        update: Option<String>,
        email: Option<String>,
        url: Option<String>,
        user_code: Option<String>,
        error: Option<String>,
        reason: Option<String>,
        state: Option<String>,
        synced_nodes: Option<i64>,
        dirty_nodes: Option<i64>,
        queued_tombstones: Option<i64>,
        errored_nodes: Option<i64>,
        conflicted_nodes: Option<i64>,
        mode: Option<String>,
        cache_cap: Option<String>,
        cache_used: Option<String>,
        needs_sign_in: Option<bool>,
        sidecar_unavailable: Option<bool>,
        instance: Option<String>,
        seq: Option<String>,
        at_unix: Option<i64>,
        kind: Option<String>,
        path: Option<String>,
        detail: Option<String>,
        conflicts: Option<Vec<String>>,
        errored: Option<Vec<ErroredItem>>,
        pending: Option<Vec<String>>,
    }

    fn assert_update_absent(update: &UpdatePayload, key: &str) -> bool {
        match key {
            "email" => update.email.is_none(),
            "url" => update.url.is_none(),
            "user_code" => update.user_code.is_none(),
            "error" => update.error.is_none(),
            "reason" => update.reason.is_none(),
            "state" => update.state.is_none(),
            "synced_nodes" => update.synced_nodes.is_none(),
            "dirty_nodes" => update.dirty_nodes.is_none(),
            "queued_tombstones" => update.queued_tombstones.is_none(),
            "errored_nodes" => update.errored_nodes.is_none(),
            "conflicted_nodes" => update.conflicted_nodes.is_none(),
            "mode" => update.mode.is_none(),
            "cache_cap" => update.cache_cap.is_none(),
            "cache_used" => update.cache_used.is_none(),
            "needs_sign_in" => update.needs_sign_in.is_none(),
            "sidecar_unavailable" => update.sidecar_unavailable.is_none(),
            "instance" => update.instance.is_none(),
            "seq" => update.seq.is_none(),
            "at_unix" => update.at_unix.is_none(),
            "kind" => update.kind.is_none(),
            "path" => update.path.is_none(),
            "detail" => update.detail.is_none(),
            "conflicts" => update.conflicts.is_none(),
            "errored" => update.errored.is_none(),
            "pending" => update.pending.is_none(),
            other => panic!("unsupported update fixture field {other}"),
        }
    }

    #[test]
    fn update_fixtures_decode_with_expected_values() {
        let fixtures: UpdateFixtures =
            serde_json::from_str(UPDATE_FIXTURES).expect("valid update fixtures");
        assert_eq!(fixtures.format, "pds-fixture/v1");
        assert_eq!(fixtures.kind, "protocol-updates");

        let mut seen = std::collections::HashSet::new();
        for case in &fixtures.cases {
            assert!(seen.insert(case.name.clone()), "duplicate {}", case.name);
            let decoded = decode_line(&case.line)
                .unwrap_or_else(|error| panic!("{}: invalid line: {error}", case.name));
            let Incoming::Update(update) = decoded else {
                panic!("{}: expected a legacy update", case.name);
            };
            assert_eq!(update.update, case.update, "{} update name", case.name);

            let want = &case.pds_native.expect;
            if let Some(value) = &want.email {
                assert_eq!(
                    update.email.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = &want.url {
                assert_eq!(update.url.as_deref(), Some(value.as_str()), "{}", case.name);
            }
            if let Some(value) = &want.user_code {
                assert_eq!(
                    update.user_code.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = &want.error {
                assert_eq!(
                    update.error.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = &want.reason {
                assert_eq!(
                    update.reason.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = &want.state {
                assert_eq!(
                    update.state.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = want.synced_nodes {
                assert_eq!(update.synced_nodes, Some(value), "{}", case.name);
            }
            if let Some(value) = want.dirty_nodes {
                assert_eq!(update.dirty_nodes, Some(value), "{}", case.name);
            }
            if let Some(value) = want.queued_tombstones {
                assert_eq!(update.queued_tombstones, Some(value), "{}", case.name);
            }
            if let Some(value) = want.errored_nodes {
                assert_eq!(update.errored_nodes, Some(value), "{}", case.name);
            }
            if let Some(value) = want.conflicted_nodes {
                assert_eq!(update.conflicted_nodes, Some(value), "{}", case.name);
            }
            if let Some(value) = &want.mode {
                assert_eq!(
                    update.mode.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = &want.cache_cap {
                assert_eq!(
                    update.cache_cap.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = &want.cache_used {
                assert_eq!(
                    update.cache_used.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = want.needs_sign_in {
                assert_eq!(update.needs_sign_in, Some(value), "{}", case.name);
            }
            if let Some(value) = want.sidecar_unavailable {
                assert_eq!(update.sidecar_unavailable, Some(value), "{}", case.name);
            }
            if let Some(value) = &want.instance {
                assert_eq!(
                    update.instance.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = &want.seq {
                assert_eq!(update.seq.as_deref(), Some(value.as_str()), "{}", case.name);
            }
            if let Some(value) = want.at_unix {
                assert_eq!(update.at_unix, Some(value), "{}", case.name);
            }
            if let Some(value) = &want.kind {
                assert_eq!(
                    update.kind.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = &want.path {
                assert_eq!(
                    update.path.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = &want.detail {
                assert_eq!(
                    update.detail.as_deref(),
                    Some(value.as_str()),
                    "{}",
                    case.name
                );
            }
            if let Some(value) = &want.conflicts {
                assert_eq!(update.conflicts.as_ref(), Some(value), "{}", case.name);
            }
            if let Some(value) = &want.errored {
                let got = update
                    .errored
                    .as_ref()
                    .unwrap_or_else(|| panic!("{}: missing errored list", case.name));
                assert_eq!(got.len(), value.len(), "{}", case.name);
                for (got, want) in got.iter().zip(value) {
                    assert_eq!(got.path, want.path, "{}", case.name);
                    assert_eq!(got.error, want.error, "{}", case.name);
                }
            }
            if let Some(value) = &want.pending {
                assert_eq!(update.pending.as_ref(), Some(value), "{}", case.name);
            }

            for key in &case.pds_native.absent {
                assert!(
                    assert_update_absent(&update, key),
                    "{}: {key} must decode to None",
                    case.name
                );
            }
        }
    }

    #[derive(Debug, Deserialize)]
    struct SnapshotFixtures {
        format: String,
        kind: String,
        cases: Vec<SnapshotFixture>,
    }

    #[derive(Debug, Deserialize)]
    struct SnapshotFixture {
        name: String,
        line: String,
        pds_native: NativeSnapshotSection,
    }

    #[derive(Debug, Default, Deserialize)]
    #[serde(default)]
    struct NativeSnapshotSection {
        expect: NativeSnapshotExpect,
        absent: Vec<String>,
    }

    #[derive(Debug, Default, Deserialize)]
    #[serde(default)]
    struct NativeSnapshotExpect {
        protocol: Option<u32>,
        instance: Option<String>,
        seq: Option<String>,
        phase: Option<String>,
        auth: Option<NativeAuth>,
        status: Option<NativeStatus>,
        inbox: Option<NativeInbox>,
        lifecycle: Option<NativeLifecycle>,
    }

    #[derive(Debug, Default, Deserialize)]
    #[serde(default)]
    struct NativeAuth {
        state: Option<String>,
        email: Option<String>,
        login_url: Option<String>,
        user_code: Option<String>,
    }

    #[derive(Debug, Default, Deserialize)]
    #[serde(default)]
    struct NativeStatus {
        state: Option<String>,
        mode: Option<String>,
        cache_cap: Option<String>,
        cache_used: Option<String>,
        synced_nodes: Option<String>,
        dirty_nodes: Option<String>,
        queued_tombstones: Option<String>,
        errored_nodes: Option<String>,
        conflicted_nodes: Option<String>,
        needs_sign_in: Option<bool>,
        sidecar_unavailable: Option<bool>,
    }

    #[derive(Debug, Default, Deserialize)]
    #[serde(default)]
    struct NativeInbox {
        conflicts: Option<Vec<String>>,
        errored: Option<Vec<NativeErrored>>,
        pending: Option<Vec<String>>,
    }

    #[derive(Debug, Deserialize)]
    struct NativeErrored {
        path: String,
        error: String,
    }

    #[derive(Debug, Default, Deserialize)]
    #[serde(default)]
    struct NativeLifecycle {
        engine_started: Option<bool>,
        layout_migrated: Option<bool>,
        mount_error: Option<String>,
        fatal: Option<String>,
    }

    fn snapshot_path_absent(snapshot: &Snapshot, path: &str) -> bool {
        match path {
            "status" => snapshot.status.is_none(),
            "status.cache_cap" => snapshot
                .status
                .as_ref()
                .is_some_and(|status| status.cache_cap.is_none()),
            "auth.email" => snapshot.auth.email.is_none(),
            "auth.login_url" => snapshot.auth.login_url.is_none(),
            "auth.user_code" => snapshot.auth.user_code.is_none(),
            "auth.error" => snapshot.auth.error.is_none(),
            "lifecycle.mount_error" => snapshot.lifecycle.mount_error.is_none(),
            "lifecycle.fatal" => snapshot.lifecycle.fatal.is_none(),
            other => panic!("unsupported snapshot fixture path {other}"),
        }
    }

    #[test]
    fn snapshot_fixtures_decode_with_decimal_strings_and_nulls() {
        let fixtures: SnapshotFixtures =
            serde_json::from_str(SNAPSHOT_FIXTURES).expect("valid snapshot fixtures");
        assert_eq!(fixtures.format, "pds-fixture/v1");
        assert_eq!(fixtures.kind, "protocol-snapshots");

        let mut seen = std::collections::HashSet::new();
        for case in &fixtures.cases {
            assert!(seen.insert(case.name.clone()), "duplicate {}", case.name);
            let decoded = decode_line(&case.line)
                .unwrap_or_else(|error| panic!("{}: invalid line: {error}", case.name));
            let Incoming::Snapshot(snapshot) = decoded else {
                panic!("{}: expected a Snapshot", case.name);
            };
            let want = &case.pds_native.expect;

            if let Some(value) = want.protocol {
                assert_eq!(snapshot.protocol, value, "{}", case.name);
            }
            if let Some(value) = &want.instance {
                assert_eq!(snapshot.instance, *value, "{}", case.name);
            }
            if let Some(value) = &want.seq {
                assert_eq!(snapshot.seq, *value, "{}", case.name);
            }
            if let Some(value) = &want.phase {
                assert_eq!(snapshot.phase, *value, "{}", case.name);
            }
            if let Some(auth) = &want.auth {
                if let Some(value) = &auth.state {
                    assert_eq!(snapshot.auth.state, *value, "{}", case.name);
                }
                if let Some(value) = &auth.email {
                    assert_eq!(
                        snapshot.auth.email.as_deref(),
                        Some(value.as_str()),
                        "{}",
                        case.name
                    );
                }
                if let Some(value) = &auth.login_url {
                    assert_eq!(
                        snapshot.auth.login_url.as_deref(),
                        Some(value.as_str()),
                        "{}",
                        case.name
                    );
                }
                if let Some(value) = &auth.user_code {
                    assert_eq!(
                        snapshot.auth.user_code.as_deref(),
                        Some(value.as_str()),
                        "{}",
                        case.name
                    );
                }
            }
            if let Some(status) = &want.status {
                let got = snapshot
                    .status
                    .as_ref()
                    .unwrap_or_else(|| panic!("{}: missing status", case.name));
                if let Some(value) = &status.state {
                    assert_eq!(&got.state, value, "{}", case.name);
                }
                if let Some(value) = &status.mode {
                    assert_eq!(&got.mode, value, "{}", case.name);
                }
                if let Some(value) = &status.cache_cap {
                    assert_eq!(
                        got.cache_cap.as_deref(),
                        Some(value.as_str()),
                        "{}",
                        case.name
                    );
                }
                if let Some(value) = &status.cache_used {
                    assert_eq!(&got.cache_used, value, "{}", case.name);
                }
                if let Some(value) = &status.synced_nodes {
                    assert_eq!(&got.synced_nodes, value, "{}", case.name);
                }
                if let Some(value) = &status.dirty_nodes {
                    assert_eq!(&got.dirty_nodes, value, "{}", case.name);
                }
                if let Some(value) = &status.queued_tombstones {
                    assert_eq!(&got.queued_tombstones, value, "{}", case.name);
                }
                if let Some(value) = &status.errored_nodes {
                    assert_eq!(&got.errored_nodes, value, "{}", case.name);
                }
                if let Some(value) = &status.conflicted_nodes {
                    assert_eq!(&got.conflicted_nodes, value, "{}", case.name);
                }
                if let Some(value) = status.needs_sign_in {
                    assert_eq!(got.needs_sign_in, value, "{}", case.name);
                }
                if let Some(value) = status.sidecar_unavailable {
                    assert_eq!(got.sidecar_unavailable, value, "{}", case.name);
                }
            }
            if let Some(inbox) = &want.inbox {
                if let Some(value) = &inbox.conflicts {
                    assert_eq!(&snapshot.inbox.conflicts, value, "{}", case.name);
                }
                if let Some(value) = &inbox.errored {
                    assert_eq!(snapshot.inbox.errored.len(), value.len(), "{}", case.name);
                    for (got, want) in snapshot.inbox.errored.iter().zip(value) {
                        assert_eq!(got.path, want.path, "{}", case.name);
                        assert_eq!(got.error, want.error, "{}", case.name);
                    }
                }
                if let Some(value) = &inbox.pending {
                    assert_eq!(&snapshot.inbox.pending, value, "{}", case.name);
                }
            }
            if let Some(lifecycle) = &want.lifecycle {
                if let Some(value) = lifecycle.engine_started {
                    assert_eq!(snapshot.lifecycle.engine_started, value, "{}", case.name);
                }
                if let Some(value) = lifecycle.layout_migrated {
                    assert_eq!(snapshot.lifecycle.layout_migrated, value, "{}", case.name);
                }
                if let Some(value) = &lifecycle.mount_error {
                    assert_eq!(
                        snapshot.lifecycle.mount_error.as_deref(),
                        Some(value.as_str()),
                        "{}",
                        case.name
                    );
                }
                if let Some(value) = &lifecycle.fatal {
                    assert_eq!(
                        snapshot.lifecycle.fatal.as_deref(),
                        Some(value.as_str()),
                        "{}",
                        case.name
                    );
                }
            }

            for path in &case.pds_native.absent {
                assert!(
                    snapshot_path_absent(&snapshot, path),
                    "{}: {path} must decode to None",
                    case.name
                );
            }
        }
    }
}
