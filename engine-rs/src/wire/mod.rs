//! Frozen JSON-line wire types and Snapshot contract.
//!
//! The engine speaks the same control protocol as the Go implementation: one
//! JSON object per line over a Unix socket. Commands arrive from the UI
//! transport; legacy updates and protocol-v1 `Snapshot` lines are broadcast
//! back. These types are intentionally data-only. Folding, sequencing, and
//! socket behavior live in [`crate::control`].

mod snapshot;

pub use snapshot::{
    AuthSnapshot, ErroredItem, InboxSnapshot, LifecycleSnapshot, Snapshot, StatusSnapshot,
};

use serde::{Deserialize, Deserializer, Serialize, de};

/// Protocol version answered by `Hello` and carried by every `Snapshot`.
pub const PROTOCOL_VERSION: u32 = 1;

/// Upper bound for conflict/errored lists carried by `Inbox` and `Snapshot`.
///
/// Status counts still report the full database totals.
pub const MAX_INBOX_ITEMS: usize = 1000;

/// Auth state: never seen a real auth update.
pub const AUTH_STATE_UNKNOWN: &str = "unknown";
/// Auth state: signed out and waiting for login.
pub const AUTH_STATE_SIGNED_OUT: &str = "signed_out";
/// Auth state: fork login is in progress.
pub const AUTH_STATE_LOGIN_PENDING: &str = "login_pending";
/// Auth state: the last login attempt failed.
pub const AUTH_STATE_LOGIN_FAILED: &str = "login_failed";
/// Auth state: an account is signed in.
pub const AUTH_STATE_SIGNED_IN: &str = "signed_in";

/// Engine phase: the process is starting or a session is being rebuilt.
pub const PHASE_STARTING: &str = "starting";
/// Engine phase: waiting for authentication.
pub const PHASE_LOGIN: &str = "login";
/// Engine phase: the engine is running.
pub const PHASE_RUNNING: &str = "running";
/// Engine phase: a fatal failure stopped the engine.
pub const PHASE_FAILED: &str = "failed";
/// Engine phase: the engine stopped.
pub const PHASE_STOPPED: &str = "stopped";

/// Sync mode: materialized files in the sync root.
pub const MODE_MIRROR: &str = "mirror";
/// Sync mode: the root is a FUSE placeholder view.
pub const MODE_PLACEHOLDERS: &str = "placeholders";

/// A validated sync mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SyncMode {
    /// Files are materialized in the sync root.
    Mirror,
    /// The root is a FUSE placeholder view.
    Placeholders,
}

impl SyncMode {
    /// Parses the wire spelling of a sync mode.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            MODE_MIRROR => Some(Self::Mirror),
            MODE_PLACEHOLDERS => Some(Self::Placeholders),
            _ => None,
        }
    }

    /// The machine spelling sent on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Mirror => MODE_MIRROR,
            Self::Placeholders => MODE_PLACEHOLDERS,
        }
    }
}

/// One command line from the shell.
///
/// Decoding accepts the shell's object shape, the canonical `pds-native` key
/// order, and the legacy serde tuple-indexed spelling
/// (`{"cmd":"SetMode","0":"mirror"}`). An unknown command is preserved so the
/// control server can log and ignore it, matching the Go engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Requests a per-client Snapshot; does not advance the broadcast sequence.
    Hello {
        /// Protocol version requested by the client (`0` when absent).
        protocol: u32,
    },
    /// Begins the browser fork-login flow.
    StartLogin,
    /// Freezes queues and event application.
    Pause,
    /// Resumes queues and event application.
    Resume,
    /// Signs out and clears the session.
    SignOut,
    /// Applies a live cache cap; `None` means unlimited.
    SetCacheCap {
        /// Effective cap in bytes, or `None` for unlimited. An absent or null
        /// `cap` and the indexed spelling all decode to `None`.
        cap: Option<u64>,
    },
    /// Clears one dirty upload's errors and retries it.
    RetryUpload {
        /// Root-relative file path.
        path: String,
    },
    /// Deletes one dirty local file without touching its Drive copy.
    DeleteLocal {
        /// Root-relative file path.
        path: String,
    },
    /// Requests a sync-mode switch. The raw spelling is retained; the control
    /// server validates it so invalid values are ignored rather than applied.
    SetMode {
        /// Raw mode spelling (`mirror`, `placeholders`, or an invalid value).
        mode: String,
    },
    /// Intentional engine shutdown.
    Shutdown,
    /// A command name the engine does not implement; logged and ignored.
    Unknown {
        /// Raw command name.
        cmd: String,
    },
}

// Command/Update accessors are part of the control surface; the runtime
// consumes the decoded values directly.
#[allow(dead_code)]
impl Command {
    /// The command name as it appears on the wire.
    pub fn name(&self) -> &str {
        match self {
            Self::Hello { .. } => "Hello",
            Self::StartLogin => "StartLogin",
            Self::Pause => "Pause",
            Self::Resume => "Resume",
            Self::SignOut => "SignOut",
            Self::SetCacheCap { .. } => "SetCacheCap",
            Self::RetryUpload { .. } => "RetryUpload",
            Self::DeleteLocal { .. } => "DeleteLocal",
            Self::SetMode { .. } => "SetMode",
            Self::Shutdown => "Shutdown",
            Self::Unknown { cmd } => cmd,
        }
    }

    /// The requested `Hello` protocol version (`0` for other commands).
    pub fn protocol(&self) -> u32 {
        match self {
            Self::Hello { protocol } => *protocol,
            _ => 0,
        }
    }

    /// The `SetCacheCap` payload, or `None` for other commands.
    pub fn cache_cap(&self) -> Option<Option<u64>> {
        match self {
            Self::SetCacheCap { cap } => Some(*cap),
            _ => None,
        }
    }

    /// The raw `SetMode` spelling, or `None` for other commands.
    pub fn mode(&self) -> Option<&str> {
        match self {
            Self::SetMode { mode } => Some(mode),
            _ => None,
        }
    }

    /// The pending-item path, or `None` for other commands.
    pub fn path(&self) -> Option<&str> {
        match self {
            Self::RetryUpload { path } | Self::DeleteLocal { path } => Some(path),
            _ => None,
        }
    }
}

impl<'de> Deserialize<'de> for Command {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct RawCommand {
            cmd: String,
            #[serde(default)]
            protocol: Option<u32>,
            #[serde(default)]
            cap: Option<serde_json::Value>,
            #[serde(default)]
            mode: Option<String>,
            #[serde(default)]
            path: Option<String>,
            #[serde(default, rename = "0")]
            indexed: Option<serde_json::Value>,
        }

        let raw = RawCommand::deserialize(deserializer)?;
        let protocol = raw.protocol.unwrap_or(0);
        Ok(match raw.cmd.as_str() {
            "Hello" => Self::Hello { protocol },
            "StartLogin" => Self::StartLogin,
            "Pause" => Self::Pause,
            "Resume" => Self::Resume,
            "SignOut" => Self::SignOut,
            "SetCacheCap" => Self::SetCacheCap {
                cap: decode_cache_cap(raw.cap, raw.indexed).map_err(de::Error::custom)?,
            },
            "RetryUpload" => Self::RetryUpload {
                path: decode_path(raw.path, raw.indexed),
            },
            "DeleteLocal" => Self::DeleteLocal {
                path: decode_path(raw.path, raw.indexed),
            },
            "SetMode" => Self::SetMode {
                mode: decode_mode(raw.mode, raw.indexed),
            },
            "Shutdown" => Self::Shutdown,
            other => Self::Unknown {
                cmd: other.to_owned(),
            },
        })
    }
}

fn decode_cache_cap(
    cap: Option<serde_json::Value>,
    indexed: Option<serde_json::Value>,
) -> Result<Option<u64>, String> {
    let indexed_cap = || match indexed {
        Some(serde_json::Value::Number(number)) => number.as_u64(),
        _ => None,
    };
    match cap {
        Some(serde_json::Value::Null) => Ok(indexed_cap()),
        Some(serde_json::Value::Number(number)) => number
            .as_u64()
            .map(Some)
            .ok_or_else(|| "cap must be a non-negative 64-bit integer".to_owned()),
        Some(_) => Err("cap must be a JSON number or null".to_owned()),
        // The Go engine also treats a non-numeric indexed payload as an
        // absent cap (unlimited).
        None => Ok(indexed_cap()),
    }
}

fn decode_mode(mode: Option<String>, indexed: Option<serde_json::Value>) -> String {
    decode_path(mode, indexed)
}

fn decode_path(path: Option<String>, indexed: Option<serde_json::Value>) -> String {
    let indexed = match indexed {
        Some(serde_json::Value::String(value)) => Some(value),
        _ => None,
    };
    match path {
        Some(value) if !value.is_empty() => value,
        _ => indexed.or(path).unwrap_or_default(),
    }
}

/// The legacy update variant name (the `update` field).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum UpdateKind {
    /// Auth is required; the engine is signed out.
    AuthRequired,
    /// An account signed in.
    AuthOk,
    /// A fork login started.
    LoginStarted,
    /// A fork login URL and optional user code are available.
    LoginUrl,
    /// A fork login failed or was cancelled.
    LoginFailed,
    /// The sync engine reached its running state.
    EngineStarted,
    /// A layout migration ran for this root.
    LayoutMigrated,
    /// The real placeholder mount is unavailable.
    MountUnavailable,
    /// A legacy engine status projection.
    Status,
    /// One activity-feed entry.
    Activity,
    /// The conflicts/errored-upload inbox changed.
    Inbox,
    /// The session was signed out.
    SignedOut,
    /// The engine restarted into a new sync mode.
    ModeSwitched,
    /// A fatal failure stopped the engine.
    Failed,
    /// The engine process is exiting.
    Exited,
}

impl UpdateKind {
    /// The wire spelling of the update name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AuthRequired => "AuthRequired",
            Self::AuthOk => "AuthOk",
            Self::LoginStarted => "LoginStarted",
            Self::LoginUrl => "LoginUrl",
            Self::LoginFailed => "LoginFailed",
            Self::EngineStarted => "EngineStarted",
            Self::LayoutMigrated => "LayoutMigrated",
            Self::MountUnavailable => "MountUnavailable",
            Self::Status => "Status",
            Self::Activity => "Activity",
            Self::Inbox => "Inbox",
            Self::SignedOut => "SignedOut",
            Self::ModeSwitched => "ModeSwitched",
            Self::Failed => "Failed",
            Self::Exited => "Exited",
        }
    }
}

impl std::fmt::Display for UpdateKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A legacy push update.
///
/// Field names, JSON types, and `omitempty` behavior match the Go engine
/// exactly: zero counts/bytes, `false` flags, empty strings, and empty lists are
/// omitted; `cache_cap` is omitted when unlimited but present (including `0`)
/// when set. Snapshot envelope/section fields are included for shape fidelity
/// but are only populated by [`Snapshot`] lines.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LegacyUpdate {
    /// Update name.
    pub update: UpdateKind,

    /// Signed-in account email (`AuthOk`).
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub email: Option<String>,
    /// Fork-login URL (`LoginUrl`).
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub url: Option<String>,
    /// Fork-login user code (`LoginUrl`).
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub user_code: Option<String>,
    /// Failure or notice text (`Failed`, `LoginFailed`, `MountUnavailable`).
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub error: Option<String>,
    /// Stop reason (`Exited`).
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub reason: Option<String>,

    /// Engine state (`running`, `paused`, `guard-paused`).
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub state: Option<String>,
    /// Count of synced nodes (JSON number on legacy Status).
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub synced_nodes: i64,
    /// Count of dirty nodes.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub dirty_nodes: i64,
    /// Count of queued tombstones.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub queued_tombstones: i64,
    /// Count of errored nodes.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub errored_nodes: i64,
    /// Count of conflicted nodes.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub conflicted_nodes: i64,
    /// Effective sync mode (`mirror` or `placeholders`).
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub mode: Option<String>,
    /// Backing-cache cap in bytes; omitted when unlimited, `0` is present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_cap: Option<u64>,
    /// Backing-cache usage (JSON number on legacy Status).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub cache_used: u64,
    /// Whether the engine needs a sign-in.
    #[serde(default, skip_serializing_if = "is_false")]
    pub needs_sign_in: bool,
    /// Whether the Node sidecar is unavailable.
    #[serde(default, skip_serializing_if = "is_false")]
    pub sidecar_unavailable: bool,

    // Snapshot envelope and replace-only sections. A legacy producer never
    // sets these; they exist so decoding the full Go shape is lossless.
    /// `Hello` protocol version carried by a Snapshot.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub protocol: u32,
    /// Engine process instance id.
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub instance: Option<String>,
    /// Broadcast sequence as a decimal string.
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub seq: Option<String>,
    /// Engine phase.
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub phase: Option<String>,
    /// Replace-only auth section.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthSnapshot>,
    /// Replace-only status section.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<StatusSnapshot>,
    /// Replace-only inbox section.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbox: Option<InboxSnapshot>,
    /// Replace-only lifecycle section.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<LifecycleSnapshot>,

    /// Activity timestamp (Unix seconds).
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub at_unix: i64,
    /// Activity kind.
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub kind: Option<String>,
    /// Activity path.
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub path: Option<String>,
    /// Activity detail.
    #[serde(default, skip_serializing_if = "is_none_or_empty")]
    pub detail: Option<String>,

    /// Parked remote conflicts (`Inbox`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts: Vec<String>,
    /// Terminally-errored uploads (`Inbox`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errored: Vec<ErroredItem>,
    /// Dirty upload paths (`Inbox`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending: Vec<String>,
}

impl LegacyUpdate {
    /// Builds an otherwise-empty update of `kind`.
    pub fn new(kind: UpdateKind) -> Self {
        Self {
            update: kind,
            email: None,
            url: None,
            user_code: None,
            error: None,
            reason: None,
            state: None,
            synced_nodes: 0,
            dirty_nodes: 0,
            queued_tombstones: 0,
            errored_nodes: 0,
            conflicted_nodes: 0,
            mode: None,
            cache_cap: None,
            cache_used: 0,
            needs_sign_in: false,
            sidecar_unavailable: false,
            protocol: 0,
            instance: None,
            seq: None,
            phase: None,
            auth: None,
            status: None,
            inbox: None,
            lifecycle: None,
            at_unix: 0,
            kind: None,
            path: None,
            detail: None,
            conflicts: Vec::new(),
            errored: Vec::new(),
            pending: Vec::new(),
        }
    }

    /// `AuthRequired` with an empty payload.
    pub fn auth_required() -> Self {
        Self::new(UpdateKind::AuthRequired)
    }

    /// `AuthOk` for the signed-in account.
    pub fn auth_ok(email: impl Into<String>) -> Self {
        let mut update = Self::new(UpdateKind::AuthOk);
        update.email = Some(email.into());
        update
    }

    /// `LoginStarted` with an empty payload.
    pub fn login_started() -> Self {
        Self::new(UpdateKind::LoginStarted)
    }

    /// `LoginUrl` with the browser URL and optional user code.
    pub fn login_url(url: impl Into<String>, user_code: impl Into<String>) -> Self {
        let mut update = Self::new(UpdateKind::LoginUrl);
        update.url = Some(url.into());
        update.user_code = Some(user_code.into());
        update
    }

    /// `LoginFailed` with the engine-provided error text.
    pub fn login_failed(error: impl Into<String>) -> Self {
        let mut update = Self::new(UpdateKind::LoginFailed);
        update.error = Some(error.into());
        update
    }

    /// `EngineStarted` with an empty payload.
    #[allow(dead_code)]
    pub fn engine_started() -> Self {
        Self::new(UpdateKind::EngineStarted)
    }

    /// `LayoutMigrated` with an empty payload.
    #[allow(dead_code)]
    pub fn layout_migrated() -> Self {
        Self::new(UpdateKind::LayoutMigrated)
    }

    /// `MountUnavailable` with the fallback reason.
    #[allow(dead_code)]
    pub fn mount_unavailable(error: impl Into<String>) -> Self {
        let mut update = Self::new(UpdateKind::MountUnavailable);
        update.error = Some(error.into());
        update
    }

    /// A legacy status projection.
    pub fn status(status: LegacyStatus) -> Self {
        let mut update = Self::new(UpdateKind::Status);
        update.state = Some(status.state);
        update.synced_nodes = status.synced_nodes;
        update.dirty_nodes = status.dirty_nodes;
        update.queued_tombstones = status.queued_tombstones;
        update.errored_nodes = status.errored_nodes;
        update.conflicted_nodes = status.conflicted_nodes;
        update.mode = Some(status.mode);
        update.cache_cap = status.cache_cap;
        update.cache_used = status.cache_used;
        update.needs_sign_in = status.needs_sign_in;
        update.sidecar_unavailable = status.sidecar_unavailable;
        update
    }

    /// One activity-feed entry.
    #[allow(dead_code)]
    pub fn activity(at_unix: i64, kind: impl Into<String>, path: impl Into<String>) -> Self {
        let mut update = Self::new(UpdateKind::Activity);
        update.at_unix = at_unix;
        update.kind = Some(kind.into());
        update.path = Some(path.into());
        update
    }

    /// A replace-only inbox projection (empty lists are omitted on the wire).
    pub fn inbox(conflicts: Vec<String>, errored: Vec<ErroredItem>) -> Self {
        let mut update = Self::new(UpdateKind::Inbox);
        update.conflicts = conflicts;
        update.errored = errored;
        update
    }

    /// `SignedOut` with an empty payload.
    pub fn signed_out() -> Self {
        Self::new(UpdateKind::SignedOut)
    }

    /// `ModeSwitched` after the engine restarted into `mode`.
    pub fn mode_switched(mode: impl Into<String>) -> Self {
        let mut update = Self::new(UpdateKind::ModeSwitched);
        update.mode = Some(mode.into());
        update
    }

    /// `Failed` with the fatal error text.
    pub fn failed(error: impl Into<String>) -> Self {
        let mut update = Self::new(UpdateKind::Failed);
        update.error = Some(error.into());
        update
    }

    /// `Exited` with the process stop reason.
    pub fn exited(reason: impl Into<String>) -> Self {
        let mut update = Self::new(UpdateKind::Exited);
        update.reason = Some(reason.into());
        update
    }
}

/// The full legacy `Status` projection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LegacyStatus {
    /// Engine state.
    pub state: String,
    /// Effective sync mode.
    pub mode: String,
    /// Count of synced nodes.
    pub synced_nodes: i64,
    /// Count of dirty nodes.
    pub dirty_nodes: i64,
    /// Count of queued tombstones.
    pub queued_tombstones: i64,
    /// Count of errored nodes.
    pub errored_nodes: i64,
    /// Count of conflicted nodes.
    pub conflicted_nodes: i64,
    /// Cache cap in bytes, or `None` for unlimited.
    pub cache_cap: Option<u64>,
    /// Cache usage in bytes.
    pub cache_used: u64,
    /// Whether the engine needs a sign-in.
    pub needs_sign_in: bool,
    /// Whether the Node sidecar is unavailable.
    pub sidecar_unavailable: bool,
}

/// Any line the engine broadcasts: a legacy update or a Snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Update {
    /// An authoritative protocol-v1 Snapshot.
    Snapshot(Box<Snapshot>),
    /// A legacy push update.
    Legacy(Box<LegacyUpdate>),
}

#[allow(dead_code)]
impl Update {
    /// Wraps a legacy push update.
    pub fn legacy(update: LegacyUpdate) -> Self {
        Self::Legacy(Box::new(update))
    }

    /// The wire update name (`Snapshot` or a legacy variant).
    pub fn kind_name(&self) -> &str {
        match self {
            Self::Snapshot(_) => "Snapshot",
            Self::Legacy(update) => update.update.as_str(),
        }
    }

    /// The process instance currently carried by this line, if any.
    pub fn instance(&self) -> Option<&str> {
        match self {
            Self::Snapshot(snapshot) => Some(&snapshot.instance),
            Self::Legacy(update) => update.instance.as_deref(),
        }
    }

    /// The decimal-string sequence currently carried by this line, if any.
    pub fn seq(&self) -> Option<&str> {
        match self {
            Self::Snapshot(snapshot) => Some(&snapshot.seq),
            Self::Legacy(update) => update.seq.as_deref(),
        }
    }

    /// Stamps the process instance and decimal-string sequence.
    pub fn set_envelope(&mut self, instance: impl Into<String>, seq: u64) {
        let seq = seq.to_string();
        match self {
            Self::Snapshot(snapshot) => {
                snapshot.instance = instance.into();
                snapshot.seq = seq;
            }
            Self::Legacy(update) => {
                update.instance = Some(instance.into());
                update.seq = Some(seq);
            }
        }
    }
}

impl From<LegacyUpdate> for Update {
    fn from(update: LegacyUpdate) -> Self {
        Self::Legacy(Box::new(update))
    }
}

impl From<Snapshot> for Update {
    fn from(snapshot: Snapshot) -> Self {
        Self::Snapshot(Box::new(snapshot))
    }
}

fn is_none_or_empty(value: &Option<String>) -> bool {
    value.as_deref().is_none_or(str::is_empty)
}

fn is_zero_i64(value: &i64) -> bool {
    *value == 0
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

fn is_zero_u32(value: &u32) -> bool {
    *value == 0
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use serde_json::{Map, Value};

    const COMMAND_FIXTURES: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../testkit/fixtures/protocol/commands.json"
    ));
    const UPDATE_FIXTURES: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../testkit/fixtures/protocol/updates.json"
    ));
    const SNAPSHOT_FIXTURES: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../testkit/fixtures/protocol/snapshots.json"
    ));

    fn json_value(line: &str) -> Value {
        serde_json::from_str(line).expect("fixture line is valid JSON")
    }

    fn encoded(update: &Update) -> Value {
        serde_json::to_value(update).expect("update serializes")
    }

    #[derive(Debug, Deserialize)]
    struct CommandFixtures {
        format: String,
        kind: String,
        cases: Vec<CommandCase>,
    }

    #[derive(Debug, Deserialize)]
    struct CommandCase {
        name: String,
        canonical_line: String,
        #[serde(default)]
        accepted_lines: Vec<String>,
        cmd: String,
        #[serde(default)]
        protocol: u32,
        #[serde(default)]
        mode: Option<String>,
        #[serde(default)]
        path: Option<String>,
        #[serde(default)]
        cap_present: bool,
        #[serde(default)]
        cap: Option<u64>,
    }

    #[test]
    fn shared_command_fixtures_decode_in_every_spelling() {
        let fixtures: CommandFixtures =
            serde_json::from_str(COMMAND_FIXTURES).expect("valid command fixtures");
        assert_eq!(fixtures.format, "pds-fixture/v1");
        assert_eq!(fixtures.kind, "protocol-commands");

        let mut seen = std::collections::HashSet::new();
        for case in &fixtures.cases {
            assert!(seen.insert(case.name.clone()), "duplicate {}", case.name);
            let lines = std::iter::once(&case.canonical_line).chain(case.accepted_lines.iter());
            for line in lines {
                let command: Command = serde_json::from_str(line)
                    .unwrap_or_else(|error| panic!("{}: decode {line}: {error}", case.name));
                assert_eq!(command.name(), case.cmd, "{}: {line}", case.name);
                assert_eq!(command.protocol(), case.protocol, "{}: {line}", case.name);
                match case.mode.as_deref() {
                    Some(mode) => assert_eq!(command.mode(), Some(mode), "{}: {line}", case.name),
                    None => assert_eq!(command.mode(), None, "{}: {line}", case.name),
                }
                assert_eq!(
                    command.path(),
                    case.path.as_deref(),
                    "{}: {line}",
                    case.name
                );
                if case.cap_present {
                    assert_eq!(command.cache_cap(), Some(case.cap), "{}: {line}", case.name);
                } else {
                    assert_eq!(command.cache_cap(), None, "{}: {line}", case.name);
                }
            }
        }
    }

    #[test]
    fn unknown_commands_are_preserved_for_logging() {
        let command: Command = serde_json::from_str(r#"{"cmd":"Surprise"}"#).expect("decode");
        assert_eq!(
            command,
            Command::Unknown {
                cmd: "Surprise".to_owned()
            }
        );
    }

    #[test]
    fn set_cache_cap_absent_null_and_indexed_are_unlimited() {
        for line in [
            r#"{"cmd":"SetCacheCap"}"#,
            r#"{"cmd":"SetCacheCap","cap":null}"#,
            r#"{"cmd":"SetCacheCap","0":null}"#,
        ] {
            let command: Command = serde_json::from_str(line).expect("decode");
            assert_eq!(command, Command::SetCacheCap { cap: None }, "line: {line}");
        }
    }

    #[derive(Debug, Deserialize)]
    struct UpdateFixtures {
        format: String,
        kind: String,
        cases: Vec<UpdateCase>,
    }

    #[derive(Debug, Deserialize)]
    struct UpdateCase {
        name: String,
        line: String,
        update: String,
        expected: WireExpectation,
    }

    #[derive(Debug, Default, Deserialize)]
    struct WireExpectation {
        #[serde(default)]
        roundtrip: bool,
        #[serde(default)]
        expect: Map<String, Value>,
        #[serde(default)]
        absent: Vec<String>,
    }

    #[test]
    fn shared_update_fixtures_match_roundtrip_and_omission_rules() {
        let fixtures: UpdateFixtures =
            serde_json::from_str(UPDATE_FIXTURES).expect("valid update fixtures");
        assert_eq!(fixtures.format, "pds-fixture/v1");
        assert_eq!(fixtures.kind, "protocol-updates");

        let mut seen = std::collections::HashSet::new();
        for case in &fixtures.cases {
            assert!(seen.insert(case.name.clone()), "duplicate {}", case.name);
            let raw = json_value(&case.line);
            let object = raw.as_object().expect("fixture line is an object");
            for (key, want) in &case.expected.expect {
                assert_eq!(object.get(key), Some(want), "{}: decoded {key}", case.name);
            }
            for key in &case.expected.absent {
                assert!(
                    !object.contains_key(key),
                    "{}: {key} must be omitted",
                    case.name
                );
            }

            let update: Update = serde_json::from_str(&case.line)
                .unwrap_or_else(|error| panic!("{}: decode: {error}", case.name));
            assert_eq!(update.kind_name(), case.update, "{}", case.name);
            if case.expected.roundtrip {
                assert_eq!(
                    encoded(&update),
                    raw,
                    "{}: decode -> marshal drifted",
                    case.name
                );
            }
        }
    }

    #[test]
    fn explicit_null_cache_cap_folds_to_omitted_unlimited() {
        let line = r#"{"update":"Status","state":"paused","mode":"mirror","cache_cap":null,"instance":"fixture-instance","seq":"11"}"#;
        let update: Update = serde_json::from_str(line).expect("decode");
        let Update::Legacy(legacy) = &update else {
            panic!("expected a legacy update");
        };
        assert!(legacy.cache_cap.is_none());
        assert!(encoded(&update).get("cache_cap").is_none());
    }

    #[derive(Debug, Deserialize)]
    struct SnapshotFixtures {
        format: String,
        kind: String,
        cases: Vec<SnapshotCase>,
    }

    #[derive(Debug, Deserialize)]
    struct SnapshotCase {
        name: String,
        line: String,
        expected: WireExpectation,
    }

    fn snapshot_cases() -> Vec<SnapshotCase> {
        let fixtures: SnapshotFixtures =
            serde_json::from_str(SNAPSHOT_FIXTURES).expect("valid snapshot fixtures");
        assert_eq!(fixtures.format, "pds-fixture/v1");
        assert_eq!(fixtures.kind, "protocol-snapshots");
        fixtures.cases
    }

    #[test]
    fn shared_snapshot_fixtures_decode_and_roundtrip() {
        let mut seen = std::collections::HashSet::new();
        for case in snapshot_cases() {
            assert!(seen.insert(case.name.clone()), "duplicate {}", case.name);
            let raw = json_value(&case.line);
            let object = raw.as_object().expect("fixture line is an object");
            for (key, want) in &case.expected.expect {
                assert_eq!(object.get(key), Some(want), "{}: decoded {key}", case.name);
            }
            for key in &case.expected.absent {
                assert!(
                    !object.contains_key(key),
                    "{}: {key} must be omitted",
                    case.name
                );
            }

            let update: Update = serde_json::from_str(&case.line)
                .unwrap_or_else(|error| panic!("{}: decode: {error}", case.name));
            let Update::Snapshot(_) = &update else {
                panic!("{}: expected a Snapshot", case.name);
            };
            if case.expected.roundtrip {
                assert_eq!(
                    encoded(&update),
                    raw,
                    "{}: decode -> marshal drifted",
                    case.name
                );
            }
        }
    }

    #[test]
    fn snapshot_fixture_typed_values_are_decimal_strings_and_optional_status() {
        let cases = snapshot_cases();
        let find = |name: &str| {
            cases
                .iter()
                .find(|case| case.name == name)
                .unwrap_or_else(|| panic!("missing snapshot fixture {name}"))
        };
        let decode = |name: &str| {
            let update: Update = serde_json::from_str(&find(name).line).expect("decode");
            let Update::Snapshot(snapshot) = update else {
                panic!("{name}: expected a Snapshot");
            };
            snapshot
        };

        assert!(decode("initial-no-status").status.is_none());
        assert!(decode("explicit-null-status-input").status.is_none());

        let unlimited = decode("running-unlimited-cache");
        let status = unlimited.status.expect("status");
        assert!(status.cache_cap.is_none());
        assert_eq!(status.synced_nodes, "3");
        assert_eq!(status.cache_used, "10737418240");

        let capped = decode("running-capped-cache-max-u64");
        let status = capped.status.expect("status");
        assert_eq!(status.cache_cap.as_deref(), Some("18446744073709551615"));
        assert_eq!(status.cache_used, "12345678901234567890");
        assert_eq!(status.synced_nodes, "9007199254740993");

        let stopped = decode("stopped-all-zero-strings");
        let status = stopped.status.expect("status");
        for value in [
            &status.cache_used,
            &status.synced_nodes,
            &status.dirty_nodes,
            &status.queued_tombstones,
            &status.errored_nodes,
            &status.conflicted_nodes,
        ] {
            assert_eq!(value, "0");
        }

        let failed = decode("failed-with-notices");
        assert_eq!(failed.phase, PHASE_FAILED);
        assert_eq!(
            failed.lifecycle.mount_error.as_deref(),
            Some("FUSE is not available")
        );
        assert_eq!(
            failed.lifecycle.fatal.as_deref(),
            Some("sidecar unavailable")
        );
    }

    #[test]
    fn legacy_update_goldens_match_go_encoding() {
        let cases = [
            (
                LegacyUpdate::auth_required(),
                r#"{"update":"AuthRequired"}"#,
            ),
            (
                LegacyUpdate::auth_ok("a@b.c"),
                r#"{"update":"AuthOk","email":"a@b.c"}"#,
            ),
            (
                LegacyUpdate::login_url("https://x", "ABCD-EFGH"),
                r#"{"update":"LoginUrl","url":"https://x","user_code":"ABCD-EFGH"}"#,
            ),
            (
                LegacyUpdate::status(LegacyStatus {
                    state: "Running".to_owned(),
                    mode: "placeholders".to_owned(),
                    synced_nodes: 3,
                    cache_cap: Some(0),
                    needs_sign_in: true,
                    ..LegacyStatus::default()
                }),
                r#"{"update":"Status","state":"Running","synced_nodes":3,"mode":"placeholders","cache_cap":0,"needs_sign_in":true}"#,
            ),
            (
                LegacyUpdate::activity(1_731_000_000, "Uploaded", "a/b.txt"),
                r#"{"update":"Activity","at_unix":1731000000,"kind":"Uploaded","path":"a/b.txt"}"#,
            ),
            (
                LegacyUpdate::inbox(vec!["x".to_owned()], vec![ErroredItem::new("y", "boom")]),
                r#"{"update":"Inbox","conflicts":["x"],"errored":[{"path":"y","error":"boom"}]}"#,
            ),
            (
                LegacyUpdate::failed("kaput"),
                r#"{"update":"Failed","error":"kaput"}"#,
            ),
            (
                LegacyUpdate::exited("shutdown"),
                r#"{"update":"Exited","reason":"shutdown"}"#,
            ),
        ];
        for (update, want) in cases {
            let got = serde_json::to_string(&Update::legacy(update)).expect("serialize");
            assert_eq!(got, want);
        }
    }

    #[test]
    fn legacy_status_counters_omit_zero_values_but_keep_zero_cache_cap() {
        let update = Update::legacy(LegacyUpdate::status(LegacyStatus {
            state: "paused".to_owned(),
            mode: "mirror".to_owned(),
            synced_nodes: 3,
            cache_cap: Some(0),
            ..LegacyStatus::default()
        }));
        let value = encoded(&update);
        let object = value.as_object().expect("object");
        assert_eq!(object.get("synced_nodes"), Some(&Value::from(3)));
        assert_eq!(object.get("cache_cap"), Some(&Value::from(0)));
        for key in [
            "dirty_nodes",
            "queued_tombstones",
            "errored_nodes",
            "conflicted_nodes",
            "cache_used",
            "needs_sign_in",
            "sidecar_unavailable",
        ] {
            assert!(!object.contains_key(key), "{key} must be omitted");
        }
    }
}
