//! Protocol-v1 `Snapshot` types.
//!
//! A `Snapshot` is the replace-only, authoritative view of auth, status, inbox,
//! and lifecycle state. It is answered once per requesting client in response
//! to `Hello`; it never advances the broadcast sequence.
//!
//! Counts, byte totals, and `seq` are decimal strings so QuickJS clients never
//! lose `uint64` precision. `cache_cap` is `null` for an unlimited cache and
//! `status` is omitted until the engine has produced its first real legacy
//! `Status`. All other sections are always present.

use serde::{Deserialize, Deserializer, Serialize, Serializer, de, ser::SerializeStruct};

/// One terminally-errored upload carried by the inbox.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErroredItem {
    /// Path relative to the sync root.
    pub path: String,
    /// Engine-provided error text.
    pub error: String,
}

impl ErroredItem {
    /// Builds an errored-upload entry.
    #[allow(dead_code)]
    pub fn new(path: impl Into<String>, error: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            error: error.into(),
        }
    }
}

/// Replace-only auth section.
///
/// `login_url`, `user_code`, and `error` are serialized as `null` when absent
/// so a late client can tell "cleared" from "not yet seen".
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthSnapshot {
    /// Machine auth state (`unknown`, `signed_out`, `login_pending`,
    /// `login_failed`, `signed_in`).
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

/// Replace-only engine status section.
///
/// Legacy `Status` updates carry JSON numbers; Snapshot counts/bytes are
/// decimal strings. `cache_cap` is `null` for unlimited and a decimal string
/// otherwise.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct StatusSnapshot {
    /// Engine state (`running`, `paused`, `guard-paused`, ...).
    pub state: String,
    /// Effective sync mode (`mirror` or `placeholders`).
    pub mode: String,
    /// Backing-cache cap in bytes, or `null` for unlimited.
    #[serde(deserialize_with = "de_opt_u64_string")]
    pub cache_cap: Option<String>,
    /// Backing-cache usage in bytes.
    #[serde(default = "zero_decimal", deserialize_with = "de_u64_string")]
    pub cache_used: String,
    /// Count of synced nodes.
    #[serde(default = "zero_decimal", deserialize_with = "de_u64_string")]
    pub synced_nodes: String,
    /// Count of dirty nodes.
    #[serde(default = "zero_decimal", deserialize_with = "de_u64_string")]
    pub dirty_nodes: String,
    /// Count of queued tombstones.
    #[serde(default = "zero_decimal", deserialize_with = "de_u64_string")]
    pub queued_tombstones: String,
    /// Count of errored nodes.
    #[serde(default = "zero_decimal", deserialize_with = "de_u64_string")]
    pub errored_nodes: String,
    /// Count of conflicted nodes.
    #[serde(default = "zero_decimal", deserialize_with = "de_u64_string")]
    pub conflicted_nodes: String,
    /// Whether the engine needs a sign-in.
    pub needs_sign_in: bool,
    /// Whether the Node sidecar is unavailable.
    pub sidecar_unavailable: bool,
}

impl Default for StatusSnapshot {
    fn default() -> Self {
        Self {
            state: String::new(),
            mode: String::new(),
            cache_cap: None,
            cache_used: zero_decimal(),
            synced_nodes: zero_decimal(),
            dirty_nodes: zero_decimal(),
            queued_tombstones: zero_decimal(),
            errored_nodes: zero_decimal(),
            conflicted_nodes: zero_decimal(),
            needs_sign_in: false,
            sidecar_unavailable: false,
        }
    }
}

/// Replace-only conflicts, errors, and pending-upload section.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct InboxSnapshot {
    /// Parked remote conflicts.
    pub conflicts: Vec<String>,
    /// Terminally-errored uploads.
    pub errored: Vec<ErroredItem>,
    /// Dirty upload paths, ordered by path.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub pending: Vec<String>,
}

/// One-shot lifecycle notices a late client would otherwise miss.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct LifecycleSnapshot {
    /// The engine reached its started state in this session.
    pub engine_started: bool,
    /// A layout migration ran in this session.
    pub layout_migrated: bool,
    /// Mount fallback notice, retained for the session.
    pub mount_error: Option<String>,
    /// Fatal engine error, if any.
    pub fatal: Option<String>,
}

/// An authoritative protocol-v1 engine snapshot.
///
/// Serialization always emits the `update:"Snapshot"` tag, the instance and
/// decimal-string sequence, the phase, and the replace-only sections. The
/// `status` key is omitted while the engine has not produced a real status.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// Protocol version answered by this snapshot.
    pub protocol: u32,
    /// Engine process instance id. A change means a new process.
    pub instance: String,
    /// Last broadcast sequence folded into this snapshot, as a decimal string.
    pub seq: String,
    /// Engine phase (`starting`, `login`, `running`, `failed`, `stopped`).
    pub phase: String,
    /// Auth section.
    pub auth: AuthSnapshot,
    /// Status section, or `None` before the first real legacy `Status`.
    pub status: Option<StatusSnapshot>,
    /// Inbox section.
    pub inbox: InboxSnapshot,
    /// Lifecycle notices.
    pub lifecycle: LifecycleSnapshot,
}

impl Snapshot {
    /// Builds the initial snapshot for a process instance at sequence `0`.
    pub fn initial(instance: impl Into<String>) -> Self {
        Self {
            protocol: super::PROTOCOL_VERSION,
            instance: instance.into(),
            seq: "0".to_owned(),
            phase: super::PHASE_STARTING.to_owned(),
            auth: AuthSnapshot {
                state: super::AUTH_STATE_UNKNOWN.to_owned(),
                ..AuthSnapshot::default()
            },
            status: None,
            inbox: InboxSnapshot::default(),
            lifecycle: LifecycleSnapshot::default(),
        }
    }

    /// Sets the process instance and sequence used by a detached snapshot.
    pub fn set_envelope(&mut self, instance: impl Into<String>, seq: u64) {
        self.instance = instance.into();
        self.seq = seq.to_string();
    }

    /// The decimal-string sequence currently carried by this snapshot.
    #[allow(dead_code)]
    pub fn seq_u64(&self) -> Option<u64> {
        self.seq.parse().ok()
    }
}

impl Serialize for Snapshot {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let field_count = 8 + usize::from(self.status.is_some());
        let mut state = serializer.serialize_struct("Snapshot", field_count)?;
        state.serialize_field("update", "Snapshot")?;
        state.serialize_field("protocol", &self.protocol)?;
        state.serialize_field("instance", &self.instance)?;
        state.serialize_field("seq", &self.seq)?;
        state.serialize_field("phase", &self.phase)?;
        state.serialize_field("auth", &self.auth)?;
        if let Some(status) = &self.status {
            state.serialize_field("status", status)?;
        }
        state.serialize_field("inbox", &self.inbox)?;
        state.serialize_field("lifecycle", &self.lifecycle)?;
        state.end()
    }
}

impl<'de> Deserialize<'de> for Snapshot {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Default, Deserialize)]
        #[serde(default)]
        struct RawSnapshot {
            update: Option<String>,
            protocol: u32,
            instance: String,
            #[serde(deserialize_with = "de_u64_string")]
            seq: String,
            phase: String,
            auth: AuthSnapshot,
            status: Option<StatusSnapshot>,
            inbox: InboxSnapshot,
            lifecycle: LifecycleSnapshot,
        }

        let raw = RawSnapshot::deserialize(deserializer)?;
        if raw.update.as_deref() != Some("Snapshot") {
            return Err(de::Error::custom("expected update Snapshot"));
        }
        Ok(Self {
            protocol: raw.protocol,
            instance: raw.instance,
            seq: raw.seq,
            phase: raw.phase,
            auth: raw.auth,
            status: raw.status,
            inbox: raw.inbox,
            lifecycle: raw.lifecycle,
        })
    }
}

fn zero_decimal() -> String {
    "0".to_owned()
}

/// A `u64` sent as either a JSON number or a decimal string.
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
        .map(|value| value.to_string())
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
            .map(|value| Some(value.to_string()))
            .map_err(de::Error::custom),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_golden_matches_go() {
        let snapshot = Snapshot {
            protocol: super::super::PROTOCOL_VERSION,
            instance: "engine-instance-id".to_owned(),
            seq: "812".to_owned(),
            phase: super::super::PHASE_RUNNING.to_owned(),
            auth: AuthSnapshot {
                state: super::super::AUTH_STATE_SIGNED_IN.to_owned(),
                email: Some("a@b.c".to_owned()),
                ..AuthSnapshot::default()
            },
            status: Some(StatusSnapshot {
                state: "running".to_owned(),
                mode: super::super::MODE_PLACEHOLDERS.to_owned(),
                cache_cap: None,
                cache_used: "10737418240".to_owned(),
                synced_nodes: "3".to_owned(),
                dirty_nodes: "0".to_owned(),
                queued_tombstones: "0".to_owned(),
                errored_nodes: "1".to_owned(),
                conflicted_nodes: "2".to_owned(),
                needs_sign_in: false,
                sidecar_unavailable: false,
            }),
            inbox: InboxSnapshot::default(),
            lifecycle: LifecycleSnapshot {
                engine_started: true,
                ..LifecycleSnapshot::default()
            },
        };
        let got = serde_json::to_string(&snapshot).expect("serialize");
        let want = concat!(
            r#"{"update":"Snapshot","protocol":1,"instance":"engine-instance-id","seq":"812","#,
            r#""phase":"running","auth":{"state":"signed_in","email":"a@b.c","login_url":null,"user_code":null,"error":null},"#,
            r#""status":{"state":"running","mode":"placeholders","cache_cap":null,"cache_used":"10737418240","synced_nodes":"3","#,
            r#""dirty_nodes":"0","queued_tombstones":"0","errored_nodes":"1","conflicted_nodes":"2","needs_sign_in":false,"#,
            r#""sidecar_unavailable":false},"inbox":{"conflicts":[],"errored":[]},"#,
            r#""lifecycle":{"engine_started":true,"layout_migrated":false,"mount_error":null,"fatal":null}}"#,
        );
        assert_eq!(got, want);
    }

    #[test]
    fn explicit_null_status_input_folds_to_none_and_is_omitted() {
        let line = concat!(
            r#"{"update":"Snapshot","protocol":1,"instance":"fixture-instance","seq":"0","#,
            r#""phase":"starting","auth":{"state":"unknown","email":null,"login_url":null,"user_code":null,"error":null},"#,
            r#""status":null,"inbox":{"conflicts":[],"errored":[]},"#,
            r#""lifecycle":{"engine_started":false,"layout_migrated":false,"mount_error":null,"fatal":null}}"#,
        );
        let snapshot: Snapshot = serde_json::from_str(line).expect("decode");
        assert!(snapshot.status.is_none());
        let encoded: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&snapshot).expect("encode")).expect("json");
        assert!(encoded.get("status").is_none());
    }

    #[test]
    fn numeric_and_string_sequence_forms_are_accepted() {
        let numeric: Snapshot = serde_json::from_str(
            r#"{"update":"Snapshot","protocol":1,"instance":"i","seq":812,"phase":"running"}"#,
        )
        .expect("numeric seq");
        assert_eq!(numeric.seq, "812");

        let text: Snapshot = serde_json::from_str(
            r#"{"update":"Snapshot","protocol":1,"instance":"i","seq":"12","phase":"running"}"#,
        )
        .expect("string seq");
        assert_eq!(text.seq, "12");
    }

    #[test]
    fn non_snapshot_tag_is_rejected() {
        let result = serde_json::from_str::<Snapshot>(r#"{"update":"Status"}"#);
        assert!(result.is_err());
    }
}
