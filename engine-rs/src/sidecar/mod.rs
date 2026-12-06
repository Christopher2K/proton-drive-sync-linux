//! Node sidecar JSON-RPC, discovery, process ownership, and test mock.
//!
//! The sidecar is the only path to Proton Drive (AGENT.md hard rule 3). This
//! module is a behavioural port of `engine-go/internal/sidecar`: NDJSON
//! JSON-RPC 2.0 over the child's stdio, request correlation, one notification
//! stream, discovery/spawn, and a deterministic in-process mock.
//!
//! The runtime owns exactly one [`SidecarClient`] for the lifetime of the
//! engine process and reuses it across internal session restarts. Notifications
//! are delivered through a bounded channel with backpressure, never a lossy
//! broadcast: a slow consumer pauses the read loop instead of dropping Drive
//! events.

mod jsonrpc;
// The scripted mock is exercised only by the sidecar integration tests.
#[allow(dead_code)]
#[cfg(test)]
pub mod mock;
pub mod spawn;

pub use jsonrpc::{JsonRpcClient, NotificationStream};

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;

/// JSON-RPC error codes used by the protocol (docs/protocol.md).
// The classified sidecar error surface feeds the retry/auth/conflict
// policies; transport and auth-lifecycle paths use the unclassified subset.
#[allow(dead_code)]
pub const ERR_CODE_AUTH_REQUIRED: i64 = 1001;
/// The persisted session expired; the host must re-run `auth.loginFork`.
#[allow(dead_code)]
pub const ERR_CODE_SESSION_EXPIRED: i64 = 1002;
/// The SDK exhausted its 429 retries; `data.retryAfter` may carry seconds.
#[allow(dead_code)]
pub const ERR_CODE_RATE_LIMITED: i64 = 1003;
/// Integrity check failed (download verification, etc.).
#[allow(dead_code)]
pub const ERR_CODE_INTEGRITY_ERROR: i64 = 1004;
/// A name or head conflict; keep both and retry with the available name.
#[allow(dead_code)]
pub const ERR_CODE_CONFLICT: i64 = 1005;
/// The sidecar's generic internal/transport failure.
#[allow(dead_code)]
pub const ERR_CODE_INTERNAL: i64 = 1099;

/// Client-side sentinel used when the stream dies under a pending request.
pub(crate) const ERR_CODE_CONNECTION_CLOSED: i64 = -32000;

/// A protocol-level JSON-RPC error object returned by the sidecar.
#[derive(Debug, Clone, PartialEq)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    /// `error.data`, preserved verbatim (rate-limit hints, conflict details).
    pub data: Option<Value>,
}

impl RpcError {
    pub fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }
}

/// Classification of a sidecar failure, mirroring the Go `ErrorKind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub enum ErrorKind {
    /// A request-level JSON-RPC error.
    Rpc,
    /// A response that could not be decoded or a request that could not encode.
    Malformed,
    /// A transport write failure.
    Io,
    /// The client or stream is closed.
    Closed,
    /// The caller cancelled the local wait; the peer may still finish.
    Cancelled,
    /// The caller's deadline elapsed; the correlation id is forgotten.
    TimedOut,
    /// Discovery or process creation failed.
    Spawn,
}

/// Everything the sidecar client can fail with.
#[derive(Debug, Clone, PartialEq)]
pub enum Error {
    /// A protocol-level error (see [`Error::code`]).
    Rpc(RpcError),
    /// The server sent something this client could not decode.
    Malformed(String),
    /// The transport write failed.
    #[allow(dead_code)]
    Io(String),
    /// The client/stream is closed.
    Closed,
    /// The local wait was cancelled.
    Cancelled,
    /// The local wait timed out.
    TimedOut,
    /// The sidecar could not be discovered or spawned.
    Spawn(String),
}

// Error classification lives with the retry/auth/conflict policies;
// connection_closed is the live helper.
#[allow(dead_code)]
impl Error {
    pub(crate) fn connection_closed() -> Self {
        Error::Rpc(RpcError::new(
            ERR_CODE_CONNECTION_CLOSED,
            "connection closed",
        ))
    }

    pub fn kind(&self) -> ErrorKind {
        match self {
            Error::Rpc(_) => ErrorKind::Rpc,
            Error::Malformed(_) => ErrorKind::Malformed,
            Error::Io(_) => ErrorKind::Io,
            Error::Closed => ErrorKind::Closed,
            Error::Cancelled => ErrorKind::Cancelled,
            Error::TimedOut => ErrorKind::TimedOut,
            Error::Spawn(_) => ErrorKind::Spawn,
        }
    }

    /// The request-level code, if this is an RPC error.
    pub fn code(&self) -> Option<i64> {
        match self {
            Error::Rpc(rpc) => Some(rpc.code),
            _ => None,
        }
    }

    /// The `data.retryAfter` hint in seconds, clamped at zero.
    pub fn retry_after(&self) -> Option<Duration> {
        let rpc = match self {
            Error::Rpc(rpc) => rpc,
            _ => return None,
        };
        let value = rpc.data.as_ref()?.get("retryAfter")?.as_f64()?;
        if !value.is_finite() {
            return None;
        }
        Some(Duration::from_secs_f64(value.max(0.0)))
    }

    /// Whether the transport itself is gone (process exit, stdout EOF, broken
    /// pipe), including the synthetic connection-closed drain error.
    pub fn is_connection_lost(&self) -> bool {
        match self {
            Error::Io(_) | Error::Closed => true,
            Error::Rpc(rpc) => {
                rpc.code == ERR_CODE_CONNECTION_CLOSED && rpc.message == "connection closed"
            }
            _ => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Rpc(rpc) => write!(f, "rpc error {}: {}", rpc.code, rpc.message),
            Error::Malformed(message) => write!(f, "malformed response: {message}"),
            Error::Io(message) => write!(f, "io error: {message}"),
            Error::Closed => f.write_str("client closed"),
            Error::Cancelled => f.write_str("call cancelled"),
            Error::TimedOut => f.write_str("call timed out"),
            Error::Spawn(message) => write!(f, "spawn sidecar: {message}"),
        }
    }
}

impl std::error::Error for Error {}

/// Whether `code` means the host must re-authenticate.
#[allow(dead_code)]
pub fn is_auth_code(code: i64) -> bool {
    code == ERR_CODE_AUTH_REQUIRED || code == ERR_CODE_SESSION_EXPIRED
}

/// Extracts the auth code (1001/1002) carried by `error`, if any.
#[allow(dead_code)]
pub fn auth_error_code(error: &Error) -> Option<i64> {
    error.code().filter(|code| is_auth_code(*code))
}

/// A cooperative cancellation token.
///
/// Cloning shares one signal. Cancelling wakes every waiter; the sidecar may
/// still complete the underlying operation, but the local correlation id is
/// forgotten and any late response is ignored.
#[derive(Debug, Clone)]
pub struct Cancellation {
    tx: watch::Sender<bool>,
    rx: watch::Receiver<bool>,
}

impl Cancellation {
    pub fn new() -> Self {
        let (tx, rx) = watch::channel(false);
        Self { tx, rx }
    }

    /// Requests cancellation.
    pub fn cancel(&self) {
        self.tx.send_replace(true);
    }

    /// Whether cancellation was already requested.
    pub fn is_cancelled(&self) -> bool {
        *self.rx.borrow()
    }

    /// Resolves once cancellation is requested.
    pub async fn cancelled(&self) {
        let mut rx = self.rx.clone();
        if *rx.borrow() {
            return;
        }
        while rx.changed().await.is_ok() {
            if *rx.borrow() {
                return;
            }
        }
    }
}

impl Default for Cancellation {
    fn default() -> Self {
        Self::new()
    }
}

/// The `type` field of a Drive node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
#[allow(dead_code)]
pub enum NodeKind {
    File,
    Folder,
    #[default]
    #[serde(other)]
    Unknown,
}

/// A Drive node as returned by `drive.*` methods.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct Node {
    pub uid: String,
    #[serde(default)]
    pub parent_uid: Option<String>,
    #[serde(default)]
    pub name: String,
    #[serde(rename = "type", default)]
    pub kind: NodeKind,
    #[serde(default)]
    pub size: Option<i64>,
    /// Unix seconds.
    #[serde(default)]
    pub mtime: Option<i64>,
    /// Hex SHA-1, files only.
    #[serde(default)]
    pub sha1: Option<String>,
    #[serde(default)]
    pub tree_event_scope_id: String,
}

#[allow(dead_code)]
impl Node {
    pub fn is_file(&self) -> bool {
        self.kind == NodeKind::File
    }

    pub fn is_folder(&self) -> bool {
        self.kind == NodeKind::Folder
    }
}

/// Per-node result of `drive.trash` / `drive.restore` / `drive.move`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[allow(dead_code)]
pub struct TrashResult {
    pub uid: String,
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub error: Option<String>,
}

/// Params for `drive.upload`. Exactly one of `parent_uid` (new file) or
/// `node_uid` (new revision) must be set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct UploadParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uid: Option<String>,
    pub name: String,
    pub path: String,
    pub size: i64,
    pub sha1: String,
    pub mtime: i64,
}

/// The kind of a `drive.event` notification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    NodeCreated,
    NodeUpdated,
    NodeDeleted,
    TreeRefresh,
    TreeRemove,
    FastForward,
}

/// The payload of a `drive.event` notification (F6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveEvent {
    #[serde(default)]
    pub scope_id: String,
    #[serde(default)]
    pub event_id: String,
    #[serde(rename = "type")]
    pub kind: EventKind,
    #[serde(default)]
    pub node_uid: Option<String>,
    #[serde(default)]
    pub parent_node_uid: Option<String>,
    #[serde(default)]
    pub is_trashed: Option<bool>,
}

/// A server-to-client notification (no id), decoded.
///
/// Unrecognised methods arrive as [`Notification::Other`] so the runtime can
/// log or forward them without breaking the stream.
#[derive(Debug, Clone, PartialEq)]
pub enum Notification {
    /// `auth.signInUrl` — display/open this URL to complete fork login.
    AuthSignInUrl { url: String, user_code: String },
    /// `transfer.progress`.
    TransferProgress {
        transfer_id: String,
        bytes: i64,
        total: i64,
    },
    /// `transfer.done` — uploads add node ids.
    TransferDone {
        transfer_id: String,
        node_uid: Option<String>,
        node_revision_uid: Option<String>,
    },
    /// `transfer.error`.
    TransferError {
        transfer_id: String,
        code: i64,
        message: String,
        retryable: bool,
        /// Server-driven rate-limit hint (`data.retryAfter` / `retryAfter`).
        retry_after: Option<Duration>,
    },
    /// `drive.event` (F6).
    DriveEvent(DriveEvent),
    /// Anything else.
    Other { method: String, params: Value },
}

/// Result of `auth.status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct AuthStatus {
    #[serde(default)]
    pub logged_in: bool,
    #[serde(default)]
    pub email: Option<String>,
}

/// Typed sidecar surface used by the runtime.
///
/// Futures are `Send` so the runtime can drive them from a spawned actor.
/// The trait is intentionally generic rather than object-safe: use
/// `Runtime<A: SidecarApi>` for the real client or a test double. The scripted
/// [`Mock`] connects a real [`SidecarClient`], so most tests need no trait.
// The full client surface backs the sync workflows; auth/session code uses
// only the lifecycle methods.
#[allow(dead_code)]
pub trait SidecarApi: Send + Sync {
    fn login_fork<'a>(
        &'a self,
        cancel: &'a Cancellation,
    ) -> impl Future<Output = Result<String, Error>> + Send + 'a;

    fn auth_status<'a>(&'a self) -> impl Future<Output = Result<AuthStatus, Error>> + Send + 'a;

    fn logout<'a>(&'a self) -> impl Future<Output = Result<(), Error>> + Send + 'a;

    fn get_root<'a>(&'a self) -> impl Future<Output = Result<Node, Error>> + Send + 'a;

    fn list_children<'a>(
        &'a self,
        parent_uid: &'a str,
    ) -> impl Future<Output = Result<Vec<Node>, Error>> + Send + 'a;

    fn get_node<'a>(
        &'a self,
        uid: &'a str,
    ) -> impl Future<Output = Result<Node, Error>> + Send + 'a;

    fn create_folder<'a>(
        &'a self,
        parent_uid: &'a str,
        name: &'a str,
    ) -> impl Future<Output = Result<Node, Error>> + Send + 'a;

    fn get_available_name<'a>(
        &'a self,
        parent_uid: &'a str,
        name: &'a str,
    ) -> impl Future<Output = Result<String, Error>> + Send + 'a;

    fn rename_node<'a>(
        &'a self,
        node_uid: &'a str,
        new_name: &'a str,
    ) -> impl Future<Output = Result<Node, Error>> + Send + 'a;

    fn move_node<'a>(
        &'a self,
        node_uid: &'a str,
        new_parent_uid: &'a str,
    ) -> impl Future<Output = Result<bool, Error>> + Send + 'a;

    fn trash<'a>(
        &'a self,
        uids: &'a [String],
    ) -> impl Future<Output = Result<Vec<TrashResult>, Error>> + Send + 'a;

    fn restore<'a>(
        &'a self,
        uids: &'a [String],
    ) -> impl Future<Output = Result<Vec<TrashResult>, Error>> + Send + 'a;

    fn list_trashed<'a>(&'a self) -> impl Future<Output = Result<Vec<Node>, Error>> + Send + 'a;

    fn upload<'a>(
        &'a self,
        params: &'a UploadParams,
    ) -> impl Future<Output = Result<String, Error>> + Send + 'a;

    fn download<'a>(
        &'a self,
        node_uid: &'a str,
        path: &'a str,
    ) -> impl Future<Output = Result<String, Error>> + Send + 'a;

    fn transfer_pause<'a>(
        &'a self,
        transfer_id: &'a str,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'a;

    fn transfer_resume<'a>(
        &'a self,
        transfer_id: &'a str,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'a;

    fn transfer_cancel<'a>(
        &'a self,
        transfer_id: &'a str,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'a;

    fn events_start<'a>(
        &'a self,
        scope_id: &'a str,
        last_event_id: Option<&'a str>,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'a;

    fn events_stop<'a>(
        &'a self,
        scope_id: &'a str,
    ) -> impl Future<Output = Result<(), Error>> + Send + 'a;
}

/// A client connected to a sidecar (real child process or in-process mock).
#[derive(Clone)]
pub struct SidecarClient {
    rpc: Arc<JsonRpcClient>,
}

// Drive/tree/transfer calls back the sync workflows; the runtime uses the
// auth/lifecycle calls.
#[allow(dead_code)]
impl SidecarClient {
    /// Builds a typed client over an arbitrary byte stream.
    pub fn new<R, W>(reader: R, writer: W) -> (Self, NotificationStream)
    where
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let (rpc, notifications) = JsonRpcClient::new(reader, writer);
        (Self { rpc: Arc::new(rpc) }, notifications)
    }

    /// The underlying JSON-RPC client (framing, cancellation, deadlines).
    pub fn rpc(&self) -> &JsonRpcClient {
        &self.rpc
    }

    /// Closes the client and fails any pending call.
    pub async fn close(&self) {
        self.rpc.close().await;
    }

    pub async fn login_fork(&self, cancel: &Cancellation) -> Result<String, Error> {
        let raw = self
            .rpc
            .call_cancellable("auth.loginFork", serde_json::json!({}), cancel)
            .await?;
        decode(decode_field(&raw, "email")?)
    }

    pub async fn auth_status(&self) -> Result<AuthStatus, Error> {
        let raw = self.rpc.call("auth.status", serde_json::json!({})).await?;
        decode(&raw)
    }

    pub async fn logout(&self) -> Result<(), Error> {
        self.rpc
            .call("auth.logout", serde_json::json!({}))
            .await
            .map(|_| ())
    }

    pub async fn get_root(&self) -> Result<Node, Error> {
        let raw = self
            .rpc
            .call("drive.getRoot", serde_json::json!({}))
            .await?;
        decode(&raw)
    }

    pub async fn list_children(&self, parent_uid: &str) -> Result<Vec<Node>, Error> {
        let raw = self
            .rpc
            .call(
                "drive.listChildren",
                serde_json::json!({ "parentUid": parent_uid }),
            )
            .await?;
        decode(decode_field(&raw, "nodes")?)
    }

    pub async fn get_node(&self, uid: &str) -> Result<Node, Error> {
        let raw = self
            .rpc
            .call("drive.getNode", serde_json::json!({ "uid": uid }))
            .await?;
        decode(&raw)
    }

    pub async fn create_folder(&self, parent_uid: &str, name: &str) -> Result<Node, Error> {
        let raw = self
            .rpc
            .call(
                "drive.createFolder",
                serde_json::json!({ "parentUid": parent_uid, "name": name }),
            )
            .await?;
        decode(&raw)
    }

    pub async fn get_available_name(&self, parent_uid: &str, name: &str) -> Result<String, Error> {
        let raw = self
            .rpc
            .call(
                "drive.getAvailableName",
                serde_json::json!({ "parentUid": parent_uid, "name": name }),
            )
            .await?;
        decode(decode_field(&raw, "name")?)
    }

    pub async fn rename_node(&self, node_uid: &str, new_name: &str) -> Result<Node, Error> {
        let raw = self
            .rpc
            .call(
                "drive.rename",
                serde_json::json!({ "nodeUid": node_uid, "newName": new_name }),
            )
            .await?;
        decode(decode_field(&raw, "node")?)
    }

    pub async fn move_node(&self, node_uid: &str, new_parent_uid: &str) -> Result<bool, Error> {
        let raw = self
            .rpc
            .call(
                "drive.move",
                serde_json::json!({ "nodeUid": node_uid, "newParentUid": new_parent_uid }),
            )
            .await?;
        let results: Vec<TrashResult> = decode(decode_field(&raw, "results")?)?;
        Ok(results.first().is_some_and(|result| result.ok))
    }

    async fn call_uids(&self, method: &str, uids: &[String]) -> Result<Vec<TrashResult>, Error> {
        let raw = self
            .rpc
            .call(method, serde_json::json!({ "uids": uids }))
            .await?;
        decode(decode_field(&raw, "results")?)
    }

    pub async fn trash(&self, uids: &[String]) -> Result<Vec<TrashResult>, Error> {
        self.call_uids("drive.trash", uids).await
    }

    pub async fn restore(&self, uids: &[String]) -> Result<Vec<TrashResult>, Error> {
        self.call_uids("drive.restore", uids).await
    }

    pub async fn list_trashed(&self) -> Result<Vec<Node>, Error> {
        let raw = self
            .rpc
            .call("drive.listTrashed", serde_json::json!({}))
            .await?;
        decode(decode_field(&raw, "nodes")?)
    }

    pub async fn upload(&self, params: &UploadParams) -> Result<String, Error> {
        let params = serde_json::to_value(params)
            .map_err(|error| Error::Malformed(format!("encode upload params: {error}")))?;
        let raw = self.rpc.call("drive.upload", params).await?;
        decode(decode_field(&raw, "transferId")?)
    }

    pub async fn download(&self, node_uid: &str, path: &str) -> Result<String, Error> {
        let raw = self
            .rpc
            .call(
                "drive.download",
                serde_json::json!({ "nodeUid": node_uid, "path": path }),
            )
            .await?;
        decode(decode_field(&raw, "transferId")?)
    }

    async fn transfer_call(&self, method: &str, transfer_id: &str) -> Result<(), Error> {
        self.rpc
            .call(method, serde_json::json!({ "transferId": transfer_id }))
            .await
            .map(|_| ())
    }

    pub async fn transfer_pause(&self, transfer_id: &str) -> Result<(), Error> {
        self.transfer_call("transfer.pause", transfer_id).await
    }

    pub async fn transfer_resume(&self, transfer_id: &str) -> Result<(), Error> {
        self.transfer_call("transfer.resume", transfer_id).await
    }

    pub async fn transfer_cancel(&self, transfer_id: &str) -> Result<(), Error> {
        self.transfer_call("transfer.cancel", transfer_id).await
    }

    pub async fn events_start(
        &self,
        scope_id: &str,
        last_event_id: Option<&str>,
    ) -> Result<(), Error> {
        let mut params = serde_json::json!({ "scopeId": scope_id });
        if let Some(last_event_id) = last_event_id {
            params["lastEventId"] = Value::String(last_event_id.to_string());
        }
        self.rpc
            .call("drive.events.start", params)
            .await
            .map(|_| ())
    }

    pub async fn events_stop(&self, scope_id: &str) -> Result<(), Error> {
        self.rpc
            .call(
                "drive.events.stop",
                serde_json::json!({ "scopeId": scope_id }),
            )
            .await
            .map(|_| ())
    }
}

#[allow(dead_code)]
impl SidecarApi for SidecarClient {
    async fn login_fork(&self, cancel: &Cancellation) -> Result<String, Error> {
        SidecarClient::login_fork(self, cancel).await
    }

    async fn auth_status(&self) -> Result<AuthStatus, Error> {
        SidecarClient::auth_status(self).await
    }

    async fn logout(&self) -> Result<(), Error> {
        SidecarClient::logout(self).await
    }

    async fn get_root(&self) -> Result<Node, Error> {
        SidecarClient::get_root(self).await
    }

    async fn list_children(&self, parent_uid: &str) -> Result<Vec<Node>, Error> {
        SidecarClient::list_children(self, parent_uid).await
    }

    async fn get_node(&self, uid: &str) -> Result<Node, Error> {
        SidecarClient::get_node(self, uid).await
    }

    async fn create_folder(&self, parent_uid: &str, name: &str) -> Result<Node, Error> {
        SidecarClient::create_folder(self, parent_uid, name).await
    }

    async fn get_available_name(&self, parent_uid: &str, name: &str) -> Result<String, Error> {
        SidecarClient::get_available_name(self, parent_uid, name).await
    }

    async fn rename_node(&self, node_uid: &str, new_name: &str) -> Result<Node, Error> {
        SidecarClient::rename_node(self, node_uid, new_name).await
    }

    async fn move_node(&self, node_uid: &str, new_parent_uid: &str) -> Result<bool, Error> {
        SidecarClient::move_node(self, node_uid, new_parent_uid).await
    }

    async fn trash(&self, uids: &[String]) -> Result<Vec<TrashResult>, Error> {
        SidecarClient::trash(self, uids).await
    }

    async fn restore(&self, uids: &[String]) -> Result<Vec<TrashResult>, Error> {
        SidecarClient::restore(self, uids).await
    }

    async fn list_trashed(&self) -> Result<Vec<Node>, Error> {
        SidecarClient::list_trashed(self).await
    }

    async fn upload(&self, params: &UploadParams) -> Result<String, Error> {
        SidecarClient::upload(self, params).await
    }

    async fn download(&self, node_uid: &str, path: &str) -> Result<String, Error> {
        SidecarClient::download(self, node_uid, path).await
    }

    async fn transfer_pause(&self, transfer_id: &str) -> Result<(), Error> {
        SidecarClient::transfer_pause(self, transfer_id).await
    }

    async fn transfer_resume(&self, transfer_id: &str) -> Result<(), Error> {
        SidecarClient::transfer_resume(self, transfer_id).await
    }

    async fn transfer_cancel(&self, transfer_id: &str) -> Result<(), Error> {
        SidecarClient::transfer_cancel(self, transfer_id).await
    }

    async fn events_start(&self, scope_id: &str, last_event_id: Option<&str>) -> Result<(), Error> {
        SidecarClient::events_start(self, scope_id, last_event_id).await
    }

    async fn events_stop(&self, scope_id: &str) -> Result<(), Error> {
        SidecarClient::events_stop(self, scope_id).await
    }
}

fn decode_field<'a>(raw: &'a Value, key: &str) -> Result<&'a Value, Error> {
    raw.get(key)
        .ok_or_else(|| Error::Malformed(format!("missing field `{key}` in response")))
}

fn decode<T: serde::de::DeserializeOwned>(value: &Value) -> Result<T, Error> {
    serde_json::from_value(value.clone())
        .map_err(|error| Error::Malformed(format!("decode response: {error}")))
}
