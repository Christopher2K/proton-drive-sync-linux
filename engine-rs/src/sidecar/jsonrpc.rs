//! NDJSON JSON-RPC 2.0 framing, request correlation, and notifications.
//!
//! One writer task serialises outbound requests; one reader task decodes
//! responses and notifications. Pending calls are correlated by monotonically
//! increasing id, so responses may arrive in any order and concurrent callers
//! never steal each other's results.
//!
//! The notification channel is bounded. A slow consumer applies backpressure to
//! the reader instead of silently dropping Drive events; responses already on
//! the wire are still correlated as soon as the consumer drains.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use super::{
    Cancellation, DriveEvent, ERR_CODE_CONNECTION_CLOSED, Error, EventKind, Notification, RpcError,
};

/// Default capacity of the outbound request queue.
const WRITE_QUEUE_CAPACITY: usize = 256;
/// Default capacity of the notification channel.
pub const DEFAULT_NOTIFICATION_CAPACITY: usize = 256;

/// Receiver end of the single notification stream.
pub type NotificationStream = mpsc::Receiver<Notification>;

type CallOutcome = Result<Value, RpcError>;

struct Shared {
    pending: Mutex<HashMap<u64, oneshot::Sender<CallOutcome>>>,
    next_id: AtomicU64,
    closed: AtomicBool,
    close_tx: watch::Sender<bool>,
}

/// An async JSON-RPC 2.0 client over an NDJSON stream.
///
/// Safe for concurrent use; calls are correlated by id. Dropping the client
/// closes the transport and aborts background tasks; prefer [`close`] for a
/// graceful shutdown.
pub struct JsonRpcClient {
    shared: Arc<Shared>,
    write_tx: Mutex<Option<mpsc::Sender<String>>>,
    writer_task: Mutex<Option<JoinHandle<()>>>,
    reader_task: Mutex<Option<JoinHandle<()>>>,
}

impl JsonRpcClient {
    /// Creates a client over an arbitrary byte stream and returns the single
    /// notification stream.
    pub fn new<R, W>(reader: R, writer: W) -> (Self, NotificationStream)
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        Self::with_capacity(reader, writer, DEFAULT_NOTIFICATION_CAPACITY)
    }

    /// Creates a client with an explicit notification-channel capacity.
    pub fn with_capacity<R, W>(
        reader: R,
        writer: W,
        notification_capacity: usize,
    ) -> (Self, NotificationStream)
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (notification_tx, notification_rx) = mpsc::channel(notification_capacity.max(1));
        let (write_tx, write_rx) = mpsc::channel(WRITE_QUEUE_CAPACITY);
        let (close_tx, close_rx) = watch::channel(false);
        let shared = Arc::new(Shared {
            pending: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            close_tx,
        });

        let writer_task = tokio::spawn(write_loop(
            write_rx,
            writer,
            Arc::clone(&shared),
            close_rx.clone(),
        ));
        let reader_task = tokio::spawn(read_loop(
            reader,
            Arc::clone(&shared),
            notification_tx,
            close_rx,
        ));

        let client = Self {
            shared,
            write_tx: Mutex::new(Some(write_tx)),
            writer_task: Mutex::new(Some(writer_task)),
            reader_task: Mutex::new(Some(reader_task)),
        };
        (client, notification_rx)
    }

    /// Sends a request and awaits the correlated response.
    pub async fn call(&self, method: &str, params: Value) -> Result<Value, Error> {
        self.call_with(method, params, None, None).await
    }

    /// Sends a request and waits until cancelled. Cancelling stops the local
    /// wait and forgets the correlation id; a late response is ignored.
    pub async fn call_cancellable(
        &self,
        method: &str,
        params: Value,
        cancel: &Cancellation,
    ) -> Result<Value, Error> {
        self.call_with(method, params, Some(cancel), None).await
    }

    /// Sends a request and waits at most `deadline`. On timeout the correlation
    /// id is forgotten and a late response is ignored.
    #[allow(dead_code)]
    pub async fn call_timeout(
        &self,
        method: &str,
        params: Value,
        deadline: Duration,
    ) -> Result<Value, Error> {
        self.call_with(method, params, None, Some(deadline)).await
    }

    async fn call_with(
        &self,
        method: &str,
        params: Value,
        cancel: Option<&Cancellation>,
        deadline: Option<Duration>,
    ) -> Result<Value, Error> {
        let (id, response) = self.register()?;
        let line = match encode_request(id, method, params) {
            Ok(line) => line,
            Err(error) => {
                self.forget(id);
                return Err(error);
            }
        };

        let core = async {
            self.send_line(line).await?;
            match response.await {
                Ok(outcome) => outcome.map_err(Error::Rpc),
                Err(_) => Err(Error::Closed),
            }
        };
        tokio::pin!(core);

        let cancel_wait = async {
            match cancel {
                Some(cancel) => cancel.cancelled().await,
                None => std::future::pending().await,
            }
        };
        let deadline_wait = async {
            match deadline {
                Some(deadline) => tokio::time::sleep(deadline).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(cancel_wait);
        tokio::pin!(deadline_wait);

        let outcome = tokio::select! {
            outcome = &mut core => outcome,
            _ = &mut cancel_wait => {
                self.forget(id);
                Err(Error::Cancelled)
            }
            _ = &mut deadline_wait => {
                self.forget(id);
                Err(Error::TimedOut)
            }
        };
        outcome
    }

    /// Closes the write side, fails pending calls, and stops both tasks.
    pub async fn close(&self) {
        if self.shared.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        self.shared.close_tx.send_replace(true);
        fail_pending(&self.shared, Error::Closed);
        let write_tx = self
            .write_tx
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        drop(write_tx);
        let writer = self
            .writer_task
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        if let Some(writer) = writer {
            let _ = writer.await;
        }
        let reader = self
            .reader_task
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        if let Some(reader) = reader {
            reader.abort();
            let _ = reader.await;
        }
    }

    /// Number of requests still awaiting a response (test/diagnostic seam).
    #[doc(hidden)]
    #[allow(dead_code)]
    pub fn pending_count(&self) -> usize {
        self.shared
            .pending
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .len()
    }

    fn register(&self) -> Result<(u64, oneshot::Receiver<CallOutcome>), Error> {
        let mut pending = self
            .shared
            .pending
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if self.shared.closed.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        let id = self.shared.next_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        pending.insert(id, tx);
        Ok((id, rx))
    }

    fn forget(&self, id: u64) {
        self.shared
            .pending
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(&id);
    }

    async fn send_line(&self, line: String) -> Result<(), Error> {
        let sender = self
            .write_tx
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        let sender = sender.ok_or(Error::Closed)?;
        sender.send(line).await.map_err(|_| Error::Closed)
    }
}

impl Drop for JsonRpcClient {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.close_tx.send_replace(true);
        fail_pending(&self.shared, Error::Closed);
        if let Ok(mut sender) = self.write_tx.lock() {
            sender.take();
        }
        if let Ok(mut writer) = self.writer_task.lock()
            && let Some(writer) = writer.take()
        {
            writer.abort();
        }
        if let Ok(mut reader) = self.reader_task.lock()
            && let Some(reader) = reader.take()
        {
            reader.abort();
        }
    }
}

async fn write_loop<W>(
    mut queue: mpsc::Receiver<String>,
    mut writer: W,
    shared: Arc<Shared>,
    mut close_rx: watch::Receiver<bool>,
) where
    W: AsyncWrite + Unpin,
{
    let mut failed = false;
    loop {
        let line = tokio::select! {
            _ = close_rx.changed() => break,
            line = queue.recv() => line,
        };
        let Some(line) = line else {
            break;
        };
        if shared.closed.load(Ordering::SeqCst) {
            break;
        }
        if writer.write_all(line.as_bytes()).await.is_err() {
            failed = true;
            break;
        }
        if writer.write_all(b"\n").await.is_err() {
            failed = true;
            break;
        }
        if writer.flush().await.is_err() {
            failed = true;
            break;
        }
    }
    let _ = writer.flush().await;
    let _ = writer.shutdown().await;

    if failed && !shared.closed.swap(true, Ordering::SeqCst) {
        shared.close_tx.send_replace(true);
        fail_pending(&shared, Error::connection_closed());
    }
}

async fn read_loop<R>(
    reader: R,
    shared: Arc<Shared>,
    notification_tx: mpsc::Sender<Notification>,
    mut close_rx: watch::Receiver<bool>,
) where
    R: AsyncRead + Unpin,
{
    let mut reader = BufReader::new(reader);
    let mut buffer = Vec::new();

    loop {
        buffer.clear();
        let read = tokio::select! {
            _ = close_rx.changed() => break,
            read = reader.read_until(b'\n', &mut buffer) => read,
        };
        let read = match read {
            Ok(read) => read,
            Err(_) => break,
        };
        if read == 0 {
            break;
        }

        let line = String::from_utf8_lossy(&buffer);
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let incoming = match decode_message(line) {
            Ok(incoming) => incoming,
            // Skip malformed lines, mirroring the Go read loop.
            Err(_) => continue,
        };

        match incoming {
            Incoming::Response { id, outcome } => {
                let sender = shared
                    .pending
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .remove(&id);
                if let Some(sender) = sender {
                    let _ = sender.send(outcome);
                }
            }
            Incoming::Notification { method, params } => {
                let notification = parse_notification(&method, &params);
                let send = notification_tx.send(notification);
                tokio::select! {
                    biased;
                    delivered = send => {
                        if delivered.is_err() {
                            break;
                        }
                    }
                    _ = close_rx.changed() => break,
                }
            }
            Incoming::Unknown => {}
        }
    }

    let was_closed = shared.closed.swap(true, Ordering::SeqCst);
    fail_pending(&shared, Error::connection_closed());
    if !was_closed {
        shared.close_tx.send_replace(true);
    }
    drop(notification_tx);
}

fn fail_pending(shared: &Shared, error: Error) {
    let rpc_error = match error {
        Error::Rpc(rpc) => rpc,
        Error::Closed => RpcError::new(ERR_CODE_CONNECTION_CLOSED, "connection closed"),
        other => RpcError::new(ERR_CODE_CONNECTION_CLOSED, other.to_string()),
    };
    let mut pending = shared
        .pending
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    for (_, sender) in pending.drain() {
        let _ = sender.send(Err(rpc_error.clone()));
    }
}

#[derive(Serialize)]
struct Request<'a> {
    jsonrpc: &'static str,
    id: u64,
    method: &'a str,
    params: Value,
}

pub(crate) fn encode_request(id: u64, method: &str, params: Value) -> Result<String, Error> {
    serde_json::to_string(&Request {
        jsonrpc: "2.0",
        id,
        method,
        params,
    })
    .map_err(|error| Error::Malformed(format!("encode request: {error}")))
}

#[derive(Debug, PartialEq)]
pub(crate) enum Incoming {
    Response {
        id: u64,
        outcome: Result<Value, RpcError>,
    },
    Notification {
        method: String,
        params: Value,
    },
    Unknown,
}

pub(crate) fn decode_message(line: &str) -> Result<Incoming, String> {
    let value: Value = serde_json::from_str(line).map_err(|error| error.to_string())?;
    let object = value
        .as_object()
        .ok_or_else(|| "message is not an object".to_string())?;

    if let Some(id_value) = object.get("id") {
        let id = id_value.as_u64().ok_or_else(|| "invalid id".to_string())?;
        let outcome = match object.get("error") {
            None | Some(Value::Null) => Ok(object.get("result").cloned().unwrap_or(Value::Null)),
            Some(error) => {
                let code = error.get("code").and_then(Value::as_i64).unwrap_or(-32000);
                let message = error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown error")
                    .to_string();
                let data = error.get("data").cloned();
                Err(RpcError {
                    code,
                    message,
                    data,
                })
            }
        };
        return Ok(Incoming::Response { id, outcome });
    }

    if let Some(method_value) = object.get("method") {
        let method = method_value
            .as_str()
            .ok_or_else(|| "method is not a string".to_string())?
            .to_string();
        let params = object.get("params").cloned().unwrap_or(Value::Null);
        return Ok(Incoming::Notification { method, params });
    }

    Ok(Incoming::Unknown)
}

pub(crate) fn parse_notification(method: &str, params: &Value) -> Notification {
    let object = params.as_object();
    let string = |key: &str| {
        object
            .and_then(|map| map.get(key))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };
    let integer = |key: &str| {
        object
            .and_then(|map| map.get(key))
            .and_then(Value::as_i64)
            .unwrap_or(0)
    };
    let optional_string = |key: &str| {
        object
            .and_then(|map| map.get(key))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let optional_float = |key: &str| object.and_then(|map| map.get(key)).and_then(Value::as_f64);

    match method {
        "auth.signInUrl" => Notification::AuthSignInUrl {
            url: string("url"),
            user_code: string("userCode"),
        },
        "transfer.progress" => Notification::TransferProgress {
            transfer_id: string("transferId"),
            bytes: integer("bytes"),
            total: integer("total"),
        },
        "transfer.done" => Notification::TransferDone {
            transfer_id: string("transferId"),
            node_uid: optional_string("nodeUid"),
            node_revision_uid: optional_string("nodeRevisionUid"),
        },
        "transfer.error" => {
            let retryable = object
                .and_then(|map| map.get("retryable"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let retry_after = optional_float("retryAfter")
                .filter(|value| value.is_finite() && *value >= 0.0)
                .map(Duration::from_secs_f64);
            Notification::TransferError {
                transfer_id: string("transferId"),
                code: integer("code"),
                message: string("message"),
                retryable,
                retry_after,
            }
        }
        "drive.event" => match parse_drive_event(params) {
            Some(event) => Notification::DriveEvent(event),
            None => Notification::Other {
                method: method.to_string(),
                params: params.clone(),
            },
        },
        _ => Notification::Other {
            method: method.to_string(),
            params: params.clone(),
        },
    }
}

fn parse_drive_event(params: &Value) -> Option<DriveEvent> {
    let object = params.as_object()?;
    let kind = match object.get("type").and_then(Value::as_str)? {
        "node_created" => EventKind::NodeCreated,
        "node_updated" => EventKind::NodeUpdated,
        "node_deleted" => EventKind::NodeDeleted,
        "tree_refresh" => EventKind::TreeRefresh,
        "tree_remove" => EventKind::TreeRemove,
        "fast_forward" => EventKind::FastForward,
        _ => return None,
    };
    let string = |key: &str| {
        object
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };
    let optional_string = |key: &str| object.get(key).and_then(Value::as_str).map(str::to_string);
    let optional_bool = |key: &str| object.get(key).and_then(Value::as_bool);
    Some(DriveEvent {
        scope_id: string("scopeId"),
        event_id: string("eventId"),
        kind,
        node_uid: optional_string("nodeUid"),
        parent_node_uid: optional_string("parentNodeUid"),
        is_trashed: optional_bool("isTrashed"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn encodes_canonical_request_shape() {
        let line = encode_request(7, "drive.getNode", json!({ "uid": "u" })).unwrap();
        let value: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["jsonrpc"], "2.0");
        assert_eq!(value["id"], 7);
        assert_eq!(value["method"], "drive.getNode");
        assert_eq!(value["params"]["uid"], "u");
    }

    #[test]
    fn decodes_response_variants() {
        let Incoming::Response { id, outcome } =
            decode_message(r#"{"jsonrpc":"2.0","id":3,"result":{"a":1}}"#).unwrap()
        else {
            panic!("expected response");
        };
        assert_eq!(id, 3);
        assert_eq!(outcome.unwrap(), json!({ "a": 1 }));

        let Incoming::Response { outcome, .. } = decode_message(
            r#"{"jsonrpc":"2.0","id":4,"error":{"code":1003,"message":"slow","data":{"retryAfter":1.5}}}"#,
        )
        .unwrap()
        else {
            panic!("expected response");
        };
        let error = outcome.unwrap_err();
        assert_eq!(error.code, 1003);
        assert_eq!(error.data, Some(json!({ "retryAfter": 1.5 })));

        // Missing result preserves JSON null.
        let Incoming::Response { outcome, .. } =
            decode_message(r#"{"jsonrpc":"2.0","id":5}"#).unwrap()
        else {
            panic!("expected response");
        };
        assert_eq!(outcome.unwrap(), Value::Null);
    }

    #[test]
    fn decodes_notifications() {
        let Incoming::Notification { method, params } = decode_message(
            r#"{"jsonrpc":"2.0","method":"transfer.progress","params":{"transferId":"t","bytes":2,"total":4}}"#,
        )
        .unwrap() else {
            panic!("expected notification");
        };
        assert_eq!(method, "transfer.progress");
        assert_eq!(
            parse_notification(&method, &params),
            Notification::TransferProgress {
                transfer_id: "t".into(),
                bytes: 2,
                total: 4
            }
        );

        let transfer_error = parse_notification(
            "transfer.error",
            &json!({
                "transferId": "t9",
                "code": 1003,
                "message": "rate_limited",
                "retryable": true,
                "retryAfter": 2.5
            }),
        );
        assert_eq!(
            transfer_error,
            Notification::TransferError {
                transfer_id: "t9".into(),
                code: 1003,
                message: "rate_limited".into(),
                retryable: true,
                retry_after: Some(Duration::from_millis(2500)),
            }
        );
    }

    #[test]
    fn unknown_event_kind_falls_back_to_other() {
        let notification = parse_notification(
            "drive.event",
            &json!({ "scopeId": "s", "eventId": "e", "type": "martian" }),
        );
        assert!(matches!(notification, Notification::Other { .. }));
    }

    #[test]
    fn malformed_lines_are_errors() {
        assert!(decode_message("{not json").is_err());
        assert!(decode_message(r#"{"jsonrpc":"2.0","id":-1}"#).is_err());
        assert!(decode_message(r#"{"jsonrpc":"2.0","method":5}"#).is_err());
    }
}
