//! Deterministic in-process sidecar for tests.
//!
//! The mock speaks the real NDJSON JSON-RPC protocol over a duplex pipe, so it
//! exercises the production client's framing, correlation, cancellation, and
//! notification paths instead of bypassing them with a trait double.
//!
//! The default tree matches `engine-go/internal/sidecar/mock.go`: root `root`
//! with folder `Documents` and file `hello.txt` ("hello drive").

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use serde::Deserialize;
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use super::{
    DriveEvent, ERR_CODE_CONFLICT, ERR_CODE_CONNECTION_CLOSED, ERR_CODE_INTERNAL, EventKind, Node,
    NodeKind, NotificationStream, SidecarClient,
};

const DEFAULT_SCOPE: &str = "scope-1";

struct MockNode {
    uid: String,
    parent_uid: Option<String>,
    name: String,
    kind: NodeKind,
    size: Option<i64>,
    mtime: Option<i64>,
    sha1: Option<String>,
    content: Vec<u8>,
    trashed: bool,
}

#[derive(Clone)]
struct Call {
    method: String,
    args: Vec<String>,
}

struct ScriptedFailure {
    code: i64,
    message: String,
    retryable: bool,
    retry_after: Option<f64>,
}

struct MockState {
    nodes: HashMap<String, MockNode>,
    next_node: i64,
    next_transfer: i64,
    next_event: i64,
    scope_id: String,
    calls: Vec<Call>,
    events_start_calls: usize,
    get_root_failures: usize,
    list_children_failures: usize,
    offline: bool,
    upload_failures: HashMap<String, VecDeque<ScriptedFailure>>,
    download_failures: HashMap<String, VecDeque<ScriptedFailure>>,
}

impl MockState {
    fn alloc_uid(&mut self) -> String {
        self.next_node += 1;
        format!("node-{}", self.next_node)
    }

    fn alloc_transfer(&mut self) -> String {
        self.next_transfer += 1;
        format!("transfer-{}", self.next_transfer)
    }

    fn alloc_event(&mut self) -> String {
        self.next_event += 1;
        format!("evt-{}", self.next_event)
    }

    fn children_of(&self, parent_uid: &str) -> Vec<&MockNode> {
        let mut children: Vec<&MockNode> = self
            .nodes
            .values()
            .filter(|node| !node.trashed && node.parent_uid.as_deref() == Some(parent_uid))
            .collect();
        children.sort_by(|left, right| left.name.cmp(&right.name));
        children
    }

    fn to_node(&self, node: &MockNode) -> Node {
        Node {
            uid: node.uid.clone(),
            parent_uid: node.parent_uid.clone(),
            name: node.name.clone(),
            kind: node.kind,
            size: node.size,
            mtime: node.mtime,
            sha1: node.sha1.clone(),
            tree_event_scope_id: self.scope_id.clone(),
        }
    }

    fn insert_file(
        &mut self,
        parent_uid: Option<String>,
        name: String,
        content: Vec<u8>,
    ) -> String {
        let uid = self.alloc_uid();
        let sha1 = hex_sha1(&content);
        let size = content.len() as i64;
        self.nodes.insert(
            uid.clone(),
            MockNode {
                uid: uid.clone(),
                parent_uid,
                name,
                kind: NodeKind::File,
                size: Some(size),
                mtime: Some(1_700_000_000),
                sha1: Some(sha1),
                content,
                trashed: false,
            },
        );
        uid
    }

    fn insert_folder(&mut self, parent_uid: Option<String>, name: String) -> String {
        let uid = self.alloc_uid();
        self.nodes.insert(
            uid.clone(),
            MockNode {
                uid: uid.clone(),
                parent_uid,
                name,
                kind: NodeKind::Folder,
                size: None,
                mtime: Some(1_700_000_000),
                sha1: None,
                content: Vec::new(),
                trashed: false,
            },
        );
        uid
    }
}

/// The deterministic mock sidecar.
pub struct Mock {
    state: Arc<Mutex<MockState>>,
}

/// Controls the mock while its server runs.
#[derive(Clone)]
pub struct MockHandle {
    state: Arc<Mutex<MockState>>,
    outbox: mpsc::UnboundedSender<String>,
}

impl Mock {
    /// Builds the default tree: root `root` with folder `Documents`
    /// (`node-docs`) and file `hello.txt` (`node-hello`, "hello drive").
    pub fn new() -> Self {
        let mut nodes = HashMap::new();
        nodes.insert(
            "root".to_string(),
            MockNode {
                uid: "root".to_string(),
                parent_uid: None,
                name: String::new(),
                kind: NodeKind::Folder,
                size: None,
                mtime: Some(1_700_000_000),
                sha1: None,
                content: Vec::new(),
                trashed: false,
            },
        );
        nodes.insert(
            "node-docs".to_string(),
            MockNode {
                uid: "node-docs".to_string(),
                parent_uid: Some("root".to_string()),
                name: "Documents".to_string(),
                kind: NodeKind::Folder,
                size: None,
                mtime: Some(1_700_000_000),
                sha1: None,
                content: Vec::new(),
                trashed: false,
            },
        );
        let content = b"hello drive".to_vec();
        nodes.insert(
            "node-hello".to_string(),
            MockNode {
                uid: "node-hello".to_string(),
                parent_uid: Some("root".to_string()),
                name: "hello.txt".to_string(),
                kind: NodeKind::File,
                size: Some(content.len() as i64),
                mtime: Some(1_700_000_000),
                sha1: Some(hex_sha1(&content)),
                content,
                trashed: false,
            },
        );
        let state = MockState {
            nodes,
            next_node: 100,
            next_transfer: 0,
            next_event: 0,
            scope_id: DEFAULT_SCOPE.to_string(),
            calls: Vec::new(),
            events_start_calls: 0,
            get_root_failures: 0,
            list_children_failures: 0,
            offline: false,
            upload_failures: HashMap::new(),
            download_failures: HashMap::new(),
        };
        Self {
            state: Arc::new(Mutex::new(state)),
        }
    }

    /// Builds the default mock with node/transfer counters starting at `seq`.
    pub fn with_seq(seq: i64) -> Self {
        let mock = Self::new();
        {
            let mut state = lock(&mock.state);
            state.next_node = seq;
            state.next_transfer = seq;
        }
        mock
    }

    /// Runs the mock over an in-memory pipe and returns a real client.
    ///
    /// This is async because it spawns the server task; call it from a Tokio
    /// test runtime.
    pub async fn connect(self) -> (SidecarClient, NotificationStream, MockHandle) {
        let (client_io, server_io) = tokio::io::duplex(256 * 1024);
        let (client_read, client_write) = tokio::io::split(client_io);
        let (server_read, server_write) = tokio::io::split(server_io);
        let (client, notifications) = SidecarClient::new(client_read, client_write);

        let (outbox, outbox_rx) = mpsc::unbounded_channel();
        let handle = MockHandle {
            state: Arc::clone(&self.state),
            outbox,
        };
        tokio::spawn(serve(server_read, server_write, self.state, outbox_rx));
        (client, notifications, handle)
    }
}

impl Default for Mock {
    fn default() -> Self {
        Self::new()
    }
}

impl MockHandle {
    /// Non-trashed child names of a folder, sorted.
    pub fn child_names(&self, parent_uid: &str) -> Vec<String> {
        let state = lock(&self.state);
        state
            .children_of(parent_uid)
            .into_iter()
            .map(|node| node.name.clone())
            .collect()
    }

    /// Finds a child uid by `(parent uid, name)`.
    pub fn find_uid(&self, parent_uid: &str, name: &str) -> Option<String> {
        let state = lock(&self.state);
        state
            .children_of(parent_uid)
            .into_iter()
            .find(|node| node.name == name)
            .map(|node| node.uid.clone())
    }

    /// Current remote content of a file.
    pub fn file_content(&self, uid: &str) -> Option<Vec<u8>> {
        let state = lock(&self.state);
        state.nodes.get(uid).map(|node| node.content.clone())
    }

    /// Current remote hex SHA-1 of a file.
    pub fn file_sha1(&self, uid: &str) -> Option<String> {
        let state = lock(&self.state);
        state.nodes.get(uid).and_then(|node| node.sha1.clone())
    }

    /// Names passed to `drive.upload`, in call order.
    pub fn uploaded_names(&self) -> Vec<String> {
        let state = lock(&self.state);
        state
            .calls
            .iter()
            .filter(|call| call.method == "upload")
            .flat_map(|call| call.args.clone())
            .collect()
    }

    /// Uids passed to `drive.trash`, in call order.
    pub fn trashed_uids(&self) -> Vec<String> {
        let state = lock(&self.state);
        state
            .calls
            .iter()
            .filter(|call| call.method == "trash")
            .flat_map(|call| call.args.clone())
            .collect()
    }

    /// `drive.events.start` call count.
    pub fn events_start_calls(&self) -> usize {
        lock(&self.state).events_start_calls
    }

    /// Injects a remote file and emits `node_created`.
    pub fn remote_create_file(&self, parent_uid: &str, name: &str, content: &[u8]) -> String {
        let uid = {
            let mut state = lock(&self.state);
            state.insert_file(
                Some(parent_uid.to_string()),
                name.to_string(),
                content.to_vec(),
            )
        };
        self.emit_node_event(&uid, EventKind::NodeCreated, Some(parent_uid), None);
        uid
    }

    /// Injects a remote folder and emits `node_created`.
    pub fn remote_create_folder(&self, parent_uid: &str, name: &str) -> String {
        let uid = {
            let mut state = lock(&self.state);
            state.insert_folder(Some(parent_uid.to_string()), name.to_string())
        };
        self.emit_node_event(&uid, EventKind::NodeCreated, Some(parent_uid), None);
        uid
    }

    /// Replaces remote content and emits `node_updated`.
    pub fn remote_update_file(&self, uid: &str, content: &[u8]) {
        {
            let mut state = lock(&self.state);
            if let Some(node) = state.nodes.get_mut(uid) {
                node.content = content.to_vec();
                node.size = Some(content.len() as i64);
                node.sha1 = Some(hex_sha1(content));
                node.trashed = false;
            }
        }
        self.emit_node_event(uid, EventKind::NodeUpdated, None, None);
    }

    /// Trashes a remote node and emits `node_updated` with `isTrashed`.
    pub fn remote_trash(&self, uid: &str) {
        {
            let mut state = lock(&self.state);
            if let Some(node) = state.nodes.get_mut(uid) {
                node.trashed = true;
            }
        }
        self.emit_node_event(uid, EventKind::NodeUpdated, None, Some(true));
    }

    /// Emits `node_deleted` and marks the node trashed.
    pub fn remote_delete(&self, uid: &str) {
        {
            let mut state = lock(&self.state);
            if let Some(node) = state.nodes.get_mut(uid) {
                node.trashed = true;
            }
        }
        self.emit_node_event(uid, EventKind::NodeDeleted, None, None);
    }

    /// Emits a raw event notification.
    pub fn emit_event(&self, event: &DriveEvent) {
        let line = json!({
            "jsonrpc": "2.0",
            "method": "drive.event",
            "params": event,
        })
        .to_string();
        let _ = self.outbox.send(line);
    }

    /// Rejects the next `count` `drive.getRoot` calls.
    pub fn fail_get_root(&self, count: usize) {
        lock(&self.state).get_root_failures = count;
    }

    /// Rejects the next `count` `drive.listChildren` calls.
    pub fn fail_list_children(&self, count: usize) {
        lock(&self.state).list_children_failures = count;
    }

    /// Simulates a sidecar outage: every request answers with connection-closed.
    pub fn set_offline(&self, offline: bool) {
        lock(&self.state).offline = offline;
    }

    /// Scripts revision-upload failures for `node_uid`.
    pub fn inject_upload_failures(
        &self,
        node_uid: &str,
        failures: impl IntoIterator<Item = (i64, String, bool, Option<f64>)>,
    ) {
        let mut state = lock(&self.state);
        let queue = state
            .upload_failures
            .entry(node_uid.to_string())
            .or_default();
        for (code, message, retryable, retry_after) in failures {
            queue.push_back(ScriptedFailure {
                code,
                message,
                retryable,
                retry_after,
            });
        }
    }

    /// Scripts download failures for `node_uid`.
    pub fn inject_download_failures(
        &self,
        node_uid: &str,
        failures: impl IntoIterator<Item = (i64, String, bool, Option<f64>)>,
    ) {
        let mut state = lock(&self.state);
        let queue = state
            .download_failures
            .entry(node_uid.to_string())
            .or_default();
        for (code, message, retryable, retry_after) in failures {
            queue.push_back(ScriptedFailure {
                code,
                message,
                retryable,
                retry_after,
            });
        }
    }

    fn emit_node_event(
        &self,
        uid: &str,
        kind: EventKind,
        parent_uid: Option<&str>,
        is_trashed: Option<bool>,
    ) {
        let line = {
            let mut state = lock(&self.state);
            let event_id = state.alloc_event();
            let mut params = json!({
                "scopeId": state.scope_id,
                "eventId": event_id,
                "type": kind,
                "nodeUid": uid,
            });
            if let Some(parent_uid) = parent_uid {
                params["parentNodeUid"] = Value::String(parent_uid.to_string());
            }
            if let Some(is_trashed) = is_trashed {
                params["isTrashed"] = Value::Bool(is_trashed);
            }
            json!({
                "jsonrpc": "2.0",
                "method": "drive.event",
                "params": params,
            })
            .to_string()
        };
        let _ = self.outbox.send(line);
    }
}

async fn serve<R, W>(
    read: R,
    mut write: W,
    state: Arc<Mutex<MockState>>,
    mut outbox: mpsc::UnboundedReceiver<String>,
) where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut reader = BufReader::new(read);
    let mut buffer = String::new();
    loop {
        tokio::select! {
            message = outbox.recv() => {
                if let Some(line) = message
                    && write_line(&mut write, &line).await.is_err()
                {
                    break;
                }
            }
            read = reader.read_line(&mut buffer) => {
                let read = match read {
                    Ok(read) => read,
                    Err(_) => break,
                };
                if read == 0 {
                    break;
                }
                let line = std::mem::take(&mut buffer);
                if line.trim().is_empty() {
                    continue;
                }
                for response in handle_line(&state, line.trim()) {
                    if write_line(&mut write, &response).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
    let _ = write.shutdown().await;
}

async fn write_line<W>(write: &mut W, line: &str) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    write.write_all(line.as_bytes()).await?;
    write.write_all(b"\n").await?;
    write.flush().await
}

#[derive(Deserialize)]
struct Request {
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

fn handle_line(state: &Arc<Mutex<MockState>>, line: &str) -> Vec<String> {
    let request: Request = match serde_json::from_str(line) {
        Ok(request) => request,
        Err(_) => return Vec::new(),
    };
    let id = match request.id {
        Some(id) => id,
        // Client notifications are not part of the protocol.
        None => return Vec::new(),
    };
    let params = request.params;
    let string = |key: &str| {
        params
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };

    let mut state = lock(state);
    if state.offline {
        return vec![error_result(
            &id,
            ERR_CODE_CONNECTION_CLOSED,
            "connection closed",
        )];
    }

    match request.method.as_str() {
        "auth.loginFork" => vec![
            notification(
                "auth.signInUrl",
                json!({
                    "url": "https://account.proton.me/desktop/login?mock=1",
                    "userCode": "MOCK-CODE",
                }),
            ),
            ok_result(&id, json!({ "email": "mock@proton.me" })),
        ],
        "auth.status" => vec![ok_result(
            &id,
            json!({ "loggedIn": true, "email": "mock@proton.me" }),
        )],
        "auth.logout" => vec![ok_result(&id, json!({}))],
        "drive.getRoot" => {
            if state.get_root_failures > 0 {
                state.get_root_failures -= 1;
                return vec![error_result(
                    &id,
                    ERR_CODE_INTERNAL,
                    "transport error: getRoot failed",
                )];
            }
            match state.nodes.get("root") {
                Some(root) => {
                    let node = state.to_node(root);
                    vec![ok_result(&id, json!(node))]
                }
                None => vec![error_result(&id, ERR_CODE_INTERNAL, "no root")],
            }
        }
        "drive.listChildren" => {
            if state.list_children_failures > 0 {
                state.list_children_failures -= 1;
                return vec![error_result(
                    &id,
                    ERR_CODE_INTERNAL,
                    "transport error: listChildren failed",
                )];
            }
            let parent_uid = string("parentUid");
            let nodes: Vec<Node> = state
                .children_of(&parent_uid)
                .into_iter()
                .map(|node| state.to_node(node))
                .collect();
            vec![ok_result(&id, json!({ "nodes": nodes }))]
        }
        "drive.getNode" => {
            let uid = string("uid");
            match state.nodes.get(&uid) {
                Some(node) if !node.trashed => {
                    let node = state.to_node(node);
                    vec![ok_result(&id, json!(node))]
                }
                _ => vec![error_result(&id, -32602, "no such node")],
            }
        }
        "drive.createFolder" => {
            let parent_uid = string("parentUid");
            let name = string("name");
            if state
                .children_of(&parent_uid)
                .iter()
                .any(|node| node.name == name)
            {
                return vec![error_result(&id, ERR_CODE_CONFLICT, "name already exists")];
            }
            let uid = state.insert_folder(Some(parent_uid), name);
            let node = state.to_node(state.nodes.get(&uid).unwrap());
            vec![ok_result(&id, json!(node))]
        }
        "drive.getAvailableName" => {
            let parent_uid = string("parentUid");
            let taken: Vec<String> = state
                .children_of(&parent_uid)
                .into_iter()
                .map(|node| node.name.clone())
                .collect();
            let name = available_name(&taken, &string("name"));
            vec![ok_result(&id, json!({ "name": name }))]
        }
        "drive.rename" => {
            let uid = string("nodeUid");
            let new_name = string("newName");
            state.calls.push(Call {
                method: "rename".to_string(),
                args: vec![uid.clone(), new_name.clone()],
            });
            let parent_uid = match state.nodes.get(&uid) {
                Some(node) if !node.trashed => node.parent_uid.clone(),
                _ => return vec![error_result(&id, -32602, "no such node")],
            };
            if let Some(parent_uid) = &parent_uid
                && state
                    .children_of(parent_uid)
                    .iter()
                    .any(|node| node.uid != uid && node.name == new_name)
            {
                return vec![error_result(&id, ERR_CODE_CONFLICT, "name already exists")];
            }
            if let Some(node) = state.nodes.get_mut(&uid) {
                node.name = new_name;
            }
            let node = state.to_node(state.nodes.get(&uid).unwrap());
            vec![ok_result(&id, json!({ "node": node }))]
        }
        "drive.move" => {
            let uid = string("nodeUid");
            let new_parent = string("newParentUid");
            state.calls.push(Call {
                method: "move".to_string(),
                args: vec![uid.clone(), new_parent.clone()],
            });
            let name = match state.nodes.get(&uid) {
                Some(node) if !node.trashed && state.nodes.contains_key(&new_parent) => {
                    node.name.clone()
                }
                _ => {
                    return vec![ok_result(
                        &id,
                        json!({ "results": [{ "uid": uid, "ok": false, "error": "no such node" }] }),
                    )];
                }
            };
            if state
                .children_of(&new_parent)
                .iter()
                .any(|node| node.uid != uid && node.name == name)
            {
                return vec![ok_result(
                    &id,
                    json!({ "results": [{ "uid": uid, "ok": false, "error": "name already exists" }] }),
                )];
            }
            if let Some(node) = state.nodes.get_mut(&uid) {
                node.parent_uid = Some(new_parent);
            }
            vec![ok_result(
                &id,
                json!({ "results": [{ "uid": uid, "ok": true }] }),
            )]
        }
        "drive.trash" | "drive.restore" => {
            let trashed = request.method == "drive.trash";
            let uids = string_list(&params, "uids");
            state.calls.push(Call {
                method: if trashed { "trash" } else { "restore" }.to_string(),
                args: uids.clone(),
            });
            let mut results = Vec::new();
            for uid in uids {
                match state.nodes.get_mut(&uid) {
                    Some(node) => {
                        node.trashed = trashed;
                        results.push(json!({ "uid": uid, "ok": true, "error": null }));
                    }
                    None => {
                        results.push(json!({ "uid": uid, "ok": false, "error": "no such node" }));
                    }
                }
            }
            vec![ok_result(&id, json!({ "results": results }))]
        }
        "drive.listTrashed" => {
            let nodes: Vec<Node> = state
                .nodes
                .values()
                .filter(|node| node.trashed)
                .map(|node| state.to_node(node))
                .collect();
            vec![ok_result(&id, json!({ "nodes": nodes }))]
        }
        "drive.upload" => handle_upload(&mut state, &id, &params),
        "drive.download" => handle_download(&mut state, &id, &params),
        "drive.events.start" => {
            state.events_start_calls += 1;
            let event_id = state.alloc_event();
            let scope_id = state.scope_id.clone();
            vec![
                ok_result(&id, json!({})),
                notification(
                    "drive.event",
                    json!({
                        "scopeId": scope_id,
                        "eventId": event_id,
                        "type": "fast_forward",
                    }),
                ),
            ]
        }
        "drive.events.stop" => vec![ok_result(&id, json!({}))],
        "transfer.pause" | "transfer.resume" | "transfer.cancel" => {
            state.calls.push(Call {
                method: request.method[9..].to_string(),
                args: vec![string("transferId")],
            });
            vec![ok_result(&id, json!({}))]
        }
        _ => vec![error_result(&id, -32601, "method not found")],
    }
}

fn handle_upload(state: &mut MockState, id: &Value, params: &Value) -> Vec<String> {
    let transfer_id = state.alloc_transfer();
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let path = params
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let node_uid = params
        .get("nodeUid")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let parent_uid = params
        .get("parentUid")
        .and_then(Value::as_str)
        .map(str::to_string);
    let mtime = params
        .get("mtime")
        .and_then(Value::as_i64)
        .unwrap_or(1_700_000_000);
    state.calls.push(Call {
        method: "upload".to_string(),
        args: vec![name.clone()],
    });

    if !node_uid.is_empty()
        && let Some(failure) = state
            .upload_failures
            .get_mut(&node_uid)
            .and_then(VecDeque::pop_front)
    {
        let mut notification_params = json!({
            "transferId": transfer_id,
            "code": failure.code,
            "message": failure.message,
            "retryable": failure.retryable,
        });
        if let Some(retry_after) = failure.retry_after {
            notification_params["retryAfter"] = json!(retry_after);
        }
        return vec![
            ok_result(id, json!({ "transferId": transfer_id })),
            notification("transfer.error", notification_params),
        ];
    }

    let content = match std::fs::read(&path) {
        Ok(content) => content,
        Err(error) => {
            // Model the real sidecar/SDK: an upload whose source vanished
            // (for example a rename that moved the backing file between the
            // request and the read) is a transfer failure, never an empty
            // upload. Retryable so the engine's queued rename/write delivers
            // the content at its new path.
            return vec![
                ok_result(id, json!({ "transferId": transfer_id })),
                notification(
                    "transfer.error",
                    json!({
                        "transferId": transfer_id,
                        "code": ERR_CODE_INTERNAL,
                        "message": format!("read upload source {path}: {error}"),
                        "retryable": true,
                    }),
                ),
            ];
        }
    };
    let size = content.len() as i64;
    let sha1 = hex_sha1(&content);
    let expected_sha1 = params.get("sha1").and_then(Value::as_str).unwrap_or("");
    // Honour expectedSha1 the way the production SDK does. Only full hex
    // digests are engine-sent; protocol-shape tests use short sentinels and
    // deliberately skip content verification.
    if is_sha1_hex(expected_sha1) && expected_sha1 != sha1 {
        return vec![
            ok_result(id, json!({ "transferId": transfer_id })),
            notification(
                "transfer.error",
                json!({
                    "transferId": transfer_id,
                    "code": crate::sidecar::ERR_CODE_INTEGRITY_ERROR,
                    "message": "upload source changed before transfer (sha1 mismatch)",
                    "retryable": true,
                }),
            ),
        ];
    }
    let uid = if !node_uid.is_empty() {
        if let Some(node) = state.nodes.get_mut(&node_uid) {
            node.size = Some(size);
            node.sha1 = Some(sha1);
            node.mtime = Some(mtime);
            node.content = content;
            node.trashed = false;
        }
        node_uid
    } else {
        state.insert_file(parent_uid, name, content)
    };
    vec![
        ok_result(id, json!({ "transferId": transfer_id })),
        notification(
            "transfer.done",
            json!({
                "transferId": transfer_id,
                "nodeUid": uid,
                "nodeRevisionUid": format!("{uid}-rev-1"),
            }),
        ),
    ]
}

fn handle_download(state: &mut MockState, id: &Value, params: &Value) -> Vec<String> {
    let transfer_id = state.alloc_transfer();
    let node_uid = params
        .get("nodeUid")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let path = params
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    state.calls.push(Call {
        method: "download".to_string(),
        args: vec![node_uid.clone()],
    });

    if let Some(failure) = state
        .download_failures
        .get_mut(&node_uid)
        .and_then(VecDeque::pop_front)
    {
        let mut notification_params = json!({
            "transferId": transfer_id,
            "code": failure.code,
            "message": failure.message,
            "retryable": failure.retryable,
        });
        if let Some(retry_after) = failure.retry_after {
            notification_params["retryAfter"] = json!(retry_after);
        }
        return vec![
            ok_result(id, json!({ "transferId": transfer_id })),
            notification("transfer.error", notification_params),
        ];
    }

    let content = state
        .nodes
        .get(&node_uid)
        .map(|node| node.content.clone())
        .unwrap_or_default();
    if std::fs::write(&path, content).is_err() {
        return vec![
            ok_result(id, json!({ "transferId": transfer_id })),
            notification(
                "transfer.error",
                json!({
                    "transferId": transfer_id,
                    "code": ERR_CODE_INTERNAL,
                    "message": "download write failed",
                    "retryable": false,
                }),
            ),
        ];
    }
    vec![
        ok_result(id, json!({ "transferId": transfer_id })),
        notification("transfer.done", json!({ "transferId": transfer_id })),
    ]
}

fn string_list(params: &Value, key: &str) -> Vec<String> {
    params
        .get(key)
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn ok_result(id: &Value, result: Value) -> String {
    json!({ "jsonrpc": "2.0", "id": id, "result": result }).to_string()
}

fn error_result(id: &Value, code: i64, message: &str) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message },
    })
    .to_string()
}

fn notification(method: &str, params: Value) -> String {
    json!({ "jsonrpc": "2.0", "method": method, "params": params }).to_string()
}

fn hex_sha1(content: &[u8]) -> String {
    let digest = Sha1::digest(content);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Reports whether `value` is a full lowercase hex SHA-1 (engine-sent).
fn is_sha1_hex(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn available_name(taken: &[String], wanted: &str) -> String {
    if !taken.iter().any(|name| name == wanted) {
        return wanted.to_string();
    }
    let (stem, extension) = match wanted.rfind('.') {
        Some(index) if index > 0 => (&wanted[..index], &wanted[index..]),
        _ => (wanted, ""),
    };
    for index in 1..1000 {
        let candidate = format!("{stem} ({index}){extension}");
        if !taken.iter().any(|name| name == &candidate) {
            return candidate;
        }
    }
    format!("{stem} (x){extension}")
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn available_name_matches_go() {
        assert_eq!(available_name(&[], "a.txt"), "a.txt");
        assert_eq!(available_name(&["a.txt".to_string()], "a.txt"), "a (1).txt");
        assert_eq!(
            available_name(&["report.pdf".to_string()], "report.pdf"),
            "report (1).pdf"
        );
        assert_eq!(
            available_name(&["Makefile".to_string()], "Makefile"),
            "Makefile (1)"
        );
    }
}
