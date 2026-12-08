//! Real Unix-socket tests for the control boundary.
//!
//! These intentionally exercise the same exchanges the native adapter and NSH
//! shell perform: connect, `Hello`, command forwarding, broadcast sequencing,
//! late-failure replay, slow-client gaps, large lines, and clean shutdown.

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use serde_json::Value;
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream, unix::OwnedReadHalf},
    sync::mpsc,
    task::JoinHandle,
    time::timeout,
};

use super::{ControlConfig, ControlError, ControlHandle, ControlServer, EngineCommand};
use crate::wire::{ErroredItem, LegacyUpdate, Update};

struct Harness {
    _dir: TempDir,
    path: PathBuf,
    handle: ControlHandle,
    commands: mpsc::Receiver<EngineCommand>,
    task: JoinHandle<Result<(), ControlError>>,
}

impl Harness {
    async fn start() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("engine.sock");
        Self::start_with(dir, ControlConfig::new(&path)).await
    }

    async fn start_with(dir: TempDir, config: ControlConfig) -> Self {
        let path = config.socket_path.clone();
        let server = ControlServer::bind(config)
            .await
            .expect("bind control socket");
        assert!(path.exists(), "bind must create the socket before serve");
        let handle = server.handle();
        let (commands_tx, commands) = mpsc::channel(64);
        let task = tokio::spawn(server.serve(commands_tx));
        Self {
            _dir: dir,
            path,
            handle,
            commands,
            task,
        }
    }

    async fn stop(self) {
        self.handle.shutdown();
        let joined = timeout(Duration::from_secs(3), self.task)
            .await
            .expect("serve exits after shutdown")
            .expect("serve task joins");
        joined.expect("serve succeeds");
        assert!(
            !self.path.exists(),
            "socket file must be removed on shutdown"
        );
    }
}

type Client = (tokio::net::unix::OwnedWriteHalf, BufReader<OwnedReadHalf>);

async fn connect(path: &Path) -> Client {
    let stream = UnixStream::connect(path)
        .await
        .expect("connect control socket");
    let (read_half, write_half) = stream.into_split();
    (write_half, BufReader::new(read_half))
}

async fn send(writer: &mut tokio::net::unix::OwnedWriteHalf, line: &str) {
    writer.write_all(line.as_bytes()).await.expect("write line");
    writer.write_all(b"\n").await.expect("write newline");
}

async fn read_value(reader: &mut BufReader<OwnedReadHalf>) -> Value {
    let mut buffer = Vec::new();
    let read = timeout(
        Duration::from_secs(2),
        reader.read_until(b'\n', &mut buffer),
    )
    .await
    .expect("line within timeout")
    .expect("read line");
    assert!(read > 0, "unexpected EOF");
    serde_json::from_slice(&buffer).expect("update line is JSON")
}

async fn try_read_value(reader: &mut BufReader<OwnedReadHalf>, wait: Duration) -> Option<Value> {
    let mut buffer = Vec::new();
    match timeout(wait, reader.read_until(b'\n', &mut buffer)).await {
        Ok(Ok(read)) if read > 0 => Some(serde_json::from_slice(&buffer).expect("JSON line")),
        _ => None,
    }
}

fn update_name(value: &Value) -> &str {
    value["update"].as_str().expect("update name")
}

fn sequence(value: &Value) -> u64 {
    value["seq"]
        .as_str()
        .expect("decimal string seq")
        .parse()
        .expect("seq is a u64")
}

fn instance(value: &Value) -> &str {
    value["instance"].as_str().expect("instance")
}

async fn next_command(commands: &mut mpsc::Receiver<EngineCommand>) -> EngineCommand {
    timeout(Duration::from_secs(2), commands.recv())
        .await
        .expect("command within timeout")
        .expect("command channel open")
}

#[tokio::test]
async fn hello_returns_initial_snapshot_and_sequence_advances_on_broadcast() {
    let harness = Harness::start().await;
    let (mut writer, mut reader) = connect(&harness.path).await;

    send(&mut writer, r#"{"cmd":"Hello","protocol":1}"#).await;
    let initial = read_value(&mut reader).await;
    assert_eq!(update_name(&initial), "Snapshot");
    assert_eq!(initial["protocol"], 1);
    assert_eq!(sequence(&initial), 0);
    assert_eq!(initial["phase"], "starting");
    assert!(initial.get("status").is_none());
    let engine_instance = instance(&initial).to_owned();

    let stamped = harness
        .handle
        .broadcast(Update::legacy(LegacyUpdate::auth_ok("a@b.c")));
    assert_eq!(stamped.seq(), Some("1"));
    let auth = read_value(&mut reader).await;
    assert_eq!(update_name(&auth), "AuthOk");
    assert_eq!(sequence(&auth), 1);
    assert_eq!(instance(&auth), engine_instance);
    assert_eq!(auth["email"], "a@b.c");

    send(&mut writer, r#"{"cmd":"Hello","protocol":1}"#).await;
    let snapshot = read_value(&mut reader).await;
    assert_eq!(update_name(&snapshot), "Snapshot");
    assert_eq!(sequence(&snapshot), 1, "Hello must not advance seq");
    assert_eq!(snapshot["auth"]["state"], "signed_in");
    assert_eq!(snapshot["auth"]["email"], "a@b.c");
    assert_eq!(instance(&snapshot), engine_instance);
    assert_eq!(harness.handle.seq(), 1);

    harness.stop().await;
}

#[tokio::test]
async fn hello_is_per_client_and_broadcasts_share_one_sequence() {
    let harness = Harness::start().await;
    let (mut writer_a, mut reader_a) = connect(&harness.path).await;
    let (mut writer_b, mut reader_b) = connect(&harness.path).await;

    send(&mut writer_a, r#"{"cmd":"Hello","protocol":1}"#).await;
    send(&mut writer_b, r#"{"cmd":"Hello","protocol":1}"#).await;
    let snapshot_a = read_value(&mut reader_a).await;
    let snapshot_b = read_value(&mut reader_b).await;
    assert_eq!(update_name(&snapshot_a), "Snapshot");
    assert_eq!(update_name(&snapshot_b), "Snapshot");
    assert_eq!(sequence(&snapshot_a), sequence(&snapshot_b));
    assert_eq!(instance(&snapshot_a), instance(&snapshot_b));

    // A second Hello is only answered to the requesting client.
    send(&mut writer_a, r#"{"cmd":"Hello","protocol":1}"#).await;
    let _second = read_value(&mut reader_a).await;
    assert!(
        try_read_value(&mut reader_b, Duration::from_millis(100))
            .await
            .is_none(),
        "Hello response leaked to another client"
    );

    harness
        .handle
        .broadcast(Update::legacy(LegacyUpdate::auth_required()));
    let update_a = read_value(&mut reader_a).await;
    let update_b = read_value(&mut reader_b).await;
    assert_eq!(update_name(&update_a), "AuthRequired");
    assert_eq!(update_name(&update_b), "AuthRequired");
    assert_eq!(sequence(&update_a), 1);
    assert_eq!(sequence(&update_b), 1);
    assert_eq!(instance(&update_a), instance(&update_b));

    harness.stop().await;
}

#[tokio::test]
async fn late_client_receives_last_failure_then_a_folded_snapshot() {
    let harness = Harness::start().await;
    harness
        .handle
        .broadcast(Update::legacy(LegacyUpdate::failed("stale mount")));

    let (mut writer, mut reader) = connect(&harness.path).await;
    let replay = read_value(&mut reader).await;
    assert_eq!(update_name(&replay), "Failed");
    assert_eq!(replay["error"], "stale mount");
    assert_eq!(sequence(&replay), 1);

    send(&mut writer, r#"{"cmd":"Hello","protocol":1}"#).await;
    let snapshot = read_value(&mut reader).await;
    assert_eq!(update_name(&snapshot), "Snapshot");
    assert_eq!(sequence(&snapshot), 1);
    assert_eq!(snapshot["phase"], "failed");
    assert_eq!(snapshot["lifecycle"]["fatal"], "stale mount");

    // EngineStarted clears the replay while preserving no stale fatal.
    harness
        .handle
        .broadcast(Update::legacy(LegacyUpdate::engine_started()));
    let started = read_value(&mut reader).await;
    assert_eq!(update_name(&started), "EngineStarted");
    let (mut writer2, mut reader2) = connect(&harness.path).await;
    send(&mut writer2, r#"{"cmd":"Hello","protocol":1}"#).await;
    let snapshot = read_value(&mut reader2).await;
    assert_eq!(sequence(&snapshot), 2);
    assert_eq!(snapshot["phase"], "running");
    assert!(snapshot["lifecycle"]["fatal"].is_null());
    assert_eq!(snapshot["lifecycle"]["engine_started"], true);

    harness.stop().await;
}

#[tokio::test]
async fn commands_forward_in_order_including_indexed_spellings() {
    let mut harness = Harness::start().await;
    let (mut writer, mut reader) = connect(&harness.path).await;

    for (line, want) in [
        (r#"{"cmd":"StartLogin"}"#, EngineCommand::StartLogin),
        (r#"{"cmd":"Pause"}"#, EngineCommand::Pause),
        (r#"{"cmd":"Resume"}"#, EngineCommand::Resume),
        (r#"{"cmd":"SignOut"}"#, EngineCommand::SignOut),
        (
            r#"{"cmd":"SetMode","mode":"mirror"}"#,
            EngineCommand::SetMode(crate::wire::SyncMode::Mirror),
        ),
        (
            r#"{"cmd":"SetMode","0":"placeholders"}"#,
            EngineCommand::SetMode(crate::wire::SyncMode::Placeholders),
        ),
        (
            r#"{"cmd":"SetCacheCap","cap":10}"#,
            EngineCommand::SetCacheCap(Some(10)),
        ),
        (
            r#"{"cmd":"SetCacheCap","0":20}"#,
            EngineCommand::SetCacheCap(Some(20)),
        ),
        (
            r#"{"cap":null,"cmd":"SetCacheCap"}"#,
            EngineCommand::SetCacheCap(None),
        ),
        (
            r#"{"cmd":"RetryUpload","path":"Docs/report.txt"}"#,
            EngineCommand::RetryUpload("Docs/report.txt".to_owned()),
        ),
        (
            r#"{"cmd":"DeleteLocal","0":"Docs/report.txt"}"#,
            EngineCommand::DeleteLocal("Docs/report.txt".to_owned()),
        ),
    ] {
        send(&mut writer, line).await;
        assert_eq!(next_command(&mut harness.commands).await, want, "{line}");
    }

    // Invalid modes and unknown commands are ignored rather than forwarded.
    send(&mut writer, r#"{"cmd":"SetMode","mode":"bogus"}"#).await;
    send(&mut writer, r#"{"cmd":"NotACommand"}"#).await;
    send(&mut writer, r#"{"cmd":"Pause"}"#).await;
    assert_eq!(
        next_command(&mut harness.commands).await,
        EngineCommand::Pause
    );

    send(&mut writer, r#"{"cmd":"Shutdown"}"#).await;
    assert_eq!(
        next_command(&mut harness.commands).await,
        EngineCommand::Shutdown
    );

    // A Shutdown-commanding client must still receive the final Exited line.
    harness
        .handle
        .broadcast(Update::legacy(LegacyUpdate::exited("shutdown")));
    let exited = read_value(&mut reader).await;
    assert_eq!(update_name(&exited), "Exited");
    assert_eq!(exited["reason"], "shutdown");

    harness.stop().await;
}

#[tokio::test]
async fn large_inbox_snapshot_and_large_command_line_are_supported() {
    let mut harness = Harness::start().await;
    let (mut writer, mut reader) = connect(&harness.path).await;
    send(&mut writer, r#"{"cmd":"Hello","protocol":1}"#).await;
    let _initial = read_value(&mut reader).await;

    let errored = (0..crate::wire::MAX_INBOX_ITEMS)
        .map(|index| {
            ErroredItem::new(
                format!("large/{}", "p".repeat(12)),
                format!("{index}-{}", "x".repeat(96)),
            )
        })
        .collect();
    harness
        .handle
        .broadcast(Update::legacy(LegacyUpdate::inbox(Vec::new(), errored)));

    let mut buffer = Vec::new();
    let read = timeout(
        Duration::from_secs(2),
        reader.read_until(b'\n', &mut buffer),
    )
    .await
    .expect("large update within timeout")
    .expect("read large update");
    assert!(read > 64 * 1024, "update line must exceed 64 KiB");
    let update: Value = serde_json::from_slice(&buffer).expect("large JSON");
    assert_eq!(update_name(&update), "Inbox");
    assert_eq!(
        update["errored"].as_array().expect("errored").len(),
        crate::wire::MAX_INBOX_ITEMS
    );

    // A command line above the old 64 KiB scanner ceiling must still decode.
    let padding = "z".repeat(200 * 1024);
    send(
        &mut writer,
        &format!(r#"{{"cmd":"Pause","padding":"{padding}"}}"#),
    )
    .await;
    assert_eq!(
        next_command(&mut harness.commands).await,
        EngineCommand::Pause
    );

    // The folded Snapshot is large too and must be framed as one line.
    send(&mut writer, r#"{"cmd":"Hello","protocol":1}"#).await;
    let mut snapshot_buffer = Vec::new();
    let read = timeout(
        Duration::from_secs(2),
        reader.read_until(b'\n', &mut snapshot_buffer),
    )
    .await
    .expect("large snapshot within timeout")
    .expect("read large snapshot");
    assert!(read > 64 * 1024, "Snapshot line must exceed 64 KiB");
    let snapshot: Value = serde_json::from_slice(&snapshot_buffer).expect("large snapshot JSON");
    assert_eq!(update_name(&snapshot), "Snapshot");
    assert_eq!(
        snapshot["inbox"]["errored"]
            .as_array()
            .expect("errored")
            .len(),
        crate::wire::MAX_INBOX_ITEMS
    );

    harness.stop().await;
}

#[tokio::test]
async fn oversized_command_line_is_discarded_and_connection_continues() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("engine.sock");
    let config = ControlConfig::new(&path).with_max_command_line(128);
    let mut harness = Harness::start_with(dir, config).await;
    let (mut writer, _reader) = connect(&harness.path).await;

    send(
        &mut writer,
        &format!(r#"{{"cmd":"Pause","pad":"{}"}}"#, "x".repeat(1024)),
    )
    .await;
    send(&mut writer, r#"{"cmd":"Pause"}"#).await;
    assert_eq!(
        next_command(&mut harness.commands).await,
        EngineCommand::Pause,
        "oversized line must be skipped, not merged into the next command"
    );

    harness.stop().await;
}

#[tokio::test]
async fn slow_client_queue_is_bounded_and_leaves_a_sequence_gap() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("engine.sock");
    let config = ControlConfig::new(&path).with_client_queue_capacity(1);
    let harness = Harness::start_with(dir, config).await;
    let (mut writer, mut reader) = connect(&harness.path).await;
    send(&mut writer, r#"{"cmd":"Hello","protocol":1}"#).await;
    let initial = read_value(&mut reader).await;
    assert_eq!(sequence(&initial), 0);

    // Do not read while these are broadcast. Large lines fill the kernel buffer
    // quickly, so the single queue slot overflows and later updates are dropped.
    let payload = "q".repeat(2 * 1024 * 1024);
    for _ in 0..12 {
        harness.handle.broadcast(Update::legacy(LegacyUpdate::inbox(
            vec![payload.clone()],
            Vec::new(),
        )));
    }

    let mut seen = Vec::new();
    while let Some(line) = try_read_value(&mut reader, Duration::from_millis(300)).await {
        assert_eq!(update_name(&line), "Inbox");
        seen.push(sequence(&line));
    }
    assert!(
        !seen.is_empty(),
        "the writer should deliver at least one update"
    );

    harness
        .handle
        .broadcast(Update::legacy(LegacyUpdate::status(
            crate::wire::LegacyStatus {
                state: "running".to_owned(),
                mode: crate::wire::MODE_MIRROR.to_owned(),
                ..crate::wire::LegacyStatus::default()
            },
        )));
    let last = read_value(&mut reader).await;
    assert_eq!(update_name(&last), "Status");
    let last_seq = sequence(&last);
    assert_eq!(last_seq, 13);

    let has_gap = seen.windows(2).any(|pair| pair[1] > pair[0] + 1)
        || seen.last().is_some_and(|value| last_seq > value + 1);
    assert!(
        has_gap,
        "expected a detectable sequence gap, saw {seen:?} then {last_seq}"
    );

    harness.stop().await;
}

#[tokio::test]
async fn shutdown_removes_socket_and_closes_clients() {
    let harness = Harness::start().await;
    let (mut writer, mut reader) = connect(&harness.path).await;
    send(&mut writer, r#"{"cmd":"Hello","protocol":1}"#).await;
    let _snapshot = read_value(&mut reader).await;

    let path = harness.path.clone();
    let handle = harness.handle.clone();
    handle.shutdown();
    assert!(handle.is_shutdown());

    let joined = timeout(Duration::from_secs(3), harness.task)
        .await
        .expect("serve exits")
        .expect("serve task joins");
    joined.expect("serve succeeds");
    assert!(!path.exists(), "socket must be removed");
    assert_eq!(handle.client_count(), 0);

    let mut buffer = Vec::new();
    let closed = timeout(
        Duration::from_secs(2),
        reader.read_until(b'\n', &mut buffer),
    )
    .await;
    assert!(
        matches!(closed, Ok(Ok(0)) | Ok(Err(_)) | Err(_)),
        "client should be closed during shutdown"
    );
}

#[tokio::test]
async fn live_socket_is_never_unlinked_but_stale_files_are_replaced() {
    let harness = Harness::start().await;
    let path = harness.path.clone();
    let error = match ControlServer::bind(ControlConfig::new(&path)).await {
        Ok(server) => {
            server.handle().shutdown();
            panic!("second bind must fail");
        }
        Err(error) => error,
    };
    assert!(
        matches!(error, ControlError::AlreadyRunning(ref existing) if existing == &path),
        "got {error:?}"
    );
    assert!(path.exists(), "live socket must not be unlinked");
    harness.stop().await;

    // A stale bound socket (listener dropped without unlinking) is removable.
    let dir = tempfile::tempdir().expect("tempdir");
    let stale_socket = dir.path().join("stale.sock");
    let listener = UnixListener::bind(&stale_socket).expect("bind stale socket");
    drop(listener);
    assert!(stale_socket.exists());
    let server = ControlServer::bind(ControlConfig::new(&stale_socket))
        .await
        .expect("stale socket is replaced");
    server.handle().shutdown();
    let (tx, _rx) = mpsc::channel(1);
    timeout(Duration::from_secs(3), server.serve(tx))
        .await
        .expect("serve exits")
        .expect("serve");
    assert!(!stale_socket.exists());

    // A non-socket file at the path is stale by definition.
    let regular = dir.path().join("regular.sock");
    std::fs::write(&regular, b"not a socket").expect("write stale file");
    let server = ControlServer::bind(ControlConfig::new(&regular))
        .await
        .expect("regular file is replaced");
    server.handle().shutdown();
    let (tx, _rx) = mpsc::channel(1);
    timeout(Duration::from_secs(3), server.serve(tx))
        .await
        .expect("serve exits")
        .expect("serve");
    assert!(!regular.exists());
}
