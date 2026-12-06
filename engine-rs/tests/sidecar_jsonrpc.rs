//! Sidecar transport contract: correlation, out-of-order responses,
//! notifications, EOF, cancellation, and deadlines.
//!
//! The sidecar module is included by path because `pds-engine` is a binary
//! crate (no library target); this keeps the tests focused on the transport
//! without linking the not-yet-implemented engine modules.

#[allow(dead_code)]
#[path = "../src/sidecar/mod.rs"]
mod sidecar;

use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, ReadHalf, WriteHalf};

use sidecar::{Cancellation, JsonRpcClient, Notification, NotificationStream};

type DuplexHalf = (ReadHalf<DuplexStream>, WriteHalf<DuplexStream>);

fn split_duplex() -> (DuplexHalf, DuplexHalf) {
    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
    (tokio::io::split(client_io), tokio::io::split(server_io))
}

fn client(
    read: ReadHalf<DuplexStream>,
    write: WriteHalf<DuplexStream>,
) -> (JsonRpcClient, NotificationStream) {
    JsonRpcClient::new(read, write)
}

async fn read_request(reader: &mut BufReader<ReadHalf<DuplexStream>>) -> (u64, String) {
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    let value: Value = serde_json::from_str(line.trim()).unwrap();
    (
        value["id"].as_u64().unwrap(),
        value["method"].as_str().unwrap().to_string(),
    )
}

async fn write_message(writer: &mut WriteHalf<DuplexStream>, value: Value) {
    writer
        .write_all(format!("{value}\n").as_bytes())
        .await
        .unwrap();
    writer.flush().await.unwrap();
}

#[tokio::test]
async fn concurrent_calls_are_correlated_by_id() {
    let ((client_read, client_write), (server_read, mut server_write)) = split_duplex();
    let (rpc, _notifications) = client(client_read, client_write);

    let server = tokio::spawn(async move {
        let mut reader = BufReader::new(server_read);
        let (first_id, first_method) = read_request(&mut reader).await;
        let (second_id, second_method) = read_request(&mut reader).await;
        write_message(
            &mut server_write,
            json!({ "jsonrpc": "2.0", "id": first_id, "result": { "echo": first_method } }),
        )
        .await;
        write_message(
            &mut server_write,
            json!({ "jsonrpc": "2.0", "id": second_id, "result": { "echo": second_method } }),
        )
        .await;
    });

    let (first, second) = tokio::join!(rpc.call("first", json!({})), rpc.call("second", json!({})));
    assert_eq!(first.unwrap()["echo"], "first");
    assert_eq!(second.unwrap()["echo"], "second");
    server.await.unwrap();
    rpc.close().await;
}

#[tokio::test]
async fn out_of_order_responses_are_correlated() {
    let ((client_read, client_write), (server_read, mut server_write)) = split_duplex();
    let (rpc, _notifications) = client(client_read, client_write);

    let server = tokio::spawn(async move {
        let mut reader = BufReader::new(server_read);
        let first = read_request(&mut reader).await;
        let second = read_request(&mut reader).await;
        // Answer in reverse arrival order.
        for (id, method) in [second, first] {
            write_message(
                &mut server_write,
                json!({ "jsonrpc": "2.0", "id": id, "result": { "echo": method } }),
            )
            .await;
        }
    });

    let (first, second) = tokio::join!(rpc.call("first", json!({})), rpc.call("second", json!({})));
    assert_eq!(first.unwrap()["echo"], "first");
    assert_eq!(second.unwrap()["echo"], "second");
    server.await.unwrap();
    rpc.close().await;
}

#[tokio::test]
async fn notifications_are_delivered_and_typed() {
    let ((client_read, client_write), (server_read, mut server_write)) = split_duplex();
    let (rpc, mut notifications) = client(client_read, client_write);

    let server = tokio::spawn(async move {
        let mut reader = BufReader::new(server_read);
        let (id, _) = read_request(&mut reader).await;
        write_message(
            &mut server_write,
            json!({
                "jsonrpc": "2.0",
                "method": "transfer.progress",
                "params": { "transferId": "t1", "bytes": 2, "total": 4 }
            }),
        )
        .await;
        write_message(
            &mut server_write,
            json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
        )
        .await;
    });

    rpc.call("drive.upload", json!({})).await.unwrap();
    let notification = notifications.recv().await.unwrap();
    assert_eq!(
        notification,
        Notification::TransferProgress {
            transfer_id: "t1".into(),
            bytes: 2,
            total: 4
        }
    );
    server.await.unwrap();
    rpc.close().await;
}

#[tokio::test]
async fn stream_eof_fails_pending_calls_and_closes_notifications() {
    let ((client_read, client_write), (server_read, mut server_write)) = split_duplex();
    let (rpc, mut notifications) = client(client_read, client_write);

    let server = tokio::spawn(async move {
        let mut reader = BufReader::new(server_read);
        let _ = read_request(&mut reader).await;
        // Sidecar crashed before answering.
        server_write.shutdown().await.unwrap();
    });

    let error = rpc
        .call("drive.getRoot", json!({}))
        .await
        .expect_err("call must fail on EOF");
    assert!(error.is_connection_lost(), "unexpected error: {error:?}");
    server.await.unwrap();
    assert!(
        notifications.recv().await.is_none(),
        "notification stream must close at EOF"
    );

    // A call issued after the drain must fail fast, not hang.
    let late = rpc
        .call_timeout("drive.getRoot", json!({}), Duration::from_secs(1))
        .await
        .expect_err("post-EOF call must fail");
    assert!(late.is_connection_lost());
}

#[tokio::test]
async fn close_fails_pending_calls() {
    let ((client_read, client_write), (server_read, mut server_write)) = split_duplex();
    let (rpc, mut notifications) = client(client_read, client_write);

    let request_seen = tokio::sync::oneshot::channel();
    let (seen_tx, seen_rx) = (request_seen.0, request_seen.1);
    let server = tokio::spawn(async move {
        let mut reader = BufReader::new(server_read);
        let _ = read_request(&mut reader).await;
        let _ = seen_tx.send(());
        // Keep the pipe open, but never answer.
        tokio::time::sleep(Duration::from_secs(30)).await;
        let _ = server_write.shutdown().await;
    });

    let rpc = std::sync::Arc::new(rpc);
    let caller = {
        let rpc = std::sync::Arc::clone(&rpc);
        tokio::spawn(async move { rpc.call("drive.getRoot", json!({})).await })
    };
    seen_rx.await.unwrap();
    rpc.close().await;
    let error = caller.await.unwrap().expect_err("close must fail pending");
    assert!(error.is_connection_lost(), "unexpected error: {error:?}");
    assert!(notifications.recv().await.is_none());
    server.abort();
}

#[tokio::test]
async fn cancellation_forgets_the_correlation_id() {
    let ((client_read, client_write), (server_read, mut server_write)) = split_duplex();
    let (rpc, _notifications) = client(client_read, client_write);

    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut reader = BufReader::new(server_read);
        let (id, _) = read_request(&mut reader).await;
        let _ = seen_tx.send(());
        // Wait for the client to forget, then send a late response for the
        // cancelled id followed by a normal response for the next request.
        let (next_id, _) = read_request(&mut reader).await;
        write_message(
            &mut server_write,
            json!({ "jsonrpc": "2.0", "id": id, "result": { "late": true } }),
        )
        .await;
        write_message(
            &mut server_write,
            json!({ "jsonrpc": "2.0", "id": next_id, "result": { "ok": true } }),
        )
        .await;
    });

    let cancellation = Cancellation::new();
    let cancel = cancellation.clone();
    let caller = tokio::spawn({
        let rpc = std::sync::Arc::new(rpc);
        let rpc = std::sync::Arc::clone(&rpc);
        async move {
            let result = rpc
                .call_cancellable("auth.loginFork", json!({}), &cancel)
                .await;
            (rpc, result)
        }
    });

    seen_rx.await.unwrap();
    cancellation.cancel();
    let (rpc, result) = caller.await.unwrap();
    assert_eq!(result, Err(sidecar::Error::Cancelled));
    assert_eq!(rpc.pending_count(), 0, "cancelled call must be forgotten");

    // The late response for the cancelled id is ignored; the next call still
    // gets its own result.
    let next = rpc.call("drive.getRoot", json!({})).await.unwrap();
    assert_eq!(next["ok"], true);
    server.await.unwrap();
}

#[tokio::test]
async fn deadline_forgets_the_correlation_id() {
    let ((client_read, client_write), (server_read, _server_write)) = split_duplex();
    let (rpc, _notifications) = client(client_read, client_write);

    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut reader = BufReader::new(server_read);
        let _ = read_request(&mut reader).await;
        let _ = seen_tx.send(());
        tokio::time::sleep(Duration::from_secs(30)).await;
    });

    let caller = tokio::spawn({
        let rpc = std::sync::Arc::new(rpc);
        async move {
            rpc.call_timeout("auth.loginFork", json!({}), Duration::from_millis(50))
                .await
        }
    });
    seen_rx.await.unwrap();
    assert_eq!(caller.await.unwrap(), Err(sidecar::Error::TimedOut));
    server.abort();
}

#[tokio::test]
async fn slow_consumer_does_not_lose_notifications() {
    // Small transport buffer + a notification channel behind the producer
    // forces the read loop to block on `send` until the consumer drains.
    let (client_io, server_io) = tokio::io::duplex(128);
    let (client_read, client_write) = tokio::io::split(client_io);
    let (server_read, mut server_write) = tokio::io::split(server_io);
    let (rpc, mut notifications) = JsonRpcClient::with_capacity(client_read, client_write, 2);

    let consumer = tokio::spawn(async move {
        let mut bytes = Vec::new();
        for _ in 0..5 {
            match notifications.recv().await {
                Some(Notification::TransferProgress { bytes: value, .. }) => bytes.push(value),
                other => panic!("unexpected notification: {other:?}"),
            }
        }
        bytes
    });

    let server = tokio::spawn(async move {
        let mut reader = BufReader::new(server_read);
        let (id, _) = read_request(&mut reader).await;
        for value in 0..5 {
            write_message(
                &mut server_write,
                json!({
                    "jsonrpc": "2.0",
                    "method": "transfer.progress",
                    "params": { "transferId": "t1", "bytes": value, "total": 5 }
                }),
            )
            .await;
        }
        write_message(
            &mut server_write,
            json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
        )
        .await;
    });

    rpc.call("drive.upload", json!({})).await.unwrap();
    assert_eq!(consumer.await.unwrap(), vec![0, 1, 2, 3, 4]);
    server.await.unwrap();
    rpc.close().await;
}

#[tokio::test]
async fn protocol_errors_map_code_and_retry_hint() {
    let ((client_read, client_write), (server_read, mut server_write)) = split_duplex();
    let (rpc, _notifications) = client(client_read, client_write);

    let server = tokio::spawn(async move {
        let mut reader = BufReader::new(server_read);
        let (id, _) = read_request(&mut reader).await;
        write_message(
            &mut server_write,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {
                    "code": 1003,
                    "message": "rate limited",
                    "data": { "retryAfter": 1.5 }
                }
            }),
        )
        .await;
    });

    let error = rpc
        .call("drive.upload", json!({}))
        .await
        .expect_err("expected rpc error");
    assert_eq!(error.code(), Some(sidecar::ERR_CODE_RATE_LIMITED));
    assert_eq!(error.retry_after(), Some(Duration::from_millis(1500)));
    server.await.unwrap();
    rpc.close().await;
}
