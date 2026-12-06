//! In-process mock sidecar: default tree, typed calls, transfer notifications,
//! event injection, and scripted failures over the production transport.

#[allow(dead_code)]
#[path = "../src/sidecar/mod.rs"]
mod sidecar;

use std::time::Duration;

use sidecar::mock::Mock;
use sidecar::{ERR_CODE_CONFLICT, EventKind, Notification, UploadParams};

#[tokio::test]
async fn default_tree_and_typed_calls() {
    let (client, _notifications, handle) = Mock::new().connect().await;

    let status = client.auth_status().await.unwrap();
    assert!(status.logged_in);
    assert_eq!(status.email.as_deref(), Some("mock@proton.me"));

    let root = client.get_root().await.unwrap();
    assert_eq!(root.uid, "root");
    assert!(root.is_folder());

    let children = client.list_children("root").await.unwrap();
    let names: Vec<&str> = children.iter().map(|node| node.name.as_str()).collect();
    assert_eq!(names, vec!["Documents", "hello.txt"]);

    let hello = client.get_node("node-hello").await.unwrap();
    assert!(hello.is_file());
    assert_eq!(handle.file_content("node-hello").unwrap(), b"hello drive");

    let error = client.create_folder("root", "Documents").await.unwrap_err();
    assert_eq!(error.code(), Some(ERR_CODE_CONFLICT));

    // Available-name keep-both naming.
    let available = client
        .get_available_name("root", "hello.txt")
        .await
        .unwrap();
    assert_eq!(available, "hello (1).txt");

    client.close().await;
}

#[tokio::test]
async fn upload_and_download_emit_transfer_notifications() {
    let (client, mut notifications, handle) = Mock::new().connect().await;
    let temp = tempfile::tempdir().unwrap();
    let upload_path = temp.path().join("up.txt");
    std::fs::write(&upload_path, b"hi").unwrap();

    let params = UploadParams {
        parent_uid: Some("root".to_string()),
        node_uid: None,
        name: "up.txt".to_string(),
        path: upload_path.display().to_string(),
        size: 2,
        sha1: "x".to_string(),
        mtime: 5,
    };
    let transfer_id = client.upload(&params).await.unwrap();
    assert_eq!(handle.uploaded_names(), vec!["up.txt"]);

    let done = notifications.recv().await.unwrap();
    match done {
        Notification::TransferDone {
            transfer_id: id,
            node_uid,
            ..
        } => {
            assert_eq!(id, transfer_id);
            assert!(node_uid.is_some());
        }
        other => panic!("expected transfer.done, got {other:?}"),
    }

    let downloaded = temp.path().join("down.txt");
    let _ = client
        .download("node-hello", &downloaded.display().to_string())
        .await
        .unwrap();
    assert_eq!(std::fs::read(&downloaded).unwrap(), b"hello drive");
    let _ = notifications.recv().await.unwrap();

    client.close().await;
}

#[tokio::test]
async fn events_and_remote_injection_reach_the_stream() {
    let (client, mut notifications, handle) = Mock::new().connect().await;

    client.events_start("scope-1", None).await.unwrap();
    assert_eq!(handle.events_start_calls(), 1);
    match notifications.recv().await.unwrap() {
        Notification::DriveEvent(event) => {
            assert_eq!(event.kind, EventKind::FastForward);
            assert_eq!(event.scope_id, "scope-1");
        }
        other => panic!("expected fast_forward, got {other:?}"),
    }

    handle.remote_create_file("root", "new.txt", b"n");
    match notifications.recv().await.unwrap() {
        Notification::DriveEvent(event) => {
            assert_eq!(event.kind, EventKind::NodeCreated);
            assert_eq!(event.parent_node_uid.as_deref(), Some("root"));
        }
        other => panic!("expected node_created, got {other:?}"),
    }

    client.close().await;
}

#[tokio::test]
async fn scripted_upload_failures_and_outage() {
    let (client, mut notifications, handle) = Mock::new().connect().await;
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("rev.txt");
    std::fs::write(&path, b"rev").unwrap();

    handle.inject_upload_failures(
        "node-hello",
        [(1005, "no longer up to date".to_string(), false, None)],
    );
    let params = UploadParams {
        parent_uid: None,
        node_uid: Some("node-hello".to_string()),
        name: "hello.txt".to_string(),
        path: path.display().to_string(),
        size: 3,
        sha1: "y".to_string(),
        mtime: 1,
    };
    let _ = client.upload(&params).await.unwrap();
    match notifications.recv().await.unwrap() {
        Notification::TransferError {
            code, retryable, ..
        } => {
            assert_eq!(code, 1005);
            assert!(!retryable);
        }
        other => panic!("expected transfer.error, got {other:?}"),
    }

    handle.set_offline(true);
    let error = client.get_root().await.unwrap_err();
    assert!(error.is_connection_lost());
    handle.set_offline(false);
    assert!(client.get_root().await.is_ok());

    client.close().await;
}

#[tokio::test]
async fn login_fork_emits_sign_in_url_before_resolving() {
    let (client, mut notifications, _handle) = Mock::new().connect().await;
    let email = client
        .login_fork(&sidecar::Cancellation::new())
        .await
        .unwrap();
    assert_eq!(email, "mock@proton.me");

    match tokio::time::timeout(Duration::from_secs(2), notifications.recv())
        .await
        .unwrap()
        .unwrap()
    {
        Notification::AuthSignInUrl { url, user_code } => {
            assert!(url.contains("account.proton.me"));
            assert_eq!(user_code, "MOCK-CODE");
        }
        other => panic!("expected auth.signInUrl, got {other:?}"),
    }
    client.close().await;
}
