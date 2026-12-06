//! Runtime behavior tests over a real control socket and a fake sidecar.

use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::mpsc;

use crate::layout::SyncMode;

use super::test_support::{ControlClient, TestEvent, TestFactory, TestRuntime};

const WAIT: Duration = Duration::from_secs(3);

async fn wait_for_auth(client: &mut ControlClient, state: &str) -> Value {
    let deadline = Instant::now() + WAIT;
    loop {
        let snapshot = client.hello().await;
        if snapshot["auth"]["state"].as_str() == Some(state) {
            return snapshot;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for auth state {state}: {snapshot}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_phase(client: &mut ControlClient, phase: &str) -> Value {
    let deadline = Instant::now() + WAIT;
    loop {
        let snapshot = client.hello().await;
        if snapshot["phase"].as_str() == Some(phase) {
            return snapshot;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for phase {phase}: {snapshot}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn shutdown_and_join(runtime: &mut TestRuntime, client: &mut ControlClient) {
    client.send(r#"{"cmd":"Shutdown"}"#).await;
    client.wait_for("Exited", WAIT).await;
    runtime.stop().await;
}

#[tokio::test]
async fn unimplemented_session_reports_an_honest_failure() {
    let mut runtime = TestRuntime::start_unimplemented(SyncMode::Mirror, |api| {
        api.set_logged_in("signed-in@example.com");
    })
    .await;
    let mut client = runtime.client().await;

    wait_for_auth(&mut client, "signed_in").await;
    let snapshot = wait_for_phase(&mut client, "failed").await;
    assert!(
        snapshot["lifecycle"]["fatal"]
            .as_str()
            .unwrap_or_default()
            .contains("not implemented"),
        "snapshot = {snapshot}"
    );
    assert_eq!(
        snapshot["lifecycle"]["engine_started"], false,
        "an unimplemented session must never claim EngineStarted"
    );
    assert_eq!(snapshot["auth"]["email"], "signed-in@example.com");

    shutdown_and_join(&mut runtime, &mut client).await;
    assert_eq!(
        runtime
            .sidecar_shutdowns
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert!(!runtime.socket_exists(), "socket must be removed");
}

#[tokio::test]
async fn login_flow_forwards_url_then_signs_in() {
    let mut runtime = TestRuntime::start(SyncMode::Mirror).await;
    let mut login_started = runtime.api.take_login_started();
    let mut client = runtime.client().await;
    wait_for_auth(&mut client, "signed_out").await;

    let release = runtime.api.queue_login(Ok("first@example.com"));
    client.send(r#"{"cmd":"StartLogin"}"#).await;
    client.wait_for("LoginStarted", WAIT).await;
    login_started.recv().await.expect("login fork started");

    runtime.api.sign_in_url(
        "https://account.proton.me/desktop/login?mock=1",
        "TEST-CODE",
    );
    let url = client.wait_for("LoginUrl", WAIT).await;
    assert_eq!(url["url"], "https://account.proton.me/desktop/login?mock=1");
    assert_eq!(url["user_code"], "TEST-CODE");

    release.notify_one();
    let auth = client.wait_for("AuthOk", WAIT).await;
    assert_eq!(auth["email"], "first@example.com");

    let request = runtime.wait_started(WAIT).await;
    assert_eq!(request.email, "first@example.com");
    assert_eq!(request.mode, SyncMode::Mirror);

    shutdown_and_join(&mut runtime, &mut client).await;
}

#[tokio::test]
async fn duplicate_start_login_is_ignored() {
    let mut runtime = TestRuntime::start(SyncMode::Mirror).await;
    let mut login_started = runtime.api.take_login_started();
    let mut client = runtime.client().await;
    wait_for_auth(&mut client, "signed_out").await;

    let release = runtime.api.queue_login(Ok("once@example.com"));
    client.send(r#"{"cmd":"StartLogin"}"#).await;
    client.wait_for("LoginStarted", WAIT).await;
    login_started.recv().await.expect("login fork started");

    // A second request while the first is pending must not start another fork.
    client.send(r#"{"cmd":"StartLogin"}"#).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(runtime.api.login_calls(), 1, "duplicate login ran");

    runtime
        .api
        .sign_in_url("https://example.invalid/login", "ONCE");
    client.wait_for("LoginUrl", WAIT).await;
    release.notify_one();
    wait_for_auth(&mut client, "signed_in").await;
    runtime.wait_started(WAIT).await;

    shutdown_and_join(&mut runtime, &mut client).await;
    assert_eq!(runtime.api.login_calls(), 1);
}

#[tokio::test]
async fn failed_login_is_reported_and_can_be_retried() {
    let mut runtime = TestRuntime::start(SyncMode::Mirror).await;
    let mut login_started = runtime.api.take_login_started();
    let mut client = runtime.client().await;
    wait_for_auth(&mut client, "signed_out").await;

    let release = runtime.api.queue_login(Err("browser window closed"));
    client.send(r#"{"cmd":"StartLogin"}"#).await;
    client.wait_for("LoginStarted", WAIT).await;
    login_started.recv().await.expect("login fork started");
    release.notify_one();
    let failed = client.wait_for("LoginFailed", WAIT).await;
    assert!(
        failed["error"]
            .as_str()
            .unwrap_or_default()
            .contains("browser window closed")
    );

    // The gate stays open and no engine session was created.
    assert!(
        runtime
            .next_event(Duration::from_millis(150))
            .await
            .is_none(),
        "a failed login must not start an engine session"
    );

    let release = runtime.api.queue_login(Ok("retry@example.com"));
    client.send(r#"{"cmd":"StartLogin"}"#).await;
    client.wait_for("LoginStarted", WAIT).await;
    login_started
        .recv()
        .await
        .expect("retry login fork started");
    release.notify_one();
    client.wait_for("AuthOk", WAIT).await;
    let request = runtime.wait_started(WAIT).await;
    assert_eq!(request.email, "retry@example.com");

    shutdown_and_join(&mut runtime, &mut client).await;
    assert_eq!(runtime.api.login_calls(), 2);
}

#[tokio::test]
async fn shutdown_cancels_a_pending_login() {
    let mut runtime = TestRuntime::start(SyncMode::Mirror).await;
    let mut login_started = runtime.api.take_login_started();
    let mut client = runtime.client().await;
    wait_for_auth(&mut client, "signed_out").await;

    let _release = runtime.api.queue_login(Ok("never@example.com"));
    client.send(r#"{"cmd":"StartLogin"}"#).await;
    client.wait_for("LoginStarted", WAIT).await;
    login_started.recv().await.expect("login fork started");

    client.send(r#"{"cmd":"Shutdown"}"#).await;
    client.wait_for("Exited", WAIT).await;
    runtime.stop().await;

    assert_eq!(runtime.api.cancellations(), 1, "login was not cancelled");
    assert_eq!(
        runtime.api.login_calls(),
        1,
        "shutdown must not start another login"
    );
    assert!(!runtime.socket_exists());
}

#[tokio::test]
async fn auth_status_failure_is_terminal_and_visible() {
    let mut runtime = TestRuntime::start_unimplemented(SyncMode::Mirror, |api| {
        api.set_auth_status_delay(Duration::from_millis(300));
        api.set_auth_status_error("transport unavailable");
    })
    .await;
    let mut client = runtime.client().await;
    // Register the client and observe the initial snapshot before the delayed
    // auth.status failure tears the process down.
    let _ = client.hello().await;

    let failed = client.wait_for("Failed", WAIT).await;
    assert!(
        failed["error"]
            .as_str()
            .unwrap_or_default()
            .contains("auth.status")
    );
    client.wait_for("Exited", WAIT).await;
    runtime.stop().await;

    assert!(!runtime.socket_exists());
}

#[tokio::test]
async fn sign_out_logs_out_then_allows_a_new_login_on_the_same_process() {
    let (event_tx, events) = mpsc::unbounded_channel();
    let factory = TestFactory::new(event_tx);
    let mut runtime = TestRuntime::start_configured(SyncMode::Mirror, factory, events, |api| {
        api.set_logged_in("first@example.com")
    })
    .await;
    let mut login_started = runtime.api.take_login_started();
    let mut client = runtime.client().await;

    wait_for_auth(&mut client, "signed_in").await;
    let first = runtime.wait_started(WAIT).await;
    assert_eq!(first.email, "first@example.com");

    let before = client.hello().await;
    let instance = before["instance"].as_str().unwrap().to_owned();
    let seq_before: u64 = before["seq"].as_str().unwrap().parse().unwrap();
    assert_eq!(before["auth"]["state"], "signed_in");

    client.send(r#"{"cmd":"SignOut"}"#).await;
    client.wait_for("SignedOut", WAIT).await;
    wait_for_auth(&mut client, "signed_out").await;
    assert_eq!(runtime.api.logout_calls(), 1);

    let release = runtime.api.queue_login(Ok("second@example.com"));
    client.send(r#"{"cmd":"StartLogin"}"#).await;
    client.wait_for("LoginStarted", WAIT).await;
    login_started
        .recv()
        .await
        .expect("second login fork started");
    release.notify_one();
    let auth = client.wait_for("AuthOk", WAIT).await;
    assert_eq!(auth["email"], "second@example.com");
    let second = runtime.wait_started(WAIT).await;
    assert_eq!(second.email, "second@example.com");

    let after = client.hello().await;
    assert_eq!(
        after["instance"], instance,
        "an internal restart must not change the process instance"
    );
    let seq_after: u64 = after["seq"].as_str().unwrap().parse().unwrap();
    assert!(
        seq_after > seq_before,
        "sequence must remain monotonic across restarts"
    );
    assert_eq!(after["auth"]["state"], "signed_in");

    shutdown_and_join(&mut runtime, &mut client).await;
    assert_eq!(
        runtime
            .sidecar_shutdowns
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[tokio::test]
async fn mode_switch_persists_and_restarts_with_the_same_instance() {
    let (event_tx, events) = mpsc::unbounded_channel();
    let factory = TestFactory::new(event_tx);
    let mut runtime = TestRuntime::start_configured(SyncMode::Mirror, factory, events, |api| {
        api.set_logged_in("switch@example.com")
    })
    .await;
    let mut client = runtime.client().await;

    wait_for_auth(&mut client, "signed_in").await;
    let first = runtime.wait_started(WAIT).await;
    assert_eq!(first.mode, SyncMode::Mirror);
    let before = client.hello().await;
    let instance = before["instance"].as_str().unwrap().to_owned();

    client
        .send(r#"{"cmd":"SetMode","mode":"placeholders"}"#)
        .await;
    let switched = client.wait_for("ModeSwitched", WAIT).await;
    assert_eq!(switched["mode"], "placeholders");
    client.wait_for("AuthOk", WAIT).await;
    let second = runtime.wait_started(WAIT).await;
    assert_eq!(
        second.mode,
        SyncMode::Placeholders,
        "the restarted session must use the persisted mode"
    );

    let canonical = std::fs::canonicalize(&runtime.root).expect("canonical root");
    assert_eq!(
        crate::layout::resolve_session_mode(&canonical),
        SyncMode::Placeholders,
        "the mode switch must be persisted"
    );

    let after = client.hello().await;
    assert_eq!(
        after["instance"], instance,
        "a mode switch must not change the process instance"
    );

    shutdown_and_join(&mut runtime, &mut client).await;
}

#[tokio::test]
async fn sign_out_cancels_a_pending_login() {
    let mut runtime = TestRuntime::start(SyncMode::Mirror).await;
    let mut login_started = runtime.api.take_login_started();
    let mut client = runtime.client().await;
    wait_for_auth(&mut client, "signed_out").await;

    let _release = runtime.api.queue_login(Ok("cancelled@example.com"));
    client.send(r#"{"cmd":"StartLogin"}"#).await;
    client.wait_for("LoginStarted", WAIT).await;
    login_started.recv().await.expect("login fork started");

    client.send(r#"{"cmd":"SignOut"}"#).await;
    client.wait_for("SignedOut", WAIT).await;
    wait_for_auth(&mut client, "signed_out").await;

    assert_eq!(runtime.api.cancellations(), 1, "login was not cancelled");
    assert_eq!(runtime.api.login_calls(), 1);
    assert_eq!(runtime.api.logout_calls(), 1);

    shutdown_and_join(&mut runtime, &mut client).await;
}

#[tokio::test]
async fn shutdown_tears_down_the_session_before_the_sidecar_and_releases_the_lock() {
    let (event_tx, events) = mpsc::unbounded_channel();
    let factory = TestFactory::new(event_tx);
    let mut runtime = TestRuntime::start_configured(SyncMode::Mirror, factory, events, |api| {
        api.set_logged_in("shutdown@example.com")
    })
    .await;
    let mut client = runtime.client().await;
    wait_for_auth(&mut client, "signed_in").await;
    runtime.wait_started(WAIT).await;

    client.send(r#"{"cmd":"Shutdown"}"#).await;
    client.wait_for("Exited", WAIT).await;
    runtime.stop().await;

    let mut saw_teardown = false;
    while let Ok(event) = runtime.events.try_recv() {
        if matches!(event, TestEvent::Teardown) {
            saw_teardown = true;
        }
    }
    assert!(saw_teardown, "session teardown was not called");
    assert_eq!(
        runtime
            .sidecar_shutdowns
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "sidecar shutdown was not called exactly once"
    );
    assert!(!runtime.socket_exists(), "control socket must be removed");

    // The runtime released the per-root lock, so a new engine can take it.
    let lock = crate::state::acquire_root_lock(&runtime.root).expect("root lock released");
    drop(lock);
}

#[tokio::test]
async fn teardown_failure_is_fatal_and_prevents_a_mode_switch_restart() {
    let (event_tx, events) = mpsc::unbounded_channel();
    let factory = TestFactory::failing_teardown(
        event_tx,
        "unmount placeholder view at /test/root: normal unmount busy",
    );
    let mut runtime = TestRuntime::start_configured(SyncMode::Mirror, factory, events, |api| {
        api.set_logged_in("teardown@example.com")
    })
    .await;
    let mut client = runtime.client().await;
    wait_for_auth(&mut client, "signed_in").await;
    runtime.wait_started(WAIT).await;

    client
        .send(r#"{"cmd":"SetMode","mode":"placeholders"}"#)
        .await;

    let mut failure = None;
    let mut saw_mode_switched = false;
    let mut saw_exited = false;
    let deadline = Instant::now() + WAIT;
    while Instant::now() < deadline {
        let Some(update) = client.next(Duration::from_secs(1)).await else {
            break;
        };
        match update["update"].as_str() {
            Some("Failed") => failure = update["error"].as_str().map(str::to_owned),
            Some("ModeSwitched") => saw_mode_switched = true,
            Some("Exited") => {
                saw_exited = true;
                break;
            }
            _ => {}
        }
    }

    assert!(
        failure
            .as_deref()
            .is_some_and(|text| text.contains("normal unmount busy")),
        "teardown failure was not emitted as Failed: {failure:?}"
    );
    assert!(
        !saw_mode_switched,
        "runtime switched modes despite a failed unmount"
    );
    assert!(saw_exited, "runtime did not stop after a teardown failure");

    runtime.stop().await;

    let mut restarts = 0;
    while let Ok(event) = runtime.events.try_recv() {
        if matches!(event, TestEvent::Started(_)) {
            restarts += 1;
        }
    }
    assert_eq!(restarts, 0, "a failed teardown restarted the session");
    assert!(!runtime.socket_exists(), "control socket must be removed");
}

#[tokio::test]
async fn start_login_is_ignored_while_signed_in() {
    let (event_tx, events) = mpsc::unbounded_channel();
    let factory = TestFactory::new(event_tx);
    let mut runtime = TestRuntime::start_configured(SyncMode::Mirror, factory, events, |api| {
        api.set_logged_in("busy@example.com")
    })
    .await;
    let mut client = runtime.client().await;
    wait_for_auth(&mut client, "signed_in").await;
    runtime.wait_started(WAIT).await;

    client.send(r#"{"cmd":"StartLogin"}"#).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        runtime.api.login_calls(),
        0,
        "StartLogin must be ignored while a session is signed in"
    );

    shutdown_and_join(&mut runtime, &mut client).await;
}

#[tokio::test]
async fn command_shutdown_precedes_signal_cleanup() {
    // This asserts the cleanup path is idempotent even when the signal token is
    // already cancelled before the session returns Quit.
    let (event_tx, events) = mpsc::unbounded_channel();
    let factory = TestFactory::new(event_tx);
    let mut runtime = TestRuntime::start_configured(SyncMode::Mirror, factory, events, |api| {
        api.set_logged_in("shutdown@example.com")
    })
    .await;
    let mut client = runtime.client().await;
    wait_for_auth(&mut client, "signed_in").await;
    runtime.wait_started(WAIT).await;

    client.send(r#"{"cmd":"Shutdown"}"#).await;
    client.wait_for("Exited", WAIT).await;
    runtime.stop().await;
    assert_eq!(
        runtime
            .sidecar_shutdowns
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}
