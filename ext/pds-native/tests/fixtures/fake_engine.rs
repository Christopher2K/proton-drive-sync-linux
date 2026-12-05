//! A std-only fake `pds-engine-go` used by the Rust supervisor tests.
//!
//! Modes are selected by `FAKE_ENGINE_MODE`:
//! - `normal`: Hello + Snapshot, a huge legacy Status, invalid JSON, Activity,
//!   then wait for Shutdown.
//! - `early-exit`: stderr and exit 2 before binding a socket.
//! - `no-bind`: sleep without binding.
//! - `fail-then-exit`: emit `Failed`, then exit 4.
//! - `reconnect`: answer one connection, close it, then answer a second.
//! - `ignore-shutdown`: stay alive after Hello (the supervisor must kill it).
//! - `exit-after`: stay alive for `FAKE_ENGINE_LIFETIME_MS`, then exit 0.
//!
//! Every start appends its pid to `FAKE_ENGINE_MARKER`, so tests can prove a
//! reconnect did not spawn a duplicate process.

use std::{
    env,
    fs::OpenOptions,
    io::{BufRead, BufReader, Write},
    os::unix::net::{UnixListener, UnixStream},
    process,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

const SNAPSHOT: &str = r#"{"update":"Snapshot","protocol":1,"instance":"inst-1","seq":"10","phase":"running","auth":{"state":"signed_in","email":"a@b.c","login_url":null,"user_code":null,"error":null},"status":{"state":"running","mode":"placeholders","cache_cap":null,"cache_used":"10737418240","needs_sign_in":false,"sidecar_unavailable":false,"synced_nodes":"3","dirty_nodes":"2","queued_tombstones":"1","errored_nodes":"0","conflicted_nodes":"1"},"inbox":{"conflicts":[],"errored":[]},"lifecycle":{"engine_started":true,"layout_migrated":false,"mount_error":null,"fatal":null}}"#;
const STATUS_11: &str = r#"{"update":"Status","instance":"inst-1","seq":"11","state":"running","synced_nodes":3,"cache_used":9007199254740993,"cache_cap":18446744073709551615,"mode":"placeholders"}"#;
const STATUS_14: &str = r#"{"update":"Status","instance":"inst-1","seq":"14","state":"running","synced_nodes":4,"cache_used":9007199254740994,"cache_cap":18446744073709551615,"mode":"placeholders"}"#;
const ACTIVITY_12: &str = r#"{"update":"Activity","instance":"inst-1","seq":"12","at_unix":3,"kind":"normal-activity","path":"c","detail":"ok"}"#;
const ACTIVITY_15: &str = r#"{"update":"Activity","instance":"inst-1","seq":"15","at_unix":4,"kind":"after-gap","path":"d","detail":"ok"}"#;

fn main() {
    let mode = env::var("FAKE_ENGINE_MODE").unwrap_or_else(|_| "normal".to_owned());
    if let Ok(marker) = env::var("FAKE_ENGINE_MARKER") {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(marker)
            .expect("marker file");
        writeln!(file, "{}", process::id()).expect("marker write");
    }

    match mode.as_str() {
        "early-exit" => {
            eprintln!("fake-engine: boom");
            process::exit(2);
        }
        "no-bind" => {
            thread::sleep(Duration::from_secs(5));
            process::exit(0);
        }
        _ => {}
    }

    let mut socket = None;
    let mut arguments = env::args().skip(1);
    while let Some(argument) = arguments.next() {
        if argument == "--socket" {
            socket = arguments.next();
        }
    }
    let socket = socket.expect("--socket argument");
    let listener = UnixListener::bind(socket).expect("bind fake engine socket");
    let connections = Arc::new(AtomicUsize::new(0));

    for stream in listener.incoming() {
        let Ok(stream) = stream else {
            continue;
        };
        let index = connections.fetch_add(1, Ordering::AcqRel) + 1;
        let mode = mode.clone();
        thread::spawn(move || handle(stream, index, mode));
    }
}

fn handle(stream: UnixStream, index: usize, mode: String) {
    let Ok(mut writer) = stream.try_clone() else {
        return;
    };
    let reader = BufReader::new(stream);
    let mut lines = reader.lines();
    let hello = lines.next().and_then(Result::ok).unwrap_or_default();
    if !hello.contains("\"Hello\"") {
        eprintln!("fake-engine: expected Hello, got {hello}");
        process::exit(9);
    }
    send(&mut writer, SNAPSHOT);

    match mode.as_str() {
        "reconnect" if index == 1 => {
            send(
                &mut writer,
                r#"{"update":"Activity","at_unix":1,"kind":"first","path":"a","detail":""}"#,
            );
        }
        "reconnect" => {
            send(
                &mut writer,
                r#"{"update":"Activity","at_unix":2,"kind":"second","path":"b","detail":""}"#,
            );
            wait_for_shutdown(&mut lines, &mut writer);
        }
        "fail-then-exit" => {
            send(
                &mut writer,
                r#"{"update":"Activity","at_unix":1,"kind":"before-fail","path":"a","detail":""}"#,
            );
            send(
                &mut writer,
                r#"{"update":"Failed","error":"policy denied by test"}"#,
            );
            thread::sleep(Duration::from_millis(50));
            process::exit(4);
        }
        "ignore-shutdown" => loop {
            thread::sleep(Duration::from_secs(1));
        },
        "exit-after" => {
            let lifetime = env::var("FAKE_ENGINE_LIFETIME_MS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(100);
            thread::sleep(Duration::from_millis(lifetime));
            process::exit(0);
        }
        _ => {
            send(&mut writer, STATUS_11);
            send(&mut writer, "{not json");
            send(&mut writer, ACTIVITY_12);
            // Deliberate gap: 13 is missing. The bridge must request a fresh
            // Snapshot with Hello instead of inferring the missed update.
            send(&mut writer, STATUS_14);
            let mut answered_gap = false;
            for line in lines {
                let Ok(line) = line else {
                    return;
                };
                if line.contains("\"Hello\"") && !answered_gap {
                    send(&mut writer, &SNAPSHOT.replace("\"seq\":\"10\"", "\"seq\":\"14\""));
                    send(&mut writer, ACTIVITY_15);
                    answered_gap = true;
                    continue;
                }
                if line.contains("\"Shutdown\"") {
                    send(&mut writer, r#"{"update":"Exited","reason":"shutdown"}"#);
                    thread::sleep(Duration::from_millis(20));
                    process::exit(0);
                }
            }
        }
    }
}

fn wait_for_shutdown(lines: &mut impl Iterator<Item = std::io::Result<String>>, writer: &mut UnixStream) {
    for line in lines {
        let Ok(line) = line else {
            return;
        };
        if line.contains("\"Shutdown\"") {
            send(writer, r#"{"update":"Exited","reason":"shutdown"}"#);
            thread::sleep(Duration::from_millis(20));
            process::exit(0);
        }
    }
}

fn send(writer: &mut UnixStream, line: &str) {
    let _ = writeln!(writer, "{line}");
    let _ = writer.flush();
}
