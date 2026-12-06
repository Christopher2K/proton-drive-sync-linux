//! Real-kernel process lifecycle: a placeholder engine mounts its sync root,
//! then a SIGTERM unmounts before exit and leaves no sidecar child behind.
//!
//! Skips with an explicit reason when `/dev/fuse` or a runnable
//! `fusermount3` is unavailable.

use std::{
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::{fs::PermissionsExt, net::UnixStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

const WAIT: Duration = Duration::from_secs(20);

fn fuse_reason() -> Option<String> {
    if fs::metadata("/dev/fuse").is_err() {
        return Some("/dev/fuse does not exist on this host".to_owned());
    }
    let mut dirs: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|paths| std::env::split_paths(&paths).collect())
        .unwrap_or_default();
    for dir in ["/run/wrappers/bin", "/usr/bin", "/bin"] {
        dirs.push(PathBuf::from(dir));
    }
    for helper in ["fusermount3", "fusermount"] {
        for dir in &dirs {
            let path = dir.join(helper);
            if path.is_file()
                && Command::new(&path)
                    .arg("--version")
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .is_ok_and(|status| status.success())
            {
                return None;
            }
        }
    }
    Some("no runnable fusermount3/fusermount helper on PATH".to_owned())
}

fn is_fuse_mount(mountpoint: &Path) -> bool {
    let Ok(target) = fs::canonicalize(mountpoint) else {
        return false;
    };
    let Ok(info) = fs::read_to_string("/proc/self/mountinfo") else {
        return false;
    };
    info.lines().any(|line| {
        let fields: Vec<&str> = line.split(' ').collect();
        if fields.len() < 7 || fields[4] != target.to_string_lossy() {
            return false;
        }
        match fields.iter().position(|field| *field == "-") {
            Some(index) => fields
                .get(index + 1)
                .is_some_and(|fstype| fstype.starts_with("fuse")),
            None => false,
        }
    })
}

fn write_sidecar(path: &Path) {
    let script = r#"#!/usr/bin/env node
const fs = require('fs');
const readline = require('readline');
const pidFile = process.env.FAKE_SIDECAR_PID;
if (pidFile) fs.writeFileSync(pidFile, String(process.pid));
const holdDownload = process.env.FAKE_SIDECAR_HOLD_DOWNLOAD === '1';
const downloadMarker = process.env.FAKE_SIDECAR_DOWNLOAD_MARKER;
const hangEventsStop = process.env.FAKE_SIDECAR_HANG_EVENTS_STOP === '1';
const content = Buffer.from('hello drive');
const crypto = require('crypto');
const sha1 = crypto.createHash('sha1').update(content).digest('hex');
const send = (o) => process.stdout.write(JSON.stringify(o) + '\n');
const ok = (id, result = {}) => send({ jsonrpc: '2.0', id, result });
const done = (id, uid) => send({
  jsonrpc: '2.0', method: 'transfer.done',
  params: { transferId: 't-' + id, nodeUid: uid },
});
let nextTransfer = 0;
function handle(line) {
  let r; try { r = JSON.parse(line); } catch { return; }
  switch (r.method) {
    case 'auth.status': return ok(r.id, { loggedIn: true, email: 'fixture@example.invalid' });
    case 'auth.logout': return ok(r.id, {});
    case 'drive.getRoot': return ok(r.id, { uid: 'root', parentUid: null, name: '', type: 'folder',
      size: null, mtime: 1700000000, sha1: null, treeEventScopeId: 'scope-main' });
    case 'drive.listChildren':
      return ok(r.id, { nodes: (r.params || {}).parentUid === 'root' ? [{
        uid: 'node-hello', parentUid: 'root', name: 'hello.txt', type: 'file',
        size: content.length, mtime: 1700000000, sha1, treeEventScopeId: 'scope-main',
      }] : [] });
    case 'drive.events.start': return ok(r.id, { scopeId: (r.params || {}).scopeId });
    case 'drive.events.stop':
      if (hangEventsStop) return; // engine must not wait for this at shutdown
      return ok(r.id, {});
    case 'drive.download': {
      const id = 't-' + (++nextTransfer);
      fs.writeFileSync((r.params || {}).path, content);
      send({ jsonrpc: '2.0', id: r.id, result: { transferId: id } });
      if (holdDownload) {
        if (downloadMarker) fs.writeFileSync(downloadMarker, id);
        return;
      }
      send({ jsonrpc: '2.0', method: 'transfer.done',
        params: { transferId: id, nodeUid: (r.params || {}).nodeUid } });
      return;
    }
    case 'drive.upload': {
      const id = 't-' + (++nextTransfer);
      send({ jsonrpc: '2.0', id: r.id, result: { transferId: id } });
      send({ jsonrpc: '2.0', method: 'transfer.done',
        params: { transferId: id, nodeUid: (r.params || {}).nodeUid || 'node-new' } });
      return;
    }
    case 'drive.getAvailableName': return ok(r.id, (r.params || {}).name);
    default: return ok(r.id, {});
  }
}
const lines = readline.createInterface({ input: process.stdin });
lines.on('line', handle);
lines.on('close', () => process.exit(0));
"#;
    fs::write(path, script).expect("write fake sidecar");
    let mut permissions = fs::metadata(path).expect("metadata").permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(path, permissions).expect("chmod");
}

fn connect(path: &Path) -> BufReader<UnixStream> {
    let deadline = Instant::now() + WAIT;
    loop {
        match UnixStream::connect(path) {
            Ok(stream) => {
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .expect("read timeout");
                return BufReader::new(stream);
            }
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(20)),
            Err(error) => panic!("connect {}: {error}", path.display()),
        }
    }
}

fn send(reader: &mut BufReader<UnixStream>, line: &str) {
    let stream = reader.get_mut();
    stream.write_all(line.as_bytes()).expect("write");
    stream.write_all(b"\n").expect("newline");
    stream.flush().expect("flush");
}

fn wait_started(reader: &mut BufReader<UnixStream>) {
    let deadline = Instant::now() + WAIT;
    loop {
        send(reader, r#"{"cmd":"Hello","protocol":1}"#);
        let mut line = String::new();
        if reader.read_line(&mut line).is_ok()
            && let Ok(update) = serde_json::from_str::<Value>(line.trim())
            && update["update"] == "Snapshot"
            && update["lifecycle"]["engine_started"].as_bool() == Some(true)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "placeholder engine never started"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn wait_exit(child: &mut Child) -> std::process::ExitStatus {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "engine did not exit after SIGTERM"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn child(&mut self) -> &mut Child {
        self.child.as_mut().expect("child present")
    }

    fn take(&mut self) -> Child {
        self.child.take().expect("child present")
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
            if let Some(mut stderr) = child.stderr.take() {
                use std::io::Read;
                let mut text = String::new();
                let _ = stderr.read_to_string(&mut text);
                if !text.trim().is_empty() {
                    eprintln!("--- pds-engine stderr ---\n{text}");
                }
            }
        }
    }
}

#[test]
fn sigterm_unmounts_placeholder_view_and_reaps_children() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP sigterm_unmounts_placeholder_view_and_reaps_children: {reason}");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("root");
    let socket = dir.path().join("engine.sock");
    let sidecar = dir.path().join("fake-sidecar.js");
    let pid_file = dir.path().join("sidecar.pid");
    fs::create_dir_all(&root).expect("root");
    write_sidecar(&sidecar);

    let mut child = ChildGuard::new(
        Command::new(env!("CARGO_BIN_EXE_pds-engine"))
            .arg("--root")
            .arg(&root)
            .arg("--socket")
            .arg(&socket)
            .env("XDG_DATA_HOME", dir.path().join("data"))
            .env("XDG_RUNTIME_DIR", dir.path().join("runtime"))
            .env("HOME", dir.path().join("home"))
            .env("PDS_SYNC_MODE", "placeholders")
            .env("PDS_SIDECAR_CMD", &sidecar)
            .env("FAKE_SIDECAR_PID", &pid_file)
            .env_remove("PDS_SIDECAR_DIR")
            .env_remove("PDS_CACHE_CAP")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn pds-engine"),
    );
    let pid = child.child().id();
    let mut reader = connect(&socket);
    wait_started(&mut reader);
    assert!(
        is_fuse_mount(&root),
        "the sync root must be a live FUSE mount before SIGTERM"
    );
    let sidecar_pid: i32 = fs::read_to_string(&pid_file)
        .expect("sidecar pid file")
        .trim()
        .parse()
        .expect("sidecar pid");

    unsafe {
        libc::kill(pid as i32, libc::SIGTERM);
    }
    let status = wait_exit(child.child());
    let mut child = child.take();
    let _ = child.wait();
    assert!(status.success(), "engine exit status: {status:?}");

    let deadline = Instant::now() + WAIT;
    while is_fuse_mount(&root) {
        assert!(
            Instant::now() < deadline,
            "SIGTERM left the placeholder mount attached"
        );
        thread::sleep(Duration::from_millis(20));
    }
    assert!(!socket.exists(), "control socket must be removed");
    assert_eq!(
        unsafe { libc::kill(sidecar_pid, 0) },
        -1,
        "the Node sidecar must not outlive the engine"
    );
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );
}

#[test]
fn hung_events_stop_still_exits_within_the_adapter_window_and_unmounts() {
    if let Some(reason) = fuse_reason() {
        eprintln!(
            "SKIP hung_events_stop_still_exits_within_the_adapter_window_and_unmounts: {reason}"
        );
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("root");
    let socket = dir.path().join("engine.sock");
    let sidecar = dir.path().join("fake-sidecar.js");
    let pid_file = dir.path().join("sidecar.pid");
    fs::create_dir_all(&root).expect("root");
    write_sidecar(&sidecar);

    let mut child = ChildGuard::new(
        Command::new(env!("CARGO_BIN_EXE_pds-engine"))
            .arg("--root")
            .arg(&root)
            .arg("--socket")
            .arg(&socket)
            .env("XDG_DATA_HOME", dir.path().join("data"))
            .env("XDG_RUNTIME_DIR", dir.path().join("runtime"))
            .env("HOME", dir.path().join("home"))
            .env("PDS_SYNC_MODE", "placeholders")
            .env("PDS_SIDECAR_CMD", &sidecar)
            .env("FAKE_SIDECAR_PID", &pid_file)
            .env("FAKE_SIDECAR_HANG_EVENTS_STOP", "1")
            .env_remove("PDS_SIDECAR_DIR")
            .env_remove("PDS_CACHE_CAP")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn pds-engine"),
    );
    let pid = child.child().id();
    let mut reader = connect(&socket);
    wait_started(&mut reader);
    assert!(is_fuse_mount(&root));
    let sidecar_pid: i32 = fs::read_to_string(&pid_file)
        .expect("sidecar pid file")
        .trim()
        .parse()
        .expect("sidecar pid");

    let kill_at = Instant::now();
    unsafe {
        libc::kill(pid as i32, libc::SIGTERM);
    }
    let status = wait_exit(child.child());
    let elapsed = kill_at.elapsed();
    let mut child = child.take();
    let _ = child.wait();
    assert!(status.success(), "engine exit status: {status:?}");
    assert!(
        elapsed < Duration::from_secs(5),
        "hung drive.events.stop exceeded the adapter window: {elapsed:?}"
    );

    let deadline = Instant::now() + WAIT;
    while is_fuse_mount(&root) {
        assert!(
            Instant::now() < deadline,
            "shutdown left the placeholder mount attached"
        );
        thread::sleep(Duration::from_millis(20));
    }
    assert!(!socket.exists(), "control socket must be removed");
    assert_eq!(
        unsafe { libc::kill(sidecar_pid, 0) },
        -1,
        "the Node sidecar must not outlive the engine"
    );
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ESRCH)
    );
}

#[test]
fn sigterm_during_in_flight_hydration_exits_within_the_adapter_window() {
    if let Some(reason) = fuse_reason() {
        eprintln!(
            "SKIP sigterm_during_in_flight_hydration_exits_within_the_adapter_window: {reason}"
        );
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("root");
    let socket = dir.path().join("engine.sock");
    let sidecar = dir.path().join("fake-sidecar.js");
    let marker = dir.path().join("download-held");
    fs::create_dir_all(&root).expect("root");
    write_sidecar(&sidecar);

    let mut child = ChildGuard::new(
        Command::new(env!("CARGO_BIN_EXE_pds-engine"))
            .arg("--root")
            .arg(&root)
            .arg("--socket")
            .arg(&socket)
            .env("XDG_DATA_HOME", dir.path().join("data"))
            .env("XDG_RUNTIME_DIR", dir.path().join("runtime"))
            .env("HOME", dir.path().join("home"))
            .env("PDS_SYNC_MODE", "placeholders")
            .env("PDS_SIDECAR_CMD", &sidecar)
            .env("FAKE_SIDECAR_HOLD_DOWNLOAD", "1")
            .env("FAKE_SIDECAR_DOWNLOAD_MARKER", &marker)
            .env_remove("PDS_SIDECAR_DIR")
            .env_remove("PDS_CACHE_CAP")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn pds-engine"),
    );
    let pid = child.child().id();
    let mut reader = connect(&socket);
    wait_started(&mut reader);
    assert!(is_fuse_mount(&root));

    // Trigger a real hydration read; the fake sidecar never completes it.
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    let target = root.join("hello.txt");
    let read = thread::spawn(move || {
        let _ = result_tx.send(fs::read(target));
    });
    let deadline = Instant::now() + WAIT;
    while !marker.exists() {
        assert!(
            Instant::now() < deadline,
            "the hydration download never started"
        );
        thread::sleep(Duration::from_millis(20));
    }

    let kill_at = Instant::now();
    unsafe {
        libc::kill(pid as i32, libc::SIGTERM);
    }
    let status = wait_exit(child.child());
    let elapsed = kill_at.elapsed();
    let mut child = child.take();
    let _ = child.wait();
    assert!(status.success(), "engine exit status: {status:?}");
    assert!(
        elapsed < Duration::from_secs(5),
        "SIGTERM during hydration exceeded the adapter window: {elapsed:?}"
    );

    // The blocked read must be released by shutdown, not left in the kernel.
    assert!(
        result_rx.recv_timeout(Duration::from_secs(5)).is_ok(),
        "a FUSE reader stayed blocked after SIGTERM"
    );
    let _ = read.join();

    let deadline = Instant::now() + WAIT;
    while is_fuse_mount(&root) {
        assert!(
            Instant::now() < deadline,
            "SIGTERM during hydration left the placeholder mount attached"
        );
        thread::sleep(Duration::from_millis(20));
    }
    assert!(!socket.exists(), "control socket must be removed");
}

/// Detaches a mount left behind by a deliberately killed engine even when the
/// test panics mid-way.
struct LazyMountCleanup(PathBuf);

impl Drop for LazyMountCleanup {
    fn drop(&mut self) {
        let _ = Command::new("fusermount3")
            .args(["-uz"])
            .arg(&self.0)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

#[test]
fn sigkill_leaves_a_stale_mount_that_the_next_engine_refuses() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP sigkill_leaves_a_stale_mount_that_the_next_engine_refuses: {reason}");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("root");
    let socket = dir.path().join("engine.sock");
    let socket2 = dir.path().join("engine2.sock");
    let sidecar = dir.path().join("fake-sidecar.js");
    let pid_file = dir.path().join("sidecar.pid");
    fs::create_dir_all(&root).expect("root");
    write_sidecar(&sidecar);
    let spawn = |socket: &Path, pid_file: Option<&Path>| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pds-engine"));
        command
            .arg("--root")
            .arg(&root)
            .arg("--socket")
            .arg(socket)
            .env("XDG_DATA_HOME", dir.path().join("data"))
            .env("XDG_RUNTIME_DIR", dir.path().join("runtime"))
            .env("HOME", dir.path().join("home"))
            .env("PDS_SYNC_MODE", "placeholders")
            .env("PDS_SIDECAR_CMD", &sidecar)
            .env_remove("PDS_SIDECAR_DIR")
            .env_remove("PDS_CACHE_CAP")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if let Some(pid_file) = pid_file {
            command.env("FAKE_SIDECAR_PID", pid_file);
        }
        ChildGuard::new(command.spawn().expect("spawn pds-engine"))
    };

    let mut first = spawn(&socket, Some(&pid_file));
    let first_pid = first.child().id();
    let mut reader = connect(&socket);
    wait_started(&mut reader);
    assert!(is_fuse_mount(&root));
    // The kernel keeps the mount attached after a SIGKILL; the next engine must
    // refuse it instead of syncing into a dead view.
    unsafe {
        libc::kill(first_pid as i32, libc::SIGKILL);
    }
    let _ = first.take().wait();
    assert!(
        is_fuse_mount(&root),
        "SIGKILL should leave the mount attached (stale)"
    );
    let _cleanup = LazyMountCleanup(root.clone());

    let mut second = spawn(&socket2, None);
    // The engine binds the control socket before the mountpoint preflight, so
    // the refusal is visible as MountUnavailable (+ Failed) rather than an
    // opaque stderr exit.
    let mut reader = connect(&socket2);
    send(&mut reader, r#"{"cmd":"Hello","protocol":1}"#);
    let snapshot = loop {
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .expect("read startup refusal snapshot");
        if let Ok(update) = serde_json::from_str::<Value>(line.trim())
            && update["update"] == "Snapshot"
        {
            break update;
        }
    };
    assert!(
        snapshot["lifecycle"]["mount_error"]
            .as_str()
            .unwrap_or_default()
            .contains("stale"),
        "preflight notice missing from snapshot: {snapshot}"
    );
    assert!(
        snapshot["lifecycle"]["fatal"]
            .as_str()
            .unwrap_or_default()
            .contains("stale"),
        "preflight failure missing from snapshot: {snapshot}"
    );
    let status = wait_exit(second.child());
    let mut second_child = second.take();
    let _ = second_child.wait();
    assert!(
        status.success(),
        "a preflight refusal reported over the socket must exit cleanly: {status:?}"
    );
    assert!(
        is_fuse_mount(&root),
        "the stale mount is left for the explicit cleanup step"
    );
    assert!(!socket2.exists(), "control socket must be removed");
}
