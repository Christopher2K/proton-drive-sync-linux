//! Process-level runtime tests.
//!
//! These spawn the real `pds-engine` binary against isolated roots, sockets,
//! XDG directories, and a scripted Node sidecar. They exercise the boundary the
//! native adapter sees: early socket bind, the `Hello`/`Snapshot` handshake,
//! command and signal shutdown, sidecar reaping, the per-root lock, and honest
//! failure when the sidecar cannot start.
//!
//! No production root, account, or session file is touched.

use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    os::unix::{fs::PermissionsExt, net::UnixStream},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

const UPDATE_TIMEOUT: Duration = Duration::from_secs(8);
const START_TIMEOUT: Duration = Duration::from_secs(8);

struct Fixture {
    dir: tempfile::TempDir,
    root: PathBuf,
    sidecar: PathBuf,
    pid_file: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let sidecar = dir.path().join("fake-sidecar.js");
        write_sidecar_script(&sidecar);
        Self {
            root: dir.path().join("root"),
            pid_file: dir.path().join("sidecar.pid"),
            sidecar,
            dir,
        }
    }

    fn socket(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn spawn(&self, socket: &Path, logged_in: bool, delay_ms: u64) -> ChildGuard {
        spawn_engine(
            self.dir.path(),
            &self.root,
            socket,
            &self.sidecar,
            logged_in,
            delay_ms,
            Some(&self.pid_file),
        )
    }

    fn spawn_with_sidecar_cmd(&self, socket: &Path, sidecar_cmd: &Path) -> ChildGuard {
        spawn_engine(
            self.dir.path(),
            &self.root,
            socket,
            sidecar_cmd,
            false,
            0,
            None,
        )
    }
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn child(&mut self) -> &mut Child {
        self.0.as_mut().expect("child present")
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn spawn_engine(
    dir: &Path,
    root: &Path,
    socket: &Path,
    sidecar_cmd: &Path,
    logged_in: bool,
    delay_ms: u64,
    pid_file: Option<&Path>,
) -> ChildGuard {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pds-engine"));
    command
        .arg("--root")
        .arg(root)
        .arg("--socket")
        .arg(socket)
        .env("XDG_DATA_HOME", dir.join("data"))
        .env("XDG_RUNTIME_DIR", dir.join("runtime"))
        .env("HOME", dir.join("home"))
        .env("PDS_SYNC_MODE", "mirror")
        .env("PDS_SIDECAR_CMD", sidecar_cmd)
        .env("FAKE_SIDECAR_LOGGED_IN", if logged_in { "1" } else { "0" })
        .env("FAKE_SIDECAR_DELAY_MS", delay_ms.to_string())
        .env_remove("PDS_SIDECAR_DIR")
        .env_remove("PDS_CACHE_CAP")
        .env_remove("PDS_SYNC_ROOT")
        .env_remove("PDS_ENGINE_GO_SOCK")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    if let Some(pid_file) = pid_file {
        command.env("FAKE_SIDECAR_PID", pid_file);
    }
    ChildGuard::new(command.spawn().expect("spawn pds-engine"))
}

fn write_sidecar_script(path: &Path) {
    let script = r#"#!/usr/bin/env node
const fs = require('fs');
const readline = require('readline');

const pidFile = process.env.FAKE_SIDECAR_PID;
if (pidFile) fs.writeFileSync(pidFile, String(process.pid));

const delay = Number(process.env.FAKE_SIDECAR_DELAY_MS || '0');
let loggedIn = process.env.FAKE_SIDECAR_LOGGED_IN === '1';
const email = 'test@example.com';

const send = (object) => process.stdout.write(JSON.stringify(object) + '\n');
const ok = (id, result = {}) => send({ jsonrpc: '2.0', id, result });

function handle(line) {
  let request;
  try { request = JSON.parse(line); } catch { return; }
  switch (request.method) {
    case 'auth.status':
      ok(request.id, { loggedIn, email: loggedIn ? email : null });
      break;
    case 'auth.loginFork':
      send({
        jsonrpc: '2.0',
        method: 'auth.signInUrl',
        params: {
          url: 'https://account.example/login',
          userCode: 'TEST-CODE',
        },
      });
      loggedIn = true;
      ok(request.id, { email });
      break;
    case 'auth.logout':
      loggedIn = false;
      ok(request.id, {});
      break;
    default:
      ok(request.id, {});
  }
}

const lines = readline.createInterface({ input: process.stdin });
lines.on('line', handle);
lines.on('close', () => process.exit(0));

if (delay > 0) {
  // Keep the engine waiting for auth while the control socket is already up.
  lines.pause();
  setTimeout(() => lines.resume(), delay);
}
"#;
    fs::write(path, script).expect("write fake sidecar");
    let mut permissions = fs::metadata(path)
        .expect("fake sidecar metadata")
        .permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(path, permissions).expect("chmod fake sidecar");
}

fn wait_for_socket(path: &Path, wait: Duration) {
    let deadline = Instant::now() + wait;
    while Instant::now() < deadline {
        if path.exists() {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("socket {} never appeared", path.display());
}

fn wait_for_path(path: &Path, wait: Duration) {
    let deadline = Instant::now() + wait;
    while Instant::now() < deadline {
        if path.exists() {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("{} never appeared", path.display());
}

fn connect(path: &Path) -> UnixStream {
    let deadline = Instant::now() + START_TIMEOUT;
    loop {
        match UnixStream::connect(path) {
            Ok(stream) => {
                stream
                    .set_read_timeout(Some(UPDATE_TIMEOUT))
                    .expect("read timeout");
                return stream;
            }
            Err(_) if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(20));
            }
            Err(error) => panic!("connect {}: {error}", path.display()),
        }
    }
}

fn send(stream: &mut UnixStream, line: &str) {
    stream.write_all(line.as_bytes()).expect("write command");
    stream.write_all(b"\n").expect("write newline");
    stream.flush().expect("flush command");
}

fn next_update(reader: &mut BufReader<UnixStream>) -> Option<Value> {
    let mut buffer = String::new();
    let read = reader.read_line(&mut buffer).ok()?;
    if read == 0 {
        return None;
    }
    serde_json::from_str(buffer.trim()).ok()
}

fn wait_for_update(reader: &mut BufReader<UnixStream>, name: &str) -> Value {
    let deadline = Instant::now() + UPDATE_TIMEOUT;
    while Instant::now() < deadline {
        let Some(update) = next_update(reader) else {
            continue;
        };
        if update["update"].as_str() == Some(name) {
            return update;
        }
    }
    panic!("timed out waiting for {name}");
}

fn wait_exit(child: &mut Child, wait: Duration) -> ExitStatus {
    let deadline = Instant::now() + wait;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return status;
        }
        if Instant::now() >= deadline {
            panic!("engine did not exit within {wait:?}");
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn sidecar_alive(pid: u32) -> bool {
    Path::new(&format!("/proc/{pid}")).exists()
}

fn read_pid(path: &Path) -> u32 {
    wait_for_path(path, START_TIMEOUT);
    fs::read_to_string(path)
        .expect("read sidecar pid")
        .trim()
        .parse()
        .expect("sidecar pid")
}

fn shutdown(stream: &mut UnixStream, reader: &mut BufReader<UnixStream>) {
    let mut writer = stream.try_clone().expect("clone socket");
    send(&mut writer, r#"{"cmd":"Shutdown"}"#);
    wait_for_update(reader, "Exited");
}

/// The handshake the native supervisor performs: connect, `Hello`, receive a
/// protocol-v1 `Snapshot`, then shut down and prove the socket and sidecar are
/// gone.
#[test]
fn pds_native_style_handshake_and_clean_shutdown() {
    let fixture = Fixture::new();
    let socket = fixture.socket("engine.sock");
    let mut engine = fixture.spawn(&socket, true, 0);
    wait_for_socket(&socket, START_TIMEOUT);

    let mut stream = connect(&socket);
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    send(&mut stream, r#"{"cmd":"Hello","protocol":1}"#);
    let snapshot = wait_for_update(&mut reader, "Snapshot");

    assert_eq!(snapshot["update"], "Snapshot");
    assert_eq!(snapshot["protocol"], 1);
    assert!(
        !snapshot["instance"].as_str().unwrap_or_default().is_empty(),
        "Snapshot must carry a process instance"
    );
    assert!(
        snapshot["seq"]
            .as_str()
            .unwrap_or_default()
            .parse::<u64>()
            .is_ok(),
        "Snapshot seq must be a decimal string"
    );
    assert!(
        matches!(
            snapshot["phase"].as_str(),
            Some("starting" | "login" | "running" | "failed" | "stopped")
        ),
        "unexpected phase: {snapshot}"
    );

    let pid = read_pid(&fixture.pid_file);
    shutdown(&mut stream, &mut reader);
    let status = wait_exit(engine.child(), Duration::from_secs(10));
    assert!(status.success(), "engine exit status: {status:?}");

    assert!(!socket.exists(), "control socket must be removed");
    // The sidecar may take a moment to exit after its client closes stdin.
    let deadline = Instant::now() + Duration::from_secs(5);
    while sidecar_alive(pid) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        !sidecar_alive(pid),
        "sidecar process {pid} survived shutdown"
    );
    drop(engine);
}

#[test]
fn socket_answers_hello_while_the_sidecar_is_unresponsive() {
    let fixture = Fixture::new();
    let socket = fixture.socket("engine.sock");
    let started = Instant::now();
    let mut engine = fixture.spawn(&socket, false, 2_000);
    wait_for_socket(&socket, Duration::from_secs(2));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "control socket should bind before sidecar work finishes"
    );

    let mut stream = connect(&socket);
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    send(&mut stream, r#"{"cmd":"Hello","protocol":1}"#);
    let snapshot = wait_for_update(&mut reader, "Snapshot");
    assert_eq!(snapshot["phase"], "starting");
    assert!(
        snapshot["auth"]["state"] == "unknown" || snapshot["auth"]["state"] == "signed_out",
        "auth should not be invented before status: {snapshot}"
    );

    shutdown(&mut stream, &mut reader);
    let status = wait_exit(engine.child(), Duration::from_secs(10));
    assert!(status.success(), "engine exit status: {status:?}");
    assert!(!socket.exists());
    drop(engine);
}

#[test]
fn missing_sidecar_is_a_loud_startup_failure() {
    let fixture = Fixture::new();
    let socket = fixture.socket("engine.sock");
    let missing = fixture.dir.path().join("does-not-exist");
    let mut engine = fixture.spawn_with_sidecar_cmd(&socket, &missing);

    let status = wait_exit(engine.child(), Duration::from_secs(10));
    assert!(
        !status.success(),
        "engine must fail when the sidecar is unavailable"
    );
    let mut stderr = String::new();
    engine
        .child()
        .stderr
        .as_mut()
        .expect("stderr")
        .read_to_string(&mut stderr)
        .expect("read stderr");
    assert!(
        stderr.contains("spawn") || stderr.contains("sidecar"),
        "stderr should explain the sidecar failure: {stderr}"
    );
    assert!(!socket.exists(), "failed startup must not leave a socket");
    drop(engine);
}

#[test]
fn root_lock_rejects_a_second_engine_and_releases_on_shutdown() {
    let fixture = Fixture::new();
    let socket_one = fixture.socket("engine-one.sock");
    let socket_two = fixture.socket("engine-two.sock");

    let mut first = fixture.spawn(&socket_one, false, 0);
    wait_for_socket(&socket_one, START_TIMEOUT);

    let mut second = fixture.spawn_with_sidecar_cmd(&socket_two, &fixture.sidecar);
    let second_status = wait_exit(second.child(), Duration::from_secs(10));
    assert!(
        !second_status.success(),
        "a second engine for the same root must be refused"
    );
    let mut stderr = String::new();
    second
        .child()
        .stderr
        .as_mut()
        .expect("stderr")
        .read_to_string(&mut stderr)
        .expect("read stderr");
    assert!(
        stderr.contains("already in use"),
        "stderr should name the root lock: {stderr}"
    );
    assert!(
        !socket_two.exists(),
        "refused engine must not leave a socket"
    );

    let mut stream = connect(&socket_one);
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    shutdown(&mut stream, &mut reader);
    let first_status = wait_exit(first.child(), Duration::from_secs(10));
    assert!(
        first_status.success(),
        "first engine exit: {first_status:?}"
    );

    // The lock is released once the process is gone.
    let mut third = fixture.spawn_with_sidecar_cmd(&socket_two, &fixture.sidecar);
    wait_for_socket(&socket_two, START_TIMEOUT);
    let mut stream = connect(&socket_two);
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    shutdown(&mut stream, &mut reader);
    let third_status = wait_exit(third.child(), Duration::from_secs(10));
    assert!(
        third_status.success(),
        "third engine exit: {third_status:?}"
    );
    drop((first, second, third));
}

#[test]
fn sigterm_cancels_the_runtime_and_reaps_the_sidecar() {
    let fixture = Fixture::new();
    let socket = fixture.socket("engine.sock");
    let mut engine = fixture.spawn(&socket, true, 0);
    wait_for_socket(&socket, START_TIMEOUT);

    let mut stream = connect(&socket);
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    send(&mut stream, r#"{"cmd":"Hello","protocol":1}"#);
    let _ = wait_for_update(&mut reader, "Snapshot");
    let pid = read_pid(&fixture.pid_file);

    let engine_pid = engine.child().id();
    let status = Command::new("kill")
        .arg("-TERM")
        .arg(engine_pid.to_string())
        .status()
        .expect("send SIGTERM");
    assert!(status.success(), "kill -TERM failed");

    wait_for_update(&mut reader, "Exited");
    let exit = wait_exit(engine.child(), Duration::from_secs(10));
    assert!(exit.success(), "SIGTERM exit status: {exit:?}");
    assert!(!socket.exists(), "SIGTERM must remove the control socket");

    let deadline = Instant::now() + Duration::from_secs(5);
    while sidecar_alive(pid) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(!sidecar_alive(pid), "sidecar {pid} survived SIGTERM");
    drop(engine);
}

fn write_mirror_sidecar_script(path: &Path) {
    let script = r#"#!/usr/bin/env node
const fs = require('fs');
const readline = require('readline');
const crypto = require('crypto');

const send = (object) => process.stdout.write(JSON.stringify(object) + '\n');
const ok = (id, result = {}) => send({ jsonrpc: '2.0', id, result });
const notify = (method, params) => send({ jsonrpc: '2.0', method, params });
const sha1 = (text) => crypto.createHash('sha1').update(text).digest('hex');
const hangEventsStop = process.env.FAKE_SIDECAR_HANG_EVENTS_STOP === '1';
const delay = Number(process.env.FAKE_SIDECAR_DELAY_MS || '0');
const pidFile = process.env.FAKE_SIDECAR_PID;
if (pidFile) fs.writeFileSync(pidFile, String(process.pid));

let nextNode = 500;
let nextTransfer = 1;
const nodes = {
  root: { uid: 'root', parentUid: null, name: '', type: 'folder', size: null, mtime: 1700000000, sha1: null },
  hello: { uid: 'node-hello', parentUid: 'root', name: 'hello.txt', type: 'file', size: 11, mtime: 1700000000, sha1: sha1('hello drive'), content: 'hello drive' },
};
let remoteEmitted = false;

const publicNode = (node) => ({
  uid: node.uid, parentUid: node.parentUid, name: node.name, type: node.type,
  size: node.size, mtime: node.mtime, sha1: node.sha1, treeEventScopeId: 'scope-mirror',
});

function findUid(uid) {
  return Object.values(nodes).find((node) => node.uid === uid);
}

function children(parentUid) {
  return Object.values(nodes).filter((node) => node.parentUid === parentUid);
}

function handle(line) {
  let request;
  try { request = JSON.parse(line); } catch { return; }
  if (request.id === undefined) return;
  const id = request.id;
  const params = request.params || {};
  switch (request.method) {
    case 'auth.status':
      ok(id, { loggedIn: true, email: 'mirror@example.invalid' });
      break;
    case 'auth.logout':
      ok(id, {});
      break;
    case 'drive.getRoot': {
      const root = nodes.root;
      ok(id, publicNode(root));
      break;
    }
    case 'drive.listChildren': {
      ok(id, { nodes: children(params.parentUid).map(publicNode) });
      break;
    }
    case 'drive.getNode': {
      const node = findUid(params.uid);
      if (!node) send({ jsonrpc: '2.0', id, error: { code: -32602, message: 'no such node' } });
      else ok(id, publicNode(node));
      break;
    }
    case 'drive.getAvailableName':
      ok(id, { name: params.name });
      break;
    case 'drive.createFolder': {
      const node = { uid: 'node-folder-' + (++nextNode), parentUid: params.parentUid, name: params.name, type: 'folder', size: null, mtime: 1700000000, sha1: null };
      nodes[node.uid] = node;
      ok(id, publicNode(node));
      break;
    }
    case 'drive.rename': {
      const node = findUid(params.nodeUid);
      if (node) node.name = params.newName;
      ok(id, { node: node ? publicNode(node) : null });
      break;
    }
    case 'drive.move': {
      const node = findUid(params.nodeUid);
      if (node) node.parentUid = params.newParentUid;
      ok(id, { results: [{ uid: params.nodeUid, ok: Boolean(node) }] });
      break;
    }
    case 'drive.trash': {
      const results = (params.uids || []).map((uid) => {
        const node = findUid(uid);
        if (node) node.trashed = true;
        return { uid, ok: Boolean(node), error: node ? null : 'no such node' };
      });
      ok(id, { results });
      break;
    }
    case 'drive.upload': {
      const transferId = 'upload-' + (nextTransfer++);
      const content = fs.existsSync(params.path) ? fs.readFileSync(params.path, 'utf8') : '';
      let node = params.nodeUid ? findUid(params.nodeUid) : null;
      if (!node) {
        node = { uid: 'node-upload-' + (++nextNode), parentUid: params.parentUid, name: params.name, type: 'file', trashed: false };
        nodes[node.uid] = node;
      }
      node.content = content;
      node.size = content.length;
      node.sha1 = sha1(content);
      node.mtime = params.mtime || 1700000000;
      ok(id, { transferId });
      notify('transfer.done', { transferId, nodeUid: node.uid, nodeRevisionUid: node.uid + '-rev-1' });
      break;
    }
    case 'drive.download': {
      const transferId = 'download-' + (nextTransfer++);
      const node = findUid(params.nodeUid);
      if (!node) {
        ok(id, { transferId });
        notify('transfer.error', { transferId, code: 1099, message: 'no such node', retryable: false });
        break;
      }
      fs.mkdirSync(require('path').dirname(params.path), { recursive: true });
      fs.writeFileSync(params.path, node.content || '');
      ok(id, { transferId });
      notify('transfer.done', { transferId });
      break;
    }
    case 'drive.events.start':
      ok(id, {});
      notify('drive.event', { scopeId: 'scope-mirror', eventId: 'evt-fast', type: 'fast_forward' });
      if (!remoteEmitted) {
        remoteEmitted = true;
        setTimeout(() => {
          const node = { uid: 'node-remote', parentUid: 'root', name: 'remote.txt', type: 'file', size: 11, mtime: 1700000000, sha1: sha1('remote body'), content: 'remote body' };
          nodes[node.uid] = node;
          notify('drive.event', { scopeId: 'scope-mirror', eventId: 'evt-remote', type: 'node_created', nodeUid: node.uid, parentNodeUid: 'root' });
        }, 300);
      }
      break;
    case 'drive.events.stop':
      if (hangEventsStop) break; // never answer; shutdown must stay bounded
      ok(id, {});
      break;
    case 'transfer.pause':
    case 'transfer.resume':
    case 'transfer.cancel':
      ok(id, {});
      break;
    default:
      send({ jsonrpc: '2.0', id, error: { code: -32601, message: 'method not found' } });
  }
}

const lines = readline.createInterface({ input: process.stdin });
lines.on('line', handle);
lines.on('close', () => process.exit(0));

if (delay > 0) {
  // Keep the engine at the auth gate while the control socket is already up.
  lines.pause();
  setTimeout(() => lines.resume(), delay);
}
"#;
    fs::write(path, script).expect("write mirror sidecar");
    let mut permissions = fs::metadata(path)
        .expect("mirror sidecar metadata")
        .permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(path, permissions).expect("chmod mirror sidecar");
}

fn status_count(update: &Value, key: &str) -> i64 {
    update[key]
        .as_i64()
        .or_else(|| update[key].as_str().and_then(|raw| raw.parse().ok()))
        .unwrap_or(0)
}

#[test]
fn hung_events_stop_does_not_delay_shutdown_past_the_adapter_window() {
    let fixture = Fixture::new();
    let script = fixture.dir.path().join("mirror-sidecar.js");
    write_mirror_sidecar_script(&script);
    let socket = fixture.socket("hung-events-stop.sock");
    let mut engine = spawn_engine(
        fixture.dir.path(),
        &fixture.root,
        &socket,
        &script,
        true,
        0,
        Some(&fixture.pid_file),
    );
    wait_for_socket(&socket, START_TIMEOUT);

    let mut stream = connect(&socket);
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    send(&mut stream, r#"{"cmd":"Hello","protocol":1}"#);
    let _ = wait_for_update(&mut reader, "Snapshot");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(Instant::now() < deadline, "engine never started");
        let Some(update) = next_update(&mut reader) else {
            continue;
        };
        if update["update"] == "EngineStarted" {
            break;
        }
    }
    let sidecar_pid = read_pid(&fixture.pid_file);

    let started = Instant::now();
    send(&mut stream, r#"{"cmd":"Shutdown"}"#);
    wait_for_update(&mut reader, "Exited");
    let elapsed = started.elapsed();
    let status = wait_exit(engine.child(), Duration::from_secs(10));
    assert!(status.success(), "engine exit status: {status:?}");
    assert!(
        elapsed < Duration::from_secs(5),
        "a hung drive.events.stop kept shutdown past the adapter window: {elapsed:?}"
    );
    assert!(!socket.exists(), "control socket must be removed");

    let deadline = Instant::now() + Duration::from_secs(5);
    while sidecar_alive(sidecar_pid) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        !sidecar_alive(sidecar_pid),
        "sidecar process {sidecar_pid} survived shutdown"
    );
    drop(engine);
}

#[test]
fn legacy_db_adoption_emits_layout_migrated_once_before_engine_started() {
    let fixture = Fixture::new();
    let script = fixture.dir.path().join("legacy-sidecar.js");
    write_mirror_sidecar_script(&script);

    // A fresh mirror launch keeps its DB in `<root>/.pds/state.db`; this first
    // process is only a fixture builder for a legacy in-root DB.
    let first_socket = fixture.socket("legacy-builder.sock");
    let mut first = spawn_engine(
        fixture.dir.path(),
        &fixture.root,
        &first_socket,
        &script,
        true,
        0,
        Some(&fixture.pid_file),
    );
    wait_for_socket(&first_socket, START_TIMEOUT);
    let mut first_stream = connect(&first_socket);
    let mut first_reader = BufReader::new(first_stream.try_clone().expect("clone"));
    send(&mut first_stream, r#"{"cmd":"Hello","protocol":1}"#);
    let _ = wait_for_update(&mut first_reader, "Snapshot");
    wait_for_update(&mut first_reader, "EngineStarted");
    shutdown(&mut first_stream, &mut first_reader);
    let status = wait_exit(first.child(), Duration::from_secs(10));
    assert!(status.success(), "builder engine exit: {status:?}");
    let legacy_db = fixture.root.join(".pds").join("state.db");
    assert!(
        legacy_db.is_file(),
        "fresh mirror launch did not create the legacy fixture DB at {}",
        legacy_db.display()
    );

    // Delay the scripted sidecar so the control client is connected before
    // auth/layout notices start. The adoption must be visible on the wire in
    // the same order as Go: LayoutMigrated, then EngineStarted.
    let socket = fixture.socket("legacy-adopted.sock");
    let mut engine = spawn_engine(
        fixture.dir.path(),
        &fixture.root,
        &socket,
        &script,
        true,
        500,
        None,
    );
    wait_for_socket(&socket, START_TIMEOUT);
    let mut stream = connect(&socket);
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    send(&mut stream, r#"{"cmd":"Hello","protocol":1}"#);

    let mut saw_snapshot = false;
    let mut layout_notices = 0;
    let mut layout_before_started = false;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(Instant::now() < deadline, "engine never started");
        let Some(update) = next_update(&mut reader) else {
            continue;
        };
        match update["update"].as_str() {
            Some("Snapshot") => saw_snapshot = true,
            Some("LayoutMigrated") => {
                layout_notices += 1;
                layout_before_started = true;
            }
            Some("EngineStarted") => break,
            _ => {}
        }
    }
    assert!(saw_snapshot, "Hello did not receive a Snapshot");
    assert_eq!(
        layout_notices, 1,
        "the adopted legacy DB must emit exactly one LayoutMigrated"
    );
    assert!(
        layout_before_started,
        "LayoutMigrated must precede EngineStarted"
    );

    // The Snapshot lifecycle projection must reflect the notice.
    send(&mut stream, r#"{"cmd":"Hello","protocol":1}"#);
    let snapshot = wait_for_update(&mut reader, "Snapshot");
    assert_eq!(
        snapshot["lifecycle"]["layout_migrated"], true,
        "Snapshot did not project the layout migration: {snapshot}"
    );

    // Force a later session through sign-out (the fixture sidecar reports the
    // account still signed in, so the runtime re-enters a second session). No
    // new adoption occurred, so it must not emit another LayoutMigrated.
    send(&mut stream, r#"{"cmd":"SignOut"}"#);
    wait_for_update(&mut reader, "SignedOut");
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut later_notices = 0;
    loop {
        assert!(Instant::now() < deadline, "re-login engine never started");
        let Some(update) = next_update(&mut reader) else {
            continue;
        };
        match update["update"].as_str() {
            Some("LayoutMigrated") => later_notices += 1,
            Some("EngineStarted") => break,
            _ => {}
        }
    }
    assert_eq!(
        later_notices, 0,
        "a later session re-emitted LayoutMigrated without a new adoption"
    );

    shutdown(&mut stream, &mut reader);
    let status = wait_exit(engine.child(), Duration::from_secs(10));
    assert!(status.success(), "engine exit status: {status:?}");
    assert!(!socket.exists(), "control socket must be removed");
    assert!(
        !legacy_db.exists(),
        "adoption must remove the legacy in-root DB"
    );
    drop((first, engine));
}

#[test]
fn mirror_engine_uploads_local_and_applies_remote_events() {
    let fixture = Fixture::new();
    let script = fixture.dir.path().join("mirror-sidecar.js");
    write_mirror_sidecar_script(&script);
    let socket = fixture.socket("mirror.sock");
    let mut engine = spawn_engine(
        fixture.dir.path(),
        &fixture.root,
        &socket,
        &script,
        true,
        0,
        None,
    );
    wait_for_socket(&socket, START_TIMEOUT);

    let mut stream = connect(&socket);
    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    send(&mut stream, r#"{"cmd":"Hello","protocol":1}"#);
    let _snapshot = wait_for_update(&mut reader, "Snapshot");

    // Wait for the initial sync to materialize hello.txt and start syncing.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(Instant::now() < deadline, "engine never started");
        let Some(update) = next_update(&mut reader) else {
            continue;
        };
        if update["update"] == "Status" && status_count(&update, "synced_nodes") >= 2 {
            break;
        }
    }
    assert!(fixture.root.join("hello.txt").is_file());

    // Local create -> actor-safe upload.
    fs::write(fixture.root.join("local.txt"), "uploaded locally").expect("write local");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(Instant::now() < deadline, "local upload never completed");
        let Some(update) = next_update(&mut reader) else {
            continue;
        };
        if update["update"] == "Status" && status_count(&update, "synced_nodes") >= 3 {
            break;
        }
    }

    // Remote event -> download through the transfer state machine.
    let deadline = Instant::now() + Duration::from_secs(20);
    while !fixture.root.join("remote.txt").is_file() {
        assert!(Instant::now() < deadline, "remote event never downloaded");
        thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        fs::read_to_string(fixture.root.join("remote.txt")).unwrap(),
        "remote body"
    );

    shutdown(&mut stream, &mut reader);
    let status = wait_exit(engine.child(), Duration::from_secs(10));
    assert!(status.success(), "engine exit status: {status:?}");
    assert!(!socket.exists(), "control socket must be removed");
}
