//! Real-kernel FUSE battery for the placeholder session path.
//!
//! Each test mounts the production [`PdsFs`] over an isolated native-disk
//! directory and drives it with the real actor, real [`Store`], and the
//! deterministic mock sidecar. Tests skip only when the host has no
//! `/dev/fuse` or runnable `fusermount3`, and the skip reason is printed.
//!
//! Covered: mount/unmount and live/free states, on-demand hydration, revision
//! and write-through uploads, `O_TRUNC`, `O_APPEND`, offset writes, `mmap`,
//! truncate-grow, rename-over-open, unlink-while-open, `statfs`, and special
//! file refusal.

#![cfg(test)]

use std::{
    collections::VecDeque,
    fs::OpenOptions,
    io::Write,
    os::unix::{fs::FileExt, io::AsRawFd},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::sync::{Notify, mpsc, watch};

use crate::{
    engine::{
        Engine, EngineConfig, Handle, Inputs, StoreWake,
        bootstrap::ActivityRecord,
        integration::{
            BootstrapSeams, MirrorActions, MirrorProjection, MirrorWorkflows, NotificationHub,
            SidecarGateway, build_local_engine,
        },
        watcher::LocalBatch,
    },
    layout::SyncMode,
    sidecar::mock::{Mock, MockHandle},
    state::{StateDb, SyncState},
    store::Store,
    vfs::{self, MountHandle, MountOptions, PdsFs},
};

const WAIT: Duration = Duration::from_secs(20);

fn fuse_reason() -> Option<String> {
    vfs::mount::fuse_environment_reason()
}

/// Holds terminal transfer notifications so a test can observe the engine in
/// the middle of a real (delayed) transfer.
#[derive(Clone)]
struct TransferGate {
    holding: watch::Sender<bool>,
}

impl TransferGate {
    fn new() -> Self {
        Self {
            holding: watch::channel(false).0,
        }
    }

    fn hold(&self) {
        self.holding.send_replace(true);
    }

    fn release(&self) {
        self.holding.send_replace(false);
    }

    async fn wait_if_held(&self, notification: &crate::sidecar::Notification) {
        if !matches!(
            notification,
            crate::sidecar::Notification::TransferDone { .. }
                | crate::sidecar::Notification::TransferError { .. }
        ) {
            return;
        }
        let mut holding = self.holding.subscribe();
        loop {
            let held = *holding.borrow_and_update();
            if !held {
                return;
            }
            if holding.changed().await.is_err() {
                return;
            }
        }
    }
}

struct Rig {
    _dir: tempfile::TempDir,
    mountpoint: PathBuf,
    backing: PathBuf,
    db: StateDb,
    store: Arc<Store>,
    mock: MockHandle,
    handle: Handle,
    gate: TransferGate,
    actor: tokio::task::JoinHandle<crate::engine::Exit>,
    forward: tokio::task::JoinHandle<()>,
    mount: Option<MountHandle>,
}

impl Rig {
    async fn start(seed: &[(&str, &[u8])]) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("pds-kernel-")
            .tempdir()
            .expect("tempdir");
        let root = dir.path().join("root");
        let mountpoint = dir.path().join("mnt");
        std::fs::create_dir_all(&root).expect("root");
        std::fs::create_dir_all(&mountpoint).expect("mountpoint");
        vfs::ensure_placeholder_mountpoint(&mountpoint, Duration::from_millis(200))
            .expect("clean mountpoint");

        let mock = Mock::new();
        let (client, notifications, mock_handle) = mock.connect().await;
        for (name, content) in seed {
            mock_handle.remote_create_file("root", name, content);
        }
        let db = StateDb::open(dir.path().join("state.db")).expect("db");
        let backing = dir.path().join("backing");
        std::fs::create_dir_all(&backing).expect("backing");
        let store = Arc::new(Store::new());
        let hub = NotificationHub::new(notifications);
        let gateway = SidecarGateway::new(client.clone(), backing.clone(), db.clone());
        let manual = Arc::new(Mutex::new(VecDeque::new()));
        let seams = BootstrapSeams::new(
            client.clone(),
            Arc::clone(&hub),
            db.clone(),
            backing.clone(),
        );
        let actions = Box::new(MirrorActions::new(Arc::clone(&manual)));
        let local = build_local_engine(
            client.clone(),
            db.clone(),
            root.clone(),
            SyncMode::Placeholders,
            Some(backing.clone()),
            false,
            None,
            seams,
            actions,
        );
        let projection = Arc::new(MirrorProjection::default());
        let sink = Arc::new(Mutex::new(Vec::<ActivityRecord>::new()));
        let notify = Arc::new(Notify::new());
        let mut workflows = MirrorWorkflows::new(
            local,
            db.clone(),
            Arc::clone(&store),
            gateway,
            projection,
            sink,
            notify,
            manual,
        )
        .enable_placeholders(backing.clone(), None);
        workflows.bootstrap().await.expect("bootstrap");
        let (watcher_rx, _activity) = (workflows.take_watcher_receiver(), workflows.activity());

        let (notification_tx, notification_rx) = mpsc::channel(64);
        let (stream, backlog) = hub.take().await;
        let forward_cancel = crate::sidecar::Cancellation::new();
        let transfer_gate = TransferGate::new();
        let forward = {
            let forward_cancel = forward_cancel.clone();
            let gate = transfer_gate.clone();
            tokio::spawn(async move {
                let Some(mut stream) = stream else {
                    return;
                };
                for notification in backlog {
                    if notification_tx.send(notification).await.is_err() {
                        return;
                    }
                }
                loop {
                    tokio::select! {
                        biased;
                        _ = forward_cancel.cancelled() => return,
                        notification = stream.recv() => match notification {
                            Some(notification) => {
                                gate.wait_if_held(&notification).await;
                                if notification_tx.send(notification).await.is_err() {
                                    return;
                                }
                            }
                            None => return,
                        }
                    }
                }
            })
        };

        let config = EngineConfig {
            command_capacity: crate::engine::DEFAULT_COMMAND_CAPACITY,
            reply_timeout: Duration::from_secs(30),
            cache_cap: None,
        };
        let (engine, handle, gate) = Engine::new(
            workflows,
            Inputs::<LocalBatch>::new(notification_rx, watcher_rx)
                .with_store_wake(StoreWake::from_notifier(store.notifier())),
            config,
        );
        gate.mark_ready();
        let actor = tokio::spawn(engine.run());

        // Snapshot must exist before the mount goes up (production ordering).
        wait_until("initial snapshot", || {
            store.snapshot().by_path.contains_key("hello.txt")
        })
        .await;
        let filesystem = PdsFs::new(
            Arc::clone(&store),
            dir.path().join("proxy"),
            backing.clone(),
        )
        .with_hydrate_timing(Duration::from_secs(5), Duration::from_millis(20));
        let mount =
            vfs::mount(filesystem, &mountpoint, &MountOptions::default()).expect("kernel mount");

        Self {
            _dir: dir,
            mountpoint,
            backing,
            db,
            store,
            mock: mock_handle,
            handle,
            gate: transfer_gate,
            actor,
            forward,
            mount: Some(mount),
        }
    }

    fn mnt(&self, rel: &str) -> PathBuf {
        self.mountpoint.join(rel)
    }

    fn backing_path(&self, rel: &str) -> PathBuf {
        self.backing.join(rel)
    }

    async fn wait_row(&self, rel: &str, predicate: impl Fn(&crate::state::NodeRow) -> bool) {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            if let Ok(Some(row)) = self.db.node_by_path(rel)
                && predicate(&row)
            {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "row {rel} did not reach the expected state"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn shutdown(mut self) {
        let _ = self.handle.shutdown().await;
        let _ = tokio::time::timeout(Duration::from_secs(10), &mut self.actor).await;
        self.forward.abort();
        if let Some(mount) = self.mount.take() {
            // A session that already detached can still report
            // ECONNABORTED/EBUSY from umount_and_join under heavy parallel
            // load (the kernel may also be finishing the last request). Only
            // fail when a mount is actually left behind.
            let mountpoint = self.mountpoint.clone();
            if let Err(error) = mount.unmount() {
                match vfs::mountpoint_state(&mountpoint, Duration::from_millis(500)) {
                    vfs::MountState::Free => {
                        eprintln!("unmount was already complete despite: {error}");
                    }
                    state => panic!("unmount failed: {error}; mount state {state:?}"),
                }
            }
        }
    }
}

async fn wait_until(what: &str, mut predicate: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if predicate() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Waits until the mock remote has `rel` under the root with `expected`
/// content, returning its node UID.
async fn wait_mock_content(rig: &Rig, rel: &str, expected: &[u8]) -> String {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if let Some(uid) = rig.mock.find_uid("root", rel)
            && rig.mock.file_content(&uid).as_deref() == Some(expected)
        {
            return uid;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{rel} never converged remotely to {expected:?}: {:?}",
            rig.mock.child_names("root")
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mount_serves_placeholders_and_hydrates_on_open() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP mount_serves_placeholders_and_hydrates_on_open: {reason}");
        return;
    }
    run_mount_hydration().await;
}

async fn run_mount_hydration() {
    let rig = Rig::start(&[]).await;
    assert_eq!(
        vfs::mountpoint_state(&rig.mountpoint, Duration::from_millis(200)),
        vfs::MountState::Live {
            mountpoint: std::fs::canonicalize(&rig.mountpoint).unwrap(),
            fstype: "fuse.pds".to_owned(),
        }
    );
    let before = rig.store.snapshot();
    assert!(!before.by_path["hello.txt"].content_ready);
    assert!(!rig.backing_path("hello.txt").exists());

    assert_eq!(
        std::fs::read(rig.mnt("hello.txt")).expect("hydrated read"),
        b"hello drive"
    );
    assert_eq!(
        std::fs::read(rig.backing_path("hello.txt")).expect("backing"),
        b"hello drive"
    );
    assert!(rig.store.snapshot().by_path["hello.txt"].content_ready);

    let mountpoint = rig.mountpoint.clone();
    rig.shutdown().await;
    assert_eq!(
        vfs::mountpoint_state(&mountpoint, Duration::from_millis(200)),
        vfs::MountState::Free
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_through_create_and_revision_preserve_node_identity() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP write_through_create_and_revision_preserve_node_identity: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    std::fs::write(rig.mnt("fresh.txt"), b"fresh bytes").expect("create");
    let fresh_uid = {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            if let Some(uid) = rig.mock.find_uid("root", "fresh.txt")
                && rig.mock.file_content(&uid).as_deref() == Some(&b"fresh bytes"[..])
            {
                break uid;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "write-through create never uploaded"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    rig.wait_row("fresh.txt", |row| row.sync_state == SyncState::Synced)
        .await;

    std::fs::write(rig.mnt("hello.txt"), b"v2 revision").expect("revision");
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if rig.mock.file_content("node-hello").as_deref() == Some(&b"v2 revision"[..]) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "revision write never uploaded"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        rig.mock.find_uid("root", "hello.txt").as_deref(),
        Some("node-hello")
    );
    assert_eq!(rig.mock.find_uid("root", "fresh.txt"), Some(fresh_uid));
    assert_eq!(
        rig.mock
            .child_names("root")
            .iter()
            .filter(|name| name.as_str() == "hello.txt")
            .count(),
        1
    );
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn o_trunc_rewrite_is_a_single_revision() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP o_trunc_rewrite_is_a_single_revision: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    // Hydrate first so the revision handle opens the backing file.
    assert_eq!(std::fs::read(rig.mnt("hello.txt")).unwrap(), b"hello drive");
    let uploads_before = rig.mock.uploaded_names().len();
    let mut file = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(rig.mnt("hello.txt"))
        .expect("O_TRUNC open");
    file.write_all(b"short").expect("write");
    drop(file);
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if rig.mock.file_content("node-hello").as_deref() == Some(&b"short"[..]) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "O_TRUNC rewrite never uploaded"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        rig.mock.uploaded_names().len() - uploads_before,
        1,
        "O_TRUNC => write => close must upload exactly one revision"
    );
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn append_and_offset_writes_land_on_the_same_node() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP append_and_offset_writes_land_on_the_same_node: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    let mut file = OpenOptions::new()
        .append(true)
        .open(rig.mnt("hello.txt"))
        .expect("append open");
    file.write_all(b" tail").expect("append write");
    drop(file);

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(rig.mnt("hello.txt"))
        .expect("rw open");
    file.write_at(b"H", 0).expect("pwrite");
    drop(file);

    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let expected = b"Hello drive tail";
        if rig.mock.file_content("node-hello").as_deref() == Some(&expected[..]) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "append/pwrite content did not converge: {:?}",
            rig.mock.file_content("node-hello")
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mmap_reads_hydrated_content() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP mmap_reads_hydrated_content: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    let file = std::fs::File::open(rig.mnt("hello.txt")).expect("open");
    let len = file.metadata().unwrap().len() as usize;
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            file.as_raw_fd(),
            0,
        )
    };
    assert_ne!(ptr, libc::MAP_FAILED, "mmap failed");
    let bytes = unsafe { std::slice::from_raw_parts(ptr as *const u8, len).to_vec() };
    unsafe {
        libc::munmap(ptr, len);
    }
    drop(file);
    assert_eq!(bytes, b"hello drive");
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn truncate_grow_extends_and_uploads_zeros() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP truncate_grow_extends_and_uploads_zeros: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    let file = OpenOptions::new()
        .write(true)
        .open(rig.mnt("hello.txt"))
        .expect("open rw");
    file.set_len(20).expect("truncate grow");
    drop(file);
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if let Some(content) = rig.mock.file_content("node-hello")
            && content.len() == 20
            && content.starts_with(b"hello drive")
            && content[11..].iter().all(|byte| *byte == 0)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "truncate-grow did not upload zeros: {:?}",
            rig.mock.file_content("node-hello")
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rename_over_open_keeps_the_descriptor_and_moves_content() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP rename_over_open_keeps_the_descriptor_and_moves_content: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    // Hydrate and hold an open descriptor on the inode.
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(rig.mnt("hello.txt"))
        .expect("open");
    let _ = file.read_at(&mut [0u8; 1], 0).expect("read");
    std::fs::rename(rig.mnt("hello.txt"), rig.mnt("renamed.txt")).expect("rename");
    assert_eq!(
        std::fs::read(rig.mnt("renamed.txt")).expect("immediate read after rename"),
        b"hello drive",
        "the renamed path must serve the moved backing content right away"
    );
    file.write_all(b"!").expect("write through old fd");
    drop(file);
    let local_after = std::fs::read(rig.mnt("renamed.txt")).expect("read after rename");
    assert_eq!(
        local_after, b"!ello drive",
        "the open descriptor's write must land on the renamed backing file"
    );
    assert_eq!(
        std::fs::read(rig.backing_path("renamed.txt")).expect("backing"),
        b"!ello drive"
    );
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let names = rig.mock.child_names("root");
        let content = rig
            .mock
            .find_uid("root", "renamed.txt")
            .and_then(|uid| rig.mock.file_content(&uid));
        if names.contains(&"renamed.txt".to_owned())
            && !names.contains(&"hello.txt".to_owned())
            && content.as_deref() == Some(&b"!ello drive"[..])
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "rename-over-open did not converge: names={names:?} content={content:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(rig.mock.trashed_uids().is_empty(), "rename must not trash");
    assert_eq!(
        std::fs::read(rig.mnt("renamed.txt")).expect("new path content"),
        b"!ello drive"
    );
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unlink_while_open_keeps_bytes_and_trashes_remote() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP unlink_while_open_keeps_bytes_and_trashes_remote: {reason}");
        return;
    }
    let rig = Rig::start(&[
        ("pad1.txt", b"pad one"),
        ("pad2.txt", b"pad two"),
        ("pad3.txt", b"pad three"),
        ("pad4.txt", b"pad four"),
    ])
    .await;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(rig.mnt("hello.txt"))
        .expect("open");
    let mut before = [0u8; 11];
    file.read_at(&mut before, 0).expect("read");
    std::fs::remove_file(rig.mnt("hello.txt")).expect("unlink");
    // The descriptor keeps the unlinked inode's bytes.
    let mut after = [0u8; 11];
    file.read_at(&mut after, 0)
        .expect("read old fd after unlink");
    assert_eq!(before, *b"hello drive");
    assert_eq!(after, *b"hello drive");

    file.write_all(b"unlinked").expect("write through old fd");
    drop(file);

    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if rig.mock.trashed_uids().contains(&"node-hello".to_owned()) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "unlink-while-open never trashed the remote node"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    wait_until("unlinked path to disappear", || {
        !rig.mnt("hello.txt").exists()
    })
    .await;
    assert!(
        std::fs::read(rig.mnt("hello.txt")).is_err(),
        "the unlinked path must not serve bytes"
    );
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn immediate_read_after_write_through_rename_serves_local_content() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP immediate_read_after_write_through_rename_serves_local_content: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    std::fs::write(rig.mnt("fresh.txt"), b"fresh bytes").expect("create");
    std::fs::rename(rig.mnt("fresh.txt"), rig.mnt("renamed.txt")).expect("rename");

    // The rename must not expose the pre-rename overlay size (0) or an empty
    // kernel attribute cache entry.
    let meta = std::fs::metadata(rig.mnt("renamed.txt")).expect("stat after rename");
    assert_eq!(meta.len(), 11);
    assert_eq!(
        std::fs::read(rig.mnt("renamed.txt")).expect("read after rename"),
        b"fresh bytes"
    );
    assert_eq!(
        std::fs::read(rig.backing_path("renamed.txt")).expect("backing"),
        b"fresh bytes"
    );
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn immediate_read_after_write_through_rename_over_snapshot_file() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP immediate_read_after_write_through_rename_over_snapshot_file: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    // Give the replaced destination cached backing content: this is the path
    // whose old size/content used to leak out of the kernel cache.
    assert_eq!(std::fs::read(rig.mnt("hello.txt")).unwrap(), b"hello drive");

    std::fs::write(rig.mnt("fresh.txt"), b"write-through").expect("create");
    std::fs::rename(rig.mnt("fresh.txt"), rig.mnt("hello.txt")).expect("rename over hello");

    let meta = std::fs::metadata(rig.mnt("hello.txt")).expect("stat hello");
    assert_eq!(meta.len(), 13, "the incoming source size must win");
    assert_eq!(
        std::fs::read(rig.mnt("hello.txt")).expect("read hello"),
        b"write-through"
    );
    assert_eq!(
        std::fs::read(rig.backing_path("hello.txt")).expect("backing"),
        b"write-through"
    );
    wait_mock_content(&rig, "hello.txt", b"write-through").await;
    assert!(
        rig.mock.find_uid("root", "fresh.txt").is_none(),
        "the source name must be gone remotely"
    );
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn immediate_read_after_placeholder_rename_over_snapshot_file() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP immediate_read_after_placeholder_rename_over_snapshot_file: {reason}");
        return;
    }
    let rig = Rig::start(&[("pad.txt", b"pad source")]).await;
    // Hydrate the destination so a wrong hydration would visibly serve its
    // pre-rename bytes.
    assert_eq!(std::fs::read(rig.mnt("hello.txt")).unwrap(), b"hello drive");

    std::fs::rename(rig.mnt("pad.txt"), rig.mnt("hello.txt")).expect("rename pad over hello");

    let meta = std::fs::metadata(rig.mnt("hello.txt")).expect("stat hello");
    assert_eq!(meta.len(), 10);
    assert_eq!(
        std::fs::read(rig.mnt("hello.txt")).expect("read hello"),
        b"pad source",
        "a read must wait for the engine's rename delivery, not hydrate the replaced row"
    );
    wait_mock_content(&rig, "hello.txt", b"pad source").await;
    assert!(rig.mock.find_uid("root", "pad.txt").is_none());
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn immediate_read_after_placeholder_rename_to_fresh_name() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP immediate_read_after_placeholder_rename_to_fresh_name: {reason}");
        return;
    }
    let rig = Rig::start(&[("pad.txt", b"placeholder bytes")]).await;
    std::fs::rename(rig.mnt("pad.txt"), rig.mnt("moved.txt")).expect("rename placeholder");

    let meta = std::fs::metadata(rig.mnt("moved.txt")).expect("stat moved");
    assert_eq!(meta.len(), 17);
    assert_eq!(
        std::fs::read(rig.mnt("moved.txt")).expect("read moved"),
        b"placeholder bytes"
    );
    wait_mock_content(&rig, "moved.txt", b"placeholder bytes").await;
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn immediate_read_after_revision_write_then_rename() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP immediate_read_after_revision_write_then_rename: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    std::fs::write(rig.mnt("g.txt"), b"v1").expect("create g");
    wait_mock_content(&rig, "g.txt", b"v1").await;
    // Let the create's own upload fully settle before testing a revision
    // rename; otherwise the in-flight first upload races the second one.
    rig.wait_row("g.txt", |row| row.sync_state == SyncState::Synced)
        .await;
    wait_until("g.txt snapshot content-ready", || {
        rig.store
            .snapshot()
            .by_path
            .get("g.txt")
            .is_some_and(|node| node.content_ready)
    })
    .await;

    let mut g = std::fs::OpenOptions::new()
        .append(true)
        .open(rig.mnt("g.txt"))
        .expect("open g");
    g.write_all(b" tail").expect("append g");
    drop(g);
    std::fs::rename(rig.mnt("g.txt"), rig.mnt("h.txt")).expect("rename g to h");

    let meta = std::fs::metadata(rig.mnt("h.txt")).expect("stat h");
    assert_eq!(
        meta.len(),
        7,
        "the pending revision size must follow the rename"
    );
    assert_eq!(std::fs::read(rig.mnt("h.txt")).expect("read h"), b"v1 tail");
    wait_mock_content(&rig, "h.txt", b"v1 tail").await;
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_create_without_writes_uploads_zero_bytes() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP empty_create_without_writes_uploads_zero_bytes: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;

    // `touch` shape: open(O_CREAT|O_WRONLY) + close, no write.
    std::fs::File::create(rig.mnt("empty.txt")).expect("empty create");
    // Explicit open/close without CREATE, matching a touch of an existing
    // empty file is a no-op; the create above carries the regression.

    let uid = wait_mock_content(&rig, "empty.txt", b"").await;
    assert_eq!(rig.mock.file_content(&uid).as_deref(), Some(&b""[..]));
    rig.wait_row("empty.txt", |row| row.sync_state == SyncState::Synced)
        .await;
    assert_eq!(
        std::fs::read(rig.mnt("empty.txt")).expect("read empty"),
        b""
    );
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rename_over_open_destination_serves_incoming_content_and_keeps_old_fd() {
    if let Some(reason) = fuse_reason() {
        eprintln!(
            "SKIP rename_over_open_destination_serves_incoming_content_and_keeps_old_fd: {reason}"
        );
        return;
    }
    let rig = Rig::start(&[("pad.txt", b"pad source")]).await;
    let mut old = OpenOptions::new()
        .read(true)
        .write(true)
        .open(rig.mnt("hello.txt"))
        .expect("open destination");
    let mut old_bytes = [0u8; 11];
    old.read_at(&mut old_bytes, 0).expect("read old fd");

    std::fs::rename(rig.mnt("pad.txt"), rig.mnt("hello.txt"))
        .expect("rename over open destination");

    // The old descriptor keeps the inode it opened (POSIX); the path
    // converges on the incoming content once the engine applies the rename.
    assert_eq!(old_bytes, *b"hello drive");
    let mut again = [0u8; 11];
    old.read_at(&mut again, 0)
        .expect("read old fd after rename");
    assert_eq!(again, *b"hello drive");

    wait_until("renamed path to serve the incoming content", || {
        std::fs::read(rig.mnt("hello.txt")).ok().as_deref() == Some(&b"pad source"[..])
    })
    .await;

    old.write_all(b"!").expect("write through old fd");
    drop(old);
    wait_mock_content(&rig, "hello.txt", b"pad source").await;
    assert_eq!(
        std::fs::read(rig.mnt("hello.txt")).expect("converged read"),
        b"pad source",
        "writes from the replaced destination's fd must not reach the path"
    );
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statfs_reports_non_zero_capacity() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP statfs_reports_non_zero_capacity: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    let c_path = std::ffi::CString::new(rig.mountpoint.as_os_str().as_encoded_bytes())
        .expect("mountpoint path");
    let mut stats = unsafe { std::mem::zeroed::<libc::statvfs>() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stats) };
    assert_eq!(rc, 0, "statvfs failed");
    assert!(stats.f_blocks > 0, "statfs must report non-zero blocks");
    assert!(
        stats.f_bsize > 0,
        "statfs must report a non-zero block size"
    );
    assert!(
        stats.f_bavail <= stats.f_blocks,
        "statfs availability must not exceed capacity"
    );
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pins_reply_after_hydration_and_live_cap_evicts() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP pins_reply_after_hydration_and_live_cap_evicts: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    rig.handle.pin("hello.txt").await.expect("pin reply");
    assert_eq!(
        std::fs::read(rig.backing_path("hello.txt")).expect("pinned backing"),
        b"hello drive"
    );
    let status = rig.handle.status().await.expect("status");
    assert_eq!(status.cache_cap, None);
    assert!(
        status.cache_used >= 11,
        "cache_used must include backing bytes"
    );

    rig.handle.unpin("hello.txt").await.expect("unpin reply");
    rig.handle.set_cache_cap(Some(0)).await.expect("live cap");
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if !rig.backing_path("hello.txt").exists() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "live cap did not evict hydrated content"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let status = rig.handle.status().await.expect("status");
    assert_eq!(status.cache_cap, Some(0));
    assert_eq!(status.cache_used, 0);
    assert!(!rig.store.snapshot().by_path["hello.txt"].content_ready);
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hydration_and_deletes_still_drain_while_paused() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP hydration_and_deletes_still_drain_while_paused: {reason}");
        return;
    }
    let rig = Rig::start(&[
        ("pad1.txt", b"pad one"),
        ("pad2.txt", b"pad two"),
        ("pad3.txt", b"pad three"),
        ("pad4.txt", b"pad four"),
    ])
    .await;
    rig.handle.pause().await.expect("pause");
    assert_eq!(
        std::fs::read(rig.mnt("hello.txt")).expect("paused hydration"),
        b"hello drive"
    );
    std::fs::remove_file(rig.mnt("pad1.txt")).expect("unlink while paused");
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let tombstones = rig.db.tombstones().expect("tombstones");
        if tombstones.iter().any(|row| row.local_path == "pad1.txt") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "a paused delete must still queue a durable tombstone"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Nothing was trashed while paused.
    assert!(!rig.mock.trashed_uids().contains(&"node-hello".to_owned()));
    rig.handle.resume().await.expect("resume");
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pin_adopts_converted_backing_without_a_transfer() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP pin_adopts_converted_backing_without_a_transfer: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    // Simulate mirror->placeholders conversion: tracked content already sits in
    // the backing cache before the first open/pin.
    let converted = rig.backing_path("converted.txt");
    std::fs::create_dir_all(converted.parent().unwrap()).unwrap();
    std::fs::write(&converted, b"converted bytes").unwrap();
    let (sha1, size) = crate::engine::conflicts::sha1_file(&converted).unwrap();
    rig.db
        .upsert_node(&crate::state::NodeRow {
            local_path: "converted.txt".to_owned(),
            node_uid: "node-converted".to_owned(),
            parent_uid: Some("root".to_owned()),
            name: "converted.txt".to_owned(),
            kind: crate::state::NodeKind::File,
            size: Some(size as i64),
            sha1: Some(sha1.clone()),
            mtime: Some(1_700_000_000),
            mode: Some(0o644),
            sync_state: SyncState::Synced,
            pinned: false,
            synced_sha1: Some(sha1),
        })
        .unwrap();
    crate::engine::placeholder::publish_snapshot(&rig.db, &rig.store, &rig.backing).unwrap();
    rig.handle
        .pin("converted.txt")
        .await
        .expect("pin reply must resolve for adopted backing content");
    assert_eq!(
        std::fs::read(rig.backing_path("converted.txt")).unwrap(),
        b"converted bytes"
    );
    assert!(rig.store.backing_path("converted.txt").is_some());
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hydration_waits_until_the_active_upload_transfer_finishes() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP hydration_waits_until_the_active_upload_transfer_finishes: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    rig.gate.hold();
    std::fs::write(rig.mnt("fresh.txt"), b"v1").expect("create");
    rig.wait_row("fresh.txt", |row| row.sync_state == SyncState::Uploading)
        .await;

    let mountpoint = rig.mnt("hello.txt");
    let reader = std::thread::spawn(move || std::fs::read(mountpoint));
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if rig.store.pending_hydrations() > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the VFS never queued a hydration"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        rig.store.hydrating_count(),
        0,
        "hydration must not start a second sidecar transfer while an upload is active"
    );

    rig.gate.release();
    let data = tokio::task::spawn_blocking(move || reader.join().unwrap())
        .await
        .expect("reader task")
        .expect("read through mount");
    assert_eq!(data, b"hello drive");
    rig.wait_row("fresh.txt", |row| row.sync_state == SyncState::Synced)
        .await;
    assert_eq!(
        rig.mock
            .file_content(&rig.mock.find_uid("root", "fresh.txt").unwrap()),
        Some(b"v1".to_vec())
    );
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rename_during_upload_keeps_the_final_content_and_one_node() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP rename_during_upload_keeps_the_final_content_and_one_node: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    rig.gate.hold();
    std::fs::write(rig.mnt("fresh.txt"), b"v1").expect("create");
    rig.wait_row("fresh.txt", |row| row.sync_state == SyncState::Uploading)
        .await;

    // A newer revision and a rename both arrive while the upload owns the
    // transfer slot. Store work is retained, then re-keyed by the rename.
    std::fs::write(rig.mnt("fresh.txt"), b"v2").expect("rewrite");
    std::fs::rename(rig.mnt("fresh.txt"), rig.mnt("renamed.txt")).expect("rename");
    rig.gate.release();

    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let content = rig
            .mock
            .find_uid("root", "renamed.txt")
            .and_then(|uid| rig.mock.file_content(&uid));
        if content.as_deref() == Some(&b"v2"[..]) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "rename/revision did not converge: {:?}",
            rig.mock.child_names("root")
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    rig.wait_row("renamed.txt", |row| row.sync_state == SyncState::Synced)
        .await;
    let names = rig.mock.child_names("root");
    assert!(
        !names.contains(&"fresh.txt".to_owned()),
        "names = {names:?}"
    );
    assert!(
        rig.mock.trashed_uids().is_empty(),
        "a rename must not trash"
    );
    wait_until("renamed backing content settled", || {
        std::fs::read(rig.backing_path("renamed.txt"))
            .ok()
            .as_deref()
            == Some(&b"v2"[..])
    })
    .await;
    rig.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_during_hydration_unblocks_and_unmounts_promptly() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP shutdown_during_hydration_unblocks_and_unmounts_promptly: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    rig.gate.hold();
    let mountpoint = rig.mountpoint.clone();
    let target = rig.mnt("hello.txt");
    let reader = std::thread::spawn(move || std::fs::read(target));
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if rig.store.hydrating_count() == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the hydration transfer never started"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let started = std::time::Instant::now();
    rig.shutdown().await;
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "shutdown during hydration exceeded the adapter window: {:?}",
        started.elapsed()
    );
    let result = reader.join().expect("reader thread");
    assert!(
        result.is_err(),
        "a cancelled hydration must not fabricate content: {result:?}"
    );
    assert_eq!(
        vfs::mountpoint_state(&mountpoint, Duration::from_millis(200)),
        vfs::MountState::Free,
        "shutdown must not leave a stale mount"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn special_files_are_refused() {
    if let Some(reason) = fuse_reason() {
        eprintln!("SKIP special_files_are_refused: {reason}");
        return;
    }
    let rig = Rig::start(&[]).await;
    let fifo = std::ffi::CString::new(rig.mnt("pipe").as_os_str().as_encoded_bytes()).unwrap();
    let rc = unsafe { libc::mkfifo(fifo.as_ptr(), 0o644) };
    assert_eq!(
        rc, -1,
        "a FIFO through the placeholder mount must be refused"
    );
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::EPERM)
    );

    let target = std::ffi::CString::new(rig.mnt("target").as_os_str().as_encoded_bytes()).unwrap();
    let link = std::ffi::CString::new(rig.mnt("link").as_os_str().as_encoded_bytes()).unwrap();
    let rc = unsafe { libc::symlink(target.as_ptr(), link.as_ptr()) };
    assert_eq!(rc, -1, "a symlink through the mount must be refused");
    rig.shutdown().await;
}
