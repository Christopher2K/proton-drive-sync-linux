//! Filesystem unit tests, ported from `engine-go/internal/vfs/vfs_test.go`.
//!
//! These run against the real in-memory [`Store`] and a temporary backing
//! directory — no kernel mount, no engine actor, no sidecar. Hydration is
//! simulated by writing the backing file and calling
//! [`Store::set_backing`]/[`Store::finish_hydrate`], exactly the seam the
//! engine drives.

use std::ffi::OsStr;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};

use fuser::{FileHandle, FileType, INodeNo, OpenFlags, TimeOrNow};

use super::*;
use crate::store::{Store, VNode};
use crate::vfs::tree::ROOT_INO;

struct Fixture {
    _root: tempfile::TempDir,
    store: Arc<Store>,
    fs: PdsFs,
    backing: PathBuf,
    state: PathBuf,
}

fn split(rel: &str) -> (String, String) {
    match rel.rfind('/') {
        Some(index) => (rel[..index].to_owned(), rel[index + 1..].to_owned()),
        None => (String::new(), rel.to_owned()),
    }
}

fn vnode(rel: &str, is_dir: bool, size: u64, ready: bool, mode: u32) -> VNode {
    let (parent, name) = split(rel);
    VNode {
        rel: rel.to_owned(),
        parent,
        name,
        is_dir,
        size,
        mtime: 1_700_000_000,
        mode,
        content_ready: ready,
    }
}

fn vfile(rel: &str, size: u64, ready: bool) -> VNode {
    vnode(rel, false, size, ready, 0o644)
}

fn vdir(rel: &str) -> VNode {
    vnode(rel, true, 0, true, 0o755)
}

fn publish(store: &Store, nodes: Vec<VNode>) {
    store.publish_snapshot(nodes);
}

fn fixture(nodes: Vec<VNode>) -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let backing = root.path().join("backing");
    let state = root.path().join("state").join(".pds");
    std::fs::create_dir_all(&backing).unwrap();
    std::fs::create_dir_all(&state).unwrap();
    let store = Arc::new(Store::new());
    publish(&store, nodes);
    let fs = PdsFs::new(store.clone(), state.clone(), backing.clone())
        .with_hydrate_timing(Duration::from_secs(2), Duration::from_millis(2));
    Fixture {
        _root: root,
        store,
        fs,
        backing,
        state,
    }
}

/// Writes the backing bytes and registers them as hydrated.
fn hydrate(fixture: &Fixture, rel: &str, content: &[u8]) -> PathBuf {
    let abs = fixture.backing.join(rel);
    if let Some(parent) = abs.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(&abs, content).unwrap();
    fixture.store.set_backing(rel, abs.to_str().unwrap());
    abs
}

fn lookup_ino(fixture: &Fixture, name: &str) -> INodeNo {
    fixture
        .fs
        .lookup_entry(ROOT_INO, OsStr::new(name))
        .unwrap()
        .0
}

fn names(entries: Vec<DirEntryInfo>) -> Vec<String> {
    entries.into_iter().map(|entry| entry.name).collect()
}

fn queued_write(fixture: &Fixture) -> Option<String> {
    fixture.store.next_write_request()
}

fn spawn_hydration(
    store: Arc<Store>,
    backing: PathBuf,
    content: Vec<u8>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(request) = store.next_hydrate_request() {
                let abs = backing.join(&request.rel);
                if let Some(parent) = abs.parent() {
                    std::fs::create_dir_all(parent).unwrap();
                }
                std::fs::write(&abs, &content).unwrap();
                store.set_backing(&request.rel, abs.to_str().unwrap());
                store.finish_hydrate(&request.rel, true);
                return;
            }
            assert!(Instant::now() < deadline, "hydration was never requested");
            std::thread::sleep(Duration::from_millis(2));
        }
    })
}

#[test]
fn getattr_root_always_resolves() {
    let fixture = fixture(Vec::new());
    let attr = fixture.fs.getattr_entry(ROOT_INO, None).unwrap();
    assert_eq!(attr.kind, FileType::Directory);
    assert_eq!(attr.perm, 0o755);
    assert_eq!(attr.ino, ROOT_INO);
}

#[test]
fn getattr_placeholder_reports_remote_size() {
    let fixture = fixture(vec![vfile("a.txt", 1234, false)]);
    let ino = lookup_ino(&fixture, "a.txt");
    let attr = fixture.fs.getattr_entry(ino, None).unwrap();
    assert_eq!(attr.kind, FileType::RegularFile);
    assert_eq!(attr.size, 1234);
    assert_eq!(attr.mtime, UNIX_EPOCH + Duration::from_secs(1_700_000_000));
}

#[test]
fn getattr_missing_path_is_enoent() {
    let fixture = fixture(Vec::new());
    assert_eq!(
        fixture.fs.getattr_entry(INodeNo(9999), None).unwrap_err(),
        Errno::ENOENT
    );
}

#[test]
fn state_proxy_serves_the_real_directory_and_enoent_when_missing() {
    let fixture = fixture(Vec::new());
    let attr = fixture.fs.getattr_entry(STATE_PROXY_INO, None).unwrap();
    assert_eq!(attr.kind, FileType::Directory);
    assert!(fixture.state.exists());

    std::fs::remove_dir_all(&fixture.state).unwrap();
    assert_eq!(
        fixture.fs.getattr_entry(STATE_PROXY_INO, None).unwrap_err(),
        Errno::ENOENT
    );
    assert_eq!(
        fixture
            .fs
            .lookup_entry(ROOT_INO, OsStr::new(STATE_PROXY))
            .unwrap_err(),
        Errno::ENOENT
    );
}

#[test]
fn readdir_serves_snapshot_children_and_proxy() {
    let fixture = fixture(vec![
        vfile("a.txt", 1, false),
        vdir("dir"),
        vfile("dir/b.txt", 10, false),
    ]);
    let root = names(fixture.fs.readdir_entries(ROOT_INO).unwrap());
    assert_eq!(root, vec![".", "..", ".pds", "a.txt", "dir"]);

    let dir_ino = lookup_ino(&fixture, "dir");
    let inside = names(fixture.fs.readdir_entries(dir_ino).unwrap());
    assert_eq!(inside, vec![".", "..", "b.txt"]);

    let proxy = names(fixture.fs.readdir_entries(STATE_PROXY_INO).unwrap());
    assert_eq!(proxy, vec![".", ".."]);

    let file_ino = lookup_ino(&fixture, "a.txt");
    assert_eq!(
        fixture.fs.readdir_entries(file_ino).unwrap_err(),
        Errno::ENOTDIR
    );
}

#[test]
fn readdir_parent_entry_resolves_through_an_overlay_directory() {
    let fixture = fixture(vec![vdir("outer")]);
    let outer_ino = lookup_ino(&fixture, "outer");
    let (inner_ino, _attr) = fixture
        .fs
        .mkdir_entry(outer_ino, OsStr::new("inner"), 0o755, 0)
        .unwrap();
    let entries = fixture.fs.readdir_entries(inner_ino).unwrap();
    let dot = entries.iter().find(|entry| entry.name == ".").unwrap();
    let dotdot = entries.iter().find(|entry| entry.name == "..").unwrap();
    assert_eq!(dot.ino, inner_ino);
    assert_eq!(
        dotdot.ino, outer_ino,
        "an overlay-only directory's parent must not collapse to the root"
    );
}

#[test]
fn lookup_rejects_navigation_and_unknown_children() {
    let fixture = fixture(vec![vfile("a.txt", 1, false)]);
    assert_eq!(
        fixture
            .fs
            .lookup_entry(ROOT_INO, OsStr::new(".."))
            .unwrap_err(),
        Errno::ENOENT
    );
    assert_eq!(
        fixture
            .fs
            .lookup_entry(ROOT_INO, OsStr::new("missing"))
            .unwrap_err(),
        Errno::ENOENT
    );
}

#[test]
fn read_placeholder_hydrates_then_serves_bytes() {
    let fixture = fixture(vec![vfile("a.txt", 5, false)]);
    let ino = lookup_ino(&fixture, "a.txt");
    let hydrator = spawn_hydration(
        fixture.store.clone(),
        fixture.backing.clone(),
        b"hello".to_vec(),
    );
    let fh = fixture
        .fs
        .open_entry(ino, OpenFlags(libc::O_RDONLY))
        .unwrap();
    let data = fixture.fs.read_entry(ino, fh, 0, 5).unwrap();
    assert_eq!(data, b"hello");
    fixture.fs.release_entry(fh);
    hydrator.join().unwrap();
    assert_eq!(fixture.store.open_handle_count("a.txt"), 0);
}

#[test]
fn writable_open_waits_for_placeholder_hydration() {
    let fixture = fixture(vec![vfile("a.txt", 3, false)]);
    let ino = lookup_ino(&fixture, "a.txt");
    let hydrator = spawn_hydration(
        fixture.store.clone(),
        fixture.backing.clone(),
        b"abc".to_vec(),
    );
    let fh = fixture.fs.open_entry(ino, OpenFlags(libc::O_RDWR)).unwrap();
    fixture.fs.write_entry(fh, 0, b"XYZ").unwrap();
    fixture.fs.release_entry(fh);
    hydrator.join().unwrap();
    assert_eq!(
        std::fs::read(fixture.backing.join("a.txt")).unwrap(),
        b"XYZ"
    );
    assert_eq!(fixture.store.pending_counts().writes, 1);
    assert_eq!(fixture.store.open_handle_count("a.txt"), 0);
}

#[test]
fn open_fails_promptly_when_hydration_fails() {
    let fixture = fixture(vec![vfile("a.txt", 5, false)]);
    let ino = lookup_ino(&fixture, "a.txt");
    let started = Instant::now();
    let result = std::thread::scope(|scope| {
        let fs = &fixture.fs;
        let opener = scope.spawn(move || fs.open_entry(ino, OpenFlags(libc::O_RDONLY)));
        // Simulate the engine failing the request while the opener waits.
        let request = loop {
            if let Some(request) = fixture.store.next_hydrate_request() {
                break request;
            }
            std::thread::sleep(Duration::from_millis(2));
        };
        fixture.store.finish_hydrate(&request.rel, false);
        opener.join().unwrap()
    });
    assert_eq!(result.unwrap_err(), Errno::EIO);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "open waited for the safety deadline instead of the failure: {:?}",
        started.elapsed()
    );
}

#[test]
fn shutdown_cancels_a_blocked_hydration_wait_immediately() {
    let fixture = fixture(vec![vfile("a.txt", 5, false)]);
    let ino = lookup_ino(&fixture, "a.txt");
    let started = Instant::now();
    let result = std::thread::scope(|scope| {
        let fs = &fixture.fs;
        let opener = scope.spawn(move || fs.open_entry(ino, OpenFlags(libc::O_RDONLY)));
        // Wait until the VFS has queued the hydration and is polling.
        while fixture.store.pending_hydrations() == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
        // SIGTERM path: the engine actor releases the waits before unmount.
        cancel_hydration_waits(&fixture.store);
        opener.join().unwrap()
    });
    assert_eq!(result.unwrap_err(), Errno::EIO);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "cancellation must not wait for the hydration deadline: {:?}",
        started.elapsed()
    );
}

#[test]
fn unhydrated_revision_open_is_bounded_and_fails_eio() {
    let mut fixture = fixture(vec![vfile("a.txt", 4, false)]);
    fixture.fs.hydrate_wait = Duration::from_millis(100);
    fixture.fs.hydrate_poll = Duration::from_millis(2);
    let ino = lookup_ino(&fixture, "a.txt");
    let started = Instant::now();
    let error = fixture
        .fs
        .open_entry(ino, OpenFlags(libc::O_WRONLY))
        .unwrap_err();
    assert_eq!(error, Errno::EIO);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "revision open was not bounded: {:?}",
        started.elapsed()
    );
}

#[test]
fn create_writes_through_and_uploads_only_on_release() {
    let fixture = fixture(Vec::new());
    let (fh, _ino, attr) = fixture
        .fs
        .create_node(ROOT_INO, OsStr::new("new.txt"), 0o644, 0, true)
        .unwrap();
    let fh = fh.unwrap();
    assert_eq!(attr.kind, FileType::RegularFile);
    assert_eq!(fixture.store.pending_counts().writes, 0);

    fixture.fs.write_entry(fh, 0, b"body").unwrap();
    fixture.fs.flush_entry(fh);
    assert_eq!(
        fixture.store.pending_counts().writes,
        0,
        "flush must not upload (double upload)"
    );
    assert_eq!(
        std::fs::read(fixture.backing.join("new.txt")).unwrap(),
        b"body"
    );

    // The overlay serves the file before the snapshot does.
    assert_eq!(fixture.fs.getattr_entry(attr.ino, None).unwrap().size, 4);
    let root = names(fixture.fs.readdir_entries(ROOT_INO).unwrap());
    assert!(root.contains(&"new.txt".to_owned()));

    fixture.fs.release_entry(fh);
    assert_eq!(fixture.store.pending_counts().writes, 1);
    assert_eq!(queued_write(&fixture).as_deref(), Some("new.txt"));
}

#[test]
fn empty_create_uploads_on_release_without_writes() {
    let fixture = fixture(Vec::new());
    let (fh, _ino, attr) = fixture
        .fs
        .create_node(ROOT_INO, OsStr::new("empty.txt"), 0o644, 0, true)
        .unwrap();
    let fh = fh.unwrap();
    assert_eq!(attr.size, 0);
    assert_eq!(
        fixture.store.pending_counts().writes,
        0,
        "create alone does not upload; release does"
    );

    fixture.fs.release_entry(fh);
    assert_eq!(
        fixture.store.pending_counts().writes,
        1,
        "touch/open(O_CREAT)+close must queue the empty file"
    );
    assert_eq!(queued_write(&fixture).as_deref(), Some("empty.txt"));
    assert_eq!(
        std::fs::read(fixture.backing.join("empty.txt")).unwrap(),
        b""
    );
}

#[test]
fn empty_create_fsync_uploads_once_then_release_does_not_repeat() {
    let fixture = fixture(Vec::new());
    let (fh, _ino, _attr) = fixture
        .fs
        .create_node(ROOT_INO, OsStr::new("empty.txt"), 0o644, 0, true)
        .unwrap();
    let fh = fh.unwrap();
    fixture.fs.fsync_entry(fh);
    assert_eq!(fixture.store.pending_counts().writes, 1);
    fixture.fs.release_entry(fh);
    assert_eq!(
        fixture.store.pending_counts().writes,
        1,
        "release must not re-queue an already-synced empty create"
    );
}

#[test]
fn regular_mknod_queues_an_empty_upload_without_a_handle() {
    let fixture = fixture(Vec::new());
    let (_fh, _ino, _attr) = fixture
        .fs
        .create_node(ROOT_INO, OsStr::new("node.txt"), 0o644, 0, false)
        .unwrap();
    assert_eq!(fixture.store.pending_counts().writes, 1);
    assert_eq!(queued_write(&fixture).as_deref(), Some("node.txt"));
}

#[test]
fn rename_redirects_the_source_snapshot_inode_to_the_new_path() {
    let fixture = fixture(Vec::new());
    // Create through the mount and leave the upload queued so the overlay
    // entry stays live while the snapshot also covers the old path.
    let (fh, _ino, _attr) = fixture
        .fs
        .create_node(ROOT_INO, OsStr::new("g.txt"), 0o644, 0, true)
        .unwrap();
    let fh = fh.unwrap();
    fixture.fs.write_entry(fh, 0, b"v1 tail").unwrap();
    fixture.fs.release_entry(fh);
    publish(&fixture.store, vec![vfile("g.txt", 2, true)]);
    fixture.fs.refresh();
    let tree_ino = fixture.fs.tree.ino_of("g.txt");
    assert!(fixture.fs.overlay_entry("g.txt").is_some());

    fixture
        .fs
        .rename_entry(
            ROOT_INO,
            OsStr::new("g.txt"),
            ROOT_INO,
            OsStr::new("h.txt"),
            fuser::RenameFlags::empty(),
        )
        .unwrap();

    // The kernel can hold the snapshot inode for the source path; it must
    // resolve to the renamed path (and its overlay size), not back to the
    // stale snapshot row.
    let attr = fixture.fs.getattr_entry(tree_ino, None).unwrap();
    assert_eq!(attr.size, 7);
    assert_eq!(
        fixture
            .fs
            .read_entry(tree_ino, FileHandle(0), 0, 7)
            .unwrap(),
        b"v1 tail"
    );
}

#[test]
fn rename_uses_the_backing_length_when_bookkeeping_is_mid_release() {
    // Regression: a close can be between `remove_write` and `finalize_write`
    // when the rename lands. Neither a handle nor a pending size is visible
    // then, but the backing file already holds the new bytes; using the stale
    // snapshot size made the renamed path serve a truncated size.
    let fixture = fixture(vec![vfile("a.txt", 2, true)]);
    hydrate(&fixture, "a.txt", b"v1 tail");
    fixture
        .fs
        .rename_entry(
            ROOT_INO,
            OsStr::new("a.txt"),
            ROOT_INO,
            OsStr::new("b.txt"),
            fuser::RenameFlags::empty(),
        )
        .unwrap();

    let b_ino = lookup_ino(&fixture, "b.txt");
    let attr = fixture.fs.getattr_entry(b_ino, None).unwrap();
    assert_eq!(attr.size, 7);
    assert_eq!(
        fixture.fs.read_entry(b_ino, FileHandle(0), 0, 7).unwrap(),
        b"v1 tail"
    );
}

#[test]
fn overwrite_rename_shadow_survives_the_stale_destination_row() {
    let fixture = fixture(vec![vfile("a.txt", 3, true), vfile("b.txt", 9, true)]);
    hydrate(&fixture, "a.txt", b"abc");
    hydrate(&fixture, "b.txt", b"old bytes");
    let b_ino = lookup_ino(&fixture, "b.txt");

    fixture
        .fs
        .rename_entry(
            ROOT_INO,
            OsStr::new("a.txt"),
            ROOT_INO,
            OsStr::new("b.txt"),
            fuser::RenameFlags::empty(),
        )
        .unwrap();

    // The pre-rename snapshot row for b is still published. A refresh must
    // keep the rename shadow: retiring it here served the replaced file's
    // size and bytes (regression: immediate read-after-rename).
    let attr = fixture.fs.getattr_entry(b_ino, None).unwrap();
    assert_eq!(attr.size, 3, "the incoming source size must win");
    assert!(fixture.fs.overlay_entry("b.txt").is_some());
    assert_eq!(
        std::fs::read(fixture.backing.join("b.txt")).unwrap(),
        b"abc"
    );

    // Engine order: drain delete → rename → write, then republish.
    for _ in 0..3 {
        fixture.store.next_work_request().unwrap();
    }
    fixture.store.finish_write("b.txt", true);
    publish(&fixture.store, vec![vfile("b.txt", 3, true)]);

    let attr = fixture.fs.getattr_entry(b_ino, None).unwrap();
    assert_eq!(attr.size, 3);
    assert!(
        fixture.fs.overlay_entry("b.txt").is_none(),
        "once the engine publishes and the upload drains, the snapshot retires the shadow"
    );
}

#[test]
fn create_rejects_reserved_and_transient_names() {
    let fixture = fixture(Vec::new());
    assert_eq!(
        fixture
            .fs
            .create_node(ROOT_INO, OsStr::new(".pdsw-x"), 0o644, 0, true)
            .unwrap_err(),
        Errno::EINVAL
    );
    assert_eq!(
        fixture
            .fs
            .create_node(ROOT_INO, OsStr::new(STATE_PROXY), 0o644, 0, true)
            .unwrap_err(),
        Errno::EPERM
    );
    assert_eq!(
        fixture
            .fs
            .mkdir_entry(ROOT_INO, OsStr::new(STATE_PROXY), 0o755, 0)
            .unwrap_err(),
        Errno::EPERM
    );
}

#[test]
fn mkdir_queues_remote_folder_and_rejects_duplicates() {
    let fixture = fixture(Vec::new());
    let (_ino, attr) = fixture
        .fs
        .mkdir_entry(ROOT_INO, OsStr::new("folder"), 0o755, 0)
        .unwrap();
    assert_eq!(attr.kind, FileType::Directory);
    assert_eq!(
        fixture.store.next_mkdir_request().as_deref(),
        Some("folder")
    );
    assert_eq!(
        fixture
            .fs
            .mkdir_entry(ROOT_INO, OsStr::new("folder"), 0o755, 0)
            .unwrap_err(),
        Errno::EEXIST
    );
}

#[test]
fn rmdir_is_empty_only_and_handles_overlay_only_folders() {
    let fixture = fixture(vec![
        vdir("dir"),
        vfile("dir/b.txt", 1, false),
        vfile("file.txt", 1, false),
    ]);
    assert_eq!(
        fixture
            .fs
            .rmdir_entry(ROOT_INO, OsStr::new("dir"))
            .unwrap_err(),
        Errno::ENOTEMPTY
    );
    assert_eq!(
        fixture
            .fs
            .rmdir_entry(ROOT_INO, OsStr::new("file.txt"))
            .unwrap_err(),
        Errno::ENOTDIR
    );
    // An overlay-only empty folder must be removable (regression: resolving
    // its inode to the root made it answer the root's children, ENOTEMPTY).
    fixture
        .fs
        .mkdir_entry(ROOT_INO, OsStr::new("ephemeral"), 0o755, 0)
        .unwrap();
    fixture
        .fs
        .rmdir_entry(ROOT_INO, OsStr::new("ephemeral"))
        .unwrap();
}

#[test]
fn rmdir_ignores_children_whose_delete_is_already_queued() {
    let fixture = fixture(vec![vdir("dir"), vfile("dir/b.txt", 1, false)]);
    hydrate(&fixture, "dir/b.txt", b"x");
    fixture
        .fs
        .unlink_entry(lookup_ino(&fixture, "dir"), OsStr::new("b.txt"))
        .unwrap();
    // The snapshot still lists b.txt until the engine drains its tombstone;
    // counting it would hand `rm -rf` an ENOTEMPTY right after the last unlink.
    fixture.fs.rmdir_entry(ROOT_INO, OsStr::new("dir")).unwrap();
    assert_eq!(
        fixture.store.next_delete_request().as_deref(),
        Some("dir"),
        "the folder delete follows the child's tombstone"
    );
}

#[test]
fn rename_directory_rekeys_overlay_subtree() {
    let fixture = fixture(Vec::new());
    let (dir_ino, _attr) = fixture
        .fs
        .mkdir_entry(ROOT_INO, OsStr::new("dir"), 0o755, 0)
        .unwrap();
    fixture
        .fs
        .create_node(dir_ino, OsStr::new("child.txt"), 0o644, 0, true)
        .unwrap();
    fixture
        .fs
        .rename_entry(
            ROOT_INO,
            OsStr::new("dir"),
            ROOT_INO,
            OsStr::new("moved"),
            fuser::RenameFlags::empty(),
        )
        .unwrap();

    assert!(fixture.fs.overlay_entry("dir").is_none());
    assert!(fixture.fs.overlay_entry("dir/child.txt").is_none());
    assert!(fixture.fs.overlay_entry("moved").unwrap().is_dir);
    assert!(fixture.fs.overlay_entry("moved/child.txt").is_some());
    assert!(fixture.backing.join("moved/child.txt").exists());
    assert!(!fixture.backing.join("dir").exists());

    publish(
        &fixture.store,
        vec![vdir("moved"), vfile("moved/child.txt", 0, true)],
    );
    let entries = names(
        fixture
            .fs
            .readdir_entries(lookup_ino(&fixture, "moved"))
            .unwrap(),
    );
    assert_eq!(entries, vec![".", "..", "child.txt"]);
}

#[test]
fn create_preserves_an_executable_mode() {
    let fixture = fixture(Vec::new());
    let (_fh, _ino, attr) = fixture
        .fs
        .create_node(ROOT_INO, OsStr::new("run.sh"), 0o755, 0, true)
        .unwrap();
    assert_eq!(attr.perm, 0o755);
    let mode = std::fs::metadata(fixture.backing.join("run.sh"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o755);
}

#[test]
fn rename_over_an_open_destination_discards_its_writes() {
    let fixture = fixture(vec![vfile("a.txt", 3, true), vfile("b.txt", 4, true)]);
    hydrate(&fixture, "a.txt", b"aaa");
    hydrate(&fixture, "b.txt", b"bbbb");
    let b_ino = lookup_ino(&fixture, "b.txt");
    let b_fh = fixture
        .fs
        .open_entry(b_ino, OpenFlags(libc::O_RDWR))
        .unwrap();

    fixture
        .fs
        .rename_entry(
            ROOT_INO,
            OsStr::new("a.txt"),
            ROOT_INO,
            OsStr::new("b.txt"),
            fuser::RenameFlags::empty(),
        )
        .unwrap();
    // The replaced destination's fd keeps its old inode, but those bytes must
    // never be uploaded to the new occupant of the path.
    fixture.fs.write_entry(b_fh, 0, b"ZZZ").unwrap();
    fixture.fs.release_entry(b_fh);

    assert_eq!(fixture.store.pending_counts().writes, 1);
    let first = fixture.store.next_work_request().unwrap();
    assert_eq!(first.kind, crate::store::WorkKind::Delete);
    assert_eq!(first.rel, "b.txt");
    let second = fixture.store.next_work_request().unwrap();
    assert_eq!(second.kind, crate::store::WorkKind::Rename);
    let third = fixture.store.next_work_request().unwrap();
    assert_eq!(third.kind, crate::store::WorkKind::Write);
    assert_eq!(third.rel, "b.txt");
    assert_eq!(
        std::fs::read(fixture.backing.join("b.txt")).unwrap(),
        b"aaa"
    );
}

#[test]
fn truncate_path_hydrates_a_placeholder_first() {
    let fixture = fixture(vec![vfile("a.txt", 3, false)]);
    let hydrator = spawn_hydration(
        fixture.store.clone(),
        fixture.backing.clone(),
        b"abc".to_vec(),
    );
    fixture.fs.truncate_path("a.txt", 0).unwrap();
    hydrator.join().unwrap();
    assert_eq!(std::fs::read(fixture.backing.join("a.txt")).unwrap(), b"");
    assert_eq!(fixture.store.pending_counts().writes, 1);
}

#[test]
fn unlink_queues_remote_delete_and_rejects_directories() {
    let fixture = fixture(vec![vfile("a.txt", 1, false), vdir("dir")]);
    hydrate(&fixture, "a.txt", b"x");
    fixture
        .fs
        .unlink_entry(ROOT_INO, OsStr::new("a.txt"))
        .unwrap();
    assert_eq!(
        fixture.store.next_delete_request().as_deref(),
        Some("a.txt")
    );
    assert_eq!(
        fixture
            .fs
            .unlink_entry(ROOT_INO, OsStr::new("ghost"))
            .unwrap_err(),
        Errno::ENOENT
    );
    assert_eq!(
        fixture
            .fs
            .unlink_entry(ROOT_INO, OsStr::new("dir"))
            .unwrap_err(),
        Errno::EISDIR
    );
}

#[test]
fn special_file_nodes_are_refused() {
    assert!(super::is_regular_mknod(libc::S_IFREG | 0o644));
    assert!(!super::is_regular_mknod(libc::S_IFIFO | 0o644));
    assert!(!super::is_regular_mknod(libc::S_IFLNK | 0o777));
    assert!(!super::is_regular_mknod(libc::S_IFSOCK | 0o644));
    assert!(!super::is_regular_mknod(libc::S_IFCHR | 0o644));
}

#[test]
fn rename_file_moves_backing_and_queues_rename() {
    let fixture = fixture(vec![vfile("a.txt", 3, true)]);
    hydrate(&fixture, "a.txt", b"abc");
    fixture
        .fs
        .rename_entry(
            ROOT_INO,
            OsStr::new("a.txt"),
            ROOT_INO,
            OsStr::new("c.txt"),
            fuser::RenameFlags::empty(),
        )
        .unwrap();
    let request = fixture.store.next_rename_request().unwrap();
    assert_eq!(request.old_rel, "a.txt");
    assert_eq!(request.new_rel, "c.txt");
    assert_eq!(
        std::fs::read(fixture.backing.join("c.txt")).unwrap(),
        b"abc"
    );

    // The old path flips on the engine's next publish.
    publish(&fixture.store, vec![vfile("c.txt", 3, true)]);
    assert_eq!(
        fixture
            .fs
            .lookup_entry(ROOT_INO, OsStr::new("a.txt"))
            .unwrap_err(),
        Errno::ENOENT
    );
    assert!(
        fixture
            .fs
            .lookup_entry(ROOT_INO, OsStr::new("c.txt"))
            .is_ok()
    );
}

#[test]
fn rename_over_file_queues_delete_rename_and_write_atomically() {
    let fixture = fixture(vec![vfile("a.txt", 3, true), vfile("b.txt", 9, true)]);
    fixture
        .fs
        .rename_entry(
            ROOT_INO,
            OsStr::new("a.txt"),
            ROOT_INO,
            OsStr::new("b.txt"),
            fuser::RenameFlags::empty(),
        )
        .unwrap();
    let first = fixture.store.next_work_request().unwrap();
    assert_eq!(first.kind, crate::store::WorkKind::Delete);
    assert_eq!(first.rel, "b.txt");
    let second = fixture.store.next_work_request().unwrap();
    assert_eq!(second.kind, crate::store::WorkKind::Rename);
    assert_eq!(
        (second.rel.as_str(), second.new_rel.as_str()),
        ("a.txt", "b.txt")
    );
    let third = fixture.store.next_work_request().unwrap();
    assert_eq!(third.kind, crate::store::WorkKind::Write);
    assert_eq!(third.rel, "b.txt");
}

#[test]
fn rename_type_mismatches_and_subtree_moves_are_rejected() {
    let fixture = fixture(vec![
        vfile("a.txt", 1, false),
        vdir("dir"),
        vdir("dir2"),
        vfile("dir2/child.txt", 1, false),
    ]);
    assert_eq!(
        fixture
            .fs
            .rename_entry(
                ROOT_INO,
                OsStr::new("a.txt"),
                ROOT_INO,
                OsStr::new("dir"),
                fuser::RenameFlags::empty(),
            )
            .unwrap_err(),
        Errno::EISDIR
    );
    assert_eq!(
        fixture
            .fs
            .rename_entry(
                ROOT_INO,
                OsStr::new("dir"),
                ROOT_INO,
                OsStr::new("dir/sub"),
                fuser::RenameFlags::empty(),
            )
            .unwrap_err(),
        Errno::EINVAL
    );
    assert_eq!(
        fixture
            .fs
            .rename_entry(
                ROOT_INO,
                OsStr::new("dir"),
                ROOT_INO,
                OsStr::new("dir2"),
                fuser::RenameFlags::empty(),
            )
            .unwrap_err(),
        Errno::ENOTEMPTY
    );
    assert_eq!(
        fixture
            .fs
            .rename_entry(
                ROOT_INO,
                OsStr::new("a.txt"),
                ROOT_INO,
                OsStr::new("dir2"),
                fuser::RenameFlags::RENAME_NOREPLACE,
            )
            .unwrap_err(),
        Errno::EEXIST
    );
    // Rename onto itself succeeds without side effects.
    fixture
        .fs
        .rename_entry(
            ROOT_INO,
            OsStr::new("a.txt"),
            ROOT_INO,
            OsStr::new("a.txt"),
            fuser::RenameFlags::empty(),
        )
        .unwrap();
    assert_eq!(fixture.store.pending_counts().renames, 0);
}

#[test]
fn rename_rekeys_open_write_handle_to_the_new_path() {
    let fixture = fixture(vec![vfile("a.txt", 3, true)]);
    hydrate(&fixture, "a.txt", b"abc");
    let ino = lookup_ino(&fixture, "a.txt");
    let fh = fixture.fs.open_entry(ino, OpenFlags(libc::O_RDWR)).unwrap();
    fixture
        .fs
        .rename_entry(
            ROOT_INO,
            OsStr::new("a.txt"),
            ROOT_INO,
            OsStr::new("b.txt"),
            fuser::RenameFlags::empty(),
        )
        .unwrap();
    fixture.fs.write_entry(fh, 0, b"XYZ").unwrap();
    // Open-handle eviction protection follows the fd across the rename.
    assert_eq!(fixture.store.open_handle_count("a.txt"), 0);
    assert_eq!(fixture.store.open_handle_count("b.txt"), 1);
    fixture.fs.release_entry(fh);
    assert_eq!(queued_write(&fixture).as_deref(), Some("b.txt"));
    assert_eq!(fixture.store.open_handle_count("a.txt"), 0);
    assert_eq!(fixture.store.open_handle_count("b.txt"), 0);
}

#[test]
fn unlink_while_open_discards_that_handles_writes() {
    let fixture = fixture(vec![vfile("a.txt", 3, true)]);
    hydrate(&fixture, "a.txt", b"abc");
    let ino = lookup_ino(&fixture, "a.txt");
    let fh = fixture.fs.open_entry(ino, OpenFlags(libc::O_RDWR)).unwrap();
    fixture
        .fs
        .unlink_entry(ROOT_INO, OsStr::new("a.txt"))
        .unwrap();
    fixture.fs.write_entry(fh, 0, b"XYZ").unwrap();
    fixture.fs.release_entry(fh);
    assert_eq!(
        fixture.store.pending_counts().writes,
        0,
        "writes to an unlinked inode must never upload to a recycled path"
    );
    assert_eq!(fixture.store.open_handle_count("a.txt"), 0);
}

#[test]
fn engine_discard_removes_overlay_and_prevents_open_handle_requeue() {
    let fixture = fixture(Vec::new());
    let (fh, _, _) = fixture
        .fs
        .create_node(ROOT_INO, OsStr::new("new.txt"), 0o644, 0, true)
        .unwrap();
    let fh = fh.unwrap();
    fixture.store.discard_from_view("new.txt");

    assert_eq!(
        fixture
            .fs
            .lookup_entry(ROOT_INO, OsStr::new("new.txt"))
            .unwrap_err(),
        Errno::ENOENT
    );
    fixture.fs.write_entry(fh, 0, b"local bytes").unwrap();
    fixture.fs.release_entry(fh);
    assert_eq!(fixture.store.pending_counts().writes, 0);
}

#[test]
fn read_handle_keeps_serving_after_unlink() {
    let fixture = fixture(vec![vfile("a.txt", 3, true)]);
    hydrate(&fixture, "a.txt", b"abc");
    let ino = lookup_ino(&fixture, "a.txt");
    let fh = fixture
        .fs
        .open_entry(ino, OpenFlags(libc::O_RDONLY))
        .unwrap();
    fixture
        .fs
        .unlink_entry(ROOT_INO, OsStr::new("a.txt"))
        .unwrap();
    assert_eq!(
        fixture.fs.read_entry(ino, fh, 0, 3).unwrap(),
        b"abc",
        "an fd keeps the inode it opened"
    );
    fixture.fs.release_entry(fh);
    assert_eq!(fixture.store.open_handle_count("a.txt"), 0);
}

#[test]
fn pending_size_keeps_getattr_ahead_of_the_snapshot_until_publication() {
    let fixture = fixture(vec![vfile("a.txt", 3, true)]);
    hydrate(&fixture, "a.txt", b"abc");
    let ino = lookup_ino(&fixture, "a.txt");

    fixture.fs.truncate_path("a.txt", 10).unwrap();
    assert_eq!(fixture.fs.getattr_entry(ino, None).unwrap().size, 10);

    publish(&fixture.store, vec![vfile("a.txt", 10, true)]);
    assert_eq!(fixture.fs.getattr_entry(ino, None).unwrap().size, 10);

    fixture.fs.truncate_path("a.txt", 5).unwrap();
    assert_eq!(fixture.fs.getattr_entry(ino, None).unwrap().size, 5);
    // A publish that still reports the old size keeps the pending override.
    publish(&fixture.store, vec![vfile("a.txt", 10, true)]);
    assert_eq!(fixture.fs.getattr_entry(ino, None).unwrap().size, 5);
    publish(&fixture.store, vec![vfile("a.txt", 5, true)]);
    assert_eq!(fixture.fs.getattr_entry(ino, None).unwrap().size, 5);
}

#[test]
fn truncate_outside_a_handle_queues_one_revision() {
    let fixture = fixture(vec![vfile("a.txt", 3, true)]);
    hydrate(&fixture, "a.txt", b"abc");
    fixture.fs.truncate_path("a.txt", 0).unwrap();
    assert_eq!(fixture.store.pending_counts().writes, 1);
    assert_eq!(queued_write(&fixture).as_deref(), Some("a.txt"));
    assert_eq!(std::fs::read(fixture.backing.join("a.txt")).unwrap(), b"");
}

#[test]
fn truncate_path_updates_overlay_size_immediately() {
    let fixture = fixture(Vec::new());
    let (_fh, _ino, attr) = fixture
        .fs
        .create_node(ROOT_INO, OsStr::new("f"), 0o644, 0, true)
        .unwrap();
    fixture.fs.truncate_path("f", 7).unwrap();
    assert_eq!(fixture.fs.getattr_entry(attr.ino, None).unwrap().size, 7);
}

#[test]
fn mount_root_and_state_proxy_setattr_are_refused() {
    let fixture = fixture(Vec::new());
    assert_eq!(
        fixture
            .fs
            .setattr_entry(ROOT_INO, Some(0o700), None, None, None, None, None, None)
            .unwrap_err(),
        Errno::EPERM
    );
    assert_eq!(
        fixture
            .fs
            .setattr_entry(
                STATE_PROXY_INO,
                Some(0o700),
                None,
                None,
                None,
                None,
                None,
                None,
            )
            .unwrap_err(),
        Errno::EPERM
    );
}

#[test]
fn setattr_without_fh_but_open_write_handle_defers_upload_to_release() {
    let fixture = fixture(vec![vfile("a.txt", 5, true)]);
    hydrate(&fixture, "a.txt", b"hello");
    let ino = lookup_ino(&fixture, "a.txt");
    let fh = fixture.fs.open_entry(ino, OpenFlags(libc::O_RDWR)).unwrap();

    // The kernel may deliver O_TRUNC as setattr(size) without the fd after
    // open() (fuser never negotiates ATOMIC_O_TRUNC). It still belongs to the
    // open write sequence: queueing here would upload the empty intermediate
    // before the caller's write lands.
    let attr = fixture
        .fs
        .setattr_entry(ino, None, None, None, Some(0), None, None, None)
        .unwrap();
    assert_eq!(attr.size, 0);
    assert_eq!(
        fixture.store.pending_counts().writes,
        0,
        "a truncate that belongs to an open handle must defer its upload"
    );
    assert_eq!(std::fs::read(fixture.backing.join("a.txt")).unwrap(), b"");

    fixture.fs.write_entry(fh, 0, b"short").unwrap();
    fixture.fs.release_entry(fh);
    assert_eq!(
        fixture.store.pending_counts().writes,
        1,
        "release must queue exactly one revision for the whole write sequence"
    );
    assert_eq!(
        std::fs::read(fixture.backing.join("a.txt")).unwrap(),
        b"short"
    );
}

#[test]
fn setattr_with_handle_defers_upload_to_release() {
    let fixture = fixture(vec![vfile("a.txt", 5, true)]);
    hydrate(&fixture, "a.txt", b"hello");
    let ino = lookup_ino(&fixture, "a.txt");
    let fh = fixture.fs.open_entry(ino, OpenFlags(libc::O_RDWR)).unwrap();
    let attr = fixture
        .fs
        .setattr_entry(ino, None, None, None, Some(0), None, None, Some(fh))
        .unwrap();
    assert_eq!(attr.size, 0);
    assert_eq!(
        fixture.store.pending_counts().writes,
        0,
        "truncate via fh must defer to release"
    );

    fixture.fs.write_entry(fh, 0, b"x").unwrap();
    fixture.fs.release_entry(fh);
    assert_eq!(fixture.store.pending_counts().writes, 1);
}

#[test]
fn fsync_uploads_a_dirty_handle_exactly_once() {
    let fixture = fixture(Vec::new());
    let (fh, _ino, _attr) = fixture
        .fs
        .create_node(ROOT_INO, OsStr::new("log.txt"), 0o644, 0, true)
        .unwrap();
    let fh = fh.unwrap();
    fixture.fs.write_entry(fh, 0, b"x").unwrap();
    fixture.fs.fsync_entry(fh);
    assert_eq!(fixture.store.pending_counts().writes, 1);
    fixture.fs.release_entry(fh);
    assert_eq!(
        fixture.store.pending_counts().writes,
        1,
        "release must not upload the already-synced content again"
    );
}

#[test]
fn revision_write_uploads_one_revision_and_releases_open_protection() {
    let fixture = fixture(vec![vfile("a.txt", 5, true)]);
    hydrate(&fixture, "a.txt", b"hello");
    let ino = lookup_ino(&fixture, "a.txt");
    let fh = fixture.fs.open_entry(ino, OpenFlags(libc::O_RDWR)).unwrap();
    assert_eq!(fixture.store.open_handle_count("a.txt"), 1);
    fixture.fs.write_entry(fh, 0, b"HELLO").unwrap();
    fixture.fs.release_entry(fh);
    assert_eq!(fixture.store.pending_counts().writes, 1);
    assert_eq!(fixture.store.open_handle_count("a.txt"), 0);
    assert_eq!(
        std::fs::read(fixture.backing.join("a.txt")).unwrap(),
        b"HELLO"
    );
    assert_eq!(queued_write(&fixture).as_deref(), Some("a.txt"));
}

#[test]
fn overlay_rewrite_with_truncate_reuploads_even_without_writes() {
    let fixture = fixture(Vec::new());
    let (fh, _ino, attr) = fixture
        .fs
        .create_node(ROOT_INO, OsStr::new("f"), 0o644, 0, true)
        .unwrap();
    let fh = fh.unwrap();
    fixture.fs.write_entry(fh, 0, b"abc").unwrap();
    fixture.fs.release_entry(fh);
    assert_eq!(fixture.store.pending_counts().writes, 1);
    // Drain the first upload so the rewrite is visibly a second one.
    assert_eq!(queued_write(&fixture).as_deref(), Some("f"));
    fixture.store.finish_write("f", true);

    let fh = fixture
        .fs
        .open_entry(attr.ino, OpenFlags(libc::O_WRONLY | libc::O_TRUNC))
        .unwrap();
    fixture.fs.release_entry(fh);
    assert_eq!(fixture.store.pending_counts().writes, 1);
    assert_eq!(std::fs::read(fixture.backing.join("f")).unwrap(), b"");
}

#[test]
fn chmod_and_utimes_persist_metadata_without_content_uploads() {
    let fixture = fixture(vec![vfile("a.txt", 1, true)]);
    hydrate(&fixture, "a.txt", b"x");
    let ino = lookup_ino(&fixture, "a.txt");

    let attr = fixture
        .fs
        .setattr_entry(ino, Some(0o755), None, None, None, None, None, None)
        .unwrap();
    assert_eq!(attr.perm, 0o755);
    let change = fixture.store.next_metadata_request().unwrap();
    assert_eq!(change.rel, "a.txt");
    assert_eq!(change.mode, Some(0o755));

    let when = UNIX_EPOCH + Duration::from_secs(1_234_567);
    let attr = fixture
        .fs
        .setattr_entry(
            ino,
            None,
            Some(1000),
            Some(1000),
            None,
            None,
            Some(TimeOrNow::SpecificTime(when)),
            None,
        )
        .unwrap();
    assert_eq!(attr.mtime, when);
    let change = fixture.store.next_metadata_request().unwrap();
    assert_eq!(change.mtime, Some(1_234_567));
    assert_eq!(
        fixture.store.pending_counts().writes,
        0,
        "metadata-only setattr must not queue a revision"
    );
}

#[test]
fn statfs_never_answers_zeros() {
    let fixture = fixture(Vec::new());
    let stats = fixture.fs.statfs_data();
    assert!(stats.blocks > 0);
    assert!(stats.bsize > 0);
    assert!(stats.frsize > 0);
    assert!(stats.namelen >= 255);

    let synthetic = super::synthetic_statfs();
    assert!(synthetic.blocks > 0);
    assert!(synthetic.bfree > 0);
    assert!(synthetic.bavail > 0);
    assert!(synthetic.files > 0);
    assert!(synthetic.bsize > 0);
}

#[test]
fn opening_a_directory_returns_the_zero_handle_and_proxy_is_eisdir() {
    let fixture = fixture(vec![vdir("dir")]);
    let dir_ino = lookup_ino(&fixture, "dir");
    assert_eq!(
        fixture
            .fs
            .open_entry(dir_ino, OpenFlags(libc::O_RDONLY))
            .unwrap(),
        FileHandle(0)
    );
    assert_eq!(
        fixture
            .fs
            .open_entry(STATE_PROXY_INO, OpenFlags(libc::O_RDONLY))
            .unwrap_err(),
        Errno::EISDIR
    );
}

#[test]
fn overlay_retires_when_the_snapshot_covers_the_path() {
    let fixture = fixture(Vec::new());
    let (fh, _ino, attr) = fixture
        .fs
        .create_node(ROOT_INO, OsStr::new("new.txt"), 0o644, 0, true)
        .unwrap();
    let fh = fh.unwrap();
    fixture.fs.write_entry(fh, 0, b"body").unwrap();
    fixture.fs.release_entry(fh);
    assert!(fixture.fs.overlay_entry("new.txt").is_some());
    // Engine order: drain the queued upload, finish it, republish.
    let _ = fixture.store.next_work_request().unwrap();
    fixture.store.finish_write("new.txt", true);

    publish(&fixture.store, vec![vfile("new.txt", 4, true)]);
    let attr_now = fixture.fs.getattr_entry(attr.ino, None).unwrap();
    assert_eq!(attr_now.size, 4);
    assert!(
        fixture.fs.overlay_entry("new.txt").is_none(),
        "the snapshot's row is authoritative once it arrives"
    );
    let entries = names(fixture.fs.readdir_entries(ROOT_INO).unwrap());
    assert_eq!(
        entries.iter().filter(|name| *name == "new.txt").count(),
        1,
        "a covered overlay entry must not list twice"
    );
}
