//! Sidecar discovery and child lifecycle: spawn failure, group membership,
//! graceful stdin-EOF exit, kill+reap, and no orphan child.

#[allow(dead_code)]
#[path = "../src/sidecar/mod.rs"]
mod sidecar;

use std::ffi::OsStr;
use std::path::PathBuf;
use std::time::Duration;

use sidecar::spawn::{
    candidate_dirs_with, is_launchable, spawn_sidecar, spawn_sidecar_process, split_cmd,
};

fn process_exists(pid: u32) -> bool {
    PathBuf::from(format!("/proc/{pid}")).exists()
}

#[test]
fn split_cmd_matches_whitespace_rules() {
    let (program, args) = split_cmd(OsStr::new("node sidecar/dist/index.js")).unwrap();
    assert_eq!(program, "node");
    assert_eq!(args, vec!["sidecar/dist/index.js"]);
    assert!(split_cmd(OsStr::new("   ")).is_err());
}

#[test]
fn launchability_matches_installed_layouts() {
    let temp = tempfile::tempdir().unwrap();

    let dist_only = temp.path().join("dist-only");
    std::fs::create_dir_all(dist_only.join("dist")).unwrap();
    std::fs::write(dist_only.join("dist/index.js"), []).unwrap();
    assert!(is_launchable(&dist_only));

    let source = temp.path().join("source");
    std::fs::create_dir_all(source.join("src")).unwrap();
    std::fs::write(source.join("src/index.ts"), []).unwrap();
    assert!(!is_launchable(&source), "src needs node_modules");
    std::fs::create_dir_all(source.join("node_modules")).unwrap();
    assert!(is_launchable(&source));
}

#[test]
fn discovery_covers_share_xdg_and_repo_paths() {
    let exe_dir = PathBuf::from("/opt/proton-drive-sync/bin");
    let dirs = candidate_dirs_with(
        Some(&exe_dir),
        None,
        Some(OsStr::new("/home/user/.local/share")),
    );
    assert_eq!(dirs[0], PathBuf::from("/opt/proton-drive-sync/bin/sidecar"));
    assert_eq!(
        dirs[1],
        PathBuf::from("/opt/proton-drive-sync/bin/../sidecar")
    );
    assert_eq!(
        dirs[2],
        PathBuf::from("/opt/proton-drive-sync/bin/../share/proton-drive-sync/sidecar")
    );
    assert_eq!(
        dirs[3],
        PathBuf::from("/home/user/.local/share/proton-drive-sync/sidecar")
    );
    assert_eq!(dirs[4], PathBuf::from("sidecar"));

    let with_env = candidate_dirs_with(Some(&exe_dir), Some(OsStr::new("/tmp/sc")), None);
    assert_eq!(with_env[0], PathBuf::from("/tmp/sc"));
}

#[tokio::test]
async fn missing_program_is_a_spawn_error() {
    let error =
        match spawn_sidecar_process(OsStr::new("/nonexistent/pds-sidecar-for-test"), &[], None)
            .await
        {
            Ok(_) => panic!("spawn must fail"),
            Err(error) => error,
        };
    assert_eq!(error.kind(), sidecar::ErrorKind::Spawn);
    assert!(!error.is_connection_lost());
}

#[tokio::test]
async fn explicit_command_spawns_and_shuts_down_cleanly() {
    let spawned = spawn_sidecar(Some(OsStr::new("cat")))
        .await
        .expect("command must spawn");
    let pid = spawned.child.id().expect("child pid");
    assert!(process_exists(pid));

    // The Node child must stay in the engine's process group so adapter group
    // cleanup covers it.
    unsafe {
        assert_eq!(
            libc::getpgid(pid as i32),
            libc::getpgid(0),
            "sidecar must inherit the engine process group"
        );
    }

    spawned.shutdown_with_grace(Duration::from_secs(2)).await;
    assert!(!process_exists(pid), "child must be reaped after shutdown");
}

#[tokio::test]
async fn wedged_child_is_killed_and_reaped() {
    // Ignores stdin EOF; only a kill stops it. A system executable avoids a
    // temporary-script ETXTBSY race under parallel process-test load.
    let spawned = spawn_sidecar(Some(OsStr::new("sleep 30")))
        .await
        .expect("command must spawn");
    let pid = spawned.child.id().expect("child pid");
    assert!(process_exists(pid));

    spawned
        .shutdown_with_grace(Duration::from_millis(100))
        .await;
    assert!(
        !process_exists(pid),
        "wedged child must be killed and reaped, not orphaned"
    );
}

#[tokio::test]
async fn pds_sidecar_cmd_style_command_line_is_split() {
    // This test covers whitespace splitting, not script execution. Using a
    // system executable avoids a temporary-script ETXTBSY race under parallel
    // process-test load while preserving the same stdin/stdout lifecycle.
    let spawned = spawn_sidecar(Some(OsStr::new("cat -")))
        .await
        .expect("command line must spawn");
    let pid = spawned.child.id().expect("child pid");
    spawned.shutdown_with_grace(Duration::from_secs(2)).await;
    assert!(!process_exists(pid));
}
