//! Process-lifetime per-root advisory locking (coexistence contract).
//!
//! The lock lives at the canonical external state directory,
//! `<state-dir>/engine.lock`, independently of the control-socket path. Both
//! mirror and placeholder modes use it, so every engine implementation that
//! shares the external layout contends on the same identity for a root. It
//! closes the duplicate-engine gap the app's single-instance lock cannot:
//! a second engine launched with a different socket (or a stale supervised
//! engine) must not open the same SQLite DB or FUSE root.
//!
//! Semantics match `engine-go/internal/engine/root_lock.go`:
//! - `flock(2)` `LOCK_EX|LOCK_NB`, so acquisition never blocks;
//! - the descriptor is held for the process lifetime and closed on drop
//!   (RAII); the kernel also releases the flock on process exit;
//! - the lock file is never removed (deleting it would let a second process
//!   lock a fresh inode while another still holds the old one);
//! - PID/root holder metadata is written best-effort for the next process's
//!   error message.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use thiserror::Error;

/// Advisory lock file inside the canonical per-root state directory.
pub const ROOT_LOCK_FILE: &str = "engine.lock";

/// Failure to acquire the per-root lock.
#[derive(Debug, Error)]
pub enum RootLockError {
    /// Another live engine already holds the lock for this root.
    #[error(
        "sync root is already in use by another engine: root {root} (lock {path}; {holder}); \
         stop the other engine or use a different --root"
    )]
    Locked {
        root: String,
        path: String,
        holder: String,
    },
    /// Any other open/flock failure.
    #[error("{context}: {source}")]
    Io {
        context: String,
        #[source]
        source: std::io::Error,
    },
}

impl RootLockError {
    /// Reports the expected duplicate-process outcome (`errors.Is` in Go).
    #[allow(dead_code)]
    pub fn is_locked(&self) -> bool {
        matches!(self, RootLockError::Locked { .. })
    }
}

/// A held per-root advisory lock. Keep it alive for as long as the engine
/// uses the root; dropping it releases the lock.
#[derive(Debug)]
pub struct RootLock {
    file: Option<File>,
    #[allow(dead_code)]
    root: PathBuf,
    path: PathBuf,
}

impl RootLock {
    /// Canonical sync root this lock belongs to.
    #[allow(dead_code)]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Lock file path inside the per-root external state directory.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Explicitly releases the lock (dropping does the same).
    pub fn close(mut self) -> std::io::Result<()> {
        self.release()
    }

    fn release(&mut self) -> std::io::Result<()> {
        let Some(file) = self.file.take() else {
            return Ok(());
        };
        // SAFETY: `file` owns the descriptor for the duration of the call.
        unsafe {
            libc::flock(file.as_raw_fd(), libc::LOCK_UN);
        }
        file.sync_all()
    }
}

impl Drop for RootLock {
    fn drop(&mut self) {
        let _ = self.release();
    }
}

/// Takes the non-blocking advisory lock for `root`.
///
/// The root is canonicalized like `layout::prepare_layout` (create, then
/// resolve symlinks) so a symlinked spelling and its target map to the same
/// state directory. It deliberately does not call `prepare_layout`: that may
/// adopt a legacy DB (a write) before the lock is held.
pub fn acquire(root: impl AsRef<Path>) -> Result<RootLock, RootLockError> {
    let root = canonical_root(root.as_ref());
    let state_dir = crate::layout::engine_state_dir(&root);
    std::fs::create_dir_all(&state_dir).map_err(|source| RootLockError::Io {
        context: format!("create engine state dir {}", state_dir.display()),
        source,
    })?;
    let path = state_dir.join(ROOT_LOCK_FILE);

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)
        .map_err(|source| RootLockError::Io {
            context: format!("open root lock {}", path.display()),
            source,
        })?;

    // SAFETY: `file` owns a valid descriptor for the duration of the call.
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if result != 0 {
        let source = std::io::Error::last_os_error();
        let holder = describe_holder(&mut file);
        drop(file);
        if source.raw_os_error() == Some(libc::EWOULDBLOCK)
            || source.raw_os_error() == Some(libc::EAGAIN)
        {
            return Err(RootLockError::Locked {
                root: root.display().to_string(),
                path: path.display().to_string(),
                holder,
            });
        }
        return Err(RootLockError::Io {
            context: format!("lock sync root {} at {}", root.display(), path.display()),
            source,
        });
    }

    // Best-effort holder metadata for the next process's error message. A
    // write failure does not weaken the lock itself.
    let _ = file.set_len(0);
    let _ = file.seek(SeekFrom::Start(0));
    let _ = write!(
        file,
        "pid={}\nroot={}\n",
        std::process::id(),
        root.display()
    );
    let _ = file.sync_all();

    Ok(RootLock {
        file: Some(file),
        root,
        path,
    })
}

/// Resolves the same path the layout keys the state directory off.
fn canonical_root(root: &Path) -> PathBuf {
    match std::fs::canonicalize(root) {
        Ok(path) => path,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if std::fs::create_dir_all(root).is_ok()
                && let Ok(path) = std::fs::canonicalize(root)
            {
                return path;
            }
            lexical_absolute(root)
        }
        // An existing but unreachable root must reach mount preflight, which
        // reports the specific failure instead of an opaque pre-start exit.
        Err(_) => lexical_absolute(root),
    }
}

fn lexical_absolute(root: &Path) -> PathBuf {
    std::path::absolute(root).unwrap_or_else(|_| root.to_path_buf())
}

fn describe_holder(file: &mut File) -> String {
    if file.seek(SeekFrom::Start(0)).is_err() {
        return "holder unknown".to_owned();
    }
    let mut text = String::new();
    let result = (&mut *file).take(512).read_to_string(&mut text);
    if result.is_err() {
        return "holder unknown".to_owned();
    }
    let fields: Vec<&str> = text.split_whitespace().collect();
    if fields.is_empty() {
        "holder unknown".to_owned()
    } else {
        format!("held by {}", fields.join(" "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::test_support::EnvScope;
    use crate::layout;

    fn isolated_xdg() -> (EnvScope, tempfile::TempDir) {
        let mut env = EnvScope::new();
        let temp = tempfile::tempdir().expect("tempdir");
        env.set("XDG_DATA_HOME", temp.path().join("data"));
        (env, temp)
    }

    #[test]
    fn same_root_is_rejected_with_pid_and_lock_path() {
        let (_env, temp) = isolated_xdg();
        let root = temp.path().join("sync-root");

        let first = acquire(&root).expect("first lock");
        let expected_path = layout::engine_state_dir(first.root()).join(ROOT_LOCK_FILE);
        assert_eq!(first.path(), expected_path);

        let error = acquire(&root).expect_err("second lock must fail");
        assert!(error.is_locked(), "error = {error}");
        let message = error.to_string();
        assert!(message.contains(&expected_path.display().to_string()));
        assert!(message.contains("pid="));

        first.close().expect("release first lock");
        let third = acquire(&root).expect("lock after release");
        third.close().expect("release third lock");
    }

    #[test]
    fn different_roots_do_not_contend() {
        let (_env, temp) = isolated_xdg();
        let a = acquire(temp.path().join("root-a")).expect("root-a");
        let b = acquire(temp.path().join("root-b")).expect("root-b");
        assert_ne!(a.path(), b.path());
        assert_ne!(a.root(), b.root());
    }

    #[test]
    fn symlink_alias_canonicalizes_to_the_same_lock() {
        let (_env, temp) = isolated_xdg();
        let real = temp.path().join("real-root");
        std::fs::create_dir_all(&real).expect("real root");
        let alias = temp.path().join("alias-root");
        std::os::unix::fs::symlink(&real, &alias).expect("symlink");

        let locked = acquire(&real).expect("real lock");
        let error = acquire(&alias).expect_err("alias must contend");
        assert!(error.is_locked(), "error = {error}");
        drop(locked);
    }

    #[test]
    fn lock_file_records_the_holder_root() {
        let (_env, temp) = isolated_xdg();
        let root = temp.path().join("sync-root");
        let lock = acquire(&root).expect("lock");
        let contents = std::fs::read_to_string(lock.path()).expect("read lock metadata");
        assert!(contents.contains(&format!("pid={}", std::process::id())));
        assert!(contents.contains("root="));
    }
}
