//! Atomic replacement of small XDG files.
//!
//! Settings and autostart entries are rewritten in place by other desktop
//! software too. A same-directory temporary file plus `rename(2)` means a
//! reader never sees a half-written file, even if the app is killed during
//! the save.

use std::{
    ffi::{OsStr, OsString},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Replaces `path` with `bytes`, creating its parent directory.
///
/// The temporary file is created in the destination directory so the final
/// rename stays on one filesystem. The file is visible to other users (XDG
/// config files are not secrets), and a directory `fsync` makes the rename
/// durable where the filesystem supports it.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "the path has no parent directory",
        )
    })?;
    fs::create_dir_all(parent)?;

    let name = path.file_name().unwrap_or_else(|| OsStr::new("settings"));
    let mut collision = None;
    for _ in 0..32 {
        let nonce = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let mut temporary_name = OsString::from(".");
        temporary_name.push(name);
        temporary_name.push(format!(".{}.{}.tmp", std::process::id(), nonce));
        let temporary = parent.join(temporary_name);

        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o644);
        }

        match options.open(&temporary) {
            Ok(mut file) => {
                let written = file.write_all(bytes).and_then(|()| file.sync_all());
                drop(file);
                if let Err(error) = written {
                    let _ = fs::remove_file(&temporary);
                    return Err(error);
                }
                if let Err(error) = fs::rename(&temporary, path) {
                    let _ = fs::remove_file(&temporary);
                    return Err(error);
                }
                // Best effort: not every filesystem lets a directory be
                // fsynced, and the rename already succeeded.
                let _ = File::open(parent).and_then(|directory| directory.sync_all());
                return Ok(());
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => collision = Some(error),
            Err(error) => return Err(error),
        }
    }

    Err(collision.unwrap_or_else(|| {
        io::Error::other("could not create a temporary file for the atomic write")
    }))
}
