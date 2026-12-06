//! Legacy adoption and direction-aware layout conversion (F5).
//!
//! Switching to placeholders moves every tracked file into the backing cache
//! (hydrated, no re-download) and adopts untracked leftovers as dirty pending
//! uploads so nothing is stranded under the future mount. Switching to mirror
//! moves hydrated backing files back into the root; placeholders without
//! backing content are re-downloaded by the normal materialization pass.
//!
//! Idempotent through a direction-aware `.layout-converted` marker, crash
//! restartable, and conservative: a failed move leaves content where it is for
//! the normal sync machinery to reconcile, and nothing is ever deleted.

use crate::domain::path::{is_internal_path, is_temp_file, to_rel};
use crate::layout::{LAYOUT_CONVERTED_FILE, Result, SessionLayout, SyncMode};
use crate::state::{NodeKind, NodeRow, StateDb, SyncState};
use sha1::{Digest, Sha1};
use std::fs;
use std::io::{self, Read};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

pub use crate::domain::path::to_abs;

/// Moves content between the mirror layout (root) and the placeholders layout
/// (backing cache).
pub fn convert_layout(
    db: &StateDb,
    root: &Path,
    backing_dir: &Path,
    target: SyncMode,
) -> Result<()> {
    let marker = backing_dir.join(LAYOUT_CONVERTED_FILE);
    if let Ok(data) = fs::read_to_string(&marker)
        && SyncMode::from_meta_value(data.trim(), true) == Some(target)
    {
        return Ok(());
    }
    fs::create_dir_all(backing_dir)?;
    let rows = db.all_nodes()?;
    let to_placeholders = target == SyncMode::Placeholders;
    let mut moved = 0usize;

    for row in &rows {
        if !row.is_file() {
            continue;
        }
        let in_root = to_abs(root, &row.local_path);
        let in_backing = to_abs(backing_dir, &row.local_path);
        let (from, to) = if to_placeholders {
            (in_root, in_backing)
        } else {
            (in_backing, in_root)
        };
        if !is_regular_file(&from) {
            continue;
        }
        if fs::symlink_metadata(&to).is_ok() {
            continue; // destination exists: never overwrite
        }
        match move_file(&from, &to) {
            Ok(()) => moved += 1,
            Err(error) => eprintln!(
                "mode: layout move {} failed: {error} (leaving in place for sync to reconcile)",
                row.local_path
            ),
        }
    }

    if to_placeholders {
        moved += adopt_untracked(db, root, backing_dir)?;
        // Empty tracked dirs would linger forever (placeholder mode never
        // materializes dirs); prune the ones that are empty.
        for row in &rows {
            if row.is_file() {
                continue;
            }
            let _ = fs::remove_dir(to_abs(root, &row.local_path));
        }
    }

    fs::write(&marker, target.as_meta_value())?;
    if moved > 0 {
        eprintln!(
            "mode: local layout converted to {} ({moved} files moved)",
            target.as_meta_value()
        );
    }
    Ok(())
}

/// Runs conversion when the session uses the external backing cache (the only
/// case conversion is possible). Callers log-and-continue on error.
pub fn convert_layout_for_session(db: &StateDb, layout: &SessionLayout) -> Result<()> {
    if !layout.use_external {
        return Ok(());
    }
    convert_layout(db, &layout.root, &layout.backing_dir, layout.effective_mode)
}

/// Moves every on-disk file without a DB row into the backing cache and
/// registers it dirty (pending upload).
fn adopt_untracked(db: &StateDb, root: &Path, backing_dir: &Path) -> Result<usize> {
    let mut stack = vec![root.to_path_buf()];
    let mut adopted = 0usize;
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue; // unreadable dir: leave it; never fail adoption
        };
        let mut entries: Vec<_> = entries.filter_map(std::result::Result::ok).collect();
        entries.sort_by_key(|entry| entry.file_name());
        let mut dirs = Vec::new();
        for entry in entries {
            let path = entry.path();
            let Some(rel) = to_rel(root, &path) else {
                continue;
            };
            if is_internal_path(&rel) || is_temp_file(&rel) {
                continue; // temps are swept by crash recovery, never adopted
            }
            let Ok(info) = fs::symlink_metadata(&path) else {
                continue;
            };
            if info.is_dir() {
                dirs.push(path);
                continue;
            }
            if !info.file_type().is_file() {
                continue; // symlinks/specials: never follow, never adopt
            }
            if db.node_by_path(&rel)?.is_some() {
                continue;
            }
            let destination = to_abs(backing_dir, &rel);
            if let Err(error) = move_file(&path, &destination) {
                eprintln!("mode: adoption move {rel} failed: {error} (leaving in place)");
                continue;
            }
            let (sha1, size) = sha1_file(&destination);
            let (mtime, mode) = match fs::metadata(&destination) {
                Ok(metadata) => (
                    metadata.modified().ok().and_then(unix_seconds),
                    Some(metadata.permissions().mode() & 0o777),
                ),
                Err(_) => (None, None),
            };
            let name = rel.rsplit('/').next().unwrap_or(&rel).to_owned();
            db.upsert_node(&NodeRow {
                local_path: rel.clone(),
                node_uid: format!("pending:{rel}"),
                parent_uid: None,
                name,
                kind: NodeKind::File,
                size: Some(size),
                sha1: Some(sha1),
                mtime,
                mode,
                sync_state: SyncState::Dirty,
                pinned: false,
                synced_sha1: None,
            })?;
            adopted += 1;
        }
        for dir in dirs {
            stack.push(dir);
        }
    }
    Ok(adopted)
}

fn unix_seconds(time: std::time::SystemTime) -> Option<i64> {
    time.duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|duration| duration.as_secs() as i64)
}

/// Moves a file, falling back to copy+delete across filesystems.
///
/// The copy fallback verifies the byte size before deleting the source, so a
/// failed copy never loses content.
pub fn move_file(from: &Path, to: &Path) -> io::Result<()> {
    if let Some(parent) = to.parent() {
        fs::create_dir_all(parent)?;
    }
    match fs::rename(from, to) {
        Ok(()) => Ok(()),
        Err(error) if error.raw_os_error() == Some(libc::EXDEV) => {
            let source = fs::metadata(from)?;
            let copied = fs::copy(from, to)?;
            if copied != source.len() {
                let _ = fs::remove_file(to);
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("copy size mismatch: {} → {}", source.len(), copied),
                ));
            }
            fs::remove_file(from)
        }
        Err(error) => Err(error),
    }
}

fn is_regular_file(path: &Path) -> bool {
    fs::metadata(path)
        .map(|metadata| metadata.is_file())
        .unwrap_or(false)
}

/// Streams a file and returns `(lowercase hex SHA-1, byte length)`.
///
/// On error it returns `("", 0)`, matching the Go adoption path: the row still
/// registers with an empty hash and uploads on the normal machinery.
pub fn sha1_file(path: &Path) -> (String, i64) {
    let Ok(mut file) = fs::File::open(path) else {
        return (String::new(), 0);
    };
    let mut hasher = Sha1::new();
    let mut size = 0i64;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => {
                hasher.update(&buffer[..read]);
                size += read as i64;
            }
            Err(_) => return (String::new(), 0),
        }
    }
    (hex_lower(&hasher.finalize()), size)
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}
