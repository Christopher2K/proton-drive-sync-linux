//! Root-relative path vocabulary shared by the sync pipeline.
//!
//! The sync root stores paths in SQLite as root-relative, `/`-separated
//! strings. This module owns the rules that decide whether a path is safe to
//! touch: engine-internal names, transient transfer temps, filesystem limits,
//! and the absolute↔relative conversion used by the watcher and remote events.

use sha1::{Digest, Sha1};
use std::path::{Component, Path, PathBuf};

/// Engine-private directory inside the sync root.
pub const STATE_DIR: &str = ".pds";
/// FUSE placeholder backing cache directory.
pub const VFS_BACKING_DIR: &str = ".pds-vfs-backing";

/// Linux `PATH_MAX` including the terminating NUL.
pub const PATH_MAX_BYTES: usize = 4096;
/// Linux `NAME_MAX` for a single path component.
pub const NAME_MAX_BYTES: usize = 255;

/// Reports whether `rel` is engine state or the VFS backing cache.
///
/// Applies to the entry itself and everything below it. The sync pipeline
/// must never upload, trash, adopt, or follow these paths.
pub fn is_internal_path(rel: &str) -> bool {
    let rel = rel.trim_end_matches('/');
    rel == STATE_DIR
        || rel.starts_with(&format!("{STATE_DIR}/"))
        || rel == VFS_BACKING_DIR
        || rel.starts_with(&format!("{VFS_BACKING_DIR}/"))
}

/// Returns the reserved top-level name a path belongs to, if any.
///
/// Used to report each reserved name once in Activity rather than once per
/// path.
pub fn reserved_name(rel: &str) -> Option<&'static str> {
    if rel == STATE_DIR || rel.starts_with(&format!("{STATE_DIR}/")) {
        Some(STATE_DIR)
    } else if rel == VFS_BACKING_DIR || rel.starts_with(&format!("{VFS_BACKING_DIR}/")) {
        Some(VFS_BACKING_DIR)
    } else {
        None
    }
}

/// Reports whether `rel` is a transient transfer temp.
///
/// Only exact engine-owned shapes count:
///
/// - `.pds-<40 lowercase hex>.pds-part` — the hashed download sibling built
///   by [`transfer_temp_rel`], and the only shape startup sweeping removes.
/// - `*.pdstmp-<uuid36>` — the sidecar's in-flight download suffix.
///
/// A user file is never treated as a temp merely because it ends in
/// `.pds-part` (`user.pds-part`, `.pds-notes.pds-part`, or
/// `not-a-temp.pds-part.md` all sync normally).
pub fn is_temp_file(rel: &str) -> bool {
    let name = file_name(rel);
    is_engine_part_temp_name(name) || is_sidecar_download_temp_name(name)
}

/// Reports whether a single file name is the exact hashed download temp this
/// engine creates (`.pds-<sha1 hex>.pds-part`).
///
/// Startup sweeping uses this name-level predicate so it can never delete a
/// user file that merely carries the `.pds-part` suffix.
pub fn is_engine_part_temp_name(name: &str) -> bool {
    let Some(hash) = name
        .strip_prefix(".pds-")
        .and_then(|rest| rest.strip_suffix(".pds-part"))
    else {
        return false;
    };
    hash.len() == 40
        && hash
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_sidecar_download_temp_name(name: &str) -> bool {
    let Some(i) = name.rfind(".pdstmp-") else {
        return false;
    };
    if i == 0 {
        return false;
    }
    let id = &name[i + ".pdstmp-".len()..];
    if id.len() != 36 {
        return false;
    }
    id.bytes().enumerate().all(|(index, byte)| match index {
        8 | 13 | 18 | 23 => byte == b'-',
        _ => byte.is_ascii_hexdigit(),
    })
}

fn file_name(rel: &str) -> &str {
    rel.rsplit('/').next().unwrap_or(rel)
}

/// Builds the hashed temp sibling used for an in-progress download of `rel`
/// (`.pds-<sha1(rel)>.pds-part` in the same directory).
pub fn transfer_temp_rel(rel: &str) -> String {
    let digest = Sha1::digest(rel.as_bytes());
    let name = format!(".pds-{}.pds-part", hex_lower(&digest));
    match rel.rfind('/') {
        Some(i) => format!("{}{name}", &rel[..=i]),
        None => name,
    }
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

/// Joins a root-relative, `/`-separated path onto an absolute base.
pub fn to_abs(base: &Path, rel: &str) -> PathBuf {
    let mut path = base.to_path_buf();
    for component in rel.split('/') {
        if component.is_empty() || component == "." {
            continue;
        }
        if component == ".." {
            path.pop();
            continue;
        }
        path.push(component);
    }
    path
}

/// Reports why `rel` cannot be materialized under `base`, if it cannot.
///
/// Checks each component against `NAME_MAX` and the joined path against
/// `PATH_MAX`. The rest of the sync continues when this fires; callers surface
/// the reason once as a `Skipped` activity.
pub fn path_limit_reason(base: &Path, rel: &str) -> Option<String> {
    for component in rel.split('/') {
        if component.len() > NAME_MAX_BYTES {
            return Some(format!(
                "name component is {} bytes (NAME_MAX {}); skipped",
                component.len(),
                NAME_MAX_BYTES
            ));
        }
    }
    let length = to_abs(base, rel).as_os_str().as_encoded_bytes().len();
    if length >= PATH_MAX_BYTES {
        return Some(format!(
            "path is {length} bytes (PATH_MAX {PATH_MAX_BYTES}); skipped"
        ));
    }
    None
}

/// Classification of an absolute path against the sync root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelCheck {
    /// A well-formed, root-relative, `/`-separated path (may be empty for
    /// the root itself).
    Valid(String),
    /// A path component is not valid UTF-8; carries the raw relative bytes.
    NotUtf8(Vec<u8>),
    /// The path is outside the root.
    Outside,
}

/// Classifies `path` against `root` (the watcher/scan entry point).
pub fn classify_rel(root: &Path, path: &Path) -> RelCheck {
    let Ok(relative) = path.strip_prefix(root) else {
        return RelCheck::Outside;
    };
    let mut parts: Vec<&str> = Vec::new();
    for component in relative.components() {
        match component {
            Component::Normal(part) => match part.to_str() {
                Some(part) if !part.contains('\u{fffd}') => parts.push(part),
                _ => {
                    return RelCheck::NotUtf8(relative.as_os_str().as_encoded_bytes().to_vec());
                }
            },
            Component::CurDir => {}
            _ => return RelCheck::Outside,
        }
    }
    RelCheck::Valid(parts.join("/"))
}

/// Returns the root-relative `/`-separated form of `path`, excluding the root
/// itself.
pub fn to_rel(root: &Path, path: &Path) -> Option<String> {
    match classify_rel(root, path) {
        RelCheck::Valid(rel) if !rel.is_empty() => Some(rel),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn internal_paths_cover_the_subtree_only() {
        assert!(is_internal_path(".pds"));
        assert!(is_internal_path(".pds/state.db"));
        assert!(is_internal_path(".pds-vfs-backing"));
        assert!(is_internal_path(".pds-vfs-backing/docs/a.txt"));
        assert!(!is_internal_path("not-a-temp.pds-part.md"));
        assert!(!is_internal_path(".pds-user/file"));
        assert_eq!(reserved_name(".pds/state.db"), Some(".pds"));
        assert_eq!(
            reserved_name(".pds-vfs-backing/x"),
            Some(".pds-vfs-backing")
        );
        assert_eq!(reserved_name("docs/a.txt"), None);
    }

    #[test]
    fn temp_names_match_exact_shapes() {
        assert!(is_temp_file(
            ".pds-da39a3ee5e6b4b0d3255bfef95601890afd80709.pds-part"
        ));
        assert!(is_temp_file(
            "docs/.pds-0123456789abcdef0123456789abcdef01234567.pds-part"
        ));
        assert!(is_temp_file(
            "docs/report.pdstmp-123e4567-e89b-12d3-a456-426614174000"
        ));
        // Exact engine-owned hashed shape only.
        assert!(is_engine_part_temp_name(
            ".pds-da39a3ee5e6b4b0d3255bfef95601890afd80709.pds-part"
        ));
        assert!(!is_engine_part_temp_name(".pds-abc123.pds-part"));
        assert!(!is_engine_part_temp_name(
            ".pds-DA39A3EE5E6B4B0D3255BFEF95601890AFD80709.pds-part"
        ));
        assert!(!is_engine_part_temp_name(
            ".pds-da39a3ee5e6b4b0d3255bfef95601890afd80709.pds-part.bak"
        ));
        // A bare `.pds-part` suffix is a user file, never a temp.
        for user in [
            "user.pds-part",
            "report.pds-part",
            "docs/user.pds-part",
            ".pds-notes.pds-part",
            ".pds-abc123.pds-part",
            ".pds-.pds-part",
            ".pds-da39a3ee5e6b4b0d3255bfef95601890afd8070.pds-part",
            ".pds-da39a3ee5e6b4b0d3255bfef95601890afd80709a.pds-part",
            ".pds-da39a3ee5e6b4b0d3255bfef95601890afd8070g.pds-part",
            "not-a-temp.pds-part.md",
            "report.pds-part.bak",
        ] {
            assert!(!is_temp_file(user), "{user} must be a user file");
        }
        assert!(!is_temp_file(
            ".pdstmp-123e4567-e89b-12d3-a456-426614174000"
        ));
        assert!(!is_temp_file(
            "report.pdstmp-123e4567-e89b-12d3-a456-42661417400"
        ));
        assert!(!is_temp_file(
            "report.pdstmp-123e4567-e89b-12d3-a456-42661417400z"
        ));
    }

    #[test]
    fn transfer_temp_is_a_hashed_sibling() {
        let temp = transfer_temp_rel("docs/report.pdf");
        assert!(temp.starts_with("docs/.pds-"));
        assert!(temp.ends_with(".pds-part"));
        assert_eq!(temp, transfer_temp_rel("docs/report.pdf"));
        assert_ne!(temp, transfer_temp_rel("docs/other.pdf"));
        assert!(is_temp_file(&temp));
        assert_eq!(
            transfer_temp_rel("root.txt"),
            format!(".pds-{}.pds-part", {
                let mut hasher = Sha1::new();
                hasher.update(b"root.txt");
                hex_lower(&hasher.finalize())
            })
        );
    }

    #[test]
    fn relative_paths_roundtrip_and_reject_outside() {
        let root = Path::new("/sync/root");
        let check = classify_rel(root, Path::new("/sync/root/docs/a.txt"));
        assert_eq!(check, RelCheck::Valid("docs/a.txt".to_owned()));
        assert_eq!(classify_rel(root, root), RelCheck::Valid(String::new()));
        assert_eq!(
            classify_rel(root, Path::new("/sync/rooted/a.txt")),
            RelCheck::Outside
        );
        assert_eq!(
            to_abs(root, "docs/a.txt"),
            PathBuf::from("/sync/root/docs/a.txt")
        );
        assert_eq!(to_abs(root, ""), PathBuf::from("/sync/root"));
        assert_eq!(
            to_rel(root, Path::new("/sync/root/docs/a.txt")).as_deref(),
            Some("docs/a.txt")
        );
        assert_eq!(to_rel(root, root), None);
    }

    #[test]
    fn path_limits_report_name_and_path_edges() {
        let root = Path::new("/tmp/root");
        let ok_name = "x".repeat(NAME_MAX_BYTES);
        assert_eq!(path_limit_reason(root, &ok_name), None);
        let long_name = "x".repeat(NAME_MAX_BYTES + 1);
        let reason = path_limit_reason(root, &long_name).expect("name limit");
        assert!(reason.contains("NAME_MAX 255"));

        let deep = std::iter::repeat_n("d".repeat(60), 70)
            .collect::<Vec<_>>()
            .join("/");
        let reason = path_limit_reason(root, &deep).expect("path limit");
        assert!(reason.contains("PATH_MAX 4096"));
    }
}
