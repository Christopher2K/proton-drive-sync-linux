//! XDG state layout, per-root keys, sync-mode/cache-cap precedence, legacy
//! adoption, and direction-aware layout conversion.
//!
//! The Go engine (`engine-go/internal/mode`) is the behavioral contract.
//! Engine state for a root lives at:
//!
//! ```text
//! $XDG_DATA_HOME/proton-drive-sync/roots/<root-key>/
//!   state.db
//!   backing/          VFS placeholder content
//!   root              canonical root marker
//!   engine.lock       advisory per-root lock
//! ```

// Layout conversion runs from the session before bootstrap.
pub mod convert;

#[cfg(test)]
pub use convert::convert_layout;
pub use convert::convert_layout_for_session;

use crate::state::{StateDb, StateResult};
use rusqlite::OptionalExtension;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use thiserror::Error;

/// Direction-aware marker inside the backing dir recording which layout the
/// last conversion produced.
pub const LAYOUT_CONVERTED_FILE: &str = ".layout-converted";

/// Directory name this product keeps its config/state under.
pub const APP_DIR: &str = "proton-drive-sync";
/// Per-root state directories under the app data dir.
pub const ROOTS_DIR: &str = "roots";

/// `meta` key holding the persisted sync mode.
pub const META_SYNC_MODE: &str = "sync_mode";
/// Environment variable overriding the persisted mode for one session.
pub const ENV_SYNC_MODE: &str = "PDS_SYNC_MODE";
/// `meta` key holding the persisted cache cap; `unlimited` disables eviction.
// Mode/cache persistence and conversion helpers are the bootstrap/settings
// seam; resolve_session_layout/resolve_cache_cap are the runtime paths.
#[allow(dead_code)]
pub const META_CACHE_CAP: &str = "cache_cap_bytes";
/// Environment variable overriding the persisted cache cap for one session.
pub const ENV_CACHE_CAP: &str = "PDS_CACHE_CAP";
/// Default backing-cache cap (10 GiB).
pub const DEFAULT_CACHE_CAP: u64 = 10 << 30;

/// Layout errors (I/O, SQLite, or a failed legacy adoption).
#[derive(Debug, Error)]
pub enum LayoutError {
    #[error(transparent)]
    State(#[from] crate::state::StateError),
    #[error("layout I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("adopted state DB at {path} did not verify; keeping the original")]
    AdoptionVerify { path: PathBuf },
}

/// Layout result alias.
pub type Result<T> = std::result::Result<T, LayoutError>;

/// How local file content is stored (F5).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    /// On-demand placeholders: synced content lives in the backing cache,
    /// hydrated on open and evicted LRU. Default for new roots.
    #[default]
    Placeholders,
    /// Full mirror: every synced file is materialized in the sync root.
    Mirror,
}

impl SyncMode {
    /// Parses a persisted meta value; `present` distinguishes an unset key
    /// from an unknown value (both yield `None`).
    pub fn from_meta_value(value: &str, present: bool) -> Option<Self> {
        if !present {
            return None;
        }
        match value {
            "placeholders" => Some(SyncMode::Placeholders),
            "mirror" => Some(SyncMode::Mirror),
            _ => None,
        }
    }

    /// Persisted value form.
    pub fn as_meta_value(self) -> &'static str {
        match self {
            SyncMode::Mirror => "mirror",
            SyncMode::Placeholders => "placeholders",
        }
    }

    /// Human-readable label (UI, logs).
    #[allow(dead_code)]
    pub fn label(self) -> &'static str {
        match self {
            SyncMode::Mirror => "Mirror everything",
            SyncMode::Placeholders => "On demand (placeholders)",
        }
    }

    /// Resolves the mode from a raw `$PDS_SYNC_MODE` value.
    pub fn from_env_raw(raw: &str) -> Option<Self> {
        match raw.trim().to_lowercase().as_str() {
            "placeholders" | "on-demand" | "ondemand" | "placeholder" => {
                Some(SyncMode::Placeholders)
            }
            "mirror" | "full" => Some(SyncMode::Mirror),
            _ => None,
        }
    }

    /// Resolves the mode from `$PDS_SYNC_MODE`, if recognized.
    pub fn from_env() -> Option<Self> {
        std::env::var_os(ENV_SYNC_MODE)
            .and_then(|value| value.into_string().ok())
            .and_then(|raw| SyncMode::from_env_raw(&raw))
    }
}

/// Returns the XDG data dir for state that must live outside the sync root.
///
/// Empty `XDG_DATA_HOME` is treated as unset; the fallback is
/// `$HOME/.local/share` and then `.` so a missing home never panics.
pub fn app_data_dir() -> PathBuf {
    let data = std::env::var_os("XDG_DATA_HOME").filter(|value| !value.is_empty());
    let data = match data {
        Some(value) => PathBuf::from(value),
        None => {
            let home = std::env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."));
            home.join(".local").join("share")
        }
    };
    data.join(APP_DIR)
}

/// Per-root registry/state key: `%016x` of Rust's `DefaultHasher` over
/// `Path::hash` (SipHash-1-3, zero keys), matching the Go implementation and
/// the shared root-key fixture byte-for-byte.
pub fn root_key(root: &Path) -> String {
    let mut hasher = DefaultHasher::new();
    root.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// Directory holding a root's external state (`state.db`, `backing/`,
/// `root`, `engine.lock`).
pub fn engine_state_dir(root: &Path) -> PathBuf {
    app_data_dir().join(ROOTS_DIR).join(root_key(root))
}

/// Root path recorded inside an engine state dir, if present.
#[allow(dead_code)]
pub fn stored_root_of(state_dir: &Path) -> Option<String> {
    let data = std::fs::read_to_string(state_dir.join("root")).ok()?;
    let trimmed = data.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// Resolves the effective mode: `$PDS_SYNC_MODE` (when `honor_env`) >
/// persisted `sync_mode` > `default_for_new`.
///
/// The environment override is session-only: it never rewrites the persisted
/// setting. Only a first-run default is stored. This is the Rust port of Go's
/// `mode.ApplyModeSetting`; [`resolve_session_layout`] calls it at session
/// start so the first-run decision reaches the same `meta.sync_mode` key.
pub fn apply_mode_setting(
    db: &StateDb,
    default_for_new: SyncMode,
    honor_env: bool,
) -> StateResult<SyncMode> {
    if honor_env && let Some(mode) = SyncMode::from_env() {
        return Ok(mode);
    }
    let raw = db.meta(META_SYNC_MODE)?;
    if let Some(mode) = raw
        .as_deref()
        .and_then(|value| SyncMode::from_meta_value(value, true))
    {
        return Ok(mode);
    }
    set_sync_mode(db, default_for_new)?;
    Ok(default_for_new)
}

/// Persists the per-root sync mode.
pub fn set_sync_mode(db: &StateDb, mode: SyncMode) -> StateResult<()> {
    db.set_meta(META_SYNC_MODE, mode.as_meta_value())
}

/// Parses a human cache-cap value.
///
/// Plain bytes or bytes with a binary `K`/`M`/`G`/`T` suffix. `unlimited`,
/// `none`, `off`, and `0` disable eviction (`Ok(None)`). Invalid values are
/// errors and must never be treated as unlimited.
pub fn parse_cache_cap(raw: &str) -> std::result::Result<Option<u64>, String> {
    let value = raw.trim();
    match value.to_lowercase().as_str() {
        "unlimited" | "none" | "off" | "0" => return Ok(None),
        _ => {}
    }
    let split = value
        .char_indices()
        .find(|(_, ch)| !ch.is_ascii_digit())
        .map(|(index, _)| index);
    let (digits, suffix) = match split {
        Some(index) => (&value[..index], &value[index..]),
        None => (value, ""),
    };
    if digits.is_empty() {
        return Err(format!("invalid size `{raw}`"));
    }
    let number: u64 = digits
        .parse()
        .map_err(|_| format!("invalid size `{raw}`"))?;
    let multiplier: u64 = match suffix.trim().to_lowercase().as_str() {
        "" => 1,
        "k" | "kb" | "kib" => 1 << 10,
        "m" | "mb" | "mib" => 1 << 20,
        "g" | "gb" | "gib" => 1 << 30,
        "t" | "tb" | "tib" => 1 << 40,
        other => {
            return Err(format!("unknown size suffix `{other}` in `{raw}`"));
        }
    };
    number
        .checked_mul(multiplier)
        .map(Some)
        .ok_or_else(|| format!("size `{raw}` overflows u64"))
}

/// Explicit-vs-unset cache-cap choice.
///
/// Mirrors Rust's `Option<Option<u64>>`: `present` distinguishes an explicit
/// choice (which may be unlimited, `cap == None`) from unset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CapOpt {
    pub present: bool,
    /// `None` means unlimited.
    pub cap: Option<u64>,
}

impl CapOpt {
    pub fn unset() -> Self {
        Self {
            present: false,
            cap: None,
        }
    }

    pub fn value(cap: u64) -> Self {
        Self {
            present: true,
            cap: Some(cap),
        }
    }

    pub fn unlimited() -> Self {
        Self {
            present: true,
            cap: None,
        }
    }
}

/// Resolves `$PDS_CACHE_CAP`. Invalid values are ignored entirely (never
/// silently disabling eviction).
pub fn cache_cap_from_env() -> CapOpt {
    let Some(raw) = std::env::var_os(ENV_CACHE_CAP) else {
        return CapOpt::unset();
    };
    let Some(raw) = raw.to_str() else {
        return CapOpt::unset();
    };
    match parse_cache_cap(raw) {
        Ok(cap) => CapOpt { present: true, cap },
        Err(error) => {
            eprintln!("mode: ignoring invalid {ENV_CACHE_CAP}: value={raw:?} error={error}");
            CapOpt::unset()
        }
    }
}

/// Reads the persisted cache cap straight from a state DB (read-only).
pub fn persisted_cache_cap(db_path: &Path) -> CapOpt {
    let Ok(conn) =
        rusqlite::Connection::open_with_flags(db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
    else {
        return CapOpt::unset();
    };
    let raw: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'cache_cap_bytes'",
            [],
            |row| row.get(0),
        )
        .optional()
        .ok()
        .flatten();
    match raw.as_deref() {
        None => CapOpt::unset(),
        Some("unlimited") => CapOpt::unlimited(),
        Some(value) => match value.parse::<u64>() {
            Ok(cap) => CapOpt::value(cap),
            Err(_) => CapOpt::unset(),
        },
    }
}

/// Persists the Settings cache cap. `None` stores the literal `unlimited`.
#[cfg(test)]
pub fn set_cache_cap(db: &StateDb, cap: Option<u64>) -> StateResult<()> {
    match cap {
        None => db.set_meta(META_CACHE_CAP, "unlimited"),
        Some(cap) => db.set_meta(META_CACHE_CAP, &cap.to_string()),
    }
}

/// Resolves the effective cache cap.
///
/// Precedence: explicit CLI flag > `$PDS_CACHE_CAP` > persisted Settings >
/// `default_cap`. `None` means unlimited.
pub fn resolve_cache_cap(
    flag: CapOpt,
    env: CapOpt,
    persisted: CapOpt,
    default_cap: Option<u64>,
) -> Option<u64> {
    if flag.present {
        return flag.cap;
    }
    if env.present {
        return env.cap;
    }
    if persisted.present {
        return persisted.cap;
    }
    default_cap
}

/// External desktop layout for a sync root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    /// Canonical sync root (the FUSE mountpoint in placeholder mode).
    pub root: PathBuf,
    /// Holds `state.db`, `backing/`, `root`, and `engine.lock`.
    pub state_dir: PathBuf,
    /// VFS backing cache outside the root.
    pub backing_dir: PathBuf,
    /// External state DB path.
    pub db_path: PathBuf,
    /// Whether the DB was just adopted from `<root>/.pds/state.db`.
    pub adopted_legacy_db: bool,
}

/// Creates the sync root (before canonicalizing, so first launch works),
/// prepares the external state dir, adopts a legacy in-root DB when present
/// (consistent SQLite snapshot including recoverable WAL, verified, then the
/// original is removed), and writes the root marker. Never deletes user
/// content.
pub fn prepare_layout(root: &Path) -> Result<Layout> {
    std::fs::create_dir_all(root)?;
    let canonical = canonicalize_existing(root)?;
    let state_dir = engine_state_dir(&canonical);
    std::fs::create_dir_all(&state_dir)?;
    let db_path = state_dir.join("state.db");
    let mut adopted = false;

    if !db_path.exists() {
        let legacy_db = canonical.join(".pds").join("state.db");
        if legacy_db.is_file() {
            adopt_legacy_db(&legacy_db, &db_path)?;
            adopted = true;
        }
    }

    std::fs::write(
        state_dir.join("root"),
        canonical.to_string_lossy().as_bytes(),
    )?;
    Ok(Layout {
        root: canonical,
        state_dir: state_dir.clone(),
        backing_dir: state_dir.join("backing"),
        db_path,
        adopted_legacy_db: adopted,
    })
}

/// Copies a legacy in-root state DB into the external state dir with a
/// consistent SQLite snapshot, then drops the legacy files.
///
/// A plain file copy is not safe for a WAL-mode database: committed rows can
/// still live in `<db>-wal` (event cursor, guard metadata, pending
/// tombstones). Copying only the main file and deleting the sidecars loses
/// them, which makes a crash/rollback resume re-download and forget pending
/// deletes. `VACUUM INTO` asks SQLite to read the DB (including any WAL that
/// is recoverable) and write a self-contained snapshot, so the destination is
/// never a half-copied page set. The snapshot is written to a temporary file,
/// verified, synced, and renamed into place before the original is removed;
/// a crash at any point leaves either the legacy DB or the verified snapshot
/// available, never a partial `state.db`.
fn adopt_legacy_db(legacy_db: &Path, db_path: &Path) -> Result<()> {
    let state_dir = db_path.parent().ok_or_else(|| {
        LayoutError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("state DB path has no parent: {}", db_path.display()),
        ))
    })?;
    let temp = state_dir.join(".state.db.adopting");
    // A previous crash may have left a partial temp file; it is never the
    // live DB, so discarding it and any sidecars is safe.
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", temp.display()));
    }

    let snapshot = (|| -> Result<()> {
        let source =
            rusqlite::Connection::open(legacy_db).map_err(crate::state::StateError::from)?;
        source
            .busy_timeout(std::time::Duration::from_secs(5))
            .map_err(crate::state::StateError::from)?;
        source
            .execute_batch(&format!(
                "VACUUM INTO '{}'",
                temp.to_string_lossy().replace('\'', "''")
            ))
            .map_err(crate::state::StateError::from)?;
        Ok(())
    })();
    if let Err(error) = snapshot {
        let _ = std::fs::remove_file(&temp);
        return Err(error);
    }

    if !crate::state::db::verify_file(&temp) {
        let _ = std::fs::remove_file(&temp);
        return Err(LayoutError::AdoptionVerify {
            path: db_path.to_path_buf(),
        });
    }
    if let Ok(file) = std::fs::File::open(&temp) {
        let _ = file.sync_all();
    }
    std::fs::rename(&temp, db_path)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", temp.display()));
    }
    // Best effort: make the rename durable before removing the source.
    if let Ok(dir) = std::fs::File::open(state_dir) {
        let _ = dir.sync_all();
    }

    std::fs::remove_file(legacy_db)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", legacy_db.display()));
    }
    Ok(())
}

fn canonicalize_existing(root: &Path) -> Result<PathBuf> {
    match std::fs::canonicalize(root) {
        Ok(path) => Ok(path),
        Err(_) => Ok(std::path::absolute(root)?),
    }
}

/// Reads the persisted sync mode from a DB file (read-only).
pub fn persisted_mode_from_db_path(db_path: &Path) -> Option<SyncMode> {
    if !db_path.is_file() {
        return None;
    }
    let conn =
        rusqlite::Connection::open_with_flags(db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .ok()?;
    let raw: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'sync_mode'",
            [],
            |row| row.get(0),
        )
        .optional()
        .ok()
        .flatten();
    raw.and_then(|value| SyncMode::from_meta_value(&value, true))
}

/// Resolves the session mode for a canonical root.
///
/// Precedence: `$PDS_SYNC_MODE` > persisted external `sync_mode` > persisted
/// in-root `sync_mode` > legacy mirror default > placeholders for new roots.
pub fn resolve_session_mode(canonical_root: &Path) -> SyncMode {
    if let Some(mode) = SyncMode::from_env() {
        return mode;
    }
    let state_dir = engine_state_dir(canonical_root);
    let external_db = state_dir.join("state.db");
    if external_db.exists() {
        return persisted_mode_from_db_path(&external_db).unwrap_or(SyncMode::Placeholders);
    }
    let legacy_db = canonical_root.join(".pds").join("state.db");
    if legacy_db.is_file() {
        return persisted_mode_from_db_path(&legacy_db).unwrap_or(SyncMode::Mirror);
    }
    SyncMode::Placeholders
}

/// Resolved per-session layout: effective mode plus the DB/backing paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionLayout {
    pub root: PathBuf,
    pub effective_mode: SyncMode,
    /// Selects the external `roots/<key>/` layout versus the classic in-root
    /// `.pds` layout (plain mirror on a new root).
    pub use_external: bool,
    pub state_dir: PathBuf,
    pub backing_dir: PathBuf,
    pub db_path: PathBuf,
    pub adopted_legacy_db: bool,
}

/// Canonicalizes the root, resolves the effective mode, prepares the external
/// layout (adopting a legacy DB), selects DB/backing paths, and applies the
/// mode setting to that DB. Applying with `honor_env = true` persists a
/// first-run default exactly like Go's `mode.ApplyModeSetting` while keeping
/// `$PDS_SYNC_MODE` session-only.
pub fn resolve_session_layout(root: &Path) -> Result<SessionLayout> {
    std::fs::create_dir_all(root)?;
    let canonical = canonicalize_existing(root)?;
    let resolved = resolve_session_mode(&canonical);
    let layout = prepare_layout(&canonical)?;
    let external_exists = layout.db_path.exists();
    let use_external =
        resolved == SyncMode::Placeholders || external_exists || layout.adopted_legacy_db;
    let (db_path, backing_dir) = if use_external {
        (layout.db_path.clone(), layout.backing_dir.clone())
    } else {
        (
            canonical.join(".pds").join("state.db"),
            canonical.join(".pds-vfs-backing"),
        )
    };
    // Session-start resolution is authoritative, exactly like Go's
    // `mode.ApplyModeSetting(db, default, true)` in `engine.New`: the first-run
    // default is persisted (honor_env keeps `$PDS_SYNC_MODE` session-only and
    // therefore never rewrites state). The layout selection above already used
    // the same precedence, so this only closes the persistence gap.
    let db = StateDb::open(&db_path)?;
    let effective = apply_mode_setting(&db, resolved, true)?;
    drop(db);
    Ok(SessionLayout {
        root: canonical,
        effective_mode: effective,
        use_external,
        state_dir: layout.state_dir,
        backing_dir,
        db_path,
        adopted_legacy_db: layout.adopted_legacy_db,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::test_support::EnvScope;
    use crate::state::NodeRow;
    use serde_json::Value;

    fn load_root_key_fixture() -> Value {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("testkit")
            .join("fixtures")
            .join("root-key")
            .join("vectors.json");
        let data = std::fs::read(&path).expect("read root-key fixture");
        serde_json::from_slice(&data).expect("decode root-key fixture")
    }

    #[test]
    fn root_key_matches_the_shared_fixture() {
        let fixture = load_root_key_fixture();
        assert_eq!(fixture["format"], "pds-fixture/v1");
        assert_eq!(fixture["kind"], "root-key-vectors");
        assert_eq!(fixture["app_dir"], APP_DIR);
        assert_eq!(fixture["roots_component"], ROOTS_DIR);
        assert_eq!(
            fixture["state_dir_template"],
            "$XDG_DATA_HOME/proton-drive-sync/roots/<key>"
        );
        for vector in fixture["vectors"].as_array().expect("vectors") {
            let path = vector["path"].as_str().unwrap();
            let want = vector["key"].as_str().unwrap();
            assert_eq!(root_key(Path::new(path)), want, "root key for {path:?}");
        }
    }

    #[test]
    fn state_dir_is_under_app_data() {
        let mut env = EnvScope::new();
        let temp = tempfile::tempdir().unwrap();
        env.set("XDG_DATA_HOME", temp.path());
        let dir = engine_state_dir(Path::new("/tmp/some-root"));
        assert!(dir.starts_with(temp.path().join(APP_DIR).join(ROOTS_DIR)));
        assert_eq!(
            dir.file_name().unwrap().to_str().unwrap(),
            root_key(Path::new("/tmp/some-root"))
        );
    }

    #[test]
    fn mode_meta_roundtrip_and_labels() {
        assert_eq!(SyncMode::default(), SyncMode::Placeholders);
        assert_eq!(
            SyncMode::from_meta_value("mirror", true),
            Some(SyncMode::Mirror)
        );
        assert_eq!(
            SyncMode::from_meta_value("placeholders", true),
            Some(SyncMode::Placeholders)
        );
        assert_eq!(SyncMode::from_meta_value("bogus", true), None);
        assert_eq!(SyncMode::from_meta_value("", false), None);
        assert_eq!(SyncMode::Mirror.as_meta_value(), "mirror");
        assert_eq!(SyncMode::Placeholders.label(), "On demand (placeholders)");
        assert_eq!(SyncMode::Mirror.label(), "Mirror everything");
    }

    #[test]
    fn mode_env_override_is_session_only() {
        let mut env = EnvScope::new();
        env.set(ENV_SYNC_MODE, "mirror");
        let db = StateDb::open_in_memory().unwrap();
        assert_eq!(
            apply_mode_setting(&db, SyncMode::Placeholders, true).unwrap(),
            SyncMode::Mirror
        );
        assert_eq!(db.meta(META_SYNC_MODE).unwrap(), None);
        env.remove(ENV_SYNC_MODE);
        assert_eq!(
            apply_mode_setting(&db, SyncMode::Placeholders, true).unwrap(),
            SyncMode::Placeholders
        );
        assert_eq!(
            db.meta(META_SYNC_MODE).unwrap().as_deref(),
            Some("placeholders")
        );
    }

    #[test]
    fn mode_env_spellings() {
        for raw in ["mirror", "FULL"] {
            assert_eq!(SyncMode::from_env_raw(raw), Some(SyncMode::Mirror));
        }
        for raw in [" placeholder ", "On-Demand", "ondemand"] {
            assert_eq!(SyncMode::from_env_raw(raw), Some(SyncMode::Placeholders));
        }
        assert_eq!(SyncMode::from_env_raw("bogus"), None);
    }

    #[test]
    fn parse_cache_cap_cases() {
        let cases: &[(&str, Option<u64>, bool)] = &[
            ("0", None, true),
            ("unlimited", None, true),
            ("UNLIMITED", None, true),
            (" none ", None, true),
            ("off", None, true),
            ("500", Some(500), true),
            ("1k", Some(1 << 10), true),
            ("10K", Some(10 << 10), true),
            ("500M", Some(500 << 20), true),
            ("2g", Some(2 << 30), true),
            ("1GiB", Some(1 << 30), true),
            ("3 TB", Some(3 << 40), true),
            ("", None, false),
            ("lots", None, false),
            ("10x", None, false),
            ("18446744073709551616G", None, false),
            ("18446744073709551615K", None, false),
        ];
        for (raw, want, ok) in cases {
            match parse_cache_cap(raw) {
                Ok(got) => {
                    assert!(ok, "parse_cache_cap({raw:?}) unexpectedly succeeded");
                    assert_eq!(got, *want, "parse_cache_cap({raw:?})");
                }
                Err(_) => assert!(!ok, "parse_cache_cap({raw:?}) unexpectedly failed"),
            }
        }
    }

    #[test]
    fn cache_cap_precedence_and_persistence() {
        let flag = CapOpt::value(1);
        let env = CapOpt::value(2);
        let persisted = CapOpt::value(3);
        assert_eq!(resolve_cache_cap(flag, env, persisted, Some(4)), Some(1));
        assert_eq!(
            resolve_cache_cap(CapOpt::unlimited(), env, persisted, Some(4)),
            None
        );
        assert_eq!(
            resolve_cache_cap(CapOpt::unset(), env, persisted, Some(4)),
            Some(2)
        );
        assert_eq!(
            resolve_cache_cap(CapOpt::unset(), CapOpt::unlimited(), persisted, Some(4)),
            None
        );
        assert_eq!(
            resolve_cache_cap(CapOpt::unset(), CapOpt::unset(), persisted, Some(4)),
            Some(3)
        );
        assert_eq!(
            resolve_cache_cap(
                CapOpt::unset(),
                CapOpt::unset(),
                CapOpt::unlimited(),
                Some(4)
            ),
            None
        );
        assert_eq!(
            resolve_cache_cap(CapOpt::unset(), CapOpt::unset(), CapOpt::unset(), Some(4)),
            Some(4)
        );
        assert_eq!(
            resolve_cache_cap(CapOpt::unset(), CapOpt::unset(), CapOpt::unset(), None),
            None
        );

        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("state.db");
        let db = StateDb::open(&path).unwrap();
        assert_eq!(persisted_cache_cap(&path), CapOpt::unset());
        set_cache_cap(&db, Some(10 << 30)).unwrap();
        assert_eq!(persisted_cache_cap(&path), CapOpt::value(10 << 30));
        set_cache_cap(&db, None).unwrap();
        assert_eq!(
            db.meta(META_CACHE_CAP).unwrap().as_deref(),
            Some("unlimited")
        );
        assert_eq!(persisted_cache_cap(&path), CapOpt::unlimited());
        set_cache_cap(&db, Some(2 << 30)).unwrap();
        assert_eq!(persisted_cache_cap(&path), CapOpt::value(2 << 30));
    }

    #[test]
    fn cache_cap_env_is_session_only_and_invalid_is_ignored() {
        let mut env = EnvScope::new();
        env.set(ENV_CACHE_CAP, "500M");
        assert_eq!(cache_cap_from_env(), CapOpt::value(500 << 20));
        env.set(ENV_CACHE_CAP, "unlimited");
        assert_eq!(cache_cap_from_env(), CapOpt::unlimited());
        env.set(ENV_CACHE_CAP, "bogus");
        assert_eq!(cache_cap_from_env(), CapOpt::unset());
        env.remove(ENV_CACHE_CAP);
        assert_eq!(cache_cap_from_env(), CapOpt::unset());
    }

    #[test]
    fn session_layout_placeholders_and_mirror() {
        let mut env = EnvScope::new();
        let temp = tempfile::tempdir().unwrap();
        env.set("XDG_DATA_HOME", temp.path().join("data"));
        let root = temp.path().join("root");

        let layout = resolve_session_layout(&root).unwrap();
        assert_eq!(layout.effective_mode, SyncMode::Placeholders);
        assert!(layout.use_external);
        assert_eq!(
            layout.db_path,
            temp.path()
                .join("data")
                .join(APP_DIR)
                .join(ROOTS_DIR)
                .join(root_key(&layout.root))
                .join("state.db")
        );
        assert_eq!(layout.backing_dir, layout.state_dir.join("backing"));
        assert!(layout.state_dir.join("root").is_file());

        env.set(ENV_SYNC_MODE, "mirror");
        let root2 = temp.path().join("root2");
        let layout2 = resolve_session_layout(&root2).unwrap();
        assert_eq!(layout2.effective_mode, SyncMode::Mirror);
        assert!(!layout2.use_external);
        assert_eq!(layout2.db_path, layout2.root.join(".pds").join("state.db"));
    }

    #[test]
    fn session_start_persists_the_first_run_mode_like_go() {
        let mut env = EnvScope::new();
        let temp = tempfile::tempdir().unwrap();
        env.set("XDG_DATA_HOME", temp.path().join("data"));
        env.remove(ENV_SYNC_MODE);
        let root = temp.path().join("fresh-root");

        // No $PDS_SYNC_MODE and no persisted setting: Go's
        // ApplyModeSetting(default=placeholders, honorEnv=true) writes
        // `sync_mode=placeholders`. The Rust session layout must leave the same
        // meta row so both engines agree on a fresh root.
        let layout = resolve_session_layout(&root).unwrap();
        assert_eq!(layout.effective_mode, SyncMode::Placeholders);
        let db = StateDb::open(&layout.db_path).unwrap();
        assert_eq!(
            db.meta(META_SYNC_MODE).unwrap().as_deref(),
            Some("placeholders"),
            "first-run mode must be persisted, not only derived"
        );
        drop(db);

        // A restart resolves the same mode and does not churn the row.
        let again = resolve_session_layout(&layout.root).unwrap();
        assert_eq!(again.effective_mode, SyncMode::Placeholders);
        let db = StateDb::open(&again.db_path).unwrap();
        assert_eq!(
            db.meta(META_SYNC_MODE).unwrap().as_deref(),
            Some("placeholders")
        );
        drop(db);

        // $PDS_SYNC_MODE remains session-only: it wins for this session but
        // never rewrites the persisted first-run choice.
        env.set(ENV_SYNC_MODE, "mirror");
        let overridden = resolve_session_layout(&layout.root).unwrap();
        assert_eq!(overridden.effective_mode, SyncMode::Mirror);
        let db = StateDb::open(&overridden.db_path).unwrap();
        assert_eq!(
            db.meta(META_SYNC_MODE).unwrap().as_deref(),
            Some("placeholders"),
            "the environment override must not clobber the persisted mode"
        );
    }

    #[test]
    fn prepare_layout_adopts_legacy_db_defaulting_to_mirror() {
        let mut env = EnvScope::new();
        let temp = tempfile::tempdir().unwrap();
        env.set("XDG_DATA_HOME", temp.path().join("data"));
        env.remove(ENV_SYNC_MODE);
        let root = temp.path().join("root");
        let legacy_dir = root.join(".pds");
        std::fs::create_dir_all(&legacy_dir).unwrap();
        let legacy_db = legacy_dir.join("state.db");
        {
            let db = StateDb::open(&legacy_db).unwrap();
            set_sync_mode(&db, SyncMode::Mirror).unwrap();
        }

        let layout = prepare_layout(&root).unwrap();
        assert!(layout.adopted_legacy_db);
        assert!(
            !legacy_db.exists(),
            "legacy original removed after verified copy"
        );
        assert!(crate::state::db::verify_file(&layout.db_path));
        assert_eq!(resolve_session_mode(&layout.root), SyncMode::Mirror);
    }

    fn tracked_row(root: &Path, rel: &str, body: &str) -> NodeRow {
        let abs = convert::to_abs(root, rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, body).unwrap();
        NodeRow {
            local_path: rel.to_owned(),
            node_uid: format!("uid-{rel}"),
            parent_uid: Some("root".to_owned()),
            name: rel.rsplit('/').next().unwrap().to_owned(),
            kind: crate::state::NodeKind::File,
            size: Some(body.len() as i64),
            sha1: Some(convert::sha1_file(&abs).0),
            mtime: None,
            mode: None,
            sync_state: crate::state::SyncState::Synced,
            pinned: false,
            synced_sha1: Some(convert::sha1_file(&abs).0),
        }
    }

    #[test]
    fn convert_layout_moves_all_content_to_placeholders_and_back() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        std::fs::create_dir_all(root.join("docs")).unwrap();
        std::fs::write(root.join("docs/a.txt"), "tracked").unwrap();
        std::fs::write(root.join("untracked.txt"), "never synced").unwrap();
        let db = StateDb::open_in_memory().unwrap();
        db.upsert_node(&tracked_row(&root, "docs/a.txt", "tracked"))
            .unwrap();
        db.upsert_node(&NodeRow {
            local_path: "docs".to_owned(),
            node_uid: "uid-docs".to_owned(),
            parent_uid: Some("root".to_owned()),
            name: "docs".to_owned(),
            kind: crate::state::NodeKind::Folder,
            size: None,
            sha1: None,
            mtime: None,
            mode: None,
            sync_state: crate::state::SyncState::Synced,
            pinned: false,
            synced_sha1: None,
        })
        .unwrap();
        let backing = temp.path().join("backing");

        convert_layout(&db, &root, &backing, SyncMode::Placeholders).unwrap();
        assert_eq!(
            std::fs::read_to_string(backing.join("docs/a.txt")).unwrap(),
            "tracked"
        );
        assert_eq!(
            std::fs::read_to_string(backing.join("untracked.txt")).unwrap(),
            "never synced"
        );
        assert!(!root.join("docs/a.txt").exists());
        assert!(!root.join("untracked.txt").exists());
        assert!(!root.join("docs").exists());
        let adopted = db.node_by_path("untracked.txt").unwrap().unwrap();
        assert_eq!(adopted.sync_state, crate::state::SyncState::Dirty);
        assert!(adopted.node_uid.starts_with("pending:"));

        // Idempotent repeat.
        convert_layout(&db, &root, &backing, SyncMode::Placeholders).unwrap();
        assert_eq!(
            std::fs::read_to_string(backing.join(LAYOUT_CONVERTED_FILE)).unwrap(),
            "placeholders"
        );

        // Direction-aware: back to mirror moves hydrated content home.
        convert_layout(&db, &root, &backing, SyncMode::Mirror).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("docs/a.txt")).unwrap(),
            "tracked"
        );
        assert!(!backing.join("docs/a.txt").exists());
        assert_eq!(
            std::fs::read_to_string(backing.join(LAYOUT_CONVERTED_FILE)).unwrap(),
            "mirror"
        );
    }

    #[test]
    fn convert_layout_finishes_an_interrupted_conversion() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        let backing = temp.path().join("backing");
        let db = StateDb::open_in_memory().unwrap();
        for (name, body) in [("a.txt", "alpha"), ("b.txt", "bravo")] {
            db.upsert_node(&tracked_row(&root, name, body)).unwrap();
        }
        std::fs::write(root.join("leftover.txt"), "adopt me").unwrap();
        std::fs::create_dir_all(&backing).unwrap();
        std::fs::rename(root.join("a.txt"), backing.join("a.txt")).unwrap();

        convert_layout(&db, &root, &backing, SyncMode::Placeholders).unwrap();
        assert_eq!(
            std::fs::read_to_string(backing.join("a.txt")).unwrap(),
            "alpha"
        );
        assert_eq!(
            std::fs::read_to_string(backing.join("b.txt")).unwrap(),
            "bravo"
        );
        assert_eq!(
            std::fs::read_to_string(backing.join("leftover.txt")).unwrap(),
            "adopt me"
        );
        assert!(!root.join("a.txt").exists());
        assert!(!root.join("b.txt").exists());
        assert_eq!(db.all_nodes().unwrap().len(), 3);
        assert_eq!(
            db.node_by_path("leftover.txt").unwrap().unwrap().sync_state,
            crate::state::SyncState::Dirty
        );
    }

    #[test]
    fn convert_layout_never_deletes_on_blocked_destination() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        let backing = temp.path().join("backing");
        let db = StateDb::open_in_memory().unwrap();
        db.upsert_node(&tracked_row(&root, "a.txt", "payload"))
            .unwrap();
        std::fs::create_dir_all(backing.join("a.txt")).unwrap();

        convert_layout(&db, &root, &backing, SyncMode::Placeholders).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("a.txt")).unwrap(),
            "payload"
        );
        let row = db.node_by_path("a.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, crate::state::SyncState::Synced);
    }

    #[test]
    fn adoption_preserves_pending_wal_state_and_removes_sidecars() {
        let mut env = EnvScope::new();
        let temp = tempfile::tempdir().unwrap();
        env.set("XDG_DATA_HOME", temp.path().join("data"));
        env.remove(ENV_SYNC_MODE);
        let root = temp.path().join("root");
        let legacy_dir = root.join(".pds");
        std::fs::create_dir_all(&legacy_dir).unwrap();

        // Simulate a crashed WAL-mode DB: build the live DB with
        // auto-checkpoint disabled, then copy the main file plus sidecars
        // while the connection is still open. Without the WAL, the main file
        // alone does not contain these committed rows.
        let live_dir = temp.path().join("live");
        std::fs::create_dir_all(&live_dir).unwrap();
        let live_db = live_dir.join("state.db");
        {
            let conn = rusqlite::Connection::open(&live_db).unwrap();
            conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
                .unwrap();
            conn.execute_batch(crate::state::db::SCHEMA).unwrap();
            conn.execute_batch(
                "INSERT INTO tombstones (local_path, node_uid, deleted_at)
                     VALUES ('gone.txt', 'node-gone', 42);
                 INSERT INTO event_cursor (scope_id, event_id)
                     VALUES ('scope-main', 'event-77');
                 INSERT INTO meta (key, value)
                     VALUES ('guard_pending', '10'), ('sync_mode', 'mirror');",
            )
            .unwrap();
            let wal = live_dir.join("state.db-wal");
            assert!(
                std::fs::metadata(&wal).unwrap().len() > 0,
                "test setup must leave committed rows in the WAL"
            );
            for suffix in ["", "-wal", "-shm"] {
                let from = format!("{}{suffix}", live_db.display());
                let to = format!("{}{suffix}", legacy_dir.join("state.db").display());
                if std::path::Path::new(&from).exists() {
                    std::fs::copy(&from, &to).unwrap();
                }
            }
        }

        let layout = prepare_layout(&root).unwrap();
        assert!(layout.adopted_legacy_db);
        assert!(!legacy_dir.join("state.db").exists());
        assert!(!legacy_dir.join("state.db-wal").exists());
        assert!(!legacy_dir.join("state.db-shm").exists());
        assert!(crate::state::db::verify_file(&layout.db_path));

        let db = StateDb::open(&layout.db_path).unwrap();
        let tombstones = db.tombstones().unwrap();
        assert_eq!(tombstones.len(), 1);
        assert_eq!(tombstones[0].local_path, "gone.txt");
        assert_eq!(tombstones[0].node_uid, "node-gone");
        assert_eq!(
            db.event_cursor("scope-main").unwrap().as_deref(),
            Some("event-77")
        );
        assert_eq!(db.meta("guard_pending").unwrap().as_deref(), Some("10"));
    }
}
