//! Engine executable discovery.
//!
//! `PDS_ENGINE_BIN` always wins. Otherwise the Rust engine (`pds-engine`) is
//! looked for next to the running executable (the packaged layout), in
//! development build directories, and finally on `PATH`. Any executable with
//! that name satisfies the adapter's unchanged JSON-line contract;
//! `PDS_ENGINE_BIN` remains an optional override for a custom Rust engine.

use std::{
    env,
    ffi::OsStr,
    path::{Path, PathBuf},
};

/// Rust engine executable name.
const ENGINE: &str = "pds-engine";

/// A resolved engine executable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EngineBinary {
    /// Absolute path to the executable.
    pub path: PathBuf,
    /// How it was resolved: `env`, `adjacent`, `repo`, or `path`.
    pub source: &'static str,
}

/// Finds the engine executable, or `None` when nothing usable exists.
pub(crate) fn discover() -> Option<EngineBinary> {
    let configured = env::var_os("PDS_ENGINE_BIN").filter(|value| !value.is_empty());
    let executable = env::current_exe().ok();
    let current = env::current_dir().ok();
    let directories = discovery_dirs_for(executable.as_deref(), current.as_deref());
    let path = env::var_os("PATH");
    discover_with(configured.as_deref(), &directories, path.as_deref())
}

/// Discovery with explicit inputs, so tests never depend on the process
/// environment or the developer's checkout layout.
fn discover_with(
    configured: Option<&OsStr>,
    directories: &[PathBuf],
    path: Option<&OsStr>,
) -> Option<EngineBinary> {
    if let Some(configured) = configured.filter(|value| !value.is_empty()) {
        let path = resolve_program_with(Path::new(configured), true, path)?;
        return Some(EngineBinary {
            path,
            source: "env",
        });
    }

    for directory in directories {
        let candidate = directory.join(ENGINE);
        if is_executable(&candidate) {
            return Some(EngineBinary {
                path: candidate,
                source: source_for(directory),
            });
        }
    }

    if let Some(path) = find_on_path_with(ENGINE, path) {
        return Some(EngineBinary {
            path,
            source: "path",
        });
    }
    None
}

/// Candidate directories for one executable/current-directory pair.
///
/// Packaged siblings come first, then development build outputs. Each ancestor
/// contributes the engine crate's own `target/{debug,release}` before the
/// shared `target` locations.
fn discovery_dirs_for(executable: Option<&Path>, current: Option<&Path>) -> Vec<PathBuf> {
    let mut directories = Vec::new();
    if let Some(executable) = executable {
        let directory = executable.parent().unwrap_or(Path::new("/"));
        push_dir(&mut directories, directory.to_path_buf());
        push_dir(&mut directories, directory.join("bin"));
        if let Some(parent) = directory.parent() {
            push_dir(&mut directories, parent.to_path_buf());
        }
        for ancestor in directory.ancestors().take(8) {
            push_development_dirs(&mut directories, ancestor);
        }
    }
    if let Some(current) = current {
        for ancestor in current.ancestors().take(8) {
            push_development_dirs(&mut directories, ancestor);
        }
    }
    directories
}

fn push_development_dirs(directories: &mut Vec<PathBuf>, ancestor: &Path) {
    push_dir(
        directories,
        ancestor.join("engine-rs").join("target").join("debug"),
    );
    push_dir(
        directories,
        ancestor.join("engine-rs").join("target").join("release"),
    );
    push_dir(directories, ancestor.join("engine-rs"));
    push_dir(directories, ancestor.join("target").join("debug"));
    push_dir(directories, ancestor.join("target").join("release"));
    push_dir(directories, ancestor.to_path_buf());
}

fn source_for(directory: &Path) -> &'static str {
    if directory
        .file_name()
        .is_some_and(|name| name == "debug" || name == "release" || name == "engine-rs")
    {
        "repo"
    } else {
        "adjacent"
    }
}

/// Resolves an explicitly configured program. A bare name is searched on
/// `PATH`; anything containing a separator is made absolute against the
/// current directory.
fn resolve_program_with(
    path: &Path,
    search_path: bool,
    path_env: Option<&OsStr>,
) -> Option<PathBuf> {
    if path.as_os_str().is_empty() {
        return None;
    }
    if path.components().count() == 1 {
        if search_path && let Some(found) = find_on_path_with(&path.to_string_lossy(), path_env) {
            return Some(found);
        }
        let current = env::current_dir().ok()?.join(path);
        return is_executable(&current).then_some(current);
    }
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        env::current_dir().ok()?.join(path)
    };
    is_executable(&absolute).then_some(absolute)
}

fn find_on_path_with(name: &str, path: Option<&OsStr>) -> Option<PathBuf> {
    for directory in env::split_paths(path?) {
        if !directory.is_absolute() {
            continue;
        }
        let candidate = directory.join(name);
        if is_executable(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn push_dir(directories: &mut Vec<PathBuf>, directory: PathBuf) {
    if !directories.contains(&directory) {
        directories.push(directory);
    }
}

fn is_executable(path: &Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::PermissionsExt};

    fn executable(directory: &Path, name: &str) -> PathBuf {
        let path = directory.join(name);
        fs::write(&path, b"#!/bin/sh\nexit 0\n").expect("write executable");
        let mut permissions = fs::metadata(&path).expect("metadata").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions).expect("chmod executable");
        path
    }

    #[test]
    fn bare_names_are_not_treated_as_paths() {
        assert!(resolve_program_with(Path::new(""), true, None).is_none());
    }

    #[test]
    fn missing_configured_program_is_none() {
        let directory = tempfile::tempdir().expect("temp dir");
        let missing = directory.path().join("not-here");
        assert!(resolve_program_with(&missing, false, None).is_none());
    }

    #[test]
    fn rust_engine_is_discovered_in_a_location() {
        let directory = tempfile::tempdir().expect("temp dir");
        let rust = executable(directory.path(), ENGINE);

        let found = discover_with(None, &[directory.path().to_path_buf()], None)
            .expect("the Rust engine must be found");
        assert_eq!(found.path, rust);
        assert_eq!(found.source, "adjacent");
    }

    #[test]
    fn explicit_override_wins_over_a_discovered_rust_engine() {
        let directory = tempfile::tempdir().expect("temp dir");
        let rust = executable(directory.path(), ENGINE);
        let configured = executable(directory.path(), "custom-engine");

        let found = discover_with(
            Some(configured.as_os_str()),
            &[directory.path().to_path_buf()],
            None,
        )
        .expect("the explicit override must resolve");
        assert_eq!(found.path, configured);
        assert_ne!(found.path, rust);
        assert_eq!(found.source, "env");
    }

    #[test]
    fn missing_explicit_override_does_not_fall_back_to_discovery() {
        let directory = tempfile::tempdir().expect("temp dir");
        executable(directory.path(), ENGINE);
        let missing = directory.path().join("not-here");

        assert!(
            discover_with(
                Some(missing.as_os_str()),
                &[directory.path().to_path_buf()],
                None,
            )
            .is_none(),
            "PDS_ENGINE_BIN must win even when it is unusable"
        );
    }

    #[test]
    fn packaged_bin_sibling_is_discovered_next_to_the_app() {
        let package = tempfile::tempdir().expect("temp dir");
        let bin = package.path().join("bin");
        fs::create_dir_all(&bin).expect("bin dir");
        let app = bin.join("proton-drive-sync");
        fs::write(&app, []).expect("app placeholder");
        let rust = executable(&bin, ENGINE);

        let directories = discovery_dirs_for(Some(&app), None);
        let found = discover_with(None, &directories, None).expect("packaged sibling");
        assert_eq!(found.path, rust, "the packaged Rust sibling");
        assert_eq!(found.source, "adjacent");
    }

    #[test]
    fn packaged_parent_sibling_is_discovered() {
        let package = tempfile::tempdir().expect("temp dir");
        let bin = package.path().join("bin");
        fs::create_dir_all(&bin).expect("bin dir");
        let app = bin.join("proton-drive-sync");
        fs::write(&app, []).expect("app placeholder");
        let rust = executable(package.path(), ENGINE);

        let directories = discovery_dirs_for(Some(&app), None);
        let found = discover_with(None, &directories, None).expect("parent sibling");
        assert_eq!(found.path, rust);
        assert_eq!(found.source, "adjacent");
    }

    #[test]
    fn engine_rs_target_is_a_development_location() {
        let repository = tempfile::tempdir().expect("temp dir");
        let target = repository.path().join("engine-rs/target/debug");
        fs::create_dir_all(&target).expect("target dir");
        let rust = executable(&target, ENGINE);
        let exe = repository
            .path()
            .join("ext/pds-native/target/debug/pds-native-tests");
        fs::create_dir_all(exe.parent().expect("exe parent")).expect("exe dir");

        let directories = discovery_dirs_for(Some(&exe), Some(repository.path()));
        let found = discover_with(None, &directories, None).expect("engine-rs target");
        assert_eq!(found.path, rust);
        assert_eq!(found.source, "repo");
    }

    #[test]
    fn path_lookup_finds_the_rust_engine() {
        let directory = tempfile::tempdir().expect("path dir");
        let rust = executable(directory.path(), ENGINE);
        let path = env::join_paths([directory.path()]).expect("join path");

        let found = discover_with(None, &[], Some(path.as_os_str())).expect("PATH lookup");
        assert_eq!(found.path, rust);
        assert_eq!(found.source, "path");
    }
}
