//! Engine executable discovery.
//!
//! `PDS_ENGINE_BIN` always wins. Otherwise the engine is looked for next to
//! the running executable (the packaged layout), in development build
//! directories, and finally on `PATH`. Only the Go engine is considered;
//! the old Rust fallback is not part of the NSH migration.

use std::{
    env,
    path::{Path, PathBuf},
};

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
    if let Some(configured) = env::var_os("PDS_ENGINE_BIN").filter(|value| !value.is_empty()) {
        if let Some(path) = resolve_program(Path::new(&configured), true) {
            return Some(EngineBinary {
                path,
                source: "env",
            });
        }
        return None;
    }

    let mut directories = Vec::new();
    if let Ok(executable) = env::current_exe()
        && let Some(directory) = executable.parent()
    {
        push_dir(&mut directories, directory.to_path_buf());
        push_dir(&mut directories, directory.join("bin"));
        if let Some(parent) = directory.parent() {
            push_dir(&mut directories, parent.to_path_buf());
        }
        for ancestor in directory.ancestors().take(8) {
            push_dir(&mut directories, ancestor.join("target").join("debug"));
            push_dir(&mut directories, ancestor.join("target").join("release"));
            push_dir(&mut directories, ancestor.join("engine-go"));
            push_dir(&mut directories, ancestor.to_path_buf());
        }
    }
    if let Ok(current) = env::current_dir() {
        for ancestor in current.ancestors().take(8) {
            push_dir(&mut directories, ancestor.join("target").join("debug"));
            push_dir(&mut directories, ancestor.join("target").join("release"));
            push_dir(&mut directories, ancestor.join("engine-go"));
            push_dir(&mut directories, ancestor.to_path_buf());
        }
    }

    for directory in &directories {
        let candidate = directory.join("pds-engine-go");
        if is_executable(&candidate) {
            return Some(EngineBinary {
                path: candidate,
                source: if directory
                    .file_name()
                    .is_some_and(|name| name == "debug" || name == "release" || name == "engine-go")
                {
                    "repo"
                } else {
                    "adjacent"
                },
            });
        }
    }

    if let Some(path) = find_on_path("pds-engine-go") {
        return Some(EngineBinary {
            path,
            source: "path",
        });
    }
    None
}

/// Resolves an explicitly configured program. A bare name is searched on
/// `PATH`; anything containing a separator is made absolute against the
/// current directory.
pub(crate) fn resolve_program(path: &Path, search_path: bool) -> Option<PathBuf> {
    if path.as_os_str().is_empty() {
        return None;
    }
    if path.components().count() == 1 {
        if search_path && let Some(found) = find_on_path(&path.to_string_lossy()) {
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

fn find_on_path(name: &str) -> Option<PathBuf> {
    let path = env::var_os("PATH")?;
    for directory in env::split_paths(&path) {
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

    #[test]
    fn bare_names_are_not_treated_as_paths() {
        assert!(resolve_program(Path::new(""), true).is_none());
    }

    #[test]
    fn missing_configured_program_is_none() {
        let directory = tempfile::tempdir().expect("temp dir");
        let missing = directory.path().join("not-here");
        assert!(resolve_program(&missing, false).is_none());
    }
}
