//! Sidecar discovery, spawn, and child lifecycle.
//!
//! Discovery order mirrors `engine-go/internal/sidecar/spawn.go` and the
//! historical `spawn.rs`:
//!
//! 1. `$PDS_SIDECAR_DIR`
//! 2. `<exe dir>/sidecar`, `<exe dir>/../sidecar`,
//!    `<exe dir>/../share/proton-drive-sync/sidecar`
//! 3. Development checkouts: walk the executable directory (and the current
//!    directory) ancestors for the `engine-rs/Cargo.toml` repository marker
//!    and try `<repo>/sidecar`. This is what `pds-native` needs when it runs
//!    `engine-rs/target/debug/pds-engine` with cwd set to that target dir.
//! 4. `$XDG_DATA_HOME/proton-drive-sync/sidecar`
//! 5. `./sidecar` (running from the repository root)
//!
//! An explicit `--sidecar-cmd`/`PDS_SIDECAR_CMD` runs verbatim from the current
//! directory. Discovered installs run `node dist/index.js` or
//! `npx tsx src/index.ts` with the child's cwd set to the sidecar directory.
//!
//! The child inherits the engine's process group on purpose: the adapter's
//! group cleanup must cover the Node process, so this module never calls
//! `setsid`/`setpgid`.

use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::process::{Child as TokioChild, Command};
use tokio::time::timeout;

use super::{Error, NotificationStream, SidecarClient};

/// How long shutdown waits for the child before killing it.
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

/// A running sidecar child process.
///
/// The child stays in the engine's process group and is killed on drop as a
/// last-resort orphan guard; callers should still use [`SpawnedSidecar::shutdown`]
/// or [`Child::wait`] so the exit status is reaped.
pub struct Child {
    inner: TokioChild,
}

impl Child {
    /// The OS process id, if the child is still running.
    // Supervision helpers and XDG discovery are exercised by tests and the
    // packaged smoke; the runtime spawn path does not call them directly.
    #[allow(dead_code)]
    pub fn id(&self) -> Option<u32> {
        self.inner.id()
    }

    /// Waits for the child to exit and reaps it.
    pub async fn wait(&mut self) -> io::Result<std::process::ExitStatus> {
        self.inner.wait().await
    }

    /// Sends SIGKILL. The caller must still [`wait`](Child::wait) to reap.
    pub fn kill(&mut self) {
        let _ = self.inner.start_kill();
    }

    /// Access to the underlying tokio child for advanced supervision.
    #[allow(dead_code)]
    pub fn inner_mut(&mut self) -> &mut TokioChild {
        &mut self.inner
    }
}

/// A client, its notification stream, and the owning child process.
pub struct SpawnedSidecar {
    pub client: SidecarClient,
    pub notifications: NotificationStream,
    pub child: Child,
}

impl SpawnedSidecar {
    /// Splits the value so the runtime can own the client/stream separately
    /// from its supervision loop (mirrors `main.go`'s client + `Child`).
    #[allow(dead_code)]
    pub fn into_parts(self) -> (SidecarClient, NotificationStream, Child) {
        (self.client, self.notifications, self.child)
    }

    /// Gracefully stops the sidecar: close stdin, wait briefly, then kill and
    /// reap. Always leaves no child behind.
    pub async fn shutdown(self) {
        self.shutdown_with_grace(SHUTDOWN_GRACE).await;
    }

    /// [`shutdown`](Self::shutdown) with an explicit grace period (tests).
    pub async fn shutdown_with_grace(self, grace: Duration) {
        let SpawnedSidecar {
            client,
            notifications,
            mut child,
        } = self;
        drop(notifications);

        // Closing the client flushes and closes stdin; the sidecar's stdin
        // EOF path exits cleanly. Bound the close so a wedged writer cannot
        // block teardown.
        let _ = timeout(grace, client.close()).await;

        match timeout(grace, child.wait()).await {
            Ok(Ok(_)) | Ok(Err(_)) => {}
            Err(_) => {
                child.kill();
                let _ = child.wait().await;
            }
        }
    }
}

/// Resolves and spawns the sidecar.
///
/// `cmd` is the module-level equivalent of `--sidecar-cmd`; when it is absent
/// `$PDS_SIDECAR_CMD` is consulted, then discovery runs.
pub async fn spawn_sidecar(cmd: Option<&OsStr>) -> Result<SpawnedSidecar, Error> {
    let line = match cmd {
        Some(value) if !value.is_empty() => Some(value.to_os_string()),
        _ => std::env::var_os("PDS_SIDECAR_CMD").filter(|value| !value.is_empty()),
    };
    if let Some(line) = line {
        let (program, args) = split_cmd(&line)?;
        return spawn_sidecar_process(OsStr::new(&program), &args, None).await;
    }

    let dir = discover_sidecar_dir().ok_or_else(|| {
        Error::Spawn(
            "could not locate the sidecar; install it (see packaging/linux) or set \
             $PDS_SIDECAR_CMD to a command that runs sidecar/src/index.ts"
                .to_string(),
        )
    })?;
    spawn_in(&dir).await
}

/// Finds where the sidecar lives when no explicit command is given.
pub fn discover_sidecar_dir() -> Option<PathBuf> {
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf));
    let cwd = std::env::current_dir().ok();
    discover_sidecar_dir_from(
        exe_dir.as_deref(),
        cwd.as_deref(),
        std::env::var_os("PDS_SIDECAR_DIR").as_deref(),
        std::env::var_os("XDG_DATA_HOME").as_deref(),
    )
}

/// Discovery with explicit executable directory, cwd, and environment values
/// (deterministic tests reuse this exact path).
pub fn discover_sidecar_dir_from(
    exe_dir: Option<&Path>,
    cwd: Option<&Path>,
    sidecar_dir_env: Option<&OsStr>,
    xdg_data_home: Option<&OsStr>,
) -> Option<PathBuf> {
    candidate_dirs_from(exe_dir, cwd, sidecar_dir_env, xdg_data_home)
        .into_iter()
        .find(|dir| is_launchable(dir))
}

/// Discovery candidates with explicit environment values (deterministic
/// tests; production discovery also walks the current directory).
#[allow(dead_code)]
pub fn candidate_dirs_with(
    exe_dir: Option<&Path>,
    sidecar_dir_env: Option<&OsStr>,
    xdg_data_home: Option<&OsStr>,
) -> Vec<PathBuf> {
    candidate_dirs_from(exe_dir, None, sidecar_dir_env, xdg_data_home)
}

fn candidate_dirs_from(
    exe_dir: Option<&Path>,
    cwd: Option<&Path>,
    sidecar_dir_env: Option<&OsStr>,
    xdg_data_home: Option<&OsStr>,
) -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(dir) = sidecar_dir_env.filter(|value| !value.is_empty()) {
        candidates.push(PathBuf::from(dir));
    }
    if let Some(exe_dir) = exe_dir {
        candidates.push(exe_dir.join("sidecar"));
        candidates.push(exe_dir.join("../sidecar"));
        candidates.push(exe_dir.join("../share/proton-drive-sync/sidecar"));
    }
    if let Some(exe_dir) = exe_dir {
        candidates.extend(repo_sidecar_candidates(exe_dir));
    }
    // pds-native sets the child cwd to the engine binary's directory, so the
    // current directory walk is a second, equally deliberate path to the
    // checkout for manually launched development engines.
    if let Some(cwd) = cwd {
        candidates.extend(repo_sidecar_candidates(cwd));
    }
    candidates.push(app_data_dir(xdg_data_home).join("sidecar"));
    candidates.push(PathBuf::from("sidecar"));
    candidates
}

/// Repository-sidecar candidates derived from the `engine-rs` crate marker.
///
/// Only an ancestor containing `engine-rs/Cargo.toml` is treated as the
/// checkout root; arbitrary parent directories are never probed. The depth
/// bound matches the engine discovery walk in `pds-native`.
fn repo_sidecar_candidates(start: &Path) -> Vec<PathBuf> {
    for ancestor in start.ancestors().take(8) {
        if ancestor.join("engine-rs").join("Cargo.toml").is_file() {
            return vec![ancestor.join("sidecar")];
        }
    }
    Vec::new()
}

/// `$XDG_DATA_HOME/proton-drive-sync`, defaulting to
/// `~/.local/share/proton-drive-sync`.
#[allow(dead_code)]
pub fn xdg_data_dir() -> PathBuf {
    app_data_dir(std::env::var_os("XDG_DATA_HOME").as_deref())
}

fn app_data_dir(xdg_data_home: Option<&OsStr>) -> PathBuf {
    let base = match xdg_data_home.filter(|value| !value.is_empty()) {
        Some(value) => PathBuf::from(value),
        None => match std::env::var_os("HOME") {
            Some(home) if !home.is_empty() => PathBuf::from(home).join(".local/share"),
            _ => return PathBuf::from("proton-drive-sync"),
        },
    };
    base.join("proton-drive-sync")
}

/// Whether `dir` has a runnable sidecar entry.
pub fn is_launchable(dir: &Path) -> bool {
    if is_file(&dir.join("dist/index.js")) {
        return true;
    }
    is_file(&dir.join("src/index.ts")) && is_dir(&dir.join("node_modules"))
}

fn is_file(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file())
}

fn is_dir(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|metadata| metadata.is_dir())
}

async fn spawn_in(dir: &Path) -> Result<SpawnedSidecar, Error> {
    // `@protontech/crypto` ships raw TypeScript, so the source entry needs
    // `tsx`; the compiled entry runs on plain node (AGENT.md sidecar gotchas).
    if is_file(&dir.join("dist/index.js")) {
        spawn_sidecar_process(
            OsStr::new("node"),
            &["dist/index.js".to_string()],
            Some(dir),
        )
        .await
        .map_err(|error| Error::Spawn(format!("spawn sidecar from {}: {error}", dir.display())))
    } else if is_file(&dir.join("src/index.ts")) {
        spawn_sidecar_process(
            OsStr::new("npx"),
            &["tsx".to_string(), "src/index.ts".to_string()],
            Some(dir),
        )
        .await
        .map_err(|error| Error::Spawn(format!("spawn sidecar from {}: {error}", dir.display())))
    } else {
        Err(Error::Spawn(format!(
            "no runnable sidecar in {} (need dist/index.js or src/index.ts + node_modules)",
            dir.display()
        )))
    }
}

/// Spawns a sidecar command with piped stdio (stderr inherited for human
/// logs) and connects a client over it.
pub async fn spawn_sidecar_process(
    program: &OsStr,
    args: &[String],
    dir: Option<&Path>,
) -> Result<SpawnedSidecar, Error> {
    let mut command = Command::new(program);
    command
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        // Last-resort orphan guard; explicit shutdown still reaps normally.
        .kill_on_drop(true);
    if let Some(dir) = dir {
        command.current_dir(dir);
    }

    let mut child = command
        .spawn()
        .map_err(|error| Error::Spawn(format!("spawn `{}`: {error}", program.to_string_lossy())))?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| Error::Spawn("sidecar stdin is unavailable".to_string()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Error::Spawn("sidecar stdout is unavailable".to_string()))?;
    let (client, notifications) = SidecarClient::new(stdout, stdin);

    Ok(SpawnedSidecar {
        client,
        notifications,
        child: Child { inner: child },
    })
}

/// Splits a sidecar command line into program + args with whitespace rules
/// matching Go's `strings.Fields`.
pub fn split_cmd(line: &OsStr) -> Result<(String, Vec<String>), Error> {
    let line = line.to_string_lossy();
    let mut fields = line.split_whitespace().map(str::to_string);
    let program = fields
        .next()
        .ok_or_else(|| Error::Spawn("empty sidecar command".to_string()))?;
    Ok((program, fields.collect()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_file(path: &Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, []).unwrap();
    }

    #[test]
    fn ts_entry_requires_node_modules() {
        let temp = tempfile::tempdir().unwrap();
        let with_modules = temp.path().join("with-nm");
        write_file(&with_modules.join("src/index.ts"));
        std::fs::create_dir_all(with_modules.join("node_modules")).unwrap();
        assert!(is_launchable(&with_modules));

        let bare = temp.path().join("bare");
        write_file(&bare.join("src/index.ts"));
        assert!(!is_launchable(&bare));
    }

    #[test]
    fn dist_entry_does_not_need_node_modules() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("dist-only");
        write_file(&dir.join("dist/index.js"));
        assert!(is_launchable(&dir));
    }

    #[test]
    fn split_rejects_empty_and_splits_whitespace() {
        assert!(split_cmd(OsStr::new("   ")).is_err());
        let (program, args) = split_cmd(OsStr::new("npx tsx src/index.ts")).unwrap();
        assert_eq!(program, "npx");
        assert_eq!(args, vec!["tsx", "src/index.ts"]);
    }

    #[test]
    fn discovery_covers_installed_layouts() {
        let prefix = Path::new("/usr/local");
        let bin = prefix.join("bin");
        let dirs = candidate_dirs_with(Some(&bin), None, None);
        assert!(dirs.contains(&bin.join("sidecar")));
        assert!(dirs.contains(&bin.join("../sidecar")));
        assert!(dirs.contains(&bin.join("../share/proton-drive-sync/sidecar")));
        assert!(
            dirs.iter()
                .any(|dir| dir.ends_with("proton-drive-sync/sidecar"))
        );
        assert_eq!(dirs.last(), Some(&PathBuf::from("sidecar")));
    }

    #[test]
    fn repository_sidecar_is_found_from_engine_rs_target_debug() {
        let repo = tempfile::tempdir().unwrap();
        let target_debug = repo.path().join("engine-rs/target/debug");
        std::fs::create_dir_all(&target_debug).unwrap();
        write_file(&repo.path().join("engine-rs/Cargo.toml"));
        // The exact development layout pds-native creates: the engine binary
        // runs with cwd set to engine-rs/target/debug.
        let sidecar = repo.path().join("sidecar");
        write_file(&sidecar.join("src/index.ts"));
        std::fs::create_dir_all(sidecar.join("node_modules")).unwrap();
        let engine = target_debug.join("pds-engine");
        write_file(&engine);
        let xdg = repo.path().join("xdg");

        // Executable-directory ancestors alone must find the checkout root.
        let found = discover_sidecar_dir_from(
            Some(&target_debug),
            Some(&target_debug),
            None,
            Some(xdg.as_os_str()),
        )
        .expect("repository sidecar");
        assert_eq!(found, sidecar);

        // A manually launched binary with only cwd inside the checkout works
        // through the same ancestor strategy.
        let found = discover_sidecar_dir_from(
            Some(Path::new("/nonexistent/bin")),
            Some(&target_debug),
            None,
            Some(xdg.as_os_str()),
        )
        .expect("cwd repository sidecar");
        assert_eq!(found, sidecar);

        // An explicit override still wins over repository discovery.
        let override_dir = repo.path().join("custom-sidecar");
        write_file(&override_dir.join("dist/index.js"));
        let found = discover_sidecar_dir_from(
            Some(&target_debug),
            Some(&target_debug),
            Some(override_dir.as_os_str()),
            Some(xdg.as_os_str()),
        )
        .expect("explicit sidecar");
        assert_eq!(found, override_dir);
    }

    #[test]
    fn explicit_sidecar_dir_wins() {
        let dirs = candidate_dirs_with(
            Some(Path::new("/usr/local/bin")),
            Some(OsStr::new("/custom/sidecar")),
            Some(OsStr::new("/xdg")),
        );
        assert_eq!(dirs.first(), Some(&PathBuf::from("/custom/sidecar")));
        assert!(dirs.contains(&PathBuf::from("/xdg/proton-drive-sync/sidecar")));
    }
}
