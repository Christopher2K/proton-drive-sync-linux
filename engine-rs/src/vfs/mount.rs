//! Mountpoint preflight, mount, and unmount boundaries.
//!
//! A FUSE mount outlives the process that served it. After a crash or a
//! `SIGKILL`, the mountpoint is still attached in the kernel but its session is
//! gone: every access returns `ENOTCONN` (or blocks forever). The app must
//! detect that **before** it starts a sync session, otherwise it would silently
//! write into a dead mount and hang the UI.
//!
//! [`mountpoint_state`] combines `/proc/self/mountinfo` with a bounded
//! directory probe. A mount that answers is [`MountState::Live`] (another
//! session owns it — mounting a second session would be wrong); one that times
//! out or reports a stale-session errno is [`MountState::Stale`].
//! [`ensure_placeholder_mountpoint`] turns those states into the actionable
//! error the app shows instead of proceeding.
//!
//! [`mount`] performs the actual `fuser` mount (RW: per-file read-only
//! enforcement lives in the filesystem's `open`/`setattr`, because a kernel
//! `MountOption::RO` would block `create` before the filesystem ever sees it).
//! It accepts any `fuser::Filesystem`, so the integration adapter can wrap or
//! instrument [`super::fs::PdsFs`] without changing the boundary.
//! [`MountHandle::unmount`] tears it down; dropping the handle also unmounts.
//! Real-kernel behaviour is exercised by the later FUSE integration gate; this
//! module's unit tests cover parsing, probe classification, and the bounded
//! `fusermount3` fallback.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use fuser::{BackgroundSession, Config, MountOption};

/// The mountinfo file inspected by the preflight.
pub const MOUNTINFO_PATH: &str = "/proc/self/mountinfo";

/// Returns `None` when a real kernel FUSE mount is possible on this host, or
/// an explicit human-readable reason to skip with.
///
/// Tests must report the reason rather than silently passing; kernel FUSE
/// needs `/dev/fuse` and a runnable setuid `fusermount3`/`fusermount` helper.
#[cfg(test)]
pub fn fuse_environment_reason() -> Option<String> {
    if std::fs::metadata("/dev/fuse").is_err() {
        return Some("/dev/fuse does not exist on this host".to_owned());
    }
    let mut dirs: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|paths| std::env::split_paths(&paths).collect())
        .unwrap_or_default();
    for dir in ["/run/wrappers/bin", "/usr/bin", "/bin"] {
        dirs.push(PathBuf::from(dir));
    }
    for helper in ["fusermount3", "fusermount"] {
        for dir in &dirs {
            let path = dir.join(helper);
            if path.is_file()
                && std::process::Command::new(&path)
                    .arg("--version")
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()
                    .is_ok_and(|status| status.success())
            {
                return None;
            }
        }
    }
    Some("no runnable fusermount3/fusermount helper on PATH".to_owned())
}

/// Proves that a real FUSE mount can be created **and served** on this host.
///
/// The Go engine probes with a throwaway served mount before it starts the
/// sync engine; a bare `spawn_mount` is insufficient because a session that
/// never answers leaves every kernel caller blocked (AGENT.md M3.4). This
/// mounts a minimal read-only filesystem in a private temp directory, forces
/// a `readdir` through the kernel, and tears the mount down again.
///
/// Returns `false` when `/dev/fuse`, the mount helper, or the served session
/// is unavailable. Never panics and never leaves a mount behind on a normal
/// host.
pub fn probe_fuse_available() -> bool {
    static PROBE_SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
    let base = std::env::temp_dir().join(format!("pds-fuse-probe-{}-{seq}", std::process::id()));
    let mountpoint = base.join("mnt");
    let state_dir = base.join("state");
    let backing_dir = base.join("backing");
    if std::fs::create_dir_all(&mountpoint).is_err()
        || std::fs::create_dir_all(&state_dir).is_err()
        || std::fs::create_dir_all(&backing_dir).is_err()
    {
        let _ = std::fs::remove_dir_all(&base);
        return false;
    }
    let options = MountOptions {
        fs_name: "pds-probe".to_owned(),
        subtype: "pds-probe".to_owned(),
        n_threads: 2,
    };
    // Serve the same filesystem the placeholder view uses, over a throwaway
    // store. This is the Go probe's contract: a bare session can mount while
    // every kernel request still blocks, so the probe must prove a real
    // request is answered.
    let filesystem =
        super::fs::PdsFs::new(Arc::new(crate::store::Store::new()), state_dir, backing_dir);
    let handle = match mount(filesystem, &mountpoint, &options) {
        Ok(handle) => handle,
        Err(_) => {
            let _ = std::fs::remove_dir_all(&base);
            return false;
        }
    };
    let served = read_dir_within(&mountpoint, PROBE_TIMEOUT);
    let unmounted = match handle.unmount_within(PROBE_UNMOUNT_TIMEOUT) {
        Ok(()) => true,
        Err(_) => {
            // A wedged session must not hold the probe open. The lazy detach
            // is safe here: the mount belongs to this probe and no user has
            // ever seen it.
            lazy_unmount(&mountpoint, PROBE_UNMOUNT_TIMEOUT).is_ok()
        }
    };
    let _ = std::fs::remove_dir_all(&base);
    served && unmounted
}

/// How long the served FUSE probe waits for a directory answer.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound for tearing the throwaway probe mount down.
const PROBE_UNMOUNT_TIMEOUT: Duration = Duration::from_secs(1);

fn read_dir_within(path: &Path, timeout: Duration) -> bool {
    let (tx, rx) = mpsc::channel();
    let target = path.to_path_buf();
    std::thread::spawn(move || {
        // Force a real FUSE readdir; a cached dentry can satisfy metadata
        // without ever contacting a dead session.
        let result = std::fs::read_dir(&target).map(|mut entries| {
            let _ = entries.next();
        });
        let _ = tx.send(result.is_ok());
    });
    rx.recv_timeout(timeout).unwrap_or(false)
}

/// What is attached at a path the app wants to use as its placeholder view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MountState {
    /// Not a mountpoint (or the path does not exist yet): safe to mount.
    Free,
    /// A mountpoint that answered a directory probe: another live session.
    Live { mountpoint: PathBuf, fstype: String },
    /// A mountpoint whose session is gone: accessing it blocks or fails.
    Stale {
        mountpoint: PathBuf,
        fstype: String,
        reason: String,
    },
    /// A mountpoint that exists but the probe failed for another reason.
    Unreachable {
        mountpoint: PathBuf,
        fstype: String,
        reason: String,
    },
}

impl MountState {
    /// Reports whether anything is attached at the path, including a stale
    /// mount.
    #[cfg(test)]
    pub fn is_mounted(&self) -> bool {
        !matches!(self, Self::Free)
    }
}

/// A refusal to start the placeholder session at a path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MountpointError {
    /// Another live session already owns the mountpoint.
    Busy { mountpoint: PathBuf, fstype: String },
    /// The previous session died without unmounting; the mount is dead.
    Stale {
        mountpoint: PathBuf,
        fstype: String,
        reason: String,
    },
    /// The mountpoint could not be inspected (permission, transient error).
    Unreachable {
        mountpoint: PathBuf,
        fstype: String,
        reason: String,
    },
}

impl fmt::Display for MountpointError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Busy { mountpoint, fstype } => write!(
                formatter,
                "the sync root {} is already mounted as {fstype}; another sync session may be \
                 running. Close it, or unmount with `fusermount3 -uz {}` and retry.",
                mountpoint.display(),
                mountpoint.display()
            ),
            Self::Stale {
                mountpoint,
                fstype,
                reason,
            } => write!(
                formatter,
                "the sync root {} is covered by a stale {fstype} mount left by an earlier session \
                 that stopped without unmounting ({reason}). Refusing to sync into a dead mount. \
                 Unmount it with `fusermount3 -uz {}` (or reboot) and retry.",
                mountpoint.display(),
                mountpoint.display()
            ),
            Self::Unreachable {
                mountpoint,
                fstype,
                reason,
            } => write!(
                formatter,
                "the sync root {} is a {fstype} mountpoint that cannot be inspected ({reason}). \
                 Refusing to sync into it. Unmount it with `fusermount3 -uz {}` and retry.",
                mountpoint.display(),
                mountpoint.display()
            ),
        }
    }
}

impl std::error::Error for MountpointError {}

/// Inspects `root` and refuses to start a placeholder session if anything is
/// already attached there.
///
/// This is the app's preflight: it returns quickly even when the existing mount
/// is wedged.
pub fn ensure_placeholder_mountpoint(
    root: &Path,
    timeout: Duration,
) -> Result<(), MountpointError> {
    refusal(mountpoint_state(root, timeout))
}

fn refusal(state: MountState) -> Result<(), MountpointError> {
    match state {
        MountState::Free => Ok(()),
        MountState::Live { mountpoint, fstype } => {
            Err(MountpointError::Busy { mountpoint, fstype })
        }
        MountState::Stale {
            mountpoint,
            fstype,
            reason,
        } => Err(MountpointError::Stale {
            mountpoint,
            fstype,
            reason,
        }),
        MountState::Unreachable {
            mountpoint,
            fstype,
            reason,
        } => Err(MountpointError::Unreachable {
            mountpoint,
            fstype,
            reason,
        }),
    }
}

/// Reports what is attached at `root`, if anything.
///
/// The probe runs on a helper thread so a wedged FUSE mount cannot block the
/// caller past `timeout`. A timed-out helper thread is left behind; the process
/// exits long before it matters.
pub fn mountpoint_state(root: &Path, timeout: Duration) -> MountState {
    let target = normalize_path(root);
    let Some((mountpoint, fstype)) = find_mount(&target) else {
        return MountState::Free;
    };
    state_from_probe(mountpoint, fstype, probe(&target, timeout), timeout)
}

enum Probe {
    Served,
    TimedOut,
    Failed(io::Error),
}

fn probe(path: &Path, timeout: Duration) -> Probe {
    let (tx, rx) = mpsc::channel();
    let target = path.to_path_buf();
    std::thread::spawn(move || {
        // `read_dir` forces a real FUSE readdir; a dead session answers
        // ENOTCONN or blocks. A plain metadata call can be satisfied from a
        // cached dentry on some kernels.
        let result = std::fs::read_dir(&target).map(|mut entries| {
            let _ = entries.next();
        });
        let _ = tx.send(result);
    });
    match rx.recv_timeout(timeout) {
        Ok(Ok(())) => Probe::Served,
        Ok(Err(error)) => Probe::Failed(error),
        Err(_) => Probe::TimedOut,
    }
}

fn state_from_probe(
    mountpoint: PathBuf,
    fstype: String,
    probe: Probe,
    timeout: Duration,
) -> MountState {
    match probe {
        Probe::Served => MountState::Live { mountpoint, fstype },
        Probe::TimedOut => MountState::Stale {
            mountpoint,
            fstype,
            reason: format!("no response within {timeout:?}"),
        },
        Probe::Failed(error) if is_stale_error(&error) => MountState::Stale {
            mountpoint,
            fstype,
            reason: error.to_string(),
        },
        Probe::Failed(error) => MountState::Unreachable {
            mountpoint,
            fstype,
            reason: error.to_string(),
        },
    }
}

/// Errnos a kernel returns for a FUSE mount whose serving process is gone.
fn is_stale_error(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(code)
            if code == libc::ENOTCONN
                || code == libc::ENODEV
                || code == libc::EIO
                || code == libc::ESTALE
                || code == libc::ENOENT
    )
}

/// Finds the FUSE mount at `target` in `/proc/self/mountinfo`.
fn find_mount(target: &Path) -> Option<(PathBuf, String)> {
    find_mount_in(target, Path::new(MOUNTINFO_PATH))
}

/// Finds the FUSE mount at `target` in the supplied mountinfo file.
///
/// Only FUSE mounts matter here: a sync root that happens to sit on its own
/// disk mount (e.g. `/mnt/data`) is perfectly mountable over, and refusing it
/// would make the app unusable there.
fn find_mount_in(target: &Path, mountinfo: &Path) -> Option<(PathBuf, String)> {
    let text = std::fs::read_to_string(mountinfo).ok()?;
    text.lines()
        .filter_map(parse_mountinfo_line)
        .find(|(mountpoint, fstype)| mountpoint == target && is_fuse(fstype))
}

/// Reports whether `fstype` is a FUSE filesystem type.
pub fn is_fuse(fstype: &str) -> bool {
    fstype == "fuse" || fstype.starts_with("fuse.")
}

/// Parses one mountinfo line: the mountpoint is field 5, the filesystem type
/// follows the `-` separator. Paths are octal-escaped (`\040` = space).
pub fn parse_mountinfo_line(line: &str) -> Option<(PathBuf, String)> {
    let mut fields = line.split(' ');
    // 1 mount id, 2 parent id, 3 major:minor, 4 root, 5 mount point, 6 opts.
    let _id = fields.next()?;
    let _parent = fields.next()?;
    let _device = fields.next()?;
    let _root = fields.next()?;
    let mountpoint = fields.next()?;
    let _options = fields.next()?;
    let rest: Vec<&str> = fields.collect();
    let separator = rest.iter().position(|field| *field == "-")?;
    let fstype = *rest.get(separator + 1)?;
    Some((
        PathBuf::from(unescape_mountinfo(mountpoint)),
        fstype.to_owned(),
    ))
}

/// Decodes a mountinfo path's octal escapes (`\040` and friends).
pub fn unescape_mountinfo(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' && index + 3 < bytes.len() {
            let octal = &raw[index + 1..index + 4];
            if let Ok(value) = u8::from_str_radix(octal, 8) {
                out.push(value as char);
                index += 4;
                continue;
            }
        }
        out.push(bytes[index] as char);
        index += 1;
    }
    out
}

/// Absolute, symlink-resolved where possible.
///
/// On a dead mount `canonicalize` itself can fail, so fall back to resolving
/// the parent and keeping the final component.
pub fn normalize_path(path: &Path) -> PathBuf {
    if let Ok(canonical) = path.canonicalize() {
        return canonical;
    }
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    match (absolute.parent(), absolute.file_name()) {
        (Some(parent), Some(name)) => parent
            .canonicalize()
            .map(|canonical| canonical.join(name))
            .unwrap_or(absolute),
        _ => absolute,
    }
}

/// Detaches `root` with `fusermount3 -uz` after the normal unmount of an
/// app-owned mount fails.
///
/// Startup preflight must only inspect mountpoints; it must never call this on
/// a live mount owned by another session.
pub fn lazy_unmount(root: &Path, timeout: Duration) -> io::Result<()> {
    lazy_unmount_with(OsStr::new("fusermount3"), root, timeout)
}

fn lazy_unmount_with(program: &OsStr, root: &Path, timeout: Duration) -> io::Result<()> {
    let mut args = Vec::with_capacity(2);
    args.push(OsString::from("-uz"));
    args.push(root.as_os_str().to_os_string());
    match run_with_timeout(program, &args, timeout) {
        Ok(output) if output.status.success() => Ok(()),
        Ok(output) => {
            let detail = String::from_utf8_lossy(&output.stderr);
            let detail = detail.trim();
            let message = if detail.is_empty() {
                format!("fusermount3 -uz {}: {}", root.display(), output.status)
            } else {
                format!(
                    "fusermount3 -uz {}: {}: {detail}",
                    root.display(),
                    output.status
                )
            };
            Err(io::Error::other(message))
        }
        Err(error) if error.kind() == io::ErrorKind::TimedOut => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "fusermount3 -uz {} timed out after {timeout:?}: {error}",
                root.display()
            ),
        )),
        Err(error) => Err(io::Error::new(
            error.kind(),
            format!("fusermount3 -uz {}: {error}", root.display()),
        )),
    }
}

/// Runs a command with stdout/stderr captured and a hard wall-clock bound.
fn run_with_timeout(
    program: &OsStr,
    args: &[OsString],
    timeout: Duration,
) -> io::Result<std::process::Output> {
    // A freshly written test script can briefly report ETXTBSY while another
    // thread's fork/exec inherits its write descriptor. The production helper
    // is never open for writing; retrying is harmless and keeps tests
    // deterministic under the parallel test runner.
    let mut child = {
        let mut attempts = 0;
        loop {
            match Command::new(program)
                .args(args)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
            {
                Ok(child) => break child,
                Err(error) if error.raw_os_error() == Some(libc::ETXTBSY) && attempts < 20 => {
                    attempts += 1;
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(error) => return Err(error),
            }
        }
    };
    let deadline = Instant::now() + timeout;
    loop {
        if child.try_wait()?.is_some() {
            return child.wait_with_output();
        }
        let now = Instant::now();
        if now >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("no completion within {timeout:?}"),
            ));
        }
        let remaining = deadline.saturating_duration_since(now);
        std::thread::sleep(remaining.min(Duration::from_millis(10)));
    }
}

/// Mount-time options for the placeholder view.
#[derive(Debug, Clone)]
pub struct MountOptions {
    /// Filesystem name reported in mountinfo.
    pub fs_name: String,
    /// FUSE subtype (`fuse.<subtype>` in mountinfo).
    pub subtype: String,
    /// FUSE event-loop threads. More than one keeps a bounded hydration wait
    /// in `open`/`read` from stalling every other request on the mount (the
    /// go-fuse server the Rust engine replaces is concurrent).
    pub n_threads: usize,
}

impl Default for MountOptions {
    fn default() -> Self {
        Self {
            fs_name: "pds".to_owned(),
            subtype: "pds".to_owned(),
            n_threads: 4,
        }
    }
}

/// A live placeholder mount owned by this process.
///
/// The mount is RW at the kernel level; per-file read-only enforcement lives
/// in [`PdsFs`] so `create` can run. Dropping the handle also unmounts, but
/// callers should prefer [`MountHandle::unmount`] to observe teardown errors.
#[derive(Debug)]
pub struct MountHandle {
    mountpoint: PathBuf,
    session: Option<BackgroundSession>,
}

impl MountHandle {
    /// Path of the live mount.
    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }

    /// Unmounts and joins the FUSE session thread.
    pub fn unmount(mut self) -> io::Result<()> {
        self.teardown()
    }

    /// Unmounts with a hard wall-clock bound.
    ///
    /// `fuser`'s `umount_and_join` can block behind a wedged kernel request
    /// (for example an in-flight hydration on a session that is being torn
    /// down). Engine shutdown must not inherit that wait: the actual unmount
    /// runs on a helper thread and the caller gets a timeout error it can
    /// turn into a bounded `fusermount3 -uz` fallback.
    pub fn unmount_within(self, timeout: Duration) -> io::Result<()> {
        let mountpoint = self.mountpoint.clone();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let result = self.unmount();
            let _ = tx.send(result);
        });
        match rx.recv_timeout(timeout) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "unmount {} did not finish within {timeout:?}",
                    mountpoint.display()
                ),
            )),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(io::Error::other(format!(
                "unmount {} helper exited without a result",
                mountpoint.display()
            ))),
        }
    }

    fn teardown(&mut self) -> io::Result<()> {
        let Some(session) = self.session.take() else {
            return Ok(());
        };
        session.umount_and_join().map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "unmount {} failed: {error}; a busy mount may need `fusermount3 -uz {}`",
                    self.mountpoint.display(),
                    self.mountpoint.display()
                ),
            )
        })
    }
}

impl Drop for MountHandle {
    fn drop(&mut self) {
        let _ = self.teardown();
    }
}

/// Mounts `filesystem` at `mountpoint` and returns the live handle.
///
/// The caller is responsible for the ordering around this call: preflight
/// ([`ensure_placeholder_mountpoint`]) before engine startup, mount only after
/// initial sync and watcher readiness, unmount before sign-out/mode-switch or
/// process exit.
pub fn mount<FS: fuser::Filesystem>(
    filesystem: FS,
    mountpoint: impl AsRef<Path>,
    options: &MountOptions,
) -> io::Result<MountHandle> {
    let mountpoint = mountpoint.as_ref();
    let mut config = Config::default();
    config.mount_options = vec![
        MountOption::RW,
        MountOption::NoDev,
        MountOption::NoSuid,
        MountOption::FSName(options.fs_name.clone()),
        MountOption::Subtype(options.subtype.clone()),
    ];
    config.n_threads = Some(options.n_threads.max(1));
    let session = fuser::spawn_mount(filesystem, mountpoint, &config).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "mount {} failed: {error}; verify /dev/fuse exists and that fusermount3 is \
                 installed and permitted",
                mountpoint.display()
            ),
        )
    })?;
    Ok(MountHandle {
        mountpoint: mountpoint.to_path_buf(),
        session: Some(session),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;

    fn probe_failure(code: i32) -> Probe {
        Probe::Failed(io::Error::from_raw_os_error(code))
    }

    fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        let mut file = std::fs::File::create(&path).unwrap();
        file.write_all(body.as_bytes()).unwrap();
        drop(file);
        let mut permissions = std::fs::metadata(&path).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&path, permissions).unwrap();
        path
    }

    #[test]
    fn default_mount_options_match_the_rw_placeholder_view() {
        let options = MountOptions::default();
        assert_eq!(options.fs_name, "pds");
        assert_eq!(options.subtype, "pds");
        assert!(
            options.n_threads > 1,
            "a single event loop would let one hydration wait stall the mount"
        );
    }

    #[test]
    fn parses_mountinfo_escapes_and_fstype() {
        let line = "36 1 0:32 / /tmp/foo\\040bar rw,nosuid,nodev - fuse.pds pds rw,user_id=1000";
        let (mountpoint, fstype) = parse_mountinfo_line(line).expect("valid mountinfo line");
        assert_eq!(mountpoint, PathBuf::from("/tmp/foo bar"));
        assert_eq!(fstype, "fuse.pds");
    }

    #[test]
    fn only_fuse_mounts_are_treated_as_occupied() {
        assert!(is_fuse("fuse"));
        assert!(is_fuse("fuse.pds"));
        assert!(is_fuse("fuse.sshfs"));
        assert!(!is_fuse("ext4"));
        assert!(!is_fuse("tmpfs"));
    }

    #[test]
    fn finds_only_fuse_mounts_in_mountinfo() {
        let dir = tempfile::tempdir().unwrap();
        let mountinfo = dir.path().join("mountinfo");
        std::fs::write(
            &mountinfo,
            "10 1 0:1 / /data rw - ext4 /dev/sda1 rw\n\
             11 1 0:2 / /mnt/pds rw - fuse.pds pds rw\n",
        )
        .unwrap();
        assert_eq!(
            find_mount_in(Path::new("/data"), &mountinfo),
            // A plain disk mount is mountable over.
            None
        );
        assert_eq!(
            find_mount_in(Path::new("/mnt/pds"), &mountinfo),
            Some((PathBuf::from("/mnt/pds"), "fuse.pds".to_owned()))
        );
    }

    #[test]
    fn ordinary_directory_is_free() {
        let dir = tempfile::tempdir().unwrap();
        let state = mountpoint_state(dir.path(), Duration::from_millis(200));
        assert_eq!(state, MountState::Free);
        assert!(!state.is_mounted());
        assert!(ensure_placeholder_mountpoint(dir.path(), Duration::from_millis(200)).is_ok());
    }

    #[test]
    fn served_probe_is_live_and_probe_errors_are_classified() {
        let live = state_from_probe(
            PathBuf::from("/mnt/pds"),
            "fuse.pds".to_owned(),
            Probe::Served,
            Duration::from_secs(1),
        );
        assert!(matches!(live, MountState::Live { .. }));
        let error = refusal(live).unwrap_err();
        assert!(matches!(error, MountpointError::Busy { .. }));
        assert!(error.to_string().contains("already mounted"));

        for code in [
            libc::ENOTCONN,
            libc::ENODEV,
            libc::EIO,
            libc::ESTALE,
            libc::ENOENT,
        ] {
            let state = state_from_probe(
                PathBuf::from("/mnt/pds"),
                "fuse.pds".to_owned(),
                probe_failure(code),
                Duration::from_secs(1),
            );
            assert!(
                matches!(state, MountState::Stale { .. }),
                "errno {code} should classify as stale: {state:?}"
            );
        }

        let timed_out = state_from_probe(
            PathBuf::from("/mnt/pds"),
            "fuse.pds".to_owned(),
            Probe::TimedOut,
            Duration::from_millis(50),
        );
        assert!(matches!(timed_out, MountState::Stale { .. }));
        assert!(
            refusal(timed_out)
                .unwrap_err()
                .to_string()
                .contains("stale")
        );

        let denied = state_from_probe(
            PathBuf::from("/mnt/pds"),
            "fuse.pds".to_owned(),
            probe_failure(libc::EACCES),
            Duration::from_secs(1),
        );
        assert!(matches!(denied, MountState::Unreachable { .. }));
    }

    #[test]
    fn lazy_unmount_passes_the_lazy_flags_and_root() {
        let dir = tempfile::tempdir().unwrap();
        let args_path = dir.path().join("args");
        let script = write_script(
            dir.path(),
            "fusermount3",
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"{}\"\n",
                args_path.display()
            ),
        );
        let root = dir.path().join("root with spaces;not-a-command");
        lazy_unmount_with(script.as_os_str(), &root, Duration::from_secs(1)).unwrap();
        let args = std::fs::read_to_string(args_path).unwrap();
        assert_eq!(args, format!("-uz\n{}\n", root.display()));
    }

    #[test]
    fn lazy_unmount_reports_helper_output() {
        let dir = tempfile::tempdir().unwrap();
        let script = write_script(
            dir.path(),
            "fusermount3",
            "#!/bin/sh\necho 'kernel still busy' >&2\nexit 23\n",
        );
        let error = lazy_unmount_with(
            script.as_os_str(),
            Path::new("/mnt/pds"),
            Duration::from_secs(1),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("kernel still busy"),
            "error = {error}"
        );
    }

    #[test]
    fn lazy_unmount_is_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let script = write_script(
            dir.path(),
            "fusermount3",
            "#!/bin/sh\nwhile :; do :; done\n",
        );
        let started = Instant::now();
        let error = lazy_unmount_with(
            script.as_os_str(),
            Path::new("/mnt/pds"),
            Duration::from_millis(50),
        )
        .unwrap_err();
        assert!(error.to_string().contains("timed out"), "error = {error}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "lazy unmount was not bounded: {:?}",
            started.elapsed()
        );
    }
}
