//! Linux integration: XDG autostart and FUSE-aware folder opening.
//!
//! The NSH shell owns its window and tray, but two desktop behaviours stay
//! native because a TSX/NSH built-in cannot express them safely:
//!
//! - A custom XDG autostart entry that always launches the app with
//!   `--minimized`. The existing MyGo entry
//!   (`Proton-Drive-Sync.desktop`, `--mygo-opened-at-login`) and older
//!   entries (`proton-drive-sync.desktop` without `--minimized`) are
//!   migrated in place, leaving exactly one entry so a session cannot start
//!   two copies.
//! - Opening the sync folder with a file manager even when it is a FUSE
//!   mount point. `xdg-open` keys off MIME type, and a mount point reports
//!   `inode/mount-point`, which usually has no handler.
//!
//! Browser URLs are deliberately not opened here: NSH's `openUrl` owns that
//! handoff. The Node sidecar remains the engine's child.

use std::{
    env,
    ffi::OsString,
    fs, io,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
};

use nsh_core::prelude::{JsError, JsObject, module};

use crate::atomic::write_atomic;

const DESKTOP_FILE: &str = "proton-drive-sync.desktop";
/// Files written by earlier shells. MyGo used the application name as the
/// desktop-file id, so `mygo.App.SetOpenAtLogin` created this name.
const LEGACY_DESKTOP_FILES: &[&str] = &["Proton-Drive-Sync.desktop"];
const PDS_AUTOSTART_EXE: &str = "PDS_AUTOSTART_EXE";

const FILE_MANAGERS: &[&str] = &["nautilus", "dolphin", "thunar", "nemo", "pcmanfm", "caja"];

/// The XDG autostart state, as a Settings switch and the app have to see it.
#[derive(Debug, Clone, Default, JsObject)]
pub struct AutostartStatus {
    /// An entry is installed and the user has not disabled it
    /// (`Hidden=true` or `X-GNOME-Autostart-enabled=false`).
    pub enabled: bool,
    /// Any managed or legacy entry exists.
    pub present: bool,
    /// The entry exists but is disabled by the user.
    pub disabled: bool,
    /// The canonical XDG path the module manages:
    /// `$XDG_CONFIG_HOME/autostart/proton-drive-sync.desktop`.
    pub path: String,
    /// The `Exec=` value of the active entry, when it has one.
    pub exec: Option<String>,
}

/// Linux desktop helpers: autostart migration and file-manager opening.
#[module]
#[derive(Debug, Default)]
pub struct Linux;

#[module]
impl Linux {
    /// Reads the current autostart state without changing files.
    ///
    /// A canonical entry wins over a legacy one. An entry disabled by the
    /// user is reported as `enabled: false` rather than silently rewritten.
    pub fn autostart_status() -> Result<AutostartStatus, JsError> {
        autostart_status_with(&LinuxEnvironment::from_process()).map_err(to_js_error)
    }

    /// Enables or disables start at login.
    ///
    /// Enabling writes the canonical entry with `--minimized` and removes
    /// every legacy entry, so only one process can be started at login.
    /// Disabling removes both the canonical and legacy entries. Explicitly
    /// enabling overrides a user-disabled entry; merely launching the app
    /// never does.
    pub fn set_autostart(enabled: bool) -> Result<AutostartStatus, JsError> {
        set_autostart_with(&LinuxEnvironment::from_process(), enabled).map_err(to_js_error)
    }

    /// Idempotently upgrades an older login entry in place.
    ///
    /// This is safe to call on every launch. An enabled old entry is rewritten
    /// with the current launcher and `--minimized`; a disabled entry keeps its
    /// disabled state (and therefore still does not launch). Legacy entries
    /// are removed before the canonical entry is written so no session sees
    /// two entries at once.
    pub fn migrate_autostart() -> Result<AutostartStatus, JsError> {
        migrate_autostart_with(&LinuxEnvironment::from_process()).map_err(to_js_error)
    }

    /// Opens the sync folder in the user's file manager.
    ///
    /// FUSE mount points skip `xdg-open`, which cannot handle
    /// `inode/mount-point`, and go straight to known file managers. Ordinary
    /// directories honour the configured `inode/directory` handler only when
    /// it is a real file manager, then fall back to known managers. Every
    /// failure names what was tried. Errors use `ERR_OPEN_FOLDER`.
    pub fn open_sync_folder(path: String) -> Result<(), JsError> {
        open_sync_folder_with(&path)
    }

    /// Whether `path` is on a different device than its parent, which is how
    /// the placeholder-mode FUSE root appears.
    pub fn is_mount_point(path: String) -> bool {
        is_mount_point_path(Path::new(&path))
    }
}

/// The environment and launcher inputs the helpers read. Tests construct this
/// directly so they never touch the developer's real XDG configuration.
#[derive(Debug, Clone, Default)]
struct LinuxEnvironment {
    xdg_config_home: Option<PathBuf>,
    home: Option<PathBuf>,
    autostart_exe: Option<PathBuf>,
    argv0: Option<PathBuf>,
    current_exe: Option<PathBuf>,
}

impl LinuxEnvironment {
    fn from_process() -> Self {
        Self {
            xdg_config_home: non_empty_path(env::var_os("XDG_CONFIG_HOME")),
            home: non_empty_path(env::var_os("HOME")),
            autostart_exe: non_empty_path(env::var_os(PDS_AUTOSTART_EXE)),
            argv0: env::args_os().next().map(PathBuf::from),
            current_exe: env::current_exe().ok(),
        }
    }

    fn config_home(&self) -> Option<PathBuf> {
        self.xdg_config_home
            .clone()
            .filter(|path| !path.as_os_str().is_empty())
            .or_else(|| self.home.clone().map(|home| home.join(".config")))
    }

    fn autostart_dir(&self) -> Option<PathBuf> {
        self.config_home().map(|config| config.join("autostart"))
    }

    /// The executable to put in `Exec=`.
    ///
    /// `PDS_AUTOSTART_EXE` is the packaging override. Otherwise an absolute
    /// `argv[0]` is used, because Nix and other wrappers `exec -a "$0"` the
    /// real binary and the wrapper carries the sidecar/Node environment.
    /// Finally the resolved current executable is used.
    fn launcher(&self) -> Option<PathBuf> {
        if let Some(executable) = &self.autostart_exe
            && !executable.as_os_str().is_empty()
        {
            return Some(executable.clone());
        }
        if let Some(argv0) = &self.argv0
            && argv0.is_absolute()
        {
            return Some(argv0.clone());
        }
        self.current_exe.clone()
    }
}

fn non_empty_path(value: Option<OsString>) -> Option<PathBuf> {
    value.filter(|value| !value.is_empty()).map(PathBuf::from)
}

fn to_js_error(error: LinuxError) -> JsError {
    JsError::Error(error.message).with_code(error.code)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LinuxError {
    code: &'static str,
    message: String,
}

impl LinuxError {
    fn io(message: impl Into<String>) -> Self {
        Self {
            code: "ERR_AUTOSTART_IO",
            message: message.into(),
        }
    }

    fn unavailable(message: impl Into<String>) -> Self {
        Self {
            code: "ERR_AUTOSTART_UNAVAILABLE",
            message: message.into(),
        }
    }

    fn open(message: impl Into<String>) -> Self {
        Self {
            code: "ERR_OPEN_FOLDER",
            message: message.into(),
        }
    }
}

fn autostart_dir(environment: &LinuxEnvironment) -> Result<PathBuf, LinuxError> {
    environment.autostart_dir().ok_or_else(|| {
        LinuxError::io("Could not resolve $XDG_CONFIG_HOME or $HOME for the autostart entry.")
    })
}

#[derive(Debug, Clone, Default)]
struct Entry {
    present: bool,
    disabled: bool,
    exec: Option<String>,
    text: String,
}

fn read_entry(path: &Path) -> Entry {
    let Ok(bytes) = fs::read(path) else {
        return Entry::default();
    };
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let mut entry = Entry {
        present: true,
        text,
        ..Entry::default()
    };
    for line in entry.text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let value = value.trim();
        if key.eq_ignore_ascii_case("Exec") {
            entry.exec = Some(value.to_owned());
        }
        if key.eq_ignore_ascii_case("Hidden") && value.eq_ignore_ascii_case("true") {
            entry.disabled = true;
        }
        if (key.eq_ignore_ascii_case("X-GNOME-Autostart-enabled")
            || key.eq_ignore_ascii_case("X-KDE-autostart-enabled"))
            && matches!(value.to_ascii_lowercase().as_str(), "false" | "0" | "no")
        {
            entry.disabled = true;
        }
    }
    entry
}

fn legacy_paths(dir: &Path) -> Vec<PathBuf> {
    LEGACY_DESKTOP_FILES
        .iter()
        .map(|name| dir.join(name))
        .collect()
}

fn active_entry(dir: &Path) -> Entry {
    let canonical = read_entry(&dir.join(DESKTOP_FILE));
    if canonical.present {
        return canonical;
    }
    legacy_paths(dir)
        .into_iter()
        .filter_map(|path| {
            let entry = read_entry(&path);
            entry.present.then_some(entry)
        })
        .next()
        .unwrap_or_default()
}

fn status_from(dir: &Path, entry: Entry) -> AutostartStatus {
    AutostartStatus {
        enabled: entry.present && !entry.disabled,
        present: entry.present,
        disabled: entry.disabled,
        path: dir.join(DESKTOP_FILE).to_string_lossy().into_owned(),
        exec: entry.exec,
    }
}

fn autostart_status_with(environment: &LinuxEnvironment) -> Result<AutostartStatus, LinuxError> {
    let dir = autostart_dir(environment)?;
    Ok(status_from(&dir, active_entry(&dir)))
}

fn set_autostart_with(
    environment: &LinuxEnvironment,
    enabled: bool,
) -> Result<AutostartStatus, LinuxError> {
    let dir = autostart_dir(environment)?;
    let canonical = dir.join(DESKTOP_FILE);

    if enabled {
        let launcher = environment.launcher().ok_or_else(|| {
            LinuxError::unavailable(
                "Could not determine the application launcher. Set PDS_AUTOSTART_EXE to the \
                 wrapper or executable that should start at login.",
            )
        })?;
        remove_legacy_entries(&dir)?;
        write_entry(&canonical, &desktop_entry(&launcher))?;
    } else {
        remove_entry(&canonical)?;
        remove_legacy_entries(&dir)?;
    }

    Ok(status_from(&dir, active_entry(&dir)))
}

fn migrate_autostart_with(environment: &LinuxEnvironment) -> Result<AutostartStatus, LinuxError> {
    let dir = autostart_dir(environment)?;
    let canonical = dir.join(DESKTOP_FILE);
    let canonical_entry = read_entry(&canonical);
    let legacy: Vec<(PathBuf, Entry)> = legacy_paths(&dir)
        .into_iter()
        .filter_map(|path| {
            let entry = read_entry(&path);
            entry.present.then_some((path, entry))
        })
        .collect();

    if canonical_entry.present {
        // The canonical entry is authoritative. Never rewrite a user-disabled
        // entry: that would silently undo the desktop's switch.
        if !canonical_entry.disabled
            && let Some(launcher) = environment.launcher()
        {
            let body = desktop_entry(&launcher);
            remove_legacy_entries(&dir)?;
            if canonical_entry.text != body {
                write_entry(&canonical, &body)?;
            }
        } else {
            remove_legacy_entries(&dir)?;
        }
    } else if !legacy.is_empty() {
        let enabled = legacy.iter().any(|(_, entry)| !entry.disabled);
        if enabled {
            // Resolve the launcher before removing anything, so a missing
            // executable cannot strand the user without a login entry.
            let launcher = environment.launcher().ok_or_else(|| {
                LinuxError::unavailable(
                    "The existing login entry cannot be migrated because the application \
                     launcher is unknown. Set PDS_AUTOSTART_EXE to the wrapper or executable \
                     that should start at login.",
                )
            })?;
            remove_legacy_entries(&dir)?;
            write_entry(&canonical, &desktop_entry(&launcher))?;
        } else {
            // Keep the user's off switch: move the disabled entry to the
            // canonical name without enabling it.
            let text = legacy[0].1.text.clone();
            remove_legacy_entries(&dir)?;
            write_entry(&canonical, &text)?;
        }
    }

    Ok(status_from(&dir, active_entry(&dir)))
}

fn remove_entry(path: &Path) -> Result<(), LinuxError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(LinuxError::io(format!(
            "Could not remove {}: {error}",
            path.display()
        ))),
    }
}

fn remove_legacy_entries(dir: &Path) -> Result<(), LinuxError> {
    for path in legacy_paths(dir) {
        remove_entry(&path)?;
    }
    Ok(())
}

fn write_entry(path: &Path, body: &str) -> Result<(), LinuxError> {
    write_atomic(path, body.as_bytes()).map_err(|error| {
        LinuxError::io(format!(
            "Could not write the login entry {}: {error}",
            path.display()
        ))
    })
}

/// The `.desktop` entry launched by the session at login. It always starts
/// minimized so a login start never opens a dashboard window.
fn desktop_entry(launcher: &Path) -> String {
    format!(
        "[Desktop Entry]\n\
         Type=Application\n\
         Version=1.0\n\
         Name=Proton Drive Sync\n\
         GenericName=File Synchronizer\n\
         Comment=Background sync with Proton Drive (unofficial)\n\
         Exec={} --minimized\n\
         Icon=proton-drive-sync\n\
         Terminal=false\n\
         NoDisplay=true\n\
         X-GNOME-Autostart-enabled=true\n\
         X-GNOME-Autostart-Delay=3\n\
         X-KDE-autostart-after=panel\n",
        exec_quote(launcher)
    )
}

/// Quotes one `Exec=` argument as the freedesktop specification requires:
/// quote the whole argument, backslash-escape `` " ` $ \ ``, and double a
/// literal `%` so it is not read as a field code.
fn exec_quote(path: &Path) -> String {
    quote_exec_arg(&path.to_string_lossy())
}

fn quote_exec_arg(raw: &str) -> String {
    let mut quoted = String::with_capacity(raw.len() + 2);
    quoted.push('"');
    for character in raw.chars() {
        match character {
            '"' | '`' | '$' | '\\' => {
                quoted.push('\\');
                quoted.push(character);
            }
            '%' => quoted.push_str("%%"),
            _ => quoted.push(character),
        }
    }
    quoted.push('"');
    quoted
}

// --- File-manager opening ---------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
struct OpenCandidate {
    program: &'static str,
    args: Vec<String>,
}

/// The ordered programs to try. This is pure so command selection is tested
/// without launching anything.
fn folder_open_plan(
    path: &Path,
    mount_point: bool,
    default_is_file_manager: bool,
) -> Vec<OpenCandidate> {
    let target = path.to_string_lossy().into_owned();
    if mount_point {
        let mut plan: Vec<_> = FILE_MANAGERS
            .iter()
            .map(|program| OpenCandidate {
                program,
                args: vec![target.clone()],
            })
            .collect();
        plan.push(OpenCandidate {
            program: "kitty",
            args: vec!["+open".to_owned(), target],
        });
        return plan;
    }
    if default_is_file_manager {
        return vec![OpenCandidate {
            program: "xdg-open",
            args: vec![target],
        }];
    }
    let mut plan: Vec<_> = FILE_MANAGERS
        .iter()
        .map(|program| OpenCandidate {
            program,
            args: vec![target.clone()],
        })
        .collect();
    plan.push(OpenCandidate {
        program: "xdg-open",
        args: vec![target],
    });
    plan
}

fn is_known_file_manager_desktop(id: &str) -> bool {
    matches!(
        id.trim(),
        "nautilus.desktop"
            | "org.gnome.Nautilus.desktop"
            | "dolphin.desktop"
            | "org.kde.dolphin.desktop"
            | "thunar.desktop"
            | "Thunar.desktop"
            | "thunar-org.desktop"
            | "nemo.desktop"
            | "pcmanfm.desktop"
            | "caja.desktop"
    )
}

fn file_manager_default() -> bool {
    let Ok(output) = Command::new("xdg-mime")
        .arg("query")
        .arg("default")
        .arg("inode/directory")
        .output()
    else {
        return false;
    };
    output.status.success()
        && is_known_file_manager_desktop(&String::from_utf8_lossy(&output.stdout))
}

fn open_sync_folder_with(input: &str) -> Result<(), JsError> {
    let path = validate_folder_for_open(input).map_err(to_js_error)?;
    let mount_point = is_mount_point_path(&path);
    let default_is_file_manager = !mount_point && file_manager_default();
    let plan = folder_open_plan(&path, mount_point, default_is_file_manager);
    launch_plan(&plan).map_err(to_js_error)
}

fn validate_folder_for_open(input: &str) -> Result<PathBuf, LinuxError> {
    if input.trim().is_empty() {
        return Err(LinuxError::open("Enter a folder path to open."));
    }
    let path = PathBuf::from(input);
    match fs::metadata(&path) {
        Ok(metadata) if metadata.is_dir() => Ok(path),
        Ok(_) => Err(LinuxError::open(format!(
            "That path is a file, not a folder: {}",
            path.display()
        ))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Err(LinuxError::open(format!(
            "The sync folder does not exist: {}",
            path.display()
        ))),
        Err(error) => Err(LinuxError::open(format!(
            "Could not inspect the sync folder {}: {error}",
            path.display()
        ))),
    }
}

fn launch_plan(plan: &[OpenCandidate]) -> Result<(), LinuxError> {
    let mut failures = Vec::new();
    for candidate in plan {
        match spawn_detached(candidate.program, &candidate.args) {
            Ok(()) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => failures.push(format!("{}: {error}", candidate.program)),
        }
    }

    let programs = plan
        .iter()
        .map(|candidate| candidate.program)
        .collect::<Vec<_>>()
        .join(", ");
    if failures.is_empty() {
        Err(LinuxError::open(format!(
            "Could not open the sync folder: no file manager was found. \
             Install one of {programs}, or configure the desktop's inode/directory handler."
        )))
    } else {
        Err(LinuxError::open(format!(
            "Could not open the sync folder: {}. Tried {programs}.",
            failures.join("; ")
        )))
    }
}

fn spawn_detached(program: &str, args: &[String]) -> io::Result<()> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    thread::spawn(move || {
        let _ = child.wait();
    });
    Ok(())
}

fn is_mount_point_path(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let Ok(metadata) = fs::metadata(path) else {
            return false;
        };
        let parent = match path.parent() {
            Some(parent) if parent == path => return false,
            // The legacy shell's filepath.Dir("folder") is ".", whereas
            // Path::parent is the empty path. Relative sync roots must inspect
            // the cwd too.
            Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
            Some(parent) => parent,
            None => return false,
        };
        let Ok(parent_metadata) = fs::metadata(parent) else {
            return false;
        };
        metadata.dev() != parent_metadata.dev()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn environment(root: &Path) -> LinuxEnvironment {
        LinuxEnvironment {
            xdg_config_home: Some(root.join("xdg")),
            home: Some(root.join("home")),
            autostart_exe: None,
            argv0: Some(PathBuf::from("/opt/pds/proton-drive-sync")),
            current_exe: Some(PathBuf::from("/usr/bin/proton-drive-sync")),
        }
    }

    fn entry_path(environment: &LinuxEnvironment) -> PathBuf {
        environment
            .autostart_dir()
            .expect("autostart directory")
            .join(DESKTOP_FILE)
    }

    fn read(path: &Path) -> String {
        fs::read_to_string(path).unwrap()
    }

    #[test]
    fn desktop_entry_launches_minimized_with_a_quoted_launcher() {
        let entry = desktop_entry(Path::new("/home/me/My Apps/proton-drive-sync"));
        assert!(entry.contains("Exec=\"/home/me/My Apps/proton-drive-sync\" --minimized"));
        assert!(entry.contains("Type=Application"));
        assert!(entry.contains("NoDisplay=true"));
        assert!(!entry.contains("--mygo-opened-at-login"));
        assert!(entry.ends_with('\n'));
    }

    #[test]
    fn exec_quoting_escapes_reserved_characters_and_percent_codes() {
        assert_eq!(quote_exec_arg("/a b/c"), "\"/a b/c\"");
        assert_eq!(quote_exec_arg("/a\"b$c"), "\"/a\\\"b\\$c\"");
        assert_eq!(quote_exec_arg("/a`b\\c"), "\"/a\\`b\\\\c\"");
        assert_eq!(quote_exec_arg("/a%b"), "\"/a%%b\"");
    }

    #[test]
    fn enabled_and_disabled_entries_are_read() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("autostart");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(DESKTOP_FILE);

        fs::write(
            &path,
            "[Desktop Entry]\nExec=\"/bin/pds\" --minimized\nX-GNOME-Autostart-enabled=true\n",
        )
        .unwrap();
        let entry = read_entry(&path);
        assert!(entry.present);
        assert!(!entry.disabled);
        assert_eq!(entry.exec.as_deref(), Some("\"/bin/pds\" --minimized"));

        fs::write(
            &path,
            "[Desktop Entry]\nHidden=true\nX-GNOME-Autostart-enabled=true\n",
        )
        .unwrap();
        assert!(read_entry(&path).disabled);

        fs::write(&path, "[Desktop Entry]\nX-GNOME-Autostart-enabled=false\n").unwrap();
        assert!(read_entry(&path).disabled);

        fs::write(&path, "[Desktop Entry]\nHidden=false\n").unwrap();
        assert!(!read_entry(&path).disabled);
    }

    #[test]
    fn enabling_and_disabling_are_idempotent() {
        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path());
        let path = entry_path(&environment);

        let status = set_autostart_with(&environment, true).unwrap();
        assert!(status.enabled);
        assert!(status.present);
        assert!(!status.disabled);
        assert_eq!(
            status.exec.as_deref(),
            Some("\"/opt/pds/proton-drive-sync\" --minimized")
        );
        assert!(read(&path).contains("--minimized"));

        let again = set_autostart_with(&environment, true).unwrap();
        assert!(again.enabled);
        assert_eq!(
            read(&path),
            desktop_entry(Path::new("/opt/pds/proton-drive-sync"))
        );

        let legacy = environment
            .autostart_dir()
            .unwrap()
            .join("Proton-Drive-Sync.desktop");
        fs::write(
            &legacy,
            "[Desktop Entry]\nExec=\"/opt/pds/old\" --mygo-opened-at-login\n",
        )
        .unwrap();
        let disabled = set_autostart_with(&environment, false).unwrap();
        assert!(!legacy.exists());
        assert!(!disabled.enabled);
        assert!(!disabled.present);
        assert!(!path.exists());
        let disabled_again = set_autostart_with(&environment, false).unwrap();
        assert!(!disabled_again.present);
    }

    #[test]
    fn autostart_override_wins_over_argv_and_current_exe() {
        let root = tempfile::tempdir().unwrap();
        let mut environment = environment(root.path());
        environment.autostart_exe = Some(PathBuf::from("/opt/My App/launcher"));

        set_autostart_with(&environment, true).unwrap();
        let text = read(&entry_path(&environment));
        assert!(text.contains("Exec=\"/opt/My App/launcher\" --minimized"));
    }

    #[test]
    fn missing_launcher_fails_with_an_actionable_error() {
        let root = tempfile::tempdir().unwrap();
        let mut environment = environment(root.path());
        environment.argv0 = Some(PathBuf::from("proton-drive-sync"));
        environment.current_exe = None;

        let error = set_autostart_with(&environment, true).unwrap_err();
        assert_eq!(error.code, "ERR_AUTOSTART_UNAVAILABLE");
        assert!(error.message.contains("PDS_AUTOSTART_EXE"));
        assert!(!entry_path(&environment).exists());
    }

    #[test]
    fn legacy_mygo_entry_migrates_to_one_minimized_entry() {
        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path());
        let dir = environment.autostart_dir().unwrap();
        fs::create_dir_all(&dir).unwrap();
        let legacy = dir.join("Proton-Drive-Sync.desktop");
        fs::write(
            &legacy,
            "[Desktop Entry]\nType=Application\nName=Proton Drive Sync\n\
             Exec=\"/nix/store/x/bin/.proton-drive-sync-wrapped\" --mygo-opened-at-login\n\
             Terminal=false\nX-GNOME-Autostart-enabled=true\n",
        )
        .unwrap();

        let status = migrate_autostart_with(&environment).unwrap();
        assert!(status.enabled);
        assert!(!legacy.exists());
        let canonical = entry_path(&environment);
        assert!(canonical.exists());
        let text = read(&canonical);
        assert!(text.contains("--minimized"));
        assert!(!text.contains("--mygo-opened-at-login"));

        let entries: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![OsString::from(DESKTOP_FILE)]);

        // Idempotent: a second pass leaves the same single file.
        let before = read(&canonical);
        let again = migrate_autostart_with(&environment).unwrap();
        assert!(again.enabled);
        assert_eq!(read(&canonical), before);
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    }

    #[test]
    fn older_enabled_entry_is_upgraded_in_place() {
        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path());
        let canonical = entry_path(&environment);
        fs::create_dir_all(canonical.parent().unwrap()).unwrap();
        fs::write(
            &canonical,
            "[Desktop Entry]\nType=Application\nExec=\"/opt/pds/old\"\n\
             X-GNOME-Autostart-enabled=true\n",
        )
        .unwrap();

        let status = migrate_autostart_with(&environment).unwrap();
        assert!(status.enabled);
        let text = read(&canonical);
        assert!(text.contains("--minimized"));
        assert!(text.contains("/opt/pds/proton-drive-sync"));
    }

    #[test]
    fn canonical_entry_wins_and_legacy_is_removed() {
        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path());
        let dir = environment.autostart_dir().unwrap();
        fs::create_dir_all(&dir).unwrap();
        let canonical = dir.join(DESKTOP_FILE);
        let legacy = dir.join("Proton-Drive-Sync.desktop");
        fs::write(
            &canonical,
            "[Desktop Entry]\nExec=\"/opt/pds/current\" --minimized\n\
             X-GNOME-Autostart-enabled=true\n",
        )
        .unwrap();
        fs::write(
            &legacy,
            "[Desktop Entry]\nExec=\"/opt/pds/old\" --mygo-opened-at-login\n",
        )
        .unwrap();

        let status = migrate_autostart_with(&environment).unwrap();
        assert!(status.enabled);
        assert!(!legacy.exists());
        assert!(read(&canonical).contains("--minimized"));
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    }

    #[test]
    fn user_disabled_canonical_entry_is_never_reenabled_by_migration() {
        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path());
        let dir = environment.autostart_dir().unwrap();
        fs::create_dir_all(&dir).unwrap();
        let canonical = dir.join(DESKTOP_FILE);
        let legacy = dir.join("Proton-Drive-Sync.desktop");
        fs::write(
            &canonical,
            "[Desktop Entry]\nExec=\"/opt/pds/current\" --minimized\nHidden=true\n",
        )
        .unwrap();
        fs::write(
            &legacy,
            "[Desktop Entry]\nExec=\"/opt/pds/old\" --mygo-opened-at-login\n",
        )
        .unwrap();

        let status = migrate_autostart_with(&environment).unwrap();
        assert!(!status.enabled);
        assert!(status.disabled);
        assert!(!legacy.exists());
        assert!(read(&canonical).contains("Hidden=true"));

        // An explicit user action still enables it.
        let enabled = set_autostart_with(&environment, true).unwrap();
        assert!(enabled.enabled);
        assert!(!read(&canonical).contains("Hidden=true"));
    }

    #[test]
    fn disabled_legacy_entry_migrates_without_enabling() {
        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path());
        let dir = environment.autostart_dir().unwrap();
        fs::create_dir_all(&dir).unwrap();
        let legacy = dir.join("Proton-Drive-Sync.desktop");
        fs::write(
            &legacy,
            "[Desktop Entry]\nExec=\"/opt/pds/old\" --mygo-opened-at-login\nHidden=true\n",
        )
        .unwrap();

        let status = migrate_autostart_with(&environment).unwrap();
        assert!(!status.enabled);
        assert!(status.disabled);
        assert!(!legacy.exists());
        let canonical = entry_path(&environment);
        assert!(canonical.exists());
        assert!(read(&canonical).contains("Hidden=true"));

        let again = migrate_autostart_with(&environment).unwrap();
        assert!(!again.enabled);
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    }

    #[test]
    fn missing_config_directory_is_an_actionable_error() {
        let environment = LinuxEnvironment::default();
        let error = autostart_status_with(&environment).unwrap_err();
        assert_eq!(error.code, "ERR_AUTOSTART_IO");
        assert!(error.message.contains("XDG_CONFIG_HOME"));
    }

    #[test]
    fn mount_points_skip_xdg_open() {
        let path = Path::new("/home/me/My Drive");
        let plan = folder_open_plan(path, true, false);
        assert_eq!(plan.first().unwrap().program, "nautilus");
        assert_eq!(
            plan.last().unwrap(),
            &OpenCandidate {
                program: "kitty",
                args: vec!["+open".to_owned(), "/home/me/My Drive".to_owned()],
            }
        );
        assert!(!plan.iter().any(|candidate| candidate.program == "xdg-open"));
    }

    #[test]
    fn ordinary_directory_honors_a_known_default_handler() {
        let plan = folder_open_plan(Path::new("/tmp/root"), false, true);
        assert_eq!(
            plan,
            vec![OpenCandidate {
                program: "xdg-open",
                args: vec!["/tmp/root".to_owned()],
            }]
        );
    }

    #[test]
    fn ordinary_directory_falls_back_to_managers_then_xdg_open() {
        let plan = folder_open_plan(Path::new("/tmp/root"), false, false);
        assert_eq!(plan.first().unwrap().program, "nautilus");
        assert_eq!(plan.last().unwrap().program, "xdg-open");
    }

    #[test]
    fn known_file_manager_ids_match_mygo_and_rust_defaults() {
        for id in [
            "nautilus.desktop",
            "org.gnome.Nautilus.desktop",
            "dolphin.desktop",
            "org.kde.dolphin.desktop",
            "thunar.desktop",
            "Thunar.desktop",
            "thunar-org.desktop",
            "nemo.desktop",
            "pcmanfm.desktop",
            "caja.desktop",
        ] {
            assert!(is_known_file_manager_desktop(id), "{id} should match");
        }
        assert!(!is_known_file_manager_desktop("kitty-open.desktop"));
        assert!(!is_known_file_manager_desktop("code.desktop"));
    }

    #[test]
    fn folder_open_validates_the_path_before_spawning() {
        let root = tempfile::tempdir().unwrap();
        let empty = validate_folder_for_open("  ").unwrap_err();
        assert_eq!(empty.code, "ERR_OPEN_FOLDER");
        assert_eq!(empty.message, "Enter a folder path to open.");

        let file = root.path().join("file");
        fs::write(&file, b"x").unwrap();
        let file_error = validate_folder_for_open(file.to_str().unwrap()).unwrap_err();
        assert!(file_error.message.contains("file, not a folder"));

        let missing = root.path().join("missing");
        let missing_error = validate_folder_for_open(missing.to_str().unwrap()).unwrap_err();
        assert!(missing_error.message.contains("does not exist"));

        let directory = root.path().join("folder");
        fs::create_dir(&directory).unwrap();
        assert_eq!(
            validate_folder_for_open(directory.to_str().unwrap()).unwrap(),
            directory
        );
    }

    #[test]
    fn an_ordinary_temporary_directory_is_not_a_mount_point() {
        let root = tempfile::tempdir().unwrap();
        assert!(!is_mount_point_path(root.path()));
    }
}
