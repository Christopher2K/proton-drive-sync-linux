//! First-launch flags and the existing XDG settings file.
//!
//! The NSH shell needs two native answers before it opens a window: whether
//! this process was started minimized (the login entry), and which sync
//! folder an upgraded installation is already using. Both live in the shell
//! platform layer, not in the sync engine:
//!
//! - `--minimized` is the current XDG autostart argument.
//! - `--mygo-opened-at-login` is the argument written by the MyGo shell's
//!   login item (`App.SetOpenAtLogin`). It must keep a login start hidden
//!   while old entries are migrated.
//! - `$XDG_CONFIG_HOME/proton-drive-sync/settings.json` is the file the MyGo
//!   shell reads and writes. Its shape is `{"sync_folder": "…"}`; unknown
//!   keys are preserved when the NSH shell saves a new folder.
//! - `$PDS_SYNC_ROOT` wins over the persisted folder, exactly as it did in
//!   the legacy MyGo shell.
//!
//! The persistent folder is validated the same way as the MyGo change-folder
//! dialog: clean the path, reject a file at the path, create a missing folder,
//! and refuse to change it while `PDS_SYNC_ROOT` fixes the root.

use std::{
    env,
    ffi::{OsStr, OsString},
    fs,
    path::{Component, Path, PathBuf},
};

use nsh_core::prelude::{JsError, JsObject, PropEnum, module};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::atomic::write_atomic;

const APP_DIR: &str = "proton-drive-sync";
const SETTINGS_FILE: &str = "settings.json";
const MINIMIZED_FLAG: &str = "--minimized";
const MYGO_LOGIN_FLAG: &str = "--mygo-opened-at-login";
const DEFAULT_ROOT: &str = "ProtonDrive";

/// Where the effective sync root came from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PropEnum)]
pub enum SyncRootSource {
    /// `~/ProtonDrive`, because there is no environment override or saved
    /// folder.
    #[default]
    #[prop(rename = "default")]
    Default,
    /// `$PDS_SYNC_ROOT`.
    #[prop(rename = "env")]
    Env,
    /// The saved `sync_folder` in `settings.json`.
    #[prop(rename = "settings")]
    Settings,
}

/// The startup state the shell reads once, before creating its window.
#[derive(Debug, Clone, Default, JsObject)]
pub struct StartupState {
    /// A login start: either `--minimized` or the legacy MyGo flag was
    /// present. The window must stay hidden.
    pub minimized: bool,
    /// This process was started by a login entry. Same value as
    /// [`StartupState::minimized`], named for the shell's `--minimized`
    /// decision.
    pub opened_at_login: bool,
    /// The sync folder to start the engine on, after `PDS_SYNC_ROOT`
    /// precedence.
    pub sync_root: String,
    /// Why [`StartupState::sync_root`] has that value.
    pub sync_root_source: SyncRootSource,
    /// `$XDG_CONFIG_HOME/proton-drive-sync/settings.json`, when a config
    /// directory can be resolved.
    pub settings_path: Option<String>,
    /// The persisted `sync_folder`, before `PDS_SYNC_ROOT` precedence.
    pub settings_sync_folder: Option<String>,
}

/// The persisted settings file, as the shell sees it.
#[derive(Debug, Clone, Default, JsObject)]
pub struct StartupSettings {
    /// Resolved settings path, or `null` when no config directory exists.
    pub path: Option<String>,
    /// Persisted sync folder, or `null` when unset/unreadable.
    pub sync_folder: Option<String>,
}

/// The result of validating or saving a sync folder.
#[derive(Debug, Clone, Default, JsObject)]
pub struct SyncFolderValidation {
    /// Cleaned absolute or relative folder path.
    pub path: String,
    /// Whether the folder already existed before this call.
    pub existed: bool,
    /// Whether `$PDS_SYNC_ROOT` currently fixes the folder. A caller may show
    /// this before calling [`Startup::save_sync_folder`], which rejects the
    /// save with `ERR_SYNC_FOLDER_ENV_LOCKED`.
    pub env_locked: bool,
}

/// First-launch arguments and the existing XDG settings file.
#[module]
#[derive(Debug, Default)]
pub struct Startup;

#[module]
impl Startup {
    /// Reads the process arguments and settings without changing anything.
    ///
    /// Call this before opening the main window: `minimized` must be honoured
    /// on the first frame so an autostart launch never flashes a dashboard.
    pub fn state() -> StartupState {
        let environment = StartupEnvironment::from_process();
        state_with(&environment)
    }

    /// Whether this process is a login start (`--minimized` or the legacy
    /// `--mygo-opened-at-login`).
    pub fn start_minimized() -> bool {
        parse_flags(&env::args_os().collect::<Vec<_>>()).minimized
    }

    /// The sync folder to use, with `PDS_SYNC_ROOT` precedence over
    /// `settings.json` and `~/ProtonDrive`.
    pub fn sync_root() -> String {
        effective_sync_root(&StartupEnvironment::from_process()).0
    }

    /// Reads the persisted settings file without changing it.
    pub fn settings() -> StartupSettings {
        settings_with(&StartupEnvironment::from_process())
    }

    /// The application version from this crate's Cargo metadata.
    pub fn version() -> String {
        env!("CARGO_PKG_VERSION").to_owned()
    }

    /// Validates a folder without creating it or writing settings.
    ///
    /// Fails with `ERR_SYNC_FOLDER_INVALID` for an empty path or a file at
    /// the path, and `ERR_SYNC_FOLDER_IO` when the path cannot be inspected.
    pub fn validate_sync_folder(path: String) -> Result<SyncFolderValidation, JsError> {
        validate_sync_folder_with(&StartupEnvironment::from_process(), &path).map_err(to_js_error)
    }

    /// Validates, creates when missing, and atomically saves a sync folder.
    ///
    /// `PDS_SYNC_ROOT` blocks the change with
    /// `ERR_SYNC_FOLDER_ENV_LOCKED`. Existing unknown keys in
    /// `settings.json` are preserved. Failures saving settings use
    /// `ERR_SETTINGS_IO`; folder creation uses `ERR_SYNC_FOLDER_IO`. The
    /// returned value describes the folder before creation.
    pub fn save_sync_folder(path: String) -> Result<SyncFolderValidation, JsError> {
        save_sync_folder_with(&StartupEnvironment::from_process(), &path).map_err(to_js_error)
    }
}

/// The environment the startup helpers read. Tests construct this directly so
/// they never touch the developer's XDG configuration.
#[derive(Debug, Clone, Default)]
struct StartupEnvironment {
    xdg_config_home: Option<PathBuf>,
    home: Option<PathBuf>,
    sync_root: Option<OsString>,
    args: Vec<OsString>,
}

impl StartupEnvironment {
    fn from_process() -> Self {
        Self {
            xdg_config_home: env::var_os("XDG_CONFIG_HOME")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from),
            home: env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from),
            sync_root: env::var_os("PDS_SYNC_ROOT").filter(|value| !value.is_empty()),
            args: env::args_os().collect(),
        }
    }

    fn config_dir(&self) -> Option<PathBuf> {
        let base = self
            .xdg_config_home
            .clone()
            .filter(|path| !path.as_os_str().is_empty())
            .or_else(|| self.home.clone().map(|home| home.join(".config")))?;
        Some(base.join(APP_DIR))
    }

    fn settings_path(&self) -> Option<PathBuf> {
        self.config_dir()
            .map(|directory| directory.join(SETTINGS_FILE))
    }

    fn default_root(&self) -> PathBuf {
        self.home
            .clone()
            .unwrap_or_else(|| PathBuf::from("/tmp"))
            .join(DEFAULT_ROOT)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct StartupFlags {
    minimized: bool,
    opened_at_login: bool,
}

fn parse_flags(args: &[OsString]) -> StartupFlags {
    let mut flags = StartupFlags::default();
    for argument in args.iter().skip(1) {
        if argument == OsStr::new(MINIMIZED_FLAG) || argument == OsStr::new(MYGO_LOGIN_FLAG) {
            flags.minimized = true;
            flags.opened_at_login = true;
        }
    }
    flags
}

fn state_with(environment: &StartupEnvironment) -> StartupState {
    let flags = parse_flags(&environment.args);
    let settings = settings_with(environment);
    let (sync_root, sync_root_source) = effective_sync_root(environment);
    StartupState {
        minimized: flags.minimized,
        opened_at_login: flags.opened_at_login,
        sync_root,
        sync_root_source,
        settings_path: settings.path,
        settings_sync_folder: settings.sync_folder,
    }
}

fn effective_sync_root(environment: &StartupEnvironment) -> (String, SyncRootSource) {
    if let Some(root) = &environment.sync_root
        && !root.is_empty()
    {
        return (root.to_string_lossy().into_owned(), SyncRootSource::Env);
    }
    if let Some(path) = environment.settings_path()
        && let Some(folder) = read_settings(&path)
            .sync_folder
            .filter(|folder| !folder.is_empty())
    {
        return (folder, SyncRootSource::Settings);
    }
    (
        environment.default_root().to_string_lossy().into_owned(),
        SyncRootSource::Default,
    )
}

fn settings_with(environment: &StartupEnvironment) -> StartupSettings {
    let path = environment.settings_path();
    let sync_folder = path
        .as_ref()
        .and_then(|path| read_settings(path).sync_folder)
        .filter(|folder| !folder.is_empty());
    StartupSettings {
        path: path.map(|path| path.to_string_lossy().into_owned()),
        sync_folder,
    }
}

/// The settings file shape used by the legacy MyGo shell. Unknown keys are
/// kept so writing the sync folder from NSH does not discard other settings a
/// later build may add.
#[derive(Debug, Default, Serialize, Deserialize)]
struct SettingsDocument {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sync_folder: Option<String>,
    #[serde(flatten)]
    extra: serde_json::Map<String, Value>,
}

fn read_settings(path: &Path) -> SettingsDocument {
    let Ok(bytes) = fs::read(path) else {
        return SettingsDocument::default();
    };
    serde_json::from_slice(&bytes).unwrap_or_default()
}

fn save_settings(path: &Path, settings: &SettingsDocument) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec_pretty(settings).map_err(std::io::Error::other)?;
    bytes.push(b'\n');
    write_atomic(path, &bytes)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FolderError {
    code: &'static str,
    message: String,
}

impl FolderError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "ERR_SYNC_FOLDER_INVALID",
            message: message.into(),
        }
    }

    fn io(message: impl Into<String>) -> Self {
        Self {
            code: "ERR_SYNC_FOLDER_IO",
            message: message.into(),
        }
    }

    fn settings(message: impl Into<String>) -> Self {
        Self {
            code: "ERR_SETTINGS_IO",
            message: message.into(),
        }
    }

    fn env_locked() -> Self {
        Self {
            code: "ERR_SYNC_FOLDER_ENV_LOCKED",
            message: "The sync folder is fixed by PDS_SYNC_ROOT in this environment.".to_owned(),
        }
    }
}

fn to_js_error(error: FolderError) -> JsError {
    JsError::Error(error.message).with_code(error.code)
}

fn validate_sync_folder_with(
    environment: &StartupEnvironment,
    input: &str,
) -> Result<SyncFolderValidation, FolderError> {
    let path = clean_sync_folder(input)?;
    let existed = match fs::metadata(&path) {
        Ok(metadata) if metadata.is_dir() => true,
        Ok(_) => {
            return Err(FolderError::invalid("That path is a file, not a folder."));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            return Err(FolderError::io(format!(
                "Could not inspect that folder: {error}"
            )));
        }
    };
    Ok(SyncFolderValidation {
        path: path.to_string_lossy().into_owned(),
        existed,
        env_locked: environment
            .sync_root
            .as_ref()
            .is_some_and(|root| !root.is_empty()),
    })
}

fn save_sync_folder_with(
    environment: &StartupEnvironment,
    input: &str,
) -> Result<SyncFolderValidation, FolderError> {
    let validation = validate_sync_folder_with(environment, input)?;
    if validation.env_locked {
        return Err(FolderError::env_locked());
    }

    let path = PathBuf::from(&validation.path);
    if !validation.existed {
        fs::create_dir_all(&path)
            .map_err(|error| FolderError::io(format!("Could not create that folder: {error}")))?;
    }

    let settings_path = environment
        .settings_path()
        .ok_or_else(|| FolderError::settings("no config directory"))?;
    let mut settings = read_settings(&settings_path);
    settings.sync_folder = Some(validation.path.clone());
    save_settings(&settings_path, &settings)
        .map_err(|error| FolderError::settings(format!("Could not save settings: {error}")))?;
    Ok(validation)
}

fn clean_sync_folder(input: &str) -> Result<PathBuf, FolderError> {
    if input.trim().is_empty() {
        return Err(FolderError::invalid("Enter a valid folder path."));
    }
    if input.contains('\0') {
        return Err(FolderError::invalid("Enter a valid folder path."));
    }
    let cleaned = clean_path(input);
    if cleaned.as_os_str().is_empty() {
        return Err(FolderError::invalid("Enter a valid folder path."));
    }
    Ok(cleaned)
}

/// A lexical path cleaner matching the legacy shell's `filepath.Clean`
/// behavior: remove `.` and duplicate separators, collapse `a/..`, and keep
/// leading `..` for relative paths. No filesystem access and no symlink
/// resolution.
fn clean_path(input: &str) -> PathBuf {
    let mut absolute = false;
    let mut segments: Vec<OsString> = Vec::new();
    let mut leading_parents = 0usize;

    for component in Path::new(input).components() {
        match component {
            Component::RootDir => {
                absolute = true;
                segments.clear();
                leading_parents = 0;
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if segments.pop().is_none() && !absolute {
                    leading_parents += 1;
                }
            }
            Component::Normal(name) => segments.push(name.to_os_string()),
            Component::Prefix(_) => segments.push(component.as_os_str().to_os_string()),
        }
    }

    let mut cleaned = PathBuf::new();
    if absolute {
        cleaned.push(Path::new("/"));
    }
    for _ in 0..leading_parents {
        cleaned.push("..");
    }
    for segment in segments {
        cleaned.push(segment);
    }
    if cleaned.as_os_str().is_empty() {
        cleaned.push(".");
    }
    cleaned
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn args(values: &[&str]) -> Vec<OsString> {
        std::iter::once("proton-drive-sync")
            .chain(values.iter().copied())
            .map(OsString::from)
            .collect()
    }

    fn environment(root: &Path, values: &[&str]) -> StartupEnvironment {
        StartupEnvironment {
            xdg_config_home: Some(root.join("xdg")),
            home: Some(root.join("home")),
            sync_root: None,
            args: args(values),
        }
    }

    fn settings_path(environment: &StartupEnvironment) -> PathBuf {
        environment.settings_path().expect("settings path")
    }

    #[test]
    fn version_comes_from_cargo_metadata() {
        assert_eq!(Startup::version(), env!("CARGO_PKG_VERSION"));
    }

    #[test]
    fn flags_accept_the_current_and_legacy_login_arguments() {
        assert_eq!(
            parse_flags(&args(&["--minimized"])),
            StartupFlags {
                minimized: true,
                opened_at_login: true,
            }
        );
        assert_eq!(
            parse_flags(&args(&["--mygo-opened-at-login"])),
            StartupFlags {
                minimized: true,
                opened_at_login: true,
            }
        );
        assert_eq!(parse_flags(&args(&["--other"])), StartupFlags::default());
        assert_eq!(parse_flags(&args(&[])), StartupFlags::default());
    }

    #[test]
    fn state_composes_flags_and_the_effective_root() {
        let root = tempfile::tempdir().unwrap();
        let mut environment = environment(root.path(), &["--mygo-opened-at-login"]);
        let path = settings_path(&environment);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, br#"{"sync_folder":"/saved/root"}"#).unwrap();

        let state = state_with(&environment);
        assert!(state.minimized);
        assert!(state.opened_at_login);
        assert_eq!(state.sync_root, "/saved/root");
        assert_eq!(state.sync_root_source, SyncRootSource::Settings);
        assert_eq!(
            state.settings_path.as_deref(),
            Some(path.to_string_lossy().as_ref())
        );
        assert_eq!(state.settings_sync_folder.as_deref(), Some("/saved/root"));

        environment.sync_root = Some(OsString::from("/env/root"));
        let state = state_with(&environment);
        assert_eq!(state.sync_root, "/env/root");
        assert_eq!(state.sync_root_source, SyncRootSource::Env);
    }

    #[test]
    fn settings_path_honors_xdg_then_home() {
        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path(), &[]);
        assert_eq!(
            settings_path(&environment),
            root.path()
                .join("xdg")
                .join("proton-drive-sync")
                .join("settings.json")
        );

        let home_only = StartupEnvironment {
            xdg_config_home: Some(PathBuf::new()),
            home: Some(root.path().join("home")),
            sync_root: None,
            args: args(&[]),
        };
        assert_eq!(
            settings_path(&home_only),
            root.path()
                .join("home")
                .join(".config")
                .join("proton-drive-sync")
                .join("settings.json")
        );
    }

    #[test]
    fn sync_root_precedence_is_env_settings_default() {
        let root = tempfile::tempdir().unwrap();
        let mut environment = environment(root.path(), &[]);
        let path = settings_path(&environment);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, br#"{"sync_folder":"/saved/root"}"#).unwrap();

        assert_eq!(
            effective_sync_root(&environment),
            ("/saved/root".to_owned(), SyncRootSource::Settings)
        );

        environment.sync_root = Some(OsString::from("/env/root"));
        assert_eq!(
            effective_sync_root(&environment),
            ("/env/root".to_owned(), SyncRootSource::Env)
        );

        environment.sync_root = Some(OsString::new());
        assert_eq!(
            effective_sync_root(&environment),
            ("/saved/root".to_owned(), SyncRootSource::Settings)
        );

        fs::write(&path, br#"{"sync_folder":""}"#).unwrap();
        assert_eq!(
            effective_sync_root(&environment),
            (
                root.path()
                    .join("home")
                    .join("ProtonDrive")
                    .to_string_lossy()
                    .into_owned(),
                SyncRootSource::Default
            )
        );
    }

    #[test]
    fn missing_home_falls_back_to_tmp() {
        let environment = StartupEnvironment {
            xdg_config_home: None,
            home: None,
            sync_root: None,
            args: args(&[]),
        };
        assert_eq!(
            effective_sync_root(&environment),
            ("/tmp/ProtonDrive".to_owned(), SyncRootSource::Default)
        );
        assert_eq!(environment.settings_path(), None);
    }

    #[test]
    fn settings_read_tolerates_invalid_json_and_empty_folders() {
        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path(), &[]);
        let path = settings_path(&environment);
        fs::create_dir_all(path.parent().unwrap()).unwrap();

        fs::write(&path, b"{not json").unwrap();
        assert_eq!(settings_with(&environment).sync_folder, None);

        fs::write(&path, br#"{"sync_folder":"  "}"#).unwrap();
        assert_eq!(
            settings_with(&environment).sync_folder.as_deref(),
            Some("  ")
        );
        fs::write(&path, br#"{"sync_folder":null}"#).unwrap();
        assert_eq!(settings_with(&environment).sync_folder, None);
    }

    #[test]
    fn saving_creates_the_folder_and_preserves_unknown_settings() {
        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path(), &[]);
        let path = settings_path(&environment);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, br#"{"sync_folder":"/old","theme":"dark","count":3}"#).unwrap();

        let target = root.path().join("sync-folder");
        let saved = save_sync_folder_with(&environment, target.to_str().unwrap()).unwrap();
        assert_eq!(saved.path, target.to_string_lossy());
        assert!(!saved.existed);
        assert!(target.is_dir());

        let document: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(document["sync_folder"], target.to_string_lossy().as_ref());
        assert_eq!(document["theme"], "dark");
        assert_eq!(document["count"], 3);

        let entries: Vec<_> = fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![OsString::from("settings.json")]);
    }

    #[test]
    fn validation_rejects_empty_paths_and_files() {
        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path(), &[]);

        let empty = validate_sync_folder_with(&environment, "   ").unwrap_err();
        assert_eq!(empty.code, "ERR_SYNC_FOLDER_INVALID");
        assert_eq!(empty.message, "Enter a valid folder path.");

        let file = root.path().join("file");
        fs::write(&file, b"x").unwrap();
        let error = validate_sync_folder_with(&environment, file.to_str().unwrap()).unwrap_err();
        assert_eq!(error.code, "ERR_SYNC_FOLDER_INVALID");
        assert_eq!(error.message, "That path is a file, not a folder.");

        let missing = root.path().join("not-created");
        let validation =
            validate_sync_folder_with(&environment, missing.to_str().unwrap()).unwrap();
        assert!(!validation.existed);
        assert!(!missing.exists(), "validation must not create directories");
    }

    #[test]
    fn paths_are_cleaned_like_filepath_clean() {
        assert_eq!(clean_path("a//b/./c"), PathBuf::from("a/b/c"));
        assert_eq!(clean_path("a/../b"), PathBuf::from("b"));
        assert_eq!(clean_path("a/../../b"), PathBuf::from("../b"));
        assert_eq!(clean_path("/a/../.."), PathBuf::from("/"));
        assert_eq!(clean_path(""), PathBuf::from("."));

        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path(), &[]);
        let validation =
            validate_sync_folder_with(&environment, root.path().join("a/../b").to_str().unwrap())
                .unwrap();
        assert_eq!(validation.path, root.path().join("b").to_string_lossy());
    }

    #[test]
    fn env_root_blocks_saving_but_not_validation() {
        let root = tempfile::tempdir().unwrap();
        let mut environment = environment(root.path(), &[]);
        environment.sync_root = Some(OsString::from("/fixed/root"));

        let target = root.path().join("another");
        let validation = validate_sync_folder_with(&environment, target.to_str().unwrap()).unwrap();
        assert!(validation.env_locked);

        let error = save_sync_folder_with(&environment, target.to_str().unwrap()).unwrap_err();
        assert_eq!(error.code, "ERR_SYNC_FOLDER_ENV_LOCKED");
        assert_eq!(
            error.message,
            "The sync folder is fixed by PDS_SYNC_ROOT in this environment."
        );
        assert!(!settings_path(&environment).exists());
        assert!(!target.exists());
    }

    #[test]
    fn save_rejects_a_file_without_creating_settings() {
        let root = tempfile::tempdir().unwrap();
        let environment = environment(root.path(), &[]);
        let file = root.path().join("file");
        fs::write(&file, b"x").unwrap();

        let error = save_sync_folder_with(&environment, file.to_str().unwrap()).unwrap_err();
        assert_eq!(error.code, "ERR_SYNC_FOLDER_INVALID");
        assert!(!settings_path(&environment).exists());
    }
}
