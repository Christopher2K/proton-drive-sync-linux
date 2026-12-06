use std::{ffi::OsString, path::PathBuf};

/** Parsed engine process configuration. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Config {
    pub root: PathBuf,
    pub socket: PathBuf,
    pub sidecar_cmd: Option<OsString>,
    pub cache_cap: Option<String>,
}

/** Top-level CLI action. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Action {
    Help,
    Run(Config),
}

/** Minimal parser for the existing engine process contract. */
pub(crate) struct Cli;

impl Cli {
    pub(crate) fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Action, String> {
        let mut args = args.into_iter();
        let _program = args.next();
        let mut root = None;
        let mut socket = None;
        let mut sidecar_cmd = None;
        let mut cache_cap = None;

        while let Some(arg) = args.next() {
            if arg == "--help" || arg == "-h" {
                return Ok(Action::Help);
            }
            let slot = match arg.to_str() {
                Some("--root") => &mut root,
                Some("--socket") => &mut socket,
                Some("--sidecar-cmd") => &mut sidecar_cmd,
                Some("--cache-cap") => &mut cache_cap,
                _ => return Err(format!("unknown argument: {}", arg.to_string_lossy())),
            };
            let value = args
                .next()
                .ok_or_else(|| format!("missing value for {}", arg.to_string_lossy()))?;
            *slot = Some(value);
        }

        let root = root
            .or_else(|| std::env::var_os("PDS_SYNC_ROOT"))
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                std::env::var_os("HOME")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| PathBuf::from("/tmp"))
                    .join("ProtonDrive")
            });
        let socket = socket
            .or_else(|| std::env::var_os("PDS_ENGINE_GO_SOCK"))
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                std::env::var_os("XDG_RUNTIME_DIR")
                    .map(PathBuf::from)
                    .unwrap_or_else(std::env::temp_dir)
                    .join("pds-engine-go.sock")
            });
        Ok(Action::Run(Config {
            root,
            socket,
            sidecar_cmd,
            cache_cap: cache_cap.map(|value| value.to_string_lossy().into_owned()),
        }))
    }
}

/** Prints the stable CLI surface used by packaging smoke tests. */
pub(crate) fn print_help() {
    println!(
        "pds-engine\n\nUSAGE:\n    pds-engine [OPTIONS]\n\nOPTIONS:\n    --root <PATH>\n    --socket <PATH>\n    --sidecar-cmd <COMMAND>\n    --cache-cap <BYTES|unlimited>\n    -h, --help"
    );
}
