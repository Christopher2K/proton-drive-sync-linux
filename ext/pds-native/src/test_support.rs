//! Test-only helpers: compile and locate the std-only fake engine.

use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    sync::OnceLock,
    thread,
    time::{Duration, Instant},
};

static FAKE_ENGINE: OnceLock<PathBuf> = OnceLock::new();

/// The fake engine binary, compiled once per test process.
pub(crate) fn fake_engine() -> &'static Path {
    FAKE_ENGINE.get_or_init(|| {
        let directory = env::temp_dir().join(format!("pds-native-fake-{}", std::process::id()));
        fs::create_dir_all(&directory).expect("fake engine directory");
        let binary = directory.join("fake-engine");
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake_engine.rs");
        let rustc = env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
        let status = Command::new(rustc)
            .arg("--edition=2024")
            .arg("-o")
            .arg(&binary)
            .arg(&source)
            .status()
            .expect("run rustc for the fake engine");
        assert!(status.success(), "the fake engine did not compile");
        binary
    })
}

/// Runs `predicate` until it returns true or `timeout` elapses.
pub(crate) fn wait_for(timeout: Duration, mut predicate: impl FnMut() -> bool) {
    let started = Instant::now();
    while started.elapsed() < timeout {
        if predicate() {
            return;
        }
        thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out after {timeout:?}");
}
