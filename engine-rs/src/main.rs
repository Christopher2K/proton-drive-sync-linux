mod cli;
mod control;
mod domain;
mod engine;
mod layout;
mod runtime;
mod sidecar;
mod state;
mod store;
mod vfs;
mod wire;

fn main() {
    match cli::Cli::parse(std::env::args_os()) {
        Ok(cli::Action::Help) => cli::print_help(),
        Ok(cli::Action::Run(config)) => {
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    eprintln!("pds-engine: start async runtime: {error}");
                    std::process::exit(1);
                }
            };
            let code = runtime.block_on(run(config));
            std::process::exit(code);
        }
        Err(error) => {
            eprintln!("pds-engine: {error}");
            std::process::exit(2);
        }
    }
}

/// Starts one engine process and returns its exit code.
///
/// Ordering matters: the root lock rejects a duplicate engine before any state
/// is prepared, the control socket is bound before the sidecar is spawned so
/// the native adapter can connect within its three-second window, and a
/// production sidecar failure is fatal (there is no silent stub fallback).
async fn run(config: cli::Config) -> i32 {
    let root_lock = match state::acquire_root_lock(&config.root) {
        Ok(lock) => lock,
        Err(error) => {
            eprintln!("pds-engine: {error}");
            return 1;
        }
    };
    eprintln!(
        "pds-engine: holding root lock {}",
        root_lock.path().display()
    );

    // Bind before any mountpoint inspection, layout preparation, or sidecar
    // work: the native adapter waits only three seconds for the socket, and a
    // stale/occupied placeholder mount must be reported as MountUnavailable
    // over that socket rather than as an opaque pre-bind exit.
    let control =
        match control::ControlServer::bind(control::ControlConfig::new(&config.socket)).await {
            Ok(control) => control,
            Err(error) => {
                eprintln!("pds-engine: {error}");
                return 1;
            }
        };
    eprintln!(
        "pds-engine: listening on {} (root {})",
        config.socket.display(),
        config.root.display()
    );

    // A FUSE mount outlives its server. Refuse a stale/live placeholder mount
    // before layout preparation touches the root: create_dir_all/read on a
    // dead mount fails, and syncing into it would hang every caller. This is
    // the session-start preflight too; doing it here keeps the one-shot
    // startup layout from ever touching a dead view. The bound socket carries
    // the refusal to the adapter.
    let absolute_root = std::fs::canonicalize(&config.root)
        .or_else(|_| std::path::absolute(&config.root))
        .unwrap_or_else(|_| config.root.clone());
    let mode_hint = layout::resolve_session_mode(&absolute_root);
    if mode_hint == layout::SyncMode::Placeholders
        && let Err(error) =
            vfs::ensure_placeholder_mountpoint(&config.root, std::time::Duration::from_secs(2))
    {
        let message = error.to_string();
        eprintln!("pds-engine: placeholder mountpoint unusable: {message}");
        runtime::report_startup_failure(control, message).await;
        return 0;
    }

    let session_layout = match layout::resolve_session_layout(&config.root) {
        Ok(layout) => layout,
        Err(error) => {
            eprintln!("pds-engine: resolve layout: {error}");
            return 1;
        }
    };

    let flag_cap = match config.cache_cap.as_deref() {
        None | Some("") => layout::CapOpt::unset(),
        Some(raw) => match layout::parse_cache_cap(raw) {
            Ok(cap) => layout::CapOpt { present: true, cap },
            Err(error) => {
                eprintln!("pds-engine: --cache-cap: {error}");
                return 1;
            }
        },
    };
    let cache_cap = layout::resolve_cache_cap(
        flag_cap,
        layout::cache_cap_from_env(),
        layout::persisted_cache_cap(&session_layout.db_path),
        Some(layout::DEFAULT_CACHE_CAP),
    );

    let spawned = match sidecar::spawn::spawn_sidecar(config.sidecar_cmd.as_deref()).await {
        Ok(spawned) => spawned,
        Err(error) => {
            eprintln!("pds-engine: {error}");
            return 1;
        }
    };

    let sidecar::spawn::SpawnedSidecar {
        client,
        notifications,
        child,
    } = spawned;
    let api = std::sync::Arc::new(client.clone());
    let factory_client = client.clone();
    // The runtime owns the real notification stream. Reconstructing a
    // single-use SpawnedSidecar around the same client lets the existing
    // shutdown path close stdin, wait, and kill/reap the child without
    // duplicating process-group logic here.
    let (dummy_tx, dummy_notifications) = tokio::sync::mpsc::channel(1);
    let owned_sidecar = sidecar::spawn::SpawnedSidecar {
        client,
        notifications: dummy_notifications,
        child,
    };
    let sidecar_shutdown = runtime::SidecarShutdown::new(move || {
        drop(dummy_tx);
        Box::pin(async move {
            owned_sidecar.shutdown().await;
        })
    });

    let runtime_config = runtime::RuntimeConfig {
        root: session_layout.root.clone(),
        mode: session_layout.effective_mode,
        cache_cap,
        install_signal_handlers: true,
        projection_interval: runtime::DEFAULT_PROJECTION_INTERVAL,
    };

    eprintln!(
        "pds-engine: starting (root {}, socket {}, mode {}, db {})",
        session_layout.root.display(),
        config.socket.display(),
        session_layout.effective_mode.as_meta_value(),
        session_layout.db_path.display()
    );

    match runtime::run(
        runtime_config,
        control,
        api,
        notifications,
        sidecar_shutdown,
        Some(root_lock),
        // Startup resolved/adopted the layout once, before the sidecar was
        // spawned. Hand that exact layout to the first session so it does not
        // resolve (and adopt) again, which would move a freshly created
        // in-root mirror DB into the external state dir in the same launch.
        // Later sessions still re-resolve on internal sign-out/mode switches.
        runtime::MirrorFactory::new(factory_client).with_initial_layout(session_layout.clone()),
    )
    .await
    {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("pds-engine: {error}");
            1
        }
    }
}
