//! `pds-native` — the thin NSH 0.7.2 bridge to the sync engine
//! (`pds-engine` or `pds-engine-go`).
//!
//! Scope: engine process discovery/spawn, socket JSON-line transport with
//! Hello/reconnect, generation and sequence event envelopes, typed legacy
//! commands, bounded stderr, retry policy, graceful stop/reap, first-launch
//! flags, the existing XDG settings file, XDG autostart, and FUSE-aware folder
//! opening. Sync, auth, SQLite, FUSE, and Node-sidecar ownership stay in the
//! engine process (`engine-rs/` or `engine-go/`).
//!
//! TSX reaches this crate through three typed modules:
//!
//! ```ts
//! import { Engine, Linux, Startup } from "pds-native";
//!
//! const start = Engine.start(root, socket);
//! const stop = Engine.on("event", (event) => { /* reducer */ });
//! const state = Startup.state(); // minimized + effective sync root
//! const status = Linux.autostartStatus();
//! ```
//!
//! Event envelope:
//! `{ generation, seq, kind, starting?, update?, snapshot?, stop?, retry?, error? }`.
//! `kind` is `starting`, `update`, `snapshot`, `stopped`, `retry`, or
//! `retryExhausted`. A `starting` event for a newer generation is the only
//! way to advance generations; commands carry the generation they target and
//! stale generations are rejected with `ERR_ENGINE_STALE_GENERATION`.

mod atomic;
mod connection;
mod discovery;
mod engine;
mod linux;
mod protocol;
mod startup;
mod supervisor;

#[cfg(test)]
mod test_support;

pub use engine::{Engine, EngineEventName};
pub use linux::{AutostartStatus, Linux};
pub use protocol::{
    EngineEvent, EngineEventKind, ErroredItem, RetryInfo, Snapshot, SnapshotAuth, SnapshotInbox,
    SnapshotLifecycle, SnapshotStatus, StartingInfo, StopInfo, SyncMode, UpdatePayload,
};
pub use startup::{Startup, StartupSettings, StartupState, SyncFolderValidation, SyncRootSource};
pub use supervisor::{StartResult, SupervisorSnapshot};

use nsh_core::prelude::{Registry, native_module};

#[native_module("pds-native")]
fn native(registry: &mut Registry) {
    registry.module::<Engine>();
    registry.module::<Startup>();
    registry.module::<Linux>();
}
