//! SQLite ownership, schema, migrations, representative queries, and the
//! per-root advisory lock.

// The runtime opens StateDb and takes the root lock; the remaining row and
// query surface backs the mirror and placeholder workflows and is exercised by
// state tests.
#[cfg_attr(not(test), allow(dead_code))]
pub mod db;
pub mod lock;
pub mod migrations;
#[cfg_attr(not(test), allow(dead_code))]
pub mod queries;

#[cfg_attr(not(test), allow(unused_imports))]
pub use db::{Move, NodeKind, NodeRow, Result as StateResult, StateDb, StateError, SyncState};
pub use lock::{RootLock, acquire as acquire_root_lock};

#[cfg(test)]
mod tests;
