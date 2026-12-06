//! Linux FUSE filesystem boundary and mount lifecycle.
//!
//! The VFS is a port of the current Go implementation
//! (`engine-go/internal/vfs`), which is authoritative:
//!
//! - [`tree`] assigns stable inodes over the engine's published snapshots.
//! - [`overlay`] serves files/folders created or renamed through the mount
//!   before the engine republishes, and tracks pending local sizes.
//! - [`handles`] owns POSIX open-handle state (read/write/release/fsync,
//!   rename re-keying, unlink discard).
//! - [`fs`] is the `fuser` filesystem, including revision writes, truncate,
//!   chmod/utimes, statfs, and special-file refusal.
//! - [`mount`] is the mountpoint preflight plus mount/unmount boundary.
//!
//! The filesystem is deliberately independent of the engine, SQLite, and the
//! sidecar: it communicates only through [`crate::store::Store`] (snapshots,
//! hydration, write-through queues). All callbacks are safe to run on
//! dedicated FUSE threads.
//!
//! Real-kernel scenarios (mmap, O_APPEND, rename-over-open, unlink-while-open,
//! stale mounts, SIGTERM cleanup) belong to the later FUSE integration gate.
//! Unit tests here cover the filesystem logic with an in-memory store and no
//! kernel mount; the real-kernel battery lives in
//! `engine::kernel_tests` and `tests/fuse_process.rs`.

pub mod fs;
pub mod handles;
pub mod mount;
pub mod overlay;
pub mod tree;

pub use fs::PdsFs;
pub use mount::{MountHandle, MountOptions, ensure_placeholder_mountpoint, lazy_unmount, mount};
#[cfg(test)]
pub use mount::{MountState, mountpoint_state};
