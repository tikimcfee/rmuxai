//! Directory watcher (`inotify` on Linux, `kqueue` on macOS) used by
//! `bus_stream.rs`, `attach_stream.rs`, `index.rs`, and `bus_termd_ns.rs`.
//!
//! Lives canonically in [`rmux_ipc::fs_watch`] and is re-exported here.

pub(crate) use rmux_ipc::BusDirWatcher;
