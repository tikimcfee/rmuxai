//! Go `internal/util`: utility functions for the agent tool.

mod ansi;
mod exitwatch;
mod files;
mod grid;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod procinfo;
mod proctree;
mod shell;
mod suggest;
mod warmup;

#[cfg(target_os = "linux")]
mod ancestors_linux;
#[cfg(not(target_os = "linux"))]
mod ancestors_other;
#[cfg(target_os = "linux")]
mod procargs_linux;
#[cfg(not(target_os = "linux"))]
mod procargs_other;

#[cfg(target_os = "linux")]
pub use ancestors_linux::proc_ancestors;
#[cfg(not(target_os = "linux"))]
pub use ancestors_other::proc_ancestors;
pub use ansi::{
    is_disallowed_identity_char, sanitize_terminal, strip_ansi, strip_terminal_escapes,
    terminal_lines,
};
pub use exitwatch::{ExitWatch, wait_exits};
pub use files::{write_exec_script, write_file_atomic};
pub use grid::{clean_grid, grid_plain, grid_styled};
#[cfg(target_os = "linux")]
pub use procargs_linux::proc_args;
#[cfg(not(target_os = "linux"))]
pub use procargs_other::proc_args;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub use procinfo::{proc_cwd, proc_env, proc_exe, proc_open_files, proc_stat, proc_uids};
pub use proctree::{ProcTree, parse_proc_tree, read_proc_tree};
pub use shell::{shell_join, shell_quote, split_shell_words};
pub use suggest::{or_list, similar};
pub use warmup::warm_up;
