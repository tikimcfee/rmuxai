//! Hardened directory verification/creation, Unix `sun_path` length checks,
//! atomic private file writes, bounded reads, and stale-temp-file sweeping.
//!
//! Three policies live here, all normalizing relative paths against CWD,
//! rejecting `..` traversal components, validating every ancestor component
//! (including canonicalizing any user-owned ancestor symlink and validating
//! every ancestor of its resolved target), and refusing untrusted or
//! world-writable parents:
//! - **Socket directories** (`check_socket_dir`, `check_socket_parent`,
//!   `ensure_socket_dir`, `ensure_socket_parent`): validates ancestors, then
//!   opens the leaf with `O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC` +
//!   `fstat` requiring `S_IFDIR`, `uid == expected_uid`, and
//!   `(mode & 0o077) == 0` (strict `0700`). Never silently `chmod`s an unsafe
//!   existing directory.
//! - **Private data directories** (`verify_existing_private_dir`,
//!   `ensure_private_dir`): validates ancestors and verifies the leaf
//!   descriptor with `O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC` +
//!   `fstat` requiring `uid == euid` and `(mode & 0o022) == 0`.
//! - **Trusted output parent directories** (`ensure_trusted_output_parent`):
//!   validates every ancestor identically, and accepts either an `euid`-owned
//!   real non-symlink leaf directory with `(mode & 0o002) == 0` or a
//!   root-owned sticky directory (`/tmp`, including macOS root-owned symlink
//!   `/tmp -> private/tmp`).

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, ErrorKind, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

#[cfg(unix)]
use std::ffi::CString;
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};

#[cfg(unix)]
use crate::creds::current_euid;

/// OS `sockaddr_un.sun_path` buffer size in bytes (including trailing NUL):
/// 108 on Linux, 104 on macOS.
#[cfg(unix)]
#[must_use]
pub fn sun_path_size() -> usize {
    // SAFETY: zeroed `sockaddr_un` is inspected only for its fixed-size `sun_path` array length.
    let un: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    un.sun_path.len()
}

/// Maximum usable Unix socket path length in bytes (excluding trailing NUL):
/// 107 on Linux (`sun_path` 108), 103 on macOS (`sun_path` 104).
#[cfg(unix)]
#[must_use]
pub fn max_socket_path_len() -> usize {
    sun_path_size().saturating_sub(1)
}

/// Checks up front that Unix socket `path` fits within `sockaddr_un.sun_path`
/// so callers fail fast with the exact path, OS limit, and fix hint instead of
/// an opaque `SUN_LEN` or OS bind error.
#[cfg(unix)]
pub fn check_socket_path_len(path: &Path) -> io::Result<()> {
    let len = path.as_os_str().as_bytes().len();
    let sun_path = sun_path_size();
    let max = max_socket_path_len();
    if len > max {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "Unix socket path {} is {len} bytes, over this OS's {max}-byte Unix socket limit (sun_path is {sun_path} bytes incl. NUL: 108 on Linux, 104 on macOS; use a shorter data dir or --dir)",
                path.display()
            ),
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn open_dir_nofollow(dir: &Path) -> io::Result<OwnedFd> {
    let c_path = CString::new(dir.as_os_str().as_bytes()).map_err(|_| {
        io::Error::new(
            ErrorKind::InvalidInput,
            format!("directory path {} contains NUL byte", dir.display()),
        )
    })?;
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: `c_path` is a valid NUL-terminated C string and `open` with `O_RDONLY` reads no
    // variadic mode argument.
    let fd = unsafe { libc::open(c_path.as_ptr(), flags) };
    if fd < 0 {
        let err = io::Error::last_os_error();
        if err.kind() == ErrorKind::NotFound {
            return Err(err);
        }
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            format!("open directory {}: {err}", dir.display()),
        ));
    }
    // SAFETY: `fd >= 0` is a newly opened descriptor uniquely owned here.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(unix)]
fn fstat_fd(fd: &OwnedFd, path: &Path) -> io::Result<libc::stat> {
    let mut st: libc::stat =
        // SAFETY: `libc::stat` is a plain C POD struct where all-zero bytes are valid.
        unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is an open descriptor and `&raw mut st` points to writable `libc::stat` storage.
    if unsafe { libc::fstat(fd.as_raw_fd(), &raw mut st) } != 0 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            format!(
                "fstat directory {}: {}",
                path.display(),
                io::Error::last_os_error()
            ),
        ));
    }
    Ok(st)
}

/// Resolves `dir` against `std::env::current_dir()` if relative, normalizes redundant `.`
/// components, and refuses empty paths or `..` (`Component::ParentDir`) components so
/// `symlink/..` escapes cannot bypass ancestor validation.
fn normalize_abs_no_parent_dir(dir: &Path, label: &str) -> io::Result<PathBuf> {
    if dir.as_os_str().is_empty() || dir.to_string_lossy().trim().is_empty() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("empty {label} path"),
        ));
    }
    let full = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    let mut out = PathBuf::new();
    for comp in full.components() {
        match comp {
            Component::ParentDir => {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    format!("{label} path {} may not contain '..'", dir.display()),
                ));
            }
            Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    if out.as_os_str().is_empty() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("empty {label} path"),
        ));
    }
    Ok(out)
}

#[cfg(unix)]
fn resolve_socket_parent(socket_path: &Path) -> io::Result<PathBuf> {
    if socket_path.as_os_str().is_empty() || socket_path.to_string_lossy().trim().is_empty() {
        return Err(io::Error::new(ErrorKind::InvalidInput, "empty socket path"));
    }
    if socket_path
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("socket path {} may not contain '..'", socket_path.display()),
        ));
    }
    let Some(parent) = socket_path.parent() else {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "socket path {} has no parent directory",
                socket_path.display()
            ),
        ));
    };
    if parent.as_os_str().is_empty() {
        normalize_abs_no_parent_dir(Path::new("."), "socket parent")
    } else {
        normalize_abs_no_parent_dir(parent, "socket parent")
    }
}

#[cfg(unix)]
fn verify_canonical_target_ancestors(
    canon: &Path,
    expected_uid: u32,
    label: &str,
    strict_group_own: bool,
) -> Result<(), String> {
    let own_write_mask = if strict_group_own { 0o022 } else { 0o002 };
    let mut cur = PathBuf::new();
    for comp in canon.components() {
        cur.push(comp.as_os_str());
        if cur.as_os_str() == "/" {
            continue;
        }
        let meta = fs::symlink_metadata(&cur)
            .map_err(|e| format!("failed inspecting {label} target {}: {e}", cur.display()))?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(format!(
                "{label} canonical target component {} is not a real directory",
                cur.display()
            ));
        }
        let mode = meta.permissions().mode();
        let is_sticky_root = meta.uid() == 0 && (mode & 0o1000) != 0;
        let is_safe_root = meta.uid() == 0 && (mode & 0o022) == 0;
        let is_safe_owner =
            meta.uid() == expected_uid && ((mode & own_write_mask) == 0 || (mode & 0o1000) != 0);
        if !is_sticky_root && !is_safe_root && !is_safe_owner {
            return Err(format!(
                "{label} symlink target ancestor {} has untrusted owner/mode (uid {}, mode {:04o})",
                cur.display(),
                meta.uid(),
                mode & 0o7777
            ));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn verify_ancestor_component(
    dir: &Path,
    expected_uid: u32,
    label: &str,
    strict_group_own: bool,
) -> Result<(), String> {
    let own_write_mask = if strict_group_own { 0o022 } else { 0o002 };
    let own_write_desc = if strict_group_own {
        "group/world-writable"
    } else {
        "world-writable"
    };
    let lmeta = fs::symlink_metadata(dir)
        .map_err(|e| format!("failed inspecting {label} {}: {e}", dir.display()))?;
    let (meta, followed_user_symlink) = if lmeta.file_type().is_symlink() {
        // For non-leaf ancestor components, allow OS root symlinks (e.g. macOS
        // `/tmp -> private/tmp`) and symlinks owned by `expected_uid` (e.g. dotfiles/NixOS
        // `~/.local -> /data/.local`), while rejecting any symlink owned by another user.
        if lmeta.uid() != 0 && lmeta.uid() != expected_uid {
            return Err(format!("{label} {} is a symlink", dir.display()));
        }
        let target = fs::metadata(dir)
            .map_err(|e| format!("failed inspecting {label} {}: {e}", dir.display()))?;
        (target, lmeta.uid() == expected_uid && lmeta.uid() != 0)
    } else {
        (lmeta, false)
    };
    if !meta.is_dir() {
        return Err(format!("{label} {} is not a real directory", dir.display()));
    }
    let mode = meta.permissions().mode();
    let is_sticky_root = meta.uid() == 0 && (mode & 0o1000) != 0;
    let is_root_system_ancestor = meta.uid() == 0 && (mode & 0o022) == 0;
    if followed_user_symlink {
        if meta.uid() != expected_uid {
            return Err(format!(
                "{label} {} symlink target is owned by uid {} (expected {expected_uid})",
                dir.display(),
                meta.uid()
            ));
        }
        if (mode & own_write_mask) != 0 {
            return Err(format!(
                "{label} {} symlink target is {own_write_desc} (mode {:04o})",
                dir.display(),
                mode & 0o7777
            ));
        }
        let canon = fs::canonicalize(dir)
            .map_err(|e| format!("failed canonicalizing {label} {}: {e}", dir.display()))?;
        verify_canonical_target_ancestors(&canon, expected_uid, label, strict_group_own)?;
    } else if meta.uid() == expected_uid {
        if (mode & own_write_mask) != 0 && (mode & 0o1000) == 0 {
            return Err(format!(
                "{label} {} is {own_write_desc} (mode {:04o})",
                dir.display(),
                mode & 0o7777
            ));
        }
    } else if !is_sticky_root && !is_root_system_ancestor {
        return Err(format!(
            "{label} {} has untrusted owner/mode (uid {}, mode {:04o})",
            dir.display(),
            meta.uid(),
            mode & 0o7777
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn check_socket_leaf_fd(clean: &Path, expected_uid: u32) -> io::Result<()> {
    let fd = open_dir_nofollow(clean)?;
    let st = fstat_fd(&fd, clean)?;
    let raw_mode = st.st_mode;
    if (raw_mode & libc::S_IFMT) != libc::S_IFDIR {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            format!(
                "socket directory {} is not a real directory (mode {raw_mode:#o})",
                clean.display()
            ),
        ));
    }
    if st.st_uid != expected_uid {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            format!(
                "socket directory {} is owned by uid {}, expected uid {expected_uid}",
                clean.display(),
                st.st_uid
            ),
        ));
    }
    let perm = raw_mode & 0o777;
    if (perm & 0o077) != 0 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            format!(
                "socket directory {} has unsafe mode {perm:04o} (group/other access must be 0)",
                clean.display()
            ),
        ));
    }
    Ok(())
}

/// Verifies every ancestor component of `dir`, opens `dir` with
/// `O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC`, and verifies via `fstat` that it is a real
/// directory owned by `expected_uid` with zero group/other permissions (`mode & 0o077 == 0`).
///
/// Missing directories return [`ErrorKind::NotFound`]; symlinks, non-directories, foreign owners,
/// or permissive modes return [`ErrorKind::PermissionDenied`].
#[cfg(unix)]
pub fn check_socket_dir(dir: &Path, expected_uid: u32) -> io::Result<()> {
    let clean = normalize_abs_no_parent_dir(dir, "socket directory")?;
    // First check leaf existence/fd so a missing leaf still returns `ErrorKind::NotFound`.
    check_socket_leaf_fd(&clean, expected_uid)?;

    let components: Vec<_> = clean.components().collect();
    let mut cur = PathBuf::new();
    for (idx, comp) in components.iter().enumerate() {
        cur.push(comp.as_os_str());
        let is_leaf = idx + 1 == components.len();
        if is_leaf || cur.as_os_str() == "/" {
            continue;
        }
        verify_ancestor_component(&cur, expected_uid, "socket parent ancestor", true)
            .map_err(|msg| io::Error::new(ErrorKind::PermissionDenied, msg))?;
    }
    // Re-check leaf via fd after ancestor walk.
    check_socket_leaf_fd(&clean, expected_uid)
}

/// Verifies `socket_path`'s parent directory with [`check_socket_dir`].
///
/// Bare relative filenames (e.g. `"control.sock"`) validate the current working directory;
/// empty paths, `"/"`, and paths containing `..` fail with [`ErrorKind::InvalidInput`].
#[cfg(unix)]
pub fn check_socket_parent(socket_path: &Path, expected_uid: u32) -> io::Result<()> {
    let parent = resolve_socket_parent(socket_path)?;
    check_socket_dir(&parent, expected_uid)
}

/// Ensures `dir` exists as a private `0700` directory owned by `expected_uid`.
///
/// Missing components are created with mode `0o700` while validating ancestor components against
/// foreign symlinks/ownership. Existing directories are **never** silently `chmod`ded: if `dir`
/// already exists with group/other permission bits, a foreign owner, or as a symlink, this fails
/// with [`ErrorKind::PermissionDenied`].
#[cfg(unix)]
pub fn ensure_socket_dir(dir: &Path, expected_uid: u32) -> io::Result<()> {
    let clean = normalize_abs_no_parent_dir(dir, "socket directory")?;
    let components: Vec<_> = clean.components().collect();
    let mut cur = PathBuf::new();
    for (idx, comp) in components.iter().enumerate() {
        cur.push(comp.as_os_str());
        let is_leaf = idx + 1 == components.len();
        if !is_leaf && cur.as_os_str() == "/" {
            continue;
        }
        if is_leaf && cur.as_os_str() == "/" {
            return check_socket_leaf_fd(&cur, expected_uid);
        }
        match fs::symlink_metadata(&cur) {
            Ok(_) => {
                if !is_leaf {
                    verify_ancestor_component(&cur, expected_uid, "socket parent ancestor", true)
                        .map_err(|msg| io::Error::new(ErrorKind::PermissionDenied, msg))?;
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                let mut builder = DirBuilder::new();
                builder.mode(0o700);
                match builder.create(&cur) {
                    Ok(()) => {}
                    Err(ce) if ce.kind() == ErrorKind::AlreadyExists => {}
                    Err(ce) => return Err(ce),
                }
                if !is_leaf {
                    verify_ancestor_component(&cur, expected_uid, "socket parent ancestor", true)
                        .map_err(|msg| io::Error::new(ErrorKind::PermissionDenied, msg))?;
                }
            }
            Err(e) => return Err(e),
        }
    }
    check_socket_leaf_fd(&clean, expected_uid)
}

/// Ensures `socket_path`'s parent directory exists and satisfies [`check_socket_dir`].
///
/// Bare relative filenames validate the current working directory; empty paths, `"/"`, and paths
/// containing `..` fail with [`ErrorKind::InvalidInput`].
#[cfg(unix)]
pub fn ensure_socket_parent(socket_path: &Path, expected_uid: u32) -> io::Result<()> {
    let parent = resolve_socket_parent(socket_path)?;
    ensure_socket_dir(&parent, expected_uid)
}

fn verify_private_leaf(dir: &Path, label: &str) -> Result<(), String> {
    #[cfg(unix)]
    {
        let euid = current_euid();
        let fd = open_dir_nofollow(dir)
            .map_err(|e| format!("failed verifying {label} {}: {e}", dir.display()))?;
        let st = fstat_fd(&fd, dir)
            .map_err(|e| format!("failed verifying {label} {}: {e}", dir.display()))?;
        let raw_mode = st.st_mode;
        if (raw_mode & libc::S_IFMT) != libc::S_IFDIR {
            return Err(format!("{label} {} is not a real directory", dir.display()));
        }
        if st.st_uid != euid {
            return Err(format!(
                "{label} {} is owned by uid {} (expected {euid})",
                dir.display(),
                st.st_uid
            ));
        }
        if (raw_mode & 0o022) != 0 {
            return Err(format!(
                "{label} {} is group/world-writable (mode {:04o})",
                dir.display(),
                raw_mode & 0o7777
            ));
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        verify_non_unix_dir(dir, label)
    }
}

fn verify_output_parent_leaf(dir: &Path, label: &str) -> Result<(), String> {
    #[cfg(unix)]
    {
        let euid = current_euid();
        let lmeta = fs::symlink_metadata(dir)
            .map_err(|e| format!("failed inspecting {label} {}: {e}", dir.display()))?;
        if lmeta.file_type().is_symlink() {
            if lmeta.uid() != 0 {
                return Err(format!("{label} {} is a symlink", dir.display()));
            }
            let target = fs::metadata(dir)
                .map_err(|e| format!("failed inspecting {label} {}: {e}", dir.display()))?;
            let mode = target.permissions().mode();
            if !target.is_dir() || target.uid() != 0 || (mode & 0o1000) == 0 {
                return Err(format!(
                    "{label} {} symlink does not resolve to a root sticky directory",
                    dir.display()
                ));
            }
            return Ok(());
        }
        let fd = open_dir_nofollow(dir)
            .map_err(|e| format!("failed verifying {label} {}: {e}", dir.display()))?;
        let st = fstat_fd(&fd, dir)
            .map_err(|e| format!("failed verifying {label} {}: {e}", dir.display()))?;
        let raw_mode = st.st_mode;
        if (raw_mode & libc::S_IFMT) != libc::S_IFDIR {
            return Err(format!("{label} {} is not a real directory", dir.display()));
        }
        let is_sticky_root = st.st_uid == 0 && (raw_mode & 0o1000) != 0;
        let is_owned_non_world_writable = st.st_uid == euid && (raw_mode & 0o002) == 0;
        if !is_sticky_root && !is_owned_non_world_writable {
            return Err(format!(
                "{label} {} has untrusted owner/mode (uid {}, mode {:04o})",
                dir.display(),
                st.st_uid,
                raw_mode & 0o7777
            ));
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        verify_non_unix_dir(dir, label)
    }
}

#[cfg(not(unix))]
fn verify_non_unix_dir(dir: &Path, label: &str) -> Result<(), String> {
    let lmeta = fs::symlink_metadata(dir)
        .map_err(|e| format!("failed inspecting {label} {}: {e}", dir.display()))?;
    if lmeta.file_type().is_symlink() {
        return Err(format!("{label} {} is a symlink", dir.display()));
    }
    if !lmeta.is_dir() {
        return Err(format!("{label} {} is not a real directory", dir.display()));
    }
    Ok(())
}

/// Walks every prefix component of `dir` downward (resolving relative paths against CWD and
/// rejecting `..`) to reject untrusted ancestor symlinks/owners, and verifies that the leaf `dir`
/// itself is a real (non-symlink) directory owned by `euid` and neither group- nor world-writable
/// (`mode & 0o022 == 0`).
pub fn verify_existing_private_dir(dir: &Path, label: &str) -> Result<(), String> {
    let clean = normalize_abs_no_parent_dir(dir, label).map_err(|e| e.to_string())?;
    let mut cur = PathBuf::new();
    let components: Vec<_> = clean.components().collect();
    #[cfg(unix)]
    let euid = current_euid();
    for (idx, comp) in components.iter().enumerate() {
        cur.push(comp.as_os_str());
        let is_leaf = idx + 1 == components.len();
        if !is_leaf && cur.as_os_str() == "/" {
            continue;
        }
        if is_leaf {
            verify_private_leaf(&cur, label)?;
        } else {
            #[cfg(unix)]
            verify_ancestor_component(&cur, euid, label, false)?;
            #[cfg(not(unix))]
            verify_non_unix_dir(&cur, label)?;
        }
    }
    Ok(())
}

/// Ensures `dir` exists as a private directory (creating missing components with mode `0o700`)
/// and validates both ancestors and leaf via [`verify_existing_private_dir`].
pub fn ensure_private_dir(dir: &Path, label: &str) -> Result<(), String> {
    let clean = normalize_abs_no_parent_dir(dir, label).map_err(|e| e.to_string())?;
    let mut cur = PathBuf::new();
    let components: Vec<_> = clean.components().collect();
    #[cfg(unix)]
    let euid = current_euid();
    for (idx, comp) in components.iter().enumerate() {
        cur.push(comp.as_os_str());
        let is_leaf = idx + 1 == components.len();
        if !is_leaf && cur.as_os_str() == "/" {
            continue;
        }
        match fs::symlink_metadata(&cur) {
            Ok(_) => {
                if is_leaf {
                    verify_private_leaf(&cur, label)?;
                } else {
                    #[cfg(unix)]
                    verify_ancestor_component(&cur, euid, label, false)?;
                    #[cfg(not(unix))]
                    verify_non_unix_dir(&cur, label)?;
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                let mut builder = DirBuilder::new();
                #[cfg(unix)]
                {
                    builder.mode(0o700);
                }
                match builder.create(&cur) {
                    Ok(()) => {}
                    Err(ce) if ce.kind() == ErrorKind::AlreadyExists => {}
                    Err(ce) => {
                        return Err(format!("failed creating {label} {}: {ce}", cur.display()));
                    }
                }
                if is_leaf {
                    verify_private_leaf(&cur, label)?;
                } else {
                    #[cfg(unix)]
                    verify_ancestor_component(&cur, euid, label, false)?;
                    #[cfg(not(unix))]
                    verify_non_unix_dir(&cur, label)?;
                }
            }
            Err(e) => {
                return Err(format!("failed inspecting {label} {}: {e}", cur.display()));
            }
        }
    }
    verify_existing_private_dir(&clean, label)
}

/// Ensures `dir` exists as a trusted output parent directory for atomic file writes.
pub fn ensure_trusted_output_parent(dir: &Path, label: &str) -> Result<(), String> {
    let clean = normalize_abs_no_parent_dir(dir, label).map_err(|e| e.to_string())?;
    let mut cur = PathBuf::new();
    let components: Vec<_> = clean.components().collect();
    #[cfg(unix)]
    let euid = current_euid();
    for (idx, comp) in components.iter().enumerate() {
        cur.push(comp.as_os_str());
        let is_leaf = idx + 1 == components.len();
        if !is_leaf && cur.as_os_str() == "/" {
            continue;
        }
        match fs::symlink_metadata(&cur) {
            Ok(_) => {
                if is_leaf {
                    verify_output_parent_leaf(&cur, label)?;
                } else {
                    #[cfg(unix)]
                    verify_ancestor_component(&cur, euid, label, false)?;
                    #[cfg(not(unix))]
                    verify_non_unix_dir(&cur, label)?;
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                let mut builder = DirBuilder::new();
                #[cfg(unix)]
                {
                    builder.mode(0o700);
                }
                match builder.create(&cur) {
                    Ok(()) => {}
                    Err(ce) if ce.kind() == ErrorKind::AlreadyExists => {}
                    Err(ce) => {
                        return Err(format!("failed creating {label} {}: {ce}", cur.display()));
                    }
                }
                if is_leaf {
                    verify_output_parent_leaf(&cur, label)?;
                } else {
                    #[cfg(unix)]
                    verify_ancestor_component(&cur, euid, label, false)?;
                    #[cfg(not(unix))]
                    verify_non_unix_dir(&cur, label)?;
                }
            }
            Err(e) => {
                return Err(format!("failed inspecting {label} {}: {e}", cur.display()));
            }
        }
    }
    verify_output_parent_leaf(&clean, label)
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Replaces `path` with `bytes` atomically: writes a sibling `<file>.tmp.<pid>.<seq>` created
/// `0o600` with `O_CREAT | O_EXCL`, syncs it, renames it over `path`, then syncs the parent
/// directory.
///
/// Refuses to replace a symlink or a non-regular file at `path`.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let base_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            io::Error::new(
                ErrorKind::InvalidInput,
                format!("invalid file path {}", path.display()),
            )
        })?;
    check_replaceable(path)?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = path.with_file_name(format!("{base_name}.tmp.{}.{seq}", std::process::id()));
    let written = (|| {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o600);
        let mut file = opts.open(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&tmp_path, path)
    })();
    if let Err(err) = written {
        let _ = fs::remove_file(&tmp_path);
        return Err(io::Error::new(
            err.kind(),
            format!("writing {}: {err}", path.display()),
        ));
    }
    #[cfg(unix)]
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty())
        && let Ok(dir) = File::open(parent)
    {
        let _ = dir.sync_all();
    }
    Ok(())
}

/// Ok when `path` is missing or a regular file; [`ErrorKind::InvalidInput`] when it is a
/// symlink or anything else, which [`write_atomic`] refuses to replace.
pub fn check_replaceable(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("refusing to replace symlink {}", path.display()),
        )),
        Ok(meta) if !meta.is_file() => Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("refusing to replace non-regular file {}", path.display()),
        )),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Reads all of the regular file at `path`, refusing anything over `max_bytes`.
///
/// Opens with `O_NONBLOCK` and checks the opened descriptor, so a FIFO, socket, device or
/// directory is refused ([`ErrorKind::InvalidInput`]) without blocking, and a file that is or
/// grows too large is refused ([`ErrorKind::InvalidData`]) without reading past `max_bytes + 1`.
pub fn read_bounded(path: &Path, max_bytes: u64) -> io::Result<Vec<u8>> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    opts.custom_flags(libc::O_NONBLOCK);
    let file = opts.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("{} is not a regular file", path.display()),
        ));
    }
    let too_big = || {
        io::Error::new(
            ErrorKind::InvalidData,
            format!("{} exceeds {max_bytes} bytes", path.display()),
        )
    };
    if meta.len() > max_bytes {
        return Err(too_big());
    }
    let mut buf = Vec::with_capacity(meta.len() as usize);
    file.take(max_bytes + 1).read_to_end(&mut buf)?;
    if buf.len() as u64 > max_bytes {
        return Err(too_big());
    }
    Ok(buf)
}

/// Best-effort sweep of stale atomic-write `<file>.tmp.*` siblings older than `max_age`.
pub fn sweep_stale_tmp_files(path: &Path, max_age: Duration) {
    let (Some(parent), Some(base_name)) = (
        path.parent().filter(|p| !p.as_os_str().is_empty()),
        path.file_name().and_then(|n| n.to_str()),
    ) else {
        return;
    };
    let prefix = format!("{base_name}.tmp.");
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    let now = SystemTime::now();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.starts_with(&prefix) {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_file()
            && meta
                .modified()
                .ok()
                .and_then(|m| now.duration_since(m).ok())
                .is_some_and(|age| age >= max_age)
        {
            let _ = fs::remove_file(entry.path());
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    static SEQ: AtomicU64 = AtomicU64::new(0);

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "rmux-ipc-dir-{tag}-{}-{}",
                std::process::id(),
                SEQ.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).expect("create scratch");
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
            Self(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn socket_path_len_accepts_short_and_rejects_over_limit() {
        assert!(check_socket_path_len(Path::new("/tmp/a.sock")).is_ok());
        let too_long = PathBuf::from(format!("/{}", "a".repeat(max_socket_path_len())));
        let err = check_socket_path_len(&too_long).expect_err("over sun_path limit");
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
    }

    #[test]
    fn check_socket_dir_rejects_missing_symlink_permissive_and_wrong_uid() {
        let scratch = Scratch::new("sockdir");
        let uid = current_euid();

        let missing = scratch.0.join("absent");
        assert_eq!(
            check_socket_dir(&missing, uid).expect_err("missing").kind(),
            ErrorKind::NotFound
        );

        let good = scratch.0.join("good");
        ensure_socket_dir(&good, uid).expect("ensure good");
        check_socket_dir(&good, uid).expect("check good");
        assert_eq!(
            fs::symlink_metadata(&good).unwrap().permissions().mode() & 0o777,
            0o700
        );

        let wrong_uid = if uid == u32::MAX { 0 } else { uid + 1 };
        assert_eq!(
            check_socket_dir(&good, wrong_uid)
                .expect_err("wrong uid")
                .kind(),
            ErrorKind::PermissionDenied
        );

        let link = scratch.0.join("link");
        symlink(&good, &link).expect("symlink");
        assert_eq!(
            check_socket_dir(&link, uid).expect_err("symlink").kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            ensure_socket_dir(&link, uid)
                .expect_err("ensure symlink")
                .kind(),
            ErrorKind::PermissionDenied
        );

        let loose = scratch.0.join("loose");
        fs::create_dir(&loose).expect("mkdir loose");
        fs::set_permissions(&loose, fs::Permissions::from_mode(0o750)).expect("chmod 0750");
        assert_eq!(
            check_socket_dir(&loose, uid).expect_err("0750").kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            ensure_socket_dir(&loose, uid)
                .expect_err("ensure must refuse 0750")
                .kind(),
            ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn write_atomic_and_read_bounded_enforce_safety() {
        let scratch = Scratch::new("atomic");
        let path = scratch.0.join("state.json");

        write_atomic(&path, b"one").expect("first write");
        write_atomic(&path, b"two").expect("second write replaces");
        assert_eq!(read_bounded(&path, 16).unwrap(), b"two");
        assert_eq!(
            read_bounded(&path, 2).expect_err("oversize").kind(),
            ErrorKind::InvalidData
        );

        let link = scratch.0.join("link.json");
        symlink(&path, &link).expect("symlink");
        assert_eq!(
            write_atomic(&link, b"three").expect_err("symlink").kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(read_bounded(&link, 16).unwrap(), b"two");
    }
}
