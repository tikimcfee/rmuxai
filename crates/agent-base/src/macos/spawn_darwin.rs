use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::ptr;

use libc::{c_char, c_int, pid_t, posix_spawn_file_actions_t, posix_spawnattr_t};

use crate::gostd::os::Errno;

unsafe extern "C" {
    // Private libSystem call, available since macOS 10.14 and used by
    // Chromium and iTerm2 for the same purpose: the spawned process becomes
    // its own responsible process.
    fn responsibility_spawnattrs_setdisclaim(
        attrs: *mut posix_spawnattr_t,
        disclaim: c_int,
    ) -> c_int;
}

/// Whether spawn_disclaimed works in this build.
pub const SUPPORTED: bool = true;

/// Starts `path` with `argv` and `env` as its own responsible process and
/// returns its pid. Never inherits the caller's stdio or extra file
/// descriptors: stdin, stdout, and stderr are redirected to `/dev/null`
/// (see [`spawn_disclaimed_to`] to direct stdout/stderr to a log file).
pub fn spawn_disclaimed<A: AsRef<str>, E: AsRef<str>>(
    path: &str,
    argv: &[A],
    env: &[E],
) -> anyhow::Result<i32> {
    spawn_disclaimed_to(path, argv, env, None)
}

/// Starts `path` with `argv` and `env` as its own responsible process with
/// detached stdio: stdin from `/dev/null`, stdout and stderr appended to
/// `log_path` (mode 0600) or `/dev/null` when `None`, and every other file
/// descriptor closed on exec (`POSIX_SPAWN_CLOEXEC_DEFAULT`).
pub fn spawn_disclaimed_to<A: AsRef<str>, E: AsRef<str>>(
    path: &str,
    argv: &[A],
    env: &[E],
    log_path: Option<&Path>,
) -> anyhow::Result<i32> {
    // Go's C.CString cuts a string at a NUL; do the same.
    let cstr = |s: &str| CString::new(s.split('\0').next().unwrap_or("")).unwrap_or_default();
    let c_path = cstr(path);
    let c_argv: Vec<CString> = argv.iter().map(|s| cstr(s.as_ref())).collect();
    let c_env: Vec<CString> = env.iter().map(|s| cstr(s.as_ref())).collect();
    let c_devnull = CString::new("/dev/null").expect("/dev/null contains no NUL");
    let c_log = log_path.and_then(|p| CString::new(p.as_os_str().as_bytes()).ok());
    // NULL-terminated arrays of pointers into the CStrings above, which
    // outlive the call.
    let mut argv_ptrs: Vec<*mut c_char> =
        c_argv.iter().map(|s| s.as_ptr() as *mut c_char).collect();
    argv_ptrs.push(ptr::null_mut());
    let mut env_ptrs: Vec<*mut c_char> = c_env.iter().map(|s| s.as_ptr() as *mut c_char).collect();
    env_ptrs.push(ptr::null_mut());

    let mut pid: pid_t = 0;
    // SAFETY: attr and actions are initialized before any other use and
    // destroyed once; sigsets are initialized by sigemptyset; every pointer
    // passed lives until the call returns.
    let r = unsafe {
        spawn(
            &mut pid,
            c_path.as_ptr(),
            argv_ptrs.as_ptr(),
            env_ptrs.as_ptr(),
            c_devnull.as_ptr(),
            c_log.as_ref().map_or(ptr::null(), |c| c.as_ptr()),
        )
    };
    if r != 0 {
        return Err(anyhow::Error::new(Errno::from_raw(r)).context(format!("spawning {path}")));
    }
    Ok(pid)
}

unsafe fn spawn(
    pid: *mut pid_t,
    path: *const c_char,
    argv: *const *mut c_char,
    envp: *const *mut c_char,
    devnull: *const c_char,
    log_path: *const c_char,
) -> c_int {
    unsafe {
        let mut attr: posix_spawnattr_t = std::mem::zeroed();
        let r = libc::posix_spawnattr_init(&mut attr);
        if r != 0 {
            return r;
        }
        let mut actions: posix_spawn_file_actions_t = std::mem::zeroed();
        let r = libc::posix_spawn_file_actions_init(&mut actions);
        if r != 0 {
            libc::posix_spawnattr_destroy(&mut attr);
            return r;
        }

        // Redirect stdin to /dev/null and stdout/stderr to log_path (or
        // /dev/null) so the spawned daemon never inherits or holds the
        // caller's stdio pipes open.
        let (out_path, out_flags, out_mode): (*const c_char, c_int, libc::mode_t) =
            if log_path.is_null() {
                (devnull, libc::O_WRONLY, 0)
            } else {
                (
                    log_path,
                    libc::O_WRONLY | libc::O_CREAT | libc::O_APPEND,
                    0o600,
                )
            };
        let mut r = libc::posix_spawn_file_actions_addopen(
            &mut actions,
            libc::STDIN_FILENO,
            devnull,
            libc::O_RDONLY,
            0,
        );
        if r == 0 {
            r = libc::posix_spawn_file_actions_addopen(
                &mut actions,
                libc::STDOUT_FILENO,
                out_path,
                out_flags,
                out_mode,
            );
        }
        if r == 0 {
            r = libc::posix_spawn_file_actions_addopen(
                &mut actions,
                libc::STDERR_FILENO,
                out_path,
                out_flags,
                out_mode,
            );
        }

        // The child inherits the calling thread's signal mask and any ignored
        // signals; start it with neither, as exec from a shell would. Also
        // close every non-stdio descriptor inherited from the caller
        // (`POSIX_SPAWN_CLOEXEC_DEFAULT` keeps fds created by `actions`).
        if r == 0 {
            let mut none: libc::sigset_t = std::mem::zeroed();
            let mut defaults: libc::sigset_t = std::mem::zeroed();
            libc::sigemptyset(&mut none);
            libc::sigemptyset(&mut defaults);
            for sig in [
                libc::SIGHUP,
                libc::SIGINT,
                libc::SIGQUIT,
                libc::SIGTERM,
                libc::SIGPIPE,
            ] {
                libc::sigaddset(&mut defaults, sig);
            }
            libc::posix_spawnattr_setsigmask(&mut attr, &none);
            libc::posix_spawnattr_setsigdefault(&mut attr, &defaults);
            r = libc::posix_spawnattr_setflags(
                &mut attr,
                (libc::POSIX_SPAWN_SETSIGMASK
                    | libc::POSIX_SPAWN_SETSIGDEF
                    | libc::POSIX_SPAWN_CLOEXEC_DEFAULT) as libc::c_short,
            );
        }
        if r == 0 {
            r = responsibility_spawnattrs_setdisclaim(&mut attr, 1);
        }
        if r == 0 {
            r = libc::posix_spawn(pid, path, &actions, &attr, argv, envp);
        }
        libc::posix_spawn_file_actions_destroy(&mut actions);
        libc::posix_spawnattr_destroy(&mut attr);
        r
    }
}
