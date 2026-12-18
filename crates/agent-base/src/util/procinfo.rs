//! What the kernel says about another process: its executable, working directory, the
//! environment it was exec'd with, its parent and start time, and its uids. Linux reads
//! `/proc/<pid>/…`; macOS has no `/proc` and asks `proc_pidpath`, `proc_pidinfo`
//! (`PROC_PIDTBSDINFO`, `PROC_PIDVNODEPATHINFO`) and `sysctl(KERN_PROCARGS2)`. Each answers None
//! for a process that is gone or can't be read.

use std::path::PathBuf;

#[cfg(target_os = "macos")]
use super::ProcArgs;

/// The file `pid` runs (Linux: `/proc/<pid>/exe`, which ends in " (deleted)" when the file was
/// replaced since; macOS: `proc_pidpath`).
#[cfg(target_os = "linux")]
pub fn proc_exe(pid: i32) -> Option<PathBuf> {
    std::fs::read_link(format!("/proc/{pid}/exe")).ok()
}

/// The directory `pid` runs in.
#[cfg(target_os = "linux")]
pub fn proc_cwd(pid: i32) -> Option<PathBuf> {
    std::fs::read_link(format!("/proc/{pid}/cwd")).ok()
}

/// The value of `key` in the environment `pid` was exec'd with.
#[cfg(target_os = "linux")]
pub fn proc_env(pid: i32, key: &str) -> Option<String> {
    let data = std::fs::read(format!("/proc/{pid}/environ")).ok()?;
    env_value(data.split(|&b| b == 0), key)
}

/// All `NAME=value` environment entries `pid` was exec'd with, decoding
/// non-UTF-8 values lossily (matching `OsStr::to_string_lossy`) so invalid
/// bytes in a variable's value never make the variable look unset.
///
/// Returns `Err` when `/proc/<pid>/environ` cannot be read (exited process or
/// permission denied), distinguishing unreadable from unset.
#[cfg(target_os = "linux")]
pub fn proc_environ(pid: i32) -> Result<Vec<(String, String)>, String> {
    let data = std::fs::read(format!("/proc/{pid}/environ"))
        .map_err(|e| format!("reading /proc/{pid}/environ: {e}"))?;
    Ok(parse_environ_entries(data.split(|&b| b == 0)))
}

/// `pid`'s parent and its start time, a number that differs between two processes that held
/// the same pid (Linux: clock ticks after boot, from `/proc/<pid>/stat`).
#[cfg(target_os = "linux")]
pub fn proc_stat(pid: i32) -> Option<(i32, u64)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The command, in parentheses, may hold spaces and parentheses itself.
    let rest = &stat[stat.rfind(')')? + 1..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    Some((f.get(1)?.parse().ok()?, f.get(19)?.parse().ok()?))
}

/// `pid`'s uids: real, effective, saved (and, on Linux, filesystem).
#[cfg(target_os = "linux")]
pub fn proc_uids(pid: i32) -> Option<Vec<u32>> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = status.lines().find_map(|l| l.strip_prefix("Uid:"))?;
    line.split_whitespace().map(|u| u.parse().ok()).collect()
}

/// The files `pid` holds open, by path (Linux: `/proc/<pid>/fd`).
#[cfg(target_os = "linux")]
pub fn proc_open_files(pid: i32) -> Option<Vec<PathBuf>> {
    let fds = std::fs::read_dir(format!("/proc/{pid}/fd")).ok()?;
    Some(
        fds.flatten()
            .filter_map(|fd| std::fs::read_link(fd.path()).ok())
            .collect(),
    )
}

#[cfg(target_os = "macos")]
pub fn proc_exe(pid: i32) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    let mut buf = vec![0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    // SAFETY: proc_pidpath writes at most the buffer's size into a buffer we own.
    let n = unsafe { libc::proc_pidpath(pid, buf.as_mut_ptr().cast(), buf.len() as u32) };
    if n <= 0 {
        return None;
    }
    Some(PathBuf::from(std::ffi::OsStr::from_bytes(
        &buf[..n as usize],
    )))
}

#[cfg(target_os = "macos")]
pub fn proc_cwd(pid: i32) -> Option<PathBuf> {
    // SAFETY: an all-zero proc_vnodepathinfo is a valid value of that plain C struct.
    let mut vpi: libc::proc_vnodepathinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_vnodepathinfo>() as libc::c_int;
    // SAFETY: proc_pidinfo fills at most `size` bytes of the struct we own.
    let n = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDVNODEPATHINFO,
            0,
            (&raw mut vpi).cast(),
            size,
        )
    };
    if n != size {
        return None;
    }
    // libc declares the MAXPATHLEN path as 32 rows of 32.
    c_path(vpi.pvi_cdir.vip_path.as_flattened())
}

#[cfg(target_os = "macos")]
pub fn proc_env(pid: i32, key: &str) -> Option<String> {
    let (_, env) = procargs(pid)?;
    env_value(env.iter().map(|s| s.as_bytes()), key)
}

/// All `NAME=value` environment entries `pid` was exec'd with, read via
/// `sysctl(KERN_PROCARGS2)` (non-UTF-8 bytes decoded lossily).
///
/// Returns `Err` when `KERN_PROCARGS2` fails (exited process or permission
/// denied), distinguishing unreadable from unset. Note that macOS withholds
/// the environment of Apple platform binaries even when `KERN_PROCARGS2`
/// succeeds; non-Apple binaries (`agent`, `g3d`, `agy`, `claude`) expose
/// their full environment.
#[cfg(target_os = "macos")]
pub fn proc_environ(pid: i32) -> Result<Vec<(String, String)>, String> {
    let (_, env) = procargs(pid)
        .ok_or_else(|| format!("reading process {pid} environment via KERN_PROCARGS2"))?;
    Ok(parse_environ_entries(env.iter().map(|s| s.as_bytes())))
}

/// macOS: command-line arguments via `sysctl(KERN_PROCARGS2)` (zero `ps`
/// subprocesses or polling), distinguishing an exited or zombie process
/// (`Gone`) from a live process whose arguments could not be read
/// (`Unreadable`).
#[cfg(target_os = "macos")]
pub fn proc_args_state(pid: i32) -> ProcArgs {
    if pid <= 0 {
        return ProcArgs::Gone;
    }
    match procargs(pid) {
        Some((argv, _)) if !argv.is_empty() => ProcArgs::Args(argv),
        _ => {
            // Darwin `SZOMB == 5` (`<sys/proc.h>`): exited and awaiting reap;
            // `KERN_PROCARGS2` returns EINVAL for zombies.
            const DARWIN_SZOMB: u32 = 5;
            if let Some(b) = bsdinfo(pid) {
                if b.pbi_status == DARWIN_SZOMB {
                    return ProcArgs::Gone;
                }
                return ProcArgs::Unreadable;
            }
            // `bsdinfo` failed: check `kill(pid, 0)` after it so a process
            // that exited just before `bsdinfo` reads as `Gone` (ESRCH)
            // rather than `Unreadable`.
            // SAFETY: `kill(pid, 0)` only checks process existence.
            if unsafe { libc::kill(pid, 0) } != 0
                && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
            {
                return ProcArgs::Gone;
            }
            ProcArgs::Unreadable
        }
    }
}

/// A process's command line as its words, or None if it can't be read.
#[cfg(target_os = "macos")]
pub fn proc_args(pid: i32) -> Option<Vec<String>> {
    match proc_args_state(pid) {
        ProcArgs::Args(args) => Some(args),
        ProcArgs::Gone | ProcArgs::Unreadable => None,
    }
}

/// macOS: the start time in microseconds since the epoch, from `PROC_PIDTBSDINFO`.
#[cfg(target_os = "macos")]
pub fn proc_stat(pid: i32) -> Option<(i32, u64)> {
    let bsd = bsdinfo(pid)?;
    Some((
        bsd.pbi_ppid as i32,
        bsd.pbi_start_tvsec * 1_000_000 + bsd.pbi_start_tvusec,
    ))
}

#[cfg(target_os = "macos")]
pub fn proc_uids(pid: i32) -> Option<Vec<u32>> {
    let bsd = bsdinfo(pid)?;
    Some(vec![bsd.pbi_ruid, bsd.pbi_uid, bsd.pbi_svuid])
}

/// macOS: `lsof`, since libc names no struct for a descriptor's path (`proc_pidfdinfo`'s
/// `PROC_PIDFDVNODEPATHINFO`). None when lsof can't be run.
#[cfg(target_os = "macos")]
pub fn proc_open_files(pid: i32) -> Option<Vec<PathBuf>> {
    let out = std::process::Command::new("lsof")
        .args([
            "-n",
            "-P",
            "-a",
            "-p",
            &pid.to_string(),
            "-d",
            "0-9999",
            "-Fn",
        ])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    // lsof exits 1 when it found nothing to list, which is an answer too.
    Some(
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(|l| l.strip_prefix('n'))
            .filter(|p| p.starts_with('/'))
            .map(PathBuf::from)
            .collect(),
    )
}

#[cfg(target_os = "macos")]
fn bsdinfo(pid: i32) -> Option<libc::proc_bsdinfo> {
    // SAFETY: an all-zero proc_bsdinfo is a valid value of that plain C struct.
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    // SAFETY: proc_pidinfo fills at most `size` bytes of the struct we own.
    let n =
        unsafe { libc::proc_pidinfo(pid, libc::PROC_PIDTBSDINFO, 0, (&raw mut info).cast(), size) };
    (n == size).then_some(info)
}

#[cfg(target_os = "macos")]
fn c_path(p: &[libc::c_char]) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    // SAFETY: a c_char array viewed as bytes of the same length.
    let bytes = unsafe { std::slice::from_raw_parts(p.as_ptr().cast::<u8>(), p.len()) };
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    (end > 0).then(|| PathBuf::from(std::ffi::OsStr::from_bytes(&bytes[..end])))
}

/// `KERN_PROCARGS2`: `int argc`, the exec path, NUL padding, `argc` argv strings, the
/// environment's strings, then the kernel's "apple" strings for dyld (`ptr_munge=`,
/// `executable_file=`, …, APPLE_KEYS), with an empty string between the last two (in every
/// process read so far). So the environment ends at an empty string, or, failing one, at the
/// first apple key. macOS withholds the environment of Apple's platform binaries from other
/// processes.
#[cfg(target_os = "macos")]
fn procargs(pid: i32) -> Option<(Vec<String>, Vec<String>)> {
    if pid <= 0 {
        return None;
    }
    let mut max: libc::c_int = 0;
    let mut len = std::mem::size_of::<libc::c_int>();
    let mut mib = [libc::CTL_KERN, libc::KERN_ARGMAX];
    // SAFETY: sysctl reading an int into one we own.
    let r = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            2,
            (&raw mut max).cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if r != 0 || max <= 0 {
        return None;
    }
    let mut buf = vec![0u8; max as usize];
    let mut len = buf.len();
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid];
    // SAFETY: sysctl writing at most `len` bytes into `buf`.
    let r = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            3,
            buf.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if r != 0 || len < 4 {
        return None;
    }
    buf.truncate(len);
    let argc = i32::from_ne_bytes(buf[..4].try_into().ok()?);
    if argc <= 0 {
        return None;
    }
    let argc = argc as usize;
    let rest = &buf[4..];
    let path_end = rest.iter().position(|&b| b == 0)?;
    let mut at = path_end + rest[path_end..].iter().position(|&b| b != 0)?;
    let mut next = || -> Option<String> {
        if at >= rest.len() {
            return None;
        }
        let end = at
            + rest[at..]
                .iter()
                .position(|&b| b == 0)
                .unwrap_or(rest.len() - at);
        let s = String::from_utf8_lossy(&rest[at..end]).into_owned();
        at = end + 1;
        Some(s)
    };
    let argv: Vec<String> = (0..argc).map_while(|_| next()).collect();
    if argv.len() < argc {
        return None;
    }
    let apple = |s: &str| APPLE_KEYS.iter().any(|k| s.starts_with(k));
    let env: Vec<String> =
        std::iter::from_fn(|| next().filter(|s| !s.is_empty() && !apple(s))).collect();
    Some((argv, env))
}

/// The strings XNU puts after a process's environment for dyld (its "apple" strings, set in
/// exec_add_apple_strings). The environment ends at the empty string that follows it; where
/// there is none, it ends at the first of these. Only these: a real environment holds
/// lowercase names of its own ("_", http_proxy, npm_config_*). A key a later macOS adds reads
/// as one extra variable, which costs nothing; a real variable is never dropped.
#[cfg(target_os = "macos")]
const APPLE_KEYS: &[&str] = &[
    "executable_path=",
    "ptr_munge=",
    "main_stack=",
    "executable_file=",
    "dyld_file=",
    "executable_cdhash=",
    "executable_boothash=",
    "arm64e_abi=",
    "th_port=",
    "stack_guard=",
    "malloc_entropy=",
    "pfz=",
    "dyld_flags=",
    "security_config=",
];

/// The value of `key` among `NAME=value` entries.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn env_value<'a>(entries: impl Iterator<Item = &'a [u8]>, key: &str) -> Option<String> {
    entries
        .filter_map(|kv| std::str::from_utf8(kv).ok())
        .find_map(|kv| {
            kv.strip_prefix(key)
                .and_then(|r| r.strip_prefix('='))
                .map(String::from)
        })
}

/// Splits raw `NAME=value` byte slices on the first `=`, keeping valid UTF-8
/// keys and decoding values lossily so non-UTF-8 bytes never drop a set
/// variable.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn parse_environ_entries<'a>(entries: impl Iterator<Item = &'a [u8]>) -> Vec<(String, String)> {
    entries
        .filter_map(|entry| {
            let eq = entry.iter().position(|&b| b == b'=')?;
            let key = std::str::from_utf8(&entry[..eq]).ok()?;
            let val = String::from_utf8_lossy(&entry[eq + 1..]).into_owned();
            Some((key.to_string(), val))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn this_process_reads_back() {
        let me = std::process::id() as i32;
        let exe = proc_exe(me).expect("exe");
        assert_eq!(
            std::fs::canonicalize(&exe).unwrap(),
            std::fs::canonicalize(std::env::current_exe().unwrap()).unwrap()
        );
        assert_eq!(
            std::fs::canonicalize(proc_cwd(me).expect("cwd")).unwrap(),
            std::fs::canonicalize(std::env::current_dir().unwrap()).unwrap()
        );
        let (ppid, start) = proc_stat(me).expect("stat");
        assert_eq!(ppid, std::os::unix::process::parent_id() as i32);
        assert!(start > 0);
        assert_eq!(
            proc_stat(me).map(|(_, s)| s),
            Some(start),
            "the start time is stable"
        );
        let euid = unsafe { libc::geteuid() };
        assert!(proc_uids(me).expect("uids").contains(&euid));
        assert_eq!(proc_env(me, "PATH"), std::env::var("PATH").ok());
        assert_eq!(proc_env(me, "NO_SUCH_VARIABLE_HERE"), None);
        let env_entries = proc_environ(me).expect("proc_environ(me)");
        assert!(
            env_entries
                .iter()
                .any(|(k, v)| k == "PATH" && Some(v) == std::env::var("PATH").ok().as_ref()),
            "PATH missing from proc_environ(me)"
        );
        assert!(proc_environ(i32::MAX).is_err());
        let want_args: Vec<String> = std::env::args().collect();
        assert_eq!(super::super::proc_args(me), Some(want_args.clone()));
        assert_eq!(
            super::super::proc_args_state(me),
            super::super::ProcArgs::Args(want_args)
        );
        assert_eq!(super::super::proc_args(-1), None);
        assert_eq!(
            super::super::proc_args_state(-1),
            super::super::ProcArgs::Gone
        );
    }

    #[test]
    fn an_open_file_is_listed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("held.lock");
        let _f = std::fs::File::create(&path).unwrap();
        let open = proc_open_files(std::process::id() as i32).expect("open files");
        let want = std::fs::canonicalize(&path).unwrap();
        assert!(
            open.iter()
                .any(|p| std::fs::canonicalize(p).is_ok_and(|p| p == want)),
            "{want:?} not among {open:?}"
        );
    }

    /// What a_real_environment_reads_back_whole runs: this test binary, holding still so its
    /// environment can be read from outside (an Apple platform binary would hide it).
    #[test]
    #[ignore = "helper subprocess invoked by a_real_environment_reads_back_whole"]
    fn holds_still_to_be_read() {
        if std::env::var_os("PROCINFO_HOLD").is_some() {
            std::thread::sleep(std::time::Duration::from_secs(30));
        }
    }

    /// An environment is read whole, whatever its names: real ones hold lowercase names ("_",
    /// a shell's last argument; http_proxy; npm_config_*) before the ones asked for, in the
    /// order exec was given them.
    #[test]
    fn a_real_environment_reads_back_whole() {
        let env = [
            ("_", "/usr/bin/env"),
            ("a_lower", "1"),
            ("http_proxy", "http://proxy.invalid:3128"),
            ("npm_config_x", "y"),
            ("PROCINFO_HOLD", "1"),
            ("AGENT_NAME", "demo"),
            ("G3D_TERMD_SOCKET", "/tmp/termd-x.sock"),
        ];
        let exe = std::env::current_exe().unwrap();
        let mut child = std::process::Command::new("/usr/bin/env")
            .arg("-i")
            .args(env.iter().map(|(k, v)| format!("{k}={v}")))
            .arg(&exe)
            .args([
                "--exact",
                "util::procinfo::tests::holds_still_to_be_read",
                "--ignored",
                "--test-threads=1",
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let pid = child.id() as i32;
        // Until env has exec'd this binary and its environment is in place: Linux points
        // /proc/<pid>/exe at the new binary (begin_new_exec) before load_elf_binary has laid
        // out the new stack, and a read in between finds an empty environ. On the old macOS
        // parser PROCINFO_HOLD (after "_") never reads, so this times out there.
        let want = std::fs::canonicalize(&exe).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while proc_exe(pid).and_then(|e| std::fs::canonicalize(e).ok()) != Some(want.clone())
            || proc_env(pid, "PROCINFO_HOLD").as_deref() != Some("1")
        {
            if std::time::Instant::now() >= deadline {
                let got: Vec<(&str, Option<String>)> =
                    env.iter().map(|(k, _)| (*k, proc_env(pid, k))).collect();
                let ran = proc_exe(pid);
                let _ = child.kill();
                let _ = child.wait();
                panic!("the child's environment never read back (it runs {ran:?}): {got:?}");
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let got: Vec<(&str, Option<String>)> =
            env.iter().map(|(k, _)| (*k, proc_env(pid, k))).collect();
        let _ = child.kill();
        let _ = child.wait();
        for ((k, v), (_, g)) in env.iter().zip(&got) {
            assert_eq!(
                g.as_deref(),
                Some(*v),
                "{k} read back as {g:?}; all: {got:?}"
            );
        }
    }

    #[test]
    fn parse_environ_entries_preserves_non_utf8_and_whitespace() {
        let raw: &[&[u8]] = &[
            b"ANTIGRAVITY_AGENT=\xff",
            b"CLAUDECODE=   ",
            b"FOO=a=b",
            b"EMPTY=",
            b"MALFORMED_NO_EQUALS",
            b"\xff=badkey",
        ];
        let parsed = parse_environ_entries(raw.iter().copied());
        assert_eq!(
            parsed,
            vec![
                ("ANTIGRAVITY_AGENT".into(), "\u{fffd}".into()),
                ("CLAUDECODE".into(), "   ".into()),
                ("FOO".into(), "a=b".into()),
                ("EMPTY".into(), "".into()),
            ]
        );
    }

    #[test]
    fn a_gone_process_is_none() {
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let pid = child.id() as i32;
        child.wait().unwrap();
        assert_eq!(proc_stat(pid), None);
        assert_eq!(proc_exe(pid), None);
        assert_eq!(super::super::proc_args(pid), None);
        assert_eq!(
            super::super::proc_args_state(pid),
            super::super::ProcArgs::Gone
        );
    }
}
