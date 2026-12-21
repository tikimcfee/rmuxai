//! Host-wide shared run slots (`agent run --slot NAME`) backed by blocking
//! `flock(2)` on `<data dir>/run-slots/<name>-<i>.lock` (`1..=N`, `N` from
//! config `run.slots.<name>`).
//!
//! No polling, no timers, no extra threads:
//! - Non-blocking sweep `1..=N` with `LOCK_EX | LOCK_NB` takes the first free
//!   slot immediately.
//! - When all `N` slots are busy, picks the slot with the earliest holder
//!   `started_at` (tie-breaker `1 + (pid % N)`), prints who holds it, and
//!   blocks on a single `flock(fd, LOCK_EX)`.
//! - Every lock file is opened with `O_CLOEXEC`, so neither the job script nor
//!   any detached child it spawns can inherit the lock fd. Releasing the lock
//!   truncates the file in place (never unlinking it, which would break `flock`
//!   inode identity); the kernel releases `flock` automatically on exit or
//!   `SIGKILL`.
//! - Lowering `run.slots.<name>` in `<data dir>/config.json` while higher-index
//!   lock files are held lets active holders drain harmlessly; new acquisitions
//!   only probe `1..=N` for the new `N`, and unused higher lock files remain
//!   harmlessly on disk.
//! - Held slot names are exported in `AGENT_RUN_SLOTS` (comma-separated); a
//!   nested invocation requesting a slot already in `AGENT_RUN_SLOTS` fails
//!   fast instead of self-deadlocking.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use agent_base::config::{run_slots_dir, validate_run_slot_entry};
use agent_base::gostd::filepath;

/// Environment variable carrying comma-separated slot names held by ancestor
/// `agent run --slot` invocations, used to fail fast on re-entrant acquisition.
pub const RUN_SLOTS_ENV: &str = "AGENT_RUN_SLOTS";

/// Fails fast if `name` is already listed in an inherited `AGENT_RUN_SLOTS`
/// value, preventing a slotted job from deadlocking on its own slot.
pub fn check_reentrant_slot(name: &str, env_val: Option<&str>) -> Result<()> {
    let Some(raw) = env_val else {
        return Ok(());
    };
    if raw.split(',').map(str::trim).any(|held| held == name) {
        bail!(
            "refusing re-entrant run slot {:?}: already held in this process tree ({RUN_SLOTS_ENV}={raw}) — acquiring it again would deadlock",
            name
        );
    }
    Ok(())
}

/// Appends `name` to an inherited `AGENT_RUN_SLOTS` value (preserving any outer
/// slots, omitting empty entries and duplicates).
pub fn append_slot_env(env_val: Option<&str>, name: &str) -> String {
    let mut slots: Vec<&str> = env_val
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if !slots.contains(&name) {
        slots.push(name);
    }
    slots.join(",")
}

/// Slot selection passed into [`super::StartOptions`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotRequest {
    /// Slot name from `config.run.slots` (e.g. `"heavy"`).
    pub name: String,
    /// Configured concurrency limit `N` (`1..=64`).
    pub count: usize,
}

/// Holder metadata stored inside an active `<name>-<i>.lock` file while
/// `LOCK_EX` is held, so a blocked waiter can report who it waits behind.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotHolder {
    pub pid: i64,
    pub by: String,
    pub script: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<i64>,
    /// RFC3339 UTC timestamp (nanosecond precision) when this holder acquired the slot.
    pub started_at: String,
}

/// Returns the lock file path for slot `name` index `index` (`1..=N`):
/// `<data dir>/run-slots/<name>-<index>.lock`.
pub fn slot_lock_path(data_dir: &str, name: &str, index: usize) -> PathBuf {
    PathBuf::from(filepath::join(&[
        run_slots_dir(data_dir).as_str(),
        &format!("{name}-{index}.lock"),
    ]))
}

/// RAII guard holding one `flock(LOCK_EX)` slot until dropped.
pub struct SlotGuard {
    file: File,
    name: String,
    index: usize,
    count: usize,
    waited: bool,
    holder: SlotHolder,
}

impl SlotGuard {
    /// Acquires one of `req.count` slots for `req.name` under `<data dir>/run-slots/`,
    /// printing waiting/acquired notices to stderr when all slots are busy.
    /// `inherited` is the enclosing run's `AGENT_RUN_SLOTS` as the caller read it
    /// (the CLI passes its own environment; tests pass what they mean to test).
    pub fn acquire(
        data_dir: &str,
        req: &SlotRequest,
        inherited: Option<&str>,
        by: &str,
        script: &str,
        quiet: bool,
    ) -> Result<Self> {
        let mut stderr = std::io::stderr();
        Self::acquire_with_writer(data_dir, req, inherited, by, script, quiet, &mut stderr)
    }

    /// Like [`Self::acquire`], writing waiting/acquired notices to `out`.
    pub fn acquire_with_writer(
        data_dir: &str,
        req: &SlotRequest,
        inherited: Option<&str>,
        by: &str,
        script: &str,
        quiet: bool,
        out: &mut dyn Write,
    ) -> Result<Self> {
        validate_run_slot_entry(&req.name, req.count)?;
        check_reentrant_slot(&req.name, inherited)?;
        ensure_slots_dir(data_dir)?;

        let mut holder = SlotHolder {
            pid: std::process::id() as i64,
            by: by.to_string(),
            script: script.to_string(),
            job_id: None,
            started_at: now_utc_rfc3339(),
        };

        let mut busy: Vec<(usize, File, Option<SlotHolder>)> = Vec::with_capacity(req.count);
        for idx in 1..=req.count {
            let path = slot_lock_path(data_dir, &req.name, idx);
            let mut file = open_lock_file(&path)?;
            if try_flock_ex(&file)
                .with_context(|| format!("locking slot file {}", path.display()))?
            {
                drop(busy);
                holder.started_at = now_utc_rfc3339();
                write_holder(&mut file, &holder);
                return Ok(Self {
                    file,
                    name: req.name.clone(),
                    index: idx,
                    count: req.count,
                    waited: false,
                    holder,
                });
            }
            let current = read_holder(&mut file);
            busy.push((idx, file, current));
        }

        // All N slots are busy: pick the slot with the earliest recorded
        // `started_at` (queuing on the oldest holder, acceptable for small N);
        // equal timestamps or missing metadata break ties with `pid % N` so
        // tied waiters spread across slots.
        let pick_pos = pick_wait_slot(&busy, std::process::id() as usize);
        let (idx, mut file, waiting_on) = busy.swap_remove(pick_pos);
        drop(busy);

        let _ = writeln!(
            out,
            "{}",
            format_waiting_line(&req.name, idx, req.count, waiting_on.as_ref())
        );
        let _ = out.flush();

        let path = slot_lock_path(data_dir, &req.name, idx);
        flock_ex_blocking(&file)
            .with_context(|| format!("waiting on slot file {}", path.display()))?;

        holder.started_at = now_utc_rfc3339();
        write_holder(&mut file, &holder);
        if !quiet {
            let _ = writeln!(
                out,
                "agent run: slot {} acquired (slot {idx}/{})",
                req.name, req.count
            );
            let _ = out.flush();
        }
        Ok(Self {
            file,
            name: req.name.clone(),
            index: idx,
            count: req.count,
            waited: true,
            holder,
        })
    }

    /// Updates the holder metadata in place with the assigned job ID once
    /// `store.create_job` has recorded the job.
    pub fn set_job_id(&mut self, job_id: i64) {
        self.holder.job_id = Some(job_id);
        write_holder(&mut self.file, &self.holder);
    }

    /// Slot name held by this guard.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// 1-based slot index held by this guard (`1..=count`).
    pub fn index(&self) -> usize {
        self.index
    }

    /// Configured concurrency cap for this slot.
    pub fn count(&self) -> usize {
        self.count
    }

    /// Whether acquiring this slot blocked behind another holder.
    pub fn waited(&self) -> bool {
        self.waited
    }

    /// Raw file descriptor of the held lock (for `O_CLOEXEC` inspection in tests).
    pub fn raw_fd(&self) -> std::os::fd::RawFd {
        self.file.as_raw_fd()
    }
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        // Clear holder metadata while we still own LOCK_EX; never unlink the
        // lock file, since unlinking breaks `flock` inode identity for waiters.
        let _ = self.file.set_len(0);
    }
}

fn ensure_slots_dir(data_dir: &str) -> Result<()> {
    let dir = run_slots_dir(data_dir);
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)
        .with_context(|| format!("creating run-slots directory {dir}"))?;
    let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700));
    Ok(())
}

fn open_lock_file(path: &PathBuf) -> Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_CLOEXEC)
        .open(path)
        .with_context(|| format!("opening slot lock file {}", path.display()))
}

fn try_flock_ex(file: &File) -> std::io::Result<bool> {
    loop {
        // SAFETY: `file` owns a valid open fd.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(true);
        }
        let err = std::io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::EINTR) => continue,
            Some(libc::EWOULDBLOCK) => return Ok(false),
            _ => return Err(err),
        }
    }
}

fn flock_ex_blocking(file: &File) -> std::io::Result<()> {
    loop {
        // SAFETY: `file` owns a valid open fd.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if rc == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        return Err(err);
    }
}

fn write_holder(file: &mut File, holder: &SlotHolder) {
    let Ok(mut line) = serde_json::to_string(holder) else {
        return;
    };
    line.push('\n');
    let _ = file.set_len(0);
    let _ = file.seek(SeekFrom::Start(0));
    let _ = file.write_all(line.as_bytes());
    let _ = file.flush();
}

fn read_holder(file: &mut File) -> Option<SlotHolder> {
    file.seek(SeekFrom::Start(0)).ok()?;
    let mut raw = String::new();
    // Bounded read: holder metadata is a single short JSON line.
    file.take(4096).read_to_string(&mut raw).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    serde_json::from_str::<SlotHolder>(trimmed).ok()
}

fn now_utc_rfc3339() -> String {
    let ts = jiff::Timestamp::now();
    format!(
        "{}.{:09}Z",
        ts.strftime("%Y-%m-%dT%H:%M:%S"),
        ts.subsec_nanosecond()
    )
}

fn sanitize_inline(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .trim()
        .to_string()
}

fn pick_wait_slot(busy: &[(usize, File, Option<SlotHolder>)], pid: usize) -> usize {
    debug_assert!(!busy.is_empty());
    let fallback = pid % busy.len();
    let mut best: Option<(usize, &str)> = None;
    // Rotate starting at `fallback` so ties spread across slots by `pid % N`.
    for offset in 0..busy.len() {
        let pos = (fallback + offset) % busy.len();
        if let Some(ref h) = busy[pos].2
            && !h.started_at.is_empty()
        {
            match best {
                None => best = Some((pos, h.started_at.as_str())),
                Some((_, cur_ts)) if h.started_at.as_str() < cur_ts => {
                    best = Some((pos, h.started_at.as_str()));
                }
                _ => {}
            }
        }
    }
    best.map_or(fallback, |(pos, _)| pos)
}

/// Formats the single waiting line printed to `stderr` before blocking on `flock`.
pub fn format_waiting_line(
    name: &str,
    index: usize,
    count: usize,
    holder: Option<&SlotHolder>,
) -> String {
    match holder {
        Some(h) => {
            let by = sanitize_inline(&h.by);
            let by = if by.is_empty() { "unknown" } else { &by };
            let script = sanitize_inline(&h.script);
            let job_part = h.job_id.map(|id| format!(", job {id}")).unwrap_or_default();
            if script.is_empty() {
                format!(
                    "agent run: slot {name} ({count}/{count} busy); waiting on slot {index}/{count} held by {by} (pid {}{job_part})",
                    h.pid
                )
            } else {
                format!(
                    "agent run: slot {name} ({count}/{count} busy); waiting on slot {index}/{count} held by {by} (pid {}{job_part}, {script})",
                    h.pid
                )
            }
        }
        None => {
            format!(
                "agent run: slot {name} ({count}/{count} busy); waiting on slot {index}/{count}"
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pick_wait_slot_prefers_earliest_holder_and_spreads_ties() {
        let dir = tempfile::tempdir().unwrap();
        let mk = |idx: usize, ts: Option<&str>| {
            let p = dir.path().join(format!("s-{idx}.lock"));
            let f = open_lock_file(&p).unwrap();
            let h = ts.map(|t| SlotHolder {
                pid: idx as i64,
                by: format!("agent-{idx}"),
                script: "check".into(),
                job_id: Some(idx as i64),
                started_at: t.into(),
            });
            (idx, f, h)
        };

        let busy = vec![
            mk(1, Some("2026-12-08T22:50:10.000000000Z")),
            mk(2, Some("2026-12-08T22:50:05.000000000Z")),
            mk(3, Some("2026-12-08T22:50:20.000000000Z")),
        ];
        assert_eq!(pick_wait_slot(&busy, 100), 1); // slot 2 is earliest
        assert_eq!(pick_wait_slot(&busy, 101), 1);

        // Missing metadata falls back to `pid % N`.
        let unknown = vec![mk(1, None), mk(2, None)];
        assert_eq!(pick_wait_slot(&unknown, 10), 0);
        assert_eq!(pick_wait_slot(&unknown, 11), 1);

        // Equal earliest timestamps spread across slots by `pid % N`.
        let tied = vec![
            mk(1, Some("2026-12-08T22:50:05.000000000Z")),
            mk(2, Some("2026-12-08T22:50:05.000000000Z")),
            mk(3, Some("2026-12-08T22:50:20.000000000Z")),
        ];
        assert_eq!(pick_wait_slot(&tied, 9), 0); // fallback 0 -> pos 0 wins tie
        assert_eq!(pick_wait_slot(&tied, 10), 1); // fallback 1 -> pos 1 wins tie
        assert_eq!(pick_wait_slot(&tied, 11), 0); // fallback 2 (later) -> wraps to pos 0
    }

    #[test]
    fn reentrant_slot_env_detects_nested_slot_and_appends_cleanly() {
        assert!(check_reentrant_slot("heavy", None).is_ok());
        assert!(check_reentrant_slot("heavy", Some("")).is_ok());
        assert!(check_reentrant_slot("heavy", Some("gpu,io")).is_ok());
        let err = check_reentrant_slot("heavy", Some("gpu, heavy ,io"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("re-entrant run slot \"heavy\"") && err.contains("AGENT_RUN_SLOTS"),
            "unexpected err: {err}"
        );

        assert_eq!(append_slot_env(None, "heavy"), "heavy");
        assert_eq!(append_slot_env(Some(""), "heavy"), "heavy");
        assert_eq!(append_slot_env(Some("gpu"), "heavy"), "gpu,heavy");
        assert_eq!(append_slot_env(Some("gpu, heavy "), "heavy"), "gpu,heavy");
    }

    #[test]
    fn format_waiting_line_includes_holder_and_sanitizes_control_chars() {
        let h = SlotHolder {
            pid: 4242,
            by: "lead\nforged".into(),
            script: "rmuxai-check".into(),
            job_id: Some(99),
            started_at: "2026-12-08T22:50:00Z".into(),
        };
        let line = format_waiting_line("heavy", 1, 2, Some(&h));
        assert_eq!(
            line,
            "agent run: slot heavy (2/2 busy); waiting on slot 1/2 held by lead forged (pid 4242, job 99, rmuxai-check)"
        );
        assert!(!line.contains('\n'));
        assert_eq!(
            format_waiting_line("heavy", 2, 2, None),
            "agent run: slot heavy (2/2 busy); waiting on slot 2/2"
        );
    }

    #[test]
    fn slot_guard_sets_cloexec_and_truncates_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().to_str().unwrap();
        let req = SlotRequest {
            name: "heavy".into(),
            count: 2,
        };
        let lock1 = slot_lock_path(data, "heavy", 1);
        {
            let mut g = SlotGuard::acquire(data, &req, None, "tester", "build.sh", true).unwrap();
            assert_eq!(
                (g.name(), g.index(), g.count(), g.waited()),
                ("heavy", 1, 2, false)
            );
            // Verify FD_CLOEXEC is set on the lock fd.
            // SAFETY: valid open fd owned by `g`.
            let flags = unsafe { libc::fcntl(g.raw_fd(), libc::F_GETFD) };
            assert!(
                flags >= 0 && (flags & libc::FD_CLOEXEC) != 0,
                "FD_CLOEXEC missing: {flags}"
            );

            g.set_job_id(77);
            let raw = std::fs::read_to_string(&lock1).unwrap();
            let parsed: SlotHolder = serde_json::from_str(raw.trim()).unwrap();
            assert_eq!(parsed.job_id, Some(77));
            assert_eq!(parsed.by, "tester");
            assert_eq!(parsed.script, "build.sh");
        }
        // File stays (never unlinked), truncated to 0 on clean drop.
        assert!(lock1.exists());
        assert_eq!(std::fs::metadata(&lock1).unwrap().len(), 0);
    }
}
