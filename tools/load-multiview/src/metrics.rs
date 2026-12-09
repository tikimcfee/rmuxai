//! Latency statistics, process resource sampling (`/proc` on Linux, `<libproc.h>`
//! on macOS, `n/a` on other platforms), and idle CPU / wake-up delta measurement.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

/// Latency summary in milliseconds (`n`, `p50`, `p95`, `p99`, `max`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LatencyStats {
    pub n: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

impl LatencyStats {
    pub fn from_durations(samples: &[Duration]) -> Self {
        if samples.is_empty() {
            return Self::default();
        }
        let mut ms: Vec<f64> = samples.iter().map(|d| d.as_secs_f64() * 1000.0).collect();
        ms.sort_by(|a, b| a.total_cmp(b));
        Self {
            n: ms.len(),
            p50_ms: percentile(&ms, 50.0),
            p95_ms: percentile(&ms, 95.0),
            p99_ms: percentile(&ms, 99.0),
            max_ms: *ms.last().unwrap_or(&0.0),
        }
    }
}

fn percentile(sorted: &[f64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((pct / 100.0) * (sorted.len() as f64)).ceil() as usize;
    let clamped = idx.saturating_sub(1).min(sorted.len() - 1);
    sorted[clamped]
}

/// Process role grouped in resource & idle-CPU tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ProcRole {
    TermdHolder,
    TermdBrain,
    AgentBusd,
    AgentBusRun,
    StreamViewer,
    WallViewer,
}

impl ProcRole {
    pub const fn label(self) -> &'static str {
        match self {
            Self::TermdHolder => "g3d-termd (holder)",
            Self::TermdBrain => "g3d-termd (brain)",
            Self::AgentBusd => "agent-busd",
            Self::AgentBusRun => "agent bus run",
            Self::StreamViewer => "stream-viewer",
            Self::WallViewer => "wall-viewer",
        }
    }
}

/// Tracked PID + metadata.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TrackedProc {
    pub role: ProcRole,
    pub name: String,
    pub pid: u32,
}

/// Point-in-time process metrics (`/proc/<pid>` on Linux, `<libproc.h>` on macOS).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ProcSample {
    pub rss_bytes: u64,
    pub hwm_bytes: u64,
    pub fds: usize,
    pub cpu_secs: f64,
    pub vol_ctxt: u64,
    pub nonvol_ctxt: u64,
    /// macOS `rusage_info_v4.ri_interrupt_wkups` (when available).
    #[serde(default)]
    pub interrupt_wkups: Option<u64>,
    /// macOS `rusage_info_v4.ri_pkg_idle_wkups` (when available).
    #[serde(default)]
    pub pkg_idle_wkups: Option<u64>,
}

/// Parsed fields from `/proc/<pid>/status`.
#[cfg(target_os = "linux")]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ParsedStatus {
    pub vm_rss_bytes: u64,
    pub vm_hwm_bytes: u64,
    pub vol_ctxt: u64,
    pub nonvol_ctxt: u64,
}

/// Parses `VmRSS`, `VmHWM`, and context-switch counters from `/proc/<pid>/status`.
#[cfg(target_os = "linux")]
pub fn parse_proc_status(text: &str) -> ParsedStatus {
    let mut out = ParsedStatus::default();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            out.vm_rss_bytes = parse_kb_field(rest);
        } else if let Some(rest) = line.strip_prefix("VmHWM:") {
            out.vm_hwm_bytes = parse_kb_field(rest);
        } else if let Some(rest) = line.strip_prefix("voluntary_ctxt_switches:") {
            out.vol_ctxt = rest.trim().parse().unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("nonvoluntary_ctxt_switches:") {
            out.nonvol_ctxt = rest.trim().parse().unwrap_or(0);
        }
    }
    out
}

#[cfg(target_os = "linux")]
fn parse_kb_field(s: &str) -> u64 {
    let kb: u64 = s
        .split_whitespace()
        .next()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    kb.saturating_mul(1024)
}

/// Parses `(utime + stime)` clock ticks from `/proc/<pid>/stat` (fields 14 and 15),
/// safely skipping `comm` inside parentheses (which may contain spaces or parens).
#[cfg(target_os = "linux")]
pub fn parse_proc_stat_ticks(text: &str) -> Option<u64> {
    let rparen = text.rfind(')')?;
    let after = text.get(rparen + 1..)?.trim_start();
    // Fields after `(comm)` start at field 3 (`state`, index 0).
    // Field 14 (`utime`) is index 11; field 15 (`stime`) is index 12.
    let mut it = after.split_whitespace();
    let utime: u64 = it.nth(11)?.parse().ok()?;
    let stime: u64 = it.next()?.parse().ok()?;
    Some(utime.saturating_add(stime))
}

#[cfg(target_os = "linux")]
pub fn sample_proc(pid: u32) -> Option<ProcSample> {
    let status_text = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let stat_text = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let fds = std::fs::read_dir(format!("/proc/{pid}/fd")).ok()?.count();
    let parsed = parse_proc_status(&status_text);
    let ticks = parse_proc_stat_ticks(&stat_text).unwrap_or(0);
    // SAFETY: sysconf(_SC_CLK_TCK) is a read-only POSIX query.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    Some(ProcSample {
        rss_bytes: parsed.vm_rss_bytes,
        hwm_bytes: parsed.vm_hwm_bytes.max(parsed.vm_rss_bytes),
        fds,
        cpu_secs: (ticks as f64) / hz,
        vol_ctxt: parsed.vol_ctxt,
        nonvol_ctxt: parsed.nonvol_ctxt,
        interrupt_wkups: None,
        pkg_idle_wkups: None,
    })
}

#[cfg(target_os = "macos")]
pub fn sample_proc(pid: u32) -> Option<ProcSample> {
    let pid_i = libc::c_int::try_from(pid).ok()?;

    // 1. Task info: RSS, total user+system Mach ticks, total context switches.
    let mut ti: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let ti_size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
    // SAFETY: valid owned pid and properly sized proc_taskinfo buffer.
    let ti_ret = unsafe {
        libc::proc_pidinfo(
            pid_i,
            libc::PROC_PIDTASKINFO,
            0,
            (&raw mut ti).cast::<libc::c_void>(),
            ti_size,
        )
    };
    if ti_ret < ti_size {
        return None;
    }

    // Convert Mach absolute time ticks to nanoseconds using libSystem's mach_timebase_info
    // (declared directly to avoid libc's deprecated re-export warning under -D warnings).
    #[repr(C)]
    struct MachTimebaseInfo {
        numer: u32,
        denom: u32,
    }
    unsafe extern "C" {
        fn mach_timebase_info(info: *mut MachTimebaseInfo) -> libc::c_int;
    }
    let mut tb = MachTimebaseInfo { numer: 1, denom: 1 };
    // SAFETY: valid MachTimebaseInfo pointer passed to macOS libSystem.
    let _ = unsafe { mach_timebase_info(&raw mut tb) };
    let numer = u128::from(tb.numer.max(1));
    let denom = u128::from(tb.denom.max(1));
    let total_ticks = u128::from(ti.pti_total_user).saturating_add(u128::from(ti.pti_total_system));
    let cpu_ns = (total_ticks.saturating_mul(numer)) / denom;
    let cpu_secs = (cpu_ns as f64) / 1_000_000_000.0;

    // 2. Rusage v4: lifetime peak footprint and interrupt / package-idle wake-ups.
    let mut ru: libc::rusage_info_v4 = unsafe { std::mem::zeroed() };
    // SAFETY: Apple's proc_pid_rusage expects `(rusage_info_t *)&ru`, i.e., pointer to
    // the rusage_info_v4 struct cast to `*mut rusage_info_t`.
    let ru_rc = unsafe {
        libc::proc_pid_rusage(
            pid_i,
            libc::RUSAGE_INFO_V4,
            (&raw mut ru).cast::<libc::rusage_info_t>(),
        )
    };
    let (hwm_bytes, interrupt_wkups, pkg_idle_wkups) = if ru_rc == 0 {
        (
            ru.ri_lifetime_max_phys_footprint.max(ti.pti_resident_size),
            Some(ru.ri_interrupt_wkups),
            Some(ru.ri_pkg_idle_wkups),
        )
    } else {
        (ti.pti_resident_size, None, None)
    };

    // 3. Exact open file descriptor count via PROC_PIDLISTFDS.
    let fdinfo_size = std::mem::size_of::<libc::proc_fdinfo>();
    // SAFETY: NULL buffer queries required buffer size in bytes.
    let need_bytes =
        unsafe { libc::proc_pidinfo(pid_i, libc::PROC_PIDLISTFDS, 0, std::ptr::null_mut(), 0) };
    let fds = if need_bytes > 0 {
        let cap = (need_bytes as usize / fdinfo_size).saturating_add(16);
        let byte_len = cap.saturating_mul(fdinfo_size);
        let mut buf: Vec<u64> = vec![0u64; byte_len.div_ceil(std::mem::size_of::<u64>())];
        let buf_bytes = libc::c_int::try_from(byte_len).unwrap_or(libc::c_int::MAX);
        // SAFETY: 8-byte aligned buffer of at least `buf_bytes` bytes for proc_fdinfo entries.
        let got = unsafe {
            libc::proc_pidinfo(
                pid_i,
                libc::PROC_PIDLISTFDS,
                0,
                buf.as_mut_ptr().cast::<libc::c_void>(),
                buf_bytes,
            )
        };
        if got > 0 {
            (got as usize) / fdinfo_size
        } else {
            0
        }
    } else {
        0
    };

    Some(ProcSample {
        rss_bytes: ti.pti_resident_size,
        hwm_bytes,
        fds,
        cpu_secs,
        vol_ctxt: u64::try_from(ti.pti_csw).unwrap_or(0),
        nonvol_ctxt: 0,
        interrupt_wkups,
        pkg_idle_wkups,
    })
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn sample_proc(_pid: u32) -> Option<ProcSample> {
    None
}

pub const fn proc_metrics_supported() -> bool {
    cfg!(any(target_os = "linux", target_os = "macos"))
}

/// Aggregated RSS/FD stats for one role at a snapshot point.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RoleSnapshot {
    pub procs: usize,
    pub total_rss_bytes: u64,
    pub max_rss_bytes: u64,
    pub max_hwm_bytes: u64,
    pub total_fds: usize,
    pub max_fds: usize,
}

/// Snapshot across all tracked roles (`supported: false` on unsupported OSes).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ClusterSnapshot {
    pub label: String,
    pub supported: bool,
    pub roles: BTreeMap<ProcRole, RoleSnapshot>,
}

/// Takes a snapshot across `procs`.
pub fn take_snapshot(label: &str, procs: &[TrackedProc]) -> ClusterSnapshot {
    let mut snap = ClusterSnapshot {
        label: label.to_string(),
        supported: proc_metrics_supported(),
        roles: BTreeMap::new(),
    };
    if !snap.supported {
        return snap;
    }
    for p in procs {
        if let Some(s) = sample_proc(p.pid) {
            let entry = snap.roles.entry(p.role).or_default();
            entry.procs += 1;
            entry.total_rss_bytes = entry.total_rss_bytes.saturating_add(s.rss_bytes);
            entry.max_rss_bytes = entry.max_rss_bytes.max(s.rss_bytes);
            entry.max_hwm_bytes = entry.max_hwm_bytes.max(s.hwm_bytes);
            entry.total_fds = entry.total_fds.saturating_add(s.fds);
            entry.max_fds = entry.max_fds.max(s.fds);
        }
    }
    snap
}

/// Background telemetry sampler tracking continuous peak RSS/HWM/FDs per role
/// (strictly passive measurement, never synchronization).
pub struct PeakSampler {
    procs: Arc<Mutex<Vec<TrackedProc>>>,
    peaks: Arc<Mutex<BTreeMap<ProcRole, RoleSnapshot>>>,
    stop: Arc<(Mutex<bool>, Condvar)>,
    thread: Option<JoinHandle<()>>,
}

impl PeakSampler {
    pub fn start(initial: Vec<TrackedProc>, period: Duration) -> Self {
        let procs = Arc::new(Mutex::new(initial));
        let peaks: Arc<Mutex<BTreeMap<ProcRole, RoleSnapshot>>> = Arc::default();
        let stop = Arc::new((Mutex::new(false), Condvar::new()));

        let thread = if proc_metrics_supported() {
            let p_cl = Arc::clone(&procs);
            let pk_cl = Arc::clone(&peaks);
            let st_cl = Arc::clone(&stop);
            Some(std::thread::spawn(move || {
                let (lock, cvar) = &*st_cl;
                loop {
                    let list = p_cl.lock().unwrap().clone();
                    let snap = take_snapshot("peak-tick", &list);
                    {
                        let mut pk = pk_cl.lock().unwrap();
                        for (role, rs) in snap.roles {
                            let e = pk.entry(role).or_default();
                            e.procs = e.procs.max(rs.procs);
                            e.total_rss_bytes = e.total_rss_bytes.max(rs.total_rss_bytes);
                            e.max_rss_bytes = e.max_rss_bytes.max(rs.max_rss_bytes);
                            e.max_hwm_bytes = e.max_hwm_bytes.max(rs.max_hwm_bytes);
                            e.total_fds = e.total_fds.max(rs.total_fds);
                            e.max_fds = e.max_fds.max(rs.max_fds);
                        }
                    }
                    let guard = lock.lock().unwrap();
                    if *guard {
                        break;
                    }
                    let (guard, _) = cvar.wait_timeout(guard, period).unwrap();
                    if *guard {
                        break;
                    }
                }
            }))
        } else {
            None
        };

        Self {
            procs,
            peaks,
            stop,
            thread,
        }
    }

    /// Updates the tracked PID list (e.g., after `g3d upgrade` replaces a brain PID).
    pub fn update_procs(&self, list: Vec<TrackedProc>) {
        *self.procs.lock().unwrap() = list;
    }

    pub fn peaks(&self) -> ClusterSnapshot {
        ClusterSnapshot {
            label: "peak".into(),
            supported: proc_metrics_supported(),
            roles: self.peaks.lock().unwrap().clone(),
        }
    }
}

impl Drop for PeakSampler {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.stop;
        *lock.lock().unwrap() = true;
        cvar.notify_all();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Idle CPU and context-switch / wake-up rate over a telemetry measurement window.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct IdleRoleStats {
    pub procs: usize,
    pub mean_cpu_pct: f64,
    pub max_cpu_pct: f64,
    pub vol_ctxt_per_sec: f64,
    pub nonvol_ctxt_per_sec: f64,
    #[serde(default)]
    pub interrupt_wkups_per_sec: Option<f64>,
    #[serde(default)]
    pub pkg_idle_wkups_per_sec: Option<f64>,
}

/// Per-thread idle CPU and wake-up attribution grouped by thread `comm` name.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ThreadWakeStats {
    pub comm: String,
    pub threads: usize,
    pub total_cpu_pct: f64,
    pub total_vol_ctxt_per_sec: f64,
    pub total_nonvol_ctxt_per_sec: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct IdleWindowReport {
    pub label: String,
    pub window_secs: f64,
    pub supported: bool,
    pub roles: BTreeMap<ProcRole, IdleRoleStats>,
    pub thread_breakdown: BTreeMap<ProcRole, Vec<ThreadWakeStats>>,
}

#[cfg(target_os = "linux")]
#[derive(Clone, Debug)]
struct ThreadSample {
    comm: String,
    cpu_secs: f64,
    vol_ctxt: u64,
    nonvol_ctxt: u64,
}

#[cfg(target_os = "linux")]
fn sample_proc_threads(pid: u32) -> BTreeMap<u32, ThreadSample> {
    let mut out = BTreeMap::new();
    let Ok(entries) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return out;
    };
    // SAFETY: sysconf(_SC_CLK_TCK) is a read-only POSIX query.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) }.max(1) as f64;
    for ent in entries.flatten() {
        let Some(tid) = ent.file_name().to_str().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };
        let base = ent.path();
        let Ok(comm_raw) = std::fs::read_to_string(base.join("comm")) else {
            continue;
        };
        let Ok(status_text) = std::fs::read_to_string(base.join("status")) else {
            continue;
        };
        let Ok(stat_text) = std::fs::read_to_string(base.join("stat")) else {
            continue;
        };
        let parsed = parse_proc_status(&status_text);
        let ticks = parse_proc_stat_ticks(&stat_text).unwrap_or(0);
        out.insert(
            tid,
            ThreadSample {
                comm: comm_raw.trim().to_string(),
                cpu_secs: (ticks as f64) / hz,
                vol_ctxt: parsed.vol_ctxt,
                nonvol_ctxt: parsed.nonvol_ctxt,
            },
        );
    }
    out
}

/// Measures idle CPU % and context switches/sec across `procs` over `window`,
/// including per-thread wake-up attribution from `/proc/<pid>/task/*` on Linux.
/// Note: strictly a passive telemetry integration window (never synchronization).
pub fn measure_idle_window(
    label: &str,
    procs: &[TrackedProc],
    window: Duration,
    cancel: &AtomicBool,
) -> IdleWindowReport {
    let mut rep = IdleWindowReport {
        label: label.to_string(),
        window_secs: window.as_secs_f64(),
        supported: proc_metrics_supported(),
        roles: BTreeMap::new(),
        thread_breakdown: BTreeMap::new(),
    };
    if !rep.supported || window.is_zero() {
        return rep;
    }

    let mut before = BTreeMap::<u32, (ProcRole, ProcSample)>::new();
    #[cfg(target_os = "linux")]
    let mut before_threads = BTreeMap::<(u32, u32), (ProcRole, ThreadSample)>::new();
    for p in procs {
        if let Some(s) = sample_proc(p.pid) {
            before.insert(p.pid, (p.role, s));
        }
        #[cfg(target_os = "linux")]
        if matches!(
            p.role,
            ProcRole::AgentBusd
                | ProcRole::AgentBusRun
                | ProcRole::StreamViewer
                | ProcRole::WallViewer
        ) {
            for (tid, ts) in sample_proc_threads(p.pid) {
                before_threads.insert((p.pid, tid), (p.role, ts));
            }
        }
    }
    let t0 = Instant::now();
    // Bounded measurement window sleep (interruptible on shutdown).
    let step = Duration::from_millis(200);
    while t0.elapsed() < window && !cancel.load(Ordering::SeqCst) {
        let rem = window.saturating_sub(t0.elapsed());
        std::thread::sleep(rem.min(step));
    }
    let elapsed = t0.elapsed().as_secs_f64().max(0.001);
    rep.window_secs = elapsed;

    #[derive(Default)]
    struct RoleIdleAcc {
        n: usize,
        sum_cpu: f64,
        max_cpu: f64,
        sum_vol: f64,
        sum_nonvol: f64,
        int_n: usize,
        sum_int: f64,
        pkg_n: usize,
        sum_pkg: f64,
    }
    let mut acc: BTreeMap<ProcRole, RoleIdleAcc> = BTreeMap::new();
    for (pid, (role, s0)) in before {
        if let Some(s1) = sample_proc(pid) {
            let d_cpu = (s1.cpu_secs - s0.cpu_secs).max(0.0);
            let cpu_pct = (d_cpu / elapsed) * 100.0;
            let vol = s1.vol_ctxt.saturating_sub(s0.vol_ctxt) as f64 / elapsed;
            let nonvol = s1.nonvol_ctxt.saturating_sub(s0.nonvol_ctxt) as f64 / elapsed;
            let e = acc.entry(role).or_default();
            e.n += 1;
            e.sum_cpu += cpu_pct;
            e.max_cpu = e.max_cpu.max(cpu_pct);
            e.sum_vol += vol;
            e.sum_nonvol += nonvol;
            if let (Some(a), Some(b)) = (s0.interrupt_wkups, s1.interrupt_wkups) {
                e.int_n += 1;
                e.sum_int += b.saturating_sub(a) as f64 / elapsed;
            }
            if let (Some(a), Some(b)) = (s0.pkg_idle_wkups, s1.pkg_idle_wkups) {
                e.pkg_n += 1;
                e.sum_pkg += b.saturating_sub(a) as f64 / elapsed;
            }
        }
    }
    for (role, a) in acc {
        let denom = a.n.max(1) as f64;
        rep.roles.insert(
            role,
            IdleRoleStats {
                procs: a.n,
                mean_cpu_pct: a.sum_cpu / denom,
                max_cpu_pct: a.max_cpu,
                vol_ctxt_per_sec: a.sum_vol / denom,
                nonvol_ctxt_per_sec: a.sum_nonvol / denom,
                interrupt_wkups_per_sec: (a.int_n > 0).then(|| a.sum_int / (a.int_n as f64)),
                pkg_idle_wkups_per_sec: (a.pkg_n > 0).then(|| a.sum_pkg / (a.pkg_n as f64)),
            },
        );
    }

    #[cfg(target_os = "linux")]
    {
        let mut after_cache: BTreeMap<u32, BTreeMap<u32, ThreadSample>> = BTreeMap::new();
        for p in procs {
            if matches!(
                p.role,
                ProcRole::AgentBusd
                    | ProcRole::AgentBusRun
                    | ProcRole::StreamViewer
                    | ProcRole::WallViewer
            ) {
                after_cache.insert(p.pid, sample_proc_threads(p.pid));
            }
        }
        let mut by_role_comm: BTreeMap<(ProcRole, String), (usize, f64, f64, f64)> =
            BTreeMap::new();
        for ((pid, tid), (role, t0_s)) in before_threads {
            if let Some(t1_s) = after_cache.get(&pid).and_then(|m| m.get(&tid)) {
                let d_cpu = (t1_s.cpu_secs - t0_s.cpu_secs).max(0.0);
                let cpu_pct = (d_cpu / elapsed) * 100.0;
                let vol = t1_s.vol_ctxt.saturating_sub(t0_s.vol_ctxt) as f64 / elapsed;
                let nonvol = t1_s.nonvol_ctxt.saturating_sub(t0_s.nonvol_ctxt) as f64 / elapsed;
                let e = by_role_comm
                    .entry((role, t1_s.comm.clone()))
                    .or_insert((0, 0.0, 0.0, 0.0));
                e.0 += 1;
                e.1 += cpu_pct;
                e.2 += vol;
                e.3 += nonvol;
            }
        }
        for ((role, comm), (threads, total_cpu_pct, total_vol, total_nonvol)) in by_role_comm {
            rep.thread_breakdown
                .entry(role)
                .or_default()
                .push(ThreadWakeStats {
                    comm,
                    threads,
                    total_cpu_pct,
                    total_vol_ctxt_per_sec: total_vol,
                    total_nonvol_ctxt_per_sec: total_nonvol,
                });
        }
        for rows in rep.thread_breakdown.values_mut() {
            rows.sort_by(|a, b| {
                b.total_vol_ctxt_per_sec
                    .total_cmp(&a.total_vol_ctxt_per_sec)
                    .then_with(|| a.comm.cmp(&b.comm))
            });
        }
    }

    rep
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_percentiles_nearest_rank() {
        let samples: Vec<Duration> = (1..=100).map(Duration::from_millis).collect();
        let st = LatencyStats::from_durations(&samples);
        assert_eq!(st.n, 100);
        assert!((st.p50_ms - 50.0).abs() < 0.01);
        assert!((st.p95_ms - 95.0).abs() < 0.01);
        assert!((st.p99_ms - 99.0).abs() < 0.01);
        assert!((st.max_ms - 100.0).abs() < 0.01);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn proc_status_and_stat_parsers_work_cross_platform() {
        let status = "\
Name:\tagent-busd
VmHWM:\t   65536 kB
VmRSS:\t   49152 kB
voluntary_ctxt_switches:\t1234
nonvoluntary_ctxt_switches:\t56
";
        let p = parse_proc_status(status);
        assert_eq!(p.vm_hwm_bytes, 65536 * 1024);
        assert_eq!(p.vm_rss_bytes, 49152 * 1024);
        assert_eq!(p.vol_ctxt, 1234);
        assert_eq!(p.nonvol_ctxt, 56);

        // Include spaces and parentheses inside comm to verify rfind(')').
        let stat =
            "1234 (agent (bus) run) S 1 1234 1234 0 -1 4194304 1 0 0 0 150 45 0 0 20 0 4 0 999";
        assert_eq!(parse_proc_stat_ticks(stat), Some(195));
    }
}
