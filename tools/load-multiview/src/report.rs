//! Structured Markdown (and optional JSON) report writer for `load-multiview`.

use std::fmt::Write as _;
use std::path::Path;

use anyhow::Context as _;
use serde::Serialize;

use crate::metrics::{ClusterSnapshot, IdleWindowReport, LatencyStats, ProcRole};

/// Full structured results of a `load-multiview` run.
#[derive(Clone, Debug, Serialize)]
pub struct LoadReport {
    pub timestamp_utc: String,
    pub command: String,
    pub git_sha: String,
    pub git_branch: String,
    pub git_dirty: bool,
    pub os_info: String,
    pub cpu_count: usize,
    pub nofile_soft: u64,
    pub nofile_hard: u64,
    pub agent_bin: String,
    pub busd_bin: String,
    pub g3d_bin: String,
    pub g3d_termd_bin: String,
    pub termd_version: String,
    pub wall_viewer_version: Option<String>,
    pub scope_note: String,
    pub preset: String,
    pub leaves: usize,
    pub total_hosts: usize,
    pub total_terminals: usize,
    pub streams_per_serving_host: usize,
    pub cycles: usize,
    pub storm_mode: String,
    pub wall_viewer_mode: String,
    pub wall_panels_checked: usize,

    pub passed: bool,
    pub failures: Vec<String>,

    // Reconnect storm latencies
    pub reconnect_alive_to_live: LatencyStats,
    pub reconnect_alive_to_repaint: LatencyStats,
    pub reconnect_restore_to_repaint: LatencyStats,
    pub reconnect_alive_to_ended_exact: LatencyStats,
    pub reconnect_alive_to_ended_approx: LatencyStats,
    pub reconnect_restore_to_ended: LatencyStats,
    pub wall_reconnect_to_repaint: LatencyStats,
    pub single_host_isolation_interruptions: u64,
    pub half_open_wake_probe_ms: Option<f64>,

    // Generation-change latencies (live-host `g3d upgrade`)
    pub upgrade_brain_ready_ms: Option<f64>,
    pub upgrade_to_live_gen: LatencyStats,
    pub upgrade_to_repaint: LatencyStats,
    pub wall_upgrade_to_repaint: LatencyStats,
    pub upgrade_intervening_reconnecting: u64,
    pub upgrade_lease_invalidated: bool,
    pub offline_upgrade_lease_not_recalled: bool,
    pub same_gen_storm_lease_recalled: bool,

    // Zero-defect invariants + operation totals
    pub frames_checked: u64,
    pub repaints_checked: u64,
    pub markers_checked: u64,
    pub torn_frames: u64,
    pub wall_vt_errors: u64,
    pub events_checked: u64,
    pub order_violations: u64,
    pub owner_seq_checked: u64,
    pub owner_before_size_checked: u64,
    pub owner_before_size_violations: u64,
    pub role_push_checked: u64,
    pub role_push_violations: u64,
    pub idle_role_handles_checked: usize,
    pub idle_spurious_role_events: u64,
    pub idle_role_mismatches: u64,
    pub coalesced_repaints_checked: u64,
    pub coalesced_repaint_busy_errors: u64,
    pub direct_syncs_checked: u64,
    pub direct_sync_misordered: u64,
    pub input_batches_received: u64,
    pub duplicate_input_batches: u64,
    pub out_of_order_input_batches: u64,
    pub bus_dedupe_verified: bool,
    pub transient_sigkill_cycles: u64,
    pub leaked_transient_sizes: u64,
    pub mouse_presses: u64,
    pub mouse_releases: u64,
    pub stuck_mouse_grabs: u64,
    pub leaked_remote_subscribers: usize,
    pub cap_reprobe_slots_verified: usize,
    pub cap_reprobe_ok: bool,

    // Resources
    pub snap_before: ClusterSnapshot,
    pub snap_loaded: ClusterSnapshot,
    pub snap_during_storm: ClusterSnapshot,
    pub snap_peak: ClusterSnapshot,
    pub snap_after_storm: ClusterSnapshot,
    pub snap_after_close: ClusterSnapshot,
    pub cycle_after_close: Vec<ClusterSnapshot>,
    pub idle_connected: IdleWindowReport,
    pub idle_after_close: IdleWindowReport,
}

impl LoadReport {
    pub fn render_markdown(&self) -> String {
        let mut s = String::with_capacity(8192);
        let verdict = if self.passed { "PASS" } else { "FAIL" };
        let _ = writeln!(
            s,
            "# P2-load-1 Report (`{}`) — **{verdict}**\n",
            self.preset
        );

        let _ = writeln!(s, "## Run Metadata\n");
        let _ = writeln!(s, "- **Timestamp (UTC):** {}", self.timestamp_utc);
        let _ = writeln!(s, "- **Command:** `{}`", self.command);
        let _ = writeln!(s, "- **Scope:** {}", self.scope_note);
        let _ = writeln!(
            s,
            "- **Versions:** rmuxai `{}` ({}{}) | g3d-termd `{}`{}",
            self.git_sha,
            self.git_branch,
            if self.git_dirty { ", dirty" } else { "" },
            self.termd_version,
            self.wall_viewer_version
                .as_deref()
                .map_or(String::new(), |v| format!(" | wall-viewer `{v}`"))
        );
        let _ = writeln!(
            s,
            "- **Host:** {} | CPUs: {} | `RLIMIT_NOFILE`: soft={}, hard={}",
            self.os_info, self.cpu_count, self.nofile_soft, self.nofile_hard
        );
        let _ = writeln!(
            s,
            "- **Binaries:** `agent={}` | `agent-busd={}` | `g3d={}` | `g3d-termd={}`",
            self.agent_bin, self.busd_bin, self.g3d_bin, self.g3d_termd_bin
        );
        let _ = writeln!(
            s,
            "- **Topology:** {} hosts (1 hub + {} leaves), {} terminals, {} concurrent `bus/mux.sock` streams/serving-host, cycles={}, storm=`{}`, wall_viewer=`{}` ({} panels)\n",
            self.total_hosts,
            self.leaves,
            self.total_terminals,
            self.streams_per_serving_host,
            self.cycles,
            self.storm_mode,
            self.wall_viewer_mode,
            self.wall_panels_checked
        );

        let _ = writeln!(s, "## Reconnect-Storm Latency (ms)\n");
        let _ = writeln!(s, "| Metric | n | p50 | p95 | p99 | max |");
        let _ = writeln!(s, "|---|---:|---:|---:|---:|---:|");
        write_lat_row(
            &mut s,
            "Surviving: `Alive(up:true)` -> `EVENT link live`",
            &self.reconnect_alive_to_live,
        );
        write_lat_row(
            &mut s,
            "Surviving: `Alive(up:true)` -> `REPAINT` applied",
            &self.reconnect_alive_to_repaint,
        );
        write_lat_row(
            &mut s,
            "Surviving: restore + wake `probe` -> `REPAINT` applied",
            &self.reconnect_restore_to_repaint,
        );
        write_lat_row(
            &mut s,
            "Ended (`ld-ag`, exact): `Alive(up:true)` -> `EVENT link ended`",
            &self.reconnect_alive_to_ended_exact,
        );
        write_lat_row(
            &mut s,
            "Ended (`ld-wall`, approx): `Alive(up:true)` -> `EVENT link ended`",
            &self.reconnect_alive_to_ended_approx,
        );
        write_lat_row(
            &mut s,
            "Ended (all): restore + wake `probe` -> `EVENT link ended`",
            &self.reconnect_restore_to_ended,
        );
        if self.wall_reconnect_to_repaint.n > 0 {
            write_lat_row(
                &mut s,
                "Wall viewer: `Alive(up:true)` -> `repaint_applied`",
                &self.wall_reconnect_to_repaint,
            );
        }
        let _ = writeln!(s);
        let _ = writeln!(
            s,
            "- Single-host isolation bounce: unaffected handles interrupted = **{}**",
            self.single_host_isolation_interruptions
        );
        if let Some(ms) = self.half_open_wake_probe_ms {
            let _ = writeln!(
                s,
                "- Half-open proxy + stream-0 `probe(wake)` -> `link reconnecting(waking)`: **{ms:.2} ms**"
            );
        }
        let _ = writeln!(
            s,
            "- Same-generation transient lease auto-recalled across storm: **{}**",
            yes_no(self.same_gen_storm_lease_recalled)
        );
        let _ = writeln!(
            s,
            "- Offline-upgraded (`G -> G+1`) lease NOT recalled across storm: **{}**\n",
            yes_no(self.offline_upgrade_lease_not_recalled)
        );

        let _ = writeln!(
            s,
            "## Generation-Change Latency (Live-Host `g3d upgrade`, ms)\n"
        );
        let _ = writeln!(s, "| Metric | n | p50 | p95 | p99 | max |");
        let _ = writeln!(s, "|---|---:|---:|---:|---:|---:|");
        write_lat_row(
            &mut s,
            "`Op::Upgrade` -> viewer `EVENT link live (G+1)`",
            &self.upgrade_to_live_gen,
        );
        write_lat_row(
            &mut s,
            "`Op::Upgrade` -> viewer `REPAINT` applied",
            &self.upgrade_to_repaint,
        );
        if self.wall_upgrade_to_repaint.n > 0 {
            write_lat_row(
                &mut s,
                "Wall viewer: `Op::Upgrade` -> `repaint_applied` (G+1)",
                &self.wall_upgrade_to_repaint,
            );
        }
        let _ = writeln!(s);
        if let Some(ms) = self.upgrade_brain_ready_ms {
            let bus_delta = if self.upgrade_to_repaint.n > 0 {
                format!(
                    " (bus/mux propagation delta: p50 {:.2} ms)",
                    (self.upgrade_to_repaint.p50_ms - ms).max(0.0)
                )
            } else {
                String::new()
            };
            let _ = writeln!(
                s,
                "- Local `g3d-termd` brain `G+1` ready: **{ms:.2} ms**{bus_delta}"
            );
        }
        let _ = writeln!(
            s,
            "- Intervening `EVENT link reconnecting` during live upgrade: **{}**",
            self.upgrade_intervening_reconnecting
        );
        let _ = writeln!(
            s,
            "- Prior-generation `lease` invalidated (`recall: true` -> `no_lease`): **{}**\n",
            yes_no(self.upgrade_lease_invalidated)
        );

        let _ = writeln!(s, "## Zero-Defect Invariants\n");
        let _ = writeln!(s, "| Invariant | Defects | Checked / Details | Status |");
        let _ = writeln!(s, "|---|---:|---|---|");
        write_inv_row(
            &mut s,
            "Torn / corrupted VT frames",
            self.torn_frames + self.wall_vt_errors,
            &format!(
                "{} frames, {} repaints, {} CRC markers, wall vt_errors={}",
                self.frames_checked,
                self.repaints_checked,
                self.markers_checked,
                self.wall_vt_errors
            ),
        );
        write_inv_row(
            &mut s,
            "Misordered `EVENT link`/`REPAINT`/`role`/`owner_seq` frames",
            self.order_violations,
            &format!(
                "{} control events, {} `owner_seq` HWM checks",
                self.events_checked, self.owner_seq_checked
            ),
        );
        write_inv_row(
            &mut s,
            "Misordered `EVENT owner` before `EVENT size`",
            self.owner_before_size_violations,
            &format!("{} ownership resizes", self.owner_before_size_checked),
        );
        write_inv_row(
            &mut s,
            "Idle foreign take/release `EVENT role` push (`t137`)",
            self.role_push_violations,
            &format!(
                "{} idle take/release push transitions",
                self.role_push_checked
            ),
        );
        write_inv_row(
            &mut s,
            "Post-settle idle `EVENT role` silence & effective-role match (`t137`)",
            self.idle_spurious_role_events + self.idle_role_mismatches,
            &format!(
                "{} live handles checked (spurious={}, mismatches={})",
                self.idle_role_handles_checked,
                self.idle_spurious_role_events,
                self.idle_role_mismatches
            ),
        );
        write_inv_row(
            &mut s,
            "Coalesced `repaint` never answers `busy` (`t142`)",
            self.coalesced_repaint_busy_errors,
            &format!(
                "{} concurrent `repaint` ops",
                self.coalesced_repaints_checked
            ),
        );
        write_inv_row(
            &mut s,
            "Misordered `Op::Sync` barriers (incl. streaming paste)",
            self.direct_sync_misordered,
            &format!(
                "{} direct `Op::Sync` + mux `INPUT` barriers",
                self.direct_syncs_checked
            ),
        );
        write_inv_row(
            &mut s,
            "Duplicate / out-of-order `input` batches",
            self.duplicate_input_batches + self.out_of_order_input_batches,
            &format!(
                "{} PTY batches (dup={}, ooo={}, bus-dedupe={})",
                self.input_batches_received,
                self.duplicate_input_batches,
                self.out_of_order_input_batches,
                yes_no(self.bus_dedupe_verified)
            ),
        );
        write_inv_row(
            &mut s,
            "Leaked transient PTY sizes after `SIGKILL`/EOF",
            self.leaked_transient_sizes,
            &format!("{} CLI + remote EOF cycles", self.transient_sigkill_cycles),
        );
        write_inv_row(
            &mut s,
            "Stuck `mouse_grab`s",
            self.stuck_mouse_grabs,
            &format!(
                "{} presses / {} releases across release, cross-press, EOF, upgrade",
                self.mouse_presses, self.mouse_releases
            ),
        );
        write_inv_row(
            &mut s,
            "Leaked remote streams / input sessions after close",
            self.leaked_remote_subscribers as u64 + u64::from(!self.cap_reprobe_ok),
            &format!(
                "termd rem={}, cap re-probe ({} slots)={}",
                self.leaked_remote_subscribers,
                self.cap_reprobe_slots_verified,
                yes_no(self.cap_reprobe_ok)
            ),
        );
        let _ = writeln!(s);

        let _ = writeln!(s, "## Resource Footprint (RSS & Open FDs)\n");
        if !self.snap_before.supported {
            let _ = writeln!(
                s,
                "_Linux `/proc` measurements are `n/a` on this platform (`{}`)._\n",
                self.os_info
            );
        } else {
            let _ = writeln!(
                s,
                "| Process Role | Procs | RSS Before (MiB) | RSS Loaded (MiB) | RSS After Storm (MiB) | Peak HWM (MiB) | RSS After Close (MiB) | FDs Before (max) | FDs After Storm (max) | FDs Peak (max) | FDs After Close (max) | FD Delta (total) |"
            );
            let _ = writeln!(
                s,
                "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
            );
            for role in [
                ProcRole::TermdHolder,
                ProcRole::TermdBrain,
                ProcRole::AgentBusd,
                ProcRole::AgentBusRun,
                ProcRole::WallViewer,
            ] {
                let b = self.snap_before.roles.get(&role);
                let l = self.snap_loaded.roles.get(&role);
                let ast = self.snap_after_storm.roles.get(&role);
                let pk = self.snap_peak.roles.get(&role);
                let ac = self.snap_after_close.roles.get(&role);
                if b.is_none() && l.is_none() && pk.is_none() && ac.is_none() {
                    continue;
                }
                let procs = pk.or(l).or(b).or(ac).map_or(0, |r| r.procs);
                let fds_before_total = b.map_or(0, |r| r.total_fds) as i64;
                let fds_after_total = ac.map_or(0, |r| r.total_fds) as i64;
                let fd_delta = fds_after_total - fds_before_total;
                let _ = writeln!(
                    s,
                    "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {:+} |",
                    role.label(),
                    procs,
                    fmt_mib_opt(b.map(|r| r.max_rss_bytes)),
                    fmt_mib_opt(l.map(|r| r.max_rss_bytes)),
                    fmt_mib_opt(ast.map(|r| r.max_rss_bytes)),
                    fmt_mib_opt(pk.map(|r| r.max_rss_bytes.max(r.max_hwm_bytes))),
                    fmt_mib_opt(ac.map(|r| r.max_rss_bytes)),
                    fmt_usize_opt(b.map(|r| r.max_fds)),
                    fmt_usize_opt(ast.map(|r| r.max_fds)),
                    fmt_usize_opt(pk.map(|r| r.max_fds)),
                    fmt_usize_opt(ac.map(|r| r.max_fds)),
                    fd_delta
                );
            }
            let _ = writeln!(s);

            if self.cycle_after_close.len() >= 2 {
                let _ = writeln!(
                    s,
                    "### Multi-Cycle FD & RSS Stability (One-Time Step vs. Per-Cycle Leak)\n"
                );
                let _ = write!(s, "| Process Role | Before FDs (tot/max) & RSS |");
                for i in 0..self.cycle_after_close.len() {
                    let _ = write!(s, " Cycle {} Close (tot/max, RSS) |", i + 1);
                }
                let _ = writeln!(
                    s,
                    " Step (C1 - Before) | Growth (C{} - C1) |",
                    self.cycle_after_close.len()
                );
                let _ = write!(s, "|---|---:|");
                for _ in 0..self.cycle_after_close.len() {
                    let _ = write!(s, "---:|");
                }
                let _ = writeln!(s, "---:|---:|");
                for role in [
                    ProcRole::TermdHolder,
                    ProcRole::TermdBrain,
                    ProcRole::AgentBusd,
                    ProcRole::AgentBusRun,
                ] {
                    let b = self.snap_before.roles.get(&role);
                    let c1 = self
                        .cycle_after_close
                        .first()
                        .and_then(|c| c.roles.get(&role));
                    let clast = self
                        .cycle_after_close
                        .last()
                        .and_then(|c| c.roles.get(&role));
                    if b.is_none() && c1.is_none() {
                        continue;
                    }
                    let b_tot = b.map_or(0, |r| r.total_fds) as i64;
                    let c1_tot = c1.map_or(0, |r| r.total_fds) as i64;
                    let cl_tot = clast.map_or(0, |r| r.total_fds) as i64;
                    let _ = write!(
                        s,
                        "| {} | {}/{} ({} MiB) |",
                        role.label(),
                        b.map_or(0, |r| r.total_fds),
                        b.map_or(0, |r| r.max_fds),
                        fmt_mib_opt(b.map(|r| r.max_rss_bytes)),
                    );
                    for cs in &self.cycle_after_close {
                        let r = cs.roles.get(&role);
                        let _ = write!(
                            s,
                            " {}/{} ({} MiB) |",
                            r.map_or(0, |x| x.total_fds),
                            r.map_or(0, |x| x.max_fds),
                            fmt_mib_opt(r.map(|x| x.max_rss_bytes)),
                        );
                    }
                    let _ = writeln!(s, " {:+} | {:+} |", c1_tot - b_tot, cl_tot - c1_tot);
                }
                let _ = writeln!(s);
            }
        }

        let _ = writeln!(s, "## Post-Settle Idle CPU & Wake-ups\n");
        write_idle_table(&mut s, &self.idle_connected);
        write_idle_table(&mut s, &self.idle_after_close);

        if !self.failures.is_empty() {
            let _ = writeln!(s, "## Failures\n");
            for f in &self.failures {
                let _ = writeln!(s, "- {f}");
            }
            let _ = writeln!(s);
        }

        let _ = writeln!(
            s,
            "---\n_Notes: Single-host scratch run. `Op::Sync` is exercised both indirectly through `bus/mux.sock` `INPUT` (`agent-termd/src/input.rs:1349`) and directly via `DirectSyncClient` on scratch `g3d-termd`. Protocol 1.9 `t137` role-push, `t142` coalesced `repaint`, `t143` structured `lost` reasons, `t145` role reconciliation, and `owner_seq` HWM checks are all active._"
        );
        s
    }

    pub fn write_markdown(&self, path: &Path) -> anyhow::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("md.tmp");
        std::fs::write(&tmp, self.render_markdown())
            .with_context(|| format!("writing {}", tmp.display()))?;
        std::fs::rename(&tmp, path).with_context(|| format!("renaming to {}", path.display()))?;
        Ok(())
    }

    pub fn write_json(&self, path: &Path) -> anyhow::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(self)?;
        std::fs::write(&tmp, bytes).with_context(|| format!("writing {}", tmp.display()))?;
        std::fs::rename(&tmp, path).with_context(|| format!("renaming to {}", path.display()))?;
        Ok(())
    }
}

fn write_lat_row(s: &mut String, label: &str, st: &LatencyStats) {
    if st.n == 0 {
        let _ = writeln!(s, "| {label} | 0 | n/a | n/a | n/a | n/a |");
    } else {
        let _ = writeln!(
            s,
            "| {label} | {} | {:.2} | {:.2} | {:.2} | {:.2} |",
            st.n, st.p50_ms, st.p95_ms, st.p99_ms, st.max_ms
        );
    }
}

fn write_inv_row(s: &mut String, label: &str, defects: u64, details: &str) {
    let status = if defects == 0 { "PASS" } else { "FAIL" };
    let _ = writeln!(s, "| {label} | {defects} | {details} | **{status}** |");
}

fn write_idle_table(s: &mut String, w: &IdleWindowReport) {
    let _ = writeln!(s, "### {} ({:.1} s window)\n", w.label, w.window_secs);
    if !w.supported {
        let _ = writeln!(s, "_`n/a` on this platform._\n");
        return;
    }
    if w.roles.is_empty() {
        let _ = writeln!(s, "_Skipped or no sampled processes._\n");
        return;
    }
    let _ = writeln!(
        s,
        "| Process Role | Procs | Mean CPU % | Max CPU % | Vol ctxt/s | Nonvol ctxt/s |"
    );
    let _ = writeln!(s, "|---|---:|---:|---:|---:|---:|");
    for (role, st) in &w.roles {
        let _ = writeln!(
            s,
            "| {} | {} | {:.3}% | {:.3}% | {:.1} | {:.1} |",
            role.label(),
            st.procs,
            st.mean_cpu_pct,
            st.max_cpu_pct,
            st.vol_ctxt_per_sec,
            st.nonvol_ctxt_per_sec
        );
    }
    let _ = writeln!(s);
    if !w.thread_breakdown.is_empty() {
        let _ = writeln!(
            s,
            "#### Per-Thread Wake-up Attribution (`/proc/<pid>/task/*/status`, summed across processes in role)\n"
        );
        let _ = writeln!(
            s,
            "| Process Role | Thread `comm` | Threads | Sum CPU % | Sum Vol ctxt/s | Per-Thread Vol/s | Sum Nonvol ctxt/s |"
        );
        let _ = writeln!(s, "|---|---|---:|---:|---:|---:|---:|");
        for (role, rows) in &w.thread_breakdown {
            for r in rows {
                if r.total_vol_ctxt_per_sec < 0.05
                    && r.total_nonvol_ctxt_per_sec < 0.05
                    && r.total_cpu_pct < 0.005
                {
                    continue;
                }
                let per_thread_vol = r.total_vol_ctxt_per_sec / (r.threads.max(1) as f64);
                let _ = writeln!(
                    s,
                    "| {} | `{}` | {} | {:.3}% | {:.1} | {:.1} | {:.1} |",
                    role.label(),
                    r.comm,
                    r.threads,
                    r.total_cpu_pct,
                    r.total_vol_ctxt_per_sec,
                    per_thread_vol,
                    r.total_nonvol_ctxt_per_sec
                );
            }
        }
        let _ = writeln!(s);
    }
}

fn fmt_mib_opt(bytes: Option<u64>) -> String {
    match bytes {
        Some(b) => format!("{:.1}", (b as f64) / (1024.0 * 1024.0)),
        None => "n/a".into(),
    }
}

fn fmt_usize_opt(v: Option<usize>) -> String {
    match v {
        Some(n) => n.to_string(),
        None => "n/a".into(),
    }
}

fn yes_no(b: bool) -> &'static str {
    if b { "yes" } else { "no" }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::metrics::{IdleRoleStats, IdleWindowReport, ProcRole, ThreadWakeStats};

    use super::write_idle_table;

    #[test]
    fn idle_table_renders_thread_attribution_and_filters_silent_threads() {
        let mut roles = BTreeMap::new();
        roles.insert(
            ProcRole::AgentBusd,
            IdleRoleStats {
                procs: 4,
                mean_cpu_pct: 0.1,
                max_cpu_pct: 0.2,
                vol_ctxt_per_sec: 20.0,
                nonvol_ctxt_per_sec: 0.0,
                interrupt_wkups_per_sec: None,
                pkg_idle_wkups_per_sec: None,
            },
        );
        let mut thread_breakdown = BTreeMap::new();
        thread_breakdown.insert(
            ProcRole::AgentBusd,
            vec![
                ThreadWakeStats {
                    comm: "agent-busd".into(),
                    threads: 4,
                    total_cpu_pct: 0.12,
                    total_vol_ctxt_per_sec: 80.0,
                    total_nonvol_ctxt_per_sec: 0.0,
                },
                ThreadWakeStats {
                    comm: "silent-worker".into(),
                    threads: 8,
                    total_cpu_pct: 0.0,
                    total_vol_ctxt_per_sec: 0.0,
                    total_nonvol_ctxt_per_sec: 0.0,
                },
            ],
        );
        let w = IdleWindowReport {
            label: "Post-Close Idle".into(),
            window_secs: 5.0,
            supported: true,
            roles,
            thread_breakdown,
        };
        let mut md = String::new();
        write_idle_table(&mut md, &w);
        assert!(md.contains("`agent-busd` | 4 | 0.120% | 80.0 | 20.0 | 0.0 |"));
        assert!(!md.contains("silent-worker"));
    }

    #[test]
    fn idle_table_reports_na_when_unsupported() {
        let w = IdleWindowReport {
            label: "Post-Close Idle".into(),
            window_secs: 5.0,
            supported: false,
            roles: BTreeMap::new(),
            thread_breakdown: BTreeMap::new(),
        };
        let mut md = String::new();
        write_idle_table(&mut md, &w);
        assert!(md.contains("`n/a`"));
    }
}
