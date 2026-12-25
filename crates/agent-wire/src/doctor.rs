//! Typed wire contract for `OP_DOCTOR` (`agent doctor --host | --fleet`) and
//! explicit remote `agent practice apply --host | --fleet` over `OP_PRACTICE`.
//!
//! Strictly `serde` + `serde_json` only (zero Tokio, Zenoh, SQLite, or I/O),
//! so both `agent-bus` and future Rust UIs can import these report types
//! directly.

use serde::{Deserialize, Serialize};

use crate::serde_helpers::{is_false, null_default};

/// Bus RPC operation name for cross-host read-only host health audits
/// (`agent doctor --host <H> | --fleet`).
pub const OP_DOCTOR: &str = "doctor";

/// Severity/outcome of one [`DoctorCheck`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DoctorStatus {
    #[default]
    Ok,
    Info,
    Warn,
    Fail,
}

impl DoctorStatus {
    /// Fixed-width uppercase label used by plain-text doctor reports.
    pub const fn tag(self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Fail => "FAIL",
        }
    }
}

/// One individual health check in a [`DoctorReport`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoctorCheck {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default)]
    pub status: DoctorStatus,
    #[serde(default, deserialize_with = "null_default")]
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix_hint: Option<String>,
}

/// Request sent over `OP_DOCTOR`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoctorRequest {
    #[serde(default, skip_serializing_if = "is_false")]
    pub strict: bool,
}

/// Structured host health report returned by `agent doctor [--host <H>]` and
/// `OP_DOCTOR`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoctorReport {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub os: String,
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub warnings: usize,
    #[serde(default)]
    pub failures: usize,
    #[serde(default, deserialize_with = "null_default")]
    pub checks: Vec<DoctorCheck>,
    /// Non-empty when a remote host could not be reached or failed to answer
    /// `OP_DOCTOR` (e.g. inside [`FleetDoctorReport`]).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
}

impl DoctorReport {
    /// Summarizes `checks` for `host` on `os`, applying `--strict` (warnings
    /// also set `ok = false`).
    pub fn from_checks(
        host: impl Into<String>,
        os: impl Into<String>,
        checks: Vec<DoctorCheck>,
        strict: bool,
    ) -> Self {
        let warnings = checks
            .iter()
            .filter(|c| c.status == DoctorStatus::Warn)
            .count();
        let failures = checks
            .iter()
            .filter(|c| c.status == DoctorStatus::Fail)
            .count();
        Self {
            host: host.into(),
            os: os.into(),
            ok: failures == 0 && (!strict || warnings == 0),
            warnings,
            failures,
            checks,
            error: String::new(),
        }
    }

    /// Builds a failed report for a peer host that could not be queried over
    /// `OP_DOCTOR`.
    pub fn unreachable(host: impl Into<String>, error: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            os: String::new(),
            ok: false,
            warnings: 0,
            failures: 1,
            checks: Vec::new(),
            error: error.into(),
        }
    }

    /// Recomputes `warnings`, `failures`, and `ok` directly from `checks` and
    /// `error` under `strict`, never trusting caller- or peer-supplied totals.
    pub fn recompute_counts(&mut self, strict: bool) {
        if !self.error.is_empty() {
            self.warnings = self
                .checks
                .iter()
                .filter(|c| c.status == DoctorStatus::Warn)
                .count();
            self.failures = self
                .checks
                .iter()
                .filter(|c| c.status == DoctorStatus::Fail)
                .count()
                .max(1);
            self.ok = false;
            return;
        }
        self.warnings = self
            .checks
            .iter()
            .filter(|c| c.status == DoctorStatus::Warn)
            .count();
        self.failures = self
            .checks
            .iter()
            .filter(|c| c.status == DoctorStatus::Fail)
            .count();
        self.ok = self.failures == 0 && (!strict || self.warnings == 0);
    }

    /// Recomputes `ok` under `strict` from the checks and error state.
    pub fn is_ok_for(&self, strict: bool) -> bool {
        if !self.error.is_empty() {
            return false;
        }
        let failures = self
            .checks
            .iter()
            .filter(|c| c.status == DoctorStatus::Fail)
            .count();
        let warnings = self
            .checks
            .iter()
            .filter(|c| c.status == DoctorStatus::Warn)
            .count();
        failures == 0 && (!strict || warnings == 0)
    }
}

/// Multi-host health audit report returned by `agent doctor --fleet [--json]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetDoctorReport {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub warnings: usize,
    #[serde(default)]
    pub failures: usize,
    #[serde(default)]
    pub unreachable: usize,
    #[serde(default, deserialize_with = "null_default")]
    pub hosts: Vec<DoctorReport>,
}

impl FleetDoctorReport {
    /// Aggregates individual host reports into one fleet-wide report,
    /// recounting each host's `warnings`, `failures`, and `ok` from its checks.
    pub fn from_hosts(mut hosts: Vec<DoctorReport>, strict: bool) -> Self {
        for h in &mut hosts {
            h.recompute_counts(strict);
        }
        let warnings: usize = hosts.iter().map(|h| h.warnings).sum();
        let failures: usize = hosts.iter().map(|h| h.failures).sum();
        let unreachable = hosts.iter().filter(|h| !h.error.is_empty()).count();
        let ok = hosts.iter().all(|h| h.ok);
        Self {
            ok,
            warnings,
            failures,
            unreachable,
            hosts,
        }
    }
}

/// Explicit remote materialization request carried by `OP_PRACTICE`'s `apply`
/// action (`agent practice apply --host <H> | --fleet`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeApplyRequest {
    #[serde(default, skip_serializing_if = "is_false")]
    pub dry_run: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub force: bool,
}

/// One action taken (or planned under `--dry-run`) during practice
/// materialization. Wire-identical to `agent_practice::materialize::ApplyChange`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PracticeApplyChange {
    Write {
        #[serde(default, deserialize_with = "null_default")]
        path: String,
        #[serde(default, deserialize_with = "null_default")]
        harness: String,
        #[serde(default)]
        bytes: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        backup: Option<String>,
    },
    Link {
        #[serde(default, deserialize_with = "null_default")]
        link: String,
        #[serde(default, deserialize_with = "null_default")]
        target: String,
        #[serde(default, deserialize_with = "null_default")]
        harness: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        backup: Option<String>,
    },
    Remove {
        #[serde(default, deserialize_with = "null_default")]
        path: String,
        #[serde(default, deserialize_with = "null_default")]
        harness: String,
    },
    Unchanged {
        #[serde(default, deserialize_with = "null_default")]
        path: String,
        #[serde(default, deserialize_with = "null_default")]
        harness: String,
    },
}

/// Structured reply for `OP_PRACTICE`'s `apply` action and
/// `agent practice apply [--host <H>] [--json]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PracticeApplyResponse {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub store_id: String,
    #[serde(default)]
    pub practice_ver: u64,
    #[serde(default, deserialize_with = "null_default")]
    pub content_sha256: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub dry_run: bool,
    #[serde(default, deserialize_with = "null_default")]
    pub harnesses: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub changes: Vec<PracticeApplyChange>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub conflicts: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
}

impl PracticeApplyResponse {
    /// Count of non-`Unchanged` actions in `changes`.
    pub fn mutation_count(&self) -> usize {
        self.changes
            .iter()
            .filter(|c| !matches!(c, PracticeApplyChange::Unchanged { .. }))
            .count()
    }

    /// Builds an error response for a host that could not apply practice (for
    /// example unreachable or missing snapshot in a fleet sweep).
    pub fn error_for_host(host: impl Into<String>, error: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            error: error.into(),
            ..Default::default()
        }
    }

    /// True when the host succeeded without an RPC/apply error and without
    /// unresolved unmanaged-file conflicts.
    pub fn is_ok(&self) -> bool {
        self.error.is_empty() && self.conflicts.is_empty()
    }
}

/// Multi-host practice apply report returned by
/// `agent practice apply --fleet [--dry-run] [--force] [--json]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetPracticeApplyReport {
    #[serde(default)]
    pub ok: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub dry_run: bool,
    #[serde(default, deserialize_with = "null_default")]
    pub hosts: Vec<PracticeApplyResponse>,
}

impl FleetPracticeApplyReport {
    /// Aggregates per-host practice apply responses into a fleet report.
    pub fn from_hosts(hosts: Vec<PracticeApplyResponse>, dry_run: bool) -> Self {
        let ok = hosts.iter().all(PracticeApplyResponse::is_ok);
        Self { ok, dry_run, hosts }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doctor_report_round_trips_and_honors_strict() {
        let req = DoctorRequest { strict: true };
        let req_json = serde_json::to_string(&req).unwrap();
        assert_eq!(req_json, r#"{"strict":true}"#);
        assert_eq!(
            serde_json::from_str::<DoctorRequest>(&req_json).unwrap(),
            req
        );
        assert_eq!(
            serde_json::to_string(&DoctorRequest::default()).unwrap(),
            "{}"
        );

        let checks = vec![
            DoctorCheck {
                id: "config".into(),
                status: DoctorStatus::Ok,
                summary: "valid".into(),
                detail: None,
                fix_hint: None,
            },
            DoctorCheck {
                id: "termd".into(),
                status: DoctorStatus::Warn,
                summary: "1 drift".into(),
                detail: Some("brain stale".into()),
                fix_hint: Some("g3d upgrade".into()),
            },
        ];
        let rep = DoctorReport::from_checks("node-a", "linux", checks.clone(), false);
        assert!(rep.ok);
        assert_eq!(rep.warnings, 1);
        assert_eq!(rep.failures, 0);
        let wire = serde_json::to_string(&rep).unwrap();
        assert!(!wire.contains("\"error\""), "{wire}");
        assert_eq!(serde_json::from_str::<DoctorReport>(&wire).unwrap(), rep);

        let strict_rep = DoctorReport::from_checks("node-a", "linux", checks, true);
        assert!(!strict_rep.ok);
    }

    #[test]
    fn fleet_doctor_report_aggregates_unreachable_hosts() {
        let ok_host = DoctorReport::from_checks(
            "node-a",
            "linux",
            vec![DoctorCheck {
                id: "config".into(),
                status: DoctorStatus::Ok,
                summary: "ok".into(),
                detail: None,
                fix_hint: None,
            }],
            false,
        );
        let down_host = DoctorReport::unreachable("node-b", "no bus answering");
        let fleet = FleetDoctorReport::from_hosts(vec![ok_host, down_host], false);
        assert!(!fleet.ok);
        assert_eq!(fleet.unreachable, 1);
        assert_eq!(fleet.failures, 1);
        let raw = serde_json::to_string(&fleet).unwrap();
        let back: FleetDoctorReport = serde_json::from_str(&raw).unwrap();
        assert_eq!(back, fleet);
    }

    #[test]
    fn recompute_counts_overrides_mismatched_remote_totals() {
        let mut forged = DoctorReport {
            host: "leaf".into(),
            os: "linux".into(),
            ok: true,
            warnings: 99,
            failures: 0,
            checks: vec![
                DoctorCheck {
                    id: "bus".into(),
                    status: DoctorStatus::Fail,
                    summary: "stopped".into(),
                    detail: None,
                    fix_hint: None,
                },
                DoctorCheck {
                    id: "practice".into(),
                    status: DoctorStatus::Warn,
                    summary: "drift".into(),
                    detail: None,
                    fix_hint: None,
                },
            ],
            error: String::new(),
        };
        assert!(!forged.is_ok_for(false));
        forged.recompute_counts(false);
        assert_eq!(forged.warnings, 1);
        assert_eq!(forged.failures, 1);
        assert!(!forged.ok);

        let spoofed_ok = DoctorReport {
            host: "leaf-2".into(),
            os: "linux".into(),
            ok: true,
            warnings: 0,
            failures: 0,
            checks: vec![DoctorCheck {
                id: "config".into(),
                status: DoctorStatus::Warn,
                summary: "warn".into(),
                detail: None,
                fix_hint: None,
            }],
            error: String::new(),
        };
        let fleet = FleetDoctorReport::from_hosts(vec![spoofed_ok], true);
        assert_eq!(fleet.warnings, 1);
        assert_eq!(fleet.failures, 0);
        assert!(!fleet.ok);
    }

    #[test]
    fn practice_apply_request_and_response_round_trip() {
        let req = PracticeApplyRequest {
            dry_run: true,
            force: false,
        };
        assert_eq!(serde_json::to_string(&req).unwrap(), r#"{"dry_run":true}"#);
        assert_eq!(
            serde_json::from_str::<PracticeApplyRequest>("{}").unwrap(),
            PracticeApplyRequest::default()
        );

        let resp = PracticeApplyResponse {
            host: "leaf-1".into(),
            store_id: "fleet-practice".into(),
            practice_ver: 12,
            content_sha256: "abcdef012345".into(),
            dry_run: true,
            harnesses: vec!["claude".into(), "agy".into()],
            changes: vec![
                PracticeApplyChange::Write {
                    path: "/srv/sandbox/.claude/CLAUDE.md".into(),
                    harness: "claude".into(),
                    bytes: 4096,
                    backup: None,
                },
                PracticeApplyChange::Unchanged {
                    path: "/srv/sandbox/.gemini/plugin.json".into(),
                    harness: "agy".into(),
                },
            ],
            conflicts: Vec::new(),
            error: String::new(),
        };
        assert_eq!(resp.mutation_count(), 1);
        assert!(resp.is_ok());
        let raw = serde_json::to_string(&resp).unwrap();
        assert!(!raw.contains("\"error\""), "{raw}");
        assert!(!raw.contains("\"conflicts\""), "{raw}");
        let back: PracticeApplyResponse = serde_json::from_str(&raw).unwrap();
        assert_eq!(back, resp);

        let fleet = FleetPracticeApplyReport::from_hosts(
            vec![
                resp,
                PracticeApplyResponse::error_for_host("leaf-2", "unreachable"),
            ],
            true,
        );
        assert!(!fleet.ok);
        let fraw = serde_json::to_string(&fleet).unwrap();
        assert_eq!(
            serde_json::from_str::<FleetPracticeApplyReport>(&fraw).unwrap(),
            fleet
        );
    }
}
