//! Pure diffing of tests, multisets, Cargo manifests/lockfiles, and pure-move classification.

use std::collections::{BTreeMap, BTreeSet};

use super::scan::{TestRecord, is_cfg_test_attr};
use super::{
    ApiSurfaceDelta, ChangeKind, DepChange, DepEntry, DependencyDelta, ItemSetDelta, LockPackage,
    LockPackageChange, MoveAnalysis, RenamedTest, SafetyLintDelta, TestDelta,
};

pub(super) fn diff_tests(base: &[TestRecord], head: &[TestRecord]) -> TestDelta {
    let mut head_by_qual: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (idx, t) in head.iter().enumerate() {
        head_by_qual.entry(&t.qualified).or_default().push(idx);
    }

    let mut matched_base = vec![false; base.len()];
    let mut matched_head = vec![false; head.len()];

    // Pass 1: exact normalized qualified-name match.
    for (bi, bt) in base.iter().enumerate() {
        if let Some(list) = head_by_qual.get_mut(bt.qualified.as_str())
            && let Some(pos) = list.iter().position(|&hi| !matched_head[hi])
        {
            let hi = list.remove(pos);
            matched_base[bi] = true;
            matched_head[hi] = true;
        }
    }

    let mut renamed = Vec::new();

    // Pass 2: same bare name AND identical body hash (clean module move).
    for (bi, bt) in base.iter().enumerate() {
        if matched_base[bi] {
            continue;
        }
        if let Some(hi) = head.iter().enumerate().find_map(|(hi, ht)| {
            (!matched_head[hi]
                && ht.bare == bt.bare
                && bt.body_hash != 0
                && ht.body_hash == bt.body_hash)
                .then_some(hi)
        }) {
            matched_base[bi] = true;
            matched_head[hi] = true;
            renamed.push(RenamedTest {
                from: bt.qualified.clone(),
                to: head[hi].qualified.clone(),
                same_body: true,
            });
        }
    }

    // Pass 3: identical non-zero body hash (renamed test function).
    for (bi, bt) in base.iter().enumerate() {
        if matched_base[bi] || bt.body_hash == 0 {
            continue;
        }
        if let Some(hi) = head
            .iter()
            .enumerate()
            .find_map(|(hi, ht)| (!matched_head[hi] && ht.body_hash == bt.body_hash).then_some(hi))
        {
            matched_base[bi] = true;
            matched_head[hi] = true;
            renamed.push(RenamedTest {
                from: bt.qualified.clone(),
                to: head[hi].qualified.clone(),
                same_body: true,
            });
        }
    }

    // Pass 4: unique bare name move with edited body.
    for (bi, bt) in base.iter().enumerate() {
        if matched_base[bi] {
            continue;
        }
        let candidates: Vec<usize> = head
            .iter()
            .enumerate()
            .filter_map(|(hi, ht)| (!matched_head[hi] && ht.bare == bt.bare).then_some(hi))
            .collect();
        if candidates.len() == 1 {
            let hi = candidates[0];
            matched_base[bi] = true;
            matched_head[hi] = true;
            renamed.push(RenamedTest {
                from: bt.qualified.clone(),
                to: head[hi].qualified.clone(),
                same_body: false,
            });
        }
    }

    let mut removed: Vec<String> = base
        .iter()
        .enumerate()
        .filter(|&(bi, _)| !matched_base[bi])
        .map(|(_, bt)| bt.qualified.clone())
        .collect();
    let mut added: Vec<String> = head
        .iter()
        .enumerate()
        .filter(|&(hi, _)| !matched_head[hi])
        .map(|(_, ht)| ht.qualified.clone())
        .collect();

    removed.sort();
    added.sort();
    renamed.sort_by(|a, b| a.from.cmp(&b.from).then_with(|| a.to.cmp(&b.to)));

    TestDelta {
        base_count: base.len(),
        head_count: head.len(),
        delta: head.len() as isize - base.len() as isize,
        added,
        removed,
        renamed,
    }
}

pub(super) fn diff_multiset(
    base: &BTreeMap<String, usize>,
    head: &BTreeMap<String, usize>,
) -> ItemSetDelta {
    let base_count: usize = base.values().sum();
    let head_count: usize = head.values().sum();
    let keys: BTreeSet<&str> = base.keys().chain(head.keys()).map(String::as_str).collect();

    let mut added = Vec::new();
    let mut removed = Vec::new();
    for k in keys {
        let b = *base.get(k).unwrap_or(&0);
        let h = *head.get(k).unwrap_or(&0);
        if h > b {
            for _ in 0..(h - b) {
                added.push(k.to_string());
            }
        } else if b > h {
            for _ in 0..(b - h) {
                removed.push(k.to_string());
            }
        }
    }

    ItemSetDelta {
        base_count,
        head_count,
        delta: head_count as isize - base_count as isize,
        added,
        removed,
    }
}

pub(super) fn diff_dependencies(
    base_files: &BTreeMap<String, String>,
    head_files: &BTreeMap<String, String>,
) -> DependencyDelta {
    let mut out = DependencyDelta::default();

    let manifests: BTreeSet<&str> = base_files
        .keys()
        .chain(head_files.keys())
        .filter(|p| *p == "Cargo.toml" || p.ends_with("/Cargo.toml"))
        .map(String::as_str)
        .collect();

    for manifest in manifests {
        let base_deps = base_files
            .get(manifest)
            .map(|s| parse_cargo_toml_deps(s))
            .unwrap_or_default();
        let head_deps = head_files
            .get(manifest)
            .map(|s| parse_cargo_toml_deps(s))
            .unwrap_or_default();

        let keys: BTreeSet<(&str, &str)> = base_deps
            .keys()
            .chain(head_deps.keys())
            .map(|(s, n)| (s.as_str(), n.as_str()))
            .collect();
        for (section, name) in keys {
            let key = (section.to_string(), name.to_string());
            match (base_deps.get(&key), head_deps.get(&key)) {
                (None, Some(spec)) => out.cargo_toml_added.push(DepEntry {
                    manifest: manifest.to_string(),
                    section: section.to_string(),
                    name: name.to_string(),
                    spec: spec.clone(),
                }),
                (Some(spec), None) => out.cargo_toml_removed.push(DepEntry {
                    manifest: manifest.to_string(),
                    section: section.to_string(),
                    name: name.to_string(),
                    spec: spec.clone(),
                }),
                (Some(before), Some(after)) if before != after => {
                    out.cargo_toml_changed.push(DepChange {
                        manifest: manifest.to_string(),
                        section: section.to_string(),
                        name: name.to_string(),
                        before: before.clone(),
                        after: after.clone(),
                    });
                }
                _ => {}
            }
        }
    }

    let locks: BTreeSet<&str> = base_files
        .keys()
        .chain(head_files.keys())
        .filter(|p| *p == "Cargo.lock" || p.ends_with("/Cargo.lock"))
        .map(String::as_str)
        .collect();

    for lock in locks {
        let base_pkgs = base_files
            .get(lock)
            .map(|s| parse_cargo_lock_packages(s))
            .unwrap_or_default();
        let head_pkgs = head_files
            .get(lock)
            .map(|s| parse_cargo_lock_packages(s))
            .unwrap_or_default();

        let base_set: BTreeSet<LockPackage> = base_pkgs.into_iter().collect();
        let head_set: BTreeSet<LockPackage> = head_pkgs.into_iter().collect();

        let mut only_base: BTreeMap<String, Vec<LockPackage>> = BTreeMap::new();
        for p in base_set.difference(&head_set) {
            only_base.entry(p.name.clone()).or_default().push(p.clone());
        }
        let mut only_head: BTreeMap<String, Vec<LockPackage>> = BTreeMap::new();
        for p in head_set.difference(&base_set) {
            only_head.entry(p.name.clone()).or_default().push(p.clone());
        }

        let all_names: BTreeSet<String> =
            only_base.keys().chain(only_head.keys()).cloned().collect();
        for name in all_names {
            let b_list = only_base.remove(&name).unwrap_or_default();
            let h_list = only_head.remove(&name).unwrap_or_default();
            if b_list.len() == 1 && h_list.len() == 1 {
                out.cargo_lock_changed.push(LockPackageChange {
                    name,
                    before_version: b_list[0].version.clone(),
                    after_version: h_list[0].version.clone(),
                    before_source: b_list[0].source.clone(),
                    after_source: h_list[0].source.clone(),
                });
            } else {
                out.cargo_lock_removed.extend(b_list);
                out.cargo_lock_added.extend(h_list);
            }
        }
    }

    out.cargo_toml_added.sort();
    out.cargo_toml_removed.sort();
    out.cargo_toml_changed.sort();
    out.cargo_lock_added.sort();
    out.cargo_lock_removed.sort();
    out.cargo_lock_changed.sort();
    out
}

fn parse_cargo_toml_deps(src: &str) -> BTreeMap<(String, String), String> {
    let mut out = BTreeMap::new();
    let Ok(val) = toml::from_str::<toml::Value>(src) else {
        return out;
    };
    let Some(root) = val.as_table() else {
        return out;
    };

    let mut collect_table = |section: &str, tbl: &toml::map::Map<String, toml::Value>| {
        for (name, spec) in tbl {
            out.insert((section.to_string(), name.clone()), canonical_toml(spec));
        }
    };

    for sec in ["dependencies", "dev-dependencies", "build-dependencies"] {
        if let Some(tbl) = root.get(sec).and_then(toml::Value::as_table) {
            collect_table(sec, tbl);
        }
    }
    if let Some(ws) = root.get("workspace").and_then(toml::Value::as_table)
        && let Some(tbl) = ws.get("dependencies").and_then(toml::Value::as_table)
    {
        collect_table("workspace.dependencies", tbl);
    }
    if let Some(targets) = root.get("target").and_then(toml::Value::as_table) {
        for (cfg, cfg_val) in targets {
            let Some(cfg_tbl) = cfg_val.as_table() else {
                continue;
            };
            for sec in ["dependencies", "dev-dependencies", "build-dependencies"] {
                if let Some(tbl) = cfg_tbl.get(sec).and_then(toml::Value::as_table) {
                    collect_table(&format!("target.{cfg}.{sec}"), tbl);
                }
            }
        }
    }
    out
}

fn canonical_toml(v: &toml::Value) -> String {
    match v {
        toml::Value::String(s) => format!("{s:?}"),
        toml::Value::Integer(i) => i.to_string(),
        toml::Value::Float(f) => f.to_string(),
        toml::Value::Boolean(b) => b.to_string(),
        toml::Value::Datetime(d) => d.to_string(),
        toml::Value::Array(arr) => {
            let parts: Vec<String> = arr.iter().map(canonical_toml).collect();
            format!("[{}]", parts.join(", "))
        }
        toml::Value::Table(tbl) => {
            let mut sorted: Vec<(&String, &toml::Value)> = tbl.iter().collect();
            sorted.sort_by(|a, b| a.0.cmp(b.0));
            let parts: Vec<String> = sorted
                .into_iter()
                .map(|(k, val)| format!("{k} = {}", canonical_toml(val)))
                .collect();
            format!("{{ {} }}", parts.join(", "))
        }
    }
}

fn parse_cargo_lock_packages(src: &str) -> Vec<LockPackage> {
    let Ok(val) = toml::from_str::<toml::Value>(src) else {
        return Vec::new();
    };
    let Some(pkgs) = val.get("package").and_then(toml::Value::as_array) else {
        return Vec::new();
    };
    pkgs.iter()
        .filter_map(|p| {
            let tbl = p.as_table()?;
            let name = tbl.get("name")?.as_str()?.to_string();
            let version = tbl.get("version")?.as_str()?.to_string();
            let source = tbl
                .get("source")
                .and_then(toml::Value::as_str)
                .map(ToString::to_string);
            Some(LockPackage {
                name,
                version,
                source,
            })
        })
        .collect()
}

fn semantic_code_lines(src: &str) -> BTreeMap<String, usize> {
    let mut lines = BTreeMap::new();
    for raw in src.lines() {
        let trimmed = raw.trim();
        if trimmed.is_empty()
            || trimmed == "{"
            || trimmed == "}"
            || trimmed == "#[cfg(test)]"
            || trimmed.starts_with("//")
            || trimmed.starts_with("/*")
            || trimmed.starts_with('*')
            || trimmed == "*/"
            || trimmed.starts_with("use ")
            || trimmed.starts_with("pub use ")
            || trimmed.starts_with("pub(crate) use ")
            || trimmed.starts_with("pub(super) use ")
            || (trimmed.starts_with("mod ") && (trimmed.ends_with(';') || trimmed.ends_with('{')))
            || (trimmed.starts_with("pub mod ")
                && (trimmed.ends_with(';') || trimmed.ends_with('{')))
            || (trimmed.starts_with("pub(crate) mod ")
                && (trimmed.ends_with(';') || trimmed.ends_with('{')))
            || (trimmed.starts_with("pub(super) mod ")
                && (trimmed.ends_with(';') || trimmed.ends_with('{')))
        {
            continue;
        }
        *lines.entry(trimmed.to_string()).or_insert(0) += 1;
    }
    lines
}

pub(super) fn classify_move_vs_rewrite(
    base_rs: &BTreeMap<&str, &str>,
    head_rs: &BTreeMap<&str, &str>,
    tests: &TestDelta,
    safety: &SafetyLintDelta,
    deps: &DependencyDelta,
    api: &ApiSurfaceDelta,
) -> MoveAnalysis {
    if base_rs.is_empty() && head_rs.is_empty() {
        return MoveAnalysis {
            kind: ChangeKind::NoRustChanges,
            removed_code_lines: 0,
            added_code_lines: 0,
            matched_moved_lines: 0,
            move_ratio_pct: 100,
            reasons: vec!["no Rust source files changed".to_string()],
        };
    }

    let all_paths: BTreeSet<&str> = base_rs.keys().chain(head_rs.keys()).copied().collect();
    let mut removed_bag: BTreeMap<String, usize> = BTreeMap::new();
    let mut added_bag: BTreeMap<String, usize> = BTreeMap::new();

    for path in all_paths {
        let b_lines = base_rs
            .get(path)
            .map(|s| semantic_code_lines(s))
            .unwrap_or_default();
        let h_lines = head_rs
            .get(path)
            .map(|s| semantic_code_lines(s))
            .unwrap_or_default();
        let keys: BTreeSet<&str> = b_lines
            .keys()
            .chain(h_lines.keys())
            .map(String::as_str)
            .collect();
        for k in keys {
            let bc = *b_lines.get(k).unwrap_or(&0);
            let hc = *h_lines.get(k).unwrap_or(&0);
            if bc > hc {
                *removed_bag.entry(k.to_string()).or_insert(0) += bc - hc;
            } else if hc > bc {
                *added_bag.entry(k.to_string()).or_insert(0) += hc - bc;
            }
        }
    }

    let removed_code_lines: usize = removed_bag.values().sum();
    let added_code_lines: usize = added_bag.values().sum();
    let mut matched_moved_lines = 0usize;
    for (line, &rc) in &removed_bag {
        if let Some(&ac) = added_bag.get(line) {
            matched_moved_lines += rc.min(ac);
        }
    }

    let denom = removed_code_lines.max(added_code_lines);
    let move_ratio_pct = matched_moved_lines
        .saturating_mul(100)
        .checked_div(denom)
        .map_or(100, |pct| pct.min(100)) as u8;

    let zero_test_drift = tests.delta == 0 && tests.added.is_empty() && tests.removed.is_empty();
    let zero_safety_drift = safety.unsafe_usages.delta == 0
        && safety.safety_comments.delta == 0
        && safety.allow_attrs.delta == 0
        && safety.expect_attrs.delta == 0
        && safety.test_sleeps.delta == 0;
    let zero_dep_drift = deps.is_empty();
    let non_test_cfg_changed = api
        .cfg_attrs
        .added
        .iter()
        .chain(api.cfg_attrs.removed.iter())
        .any(|c| !is_cfg_test_attr(c));
    let zero_attr_drift = api.serde_attrs.is_neutral() && !non_test_cfg_changed;

    let mut reasons = Vec::new();
    let kind = if denom == 0 {
        reasons.push("only comments, imports, or module declarations changed".to_string());
        if zero_test_drift && zero_safety_drift && zero_dep_drift && zero_attr_drift {
            ChangeKind::PureMove
        } else {
            ChangeKind::MostlyMove
        }
    } else if move_ratio_pct >= 95
        && zero_test_drift
        && zero_safety_drift
        && zero_dep_drift
        && zero_attr_drift
    {
        reasons.push(format!(
            "{move_ratio_pct}% of changed Rust lines matched identically across files"
        ));
        reasons.push("zero test, safety/lint, dependency, #[serde], or #[cfg] drift".to_string());
        ChangeKind::PureMove
    } else if move_ratio_pct >= 75 && removed_code_lines > 0 && added_code_lines > 0 {
        reasons.push(format!(
            "{move_ratio_pct}% of changed Rust lines matched across files"
        ));
        if !zero_test_drift {
            reasons.push(format!("test delta {:+}", tests.delta));
        }
        if !zero_safety_drift {
            reasons.push("safety/lint marker count changed".to_string());
        }
        if !zero_dep_drift {
            reasons.push("Cargo dependency manifests changed".to_string());
        }
        if !zero_attr_drift {
            reasons.push("#[serde] or non-test #[cfg] attributes changed".to_string());
        }
        ChangeKind::MostlyMove
    } else {
        if removed_code_lines == 0 && added_code_lines > 0 {
            reasons.push(format!(
                "net-new Rust code ({added_code_lines} lines added, 0 removed)"
            ));
        } else {
            reasons.push(format!(
                "only {move_ratio_pct}% of changed Rust lines matched as moved ({matched_moved_lines}/{denom})"
            ));
        }
        ChangeKind::Rewrite
    };

    MoveAnalysis {
        kind,
        removed_code_lines,
        added_code_lines,
        matched_moved_lines,
        move_ratio_pct,
        reasons,
    }
}
