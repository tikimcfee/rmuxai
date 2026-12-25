//! Pure diffing of tests, multisets, Cargo manifests/lockfiles, and pure-move classification.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use super::scan::{
    ExternalModMount, TestRecord, skip_quoted_string, try_skip_char_literal, try_skip_raw_string,
};
use super::{
    ApiSurfaceDelta, ChangeKind, DepChange, DepEntry, DependencyDelta, ItemSetDelta, LockPackage,
    LockPackageChange, ModifiedTest, MoveAnalysis, RenamedTest, SafetyLintDelta, TestDelta,
};

fn attr_diff(bt: &TestRecord, ht: &TestRecord) -> (Vec<String>, Vec<String>) {
    let attrs_added: Vec<String> = ht
        .attrs
        .iter()
        .filter(|a| !bt.attrs.contains(a))
        .cloned()
        .collect();
    let attrs_removed: Vec<String> = bt
        .attrs
        .iter()
        .filter(|a| !ht.attrs.contains(a))
        .cloned()
        .collect();
    (attrs_added, attrs_removed)
}

pub(super) fn diff_tests(base: &[TestRecord], head: &[TestRecord]) -> TestDelta {
    let mut head_by_qual: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (idx, t) in head.iter().enumerate() {
        head_by_qual.entry(&t.qualified).or_default().push(idx);
    }

    let mut matched_base = vec![false; base.len()];
    let mut matched_head = vec![false; head.len()];
    let mut modified = Vec::new();

    // Pass 1: exact normalized qualified-name match, checking body hash & attributes!
    for (bi, bt) in base.iter().enumerate() {
        if let Some(list) = head_by_qual.get_mut(bt.qualified.as_str())
            && let Some(pos) = list.iter().position(|&hi| !matched_head[hi])
        {
            let hi = list.remove(pos);
            matched_base[bi] = true;
            matched_head[hi] = true;
            let ht = &head[hi];
            let body_changed = bt.body_hash != ht.body_hash;
            let (attrs_added, attrs_removed) = attr_diff(bt, ht);
            if body_changed || !attrs_added.is_empty() || !attrs_removed.is_empty() {
                modified.push(ModifiedTest {
                    name: bt.qualified.clone(),
                    body_changed,
                    attrs_added,
                    attrs_removed,
                });
            }
        }
    }

    let mut renamed = Vec::new();

    // Pass 2a: same bare name AND identical body hash AND identical attrs (clean module move).
    for (bi, bt) in base.iter().enumerate() {
        if matched_base[bi] {
            continue;
        }
        if let Some(hi) = head.iter().enumerate().find_map(|(hi, ht)| {
            (!matched_head[hi]
                && ht.bare == bt.bare
                && bt.body_hash != 0
                && ht.body_hash == bt.body_hash
                && ht.attrs == bt.attrs)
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

    // Pass 2b: same bare name AND identical body hash, but changed attributes (`#[ignore]`, etc.).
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
            let ht = &head[hi];
            let (attrs_added, attrs_removed) = attr_diff(bt, ht);
            renamed.push(RenamedTest {
                from: bt.qualified.clone(),
                to: ht.qualified.clone(),
                same_body: true,
            });
            if !attrs_added.is_empty() || !attrs_removed.is_empty() {
                modified.push(ModifiedTest {
                    name: ht.qualified.clone(),
                    body_changed: false,
                    attrs_added,
                    attrs_removed,
                });
            }
        }
    }

    // Pass 3a: identical non-zero body hash AND identical attrs (renamed test function).
    for (bi, bt) in base.iter().enumerate() {
        if matched_base[bi] || bt.body_hash == 0 {
            continue;
        }
        if let Some(hi) = head.iter().enumerate().find_map(|(hi, ht)| {
            (!matched_head[hi] && ht.body_hash == bt.body_hash && ht.attrs == bt.attrs)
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

    // Pass 3b: identical non-zero body hash with attribute drift.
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
            let ht = &head[hi];
            let (attrs_added, attrs_removed) = attr_diff(bt, ht);
            renamed.push(RenamedTest {
                from: bt.qualified.clone(),
                to: ht.qualified.clone(),
                same_body: true,
            });
            if !attrs_added.is_empty() || !attrs_removed.is_empty() {
                modified.push(ModifiedTest {
                    name: ht.qualified.clone(),
                    body_changed: false,
                    attrs_added,
                    attrs_removed,
                });
            }
        }
    }

    // Pass 4: unique bare name move with edited body (and optional attr drift).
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
            let ht = &head[hi];
            let (attrs_added, attrs_removed) = attr_diff(bt, ht);
            renamed.push(RenamedTest {
                from: bt.qualified.clone(),
                to: ht.qualified.clone(),
                same_body: false,
            });
            if !attrs_added.is_empty() || !attrs_removed.is_empty() {
                modified.push(ModifiedTest {
                    name: ht.qualified.clone(),
                    body_changed: true,
                    attrs_added,
                    attrs_removed,
                });
            }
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
    modified.sort_by(|a, b| a.name.cmp(&b.name));

    TestDelta {
        base_count: base.len(),
        head_count: head.len(),
        delta: head.len() as isize - base.len() as isize,
        added,
        removed,
        renamed,
        modified,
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
        let base_deps = match base_files.get(manifest) {
            Some(s) => match parse_cargo_toml_entries(s) {
                Ok(m) => m,
                Err(e) => {
                    out.parse_errors.push(format!("base {manifest}: {e}"));
                    BTreeMap::new()
                }
            },
            None => BTreeMap::new(),
        };
        let head_deps = match head_files.get(manifest) {
            Some(s) => match parse_cargo_toml_entries(s) {
                Ok(m) => m,
                Err(e) => {
                    out.parse_errors.push(format!("head {manifest}: {e}"));
                    BTreeMap::new()
                }
            },
            None => BTreeMap::new(),
        };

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
        let base_pkgs = match base_files.get(lock) {
            Some(s) => match parse_cargo_lock_packages(s) {
                Ok(v) => v,
                Err(e) => {
                    out.parse_errors.push(format!("base {lock}: {e}"));
                    Vec::new()
                }
            },
            None => Vec::new(),
        };
        let head_pkgs = match head_files.get(lock) {
            Some(s) => match parse_cargo_lock_packages(s) {
                Ok(v) => v,
                Err(e) => {
                    out.parse_errors.push(format!("head {lock}: {e}"));
                    Vec::new()
                }
            },
            None => Vec::new(),
        };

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
                    before_checksum: b_list[0].checksum.clone(),
                    after_checksum: h_list[0].checksum.clone(),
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
    out.parse_errors.sort();
    out
}

fn parse_cargo_toml_entries(src: &str) -> Result<BTreeMap<(String, String), String>, String> {
    fn collect_table(
        out: &mut BTreeMap<(String, String), String>,
        section: &str,
        tbl: &toml::map::Map<String, toml::Value>,
    ) {
        for (name, spec) in tbl {
            out.insert((section.to_string(), name.clone()), canonical_toml(spec));
        }
    }

    let val = toml::from_str::<toml::Value>(src).map_err(|e| e.to_string())?;
    let Some(root) = val.as_table() else {
        return Ok(BTreeMap::new());
    };
    let mut out = BTreeMap::new();

    for sec in [
        "dependencies",
        "dev-dependencies",
        "build-dependencies",
        "features",
        "lints",
        "lib",
    ] {
        if let Some(tbl) = root.get(sec).and_then(toml::Value::as_table) {
            collect_table(&mut out, sec, tbl);
        }
    }
    if let Some(ws) = root.get("workspace").and_then(toml::Value::as_table) {
        if let Some(tbl) = ws.get("dependencies").and_then(toml::Value::as_table) {
            collect_table(&mut out, "workspace.dependencies", tbl);
        }
        if let Some(tbl) = ws.get("lints").and_then(toml::Value::as_table) {
            collect_table(&mut out, "workspace.lints", tbl);
        }
        for key in ["members", "default-members", "exclude"] {
            if let Some(v) = ws.get(key) {
                out.insert(
                    ("workspace".to_string(), key.to_string()),
                    canonical_toml(v),
                );
            }
        }
    }
    if let Some(pkg) = root.get("package").and_then(toml::Value::as_table) {
        for key in [
            "edition",
            "autotests",
            "autobenches",
            "autobins",
            "autoexamples",
        ] {
            if let Some(v) = pkg.get(key) {
                out.insert(("package".to_string(), key.to_string()), canonical_toml(v));
            }
        }
    }
    if let Some(profiles) = root.get("profile").and_then(toml::Value::as_table) {
        for (prof_name, prof_val) in profiles {
            if let Some(tbl) = prof_val.as_table() {
                collect_table(&mut out, &format!("profile.{prof_name}"), tbl);
            }
        }
    }
    if let Some(patches) = root.get("patch").and_then(toml::Value::as_table) {
        for (source, patch_val) in patches {
            if let Some(tbl) = patch_val.as_table() {
                collect_table(&mut out, &format!("patch.{source}"), tbl);
            }
        }
    }
    if let Some(targets) = root.get("target").and_then(toml::Value::as_table) {
        for (cfg, cfg_val) in targets {
            let Some(cfg_tbl) = cfg_val.as_table() else {
                continue;
            };
            for sec in ["dependencies", "dev-dependencies", "build-dependencies"] {
                if let Some(tbl) = cfg_tbl.get(sec).and_then(toml::Value::as_table) {
                    collect_table(&mut out, &format!("target.{cfg}.{sec}"), tbl);
                }
            }
        }
    }
    for array_sec in ["test", "bench"] {
        if let Some(items) = root.get(array_sec).and_then(toml::Value::as_array) {
            for (idx, t) in items.iter().enumerate() {
                let name = t
                    .as_table()
                    .and_then(|tb| tb.get("name"))
                    .and_then(toml::Value::as_str)
                    .map(ToString::to_string)
                    .unwrap_or_else(|| format!("#{idx}"));
                out.insert((array_sec.to_string(), name), canonical_toml(t));
            }
        }
    }
    Ok(out)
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

fn parse_cargo_lock_packages(src: &str) -> Result<Vec<LockPackage>, String> {
    let val = toml::from_str::<toml::Value>(src).map_err(|e| e.to_string())?;
    let Some(pkgs) = val.get("package").and_then(toml::Value::as_array) else {
        return Ok(Vec::new());
    };
    Ok(pkgs
        .iter()
        .filter_map(|p| {
            let tbl = p.as_table()?;
            let name = tbl.get("name")?.as_str()?.to_string();
            let version = tbl.get("version")?.as_str()?.to_string();
            let source = tbl
                .get("source")
                .and_then(toml::Value::as_str)
                .map(ToString::to_string);
            let checksum = tbl
                .get("checksum")
                .and_then(toml::Value::as_str)
                .map(ToString::to_string);
            Some(LockPackage {
                name,
                version,
                source,
                checksum,
            })
        })
        .collect())
}

/// Strips `//` line comments and nested `/* ... */` block comments accurately while preserving
/// string/raw-string/char literals and code lines (including lines starting with `*`, such as
/// `*x += 1;`). Returns `(line_text, starts_in_string)` so downstream glue filtering never treats
/// text inside a multi-line string literal (e.g. a line starting with `use `) as Rust import glue.
fn strip_rust_comments_by_line(src: &str) -> Vec<(String, bool)> {
    fn push_literal_chunk(
        lines: &mut Vec<(String, bool)>,
        cur: &mut String,
        cur_in_str: &mut bool,
        chunk: &str,
    ) {
        for ch in chunk.chars() {
            if ch == '\n' {
                lines.push((std::mem::take(cur), *cur_in_str));
                *cur_in_str = true;
            } else {
                cur.push(ch);
            }
        }
    }

    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut lines = Vec::new();
    let mut cur = String::new();
    let mut cur_in_str = false;
    let mut i = 0;

    while i < n {
        let b = bytes[i];
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'/' {
            i += 2;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i < n && depth > 0 {
                if bytes[i] == b'\n' {
                    lines.push((std::mem::take(&mut cur), cur_in_str));
                    cur_in_str = false;
                    i += 1;
                } else if bytes[i] == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < n && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if let Some(next_i) = try_skip_raw_string(bytes, i) {
            push_literal_chunk(&mut lines, &mut cur, &mut cur_in_str, &src[i..next_i]);
            i = next_i;
            continue;
        }
        if (b == b'b' || b == b'c') && i + 1 < n && bytes[i + 1] == b'"' {
            let next_i = skip_quoted_string(bytes, i + 1);
            push_literal_chunk(&mut lines, &mut cur, &mut cur_in_str, &src[i..next_i]);
            i = next_i;
            continue;
        }
        if b == b'"' {
            let next_i = skip_quoted_string(bytes, i);
            push_literal_chunk(&mut lines, &mut cur, &mut cur_in_str, &src[i..next_i]);
            i = next_i;
            continue;
        }
        if b == b'b'
            && i + 1 < n
            && bytes[i + 1] == b'\''
            && let Some(next_i) = try_skip_char_literal(bytes, i + 1)
        {
            push_literal_chunk(&mut lines, &mut cur, &mut cur_in_str, &src[i..next_i]);
            i = next_i;
            continue;
        }
        if b == b'\''
            && let Some(next_i) = try_skip_char_literal(bytes, i)
        {
            push_literal_chunk(&mut lines, &mut cur, &mut cur_in_str, &src[i..next_i]);
            i = next_i;
            continue;
        }
        if b == b'\n' {
            lines.push((std::mem::take(&mut cur), cur_in_str));
            cur_in_str = false;
            i += 1;
            continue;
        }
        let ch_len = src[i..].chars().next().map_or(1, char::len_utf8);
        cur.push_str(&src[i..i + ch_len]);
        i += ch_len;
    }
    if !cur.is_empty() {
        lines.push((cur, cur_in_str));
    }
    lines
}

fn is_glue_use_prefix(trimmed: &str) -> bool {
    let rest = if let Some(r) = trimmed.strip_prefix("use ") {
        r
    } else if let Some(r) = trimmed.strip_prefix("extern crate ") {
        r
    } else if let Some(after_pub) = trimmed.strip_prefix("pub") {
        let after_vis = if let Some(r) = after_pub.strip_prefix('(') {
            let Some((_, after_paren)) = r.split_once(')') else {
                return false;
            };
            after_paren.trim_start()
        } else if after_pub.starts_with(char::is_whitespace) {
            after_pub.trim_start()
        } else {
            return false;
        };
        if let Some(r) = after_vis.strip_prefix("use ") {
            r
        } else if let Some(r) = after_vis.strip_prefix("extern crate ") {
            r
        } else {
            return false;
        }
    } else {
        return false;
    };
    let head = rest.split(';').next().unwrap_or(rest).trim();
    !head.is_empty() && !head.contains('"')
}

fn is_plain_mod_glue_line(trimmed: &str) -> bool {
    let rest = if let Some(after_pub) = trimmed.strip_prefix("pub") {
        if let Some(r) = after_pub.strip_prefix('(') {
            let Some((_, after_paren)) = r.split_once(')') else {
                return false;
            };
            after_paren.trim_start()
        } else if after_pub.starts_with(char::is_whitespace) {
            after_pub.trim_start()
        } else {
            return false;
        }
    } else {
        trimmed
    };
    let Some(after_mod) = rest.strip_prefix("mod ") else {
        return false;
    };
    let body = after_mod.trim();
    let Some(name) = body
        .strip_suffix(';')
        .or_else(|| body.strip_suffix('{'))
        .map(str::trim)
    else {
        return false;
    };
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'#')
}

/// Extracts non-glue semantic body lines from comment-stripped Rust source.
///
/// Structural module/import glue (`use ...;`, `pub(...) use ...;`, `extern crate ...;`,
/// `mod <name>;`, `mod <name> {`, standalone `{`/`}`, and `#[cfg(test)]`) is excluded so
/// pure file splits and module renames achieve 0 unmatched body lines, while EVERY real
/// statement, expression, signature, string-literal line, and attribute line is preserved verbatim.
fn semantic_code_lines(src: &str) -> BTreeMap<String, usize> {
    let mut lines = BTreeMap::new();
    let mut in_multiline_use = false;

    for (raw, starts_in_string) in strip_rust_comments_by_line(src) {
        let mut trimmed = raw.trim();
        if starts_in_string {
            if !trimmed.is_empty() {
                *lines.entry(trimmed.to_string()).or_insert(0) += 1;
            }
            continue;
        }
        if in_multiline_use {
            if let Some((_, tail)) = trimmed.split_once(';') {
                in_multiline_use = false;
                trimmed = tail.trim();
            } else {
                continue;
            }
        }
        if trimmed.is_empty() {
            continue;
        }
        if is_glue_use_prefix(trimmed) {
            if let Some((_, tail)) = trimmed.split_once(';') {
                trimmed = tail.trim();
                if trimmed.is_empty() {
                    continue;
                }
            } else {
                in_multiline_use = true;
                continue;
            }
        }
        if trimmed == "{"
            || trimmed == "}"
            || trimmed == "#[cfg(test)]"
            || is_plain_mod_glue_line(trimmed)
        {
            continue;
        }
        *lines.entry(trimmed.to_string()).or_insert(0) += 1;
    }
    lines
}

fn expected_parent_files(path: &str) -> Vec<String> {
    let p = Path::new(path);
    let file_name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
    if matches!(file_name, "lib.rs" | "main.rs" | "build.rs") {
        return Vec::new();
    }
    let dir = if file_name == "mod.rs" {
        p.parent().and_then(Path::parent)
    } else {
        p.parent()
    };
    let Some(dir) = dir else {
        return Vec::new();
    };
    let mut parents = Vec::new();
    if let Some(dir_name) = dir.file_name().and_then(|s| s.to_str())
        && !dir_name.is_empty()
        && let Some(grandparent) = dir.parent()
    {
        let sibling = grandparent.join(format!("{dir_name}.rs"));
        let s = sibling.to_string_lossy().replace('\\', "/");
        if !s.is_empty() {
            parents.push(s);
        }
    }
    for root_name in ["mod.rs", "lib.rs", "main.rs"] {
        let cand = dir.join(root_name).to_string_lossy().replace('\\', "/");
        if cand != path && !cand.is_empty() {
            parents.push(cand);
        }
    }
    parents
}

/// Returns true when `path` is a direct `foo.rs <-> foo/mod.rs` representation swap of a file
/// already present in `base_rs`.
fn is_mod_pair_swap(path: &str, base_rs: &BTreeMap<&str, &str>) -> bool {
    if let Some(prefix) = path.strip_suffix("/mod.rs") {
        let flat = format!("{prefix}.rs");
        return base_rs.contains_key(flat.as_str());
    }
    if let Some(stem) = path.strip_suffix(".rs") {
        let nested = format!("{stem}/mod.rs");
        return base_rs.contains_key(nested.as_str());
    }
    false
}

/// Returns true if any ancestor directory of `path` contains a module root (`lib.rs`, `main.rs`,
/// or `mod.rs`, distinct from `path`) that was modified/added in `head_rs`.
fn ancestor_module_root_present(path: &str, head_rs: &BTreeMap<&str, &str>) -> bool {
    let mut dir = Path::new(path).parent();
    while let Some(d) = dir {
        for root_name in ["lib.rs", "main.rs", "mod.rs"] {
            let cand = d.join(root_name).to_string_lossy().replace('\\', "/");
            if cand != path && head_rs.contains_key(cand.as_str()) {
                return true;
            }
        }
        dir = d.parent();
    }
    false
}

/// Checks external `mod <name>;` mount consistency between `base` and `head`:
/// - Allows honest renames (`src/a.rs` + `src/a/tests.rs` -> `src/b.rs` + `src/b/tests.rs`)
///   and inlining (`src/a/mod.rs` + `src/a/tests.rs` -> `src/a.rs`) because the old target
///   file was deleted from its old path (`base_rs` has it, `head_rs` does not) without leaving
///   unmounted new Rust modules behind.
/// - Flags any dropped `mod <name>;` (plain or `#[cfg(test)]`) whose target file either
///   remains in `head_rs` unmounted OR was untouched on disk (absent from `base_rs`) and not
///   mounted elsewhere in `head`.
/// - Flags any newly added unmounted submodule file in `head_rs` when its parent/ancestor module
///   root is in `head_rs` OR a dropped `base_mount` reduced total mounted modules (catching moves
///   into unmounted subdirectories such as `tests/integration/attic/foo.rs`).
fn check_mod_mounts(
    base_rs: &BTreeMap<&str, &str>,
    head_rs: &BTreeMap<&str, &str>,
    base_mounts: &[ExternalModMount],
    head_mounts: &[ExternalModMount],
) -> Vec<String> {
    let head_mounted_paths: BTreeSet<&str> = head_mounts
        .iter()
        .flat_map(|m| m.candidate_paths.iter().map(String::as_str))
        .collect();

    let mut issues = Vec::new();
    let mut dropped_moved_mount_count = 0usize;

    for m in base_mounts {
        let still_mounted_same_target = m
            .candidate_paths
            .iter()
            .any(|p| head_mounted_paths.contains(p.as_str()));
        if still_mounted_same_target {
            continue;
        }
        let target_deleted_or_moved = m
            .candidate_paths
            .iter()
            .any(|p| base_rs.contains_key(p.as_str()) && !head_rs.contains_key(p.as_str()));
        if target_deleted_or_moved {
            dropped_moved_mount_count += 1;
            continue;
        }
        let kind = if m.is_cfg_test { "#[cfg(test)] " } else { "" };
        issues.push(format!(
            "dropped {kind}mod `{}` in {}",
            m.mod_name, m.parent_file
        ));
    }

    let net_dropped_mounts = dropped_moved_mount_count > 0 && head_mounts.len() < base_mounts.len();

    for &q in head_rs.keys() {
        if base_rs.contains_key(q) || head_mounted_paths.contains(q) || is_mod_pair_swap(q, base_rs)
        {
            continue;
        }
        let file_name = Path::new(q)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("");
        if matches!(file_name, "lib.rs" | "main.rs" | "build.rs") {
            continue;
        }
        let parent_present = expected_parent_files(q)
            .iter()
            .any(|p| head_rs.contains_key(p.as_str()));
        if parent_present || ancestor_module_root_present(q, head_rs) || net_dropped_mounts {
            issues.push(format!("unmounted new Rust module `{q}`"));
        }
    }

    issues.sort();
    issues.dedup();
    issues
}

pub(super) struct MoveCheckInputs<'a> {
    pub(super) base_rs: &'a BTreeMap<&'a str, &'a str>,
    pub(super) head_rs: &'a BTreeMap<&'a str, &'a str>,
    pub(super) tests: &'a TestDelta,
    pub(super) safety: &'a SafetyLintDelta,
    pub(super) unsafe_bodies_neutral: bool,
    pub(super) deps: &'a DependencyDelta,
    pub(super) api: &'a ApiSurfaceDelta,
    pub(super) base_mounts: &'a [ExternalModMount],
    pub(super) head_mounts: &'a [ExternalModMount],
}

pub(super) fn classify_move_vs_rewrite(inp: &MoveCheckInputs<'_>) -> MoveAnalysis {
    let base_rs = inp.base_rs;
    let head_rs = inp.head_rs;
    let tests = inp.tests;
    let safety = inp.safety;
    let deps = inp.deps;
    let api = inp.api;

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
        .map_or(0, |pct| pct.min(100)) as u8;
    let unmatched_removed = removed_code_lines.saturating_sub(matched_moved_lines);
    let unmatched_added = added_code_lines.saturating_sub(matched_moved_lines);

    let mod_mount_issues = check_mod_mounts(base_rs, head_rs, inp.base_mounts, inp.head_mounts);
    let zero_mod_mount_drift = mod_mount_issues.is_empty();
    let zero_unmatched_body_lines = removed_code_lines > 0
        && added_code_lines > 0
        && unmatched_removed == 0
        && unmatched_added == 0;
    let zero_test_drift = tests.delta == 0
        && tests.added.is_empty()
        && tests.removed.is_empty()
        && tests.modified.is_empty()
        && tests.renamed.iter().all(|r| r.same_body);
    let unsafe_code_guard_changed = safety
        .added_lint_guards
        .iter()
        .chain(safety.removed_lint_guards.iter())
        .any(|g| g.contains("unsafe_code"));
    let zero_safety_drift = safety.unsafe_usages.delta == 0
        && inp.unsafe_bodies_neutral
        && safety.safety_comments.delta == 0
        && !unsafe_code_guard_changed;
    let zero_sleep_drift = safety.test_sleeps.delta == 0;
    let zero_dep_drift = deps.is_empty();
    let zero_pub_drift = api.pub_items.is_neutral();
    let zero_attr_drift = api.serde_attrs.is_neutral()
        && api.cfg_attrs.is_neutral()
        && safety.allow_attrs.delta == 0
        && safety.added_allows.is_empty()
        && safety.removed_allows.is_empty()
        && safety.expect_attrs.delta == 0
        && safety.added_expects.is_empty()
        && safety.removed_expects.is_empty()
        && safety.added_lint_guards.is_empty()
        && safety.removed_lint_guards.is_empty();

    let mut drift_reasons = Vec::new();
    if !zero_mod_mount_drift {
        drift_reasons.push(format!(
            "module mount drift: {}",
            mod_mount_issues.join(", ")
        ));
    }
    if tests.delta != 0 || !tests.added.is_empty() || !tests.removed.is_empty() {
        drift_reasons.push(format!("test delta {:+}", tests.delta));
    }
    if !tests.modified.is_empty() {
        drift_reasons.push(format!(
            "{} test(s) changed body or attributes",
            tests.modified.len()
        ));
    }
    if tests.renamed.iter().any(|r| !r.same_body) {
        drift_reasons.push("moved/renamed test(s) changed body".to_string());
    }
    if !zero_safety_drift {
        drift_reasons.push(
            "unsafe bodies, SAFETY: comments, or unsafe_code lint guards changed".to_string(),
        );
    }
    if !zero_sleep_drift {
        drift_reasons.push(format!("test sleeps delta {:+}", safety.test_sleeps.delta));
    }
    if !zero_dep_drift {
        drift_reasons.push("Cargo manifests/lockfile changed".to_string());
    }
    if !zero_pub_drift {
        drift_reasons.push(format!(
            "public API surface changed (+{}/-{})",
            api.pub_items.added.len(),
            api.pub_items.removed.len()
        ));
    }
    if !zero_attr_drift {
        drift_reasons.push("#[serde], #[cfg], or lint attributes changed".to_string());
    }
    if denom > 0 && !zero_unmatched_body_lines {
        drift_reasons.push(format!(
            "unmatched body lines (+{unmatched_added}/-{unmatched_removed})"
        ));
    }

    let mut reasons = Vec::new();
    let kind = if !zero_mod_mount_drift {
        reasons.extend(drift_reasons);
        ChangeKind::Rewrite
    } else if denom == 0 {
        if drift_reasons.is_empty() {
            if base_rs == head_rs {
                reasons.push("changed files have identical Rust content".to_string());
                ChangeKind::NoRustChanges
            } else {
                reasons.push(
                    "only comments, imports, or module declarations changed (no moved code lines)"
                        .to_string(),
                );
                ChangeKind::MostlyMove
            }
        } else {
            reasons.extend(drift_reasons);
            ChangeKind::Rewrite
        }
    } else if zero_unmatched_body_lines
        && zero_test_drift
        && zero_safety_drift
        && zero_sleep_drift
        && zero_dep_drift
        && zero_pub_drift
        && zero_attr_drift
    {
        reasons.push(format!(
            "100% of changed Rust body lines matched identically across files ({matched_moved_lines}/{denom})"
        ));
        reasons.push(
            "zero test, safety/lint, sleep, dependency, pub API, attribute, or module-mount drift"
                .to_string(),
        );
        ChangeKind::PureMove
    } else if move_ratio_pct >= 75 && removed_code_lines > 0 && added_code_lines > 0 {
        reasons.push(format!(
            "{move_ratio_pct}% of changed Rust lines matched across files"
        ));
        reasons.extend(drift_reasons);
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
        reasons.extend(drift_reasons);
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
