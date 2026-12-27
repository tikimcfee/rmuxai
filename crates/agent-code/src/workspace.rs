//! Workspace root discovery and target parsing (`file:line`, `file:symbol`,
//! `file:start-end`, `Container::symbol`, bare `symbol`).

use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};

/// Parsed user target for `inspect`, `refs`, or `slice`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// A specific file and 1-indexed line (and optional 1-indexed column).
    FileLine {
        path: PathBuf,
        line: u32,
        col: Option<u32>,
    },
    /// A specific file and 1-indexed inclusive line range (`file:start-end`).
    FileRange {
        path: PathBuf,
        start_line: u32,
        end_line: u32,
    },
    /// A symbol inside a specific file (`file:Symbol`, `file:Type::method`, `file#Symbol`).
    FileSymbol { path: PathBuf, symbol: String },
    /// A workspace-wide symbol query (`Fingerprint`, `Fingerprint::key`, `apply_rerank`).
    Symbol { query: String },
}

/// Discovers the best workspace root starting from `hint` (file or directory).
///
/// Prefers the topmost ancestor within the same git repository (or filesystem
/// hierarchy when outside git) containing a `Cargo.toml` with `[workspace]`,
/// falling back to the nearest `Cargo.toml`, then `.git`, then `hint` itself.
pub fn find_root(hint: &Path) -> Result<PathBuf> {
    let start = if hint.is_file() {
        hint.parent().unwrap_or(hint)
    } else {
        hint
    };
    let start = std::fs::canonicalize(start)
        .with_context(|| format!("resolving root from {}", hint.display()))?;

    let mut nearest_cargo: Option<PathBuf> = None;
    let mut workspace_cargo: Option<PathBuf> = None;
    let mut nearest_git: Option<PathBuf> = None;

    let mut cur: Option<&Path> = Some(&start);
    while let Some(dir) = cur {
        let cargo = dir.join("Cargo.toml");
        if cargo.is_file() {
            if nearest_cargo.is_none() {
                nearest_cargo = Some(dir.to_path_buf());
            }
            if let Ok(text) = std::fs::read_to_string(&cargo)
                && has_workspace_table(&text)
            {
                workspace_cargo = Some(dir.to_path_buf());
            }
        }
        let is_git = dir.join(".git").is_dir() || dir.join(".git").is_file();
        if is_git {
            if nearest_git.is_none() {
                nearest_git = Some(dir.to_path_buf());
            }
            // Do not escape a git repo boundary into an unrelated parent workspace.
            break;
        }
        cur = dir.parent();
    }

    Ok(workspace_cargo
        .or(nearest_cargo)
        .or(nearest_git)
        .unwrap_or(start))
}

fn has_workspace_table(toml: &str) -> bool {
    toml.lines().any(|raw| {
        let line = raw.split('#').next().unwrap_or("").trim();
        line == "[workspace]" || line.starts_with("[workspace.")
    })
}

/// Returns `true` when `root` resides inside an ephemeral temporary directory
/// (`/tmp`, `/private/tmp`, `/var/tmp`, `/private/var/tmp`, or
/// [`std::env::temp_dir`]).
///
/// Canonicalizes `root` when possible and falls back to lexical normalization
/// so nonexistent or synthetic paths are classified consistently.
pub fn is_ephemeral_tmp_root(root: &Path) -> bool {
    let norm = std::fs::canonicalize(root).unwrap_or_else(|_| lexical_normalize(root));
    if !norm.is_absolute() {
        return false;
    }

    const STATIC_TMP_PREFIXES: &[&str] = &["/tmp", "/private/tmp", "/var/tmp", "/private/var/tmp"];
    if STATIC_TMP_PREFIXES
        .iter()
        .any(|p| norm.starts_with(Path::new(p)))
    {
        return true;
    }

    let env_tmp = std::env::temp_dir();
    let raw_tmp = lexical_normalize(&env_tmp);
    if is_valid_tmp_prefix(&raw_tmp) && norm.starts_with(&raw_tmp) {
        return true;
    }
    if let Ok(canon_tmp) = std::fs::canonicalize(&env_tmp)
        && is_valid_tmp_prefix(&canon_tmp)
        && norm.starts_with(&canon_tmp)
    {
        return true;
    }

    false
}

fn is_valid_tmp_prefix(path: &Path) -> bool {
    !path.as_os_str().is_empty() && path.is_absolute() && path.parent().is_some()
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => match out.components().next_back() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                Some(Component::RootDir | Component::Prefix(_)) => {}
                _ => out.push(comp.as_os_str()),
            },
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Returns a path relative to `root` using forward slashes, or the full path
/// string if `path` is outside `root`.
pub fn rel_path(root: &Path, path: &Path) -> String {
    let norm = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let root_norm = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    norm.strip_prefix(&root_norm)
        .unwrap_or(&norm)
        .to_string_lossy()
        .replace('\\', "/")
}

/// Resolves a file path. When `prefer_root` is true (explicit `--root`), checks
/// `root` before `cwd`; otherwise checks `cwd` first, then `root`.
pub fn resolve_existing_file(
    raw: &str,
    cwd: &Path,
    root: &Path,
    prefer_root: bool,
) -> Option<PathBuf> {
    let p = Path::new(raw);
    if p.is_absolute() {
        return p
            .is_file()
            .then(|| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf()));
    }
    let (first, second) = if prefer_root {
        (root, cwd)
    } else {
        (cwd, root)
    };
    let a = first.join(p);
    if a.is_file() {
        return Some(std::fs::canonicalize(&a).unwrap_or(a));
    }
    let b = second.join(p);
    if b.is_file() {
        return Some(std::fs::canonicalize(&b).unwrap_or(b));
    }
    None
}

/// Resolves a file or directory path. When `prefer_root` is true (explicit
/// `--root`), checks `root` before `cwd`.
pub fn resolve_existing_path(
    raw: &str,
    cwd: &Path,
    root: &Path,
    prefer_root: bool,
) -> Result<PathBuf> {
    let p = Path::new(raw);
    if p.is_absolute() {
        if p.exists() {
            return Ok(std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf()));
        }
        bail!("path does not exist: {}", p.display());
    }
    let (first, second) = if prefer_root {
        (root, cwd)
    } else {
        (cwd, root)
    };
    let a = first.join(p);
    if a.exists() {
        return Ok(std::fs::canonicalize(&a).unwrap_or(a));
    }
    let b = second.join(p);
    if b.exists() {
        return Ok(std::fs::canonicalize(&b).unwrap_or(b));
    }
    bail!(
        "path {raw:?} not found (checked {} and {})",
        a.display(),
        b.display()
    );
}

/// Parses a target string like `src/lib.rs:42`, `src/lib.rs:42:10`,
/// `src/lib.rs:42-80`, `src/lib.rs:Foo::bar`, `src/lib.rs:LspClient`,
/// `src/lib.rs#Foo::bar`, `sym://proj/src/lib.rs#Foo`, or a bare symbol `Foo::bar`.
pub fn parse_target(raw: &str, cwd: &Path, root: &Path, prefer_root: bool) -> Result<Target> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("empty target");
    }

    // Handle URI forms: sym:// and slice:// always carry workspace-root-relative
    // paths (prefer_root = true); outline:// and diag:// fail clearly instead of
    // searching workspace symbols.
    if let Some(handle) = crate::handles::parse_handle(trimmed) {
        return match handle {
            crate::handles::Handle::Sym { target, .. }
            | crate::handles::Handle::Slice { target, .. } => {
                parse_target(&target, cwd, root, true)
            }
            crate::handles::Handle::Outline { .. } => {
                bail!(
                    "outline:// handle {trimmed:?} is for `agent code outline`, not symbol lookup"
                )
            }
            crate::handles::Handle::Diag { .. } => {
                bail!("diag:// handle {trimmed:?} is for `agent code diag`, not symbol lookup")
            }
        };
    }

    // `file#symbol` form
    if let Some((file_part, sym_part)) = trimmed.split_once('#')
        && !file_part.is_empty()
        && !sym_part.is_empty()
        && let Some(path) = resolve_existing_file(file_part, cwd, root, prefer_root)
    {
        return Ok(Target::FileSymbol {
            path,
            symbol: sym_part.to_string(),
        });
    }

    // Try splitting on a single `:` (avoiding `::` inside Rust paths).
    if let Some((file_part, suffix)) = split_file_colon(trimmed, cwd, root, prefer_root) {
        let path = resolve_existing_file(file_part, cwd, root, prefer_root)
            .with_context(|| format!("file not found: {file_part}"))?;

        // Only strip leading `L` when parsing numeric line / range / line:col forms,
        // NEVER when falling through to `Target::FileSymbol` (e.g. `file.rs:LspClient`).
        let num_suffix = suffix.strip_prefix('L').unwrap_or(suffix);

        // `start-end` or `L10-L20`
        if let Some((a, b)) = num_suffix.split_once('-') {
            let b = b.strip_prefix('L').unwrap_or(b);
            if let (Ok(start), Ok(end)) = (a.parse::<u32>(), b.parse::<u32>()) {
                if start == 0 || end < start {
                    bail!("invalid line range {a}-{b} in {raw:?}");
                }
                return Ok(Target::FileRange {
                    path,
                    start_line: start,
                    end_line: end,
                });
            }
        }

        // `line:col` or `L12:5`
        if let Some((a, b)) = num_suffix.split_once(':')
            && let (Ok(line), Ok(col)) = (a.parse::<u32>(), b.parse::<u32>())
        {
            if line == 0 || col == 0 {
                bail!("lines and columns are 1-indexed in {raw:?}");
            }
            return Ok(Target::FileLine {
                path,
                line,
                col: Some(col),
            });
        }

        // `line` or `L42`
        if let Ok(line) = num_suffix.parse::<u32>() {
            if line == 0 {
                bail!("line numbers are 1-indexed in {raw:?}");
            }
            return Ok(Target::FileLine {
                path,
                line,
                col: None,
            });
        }

        // `file:Symbol` or `file:Type::method` (preserves original `suffix`!)
        if !suffix.is_empty() {
            return Ok(Target::FileSymbol {
                path,
                symbol: suffix.to_string(),
            });
        }
    }

    // If `raw` itself is an existing file, treat it as line 1.
    if let Some(path) = resolve_existing_file(trimmed, cwd, root, prefer_root) {
        return Ok(Target::FileLine {
            path,
            line: 1,
            col: None,
        });
    }

    Ok(Target::Symbol {
        query: trimmed.to_string(),
    })
}

/// Finds a single `:` separator where the left side resolves to an existing file
/// and the separator is not part of `::`.
fn split_file_colon<'a>(
    s: &'a str,
    cwd: &Path,
    root: &Path,
    prefer_root: bool,
) -> Option<(&'a str, &'a str)> {
    let bytes = s.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] != b':' {
            continue;
        }
        if i + 1 < bytes.len() && bytes[i + 1] == b':' {
            continue;
        }
        if i > 0 && bytes[i - 1] == b':' {
            continue;
        }
        let left = &s[..i];
        let right = &s[i + 1..];
        if !left.is_empty()
            && !right.is_empty()
            && resolve_existing_file(left, cwd, root, prefer_root).is_some()
        {
            return Some((left, right));
        }
    }
    None
}

/// Converts a filesystem path into a percent-encoded `file://` URI.
pub fn path_to_uri(path: &Path) -> String {
    let s = path.to_string_lossy();
    let mut out = String::from("file://");
    for b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(*b as char);
            }
            _ => {
                out.push_str(&format!("%{:02X}", b));
            }
        }
    }
    out
}

/// Converts a `file://` URI back into a local `PathBuf`.
pub fn uri_to_path(uri: &str) -> Option<PathBuf> {
    let rest = uri.strip_prefix("file://")?;
    let bytes = rest.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(v) = u8::from_str_radix(hex, 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).ok().map(PathBuf::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_target_variants_including_leading_l_symbols() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        std::fs::create_dir_all(root.join("src")).unwrap();
        let f = root.join("src/lib.rs");
        std::fs::write(&f, "pub struct LspClient;\n").unwrap();

        assert_eq!(
            parse_target("src/lib.rs:12", &root, &root, false).unwrap(),
            Target::FileLine {
                path: f.clone(),
                line: 12,
                col: None
            }
        );
        assert_eq!(
            parse_target("src/lib.rs:L12", &root, &root, false).unwrap(),
            Target::FileLine {
                path: f.clone(),
                line: 12,
                col: None
            }
        );
        assert_eq!(
            parse_target("src/lib.rs:12:5", &root, &root, false).unwrap(),
            Target::FileLine {
                path: f.clone(),
                line: 12,
                col: Some(5)
            }
        );
        assert_eq!(
            parse_target("src/lib.rs:10-25", &root, &root, false).unwrap(),
            Target::FileRange {
                path: f.clone(),
                start_line: 10,
                end_line: 25
            }
        );
        assert_eq!(
            parse_target("src/lib.rs:LspClient", &root, &root, false).unwrap(),
            Target::FileSymbol {
                path: f.clone(),
                symbol: "LspClient".into()
            }
        );
        assert_eq!(
            parse_target("src/lib.rs:LspClient::start", &root, &root, false).unwrap(),
            Target::FileSymbol {
                path: f.clone(),
                symbol: "LspClient::start".into()
            }
        );
        assert_eq!(
            parse_target("src/lib.rs:L", &root, &root, false).unwrap(),
            Target::FileSymbol {
                path: f.clone(),
                symbol: "L".into()
            }
        );
        assert_eq!(
            parse_target("sym://demo/src/lib.rs#Foo::bar", &root, &root, false).unwrap(),
            Target::FileSymbol {
                path: f.clone(),
                symbol: "Foo::bar".into()
            }
        );
        assert_eq!(
            parse_target("slice://demo/src/lib.rs:L4-L9", &root, &root, false).unwrap(),
            Target::FileRange {
                path: f.clone(),
                start_line: 4,
                end_line: 9
            }
        );
        assert_eq!(
            parse_target("Foo::bar", &root, &root, false).unwrap(),
            Target::Symbol {
                query: "Foo::bar".into()
            }
        );
    }

    #[test]
    fn explicit_root_wins_over_cwd_on_matching_rel_paths() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let ra = std::fs::canonicalize(a.path()).unwrap();
        let rb = std::fs::canonicalize(b.path()).unwrap();
        std::fs::create_dir_all(ra.join("src")).unwrap();
        std::fs::create_dir_all(rb.join("src")).unwrap();
        std::fs::write(ra.join("src/lib.rs"), "// a\n").unwrap();
        std::fs::write(rb.join("src/lib.rs"), "// b\n").unwrap();

        let got = resolve_existing_file("src/lib.rs", &ra, &rb, true).unwrap();
        assert_eq!(got, rb.join("src/lib.rs"));
        let got_cwd = resolve_existing_file("src/lib.rs", &ra, &rb, false).unwrap();
        assert_eq!(got_cwd, ra.join("src/lib.rs"));
    }

    #[test]
    fn roundtrips_file_uri() {
        let p = PathBuf::from("/tmp/dir with space/foo#1.rs");
        let u = path_to_uri(&p);
        assert_eq!(u, "file:///tmp/dir%20with%20space/foo%231.rs");
        assert_eq!(uri_to_path(&u), Some(p));
    }

    #[test]
    fn finds_topmost_cargo_workspace_within_git_boundary() {
        let tmp = tempfile::tempdir().unwrap();
        let outer = std::fs::canonicalize(tmp.path()).unwrap();
        std::fs::write(outer.join("Cargo.toml"), "[workspace] # comment\n").unwrap();
        let inner = outer.join("nested");
        std::fs::create_dir_all(inner.join(".git")).unwrap();
        std::fs::create_dir_all(inner.join("a/src")).unwrap();
        std::fs::write(inner.join("Cargo.toml"), "[workspace]\nmembers = [\"a\"]\n").unwrap();
        std::fs::write(inner.join("a/Cargo.toml"), "[package]\nname = \"a\"\n").unwrap();
        std::fs::write(inner.join("a/src/lib.rs"), "").unwrap();

        assert_eq!(find_root(&inner.join("a/src/lib.rs")).unwrap(), inner);
    }

    #[test]
    fn ephemeral_tmp_root_classifies_tmp_and_standing_paths() {
        let tmp = tempfile::tempdir().unwrap();

        assert!(is_ephemeral_tmp_root(Path::new("/tmp")));
        assert!(is_ephemeral_tmp_root(Path::new("/tmp/worktree")));
        assert!(is_ephemeral_tmp_root(Path::new("/private/tmp/worktree")));
        assert!(is_ephemeral_tmp_root(Path::new("/var/tmp/export")));
        assert!(is_ephemeral_tmp_root(Path::new("/private/var/tmp/export")));
        assert!(is_ephemeral_tmp_root(tmp.path()));
        assert!(is_ephemeral_tmp_root(&tmp.path().join("nested/repo")));
        assert!(is_ephemeral_tmp_root(
            &std::env::temp_dir().join("scratch-export")
        ));

        assert!(!is_ephemeral_tmp_root(Path::new("/home/user/dev/repo")));
        assert!(!is_ephemeral_tmp_root(Path::new("/srv/repo")));
        assert!(!is_ephemeral_tmp_root(Path::new("/tmp2/repo")));
        assert!(!is_ephemeral_tmp_root(Path::new("/home/user/tmp/repo")));
        assert!(!is_ephemeral_tmp_root(Path::new(
            "/tmp/../home/user/dev/repo"
        )));
        assert!(!is_ephemeral_tmp_root(Path::new("/")));
        assert!(!is_ephemeral_tmp_root(Path::new("")));

        assert!(!is_valid_tmp_prefix(Path::new("")));
        assert!(!is_valid_tmp_prefix(Path::new("/")));
        assert!(!is_valid_tmp_prefix(Path::new(".")));
        assert!(!is_valid_tmp_prefix(Path::new("relative/tmp")));
        assert!(is_valid_tmp_prefix(Path::new("/tmp")));
        assert!(is_valid_tmp_prefix(Path::new("/var/tmp")));
    }
}
