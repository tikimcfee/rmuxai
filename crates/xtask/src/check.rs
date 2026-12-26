//! `xtask check`: pure-Rust repo verification gate for `rmuxai`.
//!
//! Replaces the multi-step bash logic in `rmuxai-check` with one typed, tested
//! command that runs in order:
//! 1. Optional `--clean` pre-check (`git status --porcelain` empty)
//! 2. `AGENT_INDEX_PG` socket auto-discovery + pre/post `sweep-test-schemas --apply`
//!    via an RAII `Drop` guard (so orphaned schemas are swept even on early failure)
//! 3. `cargo fmt --all --check`
//! 4. `cargo clippy --workspace --all-targets -- -D warnings`
//! 5. `cargo build -p agent-busd`
//! 6. `cargo nextest run --workspace --no-fail-fast` + `cargo test --workspace --doc`
//!    (falling back to `cargo test --workspace` when `cargo-nextest` is absent)
//! 7. Vendored Zenoh deterministic unit tests (`vendor/zenoh/Cargo.toml`)
//! 8. Optional `--clean` post-check (`git status --porcelain` empty)

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use clap::Args;
use rustix::fs::Mode;

use crate::sweep_schemas::{self, SweepSchemasArgs};

/// Relative Postgres Unix socket directory under `$HOME`.
const DEFAULT_PG_SOCKET_REL: &str = ".local/share/pg-index/socket";

/// Socket filename created by Postgres on port 5432.
const DEFAULT_PG_SOCKET_FILE: &str = ".s.PGSQL.5432";

#[derive(Args, Debug, Clone)]
pub struct CheckArgs {
    /// Fail if `git status --porcelain` is non-empty before or after running checks.
    #[arg(long)]
    pub clean: bool,
    /// Skip the vendored Zenoh unit test suite (`vendor/zenoh`).
    #[arg(long)]
    pub skip_vendor: bool,
}

/// Discovered Postgres configuration for `agent-index` tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgEnv {
    /// Value to pass as `AGENT_INDEX_PG` to child test processes.
    pub dsn: String,
    /// Socket directory when auto-discovered from `$HOME`, else `None` (sweep uses `AGENT_INDEX_PG`).
    pub socket_dir: Option<PathBuf>,
}

/// Resolves `AGENT_INDEX_PG`: prefers an explicit non-empty `explicit_env`, otherwise
/// probes `<home>/.local/share/pg-index/socket/.s.PGSQL.5432`.
pub fn discover_pg_env(explicit_env: Option<&str>, home: Option<&Path>) -> Option<PgEnv> {
    if let Some(dsn) = explicit_env.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(PgEnv {
            dsn: dsn.to_string(),
            socket_dir: None,
        });
    }
    let socket_dir = home?.join(DEFAULT_PG_SOCKET_REL);
    let sock_file = socket_dir.join(DEFAULT_PG_SOCKET_FILE);
    if sock_file.exists() {
        Some(PgEnv {
            dsn: format!("postgresql:///devindex?host={}", socket_dir.display()),
            socket_dir: Some(socket_dir),
        })
    } else {
        None
    }
}

/// Derives `(workspace_target, vendor_target)` matching `Makefile`:
/// honors `explicit_target`, otherwise `/var/tmp/<checkout-name>-target` when
/// `var_tmp` exists, else `<repo>/target`.
pub fn derive_target_dirs(
    repo: &Path,
    explicit_target: Option<&Path>,
    var_tmp: Option<&Path>,
) -> (PathBuf, PathBuf) {
    let target = if let Some(t) = explicit_target.filter(|p| !p.as_os_str().is_empty()) {
        t.to_path_buf()
    } else if let Some(vt) = var_tmp.filter(|p| p.is_dir()) {
        let name = repo
            .file_name()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("rmuxai");
        vt.join(format!("{name}-target"))
    } else {
        repo.join("target")
    };
    let mut vendor_os: OsString = target.as_os_str().to_os_string();
    vendor_os.push("-vendor");
    (target, PathBuf::from(vendor_os))
}

/// Verifies `git status --porcelain` is empty in `repo`, returning a clear error listing
/// dirty entries otherwise.
pub fn check_clean_tree(repo: &Path) -> Result<(), String> {
    let out = Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(repo)
        .output()
        .map_err(|e| format!("git status: {e}"))?;
    if !out.status.success() {
        return Err("git status --porcelain failed".to_string());
    }
    let text = String::from_utf8_lossy(&out.stdout);
    if text.trim().is_empty() {
        Ok(())
    } else {
        Err(format!("checkout has uncommitted changes:\n{text}"))
    }
}

/// RAII guard that runs a cleanup closure on drop (so `sweep-test-schemas --apply`
/// still executes after a failing clippy or test step).
struct DropGuard<F: FnOnce()> {
    cleanup: Option<F>,
}

impl<F: FnOnce()> DropGuard<F> {
    fn new(cleanup: F) -> Self {
        Self {
            cleanup: Some(cleanup),
        }
    }
}

impl<F: FnOnce()> Drop for DropGuard<F> {
    fn drop(&mut self) {
        if let Some(f) = self.cleanup.take() {
            f();
        }
    }
}

fn has_cargo_nextest() -> bool {
    Command::new("cargo")
        .args(["nextest", "--version"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn run_step(
    label: &str,
    repo: &Path,
    target_dir: &Path,
    pg_dsn: Option<&str>,
    args: &[&str],
) -> Result<(), String> {
    println!("==> xtask check [{label}]: cargo {}", args.join(" "));
    let mut cmd = Command::new("cargo");
    cmd.args(args)
        .current_dir(repo)
        .env("CARGO_TARGET_DIR", target_dir);
    if let Some(dsn) = pg_dsn {
        cmd.env("AGENT_INDEX_PG", dsn);
    }
    let status = cmd
        .status()
        .map_err(|e| format!("failed to run `cargo {}`: {e}", args.join(" ")))?;
    if !status.success() {
        return Err(format!(
            "`cargo {}` failed with status {}",
            args.join(" "),
            status
                .code()
                .map_or_else(|| "signal".to_string(), |c| c.to_string())
        ));
    }
    Ok(())
}

fn repo_root() -> Result<PathBuf, String> {
    let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR")
        .map(PathBuf::from)
        .ok_or("CARGO_MANIFEST_DIR is unset; run via `cargo run -p xtask -- check`")?;
    manifest_dir
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .ok_or_else(|| format!("cannot derive repo root from {}", manifest_dir.display()))
}

fn run_sweep(pg: &PgEnv) {
    let args = SweepSchemasArgs {
        socket_dir: pg.socket_dir.clone(),
        apply: true,
        json: false,
    };
    if let Err(e) = sweep_schemas::run(&args) {
        eprintln!("xtask check: warning: sweep-test-schemas failed: {e}");
    }
}

pub fn run(args: &CheckArgs) -> Result<(), String> {
    // Tighten umask to at least 0077 so temp bus directories created by unit/integration tests
    // satisfy the 0700 privacy check even when invoked from umask-0022 shells (CI, macOS, remote).
    let prev = rustix::process::umask(Mode::from_raw_mode(0o077));
    if (prev.bits() & 0o077) == 0o077 {
        // Restore a stricter caller umask (e.g. 0177) unchanged.
        rustix::process::umask(prev);
    }

    let repo = repo_root()?;

    if args.clean {
        println!("==> xtask check [clean-pre]: git status --porcelain");
        check_clean_tree(&repo)?;
    }

    let explicit_target = std::env::var_os("CARGO_TARGET_DIR").map(PathBuf::from);
    let (target_dir, vendor_target_dir) = derive_target_dirs(
        &repo,
        explicit_target.as_deref(),
        Some(Path::new("/var/tmp")),
    );

    let explicit_pg = std::env::var("AGENT_INDEX_PG").ok();
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let pg = discover_pg_env(explicit_pg.as_deref(), home.as_deref());

    let _pg_guard = if let Some(ref pg_env) = pg {
        println!("xtask check: the index's Postgres tests run (AGENT_INDEX_PG set)");
        run_sweep(pg_env);
        let pg_exit = pg_env.clone();
        Some(DropGuard::new(move || run_sweep(&pg_exit)))
    } else {
        println!("xtask check: no index Postgres cluster here: its tests skip");
        None
    };

    let pg_dsn = pg.as_ref().map(|p| p.dsn.as_str());

    // 1. fmt
    run_step(
        "1/5 fmt",
        &repo,
        &target_dir,
        pg_dsn,
        &["fmt", "--all", "--check"],
    )?;

    // 2. clippy
    run_step(
        "2/5 clippy",
        &repo,
        &target_dir,
        pg_dsn,
        &[
            "clippy",
            "--workspace",
            "--all-targets",
            "--",
            "-D",
            "warnings",
        ],
    )?;

    // 3. build agent-busd so integration tests find the workspace daemon binary
    run_step(
        "3/5 build-busd",
        &repo,
        &target_dir,
        pg_dsn,
        &["build", "-p", "agent-busd"],
    )?;

    // 4. workspace tests (nextest + doctests when installed, else plain cargo test)
    if has_cargo_nextest() {
        run_step(
            "4/5 nextest",
            &repo,
            &target_dir,
            pg_dsn,
            &["nextest", "run", "--workspace", "--no-fail-fast"],
        )?;
        run_step(
            "4/5 doctest",
            &repo,
            &target_dir,
            pg_dsn,
            &["test", "--workspace", "--doc"],
        )?;
    } else {
        run_step(
            "4/5 cargo-test",
            &repo,
            &target_dir,
            pg_dsn,
            &["test", "--workspace"],
        )?;
    }

    // 5. vendored Zenoh deterministic unit tests
    if !args.skip_vendor {
        run_step(
            "5/5 test-vendor",
            &repo,
            &vendor_target_dir,
            pg_dsn,
            &[
                "test",
                "--manifest-path",
                "vendor/zenoh/Cargo.toml",
                "--locked",
                "--features",
                "test",
                "--lib",
                "--",
                "network::tests",
                "net::tests::regions::interest",
                "api::session::tests",
            ],
        )?;
    }

    if args.clean {
        println!("==> xtask check [clean-post]: git status --porcelain");
        check_clean_tree(&repo)?;
    }

    println!("xtask check: green");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::fs;

    #[test]
    fn discover_pg_env_prefers_explicit_env_and_auto_detects_socket_file() {
        let tmp = tempfile::tempdir().unwrap();
        // Absent socket -> None.
        assert_eq!(discover_pg_env(None, Some(tmp.path())), None);

        // Explicit DSN wins even when socket file doesn't exist.
        let explicit = discover_pg_env(Some("postgresql:///custom"), Some(tmp.path())).unwrap();
        assert_eq!(explicit.dsn, "postgresql:///custom");
        assert_eq!(explicit.socket_dir, None);

        // Auto-detects `<home>/.local/share/pg-index/socket/.s.PGSQL.5432`.
        let sock_dir = tmp.path().join(DEFAULT_PG_SOCKET_REL);
        fs::create_dir_all(&sock_dir).unwrap();
        fs::write(sock_dir.join(DEFAULT_PG_SOCKET_FILE), b"").unwrap();
        let found = discover_pg_env(Some(""), Some(tmp.path())).unwrap();
        assert_eq!(found.socket_dir.as_deref(), Some(sock_dir.as_path()));
        assert_eq!(
            found.dsn,
            format!("postgresql:///devindex?host={}", sock_dir.display())
        );
    }

    #[test]
    fn derive_target_dirs_honors_explicit_target_var_tmp_and_fallback() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = Path::new("/work/rmuxai-t659");

        let (t, v) = derive_target_dirs(repo, Some(Path::new("/custom/target")), Some(tmp.path()));
        assert_eq!(t, PathBuf::from("/custom/target"));
        assert_eq!(v, PathBuf::from("/custom/target-vendor"));

        let (t, v) = derive_target_dirs(repo, None, Some(tmp.path()));
        assert_eq!(t, tmp.path().join("rmuxai-t659-target"));
        assert_eq!(v, tmp.path().join("rmuxai-t659-target-vendor"));

        let (t, v) = derive_target_dirs(repo, None, None);
        assert_eq!(t, PathBuf::from("/work/rmuxai-t659/target"));
        assert_eq!(v, PathBuf::from("/work/rmuxai-t659/target-vendor"));
    }

    #[test]
    fn drop_guard_executes_cleanup_even_on_early_error() {
        fn failing_step(ran: &Cell<bool>) -> Result<(), &'static str> {
            let _guard = DropGuard::new(|| ran.set(true));
            Err("simulated clippy failure")
        }
        let ran = Cell::new(false);
        assert!(failing_step(&ran).is_err());
        assert!(ran.get(), "DropGuard must run cleanup on early Err return");
    }

    #[test]
    fn clean_tree_check_passes_clean_and_lists_dirty_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let st = Command::new("git")
                .args(args)
                .current_dir(tmp.path())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };
        git(&["init", "-q"]);
        git(&["config", "user.email", "noreply@example.com"]);
        git(&["config", "user.name", "test"]);
        fs::write(tmp.path().join("tracked.txt"), "ok\n").unwrap();
        git(&["add", "tracked.txt"]);
        git(&["commit", "-q", "-m", "init"]);

        check_clean_tree(tmp.path()).unwrap();

        fs::write(tmp.path().join("untracked.txt"), "dirty\n").unwrap();
        let err = check_clean_tree(tmp.path()).unwrap_err();
        assert!(err.contains("untracked.txt"), "{err}");
    }
}
