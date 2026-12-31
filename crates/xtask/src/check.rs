//! `xtask check`: pure-Rust repo verification gate for `rmuxai`.
//!
//! Replaces the multi-step bash logic in `rmuxai-check` with one typed, tested
//! command that runs in order:
//! 1. Optional `--clean` pre-check (`git status --porcelain` empty)
//! 2. `AGENT_INDEX_PG` socket auto-discovery + fail-loud pre-sweep and post-sweep
//!    `sweep-test-schemas --apply` via an RAII `Drop` guard (so orphaned schemas
//!    are swept even on early failure)
//! 3. `cargo fmt --all --check`
//! 4. `cargo clippy --workspace --all-targets -- -D warnings` +
//!    `cargo clippy --locked -p xtask --features pg-sweep --all-targets -- -D warnings`
//! 5. `cargo build --workspace --bin agent-busd --tests`
//! 6. `cargo nextest run --workspace --no-fail-fast` + `cargo test --workspace --doc`
//!    (loudly warning when falling back to `cargo test --workspace` if `cargo-nextest`
//!    is absent) + `cargo test --locked -p xtask --features pg-sweep`
//! 7. Vendored Zenoh deterministic unit tests (`vendor/zenoh/Cargo.toml`)
//! 8. Optional `--clean` post-check (`git status --porcelain` empty)
//!
//! Note on direct runs: invoke via `make check` or export `CARGO_TARGET_DIR` (as
//! `rmuxai-check` does) so building `xtask` itself also shares the per-checkout
//! `/var/tmp/<checkout>-target` directory instead of creating `<checkout>/target`.

use std::ffi::OsString;
use std::os::unix::fs::FileTypeExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use clap::Args;
use rustix::fs::Mode;

#[cfg(feature = "pg-sweep")]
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
/// probes `<home>/.local/share/pg-index/socket/.s.PGSQL.5432` and requires a Unix socket
/// (matching bash `[ -S ... ]`, `F4`).
pub fn discover_pg_env(explicit_env: Option<&str>, home: Option<&Path>) -> Option<PgEnv> {
    if let Some(dsn) = explicit_env.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(PgEnv {
            dsn: dsn.to_string(),
            socket_dir: None,
        });
    }
    let socket_dir = home?.join(DEFAULT_PG_SOCKET_REL);
    let sock_file = socket_dir.join(DEFAULT_PG_SOCKET_FILE);
    let is_socket = std::fs::symlink_metadata(&sock_file)
        .map(|m| m.file_type().is_socket())
        .unwrap_or(false);
    if is_socket {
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

#[cfg(feature = "pg-sweep")]
fn run_sweep(_repo: &Path, _target_dir: &Path, pg: &PgEnv) -> Result<(), String> {
    let args = SweepSchemasArgs {
        socket_dir: pg.socket_dir.clone(),
        apply: true,
        json: false,
    };
    sweep_schemas::run(&args)
}

/// Fallback when `xtask check` is invoked without `--features pg-sweep` (for example,
/// by an already-pinned `rmuxai-check` script): delegates the pre/post schema sweep to
/// `cargo run --quiet --locked -p xtask --features pg-sweep -- sweep-test-schemas --apply`.
#[cfg(not(feature = "pg-sweep"))]
fn run_sweep(repo: &Path, target_dir: &Path, pg: &PgEnv) -> Result<(), String> {
    let mut cmd = Command::new("cargo");
    cmd.args([
        "run",
        "--quiet",
        "--locked",
        "-p",
        "xtask",
        "--features",
        "pg-sweep",
        "--",
        "sweep-test-schemas",
        "--apply",
    ])
    .current_dir(repo)
    .env("CARGO_TARGET_DIR", target_dir);
    if let Some(dir) = &pg.socket_dir {
        cmd.arg("--socket-dir").arg(dir);
    } else {
        cmd.env("AGENT_INDEX_PG", &pg.dsn);
    }
    let status = cmd.status().map_err(|e| {
        format!("failed to invoke `xtask --features pg-sweep sweep-test-schemas`: {e}")
    })?;
    if !status.success() {
        return Err(format!(
            "`xtask sweep-test-schemas --apply` failed with status {}",
            status
                .code()
                .map_or_else(|| "signal".to_string(), |c| c.to_string())
        ));
    }
    Ok(())
}

struct PipelineCfg<'a> {
    target_dir: &'a Path,
    vendor_target_dir: &'a Path,
    pg: Option<&'a PgEnv>,
    use_nextest: bool,
    skip_vendor: bool,
}

/// Core check pipeline parameterized by its pre/post PG sweep and cargo step runner
/// so unit tests can pin step ordering, fail-loud pre-sweep, DropGuard post-sweep on
/// failure, and `--skip-vendor` without spawning real cargo builds.
fn run_pipeline<StepFn, PreSweepFn, PostSweepFn>(
    cfg: &PipelineCfg<'_>,
    mut run_cargo: StepFn,
    pre_sweep: PreSweepFn,
    post_sweep: PostSweepFn,
) -> Result<(), String>
where
    StepFn: FnMut(&str, &Path, &[&str]) -> Result<(), String>,
    PreSweepFn: FnOnce(&PgEnv) -> Result<(), String>,
    PostSweepFn: FnOnce(&PgEnv),
{
    let _pg_guard = if let Some(pg_env) = cfg.pg {
        println!("xtask check: the index's Postgres tests run (AGENT_INDEX_PG set)");
        // Fail loud on pre-sweep failure (matching bash `set -e`, `F4`) before running checks.
        pre_sweep(pg_env).map_err(|e| format!("pre-check sweep-test-schemas failed: {e}"))?;
        let pg_exit = pg_env.clone();
        Some(DropGuard::new(move || post_sweep(&pg_exit)))
    } else {
        println!("xtask check: no index Postgres cluster here: its tests skip");
        None
    };

    // 1. fmt
    run_cargo("1/5 fmt", cfg.target_dir, &["fmt", "--all", "--check"])?;

    // 2. clippy (workspace + default-off `xtask --features pg-sweep`)
    run_cargo(
        "2/5 clippy",
        cfg.target_dir,
        &[
            "clippy",
            "--workspace",
            "--all-targets",
            "--",
            "-D",
            "warnings",
        ],
    )?;
    run_cargo(
        "2/5 clippy-pg-sweep",
        cfg.target_dir,
        &[
            "clippy",
            "--locked",
            "-p",
            "xtask",
            "--features",
            "pg-sweep",
            "--all-targets",
            "--",
            "-D",
            "warnings",
        ],
    )?;

    // 3. build agent-busd with workspace test feature unification so integration tests
    //    find the workspace daemon binary without rebuilding agent-bus/tokio before nextest
    run_cargo(
        "3/5 build-busd",
        cfg.target_dir,
        &["build", "--workspace", "--bin", "agent-busd", "--tests"],
    )?;

    // 4. workspace tests (nextest + doctests when installed, else loud fallback to cargo test)
    //    plus `xtask --features pg-sweep` so `check_local_pg_url_*` and PgSchemaStore are always tested
    if cfg.use_nextest {
        run_cargo(
            "4/5 nextest",
            cfg.target_dir,
            &["nextest", "run", "--workspace", "--no-fail-fast"],
        )?;
        run_cargo(
            "4/5 doctest",
            cfg.target_dir,
            &["test", "--workspace", "--doc"],
        )?;
    } else {
        eprintln!(
            "xtask check: warning: cargo-nextest not found on PATH; falling back to `cargo test --workspace`"
        );
        run_cargo("4/5 cargo-test", cfg.target_dir, &["test", "--workspace"])?;
    }
    run_cargo(
        "4/5 test-pg-sweep",
        cfg.target_dir,
        &["test", "--locked", "-p", "xtask", "--features", "pg-sweep"],
    )?;

    // 5. vendored Zenoh deterministic unit tests (the same set as `make test-vendor`):
    //    vendor/zenoh has its own lock and target dir; vendor/zenoh-link-tls is a [patch]
    //    outside the workspace members, so nextest never runs its tests.
    if !cfg.skip_vendor {
        run_cargo(
            "5/5 test-vendor",
            cfg.vendor_target_dir,
            &[
                "test",
                "--manifest-path",
                "vendor/zenoh/Cargo.toml",
                "--locked",
                "--features",
                "test,unstable",
                "--lib",
                "--",
                "network::tests",
                "net::tests::regions::interest",
                "api::session::tests",
                "tests::reload_peers",
            ],
        )?;
        run_cargo(
            "5/5 test-vendor-tls",
            cfg.target_dir,
            &["test", "-p", "zenoh-link-tls", "--locked", "--lib"],
        )?;
    }

    Ok(())
}

pub fn run(args: &CheckArgs) -> Result<(), String> {
    // Tighten umask by ORing 0o077 (preserving any extra caller bits such as 0o127 -> 0o177, `F4`)
    // so temp bus dirs created by tests satisfy the 0700 privacy check even from umask-0022 shells.
    let prev = rustix::process::umask(Mode::from_raw_mode(0o077));
    rustix::process::umask(Mode::from_raw_mode(prev.bits() | 0o077));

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
    let pg_dsn = pg.as_ref().map(|p| p.dsn.as_str());

    let pipeline_cfg = PipelineCfg {
        target_dir: &target_dir,
        vendor_target_dir: &vendor_target_dir,
        pg: pg.as_ref(),
        use_nextest: has_cargo_nextest(),
        skip_vendor: args.skip_vendor,
    };
    let repo_post = repo.clone();
    let target_post = target_dir.clone();
    run_pipeline(
        &pipeline_cfg,
        |label, td, cargo_args| run_step(label, &repo, td, pg_dsn, cargo_args),
        |pg_env| run_sweep(&repo, &target_dir, pg_env),
        move |pg_env| {
            if let Err(e) = run_sweep(&repo_post, &target_post, pg_env) {
                eprintln!("xtask check: warning: post-check sweep-test-schemas failed: {e}");
            }
        },
    )?;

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
    use std::cell::{Cell, RefCell};
    use std::fs;
    use std::os::unix::net::UnixListener;

    #[test]
    fn discover_pg_env_prefers_explicit_env_and_requires_real_unix_socket() {
        let tmp = tempfile::tempdir().unwrap();
        // Absent socket -> None.
        assert_eq!(discover_pg_env(None, Some(tmp.path())), None);

        // Explicit DSN wins even when socket file doesn't exist.
        let explicit = discover_pg_env(Some("postgresql:///custom"), Some(tmp.path())).unwrap();
        assert_eq!(explicit.dsn, "postgresql:///custom");
        assert_eq!(explicit.socket_dir, None);

        // Regular file at `.s.PGSQL.5432` is rejected (`F4`: must be a Unix socket).
        let sock_dir = tmp.path().join(DEFAULT_PG_SOCKET_REL);
        fs::create_dir_all(&sock_dir).unwrap();
        let sock_path = sock_dir.join(DEFAULT_PG_SOCKET_FILE);
        fs::write(&sock_path, b"").unwrap();
        assert_eq!(discover_pg_env(Some(""), Some(tmp.path())), None);
        fs::remove_file(&sock_path).unwrap();

        // Real Unix socket at `<home>/.local/share/pg-index/socket/.s.PGSQL.5432` is detected.
        let _listener = UnixListener::bind(&sock_path).unwrap();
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
    fn pipeline_pins_step_order_fail_loud_presweep_drop_guard_and_skip_vendor() {
        let target = Path::new("/t/main");
        let vendor = Path::new("/t/main-vendor");
        let pg = PgEnv {
            dsn: "postgresql:///devindex".into(),
            socket_dir: None,
        };

        // 1. Full run: pre-sweep -> fmt -> clippy (+ pg-sweep) -> build-busd -> nextest -> doctest -> test-pg-sweep -> vendor -> post-sweep.
        let events = RefCell::new(Vec::<String>::new());
        let seen_args = RefCell::new(Vec::<(String, Vec<String>)>::new());
        let full_cfg = PipelineCfg {
            target_dir: target,
            vendor_target_dir: vendor,
            pg: Some(&pg),
            use_nextest: true,
            skip_vendor: false,
        };
        run_pipeline(
            &full_cfg,
            |label, td, args| {
                events
                    .borrow_mut()
                    .push(format!("{label}@{}", td.display()));
                seen_args.borrow_mut().push((
                    label.to_string(),
                    args.iter().map(|s| (*s).to_string()).collect(),
                ));
                Ok(())
            },
            |_| {
                events.borrow_mut().push("pre-sweep".into());
                Ok(())
            },
            |_| {
                events.borrow_mut().push("post-sweep".into());
            },
        )
        .unwrap();
        assert_eq!(
            *events.borrow(),
            vec![
                "pre-sweep",
                "1/5 fmt@/t/main",
                "2/5 clippy@/t/main",
                "2/5 clippy-pg-sweep@/t/main",
                "3/5 build-busd@/t/main",
                "4/5 nextest@/t/main",
                "4/5 doctest@/t/main",
                "4/5 test-pg-sweep@/t/main",
                "5/5 test-vendor@/t/main-vendor",
                "5/5 test-vendor-tls@/t/main",
                "post-sweep",
            ]
        );
        assert!(seen_args.borrow().iter().any(|(l, a)| {
            l == "2/5 clippy-pg-sweep"
                && a == &[
                    "clippy",
                    "--locked",
                    "-p",
                    "xtask",
                    "--features",
                    "pg-sweep",
                    "--all-targets",
                    "--",
                    "-D",
                    "warnings",
                ]
        }));
        assert!(seen_args.borrow().iter().any(|(l, a)| {
            l == "4/5 test-pg-sweep"
                && a == &["test", "--locked", "-p", "xtask", "--features", "pg-sweep"]
        }));

        // 2. Pre-sweep error fails loud BEFORE any cargo step and does not run post-sweep.
        let pre_events = RefCell::new(Vec::<String>::new());
        let err = run_pipeline(
            &full_cfg,
            |label, _, _| {
                pre_events.borrow_mut().push(label.to_string());
                Ok(())
            },
            |_| Err("pg unreachable".into()),
            |_| pre_events.borrow_mut().push("post-sweep".into()),
        )
        .unwrap_err();
        assert!(err.contains("pre-check sweep-test-schemas failed"), "{err}");
        assert!(pre_events.borrow().is_empty(), "{pre_events:?}");

        // 3. Mid-run step failure still executes post-sweep via DropGuard.
        let fail_events = RefCell::new(Vec::<String>::new());
        let err = run_pipeline(
            &full_cfg,
            |label, _, _| {
                fail_events.borrow_mut().push(label.to_string());
                if label == "2/5 clippy" {
                    Err("clippy failed".into())
                } else {
                    Ok(())
                }
            },
            |_| {
                fail_events.borrow_mut().push("pre-sweep".into());
                Ok(())
            },
            |_| fail_events.borrow_mut().push("post-sweep".into()),
        )
        .unwrap_err();
        assert!(err.contains("clippy failed"), "{err}");
        assert_eq!(
            *fail_events.borrow(),
            vec!["pre-sweep", "1/5 fmt", "2/5 clippy", "post-sweep"]
        );

        // 4. `--skip-vendor` skips ONLY step 5.
        let skip_events = RefCell::new(Vec::<String>::new());
        let skip_cfg = PipelineCfg {
            target_dir: target,
            vendor_target_dir: vendor,
            pg: None,
            use_nextest: false,
            skip_vendor: true,
        };
        run_pipeline(
            &skip_cfg,
            |label, _, _| {
                skip_events.borrow_mut().push(label.to_string());
                Ok(())
            },
            |_| Ok(()),
            |_| {},
        )
        .unwrap();
        assert_eq!(
            *skip_events.borrow(),
            vec![
                "1/5 fmt",
                "2/5 clippy",
                "2/5 clippy-pg-sweep",
                "3/5 build-busd",
                "4/5 cargo-test",
                "4/5 test-pg-sweep",
            ]
        );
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
