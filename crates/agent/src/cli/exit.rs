//! Exit codes (Go: internal/cli/exit.go): 0 done, 1 failed, and the codes a
//! command chooses with an [`ExitError`]: wait's 2 on a timeout, friction add's 3
//! when it finds a similar entry instead of filing.

use std::fmt;

/// An error that exits with a code other than 1, e.g. wait's timeout. Commands
/// return it rather than exiting, so the run is still recorded and the bus
/// publisher flushed. It prints as the error it carries.
#[derive(Debug)]
pub struct ExitError {
    pub code: i32,
    pub err: anyhow::Error,
    /// Optional hint printed on stderr right after `Error: ...` (suppressed by `-q`).
    pub hint: Option<String>,
    /// When true, `execute_ctx` skips printing `Error: ...` because a child
    /// process (such as `g3d --fd`) already printed its own diagnostic, while
    /// still printing `hint` (if any), recording the command log, and exiting
    /// with `code`.
    pub silent: bool,
    /// Optional terminating signal (e.g., `SIGINT`, `SIGTERM`, `SIGHUP`,
    /// `SIGQUIT`). When set to one of those signals, [`exit_process`] restores
    /// `SIG_DFL`, unblocks the signal, and re-raises it after cleanup so the
    /// invoking shell observes genuine signal death.
    pub signal: Option<i32>,
}

impl ExitError {
    pub fn new(code: i32, err: anyhow::Error) -> ExitError {
        ExitError {
            code,
            err,
            hint: None,
            silent: false,
            signal: None,
        }
    }

    pub fn silent(code: i32, err: anyhow::Error) -> ExitError {
        ExitError {
            code,
            err,
            hint: None,
            silent: true,
            signal: None,
        }
    }

    pub fn from_signal(sig: i32, err: anyhow::Error) -> ExitError {
        ExitError {
            code: 128 + sig,
            err,
            hint: None,
            silent: true,
            signal: Some(sig),
        }
    }

    pub fn with_hint(mut self, hint: impl Into<String>) -> ExitError {
        self.hint = Some(hint.into());
        self
    }
}

impl fmt::Display for ExitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The whole chain of the error it carries, as Go's err.Error() is.
        write!(f, "{:#}", self.err)
    }
}

impl std::error::Error for ExitError {}

/// The process exit code for execute's error: an ExitError's code anywhere in
/// its chain, else 1.
pub fn exit_code(err: &anyhow::Error) -> i32 {
    err.chain()
        .find_map(|e| e.downcast_ref::<ExitError>())
        .map_or(1, |e| e.code)
}

/// Optional hint carried on an [`ExitError`] to print right after `Error: ...`.
pub fn error_hint(err: &anyhow::Error) -> Option<&str> {
    err.chain()
        .find_map(|e| e.downcast_ref::<ExitError>())
        .and_then(|e| e.hint.as_deref())
}

/// Whether `execute_ctx` should suppress `Error: ...` for `err` (a child
/// process already printed its own error).
pub fn is_silent(err: &anyhow::Error) -> bool {
    err.chain()
        .find_map(|e| e.downcast_ref::<ExitError>())
        .is_some_and(|e| e.silent)
}

/// Optional terminating signal carried on an [`ExitError`].
pub fn exit_signal(err: &anyhow::Error) -> Option<i32> {
    err.chain()
        .find_map(|e| e.downcast_ref::<ExitError>())
        .and_then(|e| e.signal)
}

/// Terminates the process for `err` after `execute` cleanup has completed.
/// For `SIGINT`, `SIGTERM`, `SIGHUP`, and `SIGQUIT`, restores `SIG_DFL`,
/// unblocks the signal, and signals this process so shells observe genuine
/// signal death rather than a synthetic `128 + sig` exit code.
pub fn exit_process(err: &anyhow::Error) -> ! {
    #[cfg(unix)]
    if let Some(sig) = exit_signal(err)
        && matches!(
            sig,
            libc::SIGINT | libc::SIGTERM | libc::SIGHUP | libc::SIGQUIT
        )
    {
        // SAFETY: restoring default disposition, unblocking `sig`, and
        // signaling our own pid right before process termination.
        unsafe {
            libc::signal(sig, libc::SIG_DFL);
            let mut set: libc::sigset_t = std::mem::zeroed();
            libc::sigemptyset(&mut set);
            libc::sigaddset(&mut set, sig);
            libc::sigprocmask(libc::SIG_UNBLOCK, &set, std::ptr::null_mut());
            libc::kill(libc::getpid(), sig);
        }
    }
    std::process::exit(exit_code(err));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes() {
        assert_eq!(exit_code(&anyhow::anyhow!("failed")), 1);
        let timeout = anyhow::Error::new(ExitError::new(2, anyhow::anyhow!("timed out after 1s")));
        assert_eq!(exit_code(&timeout), 2);
        assert_eq!(timeout.to_string(), "timed out after 1s");
        let wrapped = timeout.context("waiting");
        assert_eq!(
            exit_code(&wrapped),
            2,
            "found through context, as errors.As does"
        );
        let inner = anyhow::anyhow!("no such entry").context("filing");
        assert_eq!(
            format!("{:#}", anyhow::Error::new(ExitError::new(3, inner))),
            "filing: no such entry"
        );
        let hinted = anyhow::Error::new(
            ExitError::new(4, anyhow::anyhow!("owned")).with_hint("try --force"),
        )
        .context("attaching");
        assert_eq!(exit_code(&hinted), 4);
        assert_eq!(error_hint(&hinted), Some("try --force"));
        assert_eq!(error_hint(&anyhow::anyhow!("plain")), None);
        assert!(!is_silent(&hinted));
        let silent = anyhow::Error::new(
            ExitError::silent(3, anyhow::anyhow!("demoted")).with_hint("attach again"),
        );
        assert_eq!(exit_code(&silent), 3);
        assert!(is_silent(&silent));
        assert_eq!(error_hint(&silent), Some("attach again"));
        assert_eq!(exit_signal(&silent), None);
        let sig_err = anyhow::Error::new(ExitError::from_signal(
            libc::SIGINT,
            anyhow::anyhow!("interrupted"),
        ))
        .context("waiting");
        assert_eq!(exit_code(&sig_err), 128 + libc::SIGINT);
        assert!(is_silent(&sig_err));
        assert_eq!(exit_signal(&sig_err), Some(libc::SIGINT));
    }
}
