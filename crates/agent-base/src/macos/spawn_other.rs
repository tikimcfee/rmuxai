use std::path::Path;

use super::ErrUnsupported;

/// Whether spawn_disclaimed works in this build.
pub const SUPPORTED: bool = false;

/// Always fails outside darwin builds, with `ErrUnsupported`.
pub fn spawn_disclaimed<A: AsRef<str>, E: AsRef<str>>(
    _path: &str,
    _argv: &[A],
    _env: &[E],
) -> anyhow::Result<i32> {
    Err(ErrUnsupported.into())
}

/// Always fails outside darwin builds, with `ErrUnsupported`.
pub fn spawn_disclaimed_to<A: AsRef<str>, E: AsRef<str>>(
    _path: &str,
    _argv: &[A],
    _env: &[E],
    _log_path: Option<&Path>,
) -> anyhow::Result<i32> {
    Err(ErrUnsupported.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_here() {
        let err = spawn_disclaimed("/bin/true", &["true"], &[] as &[&str]).unwrap_err();
        assert!(err.downcast_ref::<ErrUnsupported>().is_some());
        let err2 = spawn_disclaimed_to("/bin/true", &["true"], &[] as &[&str], None).unwrap_err();
        assert!(err2.downcast_ref::<ErrUnsupported>().is_some());
    }
}
