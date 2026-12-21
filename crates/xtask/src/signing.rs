//! macOS code signing, and whether this shell can do it.
//!
//! macOS keys the Local Network grant on the signed identifier, and an ad hoc signature does not
//! keep the grant, so `agent` and `agent-busd` carry an Apple-issued one. Only a shell of the
//! GUI login session has the login keychain unlocked (`tools/macsign/README.md`).

use crate::run::{capture, run};
use std::fs;
use std::path::Path;
use std::process::Command;

const IDENTIFIER: &str = "io.github.tikimcfee.rmuxai";

/// The identities in `security find-identity` output: hash, and the rest of the line. Only the
/// numbered lines are identities.
fn identities(listed: &str) -> Vec<(&str, &str)> {
    listed
        .lines()
        .filter_map(|line| {
            let (number, rest) = line.trim().split_once(") ")?;
            number.parse::<u32>().ok()?;
            rest.split_once(' ')
        })
        .collect()
}

/// Why no identity can sign, and what to do, from the listing that includes invalid ones.
fn no_identity(all: &str) -> String {
    let invalid = identities(all);
    let names: String = invalid
        .iter()
        .map(|(_, name)| format!("\n  {name}"))
        .collect();
    if names.contains("CERT_EXPIRED") {
        format!(
            "the code-signing certificate has expired:{names}\nRenew it in Xcode (Settings > \
             Accounts > your team > Manage Certificates > + > Apple Development), then try again."
        )
    } else if !invalid.is_empty() {
        format!(
            "no valid code-signing identity; the keychain has these, which are not:{names}\nFix \
             or replace the certificate (Xcode > Settings > Accounts > Manage Certificates), or \
             name an identity."
        )
    } else {
        "no code-signing identity in the keychain: create an Apple Development certificate in \
         Xcode (Settings > Accounts), or name an identity."
            .to_owned()
    }
}

/// `named`, else the keychain's first valid identity.
pub fn identity(named: Option<&str>) -> Result<String, String> {
    if let Some(named) = named.filter(|n| !n.is_empty()) {
        return Ok(named.to_owned());
    }
    let list = |args: &[&str]| capture(Command::new("security").arg("find-identity").args(args));
    let valid = list(&["-v", "-p", "codesigning"])?;
    match identities(&valid).first() {
        Some((hash, _)) => Ok((*hash).to_owned()),
        None => Err(no_identity(&list(&["-p", "codesigning"])?)),
    }
}

/// The login session this shell belongs to; `Aqua` is the GUI's.
fn session() -> String {
    capture(Command::new("launchctl").arg("managername"))
        .map_or_else(|_| "unknown".to_owned(), |name| name.trim().to_owned())
}

/// What to add to a signing failure outside the GUI session.
fn session_hint() -> String {
    match session().as_str() {
        "Aqua" => String::new(),
        other => format!(
            "\nThis shell is not in the Mac's GUI login session (launchctl managername: {other}), \
             and only there is the login keychain unlocked. Build in a terminal on the Mac, or in \
             a g3d-termd daemon started from one or by a LaunchAgent (tools/macsign/README.md)."
        ),
    }
}

fn codesign(file: &Path, identity: &str, more: &[&str]) -> Result<(), String> {
    let tool = || Command::new("codesign");
    run(tool()
        .args(["--force", "--options", "runtime"])
        .args(more)
        .args(["--sign", identity])
        .arg(file))
    .map_err(|e| {
        format!(
            "{e} on {} with identity {identity}{}",
            file.display(),
            session_hint()
        )
    })?;
    run(tool().args(["--verify", "--strict"]).arg(file))
}

/// Signs `bin` under this project's identifier and verifies it.
pub fn sign(bin: &Path, identity: &str) -> Result<(), String> {
    codesign(bin, identity, &["--identifier", IDENTIFIER])
}

/// Says which session and keychain this shell has, and signs a scratch copy of a system program.
pub fn probe_session(named: Option<&str>) -> Result<(), String> {
    if !cfg!(target_os = "macos") {
        return Err("signing sessions are macOS's".to_owned());
    }
    println!("launchctl managername: {}", session());
    let security = |args: &[&str]| {
        let out = Command::new("security").args(args).output();
        out.map(|o| {
            // show-keychain-info answers on stderr, whether or not it succeeds.
            let text = [o.stdout, o.stderr].concat();
            let text = String::from_utf8_lossy(&text).trim().to_owned();
            (o.status.success(), text)
        })
        .map_err(|e| format!("cannot run security: {e}"))
    };
    if let (true, listed) = security(&["default-keychain", "-d", "user"])? {
        let keychain = listed.trim_matches('"');
        println!("default keychain:      {keychain}");
        let (unlocked, info) = security(&["show-keychain-info", keychain])?;
        let state = if unlocked { "unlocked: " } else { "" };
        println!("keychain status:       {state}{info}");
    }
    let identity = identity(named)?;
    println!("codesign identity:     {identity}");
    let dir = tempfile::tempdir().map_err(|e| format!("no scratch directory: {e}"))?;
    let probe = dir.path().join("probe");
    fs::copy("/usr/bin/true", &probe).map_err(|e| format!("cannot copy a program: {e}"))?;
    codesign(&probe, &identity, &[])?;
    println!("result:                OK (signed and verified a scratch binary)");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: &str = "0123456789ABCDEF0123456789ABCDEF01234567";

    #[test]
    fn only_numbered_lines_are_identities() {
        assert_eq!(identities("     0 valid identities found\n"), []);
        let listed =
            format!("  1) {HASH} \"Apple Development: A\"\n     1 valid identities found\n");
        assert_eq!(identities(&listed), [(HASH, "\"Apple Development: A\"")]);
    }

    #[test]
    fn the_reason_no_identity_can_sign_is_named() {
        let expired = format!("  1) {HASH} \"Apple Development: A\" (CSSMERR_TP_CERT_EXPIRED)\n");
        let said = no_identity(&expired);
        assert!(said.contains("has expired") && said.contains("Apple Development: A"));
        assert!(!said.contains(HASH));
        let revoked = format!("  1) {HASH} \"Apple Development: A\" (CSSMERR_TP_CERT_REVOKED)\n");
        assert!(no_identity(&revoked).contains("which are not"));
        assert!(no_identity("     0 identities found\n").contains("no code-signing identity in"));
    }
}
