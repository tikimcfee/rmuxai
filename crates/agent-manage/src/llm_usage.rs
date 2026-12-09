//! A host's LLM plan usage, as llm-exp's usage widget shows it: the share of each plan
//! limit used and when it resets, per provider.
//!
//! Wire types live in [`agent_wire`]; this module re-exports them and provides
//! [`read_snapshot`] to read the host's cached snapshot file.

pub use agent_wire::{
    ClaudeLimits, ExtraUsage, Limit, LlmUsage, MoneyUsage, QuotaBar, QuotaBars, SNAPSHOT_PATH,
};

/// Path to llm-exp's cached usage snapshot (`$HOME/` [`SNAPSHOT_PATH`]), or
/// `None` when `$HOME` is unset or empty.
pub fn snapshot_path() -> Option<std::path::PathBuf> {
    let home = std::env::var("HOME").ok().filter(|h| !h.is_empty())?;
    Some(std::path::Path::new(&home).join(SNAPSHOT_PATH))
}

/// `read_snapshot` reads the snapshot llm-exp caches for its usage widget, when this host
/// has one (`$HOME/` [`SNAPSHOT_PATH`]). Only the file is read: no provider is asked and no
/// credential touched. A file that can't be read gives an [`LlmUsage`] saying why; no file
/// (or no `$HOME`) gives `None`. `agent manage view` and the roster both read it here.
pub fn read_snapshot() -> Option<LlmUsage> {
    let path = snapshot_path()?.to_string_lossy().into_owned();
    match std::fs::read(&path) {
        Ok(data) => Some(LlmUsage::parse(&path, &data)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => Some(LlmUsage::failed(&path, &format!("reading it: {e}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A snapshot as llm-exp writes it, including a field this side doesn't know.
    const SNAPSHOT: &str = r#"{
      "captured_at": "2026-03-04T12:32:54.24553684-06:00",
      "source": "live",
      "claude": {
        "plan": "max",
        "session": {"pct": 0},
        "week_all": {"pct": 22, "reset_at": "2026-03-05T04:00:00.379427+00:00"},
        "week_model": {"pct": 12, "reset_at": "2026-03-05T04:00:00.379586+00:00"},
        "model_name": "Fable",
        "extra_usage": {"enabled": false, "disabled_reason": "out_of_credits",
                        "used_dollars": 0, "limit_dollars": 200, "pct": 0}
      },
      "glm": {"plan": "pro", "bars": [{"label": "5h", "pct": 40, "used": 400, "limit": 1000}]},
      "agy": {"bars": [{"label": "gemini 5h", "pct": 0, "reset_at": "2026-03-04T22:18:09Z"}]},
      "openrouter": {"used": 1.5, "limit": 10, "currency": "USD"},
      "errors": {"kimi": "token rejected"}
    }"#;

    #[test]
    fn a_snapshot_is_read_as_llm_exp_wrote_it() {
        let u = LlmUsage::parse(
            "/home/user/.cache/llm-exp/usage-snapshot.json",
            SNAPSHOT.as_bytes(),
        );
        assert_eq!(u.error, "");
        assert_eq!(u.path, "/home/user/.cache/llm-exp/usage-snapshot.json");
        assert_eq!(u.captured_at, "2026-03-04T12:32:54.24553684-06:00");
        let c = u.claude.as_ref().unwrap();
        assert_eq!((c.plan.as_str(), c.model_name.as_str()), ("max", "Fable"));
        assert_eq!(c.session, Limit::default());
        assert_eq!(
            (c.week_all.pct, c.week_all.reset_at.as_str()),
            (22, "2026-03-05T04:00:00.379427+00:00")
        );
        let x = c.extra_usage.as_ref().unwrap();
        assert_eq!(
            (x.enabled, x.disabled_reason.as_str(), x.limit_dollars),
            (false, "out_of_credits", 200.0)
        );
        let g = &u.glm.as_ref().unwrap().bars[0];
        assert_eq!((g.pct, g.used, g.limit), (40, 400, 1000));
        assert!(u.kimi.is_none());
        assert_eq!(u.agy.as_ref().unwrap().bars[0].label, "gemini 5h");
        assert_eq!(u.openrouter.as_ref().unwrap().limit, 10.0);
        assert_eq!(u.errors["kimi"], "token rejected");
        assert_eq!(
            u.summary(),
            "claude max: session 0%, week 22%, week fable 12%; glm pro: 5h 40%; \
             agy: gemini 5h 0%; openrouter: $1.50 of $10.00; failed: kimi"
        );

        // What `agent manage view` sends reads back the same.
        let again: LlmUsage = serde_json::from_str(&serde_json::to_string(&u).unwrap()).unwrap();
        assert_eq!(again, u);
    }

    #[test]
    fn a_file_that_isnt_a_snapshot_says_so() {
        let u = LlmUsage::parse("/x", b"{not json");
        assert!(
            u.error.starts_with("not an llm-exp usage snapshot"),
            "{u:?}"
        );
        assert_eq!((u.path.as_str(), u.claude.is_none()), ("/x", true));
    }
}
