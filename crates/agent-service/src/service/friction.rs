//! Schema v3 legacy `OP_FRICTION` refusal and friction status helper.

use anyhow::{Result, bail};

use agent_bus::{FrictionRequest, FrictionResponse};

use super::agent_service::AgentService;

/// Exact refusal returned by legacy `OP_FRICTION` and `OP_FRICTION_RESOLVE`
/// handlers once friction moved to the hub task store (schema v3).
pub const FRICTION_MOVED_REFUSAL: &str =
    "friction moved to the hub task store; upgrade agent here, then run agent friction list";

/// Reports whether a compat friction status string represents an open item.
pub fn friction_is_open(status: &str) -> bool {
    status == "open" || status == "accepted"
}

impl AgentService {
    /// Legacy `OP_FRICTION` RPC handler: refuses with the schema-v3 moved text.
    pub fn serve_friction(&self, _req: &FrictionRequest) -> Result<FrictionResponse> {
        bail!("{FRICTION_MOVED_REFUSAL}")
    }
}
