//! Schema v3 legacy `OP_FRICTION` refusal and friction status helper.

use anyhow::{Result, bail};

use agent_bus::{FrictionRequest, FrictionResponse};
pub use agent_bus::FRICTION_MOVED_REFUSAL;

use super::agent_service::AgentService;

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
