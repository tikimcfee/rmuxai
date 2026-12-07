//! No-op OS listener stub for targets other than Linux and macOS.

use tokio::sync::mpsc;

use crate::probe::ProbeEvent;

pub struct OsListeners;

impl OsListeners {
    pub fn start(_probe_tx: mpsc::Sender<ProbeEvent>) -> Self {
        Self
    }

    pub async fn stop(self) {}
}
