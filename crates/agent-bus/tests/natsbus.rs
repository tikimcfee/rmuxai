#![recursion_limit = "256"]

#[path = "natsbus/common.rs"]
mod common;
#[path = "natsbus/contract.rs"]
mod contract;
#[path = "natsbus/daemon.rs"]
mod daemon;
#[path = "natsbus/events.rs"]
mod events;
#[path = "natsbus/fleet.rs"]
mod fleet;
#[path = "natsbus/identity.rs"]
mod identity;
#[path = "natsbus/kinds.rs"]
mod kinds;
#[path = "natsbus/practice.rs"]
mod practice;
#[path = "natsbus/public_ca.rs"]
mod public_ca;
#[path = "natsbus/rpc.rs"]
mod rpc;
#[path = "natsbus/stream.rs"]
mod stream;
#[path = "natsbus/tasks.rs"]
mod tasks;
#[path = "natsbus/version.rs"]
mod version;
#[path = "natsbus/zclient.rs"]
mod zclient;
#[path = "natsbus/zpolicy.rs"]
mod zpolicy;
#[path = "natsbus/zrouter.rs"]
mod zrouter;
