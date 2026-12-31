mod connection;
mod coordinator;
pub(crate) mod event_batch;
pub(crate) mod events;
pub(crate) mod frontier;
mod metrics;
mod protocol;
pub(crate) mod recrawl_policy;
mod worker;

pub(crate) mod proto {
    tonic::include_proto!("scout.distributed.v1");
}

const PROTOCOL_VERSION: u32 = 3;
pub(crate) const MAX_BODY_TRANSFER_BYTES: usize = 16 * 1024 * 1024;
const MAX_RPC_MESSAGE_BYTES: usize = 32 * 1024 * 1024;
const MAX_URL_BYTES: usize = 8192;
/// Longest URL that can become a task. PostgreSQL rejects an index entry over 2704 bytes, and the
/// unique index on tasks also holds the run ID and the Source ID.
const MAX_TASK_URL_BYTES: usize = 2048;

pub(crate) use coordinator::{capture_from_accepted_metadata, run_coordinator};
pub(crate) use worker::run_worker;
