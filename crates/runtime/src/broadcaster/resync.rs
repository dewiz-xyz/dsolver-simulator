//! Policy for the raw on-chain stream only. RFQ connections are independent.
use std::time::Duration;

#[derive(Clone, Copy)]
pub(crate) struct RawResyncPolicy {
    pub(crate) commit_budget: Duration,
    pub(crate) snapshot_jitter: Duration,
    pub(crate) started: &'static str,
    pub(crate) committed: &'static str,
    pub(crate) failed: &'static str,
}

impl RawResyncPolicy {
    pub(crate) fn for_chain(chain_id: u64) -> Option<Self> {
        // tycho-client applies this only to retries that need a snapshot.
        // Fresh builders and consecutive blocks skip the randomized delay.
        let snapshot_jitter = Duration::from_secs(5);
        match chain_id {
            1 => Some(Self {
                commit_budget: Duration::from_secs(30),
                snapshot_jitter,
                started: "tycho_ethereum_resync_started",
                committed: "tycho_ethereum_resync_committed",
                failed: "ethereum_session_failed",
            }),
            8453 => Some(Self {
                commit_budget: Duration::from_secs(20),
                snapshot_jitter,
                started: "tycho_base_resync_started",
                committed: "tycho_base_resync_committed",
                failed: "base_session_failed",
            }),
            _ => None,
        }
    }
}
