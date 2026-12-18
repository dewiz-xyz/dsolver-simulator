//! Keep a replacement's first snapshots on one block. Tycho's catch-up merge
//! retains only the final header, so a consumer cannot distinguish 59 → 60 → 61
//! from a missing 60 after the merge. Align before any snapshots are requested.
//! Ordinary starts and subsequent live deltas still use Tycho's normal behavior.
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use tokio::sync::{mpsc, Barrier, Mutex};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tycho_simulation::{
    tycho_client::{
        deltas::{DeltasClient, SubscriptionOptions},
        feed::{
            component_tracker::ComponentFilter, synchronizer::ProtocolStateSynchronizer,
            BlockHeader, BlockSynchronizer, BlockSynchronizerError, FeedMessage,
        },
        rpc::HttpRPCClientOptions,
        stream::ProtocolSystemsInfo,
        DeltasError, HttpRPCClient, WsDeltasClient,
    },
    tycho_common::models::{blockchain::BlockAggregatedChanges, Chain, ExtractorIdentity},
};
use uuid::Uuid;

use super::{
    BroadcasterProtocols, RawResyncPolicy, PROTOCOL_RETRY, RAW_TIMEOUT_SECS, SOCKET_RETRY,
};

type Deltas = mpsc::Receiver<BlockAggregatedChanges>;
type RawFeed = mpsc::Receiver<Result<FeedMessage<BlockHeader>, BlockSynchronizerError>>;

struct SnapshotStart {
    arrivals: Barrier,
    latest: Mutex<Option<BlockHeader>>,
    failed: CancellationToken,
}

impl SnapshotStart {
    fn new(count: usize) -> Self {
        Self {
            arrivals: Barrier::new(count),
            latest: Mutex::new(None),
            failed: CancellationToken::new(),
        }
    }

    async fn align(&self, mut input: Deltas) -> Result<Deltas> {
        let mut first = next_full_block(&mut input).await?;
        {
            let mut latest = self.latest.lock().await;
            if latest
                .as_ref()
                .is_none_or(|head| first.block.number > head.number)
            {
                *latest = Some(BlockHeader::from(&first));
            }
        }
        self.arrivals.wait().await;
        let target = self
            .latest
            .lock()
            .await
            .clone()
            .context("missing initial block")?;
        while first.block.number < target.number {
            let next = next_full_block(&mut input).await?;
            ensure!(
                first.block.number.checked_add(1) == Some(next.block.number)
                    && next.block.parent_hash == first.block.hash,
                "nonconsecutive delta before replacement snapshot"
            );
            first = next;
        }
        ensure!(
            first.block.hash == target.hash && first.block.parent_hash == target.parent_hash,
            "conflicting replacement snapshot hashes"
        );

        // The synchronizer seeds all state from the full snapshot at this height.
        // Reinsert that block and forward the untouched tail with backpressure.
        let (tx, output) = mpsc::channel(1);
        tokio::spawn(async move {
            let mut current = first;
            while tx.send(current).await.is_ok() {
                tokio::select! {
                    () = tx.closed() => break,
                    next = input.recv() => match next {
                        Some(delta) => current = delta,
                        None => break,
                    },
                }
            }
        });
        Ok(output)
    }
}

async fn next_full_block(input: &mut Deltas) -> Result<BlockAggregatedChanges> {
    let delta = input
        .recv()
        .await
        .context("subscription ended during alignment")?;
    ensure!(
        !delta.revert && delta.partial_block_index.is_none(),
        "invalid initial replacement block"
    );
    Ok(delta)
}

#[derive(Clone)]
struct AlignedSubscription {
    socket: WsDeltasClient,
    start: Arc<SnapshotStart>,
    initialized: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl DeltasClient for AlignedSubscription {
    async fn subscribe(
        &self,
        id: ExtractorIdentity,
        options: SubscriptionOptions,
    ) -> Result<(Uuid, Deltas), DeltasError> {
        let (subscription, input) = self.socket.subscribe(id, options).await?;
        // The rendezvous is per initial protocol subscription, never a retry.
        if self.initialized.swap(true, Ordering::AcqRel) {
            return Ok((subscription, input));
        }
        let aligned = self.start.align(input).await.map_err(|err| {
            self.start.failed.cancel();
            tracing::warn!(%err, "Tycho replacement alignment failed");
            DeltasError::TransportError(err.to_string())
        })?;
        Ok((subscription, aligned))
    }

    async fn unsubscribe(&self, id: Uuid) -> Result<(), DeltasError> {
        self.socket.unsubscribe(id).await
    }

    async fn connect(&self) -> Result<JoinHandle<Result<(), DeltasError>>, DeltasError> {
        self.socket.connect().await
    }

    async fn close(&self) -> Result<(), DeltasError> {
        self.socket.close().await
    }
}

// TychoStreamBuilder does not expose a subscription hook. Use the same public
// Tycho clients and synchronizers as raw_base_builder, with one shared socket.
pub(super) async fn build(
    url: &str,
    key: &str,
    chain: Chain,
    protocols: &BroadcasterProtocols,
    filter: ComponentFilter,
) -> Result<(JoinHandle<()>, RawFeed)> {
    let policy = RawResyncPolicy::for_chain(chain.id()).context("unsupported raw resync chain")?;
    let names: HashSet<_> = protocols
        .native
        .iter()
        .chain(&protocols.vm)
        .map(|p| p.as_str().to_owned())
        .collect();
    ensure!(
        !names.is_empty(),
        "replacement requires protocol subscriptions"
    );
    let start = Arc::new(SnapshotStart::new(names.len()));
    let socket = WsDeltasClient::new_with_reconnects(
        &format!("wss://{url}"),
        Some(key),
        u64::MAX,
        SOCKET_RETRY,
    )?;
    let rpc = HttpRPCClient::new(
        &format!("https://{url}"),
        HttpRPCClientOptions::new()
            .with_auth_key(Some(key.to_owned()))
            .with_compression(true),
    )?;
    let systems = ProtocolSystemsInfo::fetch(&rpc, chain, &names).await;
    // The Base and Ethereum defaults in Tycho 0.525.0 allow 50 missed blocks. The shorter
    // resync deadline still bounds startup if any subscription never arrives.
    let block_secs = chain.try_block_time_secs()?;
    let mut blocks = BlockSynchronizer::new(
        Duration::from_secs(block_secs),
        Duration::from_secs(RAW_TIMEOUT_SECS),
        50,
    );
    for name in names {
        let dci = systems.dci_protocols.contains(&name);
        let id = ExtractorIdentity { chain, name };
        let client = AlignedSubscription {
            socket: socket.clone(),
            start: Arc::clone(&start),
            initialized: Arc::default(),
        };
        // Keep Tycho's raw defaults for balances, full snapshots, TVL and compression.
        let protocol = ProtocolStateSynchronizer::new(
            id.clone(),
            true,
            filter.clone(),
            u64::MAX,
            PROTOCOL_RETRY,
            true,
            false,
            true,
            rpc.clone(),
            client,
            block_secs + RAW_TIMEOUT_SECS,
        )
        .with_dci(dci)
        .with_snapshot_jitter(policy.snapshot_jitter);
        blocks = blocks.register_synchronizer(id, protocol);
    }
    let connection = socket.connect().await?;
    let (sync, feed) = tokio::select! {
        biased;
        () = start.failed.cancelled() => anyhow::bail!("invalid Tycho replacement start"),
        result = blocks.run() => result?,
    };
    // SessionWorker owns the entire runtime, including all child tasks on error.
    let monitor = tokio::spawn(async move {
        tokio::select! {
            _ = connection => (),
            _ = sync => (),
        }
    });
    Ok((monitor, feed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tycho_simulation::tycho_common::{models::blockchain::Block, Bytes};

    fn delta(height: u8) -> BlockAggregatedChanges {
        BlockAggregatedChanges {
            block: Block {
                number: u64::from(height),
                hash: Bytes::from([height; 32]),
                parent_hash: Bytes::from([height - 1; 32]),
                ..Block::default()
            },
            ..BlockAggregatedChanges::default()
        }
    }

    async fn input(frames: impl IntoIterator<Item = BlockAggregatedChanges>) -> Result<Deltas> {
        let (tx, rx) = mpsc::channel(4);
        for frame in frames {
            tx.send(frame).await?;
        }
        Ok(rx)
    }

    #[tokio::test]
    async fn staggered_starts_snapshot_at_60_then_deliver_61_once() -> Result<()> {
        let start = SnapshotStart::new(2);
        let early = input([delta(59), delta(60), delta(61)]).await?;
        let late = input([delta(60), delta(61)]).await?;
        let (a, b) = tokio::try_join!(start.align(early), start.align(late))?;
        for mut protocol in [a, b] {
            assert_eq!(protocol.recv().await, Some(delta(60)));
            assert_eq!(protocol.recv().await, Some(delta(61)));
            assert!(protocol.recv().await.is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_peer_at_60_cannot_cover_a_missing_or_invalid_delta() -> Result<()> {
        let mut fork = delta(60);
        fork.block.hash = Bytes::from([99; 32]);
        let mut disconnected = delta(60);
        disconnected.block.parent_hash = Bytes::from([99; 32]);
        let mut partial = delta(60);
        partial.partial_block_index = Some(0);
        let mut reverted = delta(60);
        reverted.revert = true;
        for bad in [delta(61), fork, disconnected, partial, reverted] {
            let start = SnapshotStart::new(2);
            let early = input([delta(59), bad]).await?;
            let late = input([delta(60), delta(61)]).await?;
            let (a, b) = tokio::join!(start.align(early), start.align(late));
            assert!(a.is_err());
            assert!(b.is_ok());
        }
        Ok(())
    }
}
