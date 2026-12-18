use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;

use anyhow::{anyhow, Result};
use tokio::sync::{mpsc, Mutex};
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

use super::{
    base_heads, publisher_config, raw_feed, raw_feed_for_protocols, wait_for_committed_recovery,
    BlockHeader, BlockIdentity, BroadcasterBackend, BroadcasterMessageKind, BroadcasterReadiness,
    BroadcasterRedisPublisher, BroadcasterServiceState, BroadcasterSnapshotCache,
    BroadcasterUpstreamState, Bytes, ChainHeadObserver, FeedMessage, ProtocolKind,
    ServiceFakeRedisWriter, Snapshot,
};
use crate::models::stream_health::StreamHealth;
use crate::stream::{
    supervise_base_raw_stream,
    tests::{test_recovery_config, test_supervisor_config},
    BroadcasterStreamControls,
};

const LIMIT: Duration = Duration::from_secs(5);

fn head(number: u8) -> BlockIdentity {
    BlockIdentity {
        number: u64::from(number),
        hash: Bytes::from([number; 32]),
    }
}

fn snapshot(n: u8) -> FeedMessage<BlockHeader> {
    // Ekubo's subscription was ready with zero tracked pools in all four censuses.
    let mut feed = raw_feed_for_protocols(u64::from(n), n, n - 1, &["uniswap_v2", "ekubo_v3"]);
    if let Some(message) = feed.state_msgs.get_mut("ekubo_v3") {
        message.snapshots = Snapshot::default();
    }
    feed
}

async fn active_writer() -> Result<(
    BroadcasterServiceState,
    ServiceFakeRedisWriter,
    ChainHeadObserver,
)> {
    let writer = ServiceFakeRedisWriter::default();
    let protocols = vec![ProtocolKind::UniswapV2, ProtocolKind::EkuboV3];
    let observer = ChainHeadObserver::ready_for_test(head(10));
    let mut config = publisher_config();
    config.chain_id = 8453;
    let publisher = Arc::new(
        BroadcasterRedisPublisher::new(config, Arc::new(writer.clone()))
            .with_required_protocols(protocols.clone(), Vec::new()),
    );
    publisher
        .promote(base_heads([BroadcasterBackend::Native]), "test_active")
        .await?;
    let service = BroadcasterServiceState::with_lifecycle_gate(
        8_388_608,
        BroadcasterSnapshotCache::new(8453, vec![BroadcasterBackend::Native]),
        BroadcasterUpstreamState::default(),
        publisher,
        Arc::new(Mutex::new(())),
    )
    .with_chain_head_observer(observer.clone(), protocols, Vec::new());
    service.mark_upstream_connected().await;
    assert!(service.apply_feed_message(&snapshot(10)).await?);
    BroadcasterServiceState::run_snapshot_export_preflight(std::slice::from_ref(&service)).await?;
    assert_eq!(
        service.status_snapshot().await.readiness,
        BroadcasterReadiness::Ready
    );
    Ok((service, writer, observer))
}

type FeedSender =
    mpsc::Sender<Result<FeedMessage<BlockHeader>, Box<dyn std::error::Error + Send + Sync>>>;
type Sessions = mpsc::UnboundedReceiver<FeedSender>;

fn supervise(
    service: &BroadcasterServiceState,
    stop: CancellationToken,
) -> (Sessions, tokio::task::JoinHandle<Result<()>>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let task = tokio::spawn(supervise_base_raw_stream(
        move || async move {
            let (input, output) = mpsc::channel(4);
            tx.send(input)
                .map_err(|_| anyhow!("session observer closed"))?;
            Ok((
                tokio::spawn(std::future::pending()),
                ReceiverStream::new(output),
            ))
        },
        Arc::new(StreamHealth::new()),
        test_supervisor_config(),
        test_recovery_config(),
        BroadcasterStreamControls {
            service: service.clone(),
            stop,
        },
    ));
    (rx, task)
}

async fn trigger_gap(sessions: &mut Sessions) -> Result<FeedSender> {
    let old = timeout(LIMIT, sessions.recv())
        .await?
        .ok_or_else(|| anyhow!("no original session"))?;
    old.send(Ok(snapshot(12))).await?;
    let fresh = timeout(LIMIT, sessions.recv())
        .await?
        .ok_or_else(|| anyhow!("no replacement session"))?;
    assert!(old.is_closed());
    Ok(fresh)
}

#[tokio::test]
async fn rebuilds_only_the_feed_and_rechecks_rpc_without_another_block() -> Result<()> {
    let (service, writer, observer) = active_writer().await?;
    // Drain the immediate startup export. Only a wake can run the next one in time.
    let old = service
        .snapshot_artifact
        .read()
        .await
        .clone()
        .ok_or_else(|| anyhow!("no snapshot"))?;
    crate::broadcaster::app::spawn_snapshot_artifact_refresh_task(
        vec![service.clone()],
        Duration::from_secs(3600),
    );
    timeout(LIMIT, async {
        while service
            .snapshot_artifact
            .read()
            .await
            .as_ref()
            .is_none_or(|a| Arc::ptr_eq(&old, a))
        {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let generation = writer.active_generation().await;
    let before = writer.appends().await.len();
    let stop = CancellationToken::new();
    let (mut sessions, task) = supervise(&service, stop.clone());
    // An apparently complete gap frame at the exact RPC head is still untrusted.
    observer.observe_for_test(head(12));
    let fresh = trigger_gap(&mut sessions).await?;
    assert!(service.cache.replacement_pending().await);
    assert!(service.create_snapshot_session(LIMIT).await?.is_none());
    service.broadcast_heartbeat().await?;
    assert_eq!(writer.appends().await.len(), before);
    // Keep the fresh session behind a mismatched RPC hash while it catches up.
    observer.observe_for_test(BlockIdentity {
        number: 13,
        hash: head(14).hash,
    });
    assert!(!service.apply_feed_message(&snapshot(13)).await?);
    service.recheck_base_reference().await?;
    assert_eq!(writer.appends().await.len(), before);
    assert_ne!(
        service.status_snapshot().await.readiness,
        BroadcasterReadiness::Ready
    );
    observer.observe_for_test(head(13));
    wait_for_committed_recovery(&service, 13, LIMIT).await?;
    timeout(LIMIT, async {
        while service.base_resync_active.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert!(service.base_resync_ready().await);
    let session = service
        .create_snapshot_session(LIMIT)
        .await?
        .ok_or_else(|| anyhow!("no post-commit session"))?;
    let boundary = service
        .redis_publisher
        .status_snapshot()
        .await
        .replay_boundary
        .ok_or_else(|| anyhow!("no commit boundary"))?;
    assert!(boundary.exclusive_message_seq > old.redis_replay_boundary.exclusive_message_seq);
    assert_eq!(session.redis_replay_boundary, boundary);
    observer.observe_for_test(head(14));
    fresh.send(Ok(snapshot(14))).await?;
    timeout(LIMIT, async {
        while service.upstream.last_native_block().await != Some(14) {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(writer.active_generation().await, generation);
    let entries = writer.appends().await;
    assert_eq!(
        entries
            .iter()
            .skip(before)
            .map(|entry| entry.kind)
            .collect::<Vec<_>>(),
        [
            BroadcasterMessageKind::RecoveryStart,
            BroadcasterMessageKind::RecoveryChunk,
            BroadcasterMessageKind::RecoveryCommit,
            BroadcasterMessageKind::Update
        ]
    );
    assert!(sessions.try_recv().is_err());
    stop.cancel();
    timeout(LIMIT, task).await???;
    Ok(())
}

#[tokio::test]
async fn missing_protocol_and_second_gap_do_not_publish_or_start_another_session() -> Result<()> {
    let (service, writer, observer) = active_writer().await?;
    let before = writer.appends().await.len();
    let (mut sessions, task) = supervise(&service, CancellationToken::new());
    let fresh = trigger_gap(&mut sessions).await?;
    observer.observe_for_test(head(13));
    fresh.send(Ok(raw_feed(13, 13, 12))).await?;
    let mut skipped = snapshot(15);
    for msg in skipped.state_msgs.values_mut() {
        msg.snapshots = Snapshot::default();
    }
    fresh.send(Ok(skipped)).await?;
    let err = timeout(LIMIT, task)
        .await??
        .err()
        .ok_or_else(|| anyhow!("expected failure"))?;
    assert!(err.to_string().contains("nonconsecutive"));
    assert!(sessions.try_recv().is_err());
    assert_eq!(writer.appends().await.len(), before);
    Ok(())
}

#[tokio::test]
async fn rejects_an_empty_snapshot_for_a_previously_populated_protocol() -> Result<()> {
    let (service, writer, observer) = active_writer().await?;
    let before = writer.appends().await.len();
    let _committed = service.begin_base_resync().await?;
    observer.observe_for_test(head(13));
    let mut empty = snapshot(13);
    for msg in empty.state_msgs.values_mut() {
        msg.snapshots = Snapshot::default();
    }
    assert!(service.apply_feed_message(&empty).await.is_err());
    assert_eq!(writer.appends().await.len(), before);
    Ok(())
}

#[tokio::test]
async fn lease_loss_prevents_opening_the_replacement_session() -> Result<()> {
    let (service, writer, _) = active_writer().await?;
    writer.expire_active_writer().await;
    let (mut sessions, task) = supervise(&service, CancellationToken::new());
    let input = timeout(LIMIT, sessions.recv())
        .await?
        .ok_or_else(|| anyhow!("missing stream"))?;
    input.send(Ok(snapshot(12))).await?;
    assert!(timeout(LIMIT, task).await??.is_err());
    assert!(sessions.try_recv().is_err());
    Ok(())
}

#[tokio::test]
async fn silent_replacement_exhausts_the_budget_instead_of_looping() -> Result<()> {
    let (service, writer, _) = active_writer().await?;
    let before = writer.appends().await.len();
    let (mut sessions, task) = supervise(&service, CancellationToken::new());
    let _fresh = trigger_gap(&mut sessions).await?;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(21)).await;
    let err = timeout(LIMIT, task)
        .await??
        .err()
        .ok_or_else(|| anyhow!("expected timeout"))?;
    assert!(err.to_string().contains("gap budget"));
    assert!(sessions.try_recv().is_err());
    assert_eq!(writer.appends().await.len(), before);
    Ok(())
}

#[tokio::test]
async fn slow_snapshot_after_a_late_commit_keeps_the_same_session_and_writer() -> Result<()> {
    let (service, writer, observer) = active_writer().await?;
    let generation = writer.active_generation().await;
    let stop = CancellationToken::new();
    let (mut sessions, task) = supervise(&service, stop.clone());
    let fresh = trigger_gap(&mut sessions).await?;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(16)).await;
    observer.observe_for_test(head(13));
    fresh.send(Ok(snapshot(13))).await?;
    wait_for_committed_recovery(&service, 13, LIMIT).await?;
    let boundary = service.redis_publisher.replay_boundary().await?;

    // A 17-second export crosses the rebuild deadline. Until installation the
    // new feed should keep running, but the old snapshot must stay unavailable.
    tokio::time::advance(Duration::from_secs(17)).await;
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    assert!(service.create_snapshot_session(LIMIT).await?.is_none());
    BroadcasterServiceState::run_snapshot_export_preflight(std::slice::from_ref(&service)).await?;
    timeout(LIMIT, async {
        while service.base_resync_active() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await?;
    let session = service
        .create_snapshot_session(LIMIT)
        .await?
        .ok_or_else(|| anyhow!("no post-commit session"))?;
    assert_eq!(session.redis_replay_boundary, boundary);
    assert_eq!(writer.active_generation().await, generation);
    assert!(!fresh.is_closed());
    assert!(sessions.try_recv().is_err());
    stop.cancel();
    timeout(LIMIT, task).await???;
    Ok(())
}

#[tokio::test]
async fn stalled_snapshot_expires_from_commit_without_admitting_sessions() -> Result<()> {
    let (service, _, observer) = active_writer().await?;
    let (mut sessions, task) = supervise(&service, CancellationToken::new());
    let fresh = trigger_gap(&mut sessions).await?;
    observer.observe_for_test(head(13));
    fresh.send(Ok(snapshot(13))).await?;
    wait_for_committed_recovery(&service, 13, LIMIT).await?;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    let err = timeout(LIMIT, task)
        .await??
        .err()
        .ok_or_else(|| anyhow!("expected snapshot timeout"))?;
    assert!(err.to_string().contains("snapshot export budget"), "{err}");
    assert!(service.create_snapshot_session(LIMIT).await?.is_none());
    assert!(sessions.try_recv().is_err());
    Ok(())
}

#[tokio::test]
async fn commit_alone_does_not_admit_sessions_before_snapshot_installation() -> Result<()> {
    let (service, _, observer) = active_writer().await?;
    let _committed = service.begin_base_resync().await?;
    service.mark_upstream_connected().await;
    observer.observe_for_test(head(13));
    service.apply_feed_message(&snapshot(13)).await?;
    wait_for_committed_recovery(&service, 13, LIMIT).await?;
    assert_eq!(
        service.status_snapshot().await.readiness,
        BroadcasterReadiness::UpstreamRecovering
    );
    assert!(!service.base_resync_ready().await);
    assert!(service.create_snapshot_session(LIMIT).await?.is_none());
    BroadcasterServiceState::run_snapshot_export_preflight(std::slice::from_ref(&service)).await?;
    assert!(service.base_resync_ready().await);
    Ok(())
}

#[tokio::test]
async fn snapshot_export_uses_committed_boundary_during_lease_renewal() -> Result<()> {
    let (service, writer, observer) = active_writer().await?;
    let _committed = service.begin_base_resync().await?;
    service.mark_upstream_connected().await;
    observer.observe_for_test(head(13));
    service.apply_feed_message(&snapshot(13)).await?;
    wait_for_committed_recovery(&service, 13, LIMIT).await?;

    // Let export pass its mode check but hold it before the boundary capture.
    let gate = service.lifecycle_gate.lock().await;
    let mut export = Box::pin(BroadcasterServiceState::run_snapshot_export_preflight(
        std::slice::from_ref(&service),
    ));
    assert!(futures::poll!(&mut export).is_pending());

    // Stall the renewal after it has acquired the publisher's state lock.
    let redis = writer.inner.lock().await;
    let mut heartbeat = Box::pin(service.broadcast_heartbeat());
    assert!(futures::poll!(&mut heartbeat).is_pending());
    drop(gate);
    assert!(futures::poll!(&mut export).is_pending());
    drop(redis);

    timeout(LIMIT, heartbeat).await??;
    timeout(LIMIT, export).await??;
    let boundary = service.redis_publisher.replay_boundary().await?;
    let artifact = service.snapshot_artifact.read().await;
    let artifact = artifact
        .as_ref()
        .ok_or_else(|| anyhow!("snapshot was not installed"))?;
    assert_eq!(artifact.redis_replay_boundary, boundary);
    assert!(service.base_resync_ready().await);
    Ok(())
}

#[tokio::test]
async fn rejected_gap_fences_a_passive_candidate_before_supervisor_exit() -> Result<()> {
    let writer = ServiceFakeRedisWriter::default();
    let mut config = publisher_config();
    config.chain_id = 8453;
    let service = BroadcasterServiceState::with_lifecycle_gate(
        8_388_608,
        BroadcasterSnapshotCache::new(8453, vec![BroadcasterBackend::Native]),
        BroadcasterUpstreamState::default(),
        Arc::new(BroadcasterRedisPublisher::new(
            config,
            Arc::new(writer.clone()),
        )),
        Arc::new(Mutex::new(())),
    );
    service.mark_upstream_connected().await;
    service.apply_feed_message(&snapshot(10)).await?;
    let services = std::slice::from_ref(&service);
    let candidate = super::super::prepare_startup_snapshot_candidate(services)
        .await?
        .ok_or_else(|| anyhow!("no passive candidate"))?;
    let gap = service.apply_feed_message(&snapshot(12)).await;
    assert!(gap.is_err_and(|e| e.is::<crate::broadcaster::state::TychoHeaderGap>()));
    // Promotion was queued before the gap and wins the gate before the supervisor.
    let promotion =
        super::super::promote_prepared_startup_candidate(services, candidate, "test_active".into())
            .await;
    assert!(promotion.is_err());
    assert_eq!(writer.active_generation().await, 0);
    Ok(())
}
