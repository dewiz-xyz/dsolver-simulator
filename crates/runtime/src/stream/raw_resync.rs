//! A fresh builder is the authority boundary. Tycho's internal reconnect
//! does not label full snapshots separately from incremental pool additions.
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use futures::Stream;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout_at, Instant};
use tracing::{info, warn};

use crate::broadcaster::resync::RawResyncPolicy;

use super::{
    monitor_broadcaster_recovery, run_raw_session, BroadcasterRecoveryConfig,
    BroadcasterStreamControls, RawFeedItem, RawStreamCompletion, StreamHealth, StreamRestartReason,
    StreamSupervisorConfig,
};

pub(crate) async fn supervise_raw_stream<F, Fut, S>(
    build: F,
    health: Arc<StreamHealth>,
    cfg: StreamSupervisorConfig,
    recovery: BroadcasterRecoveryConfig,
    controls: BroadcasterStreamControls,
) -> Result<()>
where
    F: FnOnce() -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<(JoinHandle<()>, S)>> + Send,
    S: Stream<Item = RawFeedItem> + Unpin + Send + 'static,
{
    let Some(policy) = RawResyncPolicy::for_chain(controls.service.chain_id()) else {
        return super::run_broadcaster_raw_stream_once(build, health, cfg, recovery, controls)
            .await;
    };
    if !controls.wait_until_resumed().await {
        return Ok(());
    }
    // Keep the original head-mismatch clock and writer pause epoch across
    // reconnects. A replacement must never reset the supervisor's deadlines.
    let monitor = monitor_broadcaster_recovery(&controls.service, recovery, Instant::now());
    let result = tokio::select! {
        biased;
        result = run_sessions(build, health, cfg, &controls, policy) => result,
        exit = monitor => Ok(RawStreamCompletion::Stream(exit)),
    };
    match result {
        Ok(completion) => completion.finish(&controls).await,
        Err(error) => {
            controls
                .mark_disconnected_for_exit(policy.failed, Some(error.to_string()))
                .await;
            Err(error)
        }
    }
}

async fn run_sessions<F, Fut, S>(
    build: F,
    health: Arc<StreamHealth>,
    cfg: StreamSupervisorConfig,
    controls: &BroadcasterStreamControls,
    policy: RawResyncPolicy,
) -> Result<RawStreamCompletion>
where
    F: FnOnce() -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<(JoinHandle<()>, S)>> + Send,
    S: Stream<Item = RawFeedItem> + Unpin + Send + 'static,
{
    let pause_epoch = controls.service.shared_publisher_pause_epoch();
    let mut previous: Option<oneshot::Receiver<()>> = None;
    loop {
        // One deadline covers fencing, teardown, bootstrap, and publication.
        // The socket can have dropped before the first observable gap.
        let started = Instant::now();
        let old = previous.take();
        let resyncing = old.is_some();
        if resyncing {
            timeout_at(started + policy.budget, controls.service.begin_raw_resync())
                .await
                .context("Raw resync could not fence the old feed in time")??;
        }
        let connect = async {
            if let Some(stopped) = old {
                stopped
                    .await
                    .context("old Tycho runtime failed to shut down")?;
            }
            let worker = SessionWorker::start(build.clone())?;
            let built = worker
                .built
                .await
                .context("raw Tycho worker exited during build")?;
            Ok::<_, anyhow::Error>((built, worker.stop, worker.stopped))
        };
        let session = async {
            // Once connected, only the stream loop may handle shutdown, between
            // frames. Dropping an in-flight append could lose its history record.
            let (built, stop, stopped) = tokio::select! {
                biased;
                () = controls.stop.cancelled() => {
                    return Ok((RawStreamCompletion::Stream(super::stream_exit(
                        StreamRestartReason::Stopped, None,
                    )), None));
                }
                result = connect => result?,
            };
            let completion = run_raw_session(
                built,
                Arc::clone(&health),
                cfg.clone(),
                controls,
                pause_epoch,
            )
            .await?;
            drop(stop);
            Ok::<_, anyhow::Error>((completion, Some(stopped)))
        };
        tokio::pin!(session);
        let (completion, stopped) = if resyncing {
            tokio::select! {
                biased;
                result = wait_for_commit(controls, started, policy) => {
                    result?;
                    session.await?
                }
                result = &mut session => return Ok(result?.0),
            }
        } else {
            session.await?
        };
        match &completion {
            RawStreamCompletion::Stream(exit) if exit.reason == StreamRestartReason::HeaderGap => {
                warn!(
                    event = policy.started,
                    chain_id = controls.service.chain_id(),
                    "Discarding the discontinuous feed and rebuilding the raw feed in process"
                );
                previous = stopped;
            }
            _ => return Ok(completion),
        }
    }
}

async fn wait_for_commit(
    controls: &BroadcasterStreamControls,
    started: Instant,
    policy: RawResyncPolicy,
) -> Result<()> {
    timeout_at(started + policy.budget, async {
        loop {
            sleep(Duration::from_millis(50)).await;
            controls.service.recheck_raw_reference().await?;
            if controls.service.raw_resync_committed().await {
                break Ok::<_, anyhow::Error>(());
            }
        }
    })
    .await
    .context("Raw replacement did not commit, export a covering snapshot and become ready within the gap budget")??;
    controls.service.finish_raw_resync();
    info!(
        event = policy.committed,
        chain_id = controls.service.chain_id(),
        gap_to_ready_ms = started.elapsed().as_millis() as u64,
        "Raw writer ready in the same generation"
    );
    Ok(())
}

// The Tycho lifecycle handle only monitors its child tasks. Aborting that
// handle can leave the WebSocket, retries and protocol workers running.
// Own their runtime as a unit. Publication runs on the application runtime.
// Dropping stop also cancels a half-built stream on supervisor shutdown.
struct SessionWorker<S> {
    built: oneshot::Receiver<Result<(JoinHandle<()>, S)>>,
    stop: oneshot::Sender<()>,
    stopped: oneshot::Receiver<()>,
}

impl<S: Send + 'static> SessionWorker<S> {
    fn start<F, Fut>(build: F) -> Result<Self>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<(JoinHandle<()>, S)>>,
    {
        let (ready, built) = oneshot::channel();
        let (stop, mut stopping) = oneshot::channel();
        let (finished, stopped) = oneshot::channel();
        std::thread::Builder::new()
            .name("raw-tycho".into())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = ready.send(Err(error.into()));
                        return;
                    }
                };
                runtime.block_on(async {
                    tokio::select! {
                        biased;
                        _ = &mut stopping => (),
                        result = build() => {
                            if ready.send(result).is_ok() {
                                let _ = stopping.await;
                            }
                        }
                    }
                });
                drop(runtime);
                let _ = finished.send(());
            })
            .context("starting raw Tycho runtime")?;
        Ok(Self {
            built,
            stop,
            stopped,
        })
    }
}
