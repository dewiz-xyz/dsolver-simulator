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

use super::{
    monitor_broadcaster_recovery, run_raw_session, BroadcasterRecoveryConfig,
    BroadcasterStreamControls, RawFeedItem, RawStreamCompletion, StreamHealth, StreamRestartReason,
    StreamSupervisorConfig,
};

// Starts when the broadcaster rejects a gap. The upstream socket may have
// dropped earlier, so this is a fallback deadline, not a reset-to-ready SLA.
const RESYNC_BUDGET: Duration = Duration::from_secs(20);
// A Base export alone can take 17s at p95. Start this clock at the commit
// that wakes the exporter, including any time waiting for it to become free.
const SNAPSHOT_EXPORT_BUDGET: Duration = Duration::from_secs(30);
const RECHECK_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) async fn supervise_base_raw_stream<F, Fut, S>(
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
    if !controls.wait_until_resumed().await {
        return Ok(());
    }
    // Keep the original head-mismatch clock and writer pause epoch across
    // reconnects. A replacement must never reset the supervisor's deadlines.
    let monitor = monitor_broadcaster_recovery(&controls.service, recovery, Instant::now());
    let result = tokio::select! {
        biased;
        result = run_sessions(build, health, cfg, &controls) => result,
        exit = monitor => Ok(RawStreamCompletion::Stream(exit)),
    };
    match result {
        Ok(completion) => completion.finish(&controls).await,
        Err(error) => {
            controls
                .mark_disconnected_for_exit("base_session_failed", Some(error.to_string()))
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
) -> Result<RawStreamCompletion>
where
    F: FnOnce() -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<(JoinHandle<()>, S)>> + Send,
    S: Stream<Item = RawFeedItem> + Unpin + Send + 'static,
{
    let pause_epoch = controls.service.shared_publisher_pause_epoch();
    let mut previous: Option<oneshot::Receiver<()>> = None;
    loop {
        let started = Instant::now();
        let old = previous.take();
        let commit = if old.is_some() {
            let committed = timeout_at(
                started + RESYNC_BUDGET,
                controls.service.begin_base_resync(),
            )
            .await
            .context("Base resync could not fence the old feed in time")??;
            Some(committed)
        } else {
            None
        };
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
                .context("Base Tycho worker exited during build")?;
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
        let (completion, stopped) = if let Some(committed) = commit {
            tokio::select! {
                biased;
                result = wait_for_ready(controls, started, committed) => {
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
                    event = "tycho_base_resync_started",
                    "Discarding the discontinuous feed and rebuilding Base in process"
                );
                previous = stopped;
            }
            _ => return Ok(completion),
        }
    }
}

async fn wait_for_ready(
    controls: &BroadcasterStreamControls,
    started: Instant,
    committed: oneshot::Receiver<Instant>,
) -> Result<()> {
    let deadline = started + RESYNC_BUDGET;
    let commit = timeout_at(deadline, committed);
    tokio::pin!(commit);
    let committed_at = loop {
        tokio::select! {
            biased;
            result = &mut commit => break result
                .context("Base replacement did not commit within the gap budget")?
                .context("Base recovery ended without a commit")?,
            result = async {
                sleep(RECHECK_INTERVAL).await;
                controls.service.recheck_base_reference().await
            } => result?,
        }
    };
    anyhow::ensure!(
        committed_at <= deadline,
        "Base replacement committed after the gap budget"
    );
    timeout_at(committed_at + SNAPSHOT_EXPORT_BUDGET, async {
        loop {
            controls.service.recheck_base_reference().await?;
            if controls.service.base_resync_ready().await {
                break Ok::<_, anyhow::Error>(());
            }
            sleep(RECHECK_INTERVAL).await;
        }
    })
    .await
    .context("Base replacement did not install a covering snapshot and become ready within the snapshot export budget")??;
    controls.service.finish_base_resync();
    let ready = Instant::now();
    info!(
        event = "tycho_base_resync_committed",
        gap_to_commit_ms = (committed_at - started).as_millis() as u64,
        commit_to_ready_ms = (ready - committed_at).as_millis() as u64,
        gap_to_ready_ms = (ready - started).as_millis() as u64,
        "Base writer ready in the same generation"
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
            .name("base-tycho".into())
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
            .context("starting Base Tycho runtime")?;
        Ok(Self {
            built,
            stop,
            stopped,
        })
    }
}
