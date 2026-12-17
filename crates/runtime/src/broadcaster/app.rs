use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use futures::future::select_all;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};
use tracing::{info, warn};
use tycho_simulation::utils::load_all_tokens;

use crate::broadcaster::redis_publisher::{
    BroadcasterDeploymentAdmissionSnapshot, BroadcasterRedisPublisher,
    BroadcasterRedisPublisherConfig, BroadcasterRedisPublisherMode,
    BroadcasterRedisPublisherStatus, TokioRedisStreamWriter,
};
use crate::broadcaster::service::{
    BroadcasterServiceState, CheckpointOutcome, SnapshotBoundaryRetention, SnapshotSessionError,
};
use crate::broadcaster::state::{
    BroadcasterReadiness, BroadcasterSnapshotCache, BroadcasterStatusSnapshot,
    BroadcasterUpstreamState,
};
use crate::broadcaster::state_history::{build_state_history_runtime, StateHistoryRuntime};
use crate::chain_head::{ChainHeadConfig, ChainHeadObserver};
use crate::chain_tip_telemetry::{Telemetry, SAMPLE_INTERVAL};
use crate::config::{
    init_logging, install_tls_provider, load_broadcaster_config, load_broadcaster_redis_config,
    load_state_history_config, BroadcasterConfig, MemoryConfig,
};
use crate::memory::maybe_log_memory_snapshot;
use crate::metrics::emit_broadcaster_health_snapshot;
use crate::models::stream_health::StreamHealth;
use crate::models::tokens::{TokenStore, TokenStoreError};
use crate::services::rfq_tokens::{RfqProviderTokens, RfqProviderTokensConfig};
use crate::services::stream_builder::{
    build_broadcaster_raw_stream, build_rfq_stream, BroadcasterProtocols, RFQConfig,
};
use crate::stream::{
    run_broadcaster_raw_stream_once, supervise_broadcaster_stream, BroadcasterRecoveryConfig,
    BroadcasterStreamControls, StreamSupervisorConfig,
};
use simulator_core::broadcaster::{
    BroadcasterBackend, BroadcasterEnvelope, BroadcasterSnapshotSessionResponse,
    BroadcasterTokenDto, BroadcasterTokenLookupResponse, BroadcasterTokenSnapshotResponse,
};
use simulator_replay::RETAINED_TOKEN_QUALITY_V1;
use state_history::StreamPosition;
use tokio_util::sync::CancellationToken;
use tycho_simulation::tycho_common::Bytes;

#[derive(Clone)]
pub struct BroadcasterAppState {
    raw_service: BroadcasterServiceState,
    rfq_service: Option<BroadcasterServiceState>,
    redis_publisher: Arc<BroadcasterRedisPublisher>,
    tokens: Arc<TokenStore>,
    chain_id: u64,
    snapshot_session_ttl: Duration,
    last_reported_readiness: Arc<tokio::sync::Mutex<Option<BroadcasterReadiness>>>,
    state_history: Option<Arc<StateHistoryRuntime>>,
    stop: CancellationToken,
}

impl BroadcasterAppState {
    pub fn with_snapshot_session_ttl(
        raw_service: BroadcasterServiceState,
        rfq_service: Option<BroadcasterServiceState>,
        tokens: Arc<TokenStore>,
        chain_id: u64,
        snapshot_session_ttl: Duration,
        redis_publisher: Arc<BroadcasterRedisPublisher>,
    ) -> Self {
        Self {
            raw_service,
            rfq_service,
            redis_publisher,
            tokens,
            chain_id,
            snapshot_session_ttl,
            last_reported_readiness: Arc::new(tokio::sync::Mutex::new(None)),
            state_history: None,
            stop: CancellationToken::new(),
        }
    }

    pub fn with_state_history(mut self, state_history: Option<Arc<StateHistoryRuntime>>) -> Self {
        self.state_history = state_history;
        self
    }

    fn with_stop(mut self, stop: CancellationToken) -> Self {
        self.stop = stop;
        self
    }

    pub async fn create_snapshot_session(
        &self,
    ) -> Result<Option<BroadcasterSnapshotSessionResponse>> {
        let mut services = vec![self.raw_service.clone()];
        if let Some(rfq_service) = &self.rfq_service {
            services.push(rfq_service.clone());
        }
        BroadcasterServiceState::create_snapshot_session_for_services(
            &services,
            self.snapshot_session_ttl,
        )
        .await
    }

    pub async fn snapshot_session_payload(
        &self,
        session_id: u64,
        index: u32,
    ) -> Result<BroadcasterEnvelope, SnapshotSessionError> {
        self.raw_service
            .snapshot_session_payload(session_id, index)
            .await
    }

    pub async fn status_snapshot(&self) -> BroadcasterStatusSnapshot {
        let redis_status = self.redis_publisher.status_snapshot().await;
        self.snapshot_with_redis_status(redis_status).await
    }

    pub async fn readiness_snapshot(&self) -> BroadcasterStatusSnapshot {
        let redis_status = self.redis_publisher.verified_status_snapshot().await;
        let mut snapshot = self.snapshot_with_redis_status(redis_status).await;
        if !snapshot.deployment_admission.admitted
            && snapshot.readiness == BroadcasterReadiness::Ready
        {
            snapshot.readiness = BroadcasterReadiness::SnapshotWarmingUp;
        }
        if snapshot.deployment_admission.admitted
            && snapshot
                .redis_publisher
                .as_ref()
                .is_some_and(|publisher| publisher.mode == "active")
        {
            let retention = self.raw_service.snapshot_boundary_is_retained().await;
            if !retention.is_retained() {
                snapshot.snapshot.exportable = false;
                if snapshot.readiness == BroadcasterReadiness::Ready {
                    snapshot.readiness = BroadcasterReadiness::SnapshotUnexportable;
                }
                if let SnapshotBoundaryRetention::InspectionFailed(error) = retention {
                    snapshot.snapshot.last_export_error = Some(error);
                }
            }
        }
        self.log_readiness_transition(&snapshot).await;
        snapshot
    }

    async fn snapshot_with_redis_status(
        &self,
        redis_status: BroadcasterRedisPublisherStatus,
    ) -> BroadcasterStatusSnapshot {
        let mut snapshot = self.raw_service.status_snapshot().await;
        if let Some(rfq_service) = &self.rfq_service {
            snapshot = combine_status_snapshots(snapshot, rfq_service.status_snapshot().await);
        }
        let redis_readiness = redis_readiness(redis_status.mode);
        match snapshot.readiness {
            BroadcasterReadiness::Ready => snapshot.readiness = redis_readiness,
            BroadcasterReadiness::SnapshotUnexportable
            | BroadcasterReadiness::UpstreamRecovering
                if redis_readiness != BroadcasterReadiness::Ready =>
            {
                snapshot.readiness = redis_readiness;
            }
            _ => {}
        }
        snapshot.redis_publisher = Some(redis_status);
        snapshot.deployment_admission = self.redis_publisher.deployment_admission_snapshot();
        snapshot.state_history = self
            .state_history
            .as_ref()
            .map(|state_history| state_history.handle.status());
        snapshot
    }

    async fn log_readiness_transition(&self, snapshot: &BroadcasterStatusSnapshot) {
        let mut previous = self.last_reported_readiness.lock().await;
        let previous_value = *previous;
        if previous_value != Some(snapshot.readiness) {
            let previous_readiness = previous_value.map(BroadcasterReadiness::as_str);
            if snapshot.readiness == BroadcasterReadiness::Ready {
                tracing::info!(
                    event = "broadcaster_readiness_changed",
                    from = previous_readiness,
                    to = snapshot.readiness.as_str(),
                    "Broadcaster readiness opened"
                );
            } else {
                tracing::warn!(
                    event = "broadcaster_readiness_changed",
                    from = previous_readiness,
                    to = snapshot.readiness.as_str(),
                    error = snapshot
                        .upstream
                        .last_error
                        .as_deref()
                        .or_else(|| snapshot.redis_publisher.as_ref()?.last_error.as_deref())
                        .or(snapshot.snapshot.last_export_error.as_deref()),
                    "Broadcaster readiness closed"
                );
            }
            *previous = Some(snapshot.readiness);
        }
    }

    pub fn deployment_admission_snapshot(&self) -> BroadcasterDeploymentAdmissionSnapshot {
        self.redis_publisher.deployment_admission_snapshot()
    }

    pub fn chain_id(&self) -> u64 {
        self.chain_id
    }

    pub fn begin_shutdown(&self) {
        self.redis_publisher.begin_shutdown();
        self.stop.cancel();
    }

    pub fn is_stopping(&self) -> bool {
        self.stop.is_cancelled()
    }

    pub async fn stop_recovery_tasks(&self) {
        if let Some(rfq_service) = &self.rfq_service {
            tokio::join!(
                self.raw_service.stop_recovery_tasks(),
                rfq_service.stop_recovery_tasks()
            );
        } else {
            self.raw_service.stop_recovery_tasks().await;
        }
    }

    pub async fn shutdown_state_history(&self) {
        if let Some(state_history) = &self.state_history {
            state_history.stop_checkpoint_task().await;
            state_history
                .handle
                .clone()
                .shutdown(Duration::from_secs(10))
                .await;
        }
    }

    pub async fn lookup_tokens(
        &self,
        addresses: Vec<Bytes>,
    ) -> Result<BroadcasterTokenLookupResponse, TokenStoreError> {
        let mut tokens = Vec::new();
        let mut missing = Vec::new();

        for address in addresses {
            match self.tokens.ensure(&address).await? {
                Some(token) => tokens.push(BroadcasterTokenDto::from(token)),
                None => missing.push(address),
            }
        }

        Ok(BroadcasterTokenLookupResponse { tokens, missing })
    }

    pub async fn token_snapshot(&self) -> BroadcasterTokenSnapshotResponse {
        let tokens = self
            .tokens
            .snapshot()
            .await
            .into_values()
            .map(BroadcasterTokenDto::from)
            .collect();

        BroadcasterTokenSnapshotResponse {
            chain_id: self.chain_id,
            tokens,
        }
    }
}

pub struct BroadcasterTasks {
    stop: CancellationToken,
    feed_tasks: Vec<tokio::task::JoinHandle<Result<()>>>,
    promotion_task: tokio::task::JoinHandle<()>,
    heartbeat_task: tokio::task::JoinHandle<()>,
    chain_head_task: tokio::task::JoinHandle<()>,
    chain_tip_telemetry_task: JoinHandle<()>,
}

impl BroadcasterTasks {
    pub async fn wait_for_feed(&mut self) -> Result<()> {
        anyhow::ensure!(
            !self.feed_tasks.is_empty(),
            "No broadcaster feed tasks were started"
        );
        let (result, finished_index, remaining) = select_all(self.feed_tasks.iter_mut()).await;
        drop(remaining);
        self.feed_tasks.swap_remove(finished_index);
        result.context("Broadcaster feed task failed")?
    }

    pub async fn stop_and_wait(self) -> Result<()> {
        self.stop.cancel();
        let mut first_error = None;
        for task in self.feed_tasks {
            match task.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    first_error.get_or_insert(error);
                }
                Err(error) => {
                    first_error.get_or_insert_with(|| anyhow::anyhow!(error));
                }
            }
        }
        for task in [
            self.promotion_task,
            self.heartbeat_task,
            self.chain_head_task,
            self.chain_tip_telemetry_task,
        ] {
            if let Err(error) = task.await {
                first_error.get_or_insert_with(|| anyhow::anyhow!(error));
            }
        }
        first_error.map_or(
            Ok(()),
            |error| Err(error.context("Broadcaster task failed")),
        )
    }
}

pub struct BroadcasterServiceParts {
    pub config: BroadcasterConfig,
    pub app_state: BroadcasterAppState,
    pub tasks: BroadcasterTasks,
}

#[expect(
    clippy::too_many_lines,
    reason = "shared publisher, cache, and task ownership are assembled in one startup path"
)]
pub async fn build_broadcaster_service() -> Result<BroadcasterServiceParts> {
    install_tls_provider();
    init_logging();

    let config = load_broadcaster_config();
    let rpc_url = config
        .rpc_url
        .clone()
        .context("RPC_URL is required for broadcaster chain head observation")?;
    let chain = config.chain_profile.chain;
    info!(chain_id = chain.id(), chain = %chain, "Initializing Tycho broadcaster...");
    log_memory_config(config.memory);

    let tokens = load_token_store(&config).await?;
    let raw_backends = raw_configured_backends(&config);
    let heartbeat_interval = Duration::from_secs(config.tuning.heartbeat_interval_secs);
    let token_min_quality = u32::try_from(config.tuning.token_min_quality)
        .context("BROADCASTER_TOKEN_MIN_QUALITY must fit u32")?;
    let raw_cache = BroadcasterSnapshotCache::with_token_catalog(
        chain.id(),
        raw_backends.clone(),
        Arc::clone(&tokens),
        token_min_quality,
    );
    // State history captures clone the store stream folds write into. Taking it
    // from the cache keeps the snapshot superset guarantee a single-store fact.
    let capture_tokens = raw_cache
        .token_catalog_store()
        .context("raw cache is missing its token catalog")?;
    let (state_history_config, state_history) =
        initialize_state_history(&config, capture_tokens, token_min_quality).await?;
    let redis_publisher =
        build_redis_publisher(&config, heartbeat_interval, state_history.as_ref()).await?;
    let raw_upstream_state = BroadcasterUpstreamState::default();
    let stop = CancellationToken::new();
    let rfq_backends = rfq_configured_backends(&config);
    let rfq_cache = rfq_backends
        .as_ref()
        .map(|backends| BroadcasterSnapshotCache::new(chain.id(), backends.clone()));
    let publication_gate = Arc::new(tokio::sync::Mutex::new(()));
    let recovery_retry_backoff = Duration::from_millis(config.stream_restart_backoff_min_ms);
    let chain_head_observer = ChainHeadObserver::new(ChainHeadConfig {
        poll_interval: Duration::from_millis(config.chain_profile.chain_head_poll_interval_ms),
        rpc_request_timeout: Duration::from_millis(
            config.chain_profile.chain_head_rpc_request_timeout_ms,
        ),
        observation_max_age: Duration::from_secs(
            config.chain_profile.chain_head_observation_max_age_secs,
        ),
    });
    let chain_head_observer = match &state_history {
        Some(history) => {
            chain_head_observer.with_observation_signal(Arc::clone(&history.head_changed))
        }
        None => chain_head_observer,
    };
    let raw_service = BroadcasterServiceState::with_lifecycle_gate_and_recovery_backoff(
        config.tuning.snapshot_max_payload_bytes,
        raw_cache,
        raw_upstream_state,
        Arc::clone(&redis_publisher),
        Arc::clone(&publication_gate),
        recovery_retry_backoff,
    )
    .with_chain_head_observer(
        chain_head_observer.clone(),
        config.chain_profile.broadcaster_native_protocols(),
        config.chain_profile.broadcaster_vm_protocols(),
    );
    let raw_health = Arc::new(StreamHealth::new());
    let supervisor_cfg = build_supervisor_config(&config);
    let mut supervisors = Vec::new();

    let rfq_service = if let Some(rfq_cache) = rfq_cache {
        let service = BroadcasterServiceState::with_lifecycle_gate_and_recovery_backoff(
            config.tuning.snapshot_max_payload_bytes,
            rfq_cache,
            BroadcasterUpstreamState::default(),
            Arc::clone(&redis_publisher),
            Arc::clone(&publication_gate),
            recovery_retry_backoff,
        );
        // No RFQ provider is contacted before the on-chain feed starts. Each
        // provider requests its own token list when its feed starts.
        let rfq_provider_tokens = rfq_provider_tokens(&config, Arc::clone(&tokens))?;
        supervisors.push(spawn_broadcaster_rfq_stream_task(
            &config,
            supervisor_cfg.clone(),
            service.clone(),
            rfq_provider_tokens,
            stop.clone(),
        ));
        Some(service)
    } else {
        None
    };
    let generation_services = match &rfq_service {
        Some(rfq_service) => vec![raw_service.clone(), rfq_service.clone()],
        None => vec![raw_service.clone()],
    };
    // New broadcasters warm their caches while passive. Readiness stays closed
    // until this local promotion loop wins the writer fence.
    let promotion_task = spawn_promotion_task(
        generation_services.clone(),
        Duration::from_secs(1),
        state_history.clone(),
        stop.clone(),
    );
    spawn_snapshot_artifact_refresh_task(generation_services.clone(), Duration::from_secs(5 * 60));
    start_state_history_checkpoint_task(
        &generation_services,
        state_history_config.as_ref(),
        state_history.as_ref(),
    )?;
    let observer_stop = stop.clone();
    let chain_head_task = tokio::spawn(async move {
        chain_head_observer
            .run(&rpc_url, chain.id(), observer_stop)
            .await;
    });
    supervisors.push(spawn_broadcaster_stream_task(
        &config,
        supervisor_cfg.clone(),
        Arc::clone(&raw_health),
        raw_service.clone(),
        stop.clone(),
    ));
    let heartbeat_task =
        spawn_heartbeat_task(generation_services, heartbeat_interval, stop.clone());
    let snapshot_session_ttl = Duration::from_secs(config.tuning.snapshot_session_ttl_secs);
    let app_state = BroadcasterAppState::with_snapshot_session_ttl(
        raw_service,
        rfq_service,
        tokens,
        chain.id(),
        snapshot_session_ttl,
        redis_publisher,
    )
    .with_state_history(state_history)
    .with_stop(stop.clone());
    spawn_broadcaster_health_snapshot_task(app_state.clone(), heartbeat_interval);
    let chain_tip_telemetry_task = spawn_chain_tip_telemetry_task(app_state.clone(), raw_backends);

    Ok(BroadcasterServiceParts {
        config,
        app_state,
        tasks: BroadcasterTasks {
            stop,
            feed_tasks: supervisors,
            promotion_task,
            heartbeat_task,
            chain_head_task,
            chain_tip_telemetry_task,
        },
    })
}

async fn initialize_state_history(
    config: &BroadcasterConfig,
    tokens: Arc<TokenStore>,
    token_min_quality: u32,
) -> Result<(
    Option<crate::config::StateHistoryConfig>,
    Option<Arc<StateHistoryRuntime>>,
)> {
    let state_history_config = load_state_history_config();
    validate_retained_history_decoder_profile(state_history_config.is_some(), token_min_quality)?;
    let state_history = match state_history_config.as_ref() {
        Some(state_history_config) => match build_state_history_runtime(
            state_history_config,
            config.rpc_url.clone(),
            Arc::clone(&tokens),
        )
        .await
        {
            Ok(runtime) => {
                tracing::info!(
                    event = "state_history_startup_complete",
                    queue_capacity = state_history_config.queue_capacity,
                    retry_window_ms = u64::try_from(state_history_config.retry_window.as_millis())
                        .unwrap_or(u64::MAX),
                    checkpoint_block_interval = state_history_config.checkpoint_block_interval,
                    "state history startup complete"
                );
                runtime.map(Arc::new)
            }
            Err(error) => {
                tracing::error!(
                    event = "state_history_startup_failed",
                    %error,
                    "state history startup failed"
                );
                return Err(error);
            }
        },
        None => None,
    };
    Ok((state_history_config, state_history))
}

fn validate_retained_history_decoder_profile(
    state_history_enabled: bool,
    token_min_quality: u32,
) -> Result<()> {
    if state_history_enabled {
        anyhow::ensure!(
            token_min_quality == RETAINED_TOKEN_QUALITY_V1,
            "state history requires BROADCASTER_TOKEN_MIN_QUALITY={RETAINED_TOKEN_QUALITY_V1}; got {token_min_quality}"
        );
    }
    Ok(())
}

fn combine_status_snapshots(
    mut raw: BroadcasterStatusSnapshot,
    rfq: BroadcasterStatusSnapshot,
) -> BroadcasterStatusSnapshot {
    raw.snapshot
        .configured_backends
        .extend(rfq.snapshot.configured_backends);
    raw.snapshot.configured_backends.sort();
    raw.snapshot.configured_backends.dedup();
    raw.snapshot.total_states = raw
        .snapshot
        .total_states
        .saturating_add(rfq.snapshot.total_states);
    raw.snapshot_sessions.active = raw
        .snapshot_sessions
        .active
        .saturating_add(rfq.snapshot_sessions.active);
    raw.snapshot_sessions.last_error = raw
        .snapshot_sessions
        .last_error
        .or(rfq.snapshot_sessions.last_error);
    raw.backends.extend(rfq.backends);
    raw
}

fn redis_readiness(mode: &str) -> BroadcasterReadiness {
    match mode {
        "active" => BroadcasterReadiness::Ready,
        "passive" => BroadcasterReadiness::RedisPublisherPassive,
        "retired" => BroadcasterReadiness::RedisPublisherRetired,
        _ => BroadcasterReadiness::RedisPublisherUnhealthy,
    }
}

async fn build_redis_publisher(
    config: &BroadcasterConfig,
    heartbeat_interval: Duration,
    state_history: Option<&Arc<StateHistoryRuntime>>,
) -> Result<Arc<BroadcasterRedisPublisher>> {
    let redis_config = load_broadcaster_redis_config();
    let writer = Arc::new(TokioRedisStreamWriter::connect(&redis_config.redis_url).await?);
    let publisher = BroadcasterRedisPublisher::new(
        BroadcasterRedisPublisherConfig::from_redis_config(
            &redis_config,
            config.chain_profile.chain.id(),
            heartbeat_interval,
            config.chain_profile.recovery_max_buffered_native_blocks,
        ),
        writer,
    )
    .with_required_protocols(
        config.chain_profile.broadcaster_native_protocols(),
        config.chain_profile.broadcaster_vm_protocols(),
    );
    let publisher = match state_history {
        Some(state_history) => publisher.with_state_history(Arc::clone(state_history)),
        None => publisher,
    };
    Ok(Arc::new(publisher))
}

fn log_memory_config(memory: MemoryConfig) {
    info!(
        event = "memory_config",
        purge_enabled = memory.purge_enabled,
        snapshots_enabled = memory.snapshots_enabled,
        min_interval_secs = memory.snapshots_min_interval_secs,
        min_new_pairs = memory.snapshots_min_new_pairs,
        emf_enabled = memory.snapshots_emit_emf,
        "Memory config loaded"
    );
    maybe_log_memory_snapshot("broadcaster", "startup", None, memory, true);
}

async fn load_token_store(config: &BroadcasterConfig) -> Result<Arc<TokenStore>> {
    let chain = config.chain_profile.chain;
    let all_tokens = load_all_tokens(
        &config.tycho_url,
        false,
        Some(&config.api_key),
        true,
        chain,
        Some(config.tuning.token_min_quality),
        Some(config.chain_profile.token_max_days_since_last_trade),
    )
    .await?;
    info!("Loaded {} broadcaster tokens", all_tokens.len());

    Ok(Arc::new(TokenStore::new(
        all_tokens,
        config.tycho_url.clone(),
        config.api_key.clone(),
        chain,
        Duration::from_millis(config.token_refresh_timeout_ms),
    )))
}

fn raw_configured_backends(config: &BroadcasterConfig) -> Vec<BroadcasterBackend> {
    let mut backends = Vec::new();
    let native_protocols = config.chain_profile.broadcaster_native_protocols();
    if !native_protocols.is_empty() {
        backends.push(BroadcasterBackend::Native);
    }
    if !config.chain_profile.broadcaster_vm_protocols().is_empty() {
        backends.push(BroadcasterBackend::Vm);
    }
    backends
}

fn rfq_configured_backends(config: &BroadcasterConfig) -> Option<Vec<BroadcasterBackend>> {
    effective_rfq_enabled(config).then(|| {
        let mut backends: Vec<_> = config
            .chain_profile
            .broadcaster_rfq_protocols()
            .into_iter()
            .map(BroadcasterBackend::from_protocol_kind)
            .collect();
        backends.sort_unstable();
        backends.dedup();
        backends
    })
}

fn effective_rfq_enabled(config: &BroadcasterConfig) -> bool {
    config.enable_rfq_pools && !config.chain_profile.broadcaster_rfq_protocols().is_empty()
}

fn build_supervisor_config(config: &BroadcasterConfig) -> StreamSupervisorConfig {
    StreamSupervisorConfig {
        initialization_timeout: Duration::from_secs(
            config.chain_profile.stream_initialization_timeout_secs,
        ),
        stream_stale: Duration::from_secs(config.stream_stale_secs),
        missing_block_burst: config.stream_missing_block_burst,
        missing_block_window: Duration::from_secs(config.stream_missing_block_window_secs),
        error_burst: config.stream_error_burst,
        error_window: Duration::from_secs(config.stream_error_window_secs),
        resync_grace: Duration::from_secs(config.resync_grace_secs),
        restart_backoff_min: Duration::from_millis(config.stream_restart_backoff_min_ms),
        restart_backoff_max: Duration::from_millis(config.stream_restart_backoff_max_ms),
        restart_backoff_jitter_pct: config.stream_restart_backoff_jitter_pct,
        memory: config.memory,
    }
}

fn spawn_broadcaster_stream_task(
    config: &BroadcasterConfig,
    supervisor_cfg: StreamSupervisorConfig,
    health: Arc<StreamHealth>,
    service: BroadcasterServiceState,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<Result<()>> {
    let chain = config.chain_profile.chain;
    let tycho_url = config.tycho_url.clone();
    let api_key = config.api_key.clone();
    let tvl_threshold = config.tvl_threshold;
    let tvl_keep_threshold = config.tvl_keep_threshold;
    let protocols = BroadcasterProtocols {
        native: config.chain_profile.broadcaster_native_protocols(),
        vm: config.chain_profile.broadcaster_vm_protocols(),
    };
    let recovery_config = BroadcasterRecoveryConfig {
        initial_bootstrap_timeout: Duration::from_secs(
            config.chain_profile.tycho_initial_bootstrap_timeout_secs,
        ),
        head_mismatch_recovery_timeout: Duration::from_secs(
            config
                .chain_profile
                .tycho_head_mismatch_recovery_timeout_secs,
        ),
    };

    tokio::spawn(async move {
        info!("Starting broadcaster upstream supervisor...");
        run_broadcaster_raw_stream_once(
            move || async move {
                build_broadcaster_raw_stream(
                    &tycho_url,
                    &api_key,
                    tvl_threshold,
                    tvl_keep_threshold,
                    chain,
                    &protocols,
                )
                .await
            },
            health,
            supervisor_cfg,
            recovery_config,
            BroadcasterStreamControls { service, stop },
        )
        .await
    })
}

/// Reads local RFQ token configuration. This stays synchronous on purpose: it runs
/// before the on-chain feed is spawned, so it must not wait on a provider.
fn rfq_provider_tokens(
    config: &BroadcasterConfig,
    tokens: Arc<TokenStore>,
) -> Result<RfqProviderTokens> {
    RfqProviderTokens::new(RfqProviderTokensConfig {
        tokens,
        chain: config.chain_profile.chain,
        token_refresh_timeout: Duration::from_millis(config.token_refresh_timeout_ms),
        protocols: &config.chain_profile.broadcaster_rfq_protocols(),
        bebop_url: &config.bebop_url,
        hashflow_filename: &config.hashflow_filename,
        liquorice_url: config.liquorice_url.as_deref(),
        liquorice_user: &config.liquorice_user,
        liquorice_key: &config.liquorice_key,
    })
}

fn rfq_config(config: &BroadcasterConfig) -> RFQConfig {
    RFQConfig {
        native_key: config.native_key.clone(),
        metric_key: config.metric_key.clone(),
        min_tvl_usd: config.rfq_min_tvl_usd,
        bebop_key: config.bebop_key.clone(),
        hashflow_user: config.hashflow_user.clone(),
        hashflow_key: config.hashflow_key.clone(),
        liquorice_user: config.liquorice_user.clone(),
        liquorice_key: config.liquorice_key.clone(),
    }
}

fn spawn_broadcaster_rfq_stream_task(
    config: &BroadcasterConfig,
    supervisor_cfg: StreamSupervisorConfig,
    service: BroadcasterServiceState,
    provider_tokens: RfqProviderTokens,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<Result<()>> {
    let chain = config.chain_profile.chain;
    let protocols = config.chain_profile.broadcaster_rfq_protocols();
    let rfq_config = rfq_config(config);
    let health = Arc::new(StreamHealth::new());

    tokio::spawn(async move {
        info!("Starting broadcaster RFQ stream supervisor...");
        supervise_broadcaster_stream(
            move || {
                let provider_tokens = provider_tokens.clone();
                let protocols = protocols.clone();
                let rfq_config = rfq_config.clone();
                async move {
                    build_rfq_stream(provider_tokens, chain, &protocols, rfq_config).await
                }
            },
            health,
            supervisor_cfg,
            BroadcasterStreamControls { service, stop },
        )
        .await;
        Ok(())
    })
}

fn spawn_heartbeat_task(
    services: Vec<BroadcasterServiceState>,
    interval: Duration,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await;
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                _ = ticker.tick() => {}
            }
            for service in &services {
                if let Err(error) = service.broadcast_heartbeat().await {
                    info!(
                        error = %error,
                        "Broadcaster heartbeat failed; keeping the current generation unready"
                    );
                    break;
                }
            }
        }
    })
}

fn spawn_chain_tip_telemetry_task(
    app_state: BroadcasterAppState,
    backends: Vec<BroadcasterBackend>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        // These trackers outlive feed attempts, including recovery and stream restarts.
        let mut trackers: Vec<_> = backends
            .into_iter()
            .filter_map(|backend| {
                let label = match backend {
                    BroadcasterBackend::Native => "native",
                    BroadcasterBackend::Vm => "vm",
                    BroadcasterBackend::Rfq | BroadcasterBackend::PropAmm => return None,
                };
                Some((
                    backend,
                    Telemetry::new(app_state.chain_id, "broadcaster", label),
                ))
            })
            .collect();
        let mut ticker = tokio::time::interval(SAMPLE_INTERVAL);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                () = app_state.stop.cancelled() => break,
                _ = ticker.tick() => {}
            }
            let mut observations = app_state.raw_service.chain_tip_observations();
            for (backend, tracker) in &mut trackers {
                if let Some(observation) = observations.remove(backend) {
                    tracker.observe(observation);
                }
            }
        }
        for (_, tracker) in &mut trackers {
            tracker.finish();
        }
    })
}

fn spawn_broadcaster_health_snapshot_task(app_state: BroadcasterAppState, interval: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        loop {
            ticker.tick().await;
            emit_broadcaster_health_snapshot(&app_state.status_snapshot().await);
        }
    });
}

#[expect(
    clippy::too_many_lines,
    reason = "promotion and its history checkpoint stay together so shutdown can await both"
)]
fn spawn_promotion_task(
    services: Vec<BroadcasterServiceState>,
    interval: Duration,
    state_history: Option<Arc<StateHistoryRuntime>>,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await;
        let mut refreshing_recovered_snapshot = false;
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                _ = ticker.tick() => {}
            }
            let mode = services[0].publisher_mode().await;
            let result = match mode {
                BroadcasterRedisPublisherMode::Passive => {
                    BroadcasterServiceState::promote_when_ready(&services, "active_writer_promoted")
                        .await
                }
                BroadcasterRedisPublisherMode::Unhealthy => {
                    BroadcasterServiceState::recover_shared_publisher_when_paused(
                        &services,
                        "active_writer_recovered",
                    )
                    .await
                }
                BroadcasterRedisPublisherMode::Active => {
                    if !refreshing_recovered_snapshot {
                        continue;
                    }
                    if let Err(error) =
                        BroadcasterServiceState::run_snapshot_export_preflight(&services).await
                    {
                        info!(
                            error = %error,
                            "Recovered broadcaster snapshot refresh is not ready"
                        );
                    }
                    if services[0].has_current_snapshot_artifact().await {
                        refreshing_recovered_snapshot = false;
                        info!("Recovered broadcaster snapshot artifact is ready");
                    }
                    continue;
                }
                BroadcasterRedisPublisherMode::Retired => return,
            };
            let boundary = match result {
                Ok(Some(boundary)) => boundary,
                Ok(None) => continue,
                Err(error) => {
                    info!(error = %error, "Broadcaster active writer promotion skipped");
                    continue;
                }
            };
            info!(
                stream_id = boundary.stream_id.as_str(),
                snapshot_id = boundary.snapshot_id.as_str(),
                generation = boundary.generation,
                "Broadcaster active writer promoted"
            );
            refreshing_recovered_snapshot = mode == BroadcasterRedisPublisherMode::Unhealthy;
            // Normal promotion retained the same snapshot it installed for HTTP bootstrap.
            // Reacquiring a lost writer has no prepared startup snapshot.
            if !refreshing_recovered_snapshot {
                continue;
            }
            let Some(state_history) = &state_history else {
                continue;
            };
            let requested_block_number =
                BroadcasterServiceState::state_history_aligned_head(&services).await;
            let requested_book_observations = state_history.book_observations();
            let position = StreamPosition {
                generation: boundary.generation,
                message_seq: boundary.exclusive_message_seq,
            };
            let checkpoint = BroadcasterServiceState::capture_boundary_checkpoint(
                &services,
                position,
                requested_block_number,
                requested_book_observations,
            )
            .await;
            // Mirrors the recovery commit path: a promotion boundary that never
            // lands must leave a durable gap, not just a log line.
            if !matches!(checkpoint, Ok(Some(_))) {
                state_history.handle.record_boundary_failure_gap(
                    services[0].chain_id(),
                    position,
                    requested_block_number,
                    requested_book_observations.rfq,
                    requested_book_observations.prop_amm,
                );
            }
            match checkpoint {
                Ok(Some(_)) => {}
                Ok(None) => warn!(
                    event = "state_history_boundary_checkpoint_failed",
                    generation = boundary.generation,
                    message_seq = boundary.exclusive_message_seq,
                    "Broadcaster promotion state history checkpoint was discarded"
                ),
                Err(error) => warn!(
                    event = "state_history_boundary_checkpoint_failed",
                    generation = boundary.generation,
                    message_seq = boundary.exclusive_message_seq,
                    error = %error,
                    "Broadcaster promotion state history checkpoint failed"
                ),
            }
        }
    })
}

pub(super) fn spawn_snapshot_artifact_refresh_task(
    services: Vec<BroadcasterServiceState>,
    interval: Duration,
) {
    tokio::spawn(async move {
        let Some(raw) = services.first() else { return };
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = ticker.tick() => {},
                _ = raw.wait_for_revert_refresh() => {},
            }
            let _ = BroadcasterServiceState::run_snapshot_export_preflight(&services).await;
        }
    });
}

fn start_state_history_checkpoint_task(
    services: &[BroadcasterServiceState],
    config: Option<&crate::config::StateHistoryConfig>,
    state_history: Option<&Arc<StateHistoryRuntime>>,
) -> Result<()> {
    if let (Some(config), Some(state_history)) = (config, state_history) {
        spawn_state_history_checkpoint_task(
            services.to_vec(),
            Arc::clone(state_history),
            config.checkpoint_poll_interval,
            config.checkpoint_block_interval,
        )?;
    }
    Ok(())
}

pub(super) fn spawn_state_history_checkpoint_task(
    services: Vec<BroadcasterServiceState>,
    state_history: Arc<StateHistoryRuntime>,
    poll_interval: Duration,
    block_interval: u64,
) -> Result<()> {
    let cancellation = CancellationToken::new();
    let task_cancellation = cancellation.clone();
    let mut boundary_requests = state_history.take_boundary_request_receiver()?;
    let head_changed = Arc::clone(&state_history.head_changed);
    let join = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(poll_interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut last_enqueued = None;
        let mut waiting_for_head = false;
        let mut retry_delay = Duration::from_secs(30);
        let mut retry_after = None;
        loop {
            let scheduled_poll = tokio::select! {
                biased;
                () = task_cancellation.cancelled() => break,
                request = boundary_requests.recv() => {
                    let Some(request) = request else {
                        break;
                    };
                    let result = BroadcasterServiceState::capture_boundary_checkpoint(
                        &services,
                        request.position,
                        request.complete_native_block,
                        request.book_observations,
                    )
                    .await;
                    StateHistoryRuntime::respond_to_boundary_request(request, result);
                    continue;
                }
                _ = ticker.tick() => true,
                // Polls can repeatedly land just before the RPC observer or the feed catches up.
                () = head_changed.notified(), if waiting_for_head => false,
            };
            if retry_after.is_some_and(|deadline| Instant::now() < deadline) {
                continue;
            }
            waiting_for_head = false;
            match BroadcasterServiceState::capture_interval_checkpoint(
                &services,
                last_enqueued,
                block_interval,
            )
            .await
            {
                Ok(CheckpointOutcome::Skipped) => {}
                Ok(CheckpointOutcome::Deferred {
                    block_number,
                    reason,
                    retry_on_head_change,
                }) => {
                    waiting_for_head = retry_on_head_change;
                    if scheduled_poll || !retry_on_head_change {
                        info!(
                            event = "state_history_interval_checkpoint_deferred",
                            reason,
                            block_number,
                            last_enqueued,
                            "State history interval checkpoint deferred"
                        );
                    }
                }
                Ok(CheckpointOutcome::Enqueued(block)) => {
                    last_enqueued = Some(block);
                    retry_delay = Duration::from_secs(30);
                    retry_after = None;
                }
                Err(error) => {
                    warn!(
                        event = "state_history_interval_checkpoint_failed",
                        %error,
                        retry_delay_secs = retry_delay.as_secs(),
                        "State history interval checkpoint failed"
                    );
                    retry_after = Some(Instant::now() + retry_delay);
                    retry_delay = retry_delay.saturating_mul(2).min(Duration::from_secs(600));
                }
            }
        }
    });
    state_history.set_checkpoint_task(cancellation, join);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use futures::StreamExt;
    use simulator_core::broadcaster::BroadcasterBackend;
    use simulator_core::models::protocol::ProtocolKind;
    use tokio_util::sync::CancellationToken;
    use tycho_simulation::tycho_common::models::Chain;

    use super::{
        build_rfq_stream, raw_configured_backends, rfq_config, rfq_configured_backends,
        rfq_provider_tokens, validate_retained_history_decoder_profile, BroadcasterTasks,
    };
    use crate::config::{BroadcasterConfig, BroadcasterTuning, ChainProfile, MemoryConfig};
    use crate::models::tokens::TokenStore;
    use crate::services::rfq_tokens::test_support::{TokenEndpoint, TokenEndpointReply};

    #[tokio::test]
    async fn stopping_tasks_waits_for_every_running_task() -> anyhow::Result<()> {
        let stop = CancellationToken::new();
        let stopped = Arc::new(AtomicUsize::new(0));
        let wait_for_stop = |stop: CancellationToken, stopped: Arc<AtomicUsize>| {
            tokio::spawn(async move {
                stop.cancelled().await;
                stopped.fetch_add(1, Ordering::Relaxed);
            })
        };
        let feed_stop = stop.clone();
        let feed_stopped = Arc::clone(&stopped);
        let mut tasks = BroadcasterTasks {
            stop: stop.clone(),
            feed_tasks: vec![
                tokio::spawn(async { Ok(()) }),
                tokio::spawn(async move {
                    feed_stop.cancelled().await;
                    feed_stopped.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }),
            ],
            promotion_task: wait_for_stop(stop.clone(), Arc::clone(&stopped)),
            heartbeat_task: wait_for_stop(stop.clone(), Arc::clone(&stopped)),
            chain_head_task: wait_for_stop(stop.clone(), Arc::clone(&stopped)),
            chain_tip_telemetry_task: wait_for_stop(stop, Arc::clone(&stopped)),
        };

        tasks.wait_for_feed().await?;
        tasks.stop_and_wait().await?;

        assert_eq!(stopped.load(Ordering::Relaxed), 5);
        Ok(())
    }

    #[tokio::test]
    async fn wait_for_feed_propagates_feed_error() -> anyhow::Result<()> {
        let stop = CancellationToken::new();
        let wait_for_stop = |stop: CancellationToken| {
            tokio::spawn(async move {
                stop.cancelled().await;
            })
        };
        let mut tasks = BroadcasterTasks {
            stop: stop.clone(),
            feed_tasks: vec![tokio::spawn(async {
                Err(anyhow::anyhow!("planned feed failure"))
            })],
            promotion_task: wait_for_stop(stop.clone()),
            heartbeat_task: wait_for_stop(stop.clone()),
            chain_head_task: wait_for_stop(stop.clone()),
            chain_tip_telemetry_task: wait_for_stop(stop),
        };

        let result = tasks.wait_for_feed().await;
        let Err(error) = result else {
            return Err(anyhow::anyhow!(
                "feed failure should reach the process boundary"
            ));
        };
        assert!(format!("{error:#}").contains("planned feed failure"));
        tasks.stop_and_wait().await?;
        Ok(())
    }

    fn test_config() -> BroadcasterConfig {
        BroadcasterConfig {
            native_key: String::new(),
            metric_key: String::new(),
            rfq_min_tvl_usd: 100.0,
            chain_profile: ChainProfile {
                chain: Chain::Ethereum,
                native_protocols: vec![ProtocolKind::UniswapV2],
                broadcaster_only_native_protocols: Vec::new(),
                broadcaster_only_vm_protocols: Vec::new(),
                broadcaster_only_rfq_protocols: Vec::new(),
                vm_protocols: Vec::new(),
                rfq_protocols: vec![ProtocolKind::Bebop],
                stream_initialization_timeout_secs: 25,
                chain_head_poll_interval_ms: 1_000,
                chain_head_rpc_request_timeout_ms: 2_000,
                chain_head_observation_max_age_secs: 15,
                tycho_initial_bootstrap_timeout_secs: 900,
                tycho_head_mismatch_recovery_timeout_secs: 60,
                recovery_max_buffered_native_blocks: 8,
                token_max_days_since_last_trade: 1,
                erc4626_pair_policies: Vec::new(),
            },
            tycho_url: "http://localhost:4242".to_string(),
            bebop_url: "https://example.com/bebop".to_string(),
            hashflow_filename: "./hashflow.csv".to_string(),
            liquorice_url: None,
            api_key: "test-api-key".to_string(),
            rpc_url: None,
            tvl_threshold: 100.0,
            tvl_keep_threshold: 20.0,
            port: 3001,
            host: IpAddr::V4(Ipv4Addr::LOCALHOST),
            enable_rfq_pools: true,
            token_refresh_timeout_ms: 1_000,
            stream_stale_secs: 120,
            stream_missing_block_burst: 3,
            stream_missing_block_window_secs: 60,
            stream_error_burst: 3,
            stream_error_window_secs: 60,
            resync_grace_secs: 60,
            stream_restart_backoff_min_ms: 500,
            stream_restart_backoff_max_ms: 30_000,
            stream_restart_backoff_jitter_pct: 0.2,
            memory: MemoryConfig {
                purge_enabled: true,
                snapshots_enabled: false,
                snapshots_min_interval_secs: 60,
                snapshots_min_new_pairs: 1_000,
                snapshots_emit_emf: false,
            },
            tuning: BroadcasterTuning {
                snapshot_max_payload_bytes: 8_388_608,
                heartbeat_interval_secs: 5,
                token_min_quality: 0,
                snapshot_session_ttl_secs: 300,
            },
            bebop_key: "bebop-key".to_string(),
            hashflow_user: String::new(),
            hashflow_key: String::new(),
            liquorice_user: String::new(),
            liquorice_key: String::new(),
        }
    }

    #[test]
    fn raw_configured_backends_omit_rfq_when_effective() {
        let config = test_config();

        assert_eq!(
            raw_configured_backends(&config),
            vec![BroadcasterBackend::Native]
        );
    }

    #[test]
    fn raw_configured_backends_keep_native_for_broadcaster_only_protocols() {
        let mut config = test_config();
        config.chain_profile.native_protocols = Vec::new();
        config.chain_profile.broadcaster_only_native_protocols = vec![ProtocolKind::AerodromeV1];

        assert_eq!(
            raw_configured_backends(&config),
            vec![BroadcasterBackend::Native]
        );
    }

    #[test]
    fn rfq_configured_backends_include_only_rfq_when_effective() {
        let config = test_config();

        assert_eq!(
            rfq_configured_backends(&config),
            Some(vec![BroadcasterBackend::Rfq])
        );
    }

    #[test]
    fn book_partitions_follow_all_broadcaster_protocols() {
        let mut config = test_config();
        config.chain_profile.rfq_protocols = vec![ProtocolKind::Metric];
        assert_eq!(
            rfq_configured_backends(&config),
            Some(vec![BroadcasterBackend::PropAmm])
        );
        config.chain_profile.broadcaster_only_rfq_protocols =
            vec![ProtocolKind::TitanBebop, ProtocolKind::Bebop];
        assert_eq!(
            rfq_configured_backends(&config),
            Some(vec![BroadcasterBackend::Rfq, BroadcasterBackend::PropAmm])
        );
    }

    #[test]
    fn rfq_configured_backends_are_absent_when_disabled() {
        let mut config = test_config();
        config.enable_rfq_pools = false;

        assert_eq!(rfq_configured_backends(&config), None);
    }

    fn shipped_base_bebop() -> anyhow::Result<BroadcasterConfig> {
        use crate::config::{load_manifest_registries, resolve_chain_config, MANIFEST_PATH};

        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(MANIFEST_PATH);
        let base = resolve_chain_config(&load_manifest_registries(&path)?, 8453, None)?;
        Ok(BroadcasterConfig {
            chain_profile: base.chain_profile,
            bebop_url: base.bebop_url,
            ..test_config()
        })
    }

    #[test]
    fn shipped_base_selects_direct_bebop_in_the_rfq_partition() -> anyhow::Result<()> {
        let config = shipped_base_bebop()?;
        assert_eq!(config.chain_profile.chain, Chain::Base);
        assert_eq!(config.bebop_url, "https://api.bebop.xyz/pmm/base/v3/tokens");
        let providers = config.chain_profile.broadcaster_rfq_protocols();
        assert!(providers.contains(&ProtocolKind::Bebop));
        assert!(rfq_configured_backends(&config)
            .is_some_and(|backends| backends.contains(&BroadcasterBackend::Rfq)));
        Ok(())
    }

    /// Exercise the writer's real token discovery, authenticated feed and serialized
    /// RFQ partition without starting Redis or contacting any other provider.
    #[tokio::test]
    #[ignore = "live Base pricing stream, requires BEBOP_KEY"]
    async fn live_base_bebop_publishes_books_without_credentials() -> anyhow::Result<()> {
        use crate::broadcaster::state::BroadcasterSnapshotCache;

        crate::config::install_tls_provider();
        let mut config = shipped_base_bebop()?;
        config.bebop_key = std::env::var("BEBOP_KEY")?.trim().to_owned();
        anyhow::ensure!(!config.bebop_key.is_empty(), "BEBOP_KEY is blank");
        config.token_refresh_timeout_ms = 10_000;
        let chain = config.chain_profile.chain;
        let mut providers = config.chain_profile.broadcaster_rfq_protocols();
        providers.retain(|kind| *kind == ProtocolKind::Bebop);
        anyhow::ensure!(providers.len() == 1, "Base must select direct Bebop once");
        let tokens = Arc::new(TokenStore::local_only(
            HashMap::new(),
            chain,
            Duration::from_millis(config.token_refresh_timeout_ms),
        ));
        let mut stream = build_rfq_stream(
            rfq_provider_tokens(&config, tokens)?,
            chain,
            &providers,
            rfq_config(&config),
        )
        .await?;
        let cache = BroadcasterSnapshotCache::new(chain.id(), vec![BroadcasterBackend::Rfq]);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
        while let Some(update) = tokio::time::timeout_at(deadline, stream.next()).await? {
            let update = update.map_err(|_| anyhow::anyhow!("Bebop feed failed"))?;
            let message = cache.apply_update(&update).await?;
            let wire = serde_json::to_string(&message)?;
            anyhow::ensure!(!wire.contains(&config.bebop_key), "credential in broadcast");
            let mut pairs = message
                .partitions
                .iter()
                .filter(|partition| partition.backend == BroadcasterBackend::Rfq)
                .flat_map(|partition| &partition.new_pairs);
            if pairs.any(|pair| pair.component.protocol_system == "rfq:bebop") {
                return Ok(());
            }
        }
        anyhow::bail!("Bebop stream ended before publishing a Base book")
    }

    #[tokio::test]
    async fn rfq_startup_does_not_wait_for_a_provider_token_list() -> anyhow::Result<()> {
        let endpoint = TokenEndpoint::spawn(TokenEndpointReply::Hang).await?;
        let mut config = test_config();
        config.bebop_url.clone_from(&endpoint.url);
        config.token_refresh_timeout_ms = 100;
        let chain = config.chain_profile.chain;
        let tokens = Arc::new(TokenStore::local_only(
            HashMap::new(),
            chain,
            Duration::from_millis(config.token_refresh_timeout_ms),
        ));

        // The same two calls startup and the RFQ supervisor make, in that order.
        let provider_tokens = rfq_provider_tokens(&config, tokens)?;
        assert_eq!(endpoint.requests(), 0);
        let mut stream = tokio::time::timeout(
            Duration::from_secs(1),
            build_rfq_stream(
                provider_tokens,
                chain,
                &config.chain_profile.broadcaster_rfq_protocols(),
                rfq_config(&config),
            ),
        )
        .await??;

        // Bebop is asked only once the stream is polled, and has nothing to publish.
        let polled = tokio::time::timeout(Duration::from_millis(350), stream.next()).await;
        assert!(polled.is_err());
        assert_eq!(endpoint.requests(), 1);
        Ok(())
    }

    #[test]
    fn state_history_format_one_rejects_nonzero_token_quality() {
        assert!(validate_retained_history_decoder_profile(true, 1).is_err());
        assert!(validate_retained_history_decoder_profile(true, 0).is_ok());
        assert!(validate_retained_history_decoder_profile(false, 100).is_ok());
    }
}
