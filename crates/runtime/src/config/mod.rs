use std::env;
use std::net::IpAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use simulator_core::broadcaster::BROADCASTER_SNAPSHOT_ENVELOPE_MAX_BYTES;
use simulator_core::models::protocol::ProtocolKind;
use tycho_simulation::tycho_common::models::Chain;

mod logging;
mod manifest;
mod memory;
use crate::models::erc4626::Erc4626PairPolicy;
pub use logging::init_logging;

/// Installs aws-lc-rs as the process rustls provider unless one is installed already. Cargo
/// enables both rustls providers, and Redis over `rediss://` builds its TLS config from the
/// process default, which panics until one is installed.
pub fn install_tls_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}
pub(crate) use manifest::{load_manifest_registries, resolve_chain_config, MANIFEST_PATH};
pub use memory::MemoryConfig;

const DEFAULT_BROADCASTER_REDIS_BLOCK_MS: &str = "5000";
const DEFAULT_BROADCASTER_REDIS_READ_COUNT: &str = "128";
const DEFAULT_BROADCASTER_REDIS_APPEND_RETRY_WINDOW_MS: &str = "5000";

/// Per-chain runtime profile resolved from `CHAIN_ID`.
#[derive(Clone, Debug)]
pub struct ChainProfile {
    pub chain: Chain,
    pub native_protocols: Vec<ProtocolKind>,
    /// Native protocols the broadcaster publishes but the standalone simulator does not
    /// quote. Downstream consumers enable and simulate these sources themselves.
    pub broadcaster_only_native_protocols: Vec<ProtocolKind>,
    pub vm_protocols: Vec<ProtocolKind>,
    pub broadcaster_only_vm_protocols: Vec<ProtocolKind>,
    pub rfq_protocols: Vec<ProtocolKind>,
    pub broadcaster_only_rfq_protocols: Vec<ProtocolKind>,
    /// Per-operation bound for replay snapshot requests, incomplete replay recovery,
    /// and the first RFQ update. This is separate from overall Tycho bootstrap and serving freshness.
    pub stream_initialization_timeout_secs: u64,
    /// Interval between independent observations of the configured chain's latest block.
    pub chain_head_poll_interval_ms: u64,
    /// Timeout for each JSON-RPC request used to observe the chain head.
    pub chain_head_rpc_request_timeout_ms: u64,
    /// Maximum age of a successful observation that may still justify serving state.
    pub chain_head_observation_max_age_secs: u64,
    /// Time from starting Tycho construction until all configured chain state is complete.
    pub tycho_initial_bootstrap_timeout_secs: u64,
    /// Time an established feed may remain behind the observed chain before process exit.
    pub tycho_head_mismatch_recovery_timeout_secs: u64,
    pub recovery_max_buffered_native_blocks: usize,
    /// How many days back a token must have last traded for the broadcaster to load it.
    pub token_max_days_since_last_trade: u64,
    pub erc4626_pair_policies: Vec<Erc4626PairPolicy>,
}

impl ChainProfile {
    /// All VM protocols published by the broadcaster.
    pub fn broadcaster_vm_protocols(&self) -> Vec<ProtocolKind> {
        self.vm_protocols
            .iter()
            .chain(&self.broadcaster_only_vm_protocols)
            .copied()
            .collect()
    }

    /// All RFQ protocols published by the broadcaster.
    pub fn broadcaster_rfq_protocols(&self) -> Vec<ProtocolKind> {
        self.rfq_protocols
            .iter()
            .chain(&self.broadcaster_only_rfq_protocols)
            .copied()
            .collect()
    }

    /// Every native protocol the broadcaster subscribes to and requires in a complete snapshot.
    pub fn broadcaster_native_protocols(&self) -> Vec<ProtocolKind> {
        self.native_protocols
            .iter()
            .chain(&self.broadcaster_only_native_protocols)
            .copied()
            .collect()
    }
}

pub fn load_config() -> AppConfig {
    dotenv::dotenv().ok();

    let chain_id: u64 = match require_env("CHAIN_ID").parse() {
        Ok(chain_id) => chain_id,
        Err(_) => {
            eprintln!("CHAIN_ID must be a valid u64");
            std::process::exit(2);
        }
    };
    // The manifest owns the chain-specific wiring now. Env vars still cover runtime-only settings
    // and the handful of overrides we want to keep outside the checked-in defaults.
    let registries = match load_manifest_registries(std::path::Path::new(MANIFEST_PATH)) {
        Ok(registries) => registries,
        Err(message) => {
            eprintln!("Failed to load simulator-manifest.toml: {message}");
            std::process::exit(2);
        }
    };
    let network = load_network_config();
    let resolved_chain = match resolve_chain_config(
        &registries,
        chain_id,
        optional_trimmed_env("HASHFLOW_FILENAME_CSV"),
    ) {
        Ok(chain) => chain,
        Err(message) => {
            eprintln!("{message}");
            std::process::exit(2);
        }
    };
    let timeouts = load_timeout_config();
    let stream = load_stream_config();
    let slippage = load_slippage_config();
    let chain_profile = resolved_chain.chain_profile;
    let erc4626_pair_policies = Arc::new(chain_profile.erc4626_pair_policies.clone());
    let memory = MemoryConfig::from_env();

    AppConfig {
        chain_profile,
        tycho_broadcaster_url: require_trimmed_env("TYCHO_BROADCASTER_URL"),
        rpc_url: network.rpc_url,
        port: network.port,
        host: network.host,
        request_timeout_ms: timeouts.request_timeout_ms,
        token_snapshot_timeout_ms: timeouts.token_snapshot_timeout_ms,
        token_refresh_timeout_ms: timeouts.token_refresh_timeout_ms,
        enable_vm_pools: network.enable_vm_pools,
        enable_rfq_pools: network.enable_rfq_pools,
        erc4626_pair_policies,
        stream_stale_secs: stream.stream_stale_secs,
        stream_missing_block_burst: stream.stream_missing_block_burst,
        stream_missing_block_window_secs: stream.stream_missing_block_window_secs,
        stream_error_burst: stream.stream_error_burst,
        stream_error_window_secs: stream.stream_error_window_secs,
        resync_grace_secs: stream.resync_grace_secs,
        stream_restart_backoff_min_ms: stream.stream_restart_backoff_min_ms,
        stream_restart_backoff_max_ms: stream.stream_restart_backoff_max_ms,
        stream_restart_backoff_jitter_pct: stream.stream_restart_backoff_jitter_pct,
        slippage,
        memory,
    }
}

pub fn load_broadcaster_config() -> BroadcasterConfig {
    dotenv::dotenv().ok();

    let chain_id: u64 = match require_env("CHAIN_ID").parse() {
        Ok(chain_id) => chain_id,
        Err(_) => {
            eprintln!("CHAIN_ID must be a valid u64");
            std::process::exit(2);
        }
    };
    let registries = match load_manifest_registries(std::path::Path::new(MANIFEST_PATH)) {
        Ok(registries) => registries,
        Err(message) => {
            eprintln!("Failed to load simulator-manifest.toml: {message}");
            std::process::exit(2);
        }
    };
    let network = load_network_config();
    let (tvl_threshold, tvl_keep_threshold) = load_broadcaster_tvl_thresholds();
    let api_key = require_env("TYCHO_API_KEY");
    let timeouts = load_timeout_config();
    let resolved_chain = match resolve_chain_config(
        &registries,
        chain_id,
        optional_trimmed_env("HASHFLOW_FILENAME_CSV"),
    ) {
        Ok(chain) => chain,
        Err(message) => {
            eprintln!("{message}");
            std::process::exit(2);
        }
    };
    let stream = load_stream_config();
    let memory = MemoryConfig::from_env();
    let tuning = load_broadcaster_tuning();
    let mut chain_profile = resolved_chain.chain_profile;
    if network.enable_rfq_pools {
        let requested = env::var("BROADCASTER_RFQ_PROTOCOLS").ok();
        if let Err(message) = select_broadcaster_books(&mut chain_profile, requested.as_deref()) {
            eprintln!("Invalid BROADCASTER_RFQ_PROTOCOLS: {message}");
            std::process::exit(2);
        }
    }
    let rfq_protocols = chain_profile.broadcaster_rfq_protocols();
    let rfq_enabled = rfq_effectively_enabled(network.enable_rfq_pools, &chain_profile);
    let (bebop_key, hashflow_user, hashflow_key, liquorice_user, liquorice_key) =
        load_rfq_credentials(rfq_enabled, &rfq_protocols);

    let native_key = load_enabled_provider_key(
        rfq_enabled && rfq_protocols.contains(&ProtocolKind::NativeRfq),
        "NATIVE_API_KEY",
    );
    let metric_key = load_enabled_provider_key(
        rfq_enabled && rfq_protocols.contains(&ProtocolKind::Metric),
        "METRIC_API_KEY",
    );
    let rfq_min_tvl_usd: f64 = parse_env_or_default("RFQ_MIN_TVL_USD", "100");
    assert!(
        rfq_min_tvl_usd.is_finite() && rfq_min_tvl_usd >= 0.0,
        "RFQ_MIN_TVL_USD must be finite and non-negative"
    );

    BroadcasterConfig {
        native_key,
        metric_key,
        rfq_min_tvl_usd,
        chain_profile,
        tycho_url: resolved_chain.tycho_url,
        bebop_url: resolved_chain.bebop_url,
        hashflow_filename: resolved_chain.hashflow_filename,
        liquorice_url: resolved_chain.liquorice_url,
        api_key,
        rpc_url: network.rpc_url,
        tvl_threshold,
        tvl_keep_threshold,
        port: network.port,
        host: network.host,
        enable_rfq_pools: network.enable_rfq_pools,
        token_refresh_timeout_ms: timeouts.token_refresh_timeout_ms,
        stream_stale_secs: stream.stream_stale_secs,
        stream_missing_block_burst: stream.stream_missing_block_burst,
        stream_missing_block_window_secs: stream.stream_missing_block_window_secs,
        stream_error_burst: stream.stream_error_burst,
        stream_error_window_secs: stream.stream_error_window_secs,
        resync_grace_secs: stream.resync_grace_secs,
        stream_restart_backoff_min_ms: stream.stream_restart_backoff_min_ms,
        stream_restart_backoff_max_ms: stream.stream_restart_backoff_max_ms,
        stream_restart_backoff_jitter_pct: stream.stream_restart_backoff_jitter_pct,
        memory,
        tuning,
        bebop_key,
        hashflow_key,
        hashflow_user,
        liquorice_key,
        liquorice_user,
    }
}

fn load_enabled_provider_key(enabled: bool, key: &str) -> String {
    if enabled {
        require_trimmed_env(key)
    } else {
        String::new()
    }
}

/// Narrow the writer profile before collecting credentials or building partitions.
/// A writer without an override retains its existing direct Metric subscription.
fn select_broadcaster_books(
    profile: &mut ChainProfile,
    requested: Option<&str>,
) -> Result<(), String> {
    let Some(requested) = requested else {
        if profile.rfq_protocols.contains(&ProtocolKind::Metric) {
            profile
                .broadcaster_only_rfq_protocols
                .retain(|kind| *kind != ProtocolKind::TitanMetric);
        }
        return Ok(());
    };
    let available = profile.broadcaster_rfq_protocols();
    let mut selected = std::collections::BTreeSet::new();
    for name in requested.split(',').map(str::trim) {
        let kind = available
            .iter()
            .find(|kind| kind.as_str() == name)
            .ok_or_else(|| {
                format!(
                    "unknown or unavailable provider {name:?} for {}",
                    profile.chain
                )
            })?;
        if !selected.insert(*kind) {
            return Err(format!("duplicate provider {name}"));
        }
    }
    if selected.contains(&ProtocolKind::Metric) && selected.contains(&ProtocolKind::TitanMetric) {
        return Err("select only one Metric feed".into());
    }
    profile.rfq_protocols.retain(|kind| selected.contains(kind));
    profile
        .broadcaster_only_rfq_protocols
        .retain(|kind| selected.contains(kind));
    Ok(())
}

fn rfq_effectively_enabled(enable_rfq_pools: bool, chain_profile: &ChainProfile) -> bool {
    enable_rfq_pools && !chain_profile.broadcaster_rfq_protocols().is_empty()
}

#[expect(
    clippy::panic,
    reason = "startup config remains fail-fast on missing RFQ credentials"
)]
fn load_rfq_credentials(
    rfq_enabled: bool,
    rfq_protocols: &[ProtocolKind],
) -> (String, String, String, String, String) {
    match try_load_rfq_credentials(rfq_enabled, rfq_protocols) {
        Ok(credentials) => credentials,
        Err(message) => {
            panic!("{message}");
        }
    }
}

fn try_load_rfq_credentials(
    rfq_enabled: bool,
    rfq_protocols: &[ProtocolKind],
) -> Result<(String, String, String, String, String), String> {
    if !rfq_enabled || rfq_protocols.is_empty() {
        return Ok(empty_rfq_credentials());
    }

    let bebop_key = load_provider_key(rfq_protocols.contains(&ProtocolKind::Bebop), "BEBOP_KEY")?;
    let (hashflow_user, hashflow_key) = load_provider_credentials(
        rfq_protocols.contains(&ProtocolKind::Hashflow),
        "HASHFLOW_USER",
        "HASHFLOW_KEY",
    )?;
    let (liquorice_user, liquorice_key) = load_provider_credentials(
        rfq_protocols.contains(&ProtocolKind::Liquorice),
        "LIQUORICE_USER",
        "LIQUORICE_KEY",
    )?;

    Ok((
        bebop_key,
        hashflow_user,
        hashflow_key,
        liquorice_user,
        liquorice_key,
    ))
}

fn empty_rfq_credentials() -> (String, String, String, String, String) {
    (
        String::new(),
        String::new(),
        String::new(),
        String::new(),
        String::new(),
    )
}

fn load_provider_key(enabled: bool, auth_key: &str) -> Result<String, String> {
    if !enabled {
        return Ok(String::new());
    }

    required_trimmed_env(auth_key)
}

fn load_provider_credentials(
    enabled: bool,
    user_key: &str,
    auth_key: &str,
) -> Result<(String, String), String> {
    if !enabled {
        return Ok((String::new(), String::new()));
    }

    let user = required_trimmed_env(user_key)?;
    let key = required_trimmed_env(auth_key)?;

    Ok((user, key))
}

struct NetworkConfig {
    rpc_url: Option<String>,
    port: u16,
    host: IpAddr,
    enable_vm_pools: bool,
    enable_rfq_pools: bool,
}

struct TimeoutConfig {
    request_timeout_ms: u64,
    token_snapshot_timeout_ms: u64,
    token_refresh_timeout_ms: u64,
}

struct StreamConfig {
    stream_stale_secs: u64,
    stream_missing_block_burst: u64,
    stream_missing_block_window_secs: u64,
    stream_error_burst: u64,
    stream_error_window_secs: u64,
    resync_grace_secs: u64,
    stream_restart_backoff_min_ms: u64,
    stream_restart_backoff_max_ms: u64,
    stream_restart_backoff_jitter_pct: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateHistoryConfig {
    pub database_url: String,
    pub s3_bucket: String,
    pub s3_prefix: String,
    pub s3_region: String,
    pub s3_endpoint_url: Option<String>,
    pub s3_force_path_style: bool,
    pub checkpoint_block_interval: u64,
    pub checkpoint_poll_interval: Duration,
    pub queue_capacity: usize,
    pub retry_window: Duration,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BroadcasterRedisConfig {
    pub redis_url: String,
    pub stream_key: String,
    pub block_ms: u64,
    pub read_count: u64,
    pub append_retry_window_ms: u64,
    pub maxlen: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BroadcasterTuning {
    pub snapshot_max_payload_bytes: usize,
    pub heartbeat_interval_secs: u64,
    pub token_min_quality: i32,
    pub snapshot_session_ttl_secs: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SlippageConfig {
    pub min_dynamic_slippage_bps: u32,
    pub max_dynamic_slippage_bps: u32,
    pub utilization_coefficient_bps: u32,
    pub sensitivity_coefficient_bps: u32,
    pub soft_ladder_utilization_cap_bps: u32,
    pub cumulative_degradation_coefficient_bps: u32,
    pub saturation_ramp_start_slippage_bps: u32,
}

impl Default for SlippageConfig {
    fn default() -> Self {
        Self {
            min_dynamic_slippage_bps: 1,
            max_dynamic_slippage_bps: 200,
            utilization_coefficient_bps: 60,
            sensitivity_coefficient_bps: 2_500,
            soft_ladder_utilization_cap_bps: 3_500,
            cumulative_degradation_coefficient_bps: 300,
            saturation_ramp_start_slippage_bps: 45,
        }
    }
}

fn load_network_config() -> NetworkConfig {
    NetworkConfig {
        rpc_url: optional_trimmed_env("RPC_URL"),
        port: parse_env_or_default("PORT", "3000"),
        host: parse_host_env(),
        enable_vm_pools: parse_env_or_default("ENABLE_VM_POOLS", "true"),
        enable_rfq_pools: parse_env_or_default("ENABLE_RFQ_POOLS", "false"),
    }
}

fn load_broadcaster_tvl_thresholds() -> (f64, f64) {
    let tvl_threshold: f64 = parse_env_or_default("TVL_THRESHOLD", "100");
    let tvl_keep_ratio: f64 = parse_env_or_default("TVL_KEEP_RATIO", "0.2");
    let tvl_keep_threshold = (tvl_threshold * tvl_keep_ratio).min(tvl_threshold);
    assert!(tvl_threshold > 0.0, "TVL_THRESHOLD must be > 0");
    assert!(
        tvl_keep_ratio > 0.0 && tvl_keep_ratio <= 1.0,
        "TVL_KEEP_RATIO must be in (0, 1]"
    );
    assert!(
        tvl_keep_threshold > 0.0,
        "Derived TVL keep threshold must be > 0"
    );
    (tvl_threshold, tvl_keep_threshold)
}

fn load_timeout_config() -> TimeoutConfig {
    let request_timeout_ms = parse_env_or_default("REQUEST_TIMEOUT_MS", "4500");
    let token_snapshot_timeout_ms = parse_env_or_default("TOKEN_SNAPSHOT_TIMEOUT_MS", "125000");
    let token_refresh_timeout_ms = parse_env_or_default("TOKEN_REFRESH_TIMEOUT_MS", "1000");

    assert!(request_timeout_ms > 0, "REQUEST_TIMEOUT_MS must be > 0");
    assert!(
        token_snapshot_timeout_ms > 0,
        "TOKEN_SNAPSHOT_TIMEOUT_MS must be > 0"
    );
    assert!(
        token_refresh_timeout_ms > 0,
        "TOKEN_REFRESH_TIMEOUT_MS must be > 0"
    );

    TimeoutConfig {
        request_timeout_ms,
        token_snapshot_timeout_ms,
        token_refresh_timeout_ms,
    }
}

fn load_stream_config() -> StreamConfig {
    let stream_stale_secs = parse_env_or_default("STREAM_STALE_SECS", "120");
    let stream_missing_block_burst = parse_env_or_default("STREAM_MISSING_BLOCK_BURST", "3");
    let stream_missing_block_window_secs =
        parse_env_or_default("STREAM_MISSING_BLOCK_WINDOW_SECS", "60");
    let stream_error_burst = parse_env_or_default("STREAM_ERROR_BURST", "3");
    let stream_error_window_secs = parse_env_or_default("STREAM_ERROR_WINDOW_SECS", "60");
    let resync_grace_secs = parse_env_or_default("RESYNC_GRACE_SECS", "60");
    let stream_restart_backoff_min_ms =
        parse_env_or_default("STREAM_RESTART_BACKOFF_MIN_MS", "500");
    let stream_restart_backoff_max_ms =
        parse_env_or_default("STREAM_RESTART_BACKOFF_MAX_MS", "30000");
    let stream_restart_backoff_jitter_pct =
        parse_env_or_default("STREAM_RESTART_BACKOFF_JITTER_PCT", "0.2");

    assert!(stream_stale_secs > 0, "STREAM_STALE_SECS must be > 0");
    assert!(
        stream_missing_block_burst > 0,
        "STREAM_MISSING_BLOCK_BURST must be > 0"
    );
    assert!(
        stream_missing_block_window_secs > 0,
        "STREAM_MISSING_BLOCK_WINDOW_SECS must be > 0"
    );
    assert!(stream_error_burst > 0, "STREAM_ERROR_BURST must be > 0");
    assert!(
        stream_error_window_secs > 0,
        "STREAM_ERROR_WINDOW_SECS must be > 0"
    );
    assert!(resync_grace_secs > 0, "RESYNC_GRACE_SECS must be > 0");
    assert!(
        stream_restart_backoff_min_ms > 0,
        "STREAM_RESTART_BACKOFF_MIN_MS must be > 0"
    );
    assert!(
        stream_restart_backoff_max_ms > 0,
        "STREAM_RESTART_BACKOFF_MAX_MS must be > 0"
    );
    assert!(
        stream_restart_backoff_min_ms <= stream_restart_backoff_max_ms,
        "STREAM_RESTART_BACKOFF_MIN_MS must be <= STREAM_RESTART_BACKOFF_MAX_MS"
    );
    assert!(
        (0.0..=1.0).contains(&stream_restart_backoff_jitter_pct),
        "STREAM_RESTART_BACKOFF_JITTER_PCT must be within [0.0, 1.0]"
    );
    StreamConfig {
        stream_stale_secs,
        stream_missing_block_burst,
        stream_missing_block_window_secs,
        stream_error_burst,
        stream_error_window_secs,
        resync_grace_secs,
        stream_restart_backoff_min_ms,
        stream_restart_backoff_max_ms,
        stream_restart_backoff_jitter_pct,
    }
}

pub fn load_state_history_config() -> Option<StateHistoryConfig> {
    let enabled: bool = parse_env_or_default("STATE_HISTORY_ENABLED", "false");
    if !enabled {
        return None;
    }

    let database_url = require_trimmed_env("STATE_HISTORY_DATABASE_URL");
    let s3_bucket = require_trimmed_env("STATE_HISTORY_S3_BUCKET");
    let s3_prefix =
        optional_trimmed_env("STATE_HISTORY_S3_PREFIX").unwrap_or_else(|| "state-history".into());
    let s3_prefix = s3_prefix
        .strip_suffix('/')
        .unwrap_or(&s3_prefix)
        .to_string();
    let s3_region =
        optional_trimmed_env("STATE_HISTORY_S3_REGION").unwrap_or_else(|| "eu-central-1".into());
    let s3_endpoint_url = optional_trimmed_env("STATE_HISTORY_S3_ENDPOINT_URL");
    let s3_force_path_style = parse_env_or_default("STATE_HISTORY_S3_FORCE_PATH_STYLE", "false");
    let checkpoint_block_interval = parse_value_or_panic(
        "STATE_HISTORY_CHECKPOINT_BLOCK_INTERVAL",
        &require_trimmed_env("STATE_HISTORY_CHECKPOINT_BLOCK_INTERVAL"),
    );
    let checkpoint_poll_interval_secs =
        parse_env_or_default("STATE_HISTORY_CHECKPOINT_POLL_INTERVAL_SECS", "30");
    let queue_capacity = parse_env_or_default("STATE_HISTORY_QUEUE_CAPACITY", "8192");
    let retry_window_ms = parse_env_or_default("STATE_HISTORY_WRITE_RETRY_WINDOW_MS", "30000");

    assert!(
        checkpoint_block_interval > 0,
        "STATE_HISTORY_CHECKPOINT_BLOCK_INTERVAL must be > 0"
    );
    assert!(
        checkpoint_poll_interval_secs > 0,
        "STATE_HISTORY_CHECKPOINT_POLL_INTERVAL_SECS must be > 0"
    );
    assert!(
        queue_capacity > 0,
        "STATE_HISTORY_QUEUE_CAPACITY must be > 0"
    );
    assert!(
        retry_window_ms > 0,
        "STATE_HISTORY_WRITE_RETRY_WINDOW_MS must be > 0"
    );

    let checkpoint_poll_interval = Duration::from_secs(checkpoint_poll_interval_secs);
    let retry_window = Duration::from_millis(retry_window_ms);

    Some(StateHistoryConfig {
        database_url,
        s3_bucket,
        s3_prefix,
        s3_region,
        s3_endpoint_url,
        s3_force_path_style,
        checkpoint_block_interval,
        checkpoint_poll_interval,
        queue_capacity,
        retry_window,
    })
}

pub fn load_broadcaster_redis_config() -> BroadcasterRedisConfig {
    dotenv::dotenv().ok();

    let redis_url = require_trimmed_env("BROADCASTER_REDIS_URL");
    let stream_key = require_trimmed_env("BROADCASTER_REDIS_STREAM_KEY");
    let block_ms = parse_env_or_default(
        "BROADCASTER_REDIS_BLOCK_MS",
        DEFAULT_BROADCASTER_REDIS_BLOCK_MS,
    );
    let read_count = parse_env_or_default(
        "BROADCASTER_REDIS_READ_COUNT",
        DEFAULT_BROADCASTER_REDIS_READ_COUNT,
    );
    let append_retry_window_ms = parse_env_or_default(
        "BROADCASTER_REDIS_APPEND_RETRY_WINDOW_MS",
        DEFAULT_BROADCASTER_REDIS_APPEND_RETRY_WINDOW_MS,
    );
    let maxlen = parse_env_or_default("BROADCASTER_REDIS_MAXLEN", "5000");

    assert_valid_redis_url(&redis_url);
    assert!(block_ms > 0, "BROADCASTER_REDIS_BLOCK_MS must be > 0");
    assert!(read_count > 0, "BROADCASTER_REDIS_READ_COUNT must be > 0");
    assert!(
        append_retry_window_ms > 0,
        "BROADCASTER_REDIS_APPEND_RETRY_WINDOW_MS must be > 0"
    );
    assert!(maxlen > 0, "BROADCASTER_REDIS_MAXLEN must be > 0");

    BroadcasterRedisConfig {
        redis_url,
        stream_key,
        block_ms,
        read_count,
        append_retry_window_ms,
        maxlen: Some(maxlen),
    }
}

#[expect(
    clippy::panic,
    reason = "startup config remains fail-fast on invalid Redis URL"
)]
fn assert_valid_redis_url(redis_url: &str) {
    let rest = redis_url
        .strip_prefix("redis://")
        .or_else(|| redis_url.strip_prefix("rediss://"))
        .unwrap_or_else(|| panic!("BROADCASTER_REDIS_URL must start with redis:// or rediss://"));

    let authority = rest
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_else(|| unreachable!("split always yields first segment"));
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    let host = if let Some(without_bracket) = host.strip_prefix('[') {
        let (host, rest) = without_bracket.split_once(']').unwrap_or_else(|| {
            panic!("BROADCASTER_REDIS_URL bracketed host must close with ]");
        });
        assert!(
            rest.is_empty() || rest.starts_with(':'),
            "BROADCASTER_REDIS_URL bracketed host must be followed by a port or end of authority"
        );
        validate_redis_port(rest.strip_prefix(':'));
        host
    } else {
        let (host, port) = host
            .rsplit_once(':')
            .map_or((host, None), |(host, port)| (host, Some(port)));
        assert!(
            !host.contains(':'),
            "BROADCASTER_REDIS_URL IPv6 hosts must use brackets"
        );
        validate_redis_port(port);
        host
    };

    assert!(
        !host.trim().is_empty(),
        "BROADCASTER_REDIS_URL must include a host"
    );
}

fn validate_redis_port(port: Option<&str>) {
    let Some(port) = port else {
        return;
    };
    assert!(
        !port.is_empty() && port.parse::<u16>().is_ok(),
        "BROADCASTER_REDIS_URL port must be a valid u16"
    );
}

fn load_broadcaster_tuning() -> BroadcasterTuning {
    let snapshot_max_payload_bytes = optional_parsed_env("BROADCASTER_SNAPSHOT_MAX_PAYLOAD_BYTES")
        .unwrap_or(BROADCASTER_SNAPSHOT_ENVELOPE_MAX_BYTES);
    let heartbeat_interval_secs = parse_env_or_default("BROADCASTER_HEARTBEAT_INTERVAL_SECS", "5");
    let token_min_quality = parse_env_or_default("BROADCASTER_TOKEN_MIN_QUALITY", "0");
    let snapshot_session_ttl_secs =
        parse_env_or_default("BROADCASTER_SNAPSHOT_SESSION_TTL_SECS", "300");

    assert!(
        snapshot_max_payload_bytes > 0,
        "BROADCASTER_SNAPSHOT_MAX_PAYLOAD_BYTES must be > 0"
    );
    assert!(
        snapshot_max_payload_bytes <= BROADCASTER_SNAPSHOT_ENVELOPE_MAX_BYTES,
        "BROADCASTER_SNAPSHOT_MAX_PAYLOAD_BYTES must be <= {BROADCASTER_SNAPSHOT_ENVELOPE_MAX_BYTES} bytes"
    );
    assert!(
        heartbeat_interval_secs > 0,
        "BROADCASTER_HEARTBEAT_INTERVAL_SECS must be > 0"
    );
    assert!(
        token_min_quality >= 0,
        "BROADCASTER_TOKEN_MIN_QUALITY must be >= 0"
    );
    assert!(
        snapshot_session_ttl_secs > 0,
        "BROADCASTER_SNAPSHOT_SESSION_TTL_SECS must be > 0"
    );

    BroadcasterTuning {
        snapshot_max_payload_bytes,
        heartbeat_interval_secs,
        token_min_quality,
        snapshot_session_ttl_secs,
    }
}

fn load_slippage_config() -> SlippageConfig {
    let defaults = SlippageConfig::default();
    let config = SlippageConfig {
        min_dynamic_slippage_bps: optional_parsed_env("MIN_DYNAMIC_SLIPPAGE_BPS")
            .unwrap_or(defaults.min_dynamic_slippage_bps),
        max_dynamic_slippage_bps: optional_parsed_env("MAX_DYNAMIC_SLIPPAGE_BPS")
            .unwrap_or(defaults.max_dynamic_slippage_bps),
        utilization_coefficient_bps: optional_parsed_env("UTILIZATION_COEFFICIENT_BPS")
            .unwrap_or(defaults.utilization_coefficient_bps),
        sensitivity_coefficient_bps: optional_parsed_env("SENSITIVITY_COEFFICIENT_BPS")
            .unwrap_or(defaults.sensitivity_coefficient_bps),
        soft_ladder_utilization_cap_bps: optional_parsed_env("SOFT_LADDER_UTILIZATION_CAP_BPS")
            .unwrap_or(defaults.soft_ladder_utilization_cap_bps),
        cumulative_degradation_coefficient_bps: optional_parsed_env(
            "CUMULATIVE_DEGRADATION_COEFFICIENT_BPS",
        )
        .unwrap_or(defaults.cumulative_degradation_coefficient_bps),
        saturation_ramp_start_slippage_bps: optional_parsed_env(
            "SATURATION_RAMP_START_SLIPPAGE_BPS",
        )
        .unwrap_or(defaults.saturation_ramp_start_slippage_bps),
    };
    assert!(
        config.min_dynamic_slippage_bps <= config.max_dynamic_slippage_bps,
        "slippage min must be <= max"
    );
    assert!(
        config.saturation_ramp_start_slippage_bps <= config.max_dynamic_slippage_bps,
        "saturation ramp start slippage must be <= slippage max"
    );
    config
}

#[derive(Clone)]
pub struct AppConfig {
    pub chain_profile: ChainProfile,
    pub tycho_broadcaster_url: String,
    pub rpc_url: Option<String>,
    pub port: u16,
    pub host: IpAddr,
    pub request_timeout_ms: u64,
    pub token_snapshot_timeout_ms: u64,
    pub token_refresh_timeout_ms: u64,
    pub enable_vm_pools: bool,
    pub enable_rfq_pools: bool,
    pub erc4626_pair_policies: Arc<Vec<Erc4626PairPolicy>>,
    pub stream_stale_secs: u64,
    pub stream_missing_block_burst: u64,
    pub stream_missing_block_window_secs: u64,
    pub stream_error_burst: u64,
    pub stream_error_window_secs: u64,
    pub resync_grace_secs: u64,
    pub stream_restart_backoff_min_ms: u64,
    pub stream_restart_backoff_max_ms: u64,
    pub stream_restart_backoff_jitter_pct: f64,
    pub slippage: SlippageConfig,
    pub memory: MemoryConfig,
}

#[derive(Clone)]
pub struct BroadcasterConfig {
    pub native_key: String,
    pub metric_key: String,
    pub rfq_min_tvl_usd: f64,
    pub chain_profile: ChainProfile,
    pub tycho_url: String,
    pub bebop_url: String,
    pub hashflow_filename: String,
    pub liquorice_url: Option<String>,
    pub api_key: String,
    pub rpc_url: Option<String>,
    pub tvl_threshold: f64,
    pub tvl_keep_threshold: f64,
    pub port: u16,
    pub host: IpAddr,
    pub enable_rfq_pools: bool,
    pub token_refresh_timeout_ms: u64,
    pub stream_stale_secs: u64,
    pub stream_missing_block_burst: u64,
    pub stream_missing_block_window_secs: u64,
    pub stream_error_burst: u64,
    pub stream_error_window_secs: u64,
    pub resync_grace_secs: u64,
    pub stream_restart_backoff_min_ms: u64,
    pub stream_restart_backoff_max_ms: u64,
    pub stream_restart_backoff_jitter_pct: f64,
    pub memory: MemoryConfig,
    pub tuning: BroadcasterTuning,
    pub bebop_key: String,
    pub hashflow_user: String,
    pub hashflow_key: String,
    pub liquorice_user: String,
    pub liquorice_key: String,
}

fn env_or_default(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn parse_host_env() -> IpAddr {
    let host = env_or_default("HOST", "127.0.0.1");
    parse_value_or_panic("HOST", &host)
}

fn optional_trimmed_env(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn required_trimmed_env(key: &str) -> Result<String, String> {
    let value = env::var(key).map_err(|message| format!("{key}: {message}"))?;
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(format!("{key} must not be empty"));
    }
    Ok(trimmed.to_string())
}

fn optional_parsed_env<T>(key: &str) -> Option<T>
where
    T: FromStr,
{
    std::env::var(key)
        .ok()
        .map(|value| parse_value_or_panic(key, &value))
}

fn parse_env_or_default<T>(key: &str, default: &str) -> T
where
    T: FromStr,
{
    let value = env_or_default(key, default);
    parse_value_or_panic(key, &value)
}

#[expect(
    clippy::panic,
    reason = "startup config remains fail-fast on missing required env"
)]
fn require_env(key: &str) -> String {
    match std::env::var(key) {
        Ok(value) => value,
        Err(_) => panic!("{key} must be set"),
    }
}

fn require_trimmed_env(key: &str) -> String {
    let value = require_env(key);
    let trimmed = value.trim();
    assert!(!trimmed.is_empty(), "{key} must not be empty");
    trimmed.to_string()
}

#[expect(
    clippy::panic,
    reason = "startup config remains fail-fast on invalid env"
)]
fn parse_value_or_panic<T>(key: &str, value: &str) -> T
where
    T: FromStr,
{
    match value.parse() {
        Ok(parsed) => parsed,
        Err(_) => panic!("Invalid {key}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::any::Any;
    use std::fs;
    use std::path::Path;
    use std::sync::Mutex;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    static ENV_MUTEX: Mutex<()> = Mutex::new(());

    const SLIPPAGE_ENV_KEYS: [&str; 7] = [
        "MIN_DYNAMIC_SLIPPAGE_BPS",
        "MAX_DYNAMIC_SLIPPAGE_BPS",
        "UTILIZATION_COEFFICIENT_BPS",
        "SENSITIVITY_COEFFICIENT_BPS",
        "SOFT_LADDER_UTILIZATION_CAP_BPS",
        "CUMULATIVE_DEGRADATION_COEFFICIENT_BPS",
        "SATURATION_RAMP_START_SLIPPAGE_BPS",
    ];
    const BROADCASTER_TUNING_ENV_KEYS: [&str; 4] = [
        "BROADCASTER_SNAPSHOT_MAX_PAYLOAD_BYTES",
        "BROADCASTER_HEARTBEAT_INTERVAL_SECS",
        "BROADCASTER_TOKEN_MIN_QUALITY",
        "BROADCASTER_SNAPSHOT_SESSION_TTL_SECS",
    ];
    const BROADCASTER_REDIS_ENV_KEYS: [&str; 6] = [
        "BROADCASTER_REDIS_URL",
        "BROADCASTER_REDIS_STREAM_KEY",
        "BROADCASTER_REDIS_BLOCK_MS",
        "BROADCASTER_REDIS_READ_COUNT",
        "BROADCASTER_REDIS_APPEND_RETRY_WINDOW_MS",
        "BROADCASTER_REDIS_MAXLEN",
    ];
    const RFQ_CREDENTIAL_ENV_KEYS: [&str; 5] = [
        "BEBOP_KEY",
        "HASHFLOW_USER",
        "HASHFLOW_KEY",
        "LIQUORICE_USER",
        "LIQUORICE_KEY",
    ];
    const STATE_HISTORY_ENV_KEYS: [&str; 11] = [
        "STATE_HISTORY_ENABLED",
        "STATE_HISTORY_DATABASE_URL",
        "STATE_HISTORY_S3_BUCKET",
        "STATE_HISTORY_S3_PREFIX",
        "STATE_HISTORY_S3_REGION",
        "STATE_HISTORY_S3_ENDPOINT_URL",
        "STATE_HISTORY_S3_FORCE_PATH_STYLE",
        "STATE_HISTORY_CHECKPOINT_BLOCK_INTERVAL",
        "STATE_HISTORY_CHECKPOINT_POLL_INTERVAL_SECS",
        "STATE_HISTORY_QUEUE_CAPACITY",
        "STATE_HISTORY_WRITE_RETRY_WINDOW_MS",
    ];

    fn clear_slippage_env() {
        for key in SLIPPAGE_ENV_KEYS {
            std::env::remove_var(key);
        }
    }

    fn clear_broadcaster_tuning_env() {
        for key in BROADCASTER_TUNING_ENV_KEYS {
            std::env::remove_var(key);
        }
    }

    fn clear_broadcaster_redis_env() {
        for key in BROADCASTER_REDIS_ENV_KEYS {
            std::env::remove_var(key);
        }
    }

    fn set_required_broadcaster_redis_env() {
        std::env::set_var("BROADCASTER_REDIS_URL", "redis://127.0.0.1:6379/0");
        std::env::set_var(
            "BROADCASTER_REDIS_STREAM_KEY",
            "dsolver:broadcaster:test:8453:events",
        );
    }

    struct RedisConfigFailureCase {
        name: &'static str,
        setup: fn(),
        expected: &'static str,
    }

    fn missing_broadcaster_redis_url() {
        std::env::set_var(
            "BROADCASTER_REDIS_STREAM_KEY",
            "dsolver:broadcaster:test:8453:events",
        );
    }

    fn invalid_broadcaster_redis_scheme() {
        set_required_broadcaster_redis_env();
        std::env::set_var("BROADCASTER_REDIS_URL", "http://127.0.0.1:6379");
    }

    fn missing_broadcaster_redis_host() {
        set_required_broadcaster_redis_env();
        std::env::set_var("BROADCASTER_REDIS_URL", "redis:///0");
    }

    fn empty_broadcaster_redis_host() {
        set_required_broadcaster_redis_env();
        std::env::set_var("BROADCASTER_REDIS_URL", "redis://:6379/0");
    }

    fn invalid_broadcaster_redis_port() {
        set_required_broadcaster_redis_env();
        std::env::set_var("BROADCASTER_REDIS_URL", "redis://127.0.0.1:notaport/0");
    }

    fn zero_broadcaster_redis_maxlen() {
        set_required_broadcaster_redis_env();
        std::env::set_var("BROADCASTER_REDIS_MAXLEN", "0");
    }

    fn clear_rfq_credential_env() {
        for key in RFQ_CREDENTIAL_ENV_KEYS {
            std::env::remove_var(key);
        }
    }

    fn with_isolated_state_history_env<T>(test: impl FnOnce() -> T) -> T {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let saved_env: Vec<_> = STATE_HISTORY_ENV_KEYS
            .iter()
            .map(|key| (*key, std::env::var(key).ok()))
            .collect();
        for key in STATE_HISTORY_ENV_KEYS {
            std::env::remove_var(key);
        }

        let result = test();

        for (key, value) in saved_env {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
        result
    }

    fn set_required_state_history_env() {
        std::env::set_var("STATE_HISTORY_ENABLED", "true");
        std::env::set_var(
            "STATE_HISTORY_DATABASE_URL",
            "postgres://state-history:test@localhost/state_history",
        );
        std::env::set_var("STATE_HISTORY_S3_BUCKET", "state-history-test");
        std::env::set_var("STATE_HISTORY_CHECKPOINT_BLOCK_INTERVAL", "300");
    }

    const CONFIG_TEST_ENV_KEYS: [&str; 17] = [
        "BROADCASTER_RFQ_PROTOCOLS",
        "CHAIN_ID",
        "ENABLE_RFQ_POOLS",
        "HASHFLOW_FILENAME_CSV",
        "TOKEN_SNAPSHOT_TIMEOUT_MS",
        "NATIVE_API_KEY",
        "METRIC_API_KEY",
        "RFQ_MIN_TVL_USD",
        "TVL_THRESHOLD",
        "TVL_KEEP_RATIO",
        "TYCHO_API_KEY",
        "TYCHO_BROADCASTER_URL",
        "BEBOP_KEY",
        "HASHFLOW_USER",
        "HASHFLOW_KEY",
        "LIQUORICE_USER",
        "LIQUORICE_KEY",
    ];

    fn manifest_path() -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../simulator-manifest.toml")
    }

    fn unique_test_dir_name(prefix: &str) -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_else(|_| unreachable!("system clock should be after unix epoch"))
            .as_nanos();
        format!("{prefix}-{}-{nanos}", std::process::id())
    }

    fn copy_manifest_to(dir: &Path) {
        let target = dir.join(MANIFEST_PATH);
        fs::copy(manifest_path(), &target)
            .unwrap_or_else(|_| unreachable!("expected manifest copy into isolated test dir"));
    }

    fn panic_message(payload: Box<dyn Any + Send>) -> String {
        match payload.downcast::<String>() {
            Ok(message) => *message,
            Err(payload) => match payload.downcast::<&'static str>() {
                Ok(message) => (*message).to_string(),
                Err(_) => "<non-string panic>".to_string(),
            },
        }
    }

    fn with_isolated_config_env<T>(
        broadcaster_base_url: Option<&str>,
        test: impl FnOnce() -> T,
    ) -> T {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let saved_env: Vec<_> = CONFIG_TEST_ENV_KEYS
            .iter()
            .chain(BROADCASTER_REDIS_ENV_KEYS.iter())
            .map(|key| (*key, std::env::var(key).ok()))
            .collect();
        let original_dir = std::env::current_dir()
            .unwrap_or_else(|_| unreachable!("expected current working directory during tests"));
        let isolated_dir = std::env::temp_dir().join(unique_test_dir_name("runtime-config-test"));
        fs::create_dir_all(&isolated_dir)
            .unwrap_or_else(|_| unreachable!("expected isolated test dir creation to succeed"));
        copy_manifest_to(&isolated_dir);

        std::env::set_var("CHAIN_ID", "1");
        std::env::set_var("ENABLE_RFQ_POOLS", "false");
        std::env::set_var("TYCHO_API_KEY", "test-api-key");
        std::env::remove_var("HASHFLOW_FILENAME_CSV");
        std::env::remove_var("BROADCASTER_RFQ_PROTOCOLS");
        std::env::remove_var("TOKEN_SNAPSHOT_TIMEOUT_MS");
        clear_broadcaster_redis_env();
        for key in [
            "NATIVE_API_KEY",
            "METRIC_API_KEY",
            "RFQ_MIN_TVL_USD",
            "TVL_THRESHOLD",
            "TVL_KEEP_RATIO",
        ] {
            std::env::remove_var(key);
        }
        match broadcaster_base_url {
            Some(value) => std::env::set_var("TYCHO_BROADCASTER_URL", value),
            None => std::env::remove_var("TYCHO_BROADCASTER_URL"),
        }
        std::env::set_current_dir(&isolated_dir)
            .unwrap_or_else(|_| unreachable!("expected isolated cwd switch to succeed"));

        let result = test();

        std::env::set_current_dir(&original_dir)
            .unwrap_or_else(|_| unreachable!("expected cwd restore to succeed"));
        for (key, value) in saved_env {
            match value {
                Some(value) => std::env::set_var(key, value),
                None => std::env::remove_var(key),
            }
        }
        let _ = fs::remove_dir_all(&isolated_dir);
        result
    }

    fn load_config_panic_message(broadcaster_base_url: Option<&str>) -> String {
        with_isolated_config_env(broadcaster_base_url, || {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = load_config();
            })) {
                Ok(_) => unreachable!("load_config should fail fast for invalid broadcaster url"),
                Err(panic) => panic_message(panic),
            }
        })
    }

    fn broadcaster_redis_config_panic_message(setup: impl FnOnce()) -> String {
        with_isolated_config_env(None, || {
            setup();
            match std::panic::catch_unwind(load_broadcaster_redis_config) {
                Ok(_) => unreachable!("load_broadcaster_redis_config should fail fast"),
                Err(panic) => panic_message(panic),
            }
        })
    }

    fn load_test_registries() -> manifest::ManifestRegistries {
        let Ok(registries) = load_manifest_registries(&manifest_path()) else {
            unreachable!("expected checked-in simulator-manifest.toml to parse");
        };
        registries
    }

    #[test]
    fn resolve_chain_config_reads_ethereum_from_manifest() {
        let registries = load_test_registries();
        let Ok(chain) = resolve_chain_config(&registries, 1, None) else {
            unreachable!("expected ethereum manifest entry");
        };

        assert_eq!(chain.chain_profile.chain, Chain::Ethereum);
        assert_eq!(chain.chain_profile.token_max_days_since_last_trade, 42);
        assert_eq!(chain.tycho_url, "tycho-beta.propellerheads.xyz");
        assert_eq!(
            chain.bebop_url,
            "https://api.bebop.xyz/pmm/ethereum/v3/tokens"
        );
        assert_eq!(chain.hashflow_filename, "./hashflow_supported_tokens.csv");
        assert_eq!(chain.chain_profile.stream_initialization_timeout_secs, 25);
        assert_eq!(chain.chain_profile.chain_head_poll_interval_ms, 1000);
        assert_eq!(chain.chain_profile.chain_head_rpc_request_timeout_ms, 2000);
        assert_eq!(chain.chain_profile.chain_head_observation_max_age_secs, 15);
        assert_eq!(
            chain.chain_profile.tycho_initial_bootstrap_timeout_secs,
            900
        );
        assert_eq!(
            chain
                .chain_profile
                .tycho_head_mismatch_recovery_timeout_secs,
            60
        );
        assert_eq!(chain.chain_profile.recovery_max_buffered_native_blocks, 8);
        assert_eq!(chain.chain_profile.broadcaster_native_protocols().len(), 17);
        assert!(!chain
            .chain_profile
            .broadcaster_native_protocols()
            .contains(&ProtocolKind::UniswapV4Hooks));
        assert!(chain.chain_profile.broadcaster_vm_protocols().is_empty());
        assert_eq!(chain.chain_profile.broadcaster_rfq_protocols().len(), 13);
        assert_eq!(chain.chain_profile.broadcaster_only_rfq_protocols.len(), 9);
        assert!(!chain
            .chain_profile
            .native_protocols
            .contains(&ProtocolKind::UniswapV4));
        assert!(chain
            .chain_profile
            .native_protocols
            .contains(&ProtocolKind::Rocketpool));
        assert!(chain
            .chain_profile
            .rfq_protocols
            .contains(&ProtocolKind::Bebop));
        assert!(!chain
            .chain_profile
            .rfq_protocols
            .contains(&ProtocolKind::Liquorice));
        assert_eq!(
            chain.liquorice_url.as_deref(),
            Some("https://api.liquorice.tech/v1/solver/supported-tokens")
        );
        assert_eq!(chain.chain_profile.erc4626_pair_policies.len(), 3);
    }

    #[test]
    fn resolve_chain_config_reads_base_from_manifest() {
        let registries = load_test_registries();
        let Ok(chain) = resolve_chain_config(&registries, 8453, None) else {
            unreachable!("expected base manifest entry");
        };

        assert_eq!(chain.chain_profile.chain, Chain::Base);
        assert_eq!(chain.chain_profile.token_max_days_since_last_trade, 1);
        assert_eq!(chain.chain_profile.stream_initialization_timeout_secs, 10);
        assert_eq!(chain.chain_profile.chain_head_poll_interval_ms, 500);
        assert_eq!(chain.chain_profile.chain_head_rpc_request_timeout_ms, 2000);
        assert_eq!(chain.chain_profile.chain_head_observation_max_age_secs, 5);
        assert_eq!(
            chain.chain_profile.tycho_initial_bootstrap_timeout_secs,
            300
        );
        assert_eq!(
            chain
                .chain_profile
                .tycho_head_mismatch_recovery_timeout_secs,
            60
        );
        assert_eq!(chain.chain_profile.recovery_max_buffered_native_blocks, 512);
        assert_eq!(chain.tycho_url, "tycho-base-beta.propellerheads.xyz");
        assert!(chain
            .chain_profile
            .native_protocols
            .contains(&ProtocolKind::AerodromeSlipstreams));
        assert!(!chain
            .chain_profile
            .native_protocols
            .contains(&ProtocolKind::AerodromeV1));
        assert_eq!(
            chain.chain_profile.broadcaster_only_native_protocols,
            vec![
                ProtocolKind::AerodromeV1,
                ProtocolKind::SushiswapV2,
                ProtocolKind::AeroBasic,
                ProtocolKind::AeroCl,
                ProtocolKind::PancakeswapInfinityCl,
                ProtocolKind::LunarBase,
                ProtocolKind::EkuboV3
            ]
        );
        let mut broadcaster_native_protocols = chain.chain_profile.native_protocols.clone();
        broadcaster_native_protocols.extend(
            chain
                .chain_profile
                .broadcaster_only_native_protocols
                .iter()
                .copied(),
        );
        assert_eq!(
            chain.chain_profile.broadcaster_native_protocols(),
            broadcaster_native_protocols
        );
        assert!(chain.chain_profile.vm_protocols.is_empty());
        assert!(chain
            .chain_profile
            .rfq_protocols
            .contains(&ProtocolKind::Bebop));
        assert!(!chain
            .chain_profile
            .rfq_protocols
            .contains(&ProtocolKind::Liquorice));
        assert!(chain.liquorice_url.is_none());
        assert!(chain.chain_profile.erc4626_pair_policies.is_empty());
    }

    #[test]
    fn resolve_chain_config_prefers_hashflow_env_override() {
        let registries = load_test_registries();
        let Ok(chain) = resolve_chain_config(&registries, 8453, Some("/tmp/hashflow.csv".into()))
        else {
            unreachable!("expected base manifest entry");
        };

        assert_eq!(chain.hashflow_filename, "/tmp/hashflow.csv");
    }

    #[test]
    fn parse_manifest_rejects_duplicate_protocol_ids() {
        let manifest = r#"
[[protocols]]
id = "uniswap_v2"
backend = "native"

[[protocols]]
id = "uniswap_v2"
backend = "native"

[[route_policies]]
id = "default"

[[chains]]
chain_id = 1
stream_initialization_timeout_secs = 25
chain_head_poll_interval_ms = 1000
chain_head_rpc_request_timeout_ms = 2000
chain_head_observation_max_age_secs = 15
tycho_initial_bootstrap_timeout_secs = 900
tycho_head_mismatch_recovery_timeout_secs = 60
recovery_max_buffered_native_blocks = 8
token_max_days_since_last_trade = 1
tycho_url = "tycho"
bebop_url = "bebop"
hashflow_filename = "./hashflow.csv"
native_protocols = ["uniswap_v2"]
vm_protocols = []
rfq_protocols = []
route_policy = "default"
"#;

        let Err(err) = manifest::parse_manifest_registries(manifest) else {
            unreachable!("expected duplicate protocol ids to fail");
        };

        assert!(err.to_string().contains("duplicate protocol id"));
    }

    #[test]
    fn parse_manifest_validates_broadcaster_only_native_protocols() {
        let manifest_with = |broadcaster_only: &str| {
            format!(
                r#"
[[protocols]]
id = "uniswap_v2"
backend = "native"

[[protocols]]
id = "aerodrome_v1"
backend = "native"

[[protocols]]
id = "vm:curve"
backend = "vm"

[[route_policies]]
id = "default"

[[chains]]
chain_id = 8453
stream_initialization_timeout_secs = 10
chain_head_poll_interval_ms = 500
chain_head_rpc_request_timeout_ms = 2000
chain_head_observation_max_age_secs = 5
tycho_initial_bootstrap_timeout_secs = 300
tycho_head_mismatch_recovery_timeout_secs = 60
recovery_max_buffered_native_blocks = 64
token_max_days_since_last_trade = 1
tycho_url = "tycho"
bebop_url = "bebop"
hashflow_filename = "./hashflow.csv"
native_protocols = ["uniswap_v2"]
broadcaster_only_native_protocols = {broadcaster_only}
vm_protocols = []
rfq_protocols = []
route_policy = "default"
"#
            )
        };

        let registries = manifest::parse_manifest_registries(&manifest_with(r#"["aerodrome_v1"]"#))
            .unwrap_or_else(|error| unreachable!("valid broadcaster only protocols: {error:#}"));
        let chain = resolve_chain_config(&registries, 8453, None)
            .unwrap_or_else(|error| unreachable!("expected chain 8453: {error:#}"));
        assert_eq!(
            chain.chain_profile.native_protocols,
            vec![ProtocolKind::UniswapV2]
        );
        assert_eq!(
            chain.chain_profile.broadcaster_native_protocols(),
            vec![ProtocolKind::UniswapV2, ProtocolKind::AerodromeV1]
        );

        for (broadcaster_only, expected) in [
            (
                r#"["uniswap_v2"]"#,
                "in both native_protocols and broadcaster_only_native_protocols",
            ),
            (r#"["aerodrome_v1", "aerodrome_v1"]"#, "more than once"),
            (r#"["vm:curve"]"#, "manifest declares vm"),
            (r#"["aerodrome_slipstreams"]"#, "unknown protocol"),
            (
                r#"[" "]"#,
                "chains[8453].broadcaster_only_native_protocols must not be empty",
            ),
        ] {
            let error = manifest::parse_manifest_registries(&manifest_with(broadcaster_only))
                .err()
                .unwrap_or_else(|| unreachable!("{broadcaster_only} must be rejected"));
            assert!(
                format!("{error:#}").contains(expected),
                "{broadcaster_only}: {error:#}"
            );
        }
    }

    #[test]
    fn ethereum_hook_pools_require_broadcaster_only_native_subscription() -> anyhow::Result<()> {
        let manifest = fs::read_to_string(manifest_path())?;
        let unguarded = manifest.replacen(
            "native_protocols = [",
            "native_protocols = [\"uniswap_v4_hooks\",",
            1,
        );
        let error = manifest::parse_manifest_registries(&unguarded)
            .err()
            .ok_or_else(|| anyhow::anyhow!("unguarded hooks were accepted"))?;
        assert!(
            error
                .to_string()
                .contains("must stay in broadcaster_only_native_protocols"),
            "{error:#}"
        );
        Ok(())
    }

    #[test]
    fn broadcaster_protocol_extensions_validate_backend_overlap_and_chain() {
        let manifest =
            fs::read_to_string(manifest_path()).unwrap_or_else(|error| unreachable!("{error}"));
        for (from, to, expected) in [
            (
                "broadcaster_only_native_protocols = [",
                "broadcaster_only_native_protocols = [\"uniswap_v2\",",
                "in both native_protocols",
            ),
            (
                "broadcaster_only_native_protocols = [",
                "broadcaster_only_native_protocols = [\"rfq:bebop\",",
                "manifest declares rfq",
            ),
            (
                "broadcaster_only_rfq_protocols = [",
                "broadcaster_only_rfq_protocols = [\"rfq:hashflow\",",
                "in both rfq_protocols",
            ),
            ("chain_id = 1\n", "chain_id = 8453\n", "only on Ethereum"),
        ] {
            assert!(manifest.contains(from));
            let error = manifest::parse_manifest_registries(&manifest.replacen(from, to, 1))
                .err()
                .unwrap_or_else(|| unreachable!("expected invalid manifest"));
            assert!(format!("{error:#}").contains(expected), "{error:#}");
        }
    }

    #[test]
    fn parse_manifest_requires_stream_initialization_timeout() {
        let manifest = r#"
[[protocols]]
id = "uniswap_v2"
backend = "native"

[[route_policies]]
id = "default"

[[chains]]
chain_id = 1
recovery_max_buffered_native_blocks = 8
token_max_days_since_last_trade = 1
tycho_url = "tycho"
bebop_url = "bebop"
hashflow_filename = "./hashflow.csv"
native_protocols = ["uniswap_v2"]
vm_protocols = []
rfq_protocols = []
route_policy = "default"
"#;

        let error = manifest::parse_manifest_registries(manifest)
            .err()
            .unwrap_or_else(|| unreachable!("missing stream initialization timeout must fail"));

        assert!(format!("{error:#}").contains("stream_initialization_timeout_secs"));
    }

    #[test]
    fn parse_manifest_rejects_missing_or_invalid_chain_timing() {
        let manifest = fs::read_to_string(manifest_path())
            .unwrap_or_else(|_| unreachable!("expected checked-in manifest"));
        for field in [
            "stream_initialization_timeout_secs",
            "chain_head_poll_interval_ms",
            "chain_head_rpc_request_timeout_ms",
            "chain_head_observation_max_age_secs",
            "tycho_initial_bootstrap_timeout_secs",
            "tycho_head_mismatch_recovery_timeout_secs",
        ] {
            let line = manifest
                .lines()
                .find(|line| line.starts_with(field))
                .unwrap_or_else(|| unreachable!("manifest contains timing field"));
            let invalid = manifest.replacen(line, &format!("{field} = 0"), 1);
            let error = manifest::parse_manifest_registries(&invalid)
                .err()
                .unwrap_or_else(|| unreachable!("zero timing must fail"));
            assert!(format!("{error:#}").contains(field));

            let missing = manifest.replacen(line, "", 1);
            let error = manifest::parse_manifest_registries(&missing)
                .err()
                .unwrap_or_else(|| unreachable!("missing timing must fail"));
            assert!(format!("{error:#}").contains(field));
        }
        let invalid = manifest.replacen(
            "chain_head_observation_max_age_secs = 15",
            "chain_head_observation_max_age_secs = 1",
            1,
        );
        let error = manifest::parse_manifest_registries(&invalid)
            .err()
            .unwrap_or_else(|| unreachable!("observation would expire before the next poll"));
        assert!(format!("{error:#}").contains("observation maximum age"));
    }

    #[test]
    fn parse_manifest_rejects_zero_recovery_buffer_limit() {
        let manifest = fs::read_to_string(manifest_path())
            .unwrap_or_else(|_| unreachable!("expected checked-in manifest"));
        let manifest = manifest.replacen(
            "recovery_max_buffered_native_blocks = 8",
            "recovery_max_buffered_native_blocks = 0",
            1,
        );

        let error = manifest::parse_manifest_registries(&manifest)
            .err()
            .unwrap_or_else(|| unreachable!("zero recovery buffer limit must fail"));

        assert!(format!("{error:#}")
            .contains("chain 1 recovery_max_buffered_native_blocks must be greater than zero"));
    }

    #[test]
    fn parse_manifest_rejects_unknown_route_policy_references() {
        let manifest = r#"
[[protocols]]
id = "uniswap_v2"
backend = "native"

[[route_policies]]
id = "default"

[[chains]]
chain_id = 1
stream_initialization_timeout_secs = 25
chain_head_poll_interval_ms = 1000
chain_head_rpc_request_timeout_ms = 2000
chain_head_observation_max_age_secs = 15
tycho_initial_bootstrap_timeout_secs = 900
tycho_head_mismatch_recovery_timeout_secs = 60
recovery_max_buffered_native_blocks = 8
token_max_days_since_last_trade = 1
tycho_url = "tycho"
bebop_url = "bebop"
hashflow_filename = "./hashflow.csv"
native_protocols = ["uniswap_v2"]
vm_protocols = []
rfq_protocols = []
route_policy = "missing"
"#;

        let Err(err) = manifest::parse_manifest_registries(manifest) else {
            unreachable!("expected missing route-policy reference to fail");
        };

        assert!(err.to_string().contains("unknown route policy"));
    }

    #[test]
    fn parse_manifest_requires_liquorice_url_when_liquorice_enabled() {
        let manifest = r#"
[[protocols]]
id = "rfq:liquorice"
backend = "rfq"

[[route_policies]]
id = "default"

[[chains]]
chain_id = 1
stream_initialization_timeout_secs = 25
chain_head_poll_interval_ms = 1000
chain_head_rpc_request_timeout_ms = 2000
chain_head_observation_max_age_secs = 15
tycho_initial_bootstrap_timeout_secs = 900
tycho_head_mismatch_recovery_timeout_secs = 60
recovery_max_buffered_native_blocks = 8
token_max_days_since_last_trade = 1
tycho_url = "tycho"
bebop_url = "bebop"
hashflow_filename = "./hashflow.csv"
native_protocols = []
vm_protocols = []
rfq_protocols = ["rfq:liquorice"]
route_policy = "default"
"#;

        let Err(err) = manifest::parse_manifest_registries(manifest) else {
            unreachable!("expected missing Liquorice URL to fail");
        };

        assert!(err.to_string().contains("liquorice_url"));
    }

    #[test]
    fn parse_manifest_rejects_unsupported_chain_ids() {
        let manifest = r#"
[[protocols]]
id = "uniswap_v2"
backend = "native"

[[route_policies]]
id = "default"

[[chains]]
chain_id = 999999
stream_initialization_timeout_secs = 25
chain_head_poll_interval_ms = 1000
chain_head_rpc_request_timeout_ms = 2000
chain_head_observation_max_age_secs = 15
tycho_initial_bootstrap_timeout_secs = 900
tycho_head_mismatch_recovery_timeout_secs = 60
recovery_max_buffered_native_blocks = 8
token_max_days_since_last_trade = 1
tycho_url = "tycho"
bebop_url = "bebop"
hashflow_filename = "./hashflow.csv"
native_protocols = ["uniswap_v2"]
vm_protocols = []
rfq_protocols = []
route_policy = "default"
"#;

        let Err(err) = manifest::parse_manifest_registries(manifest) else {
            unreachable!("expected unsupported chain id to fail");
        };

        assert!(err
            .to_string()
            .contains("not supported by the current runtime"));
    }

    #[test]
    fn parse_manifest_rejects_erc4626_pairs_without_enabled_directions() {
        let manifest = r#"
[[protocols]]
id = "erc4626"
backend = "native"

[[route_policies]]
id = "default"

[[route_policies.erc4626_pairs]]
asset = "0xdC035D45d973E3EC169d2276DDab16f1e407384F"
share = "0xa3931d71877c0e7a3148cb7eb4463524fec27fbd"
allow_asset_to_share = false
allow_share_to_asset = false

[[chains]]
chain_id = 1
stream_initialization_timeout_secs = 25
chain_head_poll_interval_ms = 1000
chain_head_rpc_request_timeout_ms = 2000
chain_head_observation_max_age_secs = 15
tycho_initial_bootstrap_timeout_secs = 900
tycho_head_mismatch_recovery_timeout_secs = 60
recovery_max_buffered_native_blocks = 8
token_max_days_since_last_trade = 1
tycho_url = "tycho"
bebop_url = "bebop"
hashflow_filename = "./hashflow.csv"
native_protocols = ["erc4626"]
vm_protocols = []
rfq_protocols = []
route_policy = "default"
"#;

        let Err(err) = manifest::parse_manifest_registries(manifest) else {
            unreachable!("expected invalid ERC4626 pair to fail");
        };

        assert!(err.to_string().contains("no enabled directions"));
    }

    #[test]
    fn parse_manifest_stores_trimmed_registry_values() {
        let manifest = r#"
[[protocols]]
id = " uniswap_v2 "
backend = "native"

[[protocols]]
id = " rfq:bebop "
backend = "rfq"

[[route_policies]]
id = " default "

[[chains]]
chain_id = 1
stream_initialization_timeout_secs = 25
chain_head_poll_interval_ms = 1000
chain_head_rpc_request_timeout_ms = 2000
chain_head_observation_max_age_secs = 15
tycho_initial_bootstrap_timeout_secs = 900
tycho_head_mismatch_recovery_timeout_secs = 60
recovery_max_buffered_native_blocks = 8
token_max_days_since_last_trade = 1
tycho_url = " tycho "
bebop_url = " https://api.bebop.xyz/pmm/ethereum/v3/tokens "
hashflow_filename = " ./hashflow.csv "
native_protocols = [" uniswap_v2 "]
vm_protocols = []
rfq_protocols = [" rfq:bebop "]
route_policy = " default "
"#;

        let Ok(registries) = manifest::parse_manifest_registries(manifest) else {
            unreachable!("expected manifest with padded strings to parse");
        };
        let Ok(chain) = resolve_chain_config(&registries, 1, None) else {
            unreachable!("expected ethereum manifest entry");
        };

        assert_eq!(chain.tycho_url, "tycho");
        assert_eq!(
            chain.bebop_url,
            "https://api.bebop.xyz/pmm/ethereum/v3/tokens"
        );
        assert_eq!(chain.hashflow_filename, "./hashflow.csv");
        assert_eq!(
            chain.chain_profile.native_protocols,
            vec![ProtocolKind::UniswapV2]
        );
        assert!(chain.chain_profile.vm_protocols.is_empty());
        assert_eq!(chain.chain_profile.rfq_protocols, vec![ProtocolKind::Bebop]);
    }

    #[test]
    fn rfq_effectively_enabled_requires_flag_and_protocols() {
        let registries = load_test_registries();
        let ethereum = resolve_chain_config(&registries, 1, None)
            .unwrap_or_else(|_| unreachable!("expected ethereum manifest entry"))
            .chain_profile;
        let base = resolve_chain_config(&registries, 8453, None)
            .unwrap_or_else(|_| unreachable!("expected base manifest entry"))
            .chain_profile;

        assert!(rfq_effectively_enabled(true, &ethereum));
        assert!(!rfq_effectively_enabled(false, &ethereum));
        assert!(rfq_effectively_enabled(true, &base));
        assert!(!rfq_effectively_enabled(false, &base));
    }

    #[test]
    fn load_rfq_credentials_skips_env_when_disabled() {
        let (bebop_key, hashflow_user, hashflow_key, liquorice_user, liquorice_key) =
            load_rfq_credentials(false, &[]);

        assert!(bebop_key.is_empty());
        assert!(hashflow_user.is_empty());
        assert!(hashflow_key.is_empty());
        assert!(liquorice_user.is_empty());
        assert!(liquorice_key.is_empty());
    }

    #[test]
    fn load_config_accepts_rfq_without_provider_credentials() {
        for chain_id in ["1", "8453"] {
            let config = with_isolated_config_env(Some("http://127.0.0.1:3001"), || {
                clear_rfq_credential_env();
                std::env::set_var("CHAIN_ID", chain_id);
                std::env::set_var("ENABLE_RFQ_POOLS", "true");
                load_config()
            });
            assert!(config.enable_rfq_pools);
            assert!(!config.chain_profile.rfq_protocols.is_empty());
        }
    }

    #[test]
    fn load_config_ignores_broadcaster_tvl_settings() {
        let config = with_isolated_config_env(Some("http://127.0.0.1:3001"), || {
            std::env::set_var("TVL_THRESHOLD", "not-a-number");
            std::env::set_var("TVL_KEEP_RATIO", "not-a-number");
            load_config()
        });

        assert_eq!(config.chain_profile.chain, Chain::Ethereum);
    }

    #[test]
    fn load_broadcaster_config_rejects_invalid_tvl_settings() {
        let message = with_isolated_config_env(None, || {
            std::env::set_var("TVL_THRESHOLD", "0");
            match std::panic::catch_unwind(load_broadcaster_config) {
                Ok(_) => unreachable!("broadcaster config should validate TVL thresholds"),
                Err(panic) => panic_message(panic),
            }
        });

        assert!(message.contains("TVL_THRESHOLD"));
    }

    #[test]
    fn load_broadcaster_config_requires_bebop_credentials_when_effective() {
        let message = with_isolated_config_env(None, || {
            clear_rfq_credential_env();
            std::env::set_var("ENABLE_RFQ_POOLS", "true");
            std::env::set_var("HASHFLOW_USER", "hashflow-user");
            std::env::set_var("HASHFLOW_KEY", "hashflow-key");
            match std::panic::catch_unwind(load_broadcaster_config) {
                Ok(_) => unreachable!("broadcaster config should require Bebop credentials"),
                Err(panic) => panic_message(panic),
            }
        });

        assert!(message.contains("BEBOP_KEY"));
    }

    #[test]
    fn ethereum_broadcaster_requires_hashflow_credentials() {
        with_isolated_config_env(None, || {
            clear_rfq_credential_env();
            std::env::set_var("ENABLE_RFQ_POOLS", "true");
            std::env::set_var("BEBOP_KEY", "bebop-key");
            std::env::set_var("NATIVE_API_KEY", "native-key");
            std::env::set_var("METRIC_API_KEY", "metric-key");
            for key in ["HASHFLOW_USER", "HASHFLOW_KEY"] {
                let Err(error) = std::panic::catch_unwind(load_broadcaster_config) else {
                    unreachable!("enabled Hashflow must require credentials");
                };
                assert!(panic_message(error).contains(key));
                std::env::set_var(key, "hashflow-fixture");
            }
            let config = load_broadcaster_config();
            assert_eq!(config.hashflow_user, "hashflow-fixture");
            assert_eq!(config.hashflow_key, "hashflow-fixture");
        });
    }

    #[test]
    fn load_broadcaster_config_accepts_empty_provider_credentials_when_rfq_disabled() {
        let config = with_isolated_config_env(None, || {
            clear_rfq_credential_env();
            std::env::set_var("ENABLE_RFQ_POOLS", "false");
            load_broadcaster_config()
        });

        assert!(!config.enable_rfq_pools);
        assert!(config.bebop_key.is_empty());
        assert!(config.hashflow_user.is_empty());
        assert!(config.hashflow_key.is_empty());
        assert!(config.liquorice_user.is_empty());
        assert!(config.liquorice_key.is_empty());
    }

    #[test]
    fn load_broadcaster_config_carries_enabled_rfq_provider_config() {
        let config = with_isolated_config_env(None, || {
            clear_rfq_credential_env();
            std::env::set_var("ENABLE_RFQ_POOLS", "true");
            std::env::set_var("BEBOP_KEY", "bebop-key");
            std::env::set_var("HASHFLOW_USER", "hashflow-user");
            std::env::set_var("HASHFLOW_KEY", "hashflow-key");
            std::env::set_var("NATIVE_API_KEY", "native-key");
            std::env::set_var("METRIC_API_KEY", "metric-key");
            load_broadcaster_config()
        });

        assert!(rfq_effectively_enabled(
            config.enable_rfq_pools,
            &config.chain_profile
        ));
        assert_eq!(
            config.bebop_url,
            "https://api.bebop.xyz/pmm/ethereum/v3/tokens"
        );
        assert_eq!(config.hashflow_filename, "./hashflow_supported_tokens.csv");
        assert_eq!(
            config.liquorice_url.as_deref(),
            Some("https://api.liquorice.tech/v1/solver/supported-tokens")
        );
        assert_eq!(config.bebop_key, "bebop-key");
        assert_eq!(config.chain_profile.broadcaster_rfq_protocols().len(), 12);
        assert!(!config
            .chain_profile
            .broadcaster_rfq_protocols()
            .contains(&ProtocolKind::TitanMetric));
        assert_eq!(config.hashflow_user, "hashflow-user");
        assert_eq!(config.hashflow_key, "hashflow-key");
        assert!(config.liquorice_user.is_empty());
        assert!(config.liquorice_key.is_empty());
    }

    #[test]
    fn ethereum_writer_selects_direct_quotes_and_titan_metric_before_loading_keys() {
        let config = with_isolated_config_env(None, || {
            clear_rfq_credential_env();
            std::env::set_var("ENABLE_RFQ_POOLS", "true");
            std::env::set_var(
                "BROADCASTER_RFQ_PROTOCOLS",
                "rfq:native, rfq:bebop,pricelevelstream:metric",
            );
            std::env::set_var("NATIVE_API_KEY", "native-key");
            std::env::set_var("BEBOP_KEY", "bebop-key");
            load_broadcaster_config()
        });
        assert_eq!(
            config.chain_profile.broadcaster_rfq_protocols(),
            [
                ProtocolKind::Bebop,
                ProtocolKind::NativeRfq,
                ProtocolKind::TitanMetric
            ]
        );
        assert!(config.metric_key.is_empty() && config.hashflow_key.is_empty());
        assert_eq!(config.native_key, "native-key");
        assert_eq!(config.bebop_key, "bebop-key");
        for kind in [
            ProtocolKind::Etherfi,
            ProtocolKind::LidoV4,
            ProtocolKind::Rocketpool,
            ProtocolKind::AeroBasic,
        ] {
            assert!(config
                .chain_profile
                .broadcaster_native_protocols()
                .contains(&kind));
        }
    }

    #[test]
    fn writer_rejects_invalid_book_selection() {
        for choice in [
            "",
            "rfq:unknown",
            "rfq:bebop,rfq:bebop",
            "rfq:metric,pricelevelstream:metric",
            "uniswap_v2",
        ] {
            let mut profile =
                with_isolated_config_env(None, || load_broadcaster_config().chain_profile);
            assert!(
                super::select_broadcaster_books(&mut profile, Some(choice)).is_err(),
                "{choice}"
            );
        }
        let mut base = with_isolated_config_env(None, || {
            std::env::set_var("CHAIN_ID", "8453");
            load_broadcaster_config().chain_profile
        });
        assert!(
            super::select_broadcaster_books(&mut base, Some("pricelevelstream:metric")).is_err()
        );
    }

    #[test]
    fn base_broadcaster_requires_native_and_metric_keys_only_when_enabled() {
        with_isolated_config_env(None, || {
            std::env::set_var("CHAIN_ID", "8453");
            let disabled = load_broadcaster_config();
            assert!(disabled.native_key.is_empty() && disabled.metric_key.is_empty());
            std::env::set_var("ENABLE_RFQ_POOLS", "true");
            std::env::set_var("BEBOP_KEY", "fixture-bebop");
            for key in ["NATIVE_API_KEY", "METRIC_API_KEY"] {
                let result = std::panic::catch_unwind(load_broadcaster_config);
                assert!(result.is_err());
                if let Err(error) = result {
                    assert!(panic_message(error).contains(key));
                }
                std::env::set_var(key, "  fixture-key  ");
            }
            let enabled = load_broadcaster_config();
            assert_eq!(enabled.native_key, "fixture-key");
            assert_eq!(enabled.metric_key, "fixture-key");
            assert_eq!(enabled.rfq_min_tvl_usd, 100.0);
            for value in ["NaN", "inf", "-1"] {
                std::env::set_var("RFQ_MIN_TVL_USD", value);
                assert!(std::panic::catch_unwind(load_broadcaster_config).is_err());
            }
        });
    }

    #[test]
    fn load_broadcaster_config_prefers_hashflow_env_override() {
        let config = with_isolated_config_env(None, || {
            clear_rfq_credential_env();
            std::env::set_var(
                "HASHFLOW_FILENAME_CSV",
                "/app/hashflow_supported_tokens.csv",
            );
            load_broadcaster_config()
        });

        assert_eq!(
            config.hashflow_filename,
            "/app/hashflow_supported_tokens.csv"
        );
    }

    #[test]
    fn try_load_rfq_credentials_only_requires_enabled_providers() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_rfq_credential_env();
        std::env::set_var("HASHFLOW_USER", "hashflow-user");
        std::env::set_var("HASHFLOW_KEY", "hashflow-key");

        let Ok((bebop_key, hashflow_user, hashflow_key, liquorice_user, liquorice_key)) =
            try_load_rfq_credentials(true, &[ProtocolKind::Hashflow])
        else {
            unreachable!("expected hashflow-only credentials to load");
        };

        assert!(bebop_key.is_empty());
        assert_eq!(hashflow_user, "hashflow-user");
        assert_eq!(hashflow_key, "hashflow-key");
        assert!(liquorice_user.is_empty());
        assert!(liquorice_key.is_empty());

        clear_rfq_credential_env();
    }

    #[test]
    fn try_load_rfq_credentials_requires_liquorice_when_enabled() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_rfq_credential_env();

        let Err(err) = try_load_rfq_credentials(true, &[ProtocolKind::Liquorice]) else {
            unreachable!("expected missing Liquorice credentials to fail");
        };

        assert!(err.contains("LIQUORICE_USER"));
    }

    #[test]
    fn try_load_rfq_credentials_rejects_blank_enabled_provider_credentials() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_rfq_credential_env();
        std::env::set_var("HASHFLOW_USER", "  ");
        std::env::set_var("HASHFLOW_KEY", "hashflow-key");

        let Err(err) = try_load_rfq_credentials(true, &[ProtocolKind::Hashflow]) else {
            unreachable!("expected blank Hashflow user to fail");
        };

        assert!(err.contains("HASHFLOW_USER must not be empty"));
        clear_rfq_credential_env();
    }

    #[test]
    fn load_slippage_config_uses_defaults_when_env_missing() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_slippage_env();

        let config = load_slippage_config();

        assert_eq!(config, SlippageConfig::default());
    }

    #[test]
    fn load_slippage_config_reads_env_overrides() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_slippage_env();
        std::env::set_var("MIN_DYNAMIC_SLIPPAGE_BPS", "3");
        std::env::set_var("MAX_DYNAMIC_SLIPPAGE_BPS", "250");
        std::env::set_var("UTILIZATION_COEFFICIENT_BPS", "75");
        std::env::set_var("SENSITIVITY_COEFFICIENT_BPS", "3000");
        std::env::set_var("SOFT_LADDER_UTILIZATION_CAP_BPS", "4200");
        std::env::set_var("CUMULATIVE_DEGRADATION_COEFFICIENT_BPS", "333");
        std::env::set_var("SATURATION_RAMP_START_SLIPPAGE_BPS", "55");

        let config = load_slippage_config();

        assert_eq!(
            config,
            SlippageConfig {
                min_dynamic_slippage_bps: 3,
                max_dynamic_slippage_bps: 250,
                utilization_coefficient_bps: 75,
                sensitivity_coefficient_bps: 3000,
                soft_ladder_utilization_cap_bps: 4200,
                cumulative_degradation_coefficient_bps: 333,
                saturation_ramp_start_slippage_bps: 55,
            }
        );

        clear_slippage_env();
    }

    #[test]
    fn load_broadcaster_tuning_uses_current_defaults() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_broadcaster_tuning_env();

        let tuning = load_broadcaster_tuning();

        assert_eq!(tuning.snapshot_max_payload_bytes, 8_388_608);
        assert_eq!(tuning.heartbeat_interval_secs, 5);
        assert_eq!(tuning.token_min_quality, 0);
        assert_eq!(tuning.snapshot_session_ttl_secs, 300);
    }

    #[test]
    fn load_broadcaster_tuning_accepts_snapshot_envelope_ceiling() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_broadcaster_tuning_env();
        std::env::set_var(
            "BROADCASTER_SNAPSHOT_MAX_PAYLOAD_BYTES",
            BROADCASTER_SNAPSHOT_ENVELOPE_MAX_BYTES.to_string(),
        );

        let tuning = load_broadcaster_tuning();

        assert_eq!(
            tuning.snapshot_max_payload_bytes,
            BROADCASTER_SNAPSHOT_ENVELOPE_MAX_BYTES
        );
        clear_broadcaster_tuning_env();
    }

    #[test]
    fn load_broadcaster_tuning_accepts_snapshot_limit_below_ceiling() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_broadcaster_tuning_env();
        std::env::set_var(
            "BROADCASTER_SNAPSHOT_MAX_PAYLOAD_BYTES",
            (BROADCASTER_SNAPSHOT_ENVELOPE_MAX_BYTES - 1).to_string(),
        );

        let tuning = load_broadcaster_tuning();

        assert_eq!(
            tuning.snapshot_max_payload_bytes,
            BROADCASTER_SNAPSHOT_ENVELOPE_MAX_BYTES - 1
        );
        clear_broadcaster_tuning_env();
    }

    #[test]
    fn load_broadcaster_tuning_rejects_snapshot_limit_above_ceiling() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_broadcaster_tuning_env();
        std::env::set_var(
            "BROADCASTER_SNAPSHOT_MAX_PAYLOAD_BYTES",
            (BROADCASTER_SNAPSHOT_ENVELOPE_MAX_BYTES + 1).to_string(),
        );

        let message = match std::panic::catch_unwind(load_broadcaster_tuning) {
            Ok(_) => unreachable!("snapshot limit above the ceiling must fail"),
            Err(panic) => panic_message(panic),
        };

        assert!(message.contains("BROADCASTER_SNAPSHOT_MAX_PAYLOAD_BYTES must be <= 8388608 bytes"));
        clear_broadcaster_tuning_env();
    }

    #[test]
    fn load_broadcaster_tuning_reads_env_overrides() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_broadcaster_tuning_env();
        std::env::set_var("BROADCASTER_SNAPSHOT_MAX_PAYLOAD_BYTES", "64");
        std::env::set_var("BROADCASTER_HEARTBEAT_INTERVAL_SECS", "9");
        std::env::set_var("BROADCASTER_TOKEN_MIN_QUALITY", "7");
        std::env::set_var("BROADCASTER_SNAPSHOT_SESSION_TTL_SECS", "45");

        let tuning = load_broadcaster_tuning();

        assert_eq!(tuning.snapshot_max_payload_bytes, 64);
        assert_eq!(tuning.heartbeat_interval_secs, 9);
        assert_eq!(tuning.token_min_quality, 7);
        assert_eq!(tuning.snapshot_session_ttl_secs, 45);

        clear_broadcaster_tuning_env();
    }

    #[test]
    fn load_broadcaster_tuning_rejects_negative_token_min_quality() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_broadcaster_tuning_env();
        std::env::set_var("BROADCASTER_TOKEN_MIN_QUALITY", "-1");

        let message = match std::panic::catch_unwind(load_broadcaster_tuning) {
            Ok(_) => unreachable!("load_broadcaster_tuning should reject negative token quality"),
            Err(panic) => panic_message(panic),
        };

        assert!(message.contains("BROADCASTER_TOKEN_MIN_QUALITY must be >= 0"));

        clear_broadcaster_tuning_env();
    }

    #[test]
    fn load_broadcaster_tuning_rejects_zero_snapshot_session_ttl() {
        let _guard = ENV_MUTEX
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_broadcaster_tuning_env();
        std::env::set_var("BROADCASTER_SNAPSHOT_SESSION_TTL_SECS", "0");

        let message = match std::panic::catch_unwind(load_broadcaster_tuning) {
            Ok(_) => unreachable!("load_broadcaster_tuning should reject zero session ttl"),
            Err(panic) => panic_message(panic),
        };

        assert!(message.contains("BROADCASTER_SNAPSHOT_SESSION_TTL_SECS must be > 0"));

        clear_broadcaster_tuning_env();
    }

    #[test]
    fn load_broadcaster_redis_config_reads_required_values_with_defaults() {
        let config = with_isolated_config_env(None, || {
            set_required_broadcaster_redis_env();
            load_broadcaster_redis_config()
        });

        assert_eq!(config.redis_url, "redis://127.0.0.1:6379/0");
        assert_eq!(config.stream_key, "dsolver:broadcaster:test:8453:events");
        assert_eq!(config.block_ms, 5_000);
        assert_eq!(config.read_count, 128);
        assert_eq!(config.append_retry_window_ms, 5_000);
        assert_eq!(config.maxlen, Some(5_000));
    }

    #[test]
    fn load_broadcaster_redis_config_reads_overrides() {
        let config = with_isolated_config_env(None, || {
            set_required_broadcaster_redis_env();
            std::env::set_var("BROADCASTER_REDIS_BLOCK_MS", "2500");
            std::env::set_var("BROADCASTER_REDIS_READ_COUNT", "64");
            std::env::set_var("BROADCASTER_REDIS_APPEND_RETRY_WINDOW_MS", "7000");
            std::env::set_var("BROADCASTER_REDIS_MAXLEN", "4096");
            load_broadcaster_redis_config()
        });

        assert_eq!(config.block_ms, 2_500);
        assert_eq!(config.read_count, 64);
        assert_eq!(config.append_retry_window_ms, 7_000);
        assert_eq!(config.maxlen, Some(4_096));
    }

    #[test]
    fn load_broadcaster_redis_config_accepts_rediss_urls() {
        let config = with_isolated_config_env(None, || {
            set_required_broadcaster_redis_env();
            std::env::set_var("BROADCASTER_REDIS_URL", "rediss://redis.internal:6380/0");
            load_broadcaster_redis_config()
        });

        assert_eq!(config.redis_url, "rediss://redis.internal:6380/0");
    }

    #[test]
    fn load_broadcaster_redis_config_reads_dotenv() {
        let config = with_isolated_config_env(None, || {
            fs::write(
                ".env",
                [
                    "BROADCASTER_REDIS_URL=redis://redis.internal:6380/0",
                    "BROADCASTER_REDIS_STREAM_KEY=dsolver:broadcaster:test:8453:events",
                    "BROADCASTER_REDIS_READ_COUNT=256",
                ]
                .join("\n"),
            )
            .unwrap_or_else(|_| unreachable!("expected isolated .env write to succeed"));

            load_broadcaster_redis_config()
        });

        assert_eq!(config.redis_url, "redis://redis.internal:6380/0");
        assert_eq!(config.stream_key, "dsolver:broadcaster:test:8453:events");
        assert_eq!(config.block_ms, 5_000);
        assert_eq!(config.read_count, 256);
        assert_eq!(config.append_retry_window_ms, 5_000);
        assert_eq!(config.maxlen, Some(5_000));
    }

    #[test]
    fn load_broadcaster_redis_config_rejects_invalid_values() {
        for case in [
            RedisConfigFailureCase {
                name: "missing url",
                setup: missing_broadcaster_redis_url,
                expected: "BROADCASTER_REDIS_URL must be set",
            },
            RedisConfigFailureCase {
                name: "invalid scheme",
                setup: invalid_broadcaster_redis_scheme,
                expected: "BROADCASTER_REDIS_URL must start with redis:// or rediss://",
            },
            RedisConfigFailureCase {
                name: "missing host",
                setup: missing_broadcaster_redis_host,
                expected: "BROADCASTER_REDIS_URL must include a host",
            },
            RedisConfigFailureCase {
                name: "empty host",
                setup: empty_broadcaster_redis_host,
                expected: "BROADCASTER_REDIS_URL must include a host",
            },
            RedisConfigFailureCase {
                name: "invalid port",
                setup: invalid_broadcaster_redis_port,
                expected: "BROADCASTER_REDIS_URL port must be a valid u16",
            },
            RedisConfigFailureCase {
                name: "zero maxlen",
                setup: zero_broadcaster_redis_maxlen,
                expected: "BROADCASTER_REDIS_MAXLEN must be > 0",
            },
        ] {
            let message = broadcaster_redis_config_panic_message(case.setup);
            assert!(
                message.contains(case.expected),
                "{}: expected `{}` in `{}`",
                case.name,
                case.expected,
                message
            );
        }
    }

    #[test]
    fn load_config_fails_fast_when_tycho_broadcaster_url_missing() {
        let message = load_config_panic_message(None);

        assert!(message.contains("TYCHO_BROADCASTER_URL must be set"));
    }

    #[test]
    fn load_config_fails_fast_when_tycho_broadcaster_url_blank() {
        let message = load_config_panic_message(Some("   "));

        assert!(message.contains("TYCHO_BROADCASTER_URL must not be empty"));
    }

    #[test]
    fn load_config_uses_token_snapshot_timeout_default() {
        let config = with_isolated_config_env(Some("http://127.0.0.1:3001"), load_config);

        assert_eq!(config.token_snapshot_timeout_ms, 125_000);
    }

    #[test]
    fn load_config_reads_token_snapshot_timeout_override() {
        let config = with_isolated_config_env(Some("http://127.0.0.1:3001"), || {
            std::env::set_var("TOKEN_SNAPSHOT_TIMEOUT_MS", "60000");
            load_config()
        });

        assert_eq!(config.token_snapshot_timeout_ms, 60_000);
    }

    #[test]
    fn load_config_rejects_zero_token_snapshot_timeout() {
        let message = with_isolated_config_env(Some("http://127.0.0.1:3001"), || {
            std::env::set_var("TOKEN_SNAPSHOT_TIMEOUT_MS", "0");
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = load_config();
            })) {
                Ok(_) => unreachable!("load_config should reject zero snapshot timeout"),
                Err(panic) => panic_message(panic),
            }
        });

        assert!(message.contains("TOKEN_SNAPSHOT_TIMEOUT_MS must be > 0"));
    }

    #[test]
    fn state_history_disabled_reads_nothing() {
        let config = with_isolated_state_history_env(|| {
            for key in STATE_HISTORY_ENV_KEYS
                .iter()
                .copied()
                .filter(|key| *key != "STATE_HISTORY_ENABLED")
            {
                std::env::set_var(key, "garbage");
            }

            load_state_history_config()
        });

        assert!(config.is_none());
    }

    #[test]
    fn state_history_enabled_requires_database_url_bucket_interval() {
        let messages = with_isolated_state_history_env(|| {
            [
                "STATE_HISTORY_DATABASE_URL",
                "STATE_HISTORY_S3_BUCKET",
                "STATE_HISTORY_CHECKPOINT_BLOCK_INTERVAL",
            ]
            .map(|missing| {
                set_required_state_history_env();
                std::env::remove_var(missing);
                match std::panic::catch_unwind(load_state_history_config) {
                    Ok(_) => unreachable!("enabled state history should require {missing}"),
                    Err(panic) => panic_message(panic),
                }
            })
        });

        for (message, key) in messages.into_iter().zip([
            "STATE_HISTORY_DATABASE_URL",
            "STATE_HISTORY_S3_BUCKET",
            "STATE_HISTORY_CHECKPOINT_BLOCK_INTERVAL",
        ]) {
            assert!(message.contains(key), "expected {key} in `{message}`");
        }
    }

    #[test]
    fn state_history_rejects_zero_checkpoint_block_interval() {
        let message = with_isolated_state_history_env(|| {
            set_required_state_history_env();
            std::env::set_var("STATE_HISTORY_CHECKPOINT_BLOCK_INTERVAL", "0");
            match std::panic::catch_unwind(load_state_history_config) {
                Ok(_) => unreachable!("checkpoint block interval must be positive"),
                Err(panic) => panic_message(panic),
            }
        });

        assert!(message.contains("STATE_HISTORY_CHECKPOINT_BLOCK_INTERVAL must be > 0"));
    }

    #[test]
    fn state_history_rejects_zero_checkpoint_poll_interval() {
        let message = with_isolated_state_history_env(|| {
            set_required_state_history_env();
            std::env::set_var("STATE_HISTORY_CHECKPOINT_POLL_INTERVAL_SECS", "0");
            match std::panic::catch_unwind(load_state_history_config) {
                Ok(_) => unreachable!("checkpoint poll interval must be positive"),
                Err(panic) => panic_message(panic),
            }
        });

        assert!(message.contains("STATE_HISTORY_CHECKPOINT_POLL_INTERVAL_SECS must be > 0"));
    }

    #[test]
    fn state_history_rejects_zero_queue_capacity() {
        let message = with_isolated_state_history_env(|| {
            set_required_state_history_env();
            std::env::set_var("STATE_HISTORY_QUEUE_CAPACITY", "0");
            match std::panic::catch_unwind(load_state_history_config) {
                Ok(_) => unreachable!("state history queue capacity must be positive"),
                Err(panic) => panic_message(panic),
            }
        });

        assert!(message.contains("STATE_HISTORY_QUEUE_CAPACITY must be > 0"));
    }

    #[test]
    fn state_history_rejects_zero_write_retry_window() {
        let message = with_isolated_state_history_env(|| {
            set_required_state_history_env();
            std::env::set_var("STATE_HISTORY_WRITE_RETRY_WINDOW_MS", "0");
            match std::panic::catch_unwind(load_state_history_config) {
                Ok(_) => unreachable!("state history write retry window must be positive"),
                Err(panic) => panic_message(panic),
            }
        });

        assert!(message.contains("STATE_HISTORY_WRITE_RETRY_WINDOW_MS must be > 0"));
    }

    #[test]
    fn state_history_defaults() {
        let (defaults, trimmed_prefix) = with_isolated_state_history_env(|| {
            set_required_state_history_env();
            let defaults = load_state_history_config()
                .unwrap_or_else(|| unreachable!("state history should be enabled"));
            std::env::set_var("STATE_HISTORY_S3_PREFIX", "foo/");
            let trimmed_prefix = load_state_history_config()
                .unwrap_or_else(|| unreachable!("state history should be enabled"))
                .s3_prefix;
            (defaults, trimmed_prefix)
        });

        assert_eq!(defaults.s3_prefix, "state-history");
        assert_eq!(trimmed_prefix, "foo");
        assert_eq!(defaults.s3_region, "eu-central-1");
        assert_eq!(defaults.s3_endpoint_url, None);
        assert!(!defaults.s3_force_path_style);
        assert_eq!(defaults.checkpoint_poll_interval, Duration::from_secs(30));
        assert_eq!(defaults.queue_capacity, 8_192);
        assert_eq!(defaults.retry_window, Duration::from_millis(30_000));
    }
}
