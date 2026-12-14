use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use serde_json::value::RawValue;
use thiserror::Error;
use tycho_simulation::{
    evm::{
        decoder::TychoStreamDecoder,
        engine_db::tycho_db::PreCachedDB,
        protocol::{
            aero_basic::state::AeroBasicState,
            aerodrome_slipstreams::state::AerodromeSlipstreamsState,
            aerodrome_v1::state::AerodromeV1State,
            balancer_v3::BalancerV3State,
            biconomy::state::BiconomyState,
            ekubo::state::EkuboState,
            ekubo_v3::{filter_fn as ekubo_v3_extension_filter, state::EkuboV3State},
            erc4626::state::ERC4626State,
            etherfi::state::EtherfiState,
            filters::{
                balancer_v2_pool_filter, erc4626_filter, fluid_v1_paused_pools_filter,
                liquidityparty_killed_pools_filter,
            },
            fluid::FluidV1,
            lido_v4::state::LidoV4State,
            lunarbase::state::LunarBaseState,
            pancakeswap_infinity_bin::state::PancakeswapInfinityBinState,
            pancakeswap_v2::state::PancakeswapV2State,
            ring_swap_v2::state::RingSwapV2State,
            rocketpool::state::RocketpoolState,
            sky::state::SkyState,
            uniswap_v2::state::UniswapV2State,
            uniswap_v3::state::UniswapV3State,
            uniswap_v4::hooks::hook_handler_creator::initialize_hook_handlers,
            uniswap_v4::state::UniswapV4State,
            vm::state::EVMPoolState,
        },
    },
    protocol::models::Update,
    tycho_client::feed::{BlockHeader, FeedMessage},
    tycho_common::{
        models::{token::Token, Chain},
        Bytes,
    },
};

use simulator_core::broadcaster::{
    BroadcasterProtocolMessage, BroadcasterSnapshotChunk, BroadcasterSnapshotPartition,
    BroadcasterTokenDto, BroadcasterUpdateMessage, ProtocolHeadUpdate,
};

use simulator_core::broadcaster::{
    parse_selected_snapshot_payloads, parse_selected_update, RawSnapshotReassembly,
    SnapshotPayloadsError,
};
use simulator_core::models::protocol::ProtocolKind;

use crate::payload::{live_partition_update, snapshot_partition_update};
use crate::{DecodedReplay, ReplayBackend};

pub type TokenMap = HashMap<Bytes, Token>;

pub const RETAINED_DELTA_FORMAT_VERSION_V1: i16 = 1;
pub const RETAINED_DELTA_FORMAT_VERSION_V2: i16 = 2;
pub const RETAINED_TOKEN_QUALITY_V1: u32 = 0;

const RETAINED_NATIVE_PROTOCOLS_V1: &[ProtocolKind] = &[
    ProtocolKind::AerodromeSlipstreams,
    ProtocolKind::AerodromeV1,
    ProtocolKind::EkuboV2,
    ProtocolKind::EkuboV3,
    ProtocolKind::ERC4626,
    ProtocolKind::FluidV1,
    ProtocolKind::PancakeswapV2,
    ProtocolKind::PancakeswapV3,
    ProtocolKind::Rocketpool,
    ProtocolKind::SushiswapV2,
    ProtocolKind::UniswapV2,
    ProtocolKind::UniswapV3,
    ProtocolKind::UniswapV4,
];
const RETAINED_VM_PROTOCOLS_V1: &[ProtocolKind] = &[
    ProtocolKind::BalancerV2,
    ProtocolKind::Curve,
    ProtocolKind::MaverickV2,
];
const RETAINED_RFQ_PROTOCOLS_V1: &[ProtocolKind] = &[
    ProtocolKind::Bebop,
    ProtocolKind::Hashflow,
    ProtocolKind::Liquorice,
];

#[derive(Debug, Clone)]
pub struct DecoderConfig {
    chain: Option<Chain>,
    min_token_quality: u32,
    protocols: BTreeMap<ReplayBackend, Vec<ProtocolKind>>,
    profile: DecoderProfile,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DecoderProfile {
    Live,
    RetainedV1,
    RetainedV2,
}

impl DecoderConfig {
    pub fn with_chain(mut self, chain: Chain) -> Self {
        self.chain = Some(chain);
        self
    }

    pub fn with_chain_id(self, chain_id: u64) -> Result<Self, ReplayDecodeError> {
        Ok(self.with_chain(replay_chain(chain_id)?))
    }

    pub fn new(
        min_token_quality: u32,
        protocols: impl IntoIterator<Item = (ReplayBackend, Vec<ProtocolKind>)>,
    ) -> Self {
        let protocols = protocols.into_iter().collect();
        Self {
            min_token_quality,
            protocols,
            profile: DecoderProfile::Live,
            chain: None,
        }
    }

    pub fn for_backend(
        backend: ReplayBackend,
        protocols: Vec<ProtocolKind>,
        min_token_quality: u32,
    ) -> Self {
        Self::new(min_token_quality, [(backend, protocols)])
    }

    pub fn retained_v1() -> Self {
        Self {
            min_token_quality: RETAINED_TOKEN_QUALITY_V1,
            protocols: [
                (ReplayBackend::Native, RETAINED_NATIVE_PROTOCOLS_V1),
                (ReplayBackend::Vm, RETAINED_VM_PROTOCOLS_V1),
                (ReplayBackend::Rfq, RETAINED_RFQ_PROTOCOLS_V1),
            ]
            .into_iter()
            .map(|(backend, protocols)| (backend, protocols.to_vec()))
            .collect(),
            profile: DecoderProfile::RetainedV1,
            chain: None,
        }
    }

    /// Tycho 0.525 retained recordings. Pin the supported systems independently of
    /// the live manifest, including systems that a custom writer can select.
    pub fn retained_v2() -> Self {
        let mut config = Self::retained_v1();
        for (backend, additions) in [
            (
                ReplayBackend::Native,
                &[
                    ProtocolKind::AeroBasic,
                    ProtocolKind::AeroCl,
                    ProtocolKind::LunarBase,
                    ProtocolKind::PancakeswapInfinityCl,
                    ProtocolKind::PancakeswapInfinityBin,
                    ProtocolKind::Biconomy,
                    ProtocolKind::UniswapV4Hooks,
                    ProtocolKind::RingSwapV2,
                    ProtocolKind::Sky,
                    ProtocolKind::LidoV4,
                    ProtocolKind::Etherfi,
                ][..],
            ),
            (
                ReplayBackend::Vm,
                &[ProtocolKind::LiquidityParty, ProtocolKind::BalancerV3][..],
            ),
            (
                ReplayBackend::Rfq,
                &[ProtocolKind::NativeRfq, ProtocolKind::Euclid][..],
            ),
            (
                ReplayBackend::PropAmm,
                &[
                    ProtocolKind::Metric,
                    ProtocolKind::Baibai,
                    ProtocolKind::Elfomofi,
                    ProtocolKind::Hanji,
                    ProtocolKind::Liquidfi,
                    ProtocolKind::TitanJolt,
                    ProtocolKind::TitanWilbrr,
                    ProtocolKind::TitanFermiSwap,
                    ProtocolKind::TitanKipseli,
                    ProtocolKind::TitanBebop,
                    ProtocolKind::TitanTaurusFi,
                    ProtocolKind::TitanTempest,
                    ProtocolKind::TitanGoliath,
                    ProtocolKind::TitanStelaxis,
                    ProtocolKind::TitanElZorro,
                ][..],
            ),
        ] {
            config
                .protocols
                .entry(backend)
                .or_default()
                .extend_from_slice(additions);
        }
        config.profile = DecoderProfile::RetainedV2;
        config
    }

    pub const fn min_token_quality(&self) -> u32 {
        self.min_token_quality
    }

    pub fn protocols(&self, backend: ReplayBackend) -> Option<&[ProtocolKind]> {
        self.protocols.get(&backend).map(Vec::as_slice)
    }

    fn contains_protocol(&self, backend: ReplayBackend, protocol: ProtocolKind) -> bool {
        self.protocols(backend)
            .is_some_and(|protocols| protocols.contains(&protocol))
    }

    fn configured_backends(&self) -> impl Iterator<Item = ReplayBackend> + '_ {
        self.protocols.keys().copied()
    }
}

#[derive(Debug, Error)]
pub enum ReplayDecodeError {
    #[error("replay decoder needs an explicit chain or a nonempty token catalog from one chain")]
    MissingOrMixedChain,
    #[error("Unknown native protocol in chain profile: {0}")]
    UnknownNativeProtocol(ProtocolKind),
    #[error("Unknown VM protocol in chain profile: {0}")]
    UnknownVmProtocol(ProtocolKind),
    #[error("failed to initialize Uniswap v4 hook handlers: {0}")]
    HookInitialization(String),
    #[error("backend {0} is not configured in this replay decoder")]
    BackendNotConfigured(&'static str),
    #[error("raw RFQ broadcaster messages are unsupported; expected decoded RFQ state partitions")]
    RawRfqUnsupported,
    #[error("failed to decode broadcaster raw payload: {0}")]
    PayloadDecode(String),
    #[error("unsupported delta payload format {0}")]
    UnsupportedDeltaFormat(i16),
    #[error("delta payload format {0} requires its pinned retained decoder profile")]
    RetainedDecoderProfileRequired(i16),
    #[error("stored delta payload is not a broadcaster update")]
    StoredDeltaIsNotUpdate,
    #[error("checkpoint payload sequence is invalid: {0}")]
    InvalidCheckpoint(String),
    #[error("checkpoint is missing backend {0}")]
    MissingCheckpointBackend(&'static str),
    #[error("unsupported retained token chain {0}")]
    UnsupportedTokenChain(u64),
    #[error("failed to decode retained token snapshot: {0}")]
    TokenSnapshot(String),
}

impl From<SnapshotPayloadsError> for ReplayDecodeError {
    fn from(error: SnapshotPayloadsError) -> Self {
        match error {
            SnapshotPayloadsError::Decode(error) => Self::PayloadDecode(error.to_string()),
            SnapshotPayloadsError::Layout(message) => Self::InvalidCheckpoint(message.to_owned()),
        }
    }
}

pub struct ReplayDecoder {
    config: DecoderConfig,
    decoder: Arc<TychoStreamDecoder<BlockHeader>>,
}

impl ReplayDecoder {
    pub async fn new(
        config: DecoderConfig,
        mut tokens: TokenMap,
    ) -> Result<Self, ReplayDecodeError> {
        let chain = config
            .chain
            .or_else(|| tokens.values().next().map(|token| token.chain))
            .ok_or(ReplayDecodeError::MissingOrMixedChain)?;
        if tokens.values().any(|token| token.chain != chain) {
            return Err(ReplayDecodeError::MissingOrMixedChain);
        }
        tokens.retain(|_, token| token.quality >= config.min_token_quality);
        let mut decoder = TychoStreamDecoder::new(chain);
        decoder.skip_state_decode_failures(true);

        for backend in config.configured_backends() {
            let protocols = config.protocols(backend).unwrap_or_default();
            match backend {
                ReplayBackend::Native => {
                    for protocol in protocols {
                        register_native_decoder(&mut decoder, *protocol)?;
                    }
                }
                ReplayBackend::Vm => {
                    for protocol in protocols {
                        register_vm_decoder(&mut decoder, *protocol)?;
                    }
                }
                ReplayBackend::Rfq | ReplayBackend::PropAmm => {}
            }
        }

        initialize_hook_handlers()
            .map_err(|error| ReplayDecodeError::HookInitialization(format!("{error:?}")))?;
        decoder.set_tokens(tokens).await;
        Ok(Self::with_decoder(config, Arc::new(decoder)))
    }

    pub fn with_decoder(
        config: DecoderConfig,
        decoder: Arc<TychoStreamDecoder<BlockHeader>>,
    ) -> Self {
        Self { config, decoder }
    }

    /// Decodes one verified checkpoint archive into a deterministic replay update.
    pub async fn decode_checkpoint_payloads(
        &self,
        payloads_json: &[String],
        selected_backends: &[ReplayBackend],
    ) -> Result<DecodedReplay, ReplayDecodeError> {
        let selected = selected_backends.iter().copied().collect::<HashSet<_>>();
        if selected.is_empty() {
            return Err(ReplayDecodeError::InvalidCheckpoint(
                "selected backends must not be empty".to_owned(),
            ));
        }
        for backend in &selected {
            self.ensure_backend_configured(*backend)?;
        }

        let (start, chunks) = parse_selected_snapshot_payloads(payloads_json, |b| {
            selected.contains(&ReplayBackend::from(b))
        })?;
        let advertised = start
            .backends
            .iter()
            .copied()
            .map(ReplayBackend::from)
            .collect::<HashSet<_>>();
        if let Some(missing) = selected
            .iter()
            .find(|backend| !advertised.contains(backend))
        {
            return Err(ReplayDecodeError::MissingCheckpointBackend(
                missing.as_str(),
            ));
        }

        self.decode_checkpoint_chunks(chunks, &selected).await
    }

    async fn decode_checkpoint_chunks(
        &self,
        chunks: BTreeMap<u32, BroadcasterSnapshotChunk>,
        selected: &HashSet<ReplayBackend>,
    ) -> Result<DecodedReplay, ReplayDecodeError> {
        let mut raw_messages = BTreeMap::<ReplayBackend, RawSnapshotReassembly>::new();
        let mut seen_backends = HashSet::new();
        let mut combined = None;
        let mut protocol_head_updates = Vec::new();
        let mut block_number = 0;
        for chunk in chunks.into_values() {
            for partition in chunk.partitions {
                let backend = ReplayBackend::from(partition.backend);
                if !selected.contains(&backend) {
                    continue;
                }
                seen_backends.insert(backend);
                block_number = block_number.max(partition.block_number);
                if partition.messages.is_empty() {
                    let decoded = self.decode_snapshot_partition(partition).await?;
                    protocol_head_updates.extend(decoded.protocol_head_updates);
                    merge_update(&mut combined, decoded.update);
                    continue;
                }
                let reassembly = raw_messages.entry(backend).or_default();
                for message in partition.messages {
                    reassembly
                        .push(message)
                        .map_err(|error| ReplayDecodeError::InvalidCheckpoint(error.to_string()))?;
                }
            }
        }
        for (backend, mut reassembly) in raw_messages {
            let (update, head_updates) = self
                .decode_protocol_messages(backend, reassembly.take_messages())
                .await?;
            protocol_head_updates.extend(head_updates);
            merge_update(&mut combined, update);
        }
        if let Some(missing) = selected
            .iter()
            .find(|backend| !seen_backends.contains(backend))
        {
            return Err(ReplayDecodeError::MissingCheckpointBackend(
                missing.as_str(),
            ));
        }
        if let Some(update) = combined.as_mut() {
            update.block_number = block_number;
        }
        Ok(DecodedReplay {
            had_applicable_partition: true,
            block_number,
            complete_native_block: None,
            protocol_head_updates,
            update: combined,
        })
    }

    pub async fn decode_snapshot_partition(
        &self,
        partition: BroadcasterSnapshotPartition,
    ) -> Result<DecodedReplay, ReplayDecodeError> {
        let backend = ReplayBackend::from(partition.backend);
        self.ensure_backend_configured(backend)?;
        let block_number = partition.block_number;
        let (update, protocol_head_updates) = if partition.messages.is_empty() {
            let head_updates = if !backend.is_book() && !partition.states.is_empty() {
                self.config
                    .protocols(backend)
                    .unwrap_or_default()
                    .iter()
                    .map(|protocol| ProtocolHeadUpdate {
                        protocol: *protocol,
                        head: None,
                    })
                    .collect()
            } else {
                Vec::new()
            };
            (Some(snapshot_partition_update(partition)), head_updates)
        } else {
            self.ensure_raw_messages_supported(backend)?;
            self.decode_protocol_messages(backend, partition.messages)
                .await?
        };
        let block_number = update
            .as_ref()
            .map_or(block_number, |update| update.block_number);
        Ok(DecodedReplay {
            had_applicable_partition: true,
            block_number,
            complete_native_block: None,
            protocol_head_updates,
            update,
        })
    }

    pub async fn decode_snapshot_messages(
        &self,
        backend: ReplayBackend,
        messages: Vec<BroadcasterProtocolMessage>,
    ) -> Result<Option<Update>, ReplayDecodeError> {
        self.ensure_backend_configured(backend)?;
        if messages.is_empty() {
            return Ok(None);
        }
        self.ensure_raw_messages_supported(backend)?;
        self.decode_protocol_messages(backend, messages)
            .await
            .map(|(update, _)| update)
    }

    pub async fn decode_delta(
        &self,
        payload_format_version: i16,
        payload: &RawValue,
        applicable_backends: &[ReplayBackend],
    ) -> Result<DecodedReplay, ReplayDecodeError> {
        let required_profile = match payload_format_version {
            RETAINED_DELTA_FORMAT_VERSION_V1 => DecoderProfile::RetainedV1,
            RETAINED_DELTA_FORMAT_VERSION_V2 => DecoderProfile::RetainedV2,
            other => return Err(ReplayDecodeError::UnsupportedDeltaFormat(other)),
        };
        if self.config.profile != required_profile {
            return Err(ReplayDecodeError::RetainedDecoderProfileRequired(
                payload_format_version,
            ));
        }
        let update = parse_selected_update(payload, |b| {
            applicable_backends.contains(&ReplayBackend::from(b))
        })
        .map_err(|error| ReplayDecodeError::PayloadDecode(error.to_string()))?
        .ok_or(ReplayDecodeError::StoredDeltaIsNotUpdate)?;
        self.decode_live_delta(update, applicable_backends).await
    }

    pub async fn decode_live_delta(
        &self,
        update: BroadcasterUpdateMessage,
        applicable_backends: &[ReplayBackend],
    ) -> Result<DecodedReplay, ReplayDecodeError> {
        let applicable = applicable_backends.iter().copied().collect::<HashSet<_>>();
        for backend in &applicable {
            self.ensure_backend_configured(*backend)?;
        }

        let mut combined: Option<Update> = None;
        let mut block_number = 0;
        let mut complete_native_block: Option<u64> = None;
        let mut had_applicable_partition = false;
        let mut protocol_head_updates = Vec::new();
        for partition in update
            .partitions
            .into_iter()
            .filter(|partition| applicable.contains(&ReplayBackend::from(partition.backend)))
        {
            let backend = ReplayBackend::from(partition.backend);
            had_applicable_partition = true;
            if let Some(complete_block) = partition.complete_native_block() {
                complete_native_block = Some(
                    complete_native_block
                        .unwrap_or_default()
                        .max(complete_block),
                );
            }
            let decoded = if partition.messages.is_empty() {
                let has_state_payload = !partition.new_pairs.is_empty()
                    || !partition.updated_states.is_empty()
                    || !partition.removed_pairs.is_empty();
                if !backend.is_book() && has_state_payload {
                    protocol_head_updates.extend(
                        self.config
                            .protocols(backend)
                            .unwrap_or_default()
                            .iter()
                            .map(|protocol| ProtocolHeadUpdate {
                                protocol: *protocol,
                                head: None,
                            }),
                    );
                }
                (backend.is_book() || has_state_payload).then(|| live_partition_update(partition))
            } else {
                self.ensure_raw_messages_supported(backend)?;
                let (decoded, head_updates) = self
                    .decode_protocol_messages(backend, partition.messages)
                    .await?;
                protocol_head_updates.extend(head_updates);
                decoded
            };
            if let Some(update) = &decoded {
                block_number = block_number.max(update.block_number);
            }
            merge_update(&mut combined, decoded);
        }
        if let Some(update) = combined.as_mut() {
            update.block_number = block_number;
        }
        Ok(DecodedReplay {
            had_applicable_partition,
            block_number,
            complete_native_block,
            protocol_head_updates,
            update: combined,
        })
    }

    async fn decode_protocol_messages(
        &self,
        backend: ReplayBackend,
        messages: Vec<BroadcasterProtocolMessage>,
    ) -> Result<(Option<Update>, Vec<ProtocolHeadUpdate>), ReplayDecodeError> {
        let mut combined: Option<Update> = None;
        let mut head_updates = Vec::new();
        for raw in messages {
            let Some(head_update) = ProtocolHeadUpdate::from_message(&raw) else {
                continue;
            };
            if !self.config.contains_protocol(backend, head_update.protocol) {
                continue;
            }
            let mut state_msgs = HashMap::new();
            state_msgs.insert(raw.protocol.clone(), raw.message);
            let mut sync_states = HashMap::new();
            sync_states.insert(raw.protocol, raw.sync_state);
            let feed = FeedMessage {
                state_msgs,
                sync_states,
            };
            let update = self
                .decoder
                .decode(&feed)
                .await
                .map_err(|error| ReplayDecodeError::PayloadDecode(error.to_string()))?;
            merge_update(&mut combined, Some(update));
            head_updates.push(head_update);
        }
        Ok((combined, head_updates))
    }

    fn ensure_backend_configured(&self, backend: ReplayBackend) -> Result<(), ReplayDecodeError> {
        if self.config.protocols.contains_key(&backend) {
            Ok(())
        } else {
            Err(ReplayDecodeError::BackendNotConfigured(backend.as_str()))
        }
    }

    fn ensure_raw_messages_supported(
        &self,
        backend: ReplayBackend,
    ) -> Result<(), ReplayDecodeError> {
        if backend.is_book() {
            Err(ReplayDecodeError::RawRfqUnsupported)
        } else {
            Ok(())
        }
    }
}

/// Decodes the canonical retained token array for a supported chain.
pub fn decode_token_map(
    chain_id: u64,
    tokens: &serde_json::value::RawValue,
) -> Result<TokenMap, ReplayDecodeError> {
    let chain = replay_chain(chain_id)?;
    let decoded: Vec<BroadcasterTokenDto> = serde_json::from_str(tokens.get())
        .map_err(|error| ReplayDecodeError::TokenSnapshot(error.to_string()))?;
    let mut result = HashMap::with_capacity(decoded.len());
    for token in decoded {
        let token = token
            .into_token(chain)
            .map_err(|error| ReplayDecodeError::TokenSnapshot(error.to_string()))?;
        if result.insert(token.address.clone(), token).is_some() {
            return Err(ReplayDecodeError::TokenSnapshot(
                "retained token snapshot contains a duplicate address".to_owned(),
            ));
        }
    }
    Ok(result)
}

fn replay_chain(chain_id: u64) -> Result<Chain, ReplayDecodeError> {
    [
        Chain::Ethereum,
        Chain::Starknet,
        Chain::ZkSync,
        Chain::Arbitrum,
        Chain::Base,
        Chain::Bsc,
        Chain::Unichain,
        Chain::Polygon,
        Chain::Plasma,
    ]
    .into_iter()
    .find(|chain| chain.id() == chain_id)
    .ok_or(ReplayDecodeError::UnsupportedTokenChain(chain_id))
}

fn merge_update(current: &mut Option<Update>, incoming: Option<Update>) {
    let Some(incoming) = incoming else {
        return;
    };
    *current = Some(match current.take() {
        Some(existing) => existing.merge(incoming),
        None => incoming,
    });
}

fn register_native_decoder(
    decoder: &mut TychoStreamDecoder<BlockHeader>,
    protocol: ProtocolKind,
) -> Result<(), ReplayDecodeError> {
    match protocol {
        ProtocolKind::UniswapV2 | ProtocolKind::SushiswapV2 => {
            decoder.register_decoder::<UniswapV2State>(protocol.as_str())
        }
        ProtocolKind::PancakeswapV2 => {
            decoder.register_decoder::<PancakeswapV2State>(protocol.as_str())
        }
        ProtocolKind::UniswapV3 | ProtocolKind::PancakeswapV3 => {
            decoder.register_decoder::<UniswapV3State>(protocol.as_str())
        }
        ProtocolKind::UniswapV4
        | ProtocolKind::UniswapV4Hooks
        | ProtocolKind::PancakeswapInfinityCl => {
            decoder.register_decoder::<UniswapV4State>(protocol.as_str())
        }
        ProtocolKind::RingSwapV2 => decoder.register_decoder::<RingSwapV2State>(protocol.as_str()),
        ProtocolKind::Sky => decoder.register_decoder::<SkyState>(protocol.as_str()),
        ProtocolKind::LidoV4 => decoder.register_decoder::<LidoV4State>(protocol.as_str()),
        ProtocolKind::Etherfi => decoder.register_decoder::<EtherfiState>(protocol.as_str()),
        ProtocolKind::AeroBasic => decoder.register_decoder::<AeroBasicState>(protocol.as_str()),
        ProtocolKind::LunarBase => decoder.register_decoder::<LunarBaseState>(protocol.as_str()),
        ProtocolKind::Biconomy => decoder.register_decoder::<BiconomyState>(protocol.as_str()),
        ProtocolKind::PancakeswapInfinityBin => {
            decoder.register_decoder::<PancakeswapInfinityBinState>(protocol.as_str())
        }
        ProtocolKind::EkuboV2 => decoder.register_decoder::<EkuboState>(protocol.as_str()),
        ProtocolKind::FluidV1 => {
            decoder.register_decoder::<FluidV1>(protocol.as_str());
            decoder.register_filter(protocol.as_str(), fluid_v1_paused_pools_filter);
        }
        ProtocolKind::Rocketpool => decoder.register_decoder::<RocketpoolState>(protocol.as_str()),
        ProtocolKind::EkuboV3 => {
            decoder.register_decoder::<EkuboV3State>(protocol.as_str());
            decoder.register_filter(protocol.as_str(), ekubo_v3_extension_filter);
        }
        ProtocolKind::AerodromeSlipstreams | ProtocolKind::AeroCl => {
            decoder.register_decoder::<AerodromeSlipstreamsState>(protocol.as_str())
        }
        ProtocolKind::AerodromeV1 => {
            decoder.register_decoder::<AerodromeV1State>(protocol.as_str())
        }
        ProtocolKind::ERC4626 => {
            decoder.register_decoder::<ERC4626State>(protocol.as_str());
            decoder.register_filter(protocol.as_str(), erc4626_filter);
        }
        other => return Err(ReplayDecodeError::UnknownNativeProtocol(other)),
    }
    Ok(())
}

fn register_vm_decoder(
    decoder: &mut TychoStreamDecoder<BlockHeader>,
    protocol: ProtocolKind,
) -> Result<(), ReplayDecodeError> {
    match protocol {
        ProtocolKind::BalancerV3 => {
            decoder.register_decoder::<BalancerV3State>(protocol.as_str());
        }
        ProtocolKind::LiquidityParty => {
            decoder.register_decoder::<EVMPoolState<PreCachedDB>>(protocol.as_str());
            decoder.register_filter(protocol.as_str(), liquidityparty_killed_pools_filter);
        }
        ProtocolKind::BalancerV2 => {
            decoder.register_decoder::<EVMPoolState<PreCachedDB>>(protocol.as_str());
            decoder.register_filter(protocol.as_str(), balancer_v2_pool_filter);
        }
        ProtocolKind::Curve | ProtocolKind::MaverickV2 => {
            decoder.register_decoder::<EVMPoolState<PreCachedDB>>(protocol.as_str());
        }
        other => return Err(ReplayDecodeError::UnknownVmProtocol(other)),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_v1_profile_is_pinned() {
        let config = DecoderConfig::retained_v1();

        assert_eq!(config.min_token_quality(), RETAINED_TOKEN_QUALITY_V1);
        let canonical_names = |backend| {
            config
                .protocols(backend)
                .unwrap_or_default()
                .iter()
                .map(ProtocolKind::as_str)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            canonical_names(ReplayBackend::Native),
            [
                "aerodrome_slipstreams",
                "aerodrome_v1",
                "ekubo_v2",
                "ekubo_v3",
                "erc4626",
                "fluid_v1",
                "pancakeswap_v2",
                "pancakeswap_v3",
                "rocketpool",
                "sushiswap_v2",
                "uniswap_v2",
                "uniswap_v3",
                "uniswap_v4",
            ]
        );
        assert_eq!(
            canonical_names(ReplayBackend::Vm),
            ["vm:balancer_v2", "vm:curve", "vm:maverick_v2"]
        );
        assert_eq!(
            canonical_names(ReplayBackend::Rfq),
            ["rfq:bebop", "rfq:hashflow", "rfq:liquorice"]
        );
    }

    #[tokio::test]
    async fn raw_selection_ignores_unknown_alias_and_unselected_protocols() -> anyhow::Result<()> {
        let decoder = ReplayDecoder::new(
            DecoderConfig::for_backend(ReplayBackend::Native, vec![ProtocolKind::UniswapV2], 0)
                .with_chain(Chain::Ethereum),
            HashMap::new(),
        )
        .await?;
        let ignored = [
            "Uniswap_V2",
            "uniswap-v2",
            "uniswap v2",
            "future_protocol",
            "uniswap_v3",
        ];
        let (update, heads) = decoder
            .decode_protocol_messages(
                ReplayBackend::Native,
                ignored.into_iter().map(raw_message).collect(),
            )
            .await?;
        assert!(update.is_none());
        assert!(heads.is_empty());

        let (update, heads) = decoder
            .decode_protocol_messages(
                ReplayBackend::Native,
                vec![raw_message("uniswap_v2"), raw_message("UNISWAP_V2")],
            )
            .await?;
        assert!(update.is_some());
        assert_eq!(heads.len(), 1);
        assert_eq!(heads[0].protocol, ProtocolKind::UniswapV2);
        assert_eq!(heads[0].head.as_ref().map(|head| head.number), Some(123));
        Ok(())
    }

    #[test]
    fn reassembly_preserves_distinct_wire_identities_before_selection() -> anyhow::Result<()> {
        let mut reassembly = RawSnapshotReassembly::default();
        for name in ["uniswap_v2", "Uniswap_V2", "future_protocol"] {
            let message = raw_message(name);
            let json = serde_json::to_value(&message)?;
            assert_eq!(json["protocol"], name);
            let roundtrip = serde_json::from_value(json)?;
            reassembly.push(roundtrip)?;
        }
        let names = reassembly
            .take_messages()
            .into_iter()
            .map(|message| message.protocol)
            .collect::<Vec<_>>();
        assert_eq!(names, ["Uniswap_V2", "future_protocol", "uniswap_v2"]);
        Ok(())
    }

    #[tokio::test]
    async fn retained_profile_quotes_aerodrome_v1_volatile_and_stable_pools() -> anyhow::Result<()>
    {
        use alloy_primitives::U256;

        use crate::{ExactPoolQuote, ReplayWorld};

        let token_a = Token::new(
            &Bytes::from([0x11; 20]),
            "TOKEN_A",
            18,
            0,
            &[Some(50_000)],
            Chain::Base,
            100,
        );
        let token_b = Token::new(
            &Bytes::from([0x22; 20]),
            "TOKEN_B",
            18,
            0,
            &[Some(50_000)],
            Chain::Base,
            100,
        );
        let tokens = HashMap::from([
            (token_a.address.clone(), token_a.clone()),
            (token_b.address.clone(), token_b.clone()),
        ]);
        let message = aerodrome_v1_message(&token_a, &token_b);

        let decoder = ReplayDecoder::new(DecoderConfig::retained_v1(), tokens.clone()).await?;
        let (update, heads) = decoder
            .decode_protocol_messages(ReplayBackend::Native, vec![message.clone()])
            .await?;
        let update =
            update.ok_or_else(|| anyhow::anyhow!("aerodrome_v1 snapshot did not decode"))?;
        assert_eq!(update.states.len(), 2);
        assert_eq!(heads.len(), 1);
        assert_eq!(heads[0].protocol, ProtocolKind::AerodromeV1);

        let mut world = ReplayWorld::new(tokens, None);
        assert!(!world.apply(update).has_anomalies());
        let point = world.pin();
        let quote = |component_id: &str| {
            point.quote(&ExactPoolQuote {
                backend: ReplayBackend::Native,
                protocol: "aerodrome_v1".to_owned(),
                component_id: component_id.to_owned(),
                token_in: token_a.address.clone(),
                token_out: token_b.address.clone(),
                amount_in: U256::from(10_u64.pow(18)),
            })
        };
        let volatile = quote("0x01")?;
        let stable = quote("0x02")?;
        assert!(volatile > U256::ZERO);
        // Equal reserves price near one on the stable curve, so it beats the volatile pair only
        // when `is_stable` survived decoding.
        assert!(stable > volatile);

        // The quoter simulator does not select V1, so it skips the message.
        let quoter = ReplayDecoder::new(
            DecoderConfig::for_backend(
                ReplayBackend::Native,
                vec![ProtocolKind::AerodromeSlipstreams],
                0,
            )
            .with_chain(Chain::Base),
            HashMap::new(),
        )
        .await?;
        let (update, heads) = quoter
            .decode_protocol_messages(ReplayBackend::Native, vec![message])
            .await?;
        assert!(update.is_none());
        assert!(heads.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn retained_v2_restores_and_updates_new_aero_basic_pools() -> anyhow::Result<()> {
        use simulator_core::broadcaster::{BroadcasterBackend, BroadcasterUpdatePartition};
        let token = |id| Token::new(&Bytes::from([id; 20]), "TEST", 18, 0, &[], Chain::Base, 100);
        let (a, b) = (token(1), token(2));
        let mut raw = aerodrome_v1_message(&a, &b);
        raw.protocol = "aero_basic".to_owned();
        for pool in raw.message.snapshots.states.values_mut() {
            pool.component.protocol_system = raw.protocol.clone();
            pool.state.attributes.extend([
                ("custom_fee".into(), Bytes::from(0u32)),
                ("default_fee".into(), Bytes::from(30u32)),
                ("fee_module".into(), Bytes::from([0; 20])),
                ("paused".into(), Bytes::from([0])),
            ]);
        }
        let tokens = HashMap::from([
            (a.address.clone(), a.clone()),
            (b.address.clone(), b.clone()),
        ]);
        let decoder = ReplayDecoder::new(DecoderConfig::retained_v2(), tokens).await?;
        let partition = BroadcasterSnapshotPartition::with_messages(
            BroadcasterBackend::Native,
            123,
            vec![raw.clone()],
            BTreeMap::new(),
        );
        let restored = decoder
            .decode_snapshot_partition(partition)
            .await?
            .update
            .ok_or_else(|| anyhow::anyhow!("checkpoint skipped Aero Basic"))?;
        let quote = |update: &Update| -> anyhow::Result<_> {
            Ok(update
                .states
                .get("0x01")
                .ok_or_else(|| anyhow::anyhow!("missing Aero Basic pool"))?
                .get_amount_out(1_000_000u64.into(), &a, &b)?
                .amount)
        };
        let before = quote(&restored)?;
        let pool = raw
            .message
            .snapshots
            .states
            .get_mut("0x01")
            .ok_or_else(|| anyhow::anyhow!("missing pool fixture"))?;
        pool.state.attributes.insert(
            "reserve1".into(),
            Bytes::from((2u128 * 10u128.pow(21)).to_be_bytes().to_vec()),
        );
        raw.message.header.number += 1;
        use simulator_core::broadcaster::{BroadcasterEnvelope, BroadcasterPayload};
        let envelope = BroadcasterEnvelope::new(
            "test",
            2,
            BroadcasterPayload::Update(BroadcasterUpdateMessage {
                partitions: vec![BroadcasterUpdatePartition::with_messages(
                    BroadcasterBackend::Native,
                    124,
                    vec![raw],
                    BTreeMap::new(),
                )],
            }),
        );
        let payload = serde_json::value::to_raw_value(&envelope)?;
        let delta = decoder
            .decode_delta(2, &payload, &[ReplayBackend::Native])
            .await?
            .update
            .ok_or_else(|| anyhow::anyhow!("delta skipped Aero Basic"))?;
        assert!(quote(&delta)? > before);
        assert!(matches!(
            decoder
                .decode_delta(1, &payload, &[ReplayBackend::Native])
                .await,
            Err(ReplayDecodeError::RetainedDecoderProfileRequired(1))
        ));
        Ok(())
    }

    fn aerodrome_v1_message(token_a: &Token, token_b: &Token) -> BroadcasterProtocolMessage {
        use alloy_primitives::U256;
        use tycho_simulation::tycho_client::feed::{
            synchronizer::{ComponentWithState, Snapshot, StateSyncMessage},
            SynchronizerState,
        };
        use tycho_simulation::tycho_common::models::protocol::{
            ProtocolComponent, ProtocolComponentState,
        };

        let reserve = Bytes::from(U256::from(10_u128.pow(21)).to_be_bytes::<32>().to_vec());
        let pool = |id: &str, is_stable: bool| ComponentWithState {
            state: ProtocolComponentState::new(
                id,
                HashMap::from([
                    ("reserve0".to_string(), reserve.clone()),
                    ("reserve1".to_string(), reserve.clone()),
                ]),
                HashMap::new(),
            ),
            component: ProtocolComponent {
                id: id.to_string(),
                protocol_system: "aerodrome_v1".to_string(),
                tokens: vec![token_a.address.clone(), token_b.address.clone()],
                static_attributes: HashMap::from([(
                    "is_stable".to_string(),
                    Bytes::from(vec![u8::from(is_stable)]),
                )]),
                ..Default::default()
            },
            component_tvl: None,
            entrypoints: Vec::new(),
        };
        let header = BlockHeader {
            number: 123,
            hash: Bytes::from([1; 32]),
            parent_hash: Bytes::from([0; 32]),
            revert: false,
            timestamp: 1230,
            partial_block_index: None,
        };
        BroadcasterProtocolMessage::new(
            "aerodrome_v1",
            SynchronizerState::Ready(header.clone()),
            StateSyncMessage {
                header,
                snapshots: Snapshot {
                    states: HashMap::from([
                        ("0x01".to_string(), pool("0x01", false)),
                        ("0x02".to_string(), pool("0x02", true)),
                    ]),
                    vm_storage: HashMap::new(),
                },
                deltas: None,
                removed_components: HashMap::new(),
            },
        )
    }

    fn raw_message(protocol: &str) -> BroadcasterProtocolMessage {
        use tycho_simulation::tycho_client::feed::{
            synchronizer::{Snapshot, StateSyncMessage},
            SynchronizerState,
        };
        let header = BlockHeader {
            number: 123,
            hash: Bytes::from([1; 32]),
            parent_hash: Bytes::from([0; 32]),
            revert: false,
            timestamp: 1230,
            partial_block_index: None,
        };
        BroadcasterProtocolMessage::new(
            protocol,
            SynchronizerState::Ready(header.clone()),
            StateSyncMessage {
                header,
                snapshots: Snapshot {
                    states: HashMap::new(),
                    vm_storage: HashMap::new(),
                },
                deltas: None,
                removed_components: HashMap::new(),
            },
        )
    }

    #[tokio::test]
    async fn ekubo_v3_leaves_out_signed_exclusive_swap_pools() -> anyhow::Result<()> {
        let mut decoder = TychoStreamDecoder::<BlockHeader>::new(
            tycho_simulation::tycho_common::models::Chain::Ethereum,
        );
        register_native_decoder(&mut decoder, ProtocolKind::EkuboV3)?;
        let signed_exclusive_swap: Bytes = "0x55b703eED01b35641963da2FB2E14885993605A3".parse()?;

        let update = decoder
            .decode(&ekubo_v3_pool(signed_exclusive_swap))
            .await?;
        assert!(update.states.is_empty());
        assert!(update.new_pairs.is_empty());

        // A pool without an extension passes the filter, so its empty state reaches the state
        // decoder and fails there.
        assert!(decoder
            .decode(&ekubo_v3_pool(Bytes::from([0; 20])))
            .await
            .is_err());
        Ok(())
    }

    fn ekubo_v3_pool(extension: Bytes) -> FeedMessage<BlockHeader> {
        use tycho_simulation::tycho_client::feed::synchronizer::{
            ComponentWithState, Snapshot, StateSyncMessage,
        };
        use tycho_simulation::tycho_common::models::protocol::{
            ProtocolComponent, ProtocolComponentState,
        };
        let id = "0x01";
        let pool = ComponentWithState {
            state: ProtocolComponentState::new(id, HashMap::new(), HashMap::new()),
            component: ProtocolComponent {
                id: id.to_string(),
                protocol_system: "ekubo_v3".to_string(),
                static_attributes: HashMap::from([("extension".to_string(), extension)]),
                ..Default::default()
            },
            component_tvl: None,
            entrypoints: Vec::new(),
        };
        let message = StateSyncMessage {
            header: BlockHeader {
                number: 123,
                hash: Bytes::from([1; 32]),
                parent_hash: Bytes::from([0; 32]),
                revert: false,
                timestamp: 1230,
                partial_block_index: None,
            },
            snapshots: Snapshot {
                states: HashMap::from([(id.to_string(), pool)]),
                vm_storage: HashMap::new(),
            },
            deltas: None,
            removed_components: HashMap::new(),
        };
        FeedMessage {
            state_msgs: HashMap::from([("ekubo_v3".to_string(), message)]),
            sync_states: HashMap::new(),
        }
    }

    #[tokio::test]
    async fn retained_delta_version_one_decodes_the_stored_envelope() -> anyhow::Result<()> {
        let payload = RawValue::from_string(
            include_str!("../../simulator-core/tests/fixtures/wire/native_update.json").to_owned(),
        )?;
        let decoder = test_decoder();

        let decoded = decoder
            .decode_delta(RETAINED_DELTA_FORMAT_VERSION_V1, &payload, &[])
            .await?;

        assert!(!decoded.had_applicable_partition);
        assert_eq!(decoded.block_number, 0);
        Ok(())
    }

    #[tokio::test]
    async fn unknown_retained_delta_version_fails_closed() -> anyhow::Result<()> {
        let payload = RawValue::from_string("{}".to_owned())?;
        let Err(error) = test_decoder().decode_delta(99, &payload, &[]).await else {
            anyhow::bail!("unknown retained delta formats must fail closed");
        };

        assert!(matches!(
            error,
            ReplayDecodeError::UnsupportedDeltaFormat(99)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn retained_delta_version_one_rejects_a_live_decoder_profile() -> anyhow::Result<()> {
        let payload = RawValue::from_string(
            include_str!("../../simulator-core/tests/fixtures/wire/native_update.json").to_owned(),
        )?;
        let decoder = ReplayDecoder::with_decoder(
            DecoderConfig::for_backend(ReplayBackend::Native, Vec::new(), 100),
            Arc::new(TychoStreamDecoder::<BlockHeader>::new(
                tycho_simulation::tycho_common::models::Chain::Ethereum,
            )),
        );

        let Err(error) = decoder
            .decode_delta(RETAINED_DELTA_FORMAT_VERSION_V1, &payload, &[])
            .await
        else {
            anyhow::bail!("format 1 must reject a live decoder profile");
        };

        assert!(matches!(
            error,
            ReplayDecodeError::RetainedDecoderProfileRequired(RETAINED_DELTA_FORMAT_VERSION_V1)
        ));
        Ok(())
    }

    fn test_decoder() -> ReplayDecoder {
        ReplayDecoder::with_decoder(
            DecoderConfig::retained_v1(),
            Arc::new(TychoStreamDecoder::<BlockHeader>::new(
                tycho_simulation::tycho_common::models::Chain::Ethereum,
            )),
        )
    }
}
