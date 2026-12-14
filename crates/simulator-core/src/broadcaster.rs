use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;

use serde::{
    de::{self, Deserializer},
    Deserialize, Serialize,
};
use thiserror::Error;
use tycho_simulation::{
    protocol::models::{ProtocolComponent, Update as TychoUpdate},
    tycho_client::feed::{
        synchronizer::StateSyncMessage, BlockHeader, FeedMessage, HeaderLike, SynchronizerState,
    },
    tycho_common::{models::token::Token, simulation::protocol_sim::ProtocolSim, Bytes},
};

use crate::models::protocol::ProtocolKind;

mod book_state;
mod raw_state;
mod redis_streams;
mod snapshot_reassembly;
mod state_wire;

pub use book_state::{apply_book_update, BookStateError};
pub use raw_state::{
    apply_raw_protocol_messages, fold_account_update_into_snapshot, merge_shared_vm_accounts,
    raw_residue_entry_count, RawCompactionStats, RawResidueGrowth, RawStateError,
};
pub use redis_streams::{BroadcasterRedisReplayBoundary, BroadcasterRedisStreamEntry};
pub use snapshot_reassembly::{
    parse_selected_snapshot_payloads, parse_selected_update, parse_snapshot_payloads,
    RawSnapshotReassembly, SnapshotPayloadsError, SnapshotReassemblyError,
};

// Producers and consumers must agree on the largest snapshot response they can exchange.
pub const BROADCASTER_SNAPSHOT_ENVELOPE_MAX_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BroadcasterBackend {
    Native,
    Vm,
    Rfq,
    PropAmm,
}

/// Identifies a full chain block, including replacements at the same height.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockIdentity {
    pub number: u64,
    pub hash: Bytes,
}

/// A protocol's applied block identity. `None` invalidates its previous full head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolHeadUpdate {
    pub protocol: ProtocolKind,
    pub head: Option<BlockIdentity>,
}

impl ProtocolHeadUpdate {
    /// Unknown or noncanonical wire identities do not install a supported protocol head.
    pub fn from_message(message: &BroadcasterProtocolMessage) -> Option<Self> {
        let header = &message.message.header;
        Some(Self {
            protocol: ProtocolKind::from_canonical_protocol_system(&message.protocol)?,
            // A full Tycho revert names the restored block, so its header is already the applied head.
            head: header.partial_block_index.is_none().then(|| BlockIdentity {
                number: header.number,
                hash: header.hash.clone(),
            }),
        })
    }
}

/// Tracks the state applied for each configured protocol, independently of stream freshness.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolStateHeads {
    required_protocols: Vec<ProtocolKind>,
    current: BTreeMap<ProtocolKind, Option<BlockIdentity>>,
}

impl ProtocolStateHeads {
    pub fn new(required_protocols: Vec<ProtocolKind>) -> Self {
        Self {
            required_protocols,
            current: BTreeMap::new(),
        }
    }

    /// Messages must already contain reassembled snapshot state for each protocol.
    pub fn from_snapshot(
        required_protocols: Vec<ProtocolKind>,
        messages: &[BroadcasterProtocolMessage],
    ) -> Self {
        let mut heads = Self::new(required_protocols);
        heads.apply_messages(messages);
        heads
    }

    pub fn clear(&mut self) {
        self.current.clear();
    }

    /// Call after applying messages in order. Partial blocks invalidate that protocol's
    /// full head; protocols absent from the update retain their installed state.
    pub fn apply_messages(&mut self, messages: &[BroadcasterProtocolMessage]) {
        for update in messages
            .iter()
            .filter_map(ProtocolHeadUpdate::from_message)
            .filter(|update| self.required_protocols.contains(&update.protocol))
        {
            self.current.insert(update.protocol, update.head);
        }
    }

    pub fn apply_updates(&mut self, updates: &[ProtocolHeadUpdate]) {
        for update in updates
            .iter()
            .filter(|update| self.required_protocols.contains(&update.protocol))
        {
            self.current.insert(update.protocol, update.head.clone());
        }
    }

    /// Returns a head only when every configured protocol has installed the same full block.
    pub fn complete_head(&self) -> Option<BlockIdentity> {
        let mut protocols = self.required_protocols.iter();
        let first_head = self.current.get(protocols.next()?)?.as_ref()?;
        protocols
            .all(|protocol| self.current.get(protocol).and_then(Option::as_ref) == Some(first_head))
            .then(|| first_head.clone())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterTokenLookupRequest {
    pub chain_id: u64,
    pub addresses: Vec<Bytes>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterTokenLookupResponse {
    pub tokens: Vec<BroadcasterTokenDto>,
    pub missing: Vec<Bytes>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterTokenSnapshotResponse {
    pub chain_id: u64,
    pub tokens: Vec<BroadcasterTokenDto>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterSnapshotSessionResponse {
    pub chain_id: u64,
    pub session_id: u64,
    pub stream_id: String,
    pub snapshot_id: String,
    pub redis_replay_boundary: BroadcasterRedisReplayBoundary,
    pub payload_count: u32,
    pub snapshot_chunk_count: u32,
    pub expires_in_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterTokenDto {
    pub address: Bytes,
    pub symbol: String,
    pub decimals: u32,
    pub tax: u64,
    pub gas: Vec<Option<u64>>,
    pub chain_id: u64,
    pub quality: u32,
}

impl BroadcasterTokenDto {
    pub fn into_token(
        self,
        chain: tycho_simulation::tycho_common::models::Chain,
    ) -> Result<Token, BroadcasterContractError> {
        if self.chain_id != chain.id() {
            return Err(BroadcasterContractError::TokenChainMismatch {
                expected: chain.id(),
                actual: self.chain_id,
            });
        }

        Ok(Token::new(
            &self.address,
            &self.symbol,
            self.decimals,
            self.tax,
            &self.gas,
            chain,
            self.quality,
        ))
    }
}

impl From<Token> for BroadcasterTokenDto {
    fn from(token: Token) -> Self {
        Self {
            address: token.address,
            symbol: token.symbol,
            decimals: token.decimals,
            tax: token.tax,
            gas: token.gas,
            chain_id: token.chain.id(),
            quality: token.quality,
        }
    }
}

impl BroadcasterBackend {
    pub const fn from_protocol_kind(kind: ProtocolKind) -> Self {
        match kind {
            ProtocolKind::Curve
            | ProtocolKind::BalancerV2
            | ProtocolKind::MaverickV2
            | ProtocolKind::BalancerV3
            | ProtocolKind::LiquidityParty => Self::Vm,
            ProtocolKind::Hashflow
            | ProtocolKind::Bebop
            | ProtocolKind::Liquorice
            | ProtocolKind::Euclid
            | ProtocolKind::NativeRfq => Self::Rfq,
            ProtocolKind::Metric
            | ProtocolKind::Baibai
            | ProtocolKind::Elfomofi
            | ProtocolKind::Hanji
            | ProtocolKind::Liquidfi
            | ProtocolKind::TitanJolt
            | ProtocolKind::TitanWilbrr
            | ProtocolKind::TitanFermiSwap
            | ProtocolKind::TitanKipseli
            | ProtocolKind::TitanBebop
            | ProtocolKind::TitanTaurusFi
            | ProtocolKind::TitanTempest
            | ProtocolKind::TitanGoliath
            | ProtocolKind::TitanStelaxis
            | ProtocolKind::TitanElZorro => Self::PropAmm,
            _ => Self::Native,
        }
    }

    /// Partition for a protocol system on the wire, including stored books.
    pub fn for_protocol(protocol: &str) -> Option<Self> {
        ProtocolKind::from_protocol_system(protocol).map(Self::from_protocol_kind)
    }

    /// Older streams stored proprietary AMM books in their RFQ partition.
    pub fn accepts_protocol(self, protocol: &str) -> bool {
        Self::for_protocol(protocol).is_some_and(|canonical| self.accepts_canonical(canonical))
    }

    fn accepts_canonical(self, canonical: Self) -> bool {
        self == canonical || (self == Self::Rfq && canonical == Self::PropAmm)
    }

    /// These partitions carry decoded books with observation times in Unix milliseconds.
    pub const fn is_book(self) -> bool {
        matches!(self, Self::Rfq | Self::PropAmm)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Vm => "vm",
            Self::Rfq => "rfq",
            Self::PropAmm => "prop_amm",
        }
    }
}

impl fmt::Display for BroadcasterBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BroadcasterMessageKind {
    SnapshotStart,
    SnapshotChunk,
    SnapshotEnd,
    RecoveryStart,
    RecoveryChunk,
    RecoveryCatchUp,
    RecoveryCommit,
    Update,
    Heartbeat,
    Progress,
}

impl BroadcasterMessageKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SnapshotStart => "snapshot_start",
            Self::SnapshotChunk => "snapshot_chunk",
            Self::SnapshotEnd => "snapshot_end",
            Self::RecoveryStart => "recovery_start",
            Self::RecoveryChunk => "recovery_chunk",
            Self::RecoveryCatchUp => "recovery_catch_up",
            Self::RecoveryCommit => "recovery_commit",
            Self::Update => "update",
            Self::Heartbeat => "heartbeat",
            Self::Progress => "progress",
        }
    }
}

impl fmt::Display for BroadcasterMessageKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BroadcasterEnvelope {
    pub stream_id: String,
    pub message_seq: u64,
    #[serde(flatten)]
    pub payload: BroadcasterPayload,
}

impl BroadcasterEnvelope {
    pub fn new(
        stream_id: impl Into<String>,
        message_seq: u64,
        payload: BroadcasterPayload,
    ) -> Self {
        Self {
            stream_id: stream_id.into(),
            message_seq,
            payload,
        }
    }

    pub const fn kind(&self) -> BroadcasterMessageKind {
        self.payload.kind()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BroadcasterPayload {
    SnapshotStart(BroadcasterSnapshotStart),
    SnapshotChunk(BroadcasterSnapshotChunk),
    SnapshotEnd(BroadcasterSnapshotEnd),
    RecoveryStart(BroadcasterRecoveryStart),
    RecoveryChunk(BroadcasterRecoveryChunk),
    RecoveryCatchUp(BroadcasterRecoveryCatchUp),
    RecoveryCommit(BroadcasterRecoveryCommit),
    Update(BroadcasterUpdateMessage),
    Heartbeat(BroadcasterHeartbeat),
    Progress(BroadcasterProgress),
}

impl BroadcasterPayload {
    pub const fn kind(&self) -> BroadcasterMessageKind {
        match self {
            Self::SnapshotStart(_) => BroadcasterMessageKind::SnapshotStart,
            Self::SnapshotChunk(_) => BroadcasterMessageKind::SnapshotChunk,
            Self::SnapshotEnd(_) => BroadcasterMessageKind::SnapshotEnd,
            Self::RecoveryStart(_) => BroadcasterMessageKind::RecoveryStart,
            Self::RecoveryChunk(_) => BroadcasterMessageKind::RecoveryChunk,
            Self::RecoveryCatchUp(_) => BroadcasterMessageKind::RecoveryCatchUp,
            Self::RecoveryCommit(_) => BroadcasterMessageKind::RecoveryCommit,
            Self::Update(_) => BroadcasterMessageKind::Update,
            Self::Heartbeat(_) => BroadcasterMessageKind::Heartbeat,
            Self::Progress(_) => BroadcasterMessageKind::Progress,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterSnapshotStart {
    pub snapshot_id: String,
    pub chain_id: u64,
    #[serde(deserialize_with = "deserialize_unique_backends")]
    pub backends: Vec<BroadcasterBackend>,
    pub total_chunks: u32,
}

impl BroadcasterSnapshotStart {
    pub fn new(
        snapshot_id: impl Into<String>,
        chain_id: u64,
        mut backends: Vec<BroadcasterBackend>,
        total_chunks: u32,
    ) -> Result<Self, BroadcasterContractError> {
        backends.sort();
        validate_snapshot_start_backends(&backends)?;
        Ok(Self {
            snapshot_id: snapshot_id.into(),
            chain_id,
            backends,
            total_chunks,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterSnapshotChunk {
    pub snapshot_id: String,
    pub chunk_index: u32,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_unique_snapshot_partitions"
    )]
    pub partitions: Vec<BroadcasterSnapshotPartition>,
}

impl BroadcasterSnapshotChunk {
    pub fn new(
        snapshot_id: impl Into<String>,
        chunk_index: u32,
        mut partitions: Vec<BroadcasterSnapshotPartition>,
    ) -> Result<Self, BroadcasterContractError> {
        partitions.sort_by_key(|partition| partition.backend);
        validate_snapshot_chunk_partitions(&partitions)?;
        Ok(Self {
            snapshot_id: snapshot_id.into(),
            chunk_index,
            partitions,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterSnapshotPartition {
    pub backend: BroadcasterBackend,
    pub block_number: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub messages: Vec<BroadcasterProtocolMessage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub states: Vec<BroadcasterStateEntry>,
    // BTreeMap keeps the wire output deterministic for snapshots, deltas, and golden tests.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub sync_statuses: BTreeMap<String, BroadcasterProtocolSyncStatus>,
}

impl BroadcasterSnapshotPartition {
    pub fn new(
        backend: BroadcasterBackend,
        block_number: u64,
        mut states: Vec<BroadcasterStateEntry>,
        sync_statuses: BTreeMap<String, BroadcasterProtocolSyncStatus>,
    ) -> Self {
        states.sort_by(|left, right| left.component_id.cmp(&right.component_id));
        Self {
            backend,
            block_number,
            messages: Vec::new(),
            states,
            sync_statuses,
        }
    }

    pub fn with_messages(
        backend: BroadcasterBackend,
        block_number: u64,
        messages: Vec<BroadcasterProtocolMessage>,
        sync_statuses: BTreeMap<String, BroadcasterProtocolSyncStatus>,
    ) -> Self {
        Self {
            backend,
            block_number,
            messages,
            states: Vec::new(),
            sync_statuses,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterSnapshotEnd {
    pub snapshot_id: String,
}

impl BroadcasterSnapshotEnd {
    pub fn new(snapshot_id: impl Into<String>) -> Self {
        Self {
            snapshot_id: snapshot_id.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterRecoveryManifest {
    pub recovery_id: String,
    pub target_state_version: u64,
    #[serde(deserialize_with = "deserialize_unique_recovery_backends")]
    pub backends: Vec<BroadcasterBackend>,
    pub chunk_count: u32,
    pub replacement_encoded_bytes: u64,
    pub chunk_encoded_bytes: Vec<u64>,
    pub chunk_digests: Vec<String>,
    pub replacement_digest: String,
    pub buffer_a_count: u32,
    pub commit_watermark: u64,
}

impl BroadcasterRecoveryManifest {
    #[expect(
        clippy::too_many_arguments,
        reason = "the recovery manifest fixes every value consumers validate before commit"
    )]
    pub fn new(
        recovery_id: impl Into<String>,
        target_state_version: u64,
        mut backends: Vec<BroadcasterBackend>,
        replacement_encoded_bytes: u64,
        chunk_encoded_bytes: Vec<u64>,
        chunk_digests: Vec<String>,
        replacement_digest: impl Into<String>,
        buffer_a_count: u32,
        commit_watermark: u64,
    ) -> Result<Self, BroadcasterContractError> {
        backends.sort();
        let chunk_count = u32::try_from(chunk_encoded_bytes.len()).map_err(|_| {
            BroadcasterContractError::RecoveryManifestInvalid {
                reason: "chunk count exceeds u32".to_string(),
            }
        })?;
        let manifest = Self {
            recovery_id: recovery_id.into(),
            target_state_version,
            backends,
            chunk_count,
            replacement_encoded_bytes,
            chunk_encoded_bytes,
            chunk_digests,
            replacement_digest: replacement_digest.into(),
            buffer_a_count,
            commit_watermark,
        };
        validate_recovery_manifest(&manifest)?;
        Ok(manifest)
    }

    pub fn validate(&self) -> Result<(), BroadcasterContractError> {
        validate_recovery_manifest(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterRecoveryStart {
    pub manifest: BroadcasterRecoveryManifest,
}

impl BroadcasterRecoveryStart {
    pub fn new(manifest: BroadcasterRecoveryManifest) -> Result<Self, BroadcasterContractError> {
        validate_recovery_manifest(&manifest)?;
        Ok(Self { manifest })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterRecoveryChunk {
    pub recovery_id: String,
    pub target_state_version: u64,
    #[serde(deserialize_with = "deserialize_unique_recovery_backends")]
    pub backends: Vec<BroadcasterBackend>,
    pub chunk_index: u32,
    pub encoded_bytes: u64,
    pub digest: String,
    pub payload_fragment: String,
}

impl BroadcasterRecoveryChunk {
    pub fn new(
        recovery_id: impl Into<String>,
        target_state_version: u64,
        mut backends: Vec<BroadcasterBackend>,
        chunk_index: u32,
        encoded_bytes: u64,
        digest: impl Into<String>,
        payload_fragment: impl Into<String>,
    ) -> Result<Self, BroadcasterContractError> {
        backends.sort();
        let chunk = Self {
            recovery_id: recovery_id.into(),
            target_state_version,
            backends,
            chunk_index,
            encoded_bytes,
            digest: digest.into(),
            payload_fragment: payload_fragment.into(),
        };
        validate_recovery_chunk(&chunk)?;
        Ok(chunk)
    }

    pub fn validate(&self) -> Result<(), BroadcasterContractError> {
        validate_recovery_chunk(self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterRecoveryCatchUp {
    pub recovery_id: String,
    pub target_state_version: u64,
    pub block_index: u32,
    pub update: BroadcasterUpdateMessage,
}

impl BroadcasterRecoveryCatchUp {
    pub fn new(
        recovery_id: impl Into<String>,
        target_state_version: u64,
        block_index: u32,
        update: BroadcasterUpdateMessage,
    ) -> Result<Self, BroadcasterContractError> {
        let catch_up = Self {
            recovery_id: recovery_id.into(),
            target_state_version,
            block_index,
            update,
        };
        validate_recovery_catch_up(&catch_up)?;
        Ok(catch_up)
    }

    pub fn validate(&self) -> Result<(), BroadcasterContractError> {
        validate_recovery_catch_up(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterRecoveryCommit {
    pub recovery_id: String,
    pub target_state_version: u64,
    #[serde(deserialize_with = "deserialize_unique_recovery_backends")]
    pub backends: Vec<BroadcasterBackend>,
    pub replacement_digest: String,
    pub buffer_a_count: u32,
    pub commit_watermark: u64,
}

impl BroadcasterRecoveryCommit {
    pub fn new(
        recovery_id: impl Into<String>,
        target_state_version: u64,
        mut backends: Vec<BroadcasterBackend>,
        replacement_digest: impl Into<String>,
        buffer_a_count: u32,
        commit_watermark: u64,
    ) -> Result<Self, BroadcasterContractError> {
        backends.sort();
        let commit = Self {
            recovery_id: recovery_id.into(),
            target_state_version,
            backends,
            replacement_digest: replacement_digest.into(),
            buffer_a_count,
            commit_watermark,
        };
        validate_recovery_commit(&commit)?;
        Ok(commit)
    }

    pub fn validate(&self) -> Result<(), BroadcasterContractError> {
        validate_recovery_commit(self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterUpdateMessage {
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_unique_update_partitions"
    )]
    pub partitions: Vec<BroadcasterUpdatePartition>,
}

impl BroadcasterUpdateMessage {
    pub fn new(
        mut partitions: Vec<BroadcasterUpdatePartition>,
    ) -> Result<Self, BroadcasterContractError> {
        partitions.sort_by_key(|partition| partition.backend);
        validate_update_partitions(&partitions)?;
        Ok(Self { partitions })
    }

    pub fn from_tycho_update(
        update: &TychoUpdate,
        known_backends: &HashMap<String, BroadcasterBackend>,
    ) -> Result<Self, BroadcasterContractError> {
        let mut partitions = BTreeMap::<BroadcasterBackend, UpdatePartitionBuilder>::new();

        for (component_id, component) in &update.new_pairs {
            let Some(state) = update.states.get(component_id) else {
                return Err(BroadcasterContractError::NewPairMissingState {
                    component_id: component_id.clone(),
                });
            };
            let backend = backend_for_component(component_id, component)?;
            partitions
                .entry(backend)
                .or_default()
                .new_pairs
                .push(BroadcasterStateEntry::new(
                    component_id.clone(),
                    component.clone(),
                    state.clone(),
                ));
        }

        for (component_id, state) in &update.states {
            if update.new_pairs.contains_key(component_id) {
                continue;
            }
            let Some(backend) = known_backends.get(component_id).copied() else {
                return Err(BroadcasterContractError::StateBackendMissing {
                    component_id: component_id.clone(),
                });
            };
            partitions
                .entry(backend)
                .or_default()
                .updated_states
                .push(BroadcasterStateDelta::new(
                    component_id.clone(),
                    backend,
                    state.clone(),
                ));
        }

        for (component_id, component) in &update.removed_pairs {
            let backend = backend_for_component(component_id, component)?;
            partitions
                .entry(backend)
                .or_default()
                .removed_pairs
                .push(BroadcasterRemovedPair::new(
                    component_id.clone(),
                    component.clone(),
                ));
        }

        for (protocol, status) in &update.sync_states {
            let backend = backend_for_sync_state(protocol)?;
            partitions.entry(backend).or_default().sync_statuses.insert(
                protocol.clone(),
                BroadcasterProtocolSyncStatus::from_synchronizer_state(status),
            );
        }

        let partitions = partitions
            .into_iter()
            .map(|(backend, partition)| {
                BroadcasterUpdatePartition::new(
                    backend,
                    update.block_number,
                    partition.new_pairs,
                    partition.updated_states,
                    partition.removed_pairs,
                    partition.sync_statuses,
                )
            })
            .collect();

        Self::new(partitions)
    }

    pub fn from_tycho_feed_message(
        feed: &FeedMessage<BlockHeader>,
    ) -> Result<Self, BroadcasterContractError> {
        let mut partitions = BTreeMap::<BroadcasterBackend, Vec<BroadcasterProtocolMessage>>::new();
        let mut sync_statuses =
            BTreeMap::<BroadcasterBackend, BTreeMap<String, BroadcasterProtocolSyncStatus>>::new();

        for (protocol, status) in &feed.sync_states {
            let backend = backend_for_sync_state(protocol)?;
            sync_statuses.entry(backend).or_default().insert(
                protocol.clone(),
                BroadcasterProtocolSyncStatus::from_synchronizer_state(status),
            );
        }

        for (protocol, message) in &feed.state_msgs {
            let backend = backend_for_sync_state(protocol)?;
            let sync_state = feed
                .sync_states
                .get(protocol)
                .cloned()
                .unwrap_or(SynchronizerState::Started);
            partitions
                .entry(backend)
                .or_default()
                .push(BroadcasterProtocolMessage::new(
                    protocol.clone(),
                    sync_state,
                    message.clone(),
                ));
        }

        let partition_backends = partitions
            .keys()
            .chain(sync_statuses.keys())
            .copied()
            .collect::<BTreeSet<_>>();
        let partitions = partition_backends
            .into_iter()
            .map(|backend| {
                let messages = partitions.remove(&backend).unwrap_or_default();
                let statuses = sync_statuses.remove(&backend).unwrap_or_default();
                let block_number = messages
                    .iter()
                    .map(|message| message.message.header.clone().block_number_or_timestamp())
                    .max()
                    .or_else(|| {
                        statuses
                            .values()
                            .filter_map(|status| status.block.as_ref())
                            .map(|block| block.number)
                            .max()
                    })
                    .unwrap_or_default();
                BroadcasterUpdatePartition::with_messages(backend, block_number, messages, statuses)
            })
            .collect();

        Self::new(partitions)
    }

    pub fn complete_native_block(&self) -> Option<u64> {
        self.partitions
            .iter()
            .find(|partition| partition.backend == BroadcasterBackend::Native)
            .and_then(BroadcasterUpdatePartition::complete_native_block)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterUpdatePartition {
    pub backend: BroadcasterBackend,
    pub block_number: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub messages: Vec<BroadcasterProtocolMessage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub new_pairs: Vec<BroadcasterStateEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub updated_states: Vec<BroadcasterStateDelta>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_pairs: Vec<BroadcasterRemovedPair>,
    // BTreeMap keeps the wire output deterministic for snapshots, deltas, and golden tests.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub sync_statuses: BTreeMap<String, BroadcasterProtocolSyncStatus>,
}

impl BroadcasterUpdatePartition {
    pub fn new(
        backend: BroadcasterBackend,
        block_number: u64,
        mut new_pairs: Vec<BroadcasterStateEntry>,
        mut updated_states: Vec<BroadcasterStateDelta>,
        mut removed_pairs: Vec<BroadcasterRemovedPair>,
        sync_statuses: BTreeMap<String, BroadcasterProtocolSyncStatus>,
    ) -> Self {
        new_pairs.sort_by(|left, right| left.component_id.cmp(&right.component_id));
        updated_states.sort_by(|left, right| left.component_id.cmp(&right.component_id));
        removed_pairs.sort_by(|left, right| left.component_id.cmp(&right.component_id));
        Self {
            backend,
            block_number,
            messages: Vec::new(),
            new_pairs,
            updated_states,
            removed_pairs,
            sync_statuses,
        }
    }

    pub fn with_messages(
        backend: BroadcasterBackend,
        block_number: u64,
        messages: Vec<BroadcasterProtocolMessage>,
        sync_statuses: BTreeMap<String, BroadcasterProtocolSyncStatus>,
    ) -> Self {
        Self {
            backend,
            block_number,
            messages,
            new_pairs: Vec::new(),
            updated_states: Vec::new(),
            removed_pairs: Vec::new(),
            sync_statuses,
        }
    }

    pub fn complete_native_block(&self) -> Option<u64> {
        (self.backend == BroadcasterBackend::Native)
            .then(|| {
                complete_broadcaster_partition_block(
                    self.block_number,
                    &self.messages,
                    &self.sync_statuses,
                )
            })
            .flatten()
    }

    fn is_empty(&self) -> bool {
        self.messages.is_empty()
            && self.new_pairs.is_empty()
            && self.updated_states.is_empty()
            && self.removed_pairs.is_empty()
            && self.sync_statuses.is_empty()
    }
}

pub fn complete_broadcaster_partition_block(
    block_number: u64,
    messages: &[BroadcasterProtocolMessage],
    sync_statuses: &BTreeMap<String, BroadcasterProtocolSyncStatus>,
) -> Option<u64> {
    if messages.is_empty() && sync_statuses.is_empty() {
        return None;
    }

    let mut expected_hash: Option<Bytes> = None;
    let mut observe = |number: u64, hash: &Bytes, partial_block_index: Option<u32>| {
        if number != block_number || partial_block_index.is_some() {
            return false;
        }
        match expected_hash {
            Some(ref expected) => expected == hash,
            None => {
                expected_hash = Some(hash.clone());
                true
            }
        }
    };

    for message in messages {
        if !observe(
            message.message.header.number,
            &message.message.header.hash,
            message.message.header.partial_block_index,
        ) {
            return None;
        }
        let SynchronizerState::Ready(sync_header) = &message.sync_state else {
            return None;
        };
        if !observe(
            sync_header.number,
            &sync_header.hash,
            sync_header.partial_block_index,
        ) {
            return None;
        }
    }
    for status in sync_statuses.values() {
        if status.kind != BroadcasterProtocolSyncStatusKind::Ready {
            return None;
        }
        let block = status.block.as_ref()?;
        if !observe(block.number, &block.hash, block.partial_block_index) {
            return None;
        }
    }
    Some(block_number)
}

/// Returns the common full block from installed, reassembled snapshot messages.
/// Every required protocol needs a message. Stream freshness does not invalidate
/// a full state already installed at that block, so sync states are ignored.
pub fn complete_broadcaster_snapshot_head(
    messages: &[BroadcasterProtocolMessage],
    required_protocols: &[ProtocolKind],
) -> Option<BlockIdentity> {
    ProtocolStateHeads::from_snapshot(required_protocols.to_vec(), messages).complete_head()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterProtocolMessage {
    /// Exact Tycho wire identity; selection converts canonical supported systems to ProtocolKind.
    pub protocol: String,
    pub sync_state: SynchronizerState,
    #[serde(with = "feed_dto_wire")]
    pub message: StateSyncMessage<BlockHeader>,
}

// Tycho's feed types no longer implement serde, so use its DTO conversion to preserve
// the historical feed JSON. Converting back drops db_committed_block_height, which
// the broadcaster does not consume.
mod feed_dto_wire {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use tycho_simulation::tycho_client::feed::{dto, synchronizer::StateSyncMessage, BlockHeader};

    pub fn serialize<S>(
        message: &StateSyncMessage<BlockHeader>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        dto::StateSyncMessage::from(message.clone()).serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<StateSyncMessage<BlockHeader>, D::Error>
    where
        D: Deserializer<'de>,
    {
        dto::StateSyncMessage::deserialize(deserializer).map(Into::into)
    }
}

impl BroadcasterProtocolMessage {
    pub fn new(
        protocol: impl Into<String>,
        sync_state: SynchronizerState,
        message: StateSyncMessage<BlockHeader>,
    ) -> Self {
        Self {
            protocol: protocol.into(),
            sync_state,
            message,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterHeartbeat {
    pub chain_id: u64,
    pub snapshot_id: String,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_unique_backend_heads"
    )]
    pub backend_heads: Vec<BroadcasterBackendHead>,
}

impl BroadcasterHeartbeat {
    pub fn new(
        chain_id: u64,
        snapshot_id: impl Into<String>,
        mut backend_heads: Vec<BroadcasterBackendHead>,
    ) -> Result<Self, BroadcasterContractError> {
        backend_heads.sort_by_key(|head| head.backend);
        validate_heartbeat_backend_heads(&backend_heads)?;
        Ok(Self {
            chain_id,
            snapshot_id: snapshot_id.into(),
            backend_heads,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterProgress {
    pub chain_id: u64,
    pub snapshot_id: String,
    #[serde(deserialize_with = "deserialize_unique_progress_backends")]
    pub backends: Vec<BroadcasterBackend>,
    pub reason: String,
}

impl BroadcasterProgress {
    pub fn new(
        chain_id: u64,
        snapshot_id: impl Into<String>,
        mut backends: Vec<BroadcasterBackend>,
        reason: impl Into<String>,
    ) -> Result<Self, BroadcasterContractError> {
        backends.sort();
        validate_progress_backends(&backends)?;
        let reason = reason.into();
        if reason.trim().is_empty() {
            return Err(BroadcasterContractError::ProgressReasonEmpty);
        }
        Ok(Self {
            chain_id,
            snapshot_id: snapshot_id.into(),
            backends,
            reason,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterBackendHead {
    pub backend: BroadcasterBackend,
    pub block_number: u64,
}

impl BroadcasterBackendHead {
    pub const fn new(backend: BroadcasterBackend, block_number: u64) -> Self {
        Self {
            backend,
            block_number,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterStateEntry {
    pub component_id: String,
    pub component: ProtocolComponent,
    #[serde(with = "state_wire")]
    pub state: Box<dyn ProtocolSim>,
}

impl BroadcasterStateEntry {
    pub fn new(
        component_id: impl Into<String>,
        component: ProtocolComponent,
        state: Box<dyn ProtocolSim>,
    ) -> Self {
        Self {
            component_id: component_id.into(),
            component,
            state,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterStateDelta {
    pub component_id: String,
    pub backend: BroadcasterBackend,
    #[serde(with = "state_wire")]
    pub state: Box<dyn ProtocolSim>,
}

impl BroadcasterStateDelta {
    pub fn new(
        component_id: impl Into<String>,
        backend: BroadcasterBackend,
        state: Box<dyn ProtocolSim>,
    ) -> Self {
        Self {
            component_id: component_id.into(),
            backend,
            state,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterRemovedPair {
    pub component_id: String,
    pub component: ProtocolComponent,
}

impl BroadcasterRemovedPair {
    pub fn new(component_id: impl Into<String>, component: ProtocolComponent) -> Self {
        Self {
            component_id: component_id.into(),
            component,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterProtocolSyncStatus {
    pub kind: BroadcasterProtocolSyncStatusKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block: Option<BroadcasterBlockRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl BroadcasterProtocolSyncStatus {
    pub fn from_synchronizer_state(state: &SynchronizerState) -> Self {
        match state {
            SynchronizerState::Started => Self {
                kind: BroadcasterProtocolSyncStatusKind::Started,
                block: None,
                reason: None,
            },
            SynchronizerState::Ready(block) => Self {
                kind: BroadcasterProtocolSyncStatusKind::Ready,
                block: Some(BroadcasterBlockRef::from(block)),
                reason: None,
            },
            SynchronizerState::Delayed(block) => Self {
                kind: BroadcasterProtocolSyncStatusKind::Delayed,
                block: Some(BroadcasterBlockRef::from(block)),
                reason: None,
            },
            SynchronizerState::Stale(block) => Self {
                kind: BroadcasterProtocolSyncStatusKind::Stale,
                block: Some(BroadcasterBlockRef::from(block)),
                reason: None,
            },
            SynchronizerState::Advanced(block) => Self {
                kind: BroadcasterProtocolSyncStatusKind::Advanced,
                block: Some(BroadcasterBlockRef::from(block)),
                reason: None,
            },
            SynchronizerState::Ended(reason) => Self {
                kind: BroadcasterProtocolSyncStatusKind::Ended,
                block: None,
                reason: Some(reason.clone()),
            },
        }
    }

    /// The Tycho synchronizer state this status was written from, the inverse of
    /// [`Self::from_synchronizer_state`]. A status missing the block or reason its kind
    /// requires is refused.
    pub fn to_synchronizer_state(&self) -> Result<SynchronizerState, BroadcasterContractError> {
        let incomplete = |missing: &'static str| BroadcasterContractError::IncompleteSyncStatus {
            kind: self.kind,
            missing,
        };
        let header = || {
            self.block
                .as_ref()
                .map(BroadcasterBlockRef::to_block_header)
                .ok_or_else(|| incomplete("block"))
        };
        Ok(match self.kind {
            BroadcasterProtocolSyncStatusKind::Started => SynchronizerState::Started,
            BroadcasterProtocolSyncStatusKind::Ready => SynchronizerState::Ready(header()?),
            BroadcasterProtocolSyncStatusKind::Delayed => SynchronizerState::Delayed(header()?),
            BroadcasterProtocolSyncStatusKind::Stale => SynchronizerState::Stale(header()?),
            BroadcasterProtocolSyncStatusKind::Advanced => SynchronizerState::Advanced(header()?),
            BroadcasterProtocolSyncStatusKind::Ended => {
                SynchronizerState::Ended(self.reason.clone().ok_or_else(|| incomplete("reason"))?)
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BroadcasterProtocolSyncStatusKind {
    Started,
    Ready,
    Delayed,
    Stale,
    Advanced,
    Ended,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BroadcasterBlockRef {
    pub hash: Bytes,
    pub number: u64,
    pub parent_hash: Bytes,
    pub revert: bool,
    pub timestamp: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_block_index: Option<u32>,
}

impl From<&BlockHeader> for BroadcasterBlockRef {
    fn from(block: &BlockHeader) -> Self {
        Self {
            hash: block.hash.clone(),
            number: block.number,
            parent_hash: block.parent_hash.clone(),
            revert: block.revert,
            timestamp: block.timestamp,
            partial_block_index: block.partial_block_index,
        }
    }
}

impl BroadcasterBlockRef {
    /// The Tycho block header this reference was written from.
    pub fn to_block_header(&self) -> BlockHeader {
        BlockHeader {
            hash: self.hash.clone(),
            number: self.number,
            parent_hash: self.parent_hash.clone(),
            revert: self.revert,
            timestamp: self.timestamp,
            partial_block_index: self.partial_block_index,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum BroadcasterSubscriptionState {
    #[default]
    AwaitingSnapshot,
    Snapshot {
        stream_id: String,
        chain_id: u64,
        snapshot_id: String,
        declared_backends: HashSet<BroadcasterBackend>,
        observed_backends: HashSet<BroadcasterBackend>,
        next_chunk_index: u32,
        total_chunks: u32,
    },
    Live {
        stream_id: String,
        chain_id: u64,
        snapshot_id: String,
        declared_backends: HashSet<BroadcasterBackend>,
    },
}

impl BroadcasterSubscriptionState {
    const fn label(&self) -> &'static str {
        match self {
            Self::AwaitingSnapshot => "awaiting_snapshot",
            Self::Snapshot { .. } => "snapshot",
            Self::Live { .. } => "live",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BroadcasterSubscriptionEvent {
    SnapshotStarted {
        snapshot_id: String,
    },
    SnapshotChunkAccepted {
        snapshot_id: String,
        chunk_index: u32,
    },
    SnapshotCompleted {
        snapshot_id: String,
    },
    UpdateAccepted,
    HeartbeatAccepted,
    ProgressAccepted,
}

#[derive(Debug, Clone)]
struct SnapshotObservationState {
    stream_id: String,
    chain_id: u64,
    snapshot_id: String,
    declared_backends: HashSet<BroadcasterBackend>,
    observed_backends: HashSet<BroadcasterBackend>,
    next_chunk_index: u32,
    total_chunks: u32,
}

#[derive(Debug, Clone, Default)]
pub struct BroadcasterSubscriptionTracker {
    state: BroadcasterSubscriptionState,
    next_message_seq: Option<u64>,
}

impl BroadcasterSubscriptionTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn state(&self) -> &BroadcasterSubscriptionState {
        &self.state
    }

    pub fn next_message_seq(&self) -> Option<u64> {
        self.next_message_seq
    }

    pub fn reset_for_reconnect(&mut self) {
        self.state = BroadcasterSubscriptionState::AwaitingSnapshot;
        self.next_message_seq = None;
    }

    pub fn align_live_replay_boundary(
        &mut self,
        boundary: &BroadcasterRedisReplayBoundary,
    ) -> Result<(), BroadcasterContractError> {
        let BroadcasterSubscriptionState::Live {
            stream_id,
            snapshot_id,
            ..
        } = &self.state
        else {
            return Err(
                BroadcasterContractError::RedisReplayBoundaryBeforeSnapshotComplete {
                    state: self.state.label(),
                },
            );
        };

        ensure_stream_id(stream_id, &boundary.stream_id)?;
        ensure_snapshot_id(snapshot_id, &boundary.snapshot_id)?;
        self.next_message_seq = Some(next_message_seq(boundary.exclusive_message_seq)?);
        Ok(())
    }

    pub fn skip_live_delta(
        &mut self,
        envelope: &BroadcasterEnvelope,
    ) -> Result<(), BroadcasterContractError> {
        let BroadcasterSubscriptionState::Live { stream_id, .. } = self.state.clone() else {
            return Err(
                BroadcasterContractError::RedisReplayBoundaryBeforeSnapshotComplete {
                    state: self.state.label(),
                },
            );
        };

        ensure_stream_id(&stream_id, &envelope.stream_id)?;
        ensure_message_seq(self.next_message_seq, envelope.message_seq)?;
        let next_seq = next_message_seq(envelope.message_seq)?;
        match &envelope.payload {
            BroadcasterPayload::SnapshotStart(_) => {
                Err(BroadcasterContractError::UnexpectedSnapshotStart {
                    state: self.state.label(),
                })
            }
            BroadcasterPayload::SnapshotChunk(_) => {
                Err(BroadcasterContractError::UnexpectedSnapshotChunk)
            }
            BroadcasterPayload::SnapshotEnd(_) => {
                Err(BroadcasterContractError::UnexpectedSnapshotEnd)
            }
            BroadcasterPayload::RecoveryStart(_)
            | BroadcasterPayload::RecoveryChunk(_)
            | BroadcasterPayload::RecoveryCatchUp(_)
            | BroadcasterPayload::RecoveryCommit(_) => {
                Err(BroadcasterContractError::UnexpectedRecoveryMessage {
                    kind: envelope.kind(),
                })
            }
            BroadcasterPayload::Update(_)
            | BroadcasterPayload::Heartbeat(_)
            | BroadcasterPayload::Progress(_) => {
                self.next_message_seq = Some(next_seq);
                Ok(())
            }
        }
    }

    pub fn observe(
        &mut self,
        envelope: &BroadcasterEnvelope,
    ) -> Result<BroadcasterSubscriptionEvent, BroadcasterContractError> {
        match self.state.clone() {
            BroadcasterSubscriptionState::AwaitingSnapshot => {
                self.observe_awaiting_snapshot(envelope)
            }
            BroadcasterSubscriptionState::Snapshot {
                stream_id,
                chain_id,
                snapshot_id,
                declared_backends,
                observed_backends,
                next_chunk_index,
                total_chunks,
            } => self.observe_snapshot(
                envelope,
                SnapshotObservationState {
                    stream_id,
                    chain_id,
                    snapshot_id,
                    declared_backends,
                    observed_backends,
                    next_chunk_index,
                    total_chunks,
                },
            ),
            BroadcasterSubscriptionState::Live {
                stream_id,
                chain_id,
                snapshot_id,
                declared_backends,
            } => self.observe_live(
                envelope,
                &stream_id,
                chain_id,
                &snapshot_id,
                declared_backends,
            ),
        }
    }

    fn observe_awaiting_snapshot(
        &mut self,
        envelope: &BroadcasterEnvelope,
    ) -> Result<BroadcasterSubscriptionEvent, BroadcasterContractError> {
        let BroadcasterPayload::SnapshotStart(start) = &envelope.payload else {
            return Err(BroadcasterContractError::ExpectedSnapshotStart {
                found: envelope.kind(),
            });
        };

        validate_snapshot_start_backends(&start.backends)?;
        let next_seq = next_message_seq(envelope.message_seq)?;
        self.state = BroadcasterSubscriptionState::Snapshot {
            stream_id: envelope.stream_id.clone(),
            chain_id: start.chain_id,
            snapshot_id: start.snapshot_id.clone(),
            declared_backends: start.backends.iter().copied().collect(),
            observed_backends: HashSet::new(),
            next_chunk_index: 0,
            total_chunks: start.total_chunks,
        };
        self.next_message_seq = Some(next_seq);
        Ok(BroadcasterSubscriptionEvent::SnapshotStarted {
            snapshot_id: start.snapshot_id.clone(),
        })
    }

    fn observe_snapshot(
        &mut self,
        envelope: &BroadcasterEnvelope,
        snapshot: SnapshotObservationState,
    ) -> Result<BroadcasterSubscriptionEvent, BroadcasterContractError> {
        let SnapshotObservationState {
            stream_id,
            chain_id,
            snapshot_id,
            declared_backends,
            observed_backends,
            next_chunk_index,
            total_chunks,
        } = snapshot;

        ensure_stream_id(&stream_id, &envelope.stream_id)?;
        ensure_message_seq(self.next_message_seq, envelope.message_seq)?;
        let next_seq = next_message_seq(envelope.message_seq)?;

        match &envelope.payload {
            BroadcasterPayload::SnapshotStart(_) => {
                Err(BroadcasterContractError::UnexpectedSnapshotStart {
                    state: self.state.label(),
                })
            }
            BroadcasterPayload::SnapshotChunk(chunk) => {
                if chunk.snapshot_id != snapshot_id {
                    return Err(BroadcasterContractError::UnexpectedSnapshotId {
                        expected: snapshot_id.clone(),
                        found: chunk.snapshot_id.clone(),
                    });
                }
                if next_chunk_index >= total_chunks {
                    return Err(BroadcasterContractError::ExtraSnapshotChunk {
                        total_chunks,
                        found: chunk.chunk_index,
                    });
                }
                validate_snapshot_chunk_partitions(&chunk.partitions)?;
                validate_declared_snapshot_chunk_backends(&chunk.partitions, &declared_backends)?;
                if chunk.chunk_index != next_chunk_index {
                    return Err(BroadcasterContractError::UnexpectedChunkIndex {
                        expected: next_chunk_index,
                        found: chunk.chunk_index,
                    });
                }
                let mut observed_backends = observed_backends;
                observed_backends
                    .extend(chunk.partitions.iter().map(|partition| partition.backend));
                self.state = BroadcasterSubscriptionState::Snapshot {
                    stream_id: stream_id.clone(),
                    chain_id,
                    snapshot_id: snapshot_id.clone(),
                    declared_backends,
                    observed_backends,
                    next_chunk_index: next_chunk_index + 1,
                    total_chunks,
                };
                self.next_message_seq = Some(next_seq);
                Ok(BroadcasterSubscriptionEvent::SnapshotChunkAccepted {
                    snapshot_id: chunk.snapshot_id.clone(),
                    chunk_index: chunk.chunk_index,
                })
            }
            BroadcasterPayload::SnapshotEnd(end) => {
                if end.snapshot_id != snapshot_id {
                    return Err(BroadcasterContractError::UnexpectedSnapshotId {
                        expected: snapshot_id.clone(),
                        found: end.snapshot_id.clone(),
                    });
                }
                if next_chunk_index != total_chunks {
                    return Err(BroadcasterContractError::SnapshotIncomplete {
                        expected_chunks: total_chunks,
                        observed_chunks: next_chunk_index,
                    });
                }
                ensure_all_declared_backends_observed(&declared_backends, &observed_backends)?;
                self.state = BroadcasterSubscriptionState::Live {
                    stream_id,
                    chain_id,
                    snapshot_id,
                    declared_backends,
                };
                self.next_message_seq = Some(next_seq);
                Ok(BroadcasterSubscriptionEvent::SnapshotCompleted {
                    snapshot_id: end.snapshot_id.clone(),
                })
            }
            BroadcasterPayload::RecoveryStart(_)
            | BroadcasterPayload::RecoveryChunk(_)
            | BroadcasterPayload::RecoveryCatchUp(_)
            | BroadcasterPayload::RecoveryCommit(_) => {
                Err(BroadcasterContractError::UnexpectedRecoveryMessage {
                    kind: envelope.kind(),
                })
            }
            BroadcasterPayload::Update(_) => {
                Err(BroadcasterContractError::UpdateBeforeSnapshotComplete)
            }
            BroadcasterPayload::Heartbeat(_) => {
                Err(BroadcasterContractError::HeartbeatBeforeSnapshotComplete)
            }
            BroadcasterPayload::Progress(_) => {
                Err(BroadcasterContractError::ProgressBeforeSnapshotComplete)
            }
        }
    }

    fn observe_live(
        &mut self,
        envelope: &BroadcasterEnvelope,
        stream_id: &str,
        chain_id: u64,
        snapshot_id: &str,
        declared_backends: HashSet<BroadcasterBackend>,
    ) -> Result<BroadcasterSubscriptionEvent, BroadcasterContractError> {
        ensure_stream_id(stream_id, &envelope.stream_id)?;
        ensure_message_seq(self.next_message_seq, envelope.message_seq)?;
        let next_seq = next_message_seq(envelope.message_seq)?;

        match &envelope.payload {
            BroadcasterPayload::SnapshotStart(_) => {
                Err(BroadcasterContractError::UnexpectedSnapshotStart {
                    state: self.state.label(),
                })
            }
            BroadcasterPayload::SnapshotChunk(_) => {
                Err(BroadcasterContractError::UnexpectedSnapshotChunk)
            }
            BroadcasterPayload::SnapshotEnd(_) => {
                Err(BroadcasterContractError::UnexpectedSnapshotEnd)
            }
            BroadcasterPayload::RecoveryStart(_)
            | BroadcasterPayload::RecoveryChunk(_)
            | BroadcasterPayload::RecoveryCatchUp(_)
            | BroadcasterPayload::RecoveryCommit(_) => {
                Err(BroadcasterContractError::UnexpectedRecoveryMessage {
                    kind: envelope.kind(),
                })
            }
            BroadcasterPayload::Update(update) => {
                validate_update_partitions(&update.partitions)?;
                validate_declared_update_backends(&update.partitions, &declared_backends)?;
                self.next_message_seq = Some(next_seq);
                Ok(BroadcasterSubscriptionEvent::UpdateAccepted)
            }
            BroadcasterPayload::Heartbeat(heartbeat) => {
                validate_heartbeat_backend_heads(&heartbeat.backend_heads)?;
                validate_declared_heartbeat_backends(&heartbeat.backend_heads, &declared_backends)?;
                ensure_chain_id(chain_id, heartbeat.chain_id)?;
                ensure_snapshot_id(snapshot_id, &heartbeat.snapshot_id)?;
                self.next_message_seq = Some(next_seq);
                Ok(BroadcasterSubscriptionEvent::HeartbeatAccepted)
            }
            BroadcasterPayload::Progress(progress) => {
                validate_progress_backends(&progress.backends)?;
                validate_declared_progress_backends(&progress.backends, &declared_backends)?;
                ensure_chain_id(chain_id, progress.chain_id)?;
                ensure_snapshot_id(snapshot_id, &progress.snapshot_id)?;
                self.next_message_seq = Some(next_seq);
                Ok(BroadcasterSubscriptionEvent::ProgressAccepted)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum BroadcasterContractError {
    #[error("expected snapshot_start, found {found}")]
    ExpectedSnapshotStart { found: BroadcasterMessageKind },
    #[error("unexpected stream id: expected {expected}, found {found}")]
    UnexpectedStreamId { expected: String, found: String },
    #[error("unexpected chain id: expected {expected}, found {found}")]
    UnexpectedChainId { expected: u64, found: u64 },
    #[error("unexpected message sequence: expected {expected}, found {found}")]
    UnexpectedMessageSeq { expected: u64, found: u64 },
    #[error("message sequence overflow at {message_seq}")]
    MessageSequenceOverflow { message_seq: u64 },
    #[error("unexpected snapshot_start while in {state}")]
    UnexpectedSnapshotStart { state: &'static str },
    #[error("unexpected snapshot_chunk while live")]
    UnexpectedSnapshotChunk,
    #[error("unexpected snapshot_end while live")]
    UnexpectedSnapshotEnd,
    #[error("unexpected {kind} outside a Redis recovery transaction")]
    UnexpectedRecoveryMessage { kind: BroadcasterMessageKind },
    #[error("unexpected snapshot id: expected {expected}, found {found}")]
    UnexpectedSnapshotId { expected: String, found: String },
    #[error("unexpected snapshot chunk index: expected {expected}, found {found}")]
    UnexpectedChunkIndex { expected: u32, found: u32 },
    #[error("a {kind:?} sync status without its {missing}")]
    IncompleteSyncStatus {
        kind: BroadcasterProtocolSyncStatusKind,
        missing: &'static str,
    },
    #[error("received extra snapshot chunk {found} after declared total of {total_chunks}")]
    ExtraSnapshotChunk { total_chunks: u32, found: u32 },
    #[error("snapshot incomplete: expected {expected_chunks} chunks, observed {observed_chunks}")]
    SnapshotIncomplete {
        expected_chunks: u32,
        observed_chunks: u32,
    },
    #[error("snapshot is missing declared backends: {}", backend_names(.missing))]
    MissingDeclaredSnapshotBackends { missing: Vec<BroadcasterBackend> },
    #[error("received update before snapshot bootstrap completed")]
    UpdateBeforeSnapshotComplete,
    #[error("received heartbeat before snapshot bootstrap completed")]
    HeartbeatBeforeSnapshotComplete,
    #[error("received progress before snapshot bootstrap completed")]
    ProgressBeforeSnapshotComplete,
    #[error(
        "redis replay boundary requires completed snapshot bootstrap, current state is {state}"
    )]
    RedisReplayBoundaryBeforeSnapshotComplete { state: &'static str },
    #[error("update message must contain at least one partition")]
    EmptyUpdate,
    #[error("progress reason must not be empty")]
    ProgressReasonEmpty,
    #[error("invalid broadcaster recovery payload: {reason}")]
    RecoveryManifestInvalid { reason: String },
    #[error("update partition for {backend:?} must contain state or sync data")]
    EmptyUpdatePartition { backend: BroadcasterBackend },
    #[error("duplicate backend entry {backend:?} in {context}")]
    DuplicateBackendEntry {
        context: &'static str,
        backend: BroadcasterBackend,
    },
    #[error("backend entry {backend:?} in {context} was not declared in snapshot_start.backends")]
    UndeclaredBackendEntry {
        context: &'static str,
        backend: BroadcasterBackend,
    },
    #[error("new pair {component_id} is missing its state payload")]
    NewPairMissingState { component_id: String },
    #[error("component {component_id} could not be classified for the broadcaster")]
    UnknownComponentProtocol { component_id: String },
    #[error("component {component_id} uses unsupported broadcaster protocol {protocol}")]
    UnsupportedComponentProtocol {
        component_id: String,
        protocol: String,
    },
    #[error("state {component_id} is missing a known broadcaster backend")]
    StateBackendMissing { component_id: String },
    #[error("sync state {protocol} could not be classified for the broadcaster")]
    UnknownSyncStateProtocol { protocol: String },
    #[error("sync state {protocol} uses an unsupported broadcaster backend")]
    UnsupportedSyncStateProtocol { protocol: String },
    #[error("{context} entry {entry} belongs to {entry_backend:?} but partition backend is {partition_backend:?}")]
    PartitionContentBackendMismatch {
        context: &'static str,
        entry: String,
        partition_backend: BroadcasterBackend,
        entry_backend: BroadcasterBackend,
    },
    #[error("redis stream field {field} must not be empty")]
    RedisEntryEmptyField { field: &'static str },
    #[error("redis stream field {field} is not allowed for this payload")]
    RedisEntryUnexpectedField { field: &'static str },
    #[error("unsupported redis schema version: {found}")]
    RedisUnsupportedSchemaVersion { found: String },
    #[error("redis {kind} entry requires snapshot_id")]
    RedisEntryMissingSnapshotId { kind: BroadcasterMessageKind },
    #[error("redis message_seq must start at 1")]
    RedisMessageSequenceZero,
    #[error("redis stream does not support {kind} payloads in V1")]
    RedisSnapshotPayloadUnsupported { kind: BroadcasterMessageKind },
    #[error("invalid redis backend_scope: {backend_scope}")]
    RedisBackendScopeInvalid { backend_scope: String },
    #[error("redis payload_json is invalid: {message}")]
    RedisPayloadJsonInvalid { message: String },
    #[error("redis payload kind mismatch: expected {expected}, found {found}")]
    RedisPayloadKindMismatch {
        expected: BroadcasterMessageKind,
        found: BroadcasterMessageKind,
    },
    #[error(
        "redis block_number mismatch: entry {entry_block_number}, payload {payload_block_number}"
    )]
    RedisBlockNumberMismatch {
        entry_block_number: u64,
        payload_block_number: u64,
    },
    #[error("redis observed_timestamp_ms mismatch: entry {entry_observed_timestamp_ms}, payload {payload_observed_timestamp_ms}")]
    RedisObservedTimestampMismatch {
        entry_observed_timestamp_ms: u64,
        payload_observed_timestamp_ms: u64,
    },
    #[error("invalid redis stream entry id: {entry_id}")]
    InvalidRedisEntryId { entry_id: String },
    #[error("token chain id mismatch: expected {expected}, got {actual}")]
    TokenChainMismatch { expected: u64, actual: u64 },
}

fn backend_names(backends: &[BroadcasterBackend]) -> String {
    backends
        .iter()
        .map(|backend| backend.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Default)]
struct UpdatePartitionBuilder {
    new_pairs: Vec<BroadcasterStateEntry>,
    updated_states: Vec<BroadcasterStateDelta>,
    removed_pairs: Vec<BroadcasterRemovedPair>,
    sync_statuses: BTreeMap<String, BroadcasterProtocolSyncStatus>,
}

fn ensure_stream_id(expected: &str, found: &str) -> Result<(), BroadcasterContractError> {
    if expected == found {
        Ok(())
    } else {
        Err(BroadcasterContractError::UnexpectedStreamId {
            expected: expected.to_string(),
            found: found.to_string(),
        })
    }
}

fn ensure_chain_id(expected: u64, found: u64) -> Result<(), BroadcasterContractError> {
    if expected == found {
        Ok(())
    } else {
        Err(BroadcasterContractError::UnexpectedChainId { expected, found })
    }
}

fn ensure_snapshot_id(expected: &str, found: &str) -> Result<(), BroadcasterContractError> {
    if expected == found {
        Ok(())
    } else {
        Err(BroadcasterContractError::UnexpectedSnapshotId {
            expected: expected.to_string(),
            found: found.to_string(),
        })
    }
}

fn ensure_message_seq(expected: Option<u64>, found: u64) -> Result<(), BroadcasterContractError> {
    if expected == Some(found) {
        Ok(())
    } else {
        Err(BroadcasterContractError::UnexpectedMessageSeq {
            expected: expected.unwrap_or(found),
            found,
        })
    }
}

fn next_message_seq(message_seq: u64) -> Result<u64, BroadcasterContractError> {
    message_seq
        .checked_add(1)
        .ok_or(BroadcasterContractError::MessageSequenceOverflow { message_seq })
}

fn backend_for_component(
    component_id: &str,
    component: &ProtocolComponent,
) -> Result<BroadcasterBackend, BroadcasterContractError> {
    let Some(kind) = ProtocolKind::from_component(component) else {
        return Err(BroadcasterContractError::UnknownComponentProtocol {
            component_id: component_id.to_string(),
        });
    };
    Ok(BroadcasterBackend::from_protocol_kind(kind))
}

fn backend_for_sync_state(protocol: &str) -> Result<BroadcasterBackend, BroadcasterContractError> {
    let Some(kind) = ProtocolKind::from_sync_state_key(protocol) else {
        return Err(BroadcasterContractError::UnknownSyncStateProtocol {
            protocol: protocol.to_string(),
        });
    };
    Ok(BroadcasterBackend::from_protocol_kind(kind))
}

fn deserialize_unique_backends<'de, D>(deserializer: D) -> Result<Vec<BroadcasterBackend>, D::Error>
where
    D: Deserializer<'de>,
{
    let mut backends = Vec::<BroadcasterBackend>::deserialize(deserializer)?;
    backends.sort();
    validate_snapshot_start_backends(&backends).map_err(de::Error::custom)?;
    Ok(backends)
}

fn deserialize_unique_snapshot_partitions<'de, D>(
    deserializer: D,
) -> Result<Vec<BroadcasterSnapshotPartition>, D::Error>
where
    D: Deserializer<'de>,
{
    let mut partitions = Vec::<BroadcasterSnapshotPartition>::deserialize(deserializer)?;
    partitions.sort_by_key(|partition| partition.backend);
    validate_snapshot_chunk_partitions(&partitions).map_err(de::Error::custom)?;
    Ok(partitions)
}

fn deserialize_unique_update_partitions<'de, D>(
    deserializer: D,
) -> Result<Vec<BroadcasterUpdatePartition>, D::Error>
where
    D: Deserializer<'de>,
{
    let mut partitions = Vec::<BroadcasterUpdatePartition>::deserialize(deserializer)?;
    partitions.sort_by_key(|partition| partition.backend);
    validate_update_partitions(&partitions).map_err(de::Error::custom)?;
    Ok(partitions)
}

fn deserialize_unique_backend_heads<'de, D>(
    deserializer: D,
) -> Result<Vec<BroadcasterBackendHead>, D::Error>
where
    D: Deserializer<'de>,
{
    let mut heads = Vec::<BroadcasterBackendHead>::deserialize(deserializer)?;
    heads.sort_by_key(|head| head.backend);
    validate_heartbeat_backend_heads(&heads).map_err(de::Error::custom)?;
    Ok(heads)
}

fn deserialize_unique_progress_backends<'de, D>(
    deserializer: D,
) -> Result<Vec<BroadcasterBackend>, D::Error>
where
    D: Deserializer<'de>,
{
    let mut backends = Vec::<BroadcasterBackend>::deserialize(deserializer)?;
    backends.sort();
    validate_progress_backends(&backends).map_err(de::Error::custom)?;
    Ok(backends)
}

fn deserialize_unique_recovery_backends<'de, D>(
    deserializer: D,
) -> Result<Vec<BroadcasterBackend>, D::Error>
where
    D: Deserializer<'de>,
{
    let mut backends = Vec::<BroadcasterBackend>::deserialize(deserializer)?;
    backends.sort();
    validate_recovery_backends(&backends).map_err(de::Error::custom)?;
    Ok(backends)
}

fn validate_recovery_manifest(
    manifest: &BroadcasterRecoveryManifest,
) -> Result<(), BroadcasterContractError> {
    require_recovery_text("recovery_id", &manifest.recovery_id)?;
    require_recovery_version(manifest.target_state_version)?;
    validate_recovery_backends(&manifest.backends)?;
    if manifest.chunk_count == 0 {
        return Err(recovery_error("chunk_count must be greater than zero"));
    }
    if manifest.chunk_count as usize != manifest.chunk_encoded_bytes.len() {
        return Err(recovery_error(
            "chunk_count does not match chunk_encoded_bytes",
        ));
    }
    if manifest.chunk_count as usize != manifest.chunk_digests.len() {
        return Err(recovery_error("chunk_count does not match chunk_digests"));
    }
    if manifest.replacement_encoded_bytes == 0 {
        return Err(recovery_error(
            "replacement_encoded_bytes must be greater than zero",
        ));
    }
    if manifest.chunk_encoded_bytes.contains(&0) {
        return Err(recovery_error(
            "chunk_encoded_bytes values must be greater than zero",
        ));
    }
    for digest in &manifest.chunk_digests {
        require_recovery_text("chunk_digest", digest)?;
    }
    require_recovery_text("replacement_digest", &manifest.replacement_digest)?;
    if manifest.commit_watermark == 0 {
        return Err(recovery_error("commit_watermark must be greater than zero"));
    }
    Ok(())
}

fn validate_recovery_chunk(
    chunk: &BroadcasterRecoveryChunk,
) -> Result<(), BroadcasterContractError> {
    require_recovery_text("recovery_id", &chunk.recovery_id)?;
    require_recovery_version(chunk.target_state_version)?;
    validate_recovery_backends(&chunk.backends)?;
    if chunk.encoded_bytes == 0 {
        return Err(recovery_error("encoded_bytes must be greater than zero"));
    }
    require_recovery_text("digest", &chunk.digest)?;
    require_recovery_text("payload_fragment", &chunk.payload_fragment)?;
    Ok(())
}

fn validate_recovery_catch_up(
    catch_up: &BroadcasterRecoveryCatchUp,
) -> Result<(), BroadcasterContractError> {
    require_recovery_text("recovery_id", &catch_up.recovery_id)?;
    require_recovery_version(catch_up.target_state_version)?;
    validate_update_partitions(&catch_up.update.partitions)
}

fn validate_recovery_commit(
    commit: &BroadcasterRecoveryCommit,
) -> Result<(), BroadcasterContractError> {
    require_recovery_text("recovery_id", &commit.recovery_id)?;
    require_recovery_version(commit.target_state_version)?;
    validate_recovery_backends(&commit.backends)?;
    require_recovery_text("replacement_digest", &commit.replacement_digest)?;
    if commit.commit_watermark == 0 {
        return Err(recovery_error("commit_watermark must be greater than zero"));
    }
    Ok(())
}

fn validate_recovery_backends(
    backends: &[BroadcasterBackend],
) -> Result<(), BroadcasterContractError> {
    if backends.is_empty() {
        return Err(recovery_error("backends must not be empty"));
    }
    validate_unique_backends("recovery.backends", backends)
}

fn require_recovery_version(target_state_version: u64) -> Result<(), BroadcasterContractError> {
    if target_state_version == 0 {
        Err(recovery_error(
            "target_state_version must be greater than zero",
        ))
    } else {
        Ok(())
    }
}

fn require_recovery_text(field: &'static str, value: &str) -> Result<(), BroadcasterContractError> {
    if value.trim().is_empty() {
        Err(recovery_error(format!("{field} must not be empty")))
    } else {
        Ok(())
    }
}

fn recovery_error(reason: impl Into<String>) -> BroadcasterContractError {
    BroadcasterContractError::RecoveryManifestInvalid {
        reason: reason.into(),
    }
}

fn validate_snapshot_start_backends(
    backends: &[BroadcasterBackend],
) -> Result<(), BroadcasterContractError> {
    validate_unique_backends("snapshot_start.backends", backends)
}

fn validate_snapshot_chunk_partitions(
    partitions: &[BroadcasterSnapshotPartition],
) -> Result<(), BroadcasterContractError> {
    validate_unique_partition_backends("snapshot_chunk.partitions", partitions)?;
    validate_snapshot_partition_contents(partitions)
}

fn validate_update_partitions(
    partitions: &[BroadcasterUpdatePartition],
) -> Result<(), BroadcasterContractError> {
    if partitions.is_empty() {
        return Err(BroadcasterContractError::EmptyUpdate);
    }
    validate_unique_update_backends("update.partitions", partitions)?;
    validate_non_empty_update_partitions(partitions)?;
    validate_update_partition_contents(partitions)
}

fn validate_heartbeat_backend_heads(
    heads: &[BroadcasterBackendHead],
) -> Result<(), BroadcasterContractError> {
    validate_unique_backend_heads("heartbeat.backend_heads", heads)
}

fn validate_progress_backends(
    backends: &[BroadcasterBackend],
) -> Result<(), BroadcasterContractError> {
    validate_unique_backends("progress.backends", backends)
}

fn validate_declared_snapshot_chunk_backends(
    partitions: &[BroadcasterSnapshotPartition],
    declared_backends: &HashSet<BroadcasterBackend>,
) -> Result<(), BroadcasterContractError> {
    validate_declared_backend_entries(
        "snapshot_chunk.partitions",
        partitions.iter().map(|partition| partition.backend),
        declared_backends,
    )
}

fn validate_declared_update_backends(
    partitions: &[BroadcasterUpdatePartition],
    declared_backends: &HashSet<BroadcasterBackend>,
) -> Result<(), BroadcasterContractError> {
    validate_declared_backend_entries(
        "update.partitions",
        partitions.iter().map(|partition| partition.backend),
        declared_backends,
    )
}

fn validate_declared_heartbeat_backends(
    heads: &[BroadcasterBackendHead],
    declared_backends: &HashSet<BroadcasterBackend>,
) -> Result<(), BroadcasterContractError> {
    validate_declared_backend_entries(
        "heartbeat.backend_heads",
        heads.iter().map(|head| head.backend),
        declared_backends,
    )
}

fn validate_declared_progress_backends(
    backends: &[BroadcasterBackend],
    declared_backends: &HashSet<BroadcasterBackend>,
) -> Result<(), BroadcasterContractError> {
    validate_declared_backend_entries(
        "progress.backends",
        backends.iter().copied(),
        declared_backends,
    )
}

fn validate_unique_backends(
    context: &'static str,
    backends: &[BroadcasterBackend],
) -> Result<(), BroadcasterContractError> {
    validate_unique_backend_entries(context, backends.iter().copied())
}

fn validate_unique_partition_backends(
    context: &'static str,
    partitions: &[BroadcasterSnapshotPartition],
) -> Result<(), BroadcasterContractError> {
    validate_unique_backend_entries(
        context,
        partitions.iter().map(|partition| partition.backend),
    )
}

fn validate_unique_update_backends(
    context: &'static str,
    partitions: &[BroadcasterUpdatePartition],
) -> Result<(), BroadcasterContractError> {
    validate_unique_backend_entries(
        context,
        partitions.iter().map(|partition| partition.backend),
    )
}

fn validate_non_empty_update_partitions(
    partitions: &[BroadcasterUpdatePartition],
) -> Result<(), BroadcasterContractError> {
    for partition in partitions {
        if partition.is_empty() {
            return Err(BroadcasterContractError::EmptyUpdatePartition {
                backend: partition.backend,
            });
        }
    }
    Ok(())
}

fn validate_unique_backend_heads(
    context: &'static str,
    heads: &[BroadcasterBackendHead],
) -> Result<(), BroadcasterContractError> {
    validate_unique_backend_entries(context, heads.iter().map(|head| head.backend))
}

fn validate_unique_backend_entries(
    context: &'static str,
    backends: impl IntoIterator<Item = BroadcasterBackend>,
) -> Result<(), BroadcasterContractError> {
    let mut seen = HashSet::new();
    for backend in backends {
        if !seen.insert(backend) {
            return Err(BroadcasterContractError::DuplicateBackendEntry { context, backend });
        }
    }
    Ok(())
}

fn validate_declared_backend_entries(
    context: &'static str,
    backends: impl IntoIterator<Item = BroadcasterBackend>,
    declared_backends: &HashSet<BroadcasterBackend>,
) -> Result<(), BroadcasterContractError> {
    for backend in backends {
        if !declared_backends.contains(&backend) {
            return Err(BroadcasterContractError::UndeclaredBackendEntry { context, backend });
        }
    }
    Ok(())
}

fn ensure_all_declared_backends_observed(
    declared_backends: &HashSet<BroadcasterBackend>,
    observed_backends: &HashSet<BroadcasterBackend>,
) -> Result<(), BroadcasterContractError> {
    let mut missing = declared_backends
        .difference(observed_backends)
        .copied()
        .collect::<Vec<_>>();
    missing.sort();
    if missing.is_empty() {
        Ok(())
    } else {
        Err(BroadcasterContractError::MissingDeclaredSnapshotBackends { missing })
    }
}

fn validate_snapshot_partition_contents(
    partitions: &[BroadcasterSnapshotPartition],
) -> Result<(), BroadcasterContractError> {
    for partition in partitions {
        for message in &partition.messages {
            let backend = backend_for_sync_state(&message.protocol)?;
            validate_partition_content_backend(
                "snapshot_chunk.partitions.messages",
                &message.protocol,
                partition.backend,
                backend,
            )?;
        }
        for state in &partition.states {
            let backend = backend_for_component(&state.component_id, &state.component)?;
            validate_partition_content_backend(
                "snapshot_chunk.partitions.states",
                &state.component_id,
                partition.backend,
                backend,
            )?;
        }
        for protocol in partition.sync_statuses.keys() {
            let backend = backend_for_sync_state(protocol)?;
            validate_partition_content_backend(
                "snapshot_chunk.partitions.sync_statuses",
                protocol,
                partition.backend,
                backend,
            )?;
        }
    }
    Ok(())
}

fn validate_update_partition_contents(
    partitions: &[BroadcasterUpdatePartition],
) -> Result<(), BroadcasterContractError> {
    for partition in partitions {
        for message in &partition.messages {
            let backend = backend_for_sync_state(&message.protocol)?;
            validate_partition_content_backend(
                "update.partitions.messages",
                &message.protocol,
                partition.backend,
                backend,
            )?;
        }
        for state in &partition.new_pairs {
            let backend = backend_for_component(&state.component_id, &state.component)?;
            validate_partition_content_backend(
                "update.partitions.new_pairs",
                &state.component_id,
                partition.backend,
                backend,
            )?;
        }
        for state in &partition.updated_states {
            // A state-only delta repeats the actual wire tag, even on legacy streams.
            if state.backend != partition.backend {
                return Err(BroadcasterContractError::PartitionContentBackendMismatch {
                    context: "update.partitions.updated_states",
                    entry: state.component_id.clone(),
                    partition_backend: partition.backend,
                    entry_backend: state.backend,
                });
            }
        }
        for removed in &partition.removed_pairs {
            let backend = backend_for_component(&removed.component_id, &removed.component)?;
            validate_partition_content_backend(
                "update.partitions.removed_pairs",
                &removed.component_id,
                partition.backend,
                backend,
            )?;
        }
        for protocol in partition.sync_statuses.keys() {
            let backend = backend_for_sync_state(protocol)?;
            validate_partition_content_backend(
                "update.partitions.sync_statuses",
                protocol,
                partition.backend,
                backend,
            )?;
        }
    }
    Ok(())
}

fn validate_partition_content_backend(
    context: &'static str,
    entry: &str,
    partition_backend: BroadcasterBackend,
    entry_backend: BroadcasterBackend,
) -> Result<(), BroadcasterContractError> {
    if partition_backend.accepts_canonical(entry_backend) {
        Ok(())
    } else {
        Err(BroadcasterContractError::PartitionContentBackendMismatch {
            context,
            entry: entry.to_string(),
            partition_backend,
            entry_backend,
        })
    }
}

#[cfg(test)]
mod test_support {
    use std::any::Any;
    use std::collections::{BTreeMap, HashMap};

    use anyhow::Result;
    use chrono::NaiveDateTime;
    use num_bigint::BigUint;
    use tycho_simulation::{
        protocol::models::ProtocolComponent,
        tycho_common::{
            dto::ProtocolStateDelta,
            models::{token::Token, Chain},
            simulation::{
                errors::{SimulationError, TransitionError},
                protocol_sim::{Balances, GetAmountOutResult, ProtocolSim},
            },
            Bytes,
        },
    };

    use super::{
        BroadcasterBackend, BroadcasterBackendHead, BroadcasterEnvelope, BroadcasterHeartbeat,
        BroadcasterPayload, BroadcasterRemovedPair, BroadcasterSnapshotChunk,
        BroadcasterSnapshotEnd, BroadcasterSnapshotPartition, BroadcasterSnapshotStart,
        BroadcasterStateDelta, BroadcasterStateEntry, BroadcasterUpdateMessage,
        BroadcasterUpdatePartition,
    };

    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    struct DummySim {
        label: String,
    }

    #[typetag::serde]
    impl ProtocolSim for DummySim {
        fn fee(&self) -> f64 {
            0.0
        }

        fn spot_price(&self, _base: &Token, _quote: &Token) -> Result<f64, SimulationError> {
            Ok(1.0)
        }

        fn get_amount_out(
            &self,
            amount_in: BigUint,
            _token_in: &Token,
            _token_out: &Token,
        ) -> Result<GetAmountOutResult, SimulationError> {
            Ok(GetAmountOutResult::new(
                amount_in,
                BigUint::default(),
                Box::new(self.clone()),
            ))
        }

        fn get_limits(
            &self,
            _sell_token: Bytes,
            _buy_token: Bytes,
        ) -> Result<(BigUint, BigUint), SimulationError> {
            Ok((BigUint::from(10u32), BigUint::from(20u32)))
        }

        fn delta_transition(
            &mut self,
            _delta: ProtocolStateDelta,
            _tokens: &HashMap<Bytes, Token>,
            _balances: &Balances,
        ) -> Result<(), TransitionError> {
            Ok(())
        }

        fn clone_box(&self) -> Box<dyn ProtocolSim> {
            Box::new(self.clone())
        }

        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }

        fn eq(&self, other: &dyn ProtocolSim) -> bool {
            other
                .as_any()
                .downcast_ref::<Self>()
                .is_some_and(|state| state == self)
        }
    }

    pub(super) fn snapshot_start_envelope(
        stream_id: &str,
        chain_id: u64,
        snapshot_id: &str,
        message_seq: u64,
        total_chunks: u32,
    ) -> Result<BroadcasterEnvelope> {
        snapshot_start_envelope_with_backends(
            stream_id,
            chain_id,
            snapshot_id,
            message_seq,
            total_chunks,
            vec![BroadcasterBackend::Vm, BroadcasterBackend::Native],
        )
    }

    pub(super) fn snapshot_start_envelope_with_backends(
        stream_id: &str,
        chain_id: u64,
        snapshot_id: &str,
        message_seq: u64,
        total_chunks: u32,
        backends: Vec<BroadcasterBackend>,
    ) -> Result<BroadcasterEnvelope> {
        Ok(BroadcasterEnvelope::new(
            stream_id,
            message_seq,
            BroadcasterPayload::SnapshotStart(BroadcasterSnapshotStart::new(
                snapshot_id,
                chain_id,
                backends,
                total_chunks,
            )?),
        ))
    }

    pub(super) fn snapshot_chunk_envelope_with_partitions(
        stream_id: &str,
        message_seq: u64,
        chunk_index: u32,
        partitions: Vec<BroadcasterSnapshotPartition>,
    ) -> Result<BroadcasterEnvelope> {
        Ok(BroadcasterEnvelope::new(
            stream_id,
            message_seq,
            BroadcasterPayload::SnapshotChunk(BroadcasterSnapshotChunk::new(
                "snapshot-1",
                chunk_index,
                partitions,
            )?),
        ))
    }

    pub(super) fn snapshot_end_envelope(stream_id: &str, message_seq: u64) -> BroadcasterEnvelope {
        BroadcasterEnvelope::new(
            stream_id,
            message_seq,
            BroadcasterPayload::SnapshotEnd(BroadcasterSnapshotEnd::new("snapshot-1")),
        )
    }

    pub(super) fn update_envelope(
        stream_id: &str,
        message_seq: u64,
    ) -> Result<BroadcasterEnvelope> {
        Ok(BroadcasterEnvelope::new(
            stream_id,
            message_seq,
            BroadcasterPayload::Update(BroadcasterUpdateMessage::new(vec![
                BroadcasterUpdatePartition::new(
                    BroadcasterBackend::Native,
                    124,
                    vec![BroadcasterStateEntry::new(
                        "pool-new",
                        protocol_component("pool-new", "uniswap_v2"),
                        dummy_state("update-new"),
                    )],
                    vec![BroadcasterStateDelta::new(
                        "pool-existing",
                        BroadcasterBackend::Native,
                        dummy_state("update-existing"),
                    )],
                    vec![BroadcasterRemovedPair::new(
                        "pool-removed",
                        protocol_component("pool-removed", "uniswap_v2"),
                    )],
                    BTreeMap::new(),
                ),
            ])?),
        ))
    }

    pub(super) fn heartbeat_envelope(
        stream_id: &str,
        chain_id: u64,
        snapshot_id: &str,
        message_seq: u64,
    ) -> Result<BroadcasterEnvelope> {
        Ok(BroadcasterEnvelope::new(
            stream_id,
            message_seq,
            BroadcasterPayload::Heartbeat(BroadcasterHeartbeat::new(
                chain_id,
                snapshot_id,
                vec![BroadcasterBackendHead::new(BroadcasterBackend::Native, 124)],
            )?),
        ))
    }

    pub(super) fn protocol_component(
        component_id: &str,
        protocol_system: &str,
    ) -> ProtocolComponent {
        let token_a = token(1, "USDC");
        let token_b = token(2, "WETH");
        ProtocolComponent::new(
            Bytes::from(component_id.as_bytes().to_vec()),
            protocol_system.to_string(),
            "pool".to_string(),
            Chain::Ethereum,
            vec![token_a, token_b],
            Vec::new(),
            HashMap::new(),
            Bytes::from(vec![0u8; 32]),
            NaiveDateTime::default(),
        )
    }

    fn token(seed: u8, symbol: &str) -> Token {
        let address = Bytes::from(vec![seed; 20]);
        Token::new(&address, symbol, 18, 0, &[Some(0)], Chain::Ethereum, 100)
    }

    pub(super) fn dummy_state(label: &str) -> Box<dyn ProtocolSim> {
        Box::new(DummySim {
            label: label.to_string(),
        })
    }

    pub(super) fn assert_dummy_state(state: &dyn ProtocolSim, expected_label: &str) {
        let dummy = state.as_any().downcast_ref::<DummySim>();
        assert!(dummy.is_some(), "expected DummySim state");
        let dummy = dummy.unwrap_or_else(|| unreachable!());
        assert_eq!(dummy.label, expected_label);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};

    use anyhow::{anyhow, Result};
    use tycho_simulation::{
        protocol::models::Update as TychoUpdate,
        tycho_client::feed::{
            synchronizer::{Snapshot, StateSyncMessage},
            BlockHeader, SynchronizerState,
        },
        tycho_common::{
            models::{token::Token, Chain},
            Bytes,
        },
    };

    use super::test_support::{
        assert_dummy_state, dummy_state, heartbeat_envelope, protocol_component,
        snapshot_chunk_envelope_with_partitions, snapshot_end_envelope, snapshot_start_envelope,
        snapshot_start_envelope_with_backends, update_envelope,
    };
    use super::{
        BlockIdentity, BroadcasterBackend, BroadcasterBackendHead, BroadcasterContractError,
        BroadcasterEnvelope, BroadcasterHeartbeat, BroadcasterPayload, BroadcasterProgress,
        BroadcasterProtocolMessage, BroadcasterProtocolSyncStatus,
        BroadcasterProtocolSyncStatusKind, BroadcasterRedisReplayBoundary, BroadcasterRemovedPair,
        BroadcasterSnapshotChunk, BroadcasterSnapshotPartition, BroadcasterSnapshotSessionResponse,
        BroadcasterSnapshotStart, BroadcasterStateDelta, BroadcasterStateEntry,
        BroadcasterSubscriptionEvent, BroadcasterSubscriptionState, BroadcasterSubscriptionTracker,
        BroadcasterTokenDto, BroadcasterTokenLookupRequest, BroadcasterTokenLookupResponse,
        BroadcasterTokenSnapshotResponse, BroadcasterUpdateMessage, BroadcasterUpdatePartition,
        ProtocolHeadUpdate, ProtocolKind, ProtocolStateHeads,
    };

    #[test]
    fn protocol_heads_follow_independent_updates_despite_older_stale_metadata() {
        let mut heads =
            ProtocolStateHeads::new(vec![ProtocolKind::UniswapV2, ProtocolKind::UniswapV3]);
        let first = raw_protocol_message_at_header("uniswap_v2", block_header(99, 1));
        heads.apply_messages(&[first]);
        assert_eq!(heads.complete_head(), None);

        let mut peer = raw_protocol_message_at_header("uniswap_v3", block_header(100, 2));
        peer.sync_state = SynchronizerState::Stale(block_header(99, 1));
        heads.apply_messages(&[peer]);
        assert_eq!(heads.complete_head(), None);

        let mut caught_up = raw_protocol_message_at_header("uniswap_v2", block_header(100, 2));
        caught_up.sync_state = SynchronizerState::Stale(block_header(99, 1));
        heads.apply_messages(&[caught_up]);
        assert_eq!(
            heads.complete_head(),
            Some(BlockIdentity {
                number: 100,
                hash: block_header(100, 2).hash,
            })
        );
    }

    #[test]
    fn protocol_heads_invalidate_partial_state_until_every_protocol_catches_up() -> Result<()> {
        let mut heads = ProtocolStateHeads::from_snapshot(
            vec![ProtocolKind::UniswapV2, ProtocolKind::UniswapV3],
            &[
                raw_protocol_message("uniswap_v2"),
                raw_protocol_message("uniswap_v3"),
            ],
        );
        assert!(heads.complete_head().is_some());
        let mut partial = raw_protocol_message_at_header("uniswap_v2", block_header(124, 2));
        partial.message.header.partial_block_index = Some(0);
        heads.apply_updates(&[ProtocolHeadUpdate::from_message(&partial)
            .ok_or_else(|| anyhow!("canonical partial update missing"))?]);
        assert_eq!(heads.complete_head(), None);

        let full = raw_protocol_message_at_header("uniswap_v2", block_header(124, 2));
        heads.apply_updates(&[ProtocolHeadUpdate::from_message(&full)
            .ok_or_else(|| anyhow!("canonical full update missing"))?]);
        assert_eq!(heads.complete_head(), None);
        heads.apply_messages(&[raw_protocol_message_at_header(
            "uniswap_v3",
            block_header(124, 2),
        )]);
        assert_eq!(
            heads.complete_head(),
            Some(BlockIdentity {
                number: 124,
                hash: block_header(124, 2).hash,
            })
        );
        Ok(())
    }

    #[test]
    fn protocol_heads_follow_same_height_replacements_in_application_order() -> Result<()> {
        let mut heads = ProtocolStateHeads::from_snapshot(
            vec![ProtocolKind::UniswapV2, ProtocolKind::UniswapV3],
            &[
                raw_protocol_message("uniswap_v2"),
                raw_protocol_message("uniswap_v3"),
            ],
        );
        let replacement = block_header(123, 2);
        heads.apply_messages(&[raw_protocol_message_at_header(
            "uniswap_v2",
            replacement.clone(),
        )]);
        assert_eq!(heads.complete_head(), None);
        heads.apply_updates(&[
            ProtocolHeadUpdate::from_message(&raw_protocol_message("uniswap_v3"))
                .ok_or_else(|| anyhow!("canonical original update missing"))?,
            ProtocolHeadUpdate::from_message(&raw_protocol_message_at_header(
                "uniswap_v3",
                replacement.clone(),
            ))
            .ok_or_else(|| anyhow!("canonical replacement update missing"))?,
        ]);
        assert_eq!(
            heads.complete_head(),
            Some(BlockIdentity {
                number: replacement.number,
                hash: replacement.hash
            })
        );
        Ok(())
    }

    #[test]
    fn protocol_heads_ignore_unselected_protocols_and_clear_installed_state() {
        let mut heads = ProtocolStateHeads::new(vec![ProtocolKind::UniswapV2]);
        let selected = raw_protocol_message("uniswap_v2");
        let mut unrelated =
            raw_protocol_message_at_header("unselected_protocol", block_header(124, 2));
        unrelated.message.header.partial_block_index = Some(0);
        heads.apply_messages(&[selected.clone(), unrelated.clone()]);
        let expected = Some(BlockIdentity {
            number: 123,
            hash: block_header(123, 1).hash,
        });
        assert_eq!(heads.complete_head(), expected);
        assert_eq!(ProtocolHeadUpdate::from_message(&unrelated), None);
        heads.apply_updates(&[ProtocolHeadUpdate {
            protocol: ProtocolKind::UniswapV3,
            head: None,
        }]);
        assert_eq!(heads.complete_head(), expected);

        heads.clear();
        assert_eq!(heads.complete_head(), None);
        heads.apply_messages(&[unrelated]);
        assert_eq!(heads.complete_head(), None);
        heads.apply_messages(&[selected]);
        assert_eq!(heads.complete_head(), expected);
        assert_eq!(ProtocolStateHeads::new(Vec::new()).complete_head(), None);
    }

    #[test]
    fn protocol_heads_never_install_unknown_or_normalized_wire_identities() {
        let mut heads = ProtocolStateHeads::new(vec![ProtocolKind::UniswapV2]);
        for name in ["Uniswap_V2", "uniswap-v2", "uniswap v2", "future_protocol"] {
            let message = raw_protocol_message(name);
            assert_eq!(ProtocolHeadUpdate::from_message(&message), None);
            heads.apply_messages(&[message]);
            assert_eq!(heads.complete_head(), None);
        }
        heads.apply_messages(&[raw_protocol_message("uniswap_v2")]);
        let installed = heads.complete_head();
        assert!(installed.is_some());
        let mut alias = raw_protocol_message("UNISWAP_V2");
        alias.message.header.partial_block_index = Some(0);
        heads.apply_messages(&[alias]);
        assert_eq!(heads.complete_head(), installed);
    }

    #[test]
    fn token_lookup_contract_uses_camel_case_shape() -> Result<()> {
        let address = Bytes::from([0x11_u8; 20]);
        let request = BroadcasterTokenLookupRequest {
            chain_id: 1,
            addresses: vec![address.clone()],
        };
        let json = serde_json::to_value(&request)?;

        assert_eq!(json["chainId"], 1);
        assert_eq!(
            json["addresses"][0],
            "0x1111111111111111111111111111111111111111"
        );
        assert!(json.get("chain_id").is_none());

        let response = BroadcasterTokenLookupResponse {
            tokens: vec![BroadcasterTokenDto::from(Token::new(
                &address,
                "TKN",
                18,
                7,
                &[Some(21_000)],
                Chain::Ethereum,
                75,
            ))],
            missing: vec![Bytes::from([0x22_u8; 20])],
        };
        let json = serde_json::to_value(&response)?;

        assert!(json["tokens"].is_array());
        assert_eq!(
            json["missing"][0],
            "0x2222222222222222222222222222222222222222"
        );
        assert_eq!(json["tokens"][0]["chainId"], 1);
        Ok(())
    }

    #[test]
    fn token_snapshot_contract_uses_camel_case_shape() -> Result<()> {
        let address = Bytes::from([0x12_u8; 20]);
        let response = BroadcasterTokenSnapshotResponse {
            chain_id: 1,
            tokens: vec![BroadcasterTokenDto::from(Token::new(
                &address,
                "TKN",
                18,
                7,
                &[Some(21_000)],
                Chain::Ethereum,
                75,
            ))],
        };
        let json = serde_json::to_value(&response)?;

        assert_eq!(json["chainId"], 1);
        assert_eq!(json["tokens"][0]["symbol"], "TKN");
        assert!(json.get("chain_id").is_none());
        Ok(())
    }

    #[test]
    fn snapshot_session_contract_uses_camel_case_shape() -> Result<()> {
        let response = BroadcasterSnapshotSessionResponse {
            chain_id: 1,
            session_id: 9,
            stream_id: "stream-1".to_string(),
            snapshot_id: "snapshot-1".to_string(),
            redis_replay_boundary: BroadcasterRedisReplayBoundary::new(
                "dsolver:broadcaster:test:events",
                "stream-1",
                "snapshot-1",
                1,
                7,
                11,
            )?,
            payload_count: 4,
            snapshot_chunk_count: 2,
            expires_in_ms: 300_000,
        };
        let json = serde_json::to_value(&response)?;

        assert_eq!(json["chainId"], 1);
        assert_eq!(json["sessionId"], 9);
        assert_eq!(json["streamId"], "stream-1");
        assert_eq!(json["snapshotId"], "snapshot-1");
        assert_eq!(
            json["redisReplayBoundary"]["streamKey"],
            "dsolver:broadcaster:test:events"
        );
        assert!(json["redisReplayBoundary"]
            .get("exclusiveEntryId")
            .is_none());
        assert_eq!(json["redisReplayBoundary"]["exclusiveMessageSeq"], 7);
        assert_eq!(json["payloadCount"], 4);
        assert_eq!(json["snapshotChunkCount"], 2);
        assert_eq!(json["expiresInMs"], 300_000);
        assert!(json.get("session_id").is_none());
        Ok(())
    }

    #[test]
    fn token_dto_round_trips_tycho_token_fields() -> Result<()> {
        let address = Bytes::from([0x33_u8; 20]);
        let token = Token::new(
            &address,
            "ROUND",
            6,
            15,
            &[Some(45_000), None],
            Chain::Ethereum,
            50,
        );

        let round_tripped = BroadcasterTokenDto::from(token.clone()).into_token(Chain::Ethereum)?;

        assert_eq!(round_tripped, token);
        Ok(())
    }

    #[test]
    fn snapshot_start_constructor_rejects_duplicate_backends() -> Result<()> {
        let Err(error) = BroadcasterSnapshotStart::new(
            "snapshot-1",
            8453,
            vec![
                BroadcasterBackend::Native,
                BroadcasterBackend::Vm,
                BroadcasterBackend::Native,
            ],
            2,
        ) else {
            return Err(anyhow!("duplicate backends should fail"));
        };

        assert_eq!(
            error,
            BroadcasterContractError::DuplicateBackendEntry {
                context: "snapshot_start.backends",
                backend: BroadcasterBackend::Native,
            }
        );
        Ok(())
    }

    #[test]
    fn snapshot_chunk_round_trips_protocol_states() -> Result<()> {
        let sync_statuses = BTreeMap::from([(
            "uniswap_v2".to_string(),
            BroadcasterProtocolSyncStatus::from_synchronizer_state(&SynchronizerState::Ready(
                block_header(123, 7),
            )),
        )]);
        let chunk = BroadcasterSnapshotChunk::new(
            "snapshot-1",
            0,
            vec![BroadcasterSnapshotPartition::new(
                BroadcasterBackend::Native,
                123,
                vec![BroadcasterStateEntry::new(
                    "pool-1",
                    protocol_component("pool-1", "uniswap_v2"),
                    dummy_state("native-new"),
                )],
                sync_statuses,
            )],
        )?;
        let envelope =
            BroadcasterEnvelope::new("stream-1", 11, BroadcasterPayload::SnapshotChunk(chunk));

        let decoded: BroadcasterEnvelope =
            serde_json::from_str(&serde_json::to_string(&envelope)?)?;

        let BroadcasterPayload::SnapshotChunk(chunk) = decoded.payload else {
            return Err(anyhow!("expected snapshot_chunk payload"));
        };
        assert_eq!(chunk.snapshot_id, "snapshot-1");
        assert_eq!(chunk.chunk_index, 0);
        assert_eq!(chunk.partitions.len(), 1);
        let partition = &chunk.partitions[0];
        assert_eq!(partition.backend, BroadcasterBackend::Native);
        assert_eq!(partition.block_number, 123);
        assert_eq!(partition.states.len(), 1);
        assert_dummy_state(partition.states[0].state.as_ref(), "native-new");
        assert_eq!(
            partition.sync_statuses["uniswap_v2"].kind,
            BroadcasterProtocolSyncStatusKind::Ready
        );
        Ok(())
    }

    #[test]
    fn update_from_tycho_update_splits_mixed_native_and_vm_content() -> Result<()> {
        let update = tycho_update();
        let message = BroadcasterUpdateMessage::from_tycho_update(&update, &known_backends())?;
        let envelope =
            BroadcasterEnvelope::new("stream-1", 13, BroadcasterPayload::Update(message));

        let decoded: BroadcasterEnvelope =
            serde_json::from_str(&serde_json::to_string(&envelope)?)?;

        let BroadcasterPayload::Update(update) = decoded.payload else {
            return Err(anyhow!("expected update payload"));
        };
        assert_eq!(update.partitions.len(), 2);

        let native = &update.partitions[0];
        assert_eq!(native.backend, BroadcasterBackend::Native);
        assert_eq!(native.new_pairs.len(), 1);
        assert_eq!(native.new_pairs[0].component_id, "pool-new");
        assert_eq!(native.updated_states.len(), 1);
        assert_eq!(
            native.updated_states[0].component_id,
            "pool-existing-native"
        );
        assert_eq!(native.updated_states[0].backend, BroadcasterBackend::Native);
        assert!(native.removed_pairs.is_empty());
        assert_eq!(
            native.sync_statuses["uniswap_v2"].kind,
            BroadcasterProtocolSyncStatusKind::Ready
        );

        let vm = &update.partitions[1];
        assert_eq!(vm.backend, BroadcasterBackend::Vm);
        assert!(vm.new_pairs.is_empty());
        assert_eq!(vm.updated_states.len(), 1);
        assert_eq!(vm.updated_states[0].component_id, "pool-existing-vm");
        assert_eq!(vm.updated_states[0].backend, BroadcasterBackend::Vm);
        assert_eq!(vm.removed_pairs.len(), 1);
        assert_eq!(vm.removed_pairs[0].component_id, "pool-removed");
        assert_eq!(
            vm.sync_statuses["vm:curve"].kind,
            BroadcasterProtocolSyncStatusKind::Advanced
        );
        Ok(())
    }

    #[test]
    fn direct_rfq_and_prop_amm_books_have_distinct_wire_partitions() -> Result<()> {
        for (protocol, backend) in [
            ("rfq:native", BroadcasterBackend::Rfq),
            ("rfq:bebop", BroadcasterBackend::Rfq),
            ("rfq:metric", BroadcasterBackend::PropAmm),
            ("pamm:baibai", BroadcasterBackend::PropAmm),
            ("pamm:elfomofi", BroadcasterBackend::PropAmm),
            ("pamm:hanji", BroadcasterBackend::PropAmm),
            ("pamm:liquidfi", BroadcasterBackend::PropAmm),
            ("pricelevelstream:jolt", BroadcasterBackend::PropAmm),
            ("baibai", BroadcasterBackend::PropAmm),
            ("pricelevelstream:bebop", BroadcasterBackend::PropAmm),
            (
                "pricelevelstream:0x6e27bb694393840e253262361b79187d4899e9cf",
                BroadcasterBackend::PropAmm,
            ),
        ] {
            assert_eq!(BroadcasterBackend::for_protocol(protocol), Some(backend));
            assert!(BroadcasterBackend::Rfq.accepts_protocol(protocol));
            let mut update = tycho_update();
            update
                .new_pairs
                .insert("book".into(), protocol_component("book", protocol));
            update
                .states
                .insert("book".into(), dummy_state("book-state"));
            let message = BroadcasterUpdateMessage::from_tycho_update(&update, &known_backends())?;
            let partition = message
                .partitions
                .iter()
                .find(|p| p.backend == backend)
                .ok_or_else(|| anyhow!("missing {backend} partition for {protocol}"))?;
            let wire =
                serde_json::to_value(BroadcasterUpdateMessage::new(vec![partition.clone()])?)?;
            let mut legacy = wire.clone();
            legacy["partitions"][0]["backend"] = "rfq".into();
            serde_json::from_value::<BroadcasterUpdateMessage>(legacy)?;
            let mut wrong = wire;
            wrong["partitions"][0]["backend"] = if backend == BroadcasterBackend::Rfq {
                "prop_amm"
            } else {
                "vm"
            }
            .into();
            assert!(serde_json::from_value::<BroadcasterUpdateMessage>(wrong).is_err());
        }
        for kind in ProtocolKind::ALL
            .iter()
            .filter(|kind| kind.titan_venue().is_some())
        {
            assert_eq!(
                BroadcasterBackend::for_protocol(kind.as_str()),
                Some(BroadcasterBackend::PropAmm)
            );
        }
        assert!(!BroadcasterBackend::PropAmm.accepts_protocol("rfq:bebop"));
        assert_eq!(
            BroadcasterBackend::for_protocol("pricelevelstream:unknown"),
            None
        );
        Ok(())
    }

    #[test]
    fn update_from_tycho_update_accepts_rfq_content() -> Result<()> {
        let mut update = tycho_update();
        update.new_pairs.insert(
            "pool-rfq".to_string(),
            protocol_component("pool-rfq", "rfq:hashflow"),
        );
        update
            .states
            .insert("pool-rfq".to_string(), dummy_state("rfq-state"));

        let message = BroadcasterUpdateMessage::from_tycho_update(&update, &known_backends())?;
        let rfq = message
            .partitions
            .iter()
            .find(|partition| partition.backend == BroadcasterBackend::Rfq)
            .ok_or_else(|| anyhow!("expected RFQ partition"))?;

        assert_eq!(rfq.new_pairs.len(), 1);
        assert_eq!(rfq.new_pairs[0].component_id, "pool-rfq");
        assert_dummy_state(rfq.new_pairs[0].state.as_ref(), "rfq-state");
        Ok(())
    }

    #[test]
    fn update_from_tycho_update_rejects_state_without_known_backend() -> Result<()> {
        let update = tycho_update();

        let Err(error) = BroadcasterUpdateMessage::from_tycho_update(&update, &HashMap::new())
        else {
            return Err(anyhow!("unknown state backend should fail"));
        };

        assert!(matches!(
            error,
            BroadcasterContractError::StateBackendMissing { .. }
        ));
        Ok(())
    }

    #[test]
    fn update_from_tycho_update_rejects_non_canonical_native_sync_state_keys() -> Result<()> {
        let mut update = tycho_update();
        update.sync_states.remove("uniswap_v2");
        update.sync_states.insert(
            "native:uniswap_v2".to_string(),
            SynchronizerState::Ready(block_header(123, 9)),
        );

        let Err(error) = BroadcasterUpdateMessage::from_tycho_update(&update, &known_backends())
        else {
            return Err(anyhow!("non-canonical sync state key should fail"));
        };

        assert_eq!(
            error,
            BroadcasterContractError::UnknownSyncStateProtocol {
                protocol: "native:uniswap_v2".to_string(),
            }
        );
        Ok(())
    }

    #[test]
    fn tracker_accepts_snapshot_bootstrap_then_live_messages() -> Result<()> {
        let mut tracker = BroadcasterSubscriptionTracker::new();

        let event = tracker.observe(&snapshot_start_envelope(
            "stream-1",
            8453,
            "snapshot-1",
            50,
            1,
        )?)?;
        assert_eq!(
            event,
            BroadcasterSubscriptionEvent::SnapshotStarted {
                snapshot_id: "snapshot-1".to_string(),
            }
        );

        let event = tracker.observe(&snapshot_chunk_envelope("stream-1", 51, 0)?)?;
        assert_eq!(
            event,
            BroadcasterSubscriptionEvent::SnapshotChunkAccepted {
                snapshot_id: "snapshot-1".to_string(),
                chunk_index: 0,
            }
        );

        let event = tracker.observe(&snapshot_end_envelope("stream-1", 52))?;
        assert_eq!(
            event,
            BroadcasterSubscriptionEvent::SnapshotCompleted {
                snapshot_id: "snapshot-1".to_string(),
            }
        );
        assert!(matches!(
            tracker.state(),
            BroadcasterSubscriptionState::Live { .. }
        ));

        assert_eq!(
            tracker.observe(&update_envelope("stream-1", 53)?)?,
            BroadcasterSubscriptionEvent::UpdateAccepted
        );
        assert_eq!(
            tracker.observe(&heartbeat_envelope("stream-1", 8453, "snapshot-1", 54)?)?,
            BroadcasterSubscriptionEvent::HeartbeatAccepted
        );
        assert_eq!(
            tracker.observe(&BroadcasterEnvelope::new(
                "stream-1",
                55,
                BroadcasterPayload::Progress(BroadcasterProgress::new(
                    8453,
                    "snapshot-1",
                    vec![BroadcasterBackend::Native],
                    "writer_promoted",
                )?),
            ))?,
            BroadcasterSubscriptionEvent::ProgressAccepted
        );
        assert_eq!(tracker.next_message_seq(), Some(56));

        Ok(())
    }

    #[test]
    fn tracker_can_rebase_live_sequence_to_redis_replay_boundary() -> Result<()> {
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope(
            "stream-1",
            8453,
            "snapshot-1",
            50,
            1,
        )?)?;
        tracker.observe(&snapshot_chunk_envelope("stream-1", 51, 0)?)?;
        tracker.observe(&snapshot_end_envelope("stream-1", 52))?;

        let boundary = BroadcasterRedisReplayBoundary::new(
            "redis-key".to_string(),
            "stream-1".to_string(),
            "snapshot-1".to_string(),
            1,
            99,
            0,
        )?;
        tracker.align_live_replay_boundary(&boundary)?;

        assert_eq!(tracker.next_message_seq(), Some(100));
        assert_eq!(
            tracker.observe(&update_envelope("stream-1", 100)?)?,
            BroadcasterSubscriptionEvent::UpdateAccepted
        );

        Ok(())
    }

    #[test]
    fn tracker_can_advance_sequence_for_skipped_live_delta() -> Result<()> {
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope(
            "stream-1",
            8453,
            "snapshot-1",
            50,
            1,
        )?)?;
        tracker.observe(&snapshot_chunk_envelope("stream-1", 51, 0)?)?;
        tracker.observe(&snapshot_end_envelope("stream-1", 52))?;

        tracker.skip_live_delta(&BroadcasterEnvelope::new(
            "stream-1",
            53,
            BroadcasterPayload::Update(BroadcasterUpdateMessage::new(vec![
                BroadcasterUpdatePartition::new(
                    BroadcasterBackend::Rfq,
                    124,
                    vec![BroadcasterStateEntry::new(
                        "pool-rfq",
                        protocol_component("pool-rfq", "rfq:hashflow"),
                        dummy_state("rfq"),
                    )],
                    Vec::new(),
                    Vec::new(),
                    BTreeMap::new(),
                ),
            ])?),
        ))?;

        assert_eq!(tracker.next_message_seq(), Some(54));
        assert_eq!(
            tracker.observe(&update_envelope("stream-1", 54)?)?,
            BroadcasterSubscriptionEvent::UpdateAccepted
        );
        Ok(())
    }

    #[test]
    fn tracker_rejects_duplicate_or_out_of_order_message_sequences() -> Result<()> {
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope(
            "stream-1",
            8453,
            "snapshot-1",
            10,
            1,
        )?)?;

        let Err(error) = tracker.observe(&snapshot_chunk_envelope("stream-1", 12, 0)?) else {
            return Err(anyhow!("skipping a message sequence should fail"));
        };
        assert_eq!(
            error,
            BroadcasterContractError::UnexpectedMessageSeq {
                expected: 11,
                found: 12,
            }
        );

        Ok(())
    }

    #[test]
    fn tracker_rejects_snapshot_end_before_all_chunks_arrive() -> Result<()> {
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope(
            "stream-1",
            8453,
            "snapshot-1",
            20,
            2,
        )?)?;
        tracker.observe(&snapshot_chunk_envelope("stream-1", 21, 0)?)?;

        let Err(error) = tracker.observe(&snapshot_end_envelope("stream-1", 22)) else {
            return Err(anyhow!("snapshot should stay incomplete"));
        };

        assert_eq!(
            error,
            BroadcasterContractError::SnapshotIncomplete {
                expected_chunks: 2,
                observed_chunks: 1,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(22));
        Ok(())
    }

    #[test]
    fn tracker_rejects_out_of_order_snapshot_chunks_without_advancing_sequence() -> Result<()> {
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope(
            "stream-1",
            8453,
            "snapshot-1",
            30,
            1,
        )?)?;

        let Err(error) = tracker.observe(&snapshot_chunk_envelope("stream-1", 31, 1)?) else {
            return Err(anyhow!("chunk index must advance in order"));
        };

        assert_eq!(
            error,
            BroadcasterContractError::UnexpectedChunkIndex {
                expected: 0,
                found: 1,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(31));
        assert_eq!(
            tracker.observe(&snapshot_chunk_envelope("stream-1", 31, 0)?)?,
            BroadcasterSubscriptionEvent::SnapshotChunkAccepted {
                snapshot_id: "snapshot-1".to_string(),
                chunk_index: 0,
            }
        );
        let Err(error) = tracker.observe(&snapshot_chunk_envelope("stream-1", 32, 1)?) else {
            return Err(anyhow!("extra snapshot chunk should fail immediately"));
        };
        assert_eq!(
            error,
            BroadcasterContractError::ExtraSnapshotChunk {
                total_chunks: 1,
                found: 1,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(32));
        assert_eq!(
            tracker.observe(&snapshot_end_envelope("stream-1", 32))?,
            BroadcasterSubscriptionEvent::SnapshotCompleted {
                snapshot_id: "snapshot-1".to_string(),
            }
        );
        Ok(())
    }

    #[test]
    fn tracker_rejects_empty_update_without_advancing_sequence() -> Result<()> {
        let Err(error) = BroadcasterUpdateMessage::new(Vec::new()) else {
            return Err(anyhow!("constructor should reject empty update"));
        };
        assert_eq!(error, BroadcasterContractError::EmptyUpdate);

        let serde_error = serde_json::from_value::<BroadcasterEnvelope>(serde_json::json!({
            "stream_id": "stream-1",
            "message_seq": 1,
            "kind": "update",
            "partitions": []
        }))
        .err()
        .map(|error| error.to_string())
        .unwrap_or_default();
        assert!(
            serde_error.contains("update message must contain at least one partition"),
            "serde should reject empty updates"
        );

        let mut tracker = ready_tracker()?;

        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            53,
            BroadcasterPayload::Update(BroadcasterUpdateMessage {
                partitions: Vec::new(),
            }),
        )) else {
            return Err(anyhow!("empty update should fail"));
        };

        assert_eq!(error, BroadcasterContractError::EmptyUpdate);
        assert_eq!(tracker.next_message_seq(), Some(53));
        assert_eq!(
            tracker.observe(&update_envelope("stream-1", 53)?)?,
            BroadcasterSubscriptionEvent::UpdateAccepted
        );
        Ok(())
    }

    #[test]
    fn serde_rejects_update_without_partitions() {
        let serde_error = serde_json::from_value::<BroadcasterEnvelope>(serde_json::json!({
            "stream_id": "stream-1",
            "message_seq": 1,
            "kind": "update"
        }))
        .err()
        .map(|error| error.to_string())
        .unwrap_or_default();

        assert!(
            serde_error.contains("missing field `partitions`"),
            "serde should reject updates that omit partitions"
        );
    }

    #[test]
    fn update_constructor_rejects_semantic_empty_partition() -> Result<()> {
        let Err(error) = BroadcasterUpdateMessage::new(vec![BroadcasterUpdatePartition::new(
            BroadcasterBackend::Native,
            123,
            Vec::new(),
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
        )]) else {
            return Err(anyhow!("semantic-empty partition should fail"));
        };

        assert_eq!(
            error,
            BroadcasterContractError::EmptyUpdatePartition {
                backend: BroadcasterBackend::Native,
            }
        );
        Ok(())
    }

    #[test]
    fn update_from_tycho_update_rejects_no_op_update() -> Result<()> {
        let update = TychoUpdate::new(123, HashMap::new(), HashMap::new());

        let Err(error) = BroadcasterUpdateMessage::from_tycho_update(&update, &known_backends())
        else {
            return Err(anyhow!("no-op update should fail"));
        };

        assert_eq!(error, BroadcasterContractError::EmptyUpdate);
        Ok(())
    }

    #[test]
    fn serde_rejects_semantic_empty_update_partition() {
        let value = serde_json::json!({
            "stream_id": "stream-1",
            "message_seq": 1,
            "kind": "update",
            "partitions": [
                {"backend": "native", "blockNumber": 1}
            ]
        });

        let error = serde_json::from_value::<BroadcasterEnvelope>(value).err();
        assert!(
            error.is_some(),
            "semantic-empty update partition should fail"
        );
        let error = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(error.contains("update partition for Native must contain state or sync data"));
    }

    #[test]
    fn tracker_rejects_semantic_empty_update_partition_without_advancing_sequence() -> Result<()> {
        let mut tracker = ready_tracker()?;

        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            53,
            BroadcasterPayload::Update(BroadcasterUpdateMessage {
                partitions: vec![BroadcasterUpdatePartition::new(
                    BroadcasterBackend::Native,
                    124,
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    BTreeMap::new(),
                )],
            }),
        )) else {
            return Err(anyhow!("semantic-empty update should fail"));
        };

        assert_eq!(
            error,
            BroadcasterContractError::EmptyUpdatePartition {
                backend: BroadcasterBackend::Native,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(53));
        assert_eq!(
            tracker.observe(&update_envelope("stream-1", 53)?)?,
            BroadcasterSubscriptionEvent::UpdateAccepted
        );
        Ok(())
    }

    #[test]
    fn tracker_requires_reconnect_reset_before_a_fresh_snapshot() -> Result<()> {
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope_with_backends(
            "stream-1",
            8453,
            "snapshot-1",
            40,
            0,
            Vec::new(),
        )?)?;
        tracker.observe(&snapshot_end_envelope("stream-1", 41))?;

        let Err(error) = tracker.observe(&snapshot_start_envelope_with_backends(
            "stream-1",
            8453,
            "snapshot-1",
            42,
            0,
            Vec::new(),
        )?) else {
            return Err(anyhow!("fresh snapshot should require reconnect reset"));
        };
        assert_eq!(
            error,
            BroadcasterContractError::UnexpectedSnapshotStart { state: "live" }
        );

        tracker.reset_for_reconnect();
        assert!(matches!(
            tracker.state(),
            BroadcasterSubscriptionState::AwaitingSnapshot
        ));
        assert_eq!(
            tracker.observe(&snapshot_start_envelope_with_backends(
                "stream-1",
                8453,
                "snapshot-1",
                42,
                0,
                Vec::new(),
            )?)?,
            BroadcasterSubscriptionEvent::SnapshotStarted {
                snapshot_id: "snapshot-1".to_string(),
            }
        );

        Ok(())
    }

    #[test]
    fn tracker_rejects_heartbeat_before_snapshot_complete() -> Result<()> {
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope(
            "stream-1",
            8453,
            "snapshot-1",
            60,
            1,
        )?)?;

        let Err(error) = tracker.observe(&heartbeat_envelope("stream-1", 8453, "snapshot-1", 61)?)
        else {
            return Err(anyhow!("heartbeat should not arrive during bootstrap"));
        };

        assert_eq!(
            error,
            BroadcasterContractError::HeartbeatBeforeSnapshotComplete
        );
        Ok(())
    }

    #[test]
    fn tracker_rejects_live_heartbeat_with_wrong_snapshot_id() -> Result<()> {
        let mut tracker = ready_tracker()?;

        let Err(error) = tracker.observe(&heartbeat_envelope("stream-1", 8453, "snapshot-2", 53)?)
        else {
            return Err(anyhow!("heartbeat snapshot should match"));
        };

        assert_eq!(
            error,
            BroadcasterContractError::UnexpectedSnapshotId {
                expected: "snapshot-1".to_string(),
                found: "snapshot-2".to_string(),
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(53));
        Ok(())
    }

    #[test]
    fn tracker_rejects_live_heartbeat_with_wrong_chain_id() -> Result<()> {
        let mut tracker = ready_tracker()?;

        let Err(error) = tracker.observe(&heartbeat_envelope("stream-1", 1, "snapshot-1", 53)?)
        else {
            return Err(anyhow!("heartbeat chain should match"));
        };

        assert_eq!(
            error,
            BroadcasterContractError::UnexpectedChainId {
                expected: 8453,
                found: 1,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(53));
        Ok(())
    }

    #[test]
    fn tracker_rejects_invalid_backend_contracts_without_advancing_sequence() -> Result<()> {
        assert_missing_declared_snapshot_backends_rejected()?;
        assert_undeclared_backend_entries_rejected()?;
        Ok(())
    }

    #[test]
    fn serde_rejects_duplicate_snapshot_start_backends() -> Result<()> {
        let value = serde_json::json!({
            "stream_id": "stream-1",
            "message_seq": 1,
            "kind": "snapshot_start",
            "snapshotId": "snapshot-1",
            "chainId": 8453,
            "backends": ["native", "native"],
            "totalChunks": 1
        });

        let error = serde_json::from_value::<BroadcasterEnvelope>(value).err();
        assert!(error.is_some(), "duplicate backends should fail");
        let error = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(error.contains("duplicate backend entry Native"));
        let mut tracker = BroadcasterSubscriptionTracker::new();
        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            1,
            BroadcasterPayload::SnapshotStart(BroadcasterSnapshotStart {
                snapshot_id: "snapshot-1".to_string(),
                chain_id: 8453,
                backends: vec![BroadcasterBackend::Native, BroadcasterBackend::Native],
                total_chunks: 1,
            }),
        )) else {
            return Err(anyhow!("tracker should reject duplicate snapshot backends"));
        };
        assert_eq!(
            error,
            BroadcasterContractError::DuplicateBackendEntry {
                context: "snapshot_start.backends",
                backend: BroadcasterBackend::Native,
            }
        );
        assert_eq!(tracker.next_message_seq(), None);
        assert!(matches!(
            tracker.state(),
            BroadcasterSubscriptionState::AwaitingSnapshot
        ));
        Ok(())
    }

    #[test]
    fn serde_rejects_duplicate_snapshot_chunk_partitions() -> Result<()> {
        let value = serde_json::json!({
            "stream_id": "stream-1",
            "message_seq": 1,
            "kind": "snapshot_chunk",
            "snapshotId": "snapshot-1",
            "chunkIndex": 0,
            "partitions": [
                {"backend": "native", "blockNumber": 1, "states": [], "syncStatuses": {}},
                {"backend": "native", "blockNumber": 2, "states": [], "syncStatuses": {}}
            ]
        });

        let error = serde_json::from_value::<BroadcasterEnvelope>(value).err();
        assert!(error.is_some(), "duplicate partitions should fail");
        let error = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(error.contains("duplicate backend entry Native"));
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope(
            "stream-1",
            8453,
            "snapshot-1",
            1,
            1,
        )?)?;
        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            2,
            BroadcasterPayload::SnapshotChunk(BroadcasterSnapshotChunk {
                snapshot_id: "snapshot-1".to_string(),
                chunk_index: 0,
                partitions: vec![
                    BroadcasterSnapshotPartition::new(
                        BroadcasterBackend::Native,
                        1,
                        Vec::new(),
                        BTreeMap::new(),
                    ),
                    BroadcasterSnapshotPartition::new(
                        BroadcasterBackend::Native,
                        2,
                        Vec::new(),
                        BTreeMap::new(),
                    ),
                ],
            }),
        )) else {
            return Err(anyhow!(
                "tracker should reject duplicate snapshot partitions"
            ));
        };
        assert_eq!(
            error,
            BroadcasterContractError::DuplicateBackendEntry {
                context: "snapshot_chunk.partitions",
                backend: BroadcasterBackend::Native,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(2));
        assert_eq!(
            tracker.observe(&snapshot_chunk_envelope("stream-1", 2, 0)?)?,
            BroadcasterSubscriptionEvent::SnapshotChunkAccepted {
                snapshot_id: "snapshot-1".to_string(),
                chunk_index: 0,
            }
        );
        assert_snapshot_partition_content_mismatch_rejected()?;
        Ok(())
    }

    #[test]
    fn serde_rejects_duplicate_update_partitions() -> Result<()> {
        let value = serde_json::json!({
            "stream_id": "stream-1",
            "message_seq": 1,
            "kind": "update",
            "partitions": [
                {"backend": "vm", "blockNumber": 1, "updatedStates": []},
                {"backend": "vm", "blockNumber": 2, "updatedStates": []}
            ]
        });

        let error = serde_json::from_value::<BroadcasterEnvelope>(value).err();
        assert!(error.is_some(), "duplicate update partitions should fail");
        let error = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(error.contains("duplicate backend entry Vm"));
        let mut tracker = ready_tracker()?;
        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            53,
            BroadcasterPayload::Update(BroadcasterUpdateMessage {
                partitions: vec![
                    BroadcasterUpdatePartition::new(
                        BroadcasterBackend::Vm,
                        1,
                        Vec::new(),
                        vec![BroadcasterStateDelta::new(
                            "pool-vm-1",
                            BroadcasterBackend::Vm,
                            dummy_state("vm-1"),
                        )],
                        Vec::new(),
                        BTreeMap::new(),
                    ),
                    BroadcasterUpdatePartition::new(
                        BroadcasterBackend::Vm,
                        2,
                        Vec::new(),
                        vec![BroadcasterStateDelta::new(
                            "pool-vm-2",
                            BroadcasterBackend::Vm,
                            dummy_state("vm-2"),
                        )],
                        Vec::new(),
                        BTreeMap::new(),
                    ),
                ],
            }),
        )) else {
            return Err(anyhow!("tracker should reject duplicate update partitions"));
        };
        assert_eq!(
            error,
            BroadcasterContractError::DuplicateBackendEntry {
                context: "update.partitions",
                backend: BroadcasterBackend::Vm,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(53));
        assert_eq!(
            tracker.observe(&update_envelope("stream-1", 53)?)?,
            BroadcasterSubscriptionEvent::UpdateAccepted
        );
        assert_update_partition_content_mismatches_rejected(&mut tracker)?;
        Ok(())
    }

    #[test]
    fn serde_rejects_duplicate_heartbeat_heads() -> Result<()> {
        let value = serde_json::json!({
            "stream_id": "stream-1",
            "message_seq": 1,
            "kind": "heartbeat",
            "chainId": 8453,
            "snapshotId": "snapshot-1",
            "backendHeads": [
                {"backend": "native", "blockNumber": 1},
                {"backend": "native", "blockNumber": 2}
            ]
        });

        let error = serde_json::from_value::<BroadcasterEnvelope>(value).err();
        assert!(error.is_some(), "duplicate heartbeat heads should fail");
        let error = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(error.contains("duplicate backend entry Native"));
        let mut tracker = ready_tracker()?;
        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            53,
            BroadcasterPayload::Heartbeat(BroadcasterHeartbeat {
                chain_id: 8453,
                snapshot_id: "snapshot-1".to_string(),
                backend_heads: vec![
                    BroadcasterBackendHead::new(BroadcasterBackend::Native, 1),
                    BroadcasterBackendHead::new(BroadcasterBackend::Native, 2),
                ],
            }),
        )) else {
            return Err(anyhow!("tracker should reject duplicate heartbeat heads"));
        };
        assert_eq!(
            error,
            BroadcasterContractError::DuplicateBackendEntry {
                context: "heartbeat.backend_heads",
                backend: BroadcasterBackend::Native,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(53));
        assert_eq!(
            tracker.observe(&heartbeat_envelope("stream-1", 8453, "snapshot-1", 53)?)?,
            BroadcasterSubscriptionEvent::HeartbeatAccepted
        );
        Ok(())
    }

    fn assert_missing_declared_snapshot_backends_rejected() -> Result<()> {
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope(
            "stream-1",
            8453,
            "snapshot-1",
            70,
            1,
        )?)?;
        tracker.observe(&snapshot_chunk_envelope_with_partitions(
            "stream-1",
            71,
            0,
            vec![native_snapshot_partition()],
        )?)?;

        let Err(error) = tracker.observe(&snapshot_end_envelope("stream-1", 72)) else {
            return Err(anyhow!("snapshot_end should require all declared backends"));
        };
        assert_eq!(
            error,
            BroadcasterContractError::MissingDeclaredSnapshotBackends {
                missing: vec![BroadcasterBackend::Vm],
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(72));
        Ok(())
    }

    fn assert_undeclared_backend_entries_rejected() -> Result<()> {
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope_with_backends(
            "stream-1",
            8453,
            "snapshot-1",
            70,
            1,
            vec![BroadcasterBackend::Native],
        )?)?;

        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            71,
            BroadcasterPayload::SnapshotChunk(BroadcasterSnapshotChunk {
                snapshot_id: "snapshot-1".to_string(),
                chunk_index: 0,
                partitions: vec![BroadcasterSnapshotPartition::new(
                    BroadcasterBackend::Vm,
                    123,
                    vec![BroadcasterStateEntry::new(
                        "pool-vm",
                        protocol_component("pool-vm", "vm:curve"),
                        dummy_state("vm-state"),
                    )],
                    BTreeMap::new(),
                )],
            }),
        )) else {
            return Err(anyhow!("snapshot chunk backend should be declared"));
        };
        assert_eq!(
            error,
            BroadcasterContractError::UndeclaredBackendEntry {
                context: "snapshot_chunk.partitions",
                backend: BroadcasterBackend::Vm,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(71));
        tracker.observe(&snapshot_chunk_envelope_with_partitions(
            "stream-1",
            71,
            0,
            vec![native_snapshot_partition()],
        )?)?;
        tracker.observe(&snapshot_end_envelope("stream-1", 72))?;

        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            73,
            BroadcasterPayload::Update(BroadcasterUpdateMessage {
                partitions: vec![BroadcasterUpdatePartition::new(
                    BroadcasterBackend::Vm,
                    124,
                    Vec::new(),
                    vec![BroadcasterStateDelta::new(
                        "pool-vm",
                        BroadcasterBackend::Vm,
                        dummy_state("vm-update"),
                    )],
                    Vec::new(),
                    BTreeMap::new(),
                )],
            }),
        )) else {
            return Err(anyhow!("update backend should be declared"));
        };
        assert_eq!(
            error,
            BroadcasterContractError::UndeclaredBackendEntry {
                context: "update.partitions",
                backend: BroadcasterBackend::Vm,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(73));
        tracker.observe(&update_envelope("stream-1", 73)?)?;

        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            74,
            BroadcasterPayload::Heartbeat(BroadcasterHeartbeat {
                chain_id: 8453,
                snapshot_id: "snapshot-1".to_string(),
                backend_heads: vec![BroadcasterBackendHead::new(BroadcasterBackend::Vm, 124)],
            }),
        )) else {
            return Err(anyhow!("heartbeat backend should be declared"));
        };
        assert_eq!(
            error,
            BroadcasterContractError::UndeclaredBackendEntry {
                context: "heartbeat.backend_heads",
                backend: BroadcasterBackend::Vm,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(74));
        assert_eq!(
            tracker.observe(&heartbeat_envelope("stream-1", 8453, "snapshot-1", 74)?)?,
            BroadcasterSubscriptionEvent::HeartbeatAccepted
        );
        Ok(())
    }

    fn assert_snapshot_partition_content_mismatch_rejected() -> Result<()> {
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope_with_backends(
            "stream-1",
            8453,
            "snapshot-1",
            1,
            1,
            vec![BroadcasterBackend::Native],
        )?)?;
        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            2,
            BroadcasterPayload::SnapshotChunk(BroadcasterSnapshotChunk {
                snapshot_id: "snapshot-1".to_string(),
                chunk_index: 0,
                partitions: vec![BroadcasterSnapshotPartition::new(
                    BroadcasterBackend::Native,
                    1,
                    vec![BroadcasterStateEntry::new(
                        "pool-vm",
                        protocol_component("pool-vm", "vm:curve"),
                        dummy_state("vm-state"),
                    )],
                    BTreeMap::new(),
                )],
            }),
        )) else {
            return Err(anyhow!(
                "tracker should reject snapshot partition content from the wrong backend"
            ));
        };
        assert_eq!(
            error,
            BroadcasterContractError::PartitionContentBackendMismatch {
                context: "snapshot_chunk.partitions.states",
                entry: "pool-vm".to_string(),
                partition_backend: BroadcasterBackend::Native,
                entry_backend: BroadcasterBackend::Vm,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(2));
        assert_eq!(
            tracker.observe(&snapshot_chunk_envelope_with_partitions(
                "stream-1",
                2,
                0,
                vec![native_snapshot_partition()],
            )?)?,
            BroadcasterSubscriptionEvent::SnapshotChunkAccepted {
                snapshot_id: "snapshot-1".to_string(),
                chunk_index: 0,
            }
        );
        Ok(())
    }

    fn assert_update_partition_content_mismatches_rejected(
        tracker: &mut BroadcasterSubscriptionTracker,
    ) -> Result<()> {
        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            54,
            BroadcasterPayload::Update(BroadcasterUpdateMessage {
                partitions: vec![BroadcasterUpdatePartition::new(
                    BroadcasterBackend::Native,
                    124,
                    Vec::new(),
                    Vec::new(),
                    vec![BroadcasterRemovedPair::new(
                        "pool-vm",
                        protocol_component("pool-vm", "vm:curve"),
                    )],
                    BTreeMap::new(),
                )],
            }),
        )) else {
            return Err(anyhow!(
                "tracker should reject update partition content from the wrong backend"
            ));
        };
        assert_eq!(
            error,
            BroadcasterContractError::PartitionContentBackendMismatch {
                context: "update.partitions.removed_pairs",
                entry: "pool-vm".to_string(),
                partition_backend: BroadcasterBackend::Native,
                entry_backend: BroadcasterBackend::Vm,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(54));
        assert_eq!(
            tracker.observe(&update_envelope("stream-1", 54)?)?,
            BroadcasterSubscriptionEvent::UpdateAccepted
        );

        let Err(error) = tracker.observe(&BroadcasterEnvelope::new(
            "stream-1",
            55,
            BroadcasterPayload::Update(BroadcasterUpdateMessage {
                partitions: vec![BroadcasterUpdatePartition::new(
                    BroadcasterBackend::Native,
                    124,
                    Vec::new(),
                    vec![BroadcasterStateDelta::new(
                        "pool-vm",
                        BroadcasterBackend::Vm,
                        dummy_state("vm-update"),
                    )],
                    Vec::new(),
                    BTreeMap::new(),
                )],
            }),
        )) else {
            return Err(anyhow!(
                "tracker should reject updated state content from the wrong backend"
            ));
        };
        assert_eq!(
            error,
            BroadcasterContractError::PartitionContentBackendMismatch {
                context: "update.partitions.updated_states",
                entry: "pool-vm".to_string(),
                partition_backend: BroadcasterBackend::Native,
                entry_backend: BroadcasterBackend::Vm,
            }
        );
        assert_eq!(tracker.next_message_seq(), Some(55));
        assert_eq!(
            tracker.observe(&update_envelope("stream-1", 55)?)?,
            BroadcasterSubscriptionEvent::UpdateAccepted
        );
        Ok(())
    }

    #[test]
    fn constructors_reject_raw_message_partition_backend_mismatch() -> Result<()> {
        let Err(error) = BroadcasterSnapshotChunk::new(
            "snapshot-1",
            0,
            vec![BroadcasterSnapshotPartition::with_messages(
                BroadcasterBackend::Native,
                123,
                vec![raw_protocol_message("vm:curve")],
                BTreeMap::new(),
            )],
        ) else {
            return Err(anyhow!(
                "snapshot chunk should reject raw messages from the wrong backend"
            ));
        };
        assert_eq!(
            error,
            BroadcasterContractError::PartitionContentBackendMismatch {
                context: "snapshot_chunk.partitions.messages",
                entry: "vm:curve".to_string(),
                partition_backend: BroadcasterBackend::Native,
                entry_backend: BroadcasterBackend::Vm,
            }
        );

        let Err(error) =
            BroadcasterUpdateMessage::new(vec![BroadcasterUpdatePartition::with_messages(
                BroadcasterBackend::Native,
                123,
                vec![raw_protocol_message("vm:curve")],
                BTreeMap::new(),
            )])
        else {
            return Err(anyhow!(
                "update should reject raw messages from the wrong backend"
            ));
        };
        assert_eq!(
            error,
            BroadcasterContractError::PartitionContentBackendMismatch {
                context: "update.partitions.messages",
                entry: "vm:curve".to_string(),
                partition_backend: BroadcasterBackend::Native,
                entry_backend: BroadcasterBackend::Vm,
            }
        );
        Ok(())
    }

    fn ready_tracker() -> Result<BroadcasterSubscriptionTracker> {
        let mut tracker = BroadcasterSubscriptionTracker::new();
        tracker.observe(&snapshot_start_envelope(
            "stream-1",
            8453,
            "snapshot-1",
            50,
            1,
        )?)?;
        tracker.observe(&snapshot_chunk_envelope("stream-1", 51, 0)?)?;
        tracker.observe(&snapshot_end_envelope("stream-1", 52))?;
        Ok(tracker)
    }

    fn snapshot_chunk_envelope(
        stream_id: &str,
        message_seq: u64,
        chunk_index: u32,
    ) -> Result<BroadcasterEnvelope> {
        snapshot_chunk_envelope_with_partitions(
            stream_id,
            message_seq,
            chunk_index,
            vec![native_snapshot_partition(), vm_snapshot_partition()],
        )
    }

    fn known_backends() -> HashMap<String, BroadcasterBackend> {
        HashMap::from([
            (
                "pool-existing-native".to_string(),
                BroadcasterBackend::Native,
            ),
            ("pool-existing-vm".to_string(), BroadcasterBackend::Vm),
        ])
    }

    fn native_snapshot_partition() -> BroadcasterSnapshotPartition {
        BroadcasterSnapshotPartition::new(
            BroadcasterBackend::Native,
            123,
            vec![BroadcasterStateEntry::new(
                "pool-1",
                protocol_component("pool-1", "uniswap_v2"),
                dummy_state("snapshot-state"),
            )],
            BTreeMap::new(),
        )
    }

    fn vm_snapshot_partition() -> BroadcasterSnapshotPartition {
        BroadcasterSnapshotPartition::new(
            BroadcasterBackend::Vm,
            123,
            vec![BroadcasterStateEntry::new(
                "pool-vm",
                protocol_component("pool-vm", "vm:curve"),
                dummy_state("snapshot-vm-state"),
            )],
            BTreeMap::new(),
        )
    }

    fn tycho_update() -> TychoUpdate {
        let mut states = HashMap::new();
        states.insert("pool-new".to_string(), dummy_state("new-state"));
        states.insert(
            "pool-existing-native".to_string(),
            dummy_state("existing-native-state"),
        );
        states.insert(
            "pool-existing-vm".to_string(),
            dummy_state("existing-vm-state"),
        );

        let mut new_pairs = HashMap::new();
        new_pairs.insert(
            "pool-new".to_string(),
            protocol_component("pool-new", "uniswap_v2"),
        );

        let mut removed_pairs = HashMap::new();
        removed_pairs.insert(
            "pool-removed".to_string(),
            protocol_component("pool-removed", "vm:curve"),
        );

        let mut sync_states = HashMap::new();
        sync_states.insert(
            "uniswap_v2".to_string(),
            SynchronizerState::Ready(block_header(123, 1)),
        );
        sync_states.insert(
            "vm:curve".to_string(),
            SynchronizerState::Advanced(block_header(122, 2)),
        );

        TychoUpdate::new(123, states, new_pairs)
            .set_removed_pairs(removed_pairs)
            .set_sync_states(sync_states)
    }

    fn block_header(number: u64, seed: u8) -> BlockHeader {
        BlockHeader {
            hash: Bytes::from(vec![seed; 32]),
            number,
            parent_hash: Bytes::from(vec![seed.saturating_add(1); 32]),
            revert: false,
            timestamp: number * 10,
            partial_block_index: None,
        }
    }

    fn raw_protocol_message(protocol: &str) -> BroadcasterProtocolMessage {
        raw_protocol_message_at_header(protocol, block_header(123, 1))
    }

    fn raw_protocol_message_at_header(
        protocol: &str,
        header: BlockHeader,
    ) -> BroadcasterProtocolMessage {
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

    #[test]
    fn sync_status_round_trips_to_the_synchronizer_state() -> Result<()> {
        let header = block_header(42, 7);
        let partial = BlockHeader {
            partial_block_index: Some(3),
            ..block_header(43, 8)
        };
        let reverted = BlockHeader {
            revert: true,
            ..block_header(41, 9)
        };
        for state in [
            SynchronizerState::Started,
            SynchronizerState::Ready(header.clone()),
            SynchronizerState::Ready(partial),
            SynchronizerState::Delayed(reverted),
            SynchronizerState::Stale(header.clone()),
            SynchronizerState::Advanced(header),
            SynchronizerState::Ended("stream closed".to_string()),
        ] {
            let status = BroadcasterProtocolSyncStatus::from_synchronizer_state(&state);
            assert_eq!(status.to_synchronizer_state()?, state);
        }
        Ok(())
    }

    #[test]
    fn sync_status_missing_its_block_or_reason_is_refused() {
        for kind in [
            BroadcasterProtocolSyncStatusKind::Ready,
            BroadcasterProtocolSyncStatusKind::Ended,
        ] {
            let status = BroadcasterProtocolSyncStatus {
                kind,
                block: None,
                reason: None,
            };
            assert!(matches!(
                status.to_synchronizer_state(),
                Err(BroadcasterContractError::IncompleteSyncStatus { .. })
            ));
        }
    }
}
