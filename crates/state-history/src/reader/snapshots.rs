//! The raw snapshot at a stream position, rebuilt from the last checkpoint
//! before it and the stored updates up to it, with the broadcaster's own merge
//! rules.

use std::collections::BTreeMap;

use anyhow::{anyhow, ensure, Context};
use simulator_core::broadcaster::{
    apply_book_update, apply_raw_protocol_messages, parse_selected_snapshot_payloads,
    parse_selected_update, BroadcasterBackend, BroadcasterProtocolMessage,
    BroadcasterProtocolSyncStatus, BroadcasterSnapshotPartition, BroadcasterStateEntry,
    BroadcasterUpdatePartition, RawSnapshotReassembly,
};
use thiserror::Error;

use super::{
    begin_range_transaction,
    checkpoints::{segment_boundary_position, GenerationBoundary},
    database_backends, database_i64, manifest_from_row, PositionRangeQuery, RangeGap,
    ReadConnectionProvider, ReadLimits, StateHistoryReader, StoredDelta,
};
use crate::{Backend, CheckpointArchive, CheckpointManifest, CheckpointStatus, StreamPosition};

/// The snapshot of one chain at `position`. A backend kept raw comes as raw
/// messages, and a book backend as its decoded books.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawSnapshotQuery {
    pub chain_id: u64,
    pub position: StreamPosition,
    pub backends: Vec<Backend>,
}

impl RawSnapshotQuery {
    pub fn new(chain_id: u64, position: StreamPosition, mut backends: Vec<Backend>) -> Self {
        backends.sort_unstable();
        backends.dedup();
        Self {
            chain_id,
            position,
            backends,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RawSnapshot {
    pub position: StreamPosition,
    /// The checkpoint the rebuild started from.
    pub checkpoint: CheckpointManifest,
    pub partitions: Vec<BroadcasterSnapshotPartition>,
}

#[derive(Debug, Error)]
pub enum RawSnapshotError {
    #[error(
        "no complete checkpoint with the requested backends at or before {0:?} in its segment"
    )]
    NoCheckpoint(StreamPosition),
    /// The position has no checkpoint of its own generation yet, and that
    /// generation's boundary checkpoint may still land. Once it lands or fails,
    /// the answer is final.
    #[error("the boundary checkpoint of generation {} is not stored yet", .0.generation)]
    BoundaryNotYetStored(StreamPosition),
    /// The writer has not stored through the position, with no promise that it will.
    #[error("history is stored through {last_stored:?}, not yet through {position:?}")]
    NotYetStored {
        position: StreamPosition,
        last_stored: Option<StreamPosition>,
    },
    #[error("{} recorded gaps lie between the checkpoint and {position:?}", .gaps.len())]
    Gaps {
        position: StreamPosition,
        gaps: Vec<RangeGap>,
    },
    #[error("{} boundary checkpoints lie between the checkpoint and {position:?}", .boundaries.len())]
    Boundaries {
        position: StreamPosition,
        boundaries: Vec<CheckpointManifest>,
    },
    #[error(transparent)]
    Read(#[from] anyhow::Error),
}

impl<P: ReadConnectionProvider> StateHistoryReader<P> {
    /// Rebuilds the raw state from the history visible now. Success does not prove
    /// the history is complete. A gap or a recovery boundary stored late or never
    /// can make the result differ from the snapshot the broadcaster served.
    pub async fn read_raw_snapshot(
        &self,
        query: &RawSnapshotQuery,
        limits: ReadLimits,
    ) -> Result<RawSnapshot, RawSnapshotError> {
        if query.backends.is_empty() {
            return Err(anyhow!("raw snapshot backends must not be empty").into());
        }
        let backends = query
            .backends
            .iter()
            .copied()
            .map(BroadcasterBackend::from)
            .collect::<Vec<_>>();
        let checkpoint = self.checkpoint_before(query).await?;
        let archive = self
            .fetch_checkpoint_with_limit(&checkpoint, limits)
            .await
            .context("failed to fetch the raw snapshot checkpoint")?;
        let deltas = if checkpoint.position == query.position {
            Vec::new()
        } else {
            self.stored_updates_after(&checkpoint, query, remaining(limits, &checkpoint))
                .await?
        };
        let partitions =
            tokio::task::spawn_blocking(move || rebuild_partitions(&archive, &deltas, &backends))
                .await
                .context("raw snapshot rebuild task failed")??;
        Ok(RawSnapshot {
            position: query.position,
            checkpoint,
            partitions,
        })
    }

    /// The latest complete checkpoint with the query's backends at or before its
    /// position, when it lies in the position's segment and generation.
    async fn checkpoint_before(
        &self,
        query: &RawSnapshotQuery,
    ) -> Result<CheckpointManifest, RawSnapshotError> {
        let mut connection = self
            .connections
            .acquire()
            .await
            .context("failed to acquire raw snapshot connection")?;
        let mut transaction = begin_range_transaction(&mut connection).await?;
        let row = sqlx::query(
            "SELECT id, chain_id, generation, message_seq, state_version, kind, block_number,
                    rfq_observed_at_ms, prop_amm_observed_at_ms, backends, s3_key, archive_sha256, archive_bytes,
                    compressed_bytes, token_s3_key, token_sha256, token_count, token_bytes,
                    status, error
             FROM state_history.checkpoints
             WHERE chain_id = $1
               AND status = 'complete'
               AND (generation, message_seq) <= ($2, $3)
               AND backends @> $4::text[]
             ORDER BY generation DESC, message_seq DESC, kind
             LIMIT 1",
        )
        .bind(database_i64(query.chain_id, "raw snapshot chain_id")?)
        .bind(database_i64(
            query.position.generation,
            "raw snapshot generation",
        )?)
        .bind(database_i64(
            query.position.message_seq,
            "raw snapshot message_seq",
        )?)
        .bind(database_backends(&query.backends))
        .fetch_optional(&mut *transaction)
        .await
        .context("failed to select the raw snapshot checkpoint")?;
        let checkpoint = row.as_ref().map(manifest_from_row).transpose()?;
        let segment_start =
            segment_boundary_position(&mut transaction, query.chain_id, query.position).await?;
        let boundary =
            GenerationBoundary::read(&mut transaction, query.chain_id, query.position.generation)
                .await?;
        transaction
            .commit()
            .await
            .context("failed to commit raw snapshot checkpoint transaction")?;
        rebuild_base(query.position, checkpoint, segment_start, boundary)
    }

    async fn stored_updates_after(
        &self,
        checkpoint: &CheckpointManifest,
        query: &RawSnapshotQuery,
        limits: ReadLimits,
    ) -> Result<Vec<StoredDelta>, RawSnapshotError> {
        let range = self
            .read_position_range(
                &PositionRangeQuery::new(
                    query.chain_id,
                    checkpoint.position,
                    query.position,
                    query.backends.clone(),
                ),
                limits,
            )
            .await?;
        let gaps = range
            .gaps
            .into_iter()
            .filter(|gap| gap.affects(&query.backends))
            .collect::<Vec<_>>();
        if !gaps.is_empty() {
            return Err(RawSnapshotError::Gaps {
                position: query.position,
                gaps,
            });
        }
        if !range.boundaries.is_empty() {
            return Err(RawSnapshotError::Boundaries {
                position: query.position,
                boundaries: range.boundaries,
            });
        }
        if range
            .last_stored
            .is_none_or(|last_stored| last_stored < query.position)
        {
            return Err(RawSnapshotError::NotYetStored {
                position: query.position,
                last_stored: range.last_stored,
            });
        }
        Ok(range.deltas)
    }
}

/// The checkpoint a rebuild at `position` starts from. One before the segment
/// start is no base, and neither is one of an earlier generation, whose writer
/// never stored this generation's updates. While this generation's boundary may
/// still land, the refusal is not final. With no checkpoint at all, only a
/// boundary already writing gives that hope.
pub(super) fn rebuild_base(
    position: StreamPosition,
    checkpoint: Option<CheckpointManifest>,
    segment_start: Option<StreamPosition>,
    boundary: GenerationBoundary,
) -> Result<CheckpointManifest, RawSnapshotError> {
    let in_segment = checkpoint.filter(|checkpoint| {
        segment_start.is_some_and(|segment_start| checkpoint.position >= segment_start)
    });
    match in_segment {
        Some(checkpoint) if checkpoint.position.generation == position.generation => Ok(checkpoint),
        Some(_) if boundary.pending() => Err(RawSnapshotError::BoundaryNotYetStored(position)),
        None if boundary.status == Some(CheckpointStatus::Writing) => {
            Err(RawSnapshotError::BoundaryNotYetStored(position))
        }
        _ => Err(RawSnapshotError::NoCheckpoint(position)),
    }
}

/// What `limits` leaves for the updates once the checkpoint took its declared bytes.
fn remaining(limits: ReadLimits, checkpoint: &CheckpointManifest) -> ReadLimits {
    ReadLimits {
        max_compressed_bytes: limits
            .max_compressed_bytes
            .saturating_sub(checkpoint.compressed_bytes.unwrap_or_default()),
        max_decoded_bytes: limits
            .max_decoded_bytes
            .saturating_sub(checkpoint.archive_bytes.unwrap_or_default()),
    }
}

/// One backend's chunks of a checkpoint, merged as they are read.
#[derive(Default)]
struct CheckpointPartition {
    block_number: Option<u64>,
    sync_statuses: BTreeMap<String, BroadcasterProtocolSyncStatus>,
    reassembly: RawSnapshotReassembly,
    books: BTreeMap<String, BroadcasterStateEntry>,
}

impl CheckpointPartition {
    fn push(&mut self, partition: BroadcasterSnapshotPartition) -> anyhow::Result<()> {
        if partition.backend.is_book() {
            self.books.extend(
                partition
                    .states
                    .into_iter()
                    .map(|book| (book.component_id.clone(), book)),
            );
        } else {
            ensure!(
                partition.states.is_empty(),
                "checkpoint {} partition carries decoded states",
                partition.backend
            );
            for message in partition.messages {
                self.reassembly.push(message)?;
            }
        }
        self.block_number = Some(partition.block_number);
        self.sync_statuses.extend(partition.sync_statuses);
        Ok(())
    }

    fn finish(mut self, backend: BroadcasterBackend) -> anyhow::Result<RebuiltPartition> {
        let block_number = self
            .block_number
            .with_context(|| format!("checkpoint snapshot has no {backend} partition"))?;
        Ok(RebuiltPartition {
            block_number,
            sync_statuses: self.sync_statuses,
            messages: self.reassembly.take_messages(),
            books: self.books,
        })
    }
}

/// One backend moved forward from the checkpoint. A backend kept raw holds raw
/// messages, and a book backend its books by component id.
struct RebuiltPartition {
    block_number: u64,
    sync_statuses: BTreeMap<String, BroadcasterProtocolSyncStatus>,
    messages: Vec<BroadcasterProtocolMessage>,
    books: BTreeMap<String, BroadcasterStateEntry>,
}

impl RebuiltPartition {
    fn apply(
        &mut self,
        position: StreamPosition,
        incoming: BroadcasterUpdatePartition,
    ) -> anyhow::Result<()> {
        let backend = incoming.backend;
        let does_not_apply =
            || format!("stored delta {position:?} does not apply to the {backend} partition");
        if backend.is_book() {
            apply_book_update(&mut self.books, &incoming).with_context(does_not_apply)?;
        } else {
            ensure!(
                incoming.new_pairs.is_empty()
                    && incoming.updated_states.is_empty()
                    && incoming.removed_pairs.is_empty(),
                "stored delta {position:?} carries decoded state for the {backend} partition"
            );
            apply_raw_protocol_messages(&mut self.messages, &incoming.messages)
                .with_context(does_not_apply)?;
        }
        self.block_number = incoming.block_number;
        self.sync_statuses = incoming.sync_statuses;
        Ok(())
    }

    fn into_snapshot(self, backend: BroadcasterBackend) -> BroadcasterSnapshotPartition {
        BroadcasterSnapshotPartition {
            backend,
            block_number: self.block_number,
            messages: self.messages,
            states: self.books.into_values().collect(),
            sync_statuses: self.sync_statuses,
        }
    }
}

fn rebuild_partitions(
    archive: &CheckpointArchive,
    deltas: &[StoredDelta],
    backends: &[BroadcasterBackend],
) -> anyhow::Result<Vec<BroadcasterSnapshotPartition>> {
    let mut partitions = checkpoint_partitions(archive, backends)?;
    for delta in deltas {
        let update = parse_selected_update(&delta.raw_payload, |b| backends.contains(&b))
            .with_context(|| format!("invalid stored delta {:?}", delta.position))?
            .with_context(|| format!("stored delta {:?} is not an update", delta.position))?;
        for incoming in update.partitions {
            if let Some(partition) = partitions.get_mut(&incoming.backend) {
                partition.apply(delta.position, incoming)?;
            }
        }
    }
    Ok(partitions
        .into_iter()
        .map(|(backend, partition)| partition.into_snapshot(backend))
        .collect())
}

/// The checkpoint's partitions of `backends`, each merged over its chunks.
fn checkpoint_partitions(
    archive: &CheckpointArchive,
    backends: &[BroadcasterBackend],
) -> anyhow::Result<BTreeMap<BroadcasterBackend, RebuiltPartition>> {
    let (start, chunks) =
        parse_selected_snapshot_payloads(&archive.payloads_json, |b| backends.contains(&b))?;
    for backend in backends {
        ensure!(
            start.backends.contains(backend),
            "checkpoint snapshot has no {backend} partition"
        );
    }
    let mut partitions = backends
        .iter()
        .map(|backend| (*backend, CheckpointPartition::default()))
        .collect::<BTreeMap<_, _>>();
    for chunk in chunks.into_values() {
        for partition in chunk.partitions {
            if let Some(checkpoint) = partitions.get_mut(&partition.backend) {
                checkpoint.push(partition)?;
            }
        }
    }
    partitions
        .into_iter()
        .map(|(backend, checkpoint)| checkpoint.finish(backend).map(|rebuilt| (backend, rebuilt)))
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::*;

    #[test]
    fn raw_native_snapshot_reads_a_mixed_legacy_bebop_checkpoint() -> anyhow::Result<()> {
        let legacy: serde_json::Value = serde_json::from_str(include_str!(
            "../../../simulator-core/tests/fixtures/wire/rfq_update_before_bebop_origin.json"
        ))?;
        let mut chunk: serde_json::Value = serde_json::from_str(include_str!(
            "../../../simulator-core/tests/fixtures/wire/snapshot_chunk.json"
        ))?;
        let rfq = &legacy["partitions"][0];
        chunk["partitions"]
            .as_array_mut()
            .context("missing partitions")?
            .push(serde_json::json!({
                "backend":"rfq", "blockNumber":rfq["blockNumber"], "states":rfq["newPairs"]
            }));
        let archive = CheckpointArchive {
            metadata: crate::ArchiveMetadata {
                schema_version: 1,
                chain_id: 8453,
                position: StreamPosition {
                    generation: 1,
                    message_seq: 1,
                },
                state_version: None,
                kind: crate::CheckpointKind::Boundary,
                block_number: 100,
                rfq_observed_at_ms: None,
                prop_amm_observed_at_ms: None,
                backends: vec![Backend::Native, Backend::Rfq],
            },
            payloads_json: vec![
                include_str!("../../../simulator-core/tests/fixtures/wire/snapshot_start.json")
                    .into(),
                chunk.to_string(),
                include_str!("../../../simulator-core/tests/fixtures/wire/snapshot_end.json")
                    .into(),
            ],
        };
        let partitions = rebuild_partitions(&archive, &[], &[BroadcasterBackend::Native])?;
        assert_eq!(partitions.len(), 1);
        assert_eq!(partitions[0].messages[0].protocol, "uniswap_v2");
        Ok(())
    }

    const BOOKS: [BroadcasterBackend; 2] = [BroadcasterBackend::Rfq, BroadcasterBackend::PropAmm];

    /// A book of `provider` as the broadcaster sends it, with its bid at `price`.
    fn book(provider: &str, id: &str, price: u64) -> anyhow::Result<Value> {
        let update: Value = serde_json::from_str(include_str!(
            "../../../simulator-core/tests/fixtures/wire/rfq_update.json"
        ))?;
        let mut book = update["partitions"][0]["newPairs"][0].clone();
        let base = book["state"]["state"]["base_token"].clone();
        let quote = book["state"]["state"]["quote_token"].clone();
        let (base_address, quote_address) = (base["address"].clone(), quote["address"].clone());
        let levels = json!([{"price": price, "quantity": 10}]);
        match provider {
            "rfq:native" => {
                let side = json!({"levels": levels, "minimum_in": 0, "minimum_out": 0});
                book["state"] = json!({"protocol": "NativeState", "state": {
                    "base_token": base, "quote_token": quote,
                    "book": {"base_address": base_address, "quote_address": quote_address,
                             "bids": side.clone(), "asks": side},
                }});
            }
            "rfq:metric" => {
                book["state"] = json!({"protocol": "MetricState", "state": {
                    "base_token": base, "quote_token": quote,
                    "metadata": {"poolAddress": "0x5555555555555555555555555555555555555555",
                                 "token0": base_address, "token1": quote_address,
                                 "tvlFiat": 30000, "pauseLevel": 0},
                    "bid_ask": {"bidAdj": (u128::from(price) << 64).to_string(),
                                "askAdj": (u128::from(price + 1) << 64).to_string(),
                                "totalToken0Available": "10000000000000000000",
                                "totalToken1Available": "30000000000", "serverTs": 100,
                                "priceProviderStatus": "healthy"},
                }});
            }
            _ => book["state"]["state"]["book"]["bids"] = levels,
        }
        book["componentId"] = json!(id);
        book["component"]["protocol_system"] = json!(provider);
        Ok(book)
    }

    fn changed(backend: &str, book: &Value) -> Value {
        json!({"componentId": book["componentId"], "backend": backend, "state": book["state"]})
    }

    fn removed(book: &Value) -> Value {
        json!({"componentId": book["componentId"], "component": book["component"]})
    }

    fn book_archive(chunks: Vec<Value>) -> CheckpointArchive {
        let snapshot = |kind: &str| json!({"stream_id": "books", "message_seq": 1, "kind": kind, "snapshotId": "books"});
        let mut start = snapshot("snapshot_start");
        start["chainId"] = json!(8453);
        start["backends"] = json!(["rfq", "prop_amm"]);
        start["totalChunks"] = json!(chunks.len());
        let mut payloads_json = vec![start.to_string()];
        for (index, partitions) in chunks.into_iter().enumerate() {
            let mut chunk = snapshot("snapshot_chunk");
            chunk["chunkIndex"] = json!(index);
            chunk["partitions"] = partitions;
            payloads_json.push(chunk.to_string());
        }
        payloads_json.push(snapshot("snapshot_end").to_string());
        CheckpointArchive {
            metadata: crate::ArchiveMetadata {
                schema_version: crate::ARCHIVE_SCHEMA_VERSION,
                chain_id: 8453,
                position: StreamPosition {
                    generation: 1,
                    message_seq: 1,
                },
                state_version: None,
                kind: crate::CheckpointKind::Interval,
                block_number: 100,
                rfq_observed_at_ms: Some(100_000),
                prop_amm_observed_at_ms: Some(100_000),
                backends: vec![Backend::Rfq, Backend::PropAmm],
            },
            payloads_json,
        }
    }

    fn book_delta(message_seq: u64, partition: Value) -> anyhow::Result<StoredDelta> {
        let envelope = json!({
            "stream_id": "books", "message_seq": message_seq, "kind": "update",
            "partitions": [partition],
        });
        Ok(StoredDelta {
            position: StreamPosition {
                generation: 1,
                message_seq,
            },
            observed_at_ms: 0,
            payload_format_version: crate::DELTA_PAYLOAD_FORMAT_VERSION,
            raw_payload: serde_json::value::RawValue::from_string(envelope.to_string())?,
            applicable_backends: Vec::new(),
        })
    }

    /// `partitions` decoded and encoded again, as a rebuilt snapshot carries them.
    fn decoded(partitions: Value) -> anyhow::Result<Value> {
        let partitions: Vec<BroadcasterSnapshotPartition> = serde_json::from_value(partitions)?;
        Ok(serde_json::to_value(partitions)?)
    }

    #[test]
    fn a_book_checkpoint_merges_its_chunks_with_the_statuses_of_the_first() -> anyhow::Result<()> {
        let ready = json!({"rfq:bebop": {"kind": "ready"}});
        let bebop = book("rfq:bebop", "bebop-a", 1)?;
        let native = book("rfq:native", "native-a", 2)?;
        let archive = book_archive(vec![
            json!([
                {"backend": "rfq", "blockNumber": 100, "syncStatuses": ready, "states": [bebop]},
                {"backend": "prop_amm", "blockNumber": 100},
            ]),
            json!([{"backend": "rfq", "blockNumber": 100, "states": [native]}]),
        ]);

        let rebuilt = rebuild_partitions(&archive, &[], &BOOKS)?;

        assert_eq!(
            serde_json::to_value(rebuilt)?,
            decoded(json!([
                {"backend": "rfq", "blockNumber": 100, "syncStatuses": ready,
                 "states": [bebop, native]},
                {"backend": "prop_amm", "blockNumber": 100},
            ]))?
        );
        Ok(())
    }

    #[test]
    fn stored_updates_move_the_checkpoint_books_one_book_at_a_time() -> anyhow::Result<()> {
        let bebop_a = book("rfq:bebop", "bebop-a", 1)?;
        let bebop_b = book("rfq:bebop", "bebop-b", 2)?;
        let archive = book_archive(vec![json!([
            {"backend": "rfq", "blockNumber": 100,
             "syncStatuses": {"rfq:bebop": {"kind": "ready"}},
             "states": [bebop_a, bebop_b, book("rfq:native", "native-a", 3)?]},
            {"backend": "prop_amm", "blockNumber": 100},
        ])]);
        let bebop_a_repriced = book("rfq:bebop", "bebop-a", 4)?;
        let metric = book("rfq:metric", "metric-a", 5)?;
        let bebop_b_again = book("rfq:bebop", "bebop-b", 6)?;
        let native = book("rfq:native", "native-a", 7)?;
        let metric_ready = json!({"rfq:metric": {"kind": "ready"}});
        let deltas = [
            book_delta(
                2,
                json!({"backend": "rfq", "blockNumber": 101,
                       "updatedStates": [changed("rfq", &bebop_a_repriced)],
                       "removedPairs": [removed(&bebop_b)]}),
            )?,
            book_delta(
                3,
                json!({"backend": "prop_amm", "blockNumber": 101,
                       "syncStatuses": metric_ready, "newPairs": [metric]}),
            )?,
            book_delta(
                4,
                json!({"backend": "rfq", "blockNumber": 102, "newPairs": [bebop_b_again]}),
            )?,
            book_delta(
                5,
                json!({"backend": "rfq", "blockNumber": 103,
                       "updatedStates": [changed("rfq", &native)]}),
            )?,
        ];

        let rebuilt = rebuild_partitions(&archive, &deltas, &BOOKS)?;

        assert_eq!(
            serde_json::to_value(rebuilt)?,
            decoded(json!([
                {"backend": "rfq", "blockNumber": 103,
                 "states": [bebop_a_repriced, bebop_b_again, native]},
                {"backend": "prop_amm", "blockNumber": 101, "syncStatuses": metric_ready,
                 "states": [metric]},
            ]))?
        );
        Ok(())
    }

    #[test]
    fn a_rebuilt_book_keeps_its_price_to_the_bit() -> anyhow::Result<()> {
        let price = 1.815_127_235_576_368_3e-7;
        let mut native = book("rfq:native", "native-a", 1)?;
        native["state"]["state"]["book"]["bids"]["levels"][0]["price"] = json!(price);
        let archive = book_archive(vec![json!([
            {"backend": "rfq", "blockNumber": 100, "states": [native]},
            {"backend": "prop_amm", "blockNumber": 100},
        ])]);

        let rebuilt = serde_json::to_value(rebuild_partitions(&archive, &[], &BOOKS)?)?;

        assert_eq!(
            rebuilt[0]["states"][0]["state"]["state"]["book"]["bids"]["levels"][0]["price"]
                .as_f64(),
            Some(price)
        );
        Ok(())
    }
}
