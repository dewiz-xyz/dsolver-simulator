use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use anyhow::Context;
use serde_json::value::RawValue;
use sha2::Digest;
use simulator_core::broadcaster::{
    apply_raw_protocol_messages, BroadcasterBackend, BroadcasterEnvelope, BroadcasterPayload,
    BroadcasterProtocolMessage, BroadcasterProtocolSyncStatus, BroadcasterRemovedPair,
    BroadcasterSnapshotChunk, BroadcasterSnapshotEnd, BroadcasterSnapshotPartition,
    BroadcasterSnapshotStart, BroadcasterStateDelta, BroadcasterStateEntry,
    BroadcasterUpdateMessage, BroadcasterUpdatePartition,
};
use sqlx::PgPool;
use state_history::{
    encode_archive, ArchiveMetadata, Backend, BlockInterval, CheckpointArchive, CheckpointKind,
    CheckpointManifest, CheckpointPairQuery, CheckpointPairSelection, CheckpointStatus,
    CoverageQuery, ExplicitCheckpointPair, PositionRangeQuery, RangeRequest, RawSnapshotError,
    RawSnapshotQuery, ReadLimitError, ReadLimits, StateHistoryReader, StoredPayloadError,
    StreamPosition, TargetPlanQuery, TokenAnchor, ARCHIVE_SCHEMA_VERSION,
};
use tycho_simulation::{
    tycho_client::feed::{
        synchronizer::{ComponentWithState, Snapshot, StateSyncMessage},
        BlockHeader, SynchronizerState,
    },
    tycho_common::{
        models::{
            blockchain::BlockAggregatedChanges,
            contract::{Account, AccountDelta},
            protocol::{ProtocolComponent, ProtocolComponentState, ProtocolComponentStateDelta},
            Chain, ChangeType,
        },
        Bytes,
    },
};

const CHAIN_ID: u64 = 8453;

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn existing_delta_rows_are_format_one(pool: PgPool) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO state_history.deltas
            (chain_id, generation, message_seq, block_number, observed_at_ms, payload, payload_sha256)
         VALUES ($1, 1, 1, 100, 100000, $2, $3)",
    )
    .bind(database_i64(CHAIN_ID)?)
    .bind(zstd::stream::encode_all(br#"{}"#.as_slice(), 3)?)
    .bind(hex::encode(sha2::Sha256::digest(br#"{}"#)))
    .execute(&pool)
    .await?;

    let (schema_version, payload_format_version): (i32, i16) = sqlx::query_as(
        "SELECT
            (SELECT version FROM state_history.schema_meta),
            (SELECT payload_format_version FROM state_history.deltas LIMIT 1)",
    )
    .fetch_one(&pool)
    .await?;

    assert_eq!(schema_version, state_history::STATE_HISTORY_SCHEMA_VERSION);
    assert_eq!(payload_format_version, 1);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn independent_book_observations_select_anchors_and_delta_partitions(
    pool: PgPool,
) -> anyhow::Result<()> {
    let books = [Backend::Rfq, Backend::PropAmm];
    seed_block_times(&pool, 98, 105).await?;
    // An older combined publication is still RFQ history. It cannot anchor a
    // Prop AMM request. The first tagged checkpoint covers both partitions.
    seed_checkpoint_with_backends(
        &pool,
        1,
        1,
        98,
        CheckpointKind::Boundary,
        false,
        &[Backend::Rfq],
    )
    .await?;
    let initial =
        seed_checkpoint_with_backends(&pool, 1, 2, 99, CheckpointKind::Boundary, false, &books)
            .await?;
    let ahead =
        seed_checkpoint_with_backends(&pool, 1, 3, 100, CheckpointKind::Interval, false, &books)
            .await?;
    sqlx::query("UPDATE state_history.checkpoints SET prop_amm_observed_at_ms=103000 WHERE id=$1")
        .bind(ahead.id)
        .execute(&pool)
        .await?;
    seed_delta(&pool, 1, 4, 101, 1, &books).await?;
    sqlx::query("UPDATE state_history.delta_backends SET observed_at_ms=103500 WHERE backend='prop_amm' AND generation=1 AND message_seq=4")
        .execute(&pool).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let selected = |backends: Vec<Backend>| {
        RangeRequest::new(CHAIN_ID, 100, 101, backends)?.with_rfq_bounds(100_000, 101_000)
    };
    let rfq = reader.resolve_range(&selected(vec![Backend::Rfq])?).await?;
    let prop = reader
        .resolve_range(&selected(vec![Backend::PropAmm])?)
        .await?;
    let both = reader.resolve_range(&selected(books.to_vec())?).await?;
    assert_eq!(rfq.legs[0].checkpoint.id, ahead.id);
    assert_eq!(prop.legs[0].checkpoint.id, initial.id);
    assert_eq!(both.legs[0].checkpoint.id, initial.id);
    assert!(prop.legs[0].deltas.is_empty());
    let [delta] = both.legs[0].deltas.as_slice() else {
        anyhow::bail!("expected one mixed delta")
    };
    let [applicable] = delta.applicable_backends.as_slice() else {
        anyhow::bail!("expected one eligible book")
    };
    assert_eq!(applicable.backend, Backend::Rfq);
    assert_eq!(applicable.observed_at_ms, Some(101_000));
    let before_split = RangeRequest::new(CHAIN_ID, 98, 98, vec![Backend::PropAmm])?
        .with_rfq_bounds(98_000, 98_000)?;
    assert!(reader.resolve_range(&before_split).await?.legs.is_empty());
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn metric_price_before_next_block_is_covered_by_a_later_observation(
    pool: PgPool,
) -> anyhow::Result<()> {
    let metric = [Backend::PropAmm];
    seed_block_times(&pool, 100, 102).await?;
    seed_checkpoint_with_backends(&pool, 1, 1, 100, CheckpointKind::Boundary, false, &metric)
        .await?;
    seed_delta(&pool, 1, 2, 100, 1, &metric).await?;
    sqlx::query(
        "UPDATE state_history.delta_backends SET observed_at_ms=100800 WHERE message_seq=2",
    )
    .execute(&pool)
    .await?;
    let reader = StateHistoryReader::new(pool.clone(), object_store().await);
    let query = TargetPlanQuery::new(
        CHAIN_ID,
        metric.to_vec(),
        BTreeSet::from([100]),
        ReadLimits::new(1_000_000, 1_000_000)?,
    )?;
    let has_tail = |plan: &state_history::TargetPlan| {
        plan.gaps
            .iter()
            .any(|gap| gap.kind == state_history::RangeGapKind::IncompleteTail)
    };

    // Neither another feed nor another writer can establish continuity for this price.
    seed_delta(&pool, 1, 3, 102, 1, &[Backend::Rfq]).await?;
    seed_delta(&pool, 2, 1, 102, 1, &metric).await?;
    assert!(has_tail(&reader.plan_targets(&query).await?));

    seed_delta(&pool, 1, 5, 101, 1, &metric).await?;
    sqlx::query(
        "UPDATE state_history.delta_backends SET observed_at_ms=101100 WHERE message_seq=5",
    )
    .execute(&pool)
    .await?;
    let plan = reader.plan_targets(&query).await?;
    assert!(plan.gaps.is_empty(), "{:?}", plan.gaps);
    let [leg] = &plan.legs[..] else {
        anyhow::bail!("expected a single replay leg")
    };
    let [price] = &leg.deltas[..] else {
        anyhow::bail!("only the price before the cutoff can be replayed")
    };
    assert_eq!(price.position, position(1, 2));
    assert_eq!(price.applicable_backends[0].observed_at_ms, Some(100_800));

    // Even a break dated after the cutoff invalidates a witness on the far side.
    seed_gap(&pool, 1, 4, 4, None, Some((101_020, 101_030))).await?;
    assert!(has_tail(&reader.plan_targets(&query).await?));
    sqlx::query("DELETE FROM state_history.gaps")
        .execute(&pool)
        .await?;
    seed_checkpoint_with_backends(&pool, 1, 4, 102, CheckpointKind::Boundary, false, &metric)
        .await?;
    assert!(has_tail(&reader.plan_targets(&query).await?));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn coverage_splits_on_gap_and_reports_cutoff(pool: PgPool) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 121).await?;
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_delta(&pool, 1, 1, 120, 1, &[Backend::Native]).await?;
    seed_gap(&pool, 1, 2, 3, Some((108, 110)), None).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let snapshot = reader
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            Some(BlockInterval::new(100, 120)?),
        )?)
        .await?;

    assert_eq!(snapshot.visible_through_block, 120);
    assert_eq!(
        snapshot.continuous_intervals,
        vec![BlockInterval::new(100, 107)?, BlockInterval::new(111, 120)?]
    );
    assert_eq!(snapshot.known_gaps.len(), 1);
    assert_eq!(snapshot.known_gaps[0].from_block, Some(108));
    assert_eq!(snapshot.known_gaps[0].to_block_inclusive, Some(110));
    assert_eq!(snapshot.known_gaps[0].from_position, Some(position(1, 2)));
    assert_eq!(snapshot.known_gaps[0].to_position, Some(position(1, 3)));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn bounded_native_coverage_reports_only_intersecting_unclipped_gaps(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 121).await?;
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_delta(&pool, 1, 40, 120, 1, &[Backend::Native]).await?;
    seed_gap(&pool, 1, 2, 3, Some((90, 110)), None).await?;
    seed_gap(&pool, 1, 4, 5, Some((1_000, 1_010)), None).await?;

    let snapshot = StateHistoryReader::new(pool, object_store().await)
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            Some(BlockInterval::new(100, 120)?),
        )?)
        .await?;

    assert_eq!(snapshot.known_gaps.len(), 1);
    assert_eq!(snapshot.known_gaps[0].from_block, Some(90));
    assert_eq!(snapshot.known_gaps[0].to_block_inclusive, Some(110));
    assert_eq!(
        snapshot.continuous_intervals,
        vec![BlockInterval::new(111, 120)?]
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn bounded_rfq_coverage_reports_only_time_gaps_mapped_into_the_range(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 121).await?;
    seed_checkpoint_with_backends(
        &pool,
        1,
        0,
        100,
        CheckpointKind::Boundary,
        false,
        &[Backend::Rfq],
    )
    .await?;
    seed_delta(&pool, 1, 40, 120, 1, &[Backend::Rfq]).await?;
    seed_gap(&pool, 1, 2, 3, None, Some((108_000, 110_000))).await?;
    seed_gap(&pool, 1, 4, 5, None, Some((1_000_000, 1_010_000))).await?;

    let snapshot = StateHistoryReader::new(pool, object_store().await)
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Rfq],
            Some(BlockInterval::new(100, 120)?),
        )?)
        .await?;

    assert_eq!(snapshot.known_gaps.len(), 1);
    assert_eq!(snapshot.known_gaps[0].from_observed_at_ms, Some(108_000));
    assert_eq!(snapshot.known_gaps[0].to_observed_at_ms, Some(110_000));
    assert_eq!(
        snapshot.continuous_intervals,
        vec![BlockInterval::new(100, 107)?, BlockInterval::new(111, 120)?]
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn bounded_rfq_coverage_preserves_the_global_projection_hull(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_block_times(&pool, 90, 131).await?;
    sqlx::query(
        "UPDATE state_history.block_times
         SET timestamp_ms = CASE block_number
             WHEN 99 THEN 1500
             WHEN 100 THEN 3000
             WHEN 121 THEN 1500
             WHEN 122 THEN 3000
         END
         WHERE chain_id = $1 AND block_number IN (99, 100, 121, 122)",
    )
    .bind(database_i64(CHAIN_ID)?)
    .execute(&pool)
    .await?;
    seed_checkpoint_with_backends(
        &pool,
        1,
        0,
        100,
        CheckpointKind::Boundary,
        false,
        &[Backend::Rfq],
    )
    .await?;
    seed_gap(&pool, 1, 2, 3, None, Some((1_000, 2_000))).await?;

    let snapshot = StateHistoryReader::new(pool, object_store().await)
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Rfq],
            Some(BlockInterval::new(100, 120)?),
        )?)
        .await?;

    assert!(snapshot.continuous_intervals.is_empty());
    assert_eq!(snapshot.known_gaps.len(), 1);
    assert_eq!(snapshot.known_gaps[0].from_observed_at_ms, Some(1_000));
    assert_eq!(snapshot.known_gaps[0].to_observed_at_ms, Some(2_000));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn mixed_coverage_reports_each_intersecting_gap_once(pool: PgPool) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 121).await?;
    seed_checkpoint_with_backends(
        &pool,
        1,
        0,
        100,
        CheckpointKind::Boundary,
        true,
        &[Backend::Native, Backend::Rfq],
    )
    .await?;
    seed_delta(&pool, 1, 40, 120, 1, &[Backend::Native, Backend::Rfq]).await?;
    seed_gap(&pool, 1, 2, 2, Some((104, 105)), Some((104_000, 105_000))).await?;
    seed_gap(&pool, 1, 4, 4, Some((108, 108)), None).await?;
    seed_gap(&pool, 1, 6, 6, None, Some((112_000, 112_000))).await?;
    seed_gap(&pool, 1, 8, 8, Some((1_000, 1_001)), None).await?;

    let snapshot = StateHistoryReader::new(pool, object_store().await)
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Native, Backend::Rfq],
            Some(BlockInterval::new(100, 120)?),
        )?)
        .await?;

    assert_eq!(snapshot.known_gaps.len(), 3);
    assert_eq!(
        snapshot
            .known_gaps
            .iter()
            .map(|gap| gap.from_position)
            .collect::<Vec<_>>(),
        vec![
            Some(position(1, 2)),
            Some(position(1, 4)),
            Some(position(1, 6))
        ]
    );
    assert_eq!(
        snapshot.continuous_intervals,
        vec![
            BlockInterval::new(100, 103)?,
            BlockInterval::new(106, 107)?,
            BlockInterval::new(109, 111)?,
            BlockInterval::new(113, 120)?,
        ]
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn coverage_starts_at_the_first_retained_checkpoint(pool: PgPool) -> anyhow::Result<()> {
    seed_block_times(&pool, 90, 110).await?;
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_delta(&pool, 1, 1, 110, 1, &[Backend::Native]).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let snapshot = reader
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            Some(BlockInterval::new(90, 110)?),
        )?)
        .await?;

    assert_eq!(
        snapshot.continuous_intervals,
        vec![BlockInterval::new(100, 110)?]
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn rfq_coverage_excludes_block_without_next_boundary(pool: PgPool) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 102).await?;
    sqlx::query(
        "DELETE FROM state_history.block_times
         WHERE chain_id = $1 AND block_number = 101",
    )
    .bind(database_i64(CHAIN_ID)?)
    .execute(&pool)
    .await?;
    seed_checkpoint_with_backends(
        &pool,
        1,
        0,
        100,
        CheckpointKind::Boundary,
        false,
        &[Backend::Rfq],
    )
    .await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let snapshot = reader
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Rfq],
            Some(BlockInterval::new(100, 101)?),
        )?)
        .await?;

    assert!(snapshot.continuous_intervals.is_empty());
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn mixed_coverage_excludes_a_lineage_hole_and_its_missing_rfq_successor(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 103).await?;
    sqlx::query(
        "DELETE FROM state_history.block_times
         WHERE chain_id = $1 AND block_number = 101",
    )
    .bind(database_i64(CHAIN_ID)?)
    .execute(&pool)
    .await?;
    seed_checkpoint_with_backends(
        &pool,
        1,
        0,
        100,
        CheckpointKind::Boundary,
        true,
        &[Backend::Native, Backend::Rfq],
    )
    .await?;
    seed_delta(&pool, 1, 1, 102, 1, &[Backend::Native, Backend::Rfq]).await?;

    let snapshot = StateHistoryReader::new(pool, object_store().await)
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Native, Backend::Rfq],
            Some(BlockInterval::new(100, 102)?),
        )?)
        .await?;

    assert!(snapshot.continuous_intervals.is_empty());
    assert!(snapshot.known_gaps.is_empty());
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn cursorless_gap_uses_its_full_span_for_boundary_projection(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 120).await?;
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_checkpoint(&pool, 1, 10, 105, CheckpointKind::Boundary, true).await?;
    seed_checkpoint(&pool, 1, 30, 115, CheckpointKind::Boundary, true).await?;
    seed_delta(&pool, 1, 31, 120, 1, &[Backend::Native]).await?;
    seed_gap(&pool, 1, 2, 20, None, None).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let snapshot = reader
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            Some(BlockInterval::new(100, 120)?),
        )?)
        .await?;

    assert_eq!(
        snapshot.continuous_intervals,
        vec![BlockInterval::new(115, 120)?]
    );
    assert_eq!(snapshot.known_gaps.len(), 1);
    assert_eq!(snapshot.known_gaps[0].from_block, None);
    assert_eq!(snapshot.known_gaps[0].from_observed_at_ms, None);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn one_sided_gap_uses_conservative_boundary_projection(pool: PgPool) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 120).await?;
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_checkpoint(&pool, 1, 10, 105, CheckpointKind::Boundary, true).await?;
    seed_checkpoint(&pool, 1, 30, 115, CheckpointKind::Boundary, true).await?;
    seed_delta(&pool, 1, 40, 120, 1, &[Backend::Native]).await?;
    seed_gap_with_cursors(
        &pool,
        1,
        12,
        20,
        GapCursors {
            from_block: Some(106),
            ..GapCursors::default()
        },
    )
    .await?;
    seed_gap(&pool, 1, 32, 32, None, Some((118_000, 118_000))).await?;

    let snapshot = StateHistoryReader::new(pool, object_store().await)
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            Some(BlockInterval::new(100, 120)?),
        )?)
        .await?;

    assert_eq!(snapshot.known_gaps.len(), 1);
    assert_eq!(snapshot.known_gaps[0].from_block, Some(106));
    assert_eq!(snapshot.known_gaps[0].to_block_inclusive, None);
    assert_eq!(
        snapshot.continuous_intervals,
        vec![BlockInterval::new(100, 104)?, BlockInterval::new(115, 120)?]
    );
    Ok(())
}

// Gap 501 shape: generation 3 starts with a boundary that slipped to message 54 at block 300.
// The derived floor is generation 2's interval checkpoint at 280.
async fn seed_slip_history(pool: &PgPool) -> anyhow::Result<()> {
    seed_block_times(pool, 100, 302).await?;
    seed_checkpoint(pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_checkpoint(pool, 1, 50, 150, CheckpointKind::Interval, true).await?;
    seed_delta(pool, 1, 60, 199, 1, &[Backend::Native]).await?;
    seed_checkpoint(pool, 2, 0, 200, CheckpointKind::Boundary, true).await?;
    seed_checkpoint(pool, 2, 80, 280, CheckpointKind::Interval, true).await?;
    seed_delta(pool, 2, 90, 290, 1, &[Backend::Native]).await?;
    seed_checkpoint(pool, 3, 54, 300, CheckpointKind::Boundary, true).await?;
    seed_delta(pool, 3, 55, 301, 1, &[Backend::Native]).await?;
    seed_delta(pool, 3, 56, 302, 1, &[Backend::Native]).await?;
    seed_gap(pool, 3, 2, 54, Some((280, 300)), None).await
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn coverage_restores_the_block_of_the_checkpoint_that_absorbed_a_gap(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_slip_history(&pool).await?;

    let snapshot = StateHistoryReader::new(pool, object_store().await)
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            Some(BlockInterval::new(100, 302)?),
        )?)
        .await?;

    assert_eq!(
        snapshot.continuous_intervals,
        vec![BlockInterval::new(100, 279)?, BlockInterval::new(300, 302)?]
    );
    assert_eq!(snapshot.known_gaps.len(), 1);
    assert_eq!(snapshot.known_gaps[0].from_block, Some(280));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn coverage_projects_an_unbounded_gap_from_the_nearest_interval_checkpoint(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_slip_history(&pool).await?;
    seed_checkpoint(&pool, 3, 103, 301, CheckpointKind::Interval, true).await?;
    seed_gap(&pool, 4, 1, 1, None, None).await?;

    let snapshot = StateHistoryReader::new(pool, object_store().await)
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            Some(BlockInterval::new(100, 302)?),
        )?)
        .await?;

    // Projected from the boundary at 300, block 300 would stay unsafe.
    assert_eq!(
        snapshot.continuous_intervals,
        vec![BlockInterval::new(100, 279)?, BlockInterval::new(300, 300)?]
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn rfq_coverage_restores_only_where_the_checkpoint_can_anchor(
    pool: PgPool,
) -> anyhow::Result<()> {
    let both = [Backend::Native, Backend::Rfq];
    seed_block_times(&pool, 100, 131).await?;
    seed_checkpoint_with_backends(&pool, 1, 0, 100, CheckpointKind::Boundary, true, &both).await?;
    seed_checkpoint_with_backends(&pool, 1, 10, 110, CheckpointKind::Interval, true, &both).await?;
    let restoring =
        seed_checkpoint_with_backends(&pool, 2, 54, 120, CheckpointKind::Boundary, true, &both)
            .await?;
    // Its RFQ cursor lands after block 121's timestamp, so it anchors block 121 on, not 120.
    sqlx::query("UPDATE state_history.checkpoints SET rfq_observed_at_ms = 121500 WHERE id = $1")
        .bind(restoring.id)
        .execute(&pool)
        .await?;
    seed_delta(&pool, 2, 60, 130, 1, &both).await?;
    seed_gap(&pool, 2, 2, 54, Some((110, 120)), Some((110_000, 120_000))).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let snapshot = reader
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            both.to_vec(),
            Some(BlockInterval::new(100, 130)?),
        )?)
        .await?;
    assert_eq!(
        snapshot.continuous_intervals,
        vec![BlockInterval::new(100, 109)?, BlockInterval::new(121, 130)?]
    );

    for (target, recorded_gap) in [(119, true), (120, true), (121, false)] {
        let plan = reader
            .plan_targets(&TargetPlanQuery::new(
                CHAIN_ID,
                both.to_vec(),
                BTreeSet::from([target]),
                ReadLimits::new(1_000_000, 1_000_000)?,
            )?)
            .await?;
        assert_eq!(
            plan.gaps
                .iter()
                .any(|gap| gap.kind == state_history::RangeGapKind::Recorded),
            recorded_gap,
            "block {target}"
        );
    }
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn coverage_and_target_plans_agree_around_a_slip(pool: PgPool) -> anyhow::Result<()> {
    seed_slip_history(&pool).await?;
    let reader = StateHistoryReader::new(pool, object_store().await);
    let snapshot = reader
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            Some(BlockInterval::new(100, 302)?),
        )?)
        .await?;

    for block in 100..=302 {
        let continuous = snapshot
            .continuous_intervals
            .iter()
            .any(|interval| interval.start <= block && block <= interval.end_inclusive);
        let plan = reader
            .plan_targets(&TargetPlanQuery::new(
                CHAIN_ID,
                vec![Backend::Native],
                BTreeSet::from([block]),
                ReadLimits::new(1_000_000, 1_000_000)?,
            )?)
            .await?;
        let recorded_gap = plan
            .gaps
            .iter()
            .any(|gap| gap.kind == state_history::RangeGapKind::Recorded);
        assert_eq!(continuous, !recorded_gap, "block {block}");
    }
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn coverage_ignores_gaps_fully_identified_for_another_backend(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 121).await?;
    seed_checkpoint_with_backends(
        &pool,
        1,
        0,
        100,
        CheckpointKind::Boundary,
        true,
        &[Backend::Native, Backend::Rfq],
    )
    .await?;
    seed_delta(&pool, 1, 40, 120, 1, &[Backend::Native, Backend::Rfq]).await?;
    seed_gap(&pool, 1, 2, 2, Some((108, 108)), None).await?;
    seed_gap(&pool, 1, 4, 4, None, Some((112_000, 112_000))).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let native = reader
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            Some(BlockInterval::new(100, 120)?),
        )?)
        .await?;
    let rfq = reader
        .coverage(&CoverageQuery::new(
            CHAIN_ID,
            vec![Backend::Rfq],
            Some(BlockInterval::new(100, 120)?),
        )?)
        .await?;

    assert_eq!(native.known_gaps.len(), 1);
    assert_eq!(native.known_gaps[0].from_position, Some(position(1, 2)));
    assert_eq!(rfq.known_gaps.len(), 1);
    assert_eq!(rfq.known_gaps[0].from_position, Some(position(1, 4)));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn target_plan_returns_every_required_next_block_time(pool: PgPool) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 111).await?;
    seed_checkpoint_with_backends(
        &pool,
        1,
        0,
        100,
        CheckpointKind::Boundary,
        true,
        &[Backend::Native, Backend::Rfq],
    )
    .await?;
    seed_delta(&pool, 1, 1, 110, 1, &[Backend::Native, Backend::Rfq]).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let plan = reader
        .plan_targets(&TargetPlanQuery::new(
            CHAIN_ID,
            vec![Backend::Native, Backend::Rfq],
            BTreeSet::from([100, 110]),
            ReadLimits::new(1_000_000, 1_000_000)?,
        )?)
        .await?;

    assert_eq!(
        plan.block_times.keys().copied().collect::<Vec<_>>(),
        vec![100, 101, 110, 111]
    );
    assert!(plan.lineage_invalid_intervals.is_empty());
    assert_eq!(plan.visible_through_block, 110);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn target_plan_accepts_rfq_checkpoint_before_next_block(pool: PgPool) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 101).await?;
    let checkpoint = seed_checkpoint_with_backends(
        &pool,
        1,
        1,
        100,
        CheckpointKind::Boundary,
        false,
        &[Backend::Rfq],
    )
    .await?;
    sqlx::query(
        "UPDATE state_history.checkpoints
         SET rfq_observed_at_ms = 100500
         WHERE id = $1",
    )
    .bind(checkpoint.id)
    .execute(&pool)
    .await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let plan = reader
        .plan_targets(&TargetPlanQuery::new(
            CHAIN_ID,
            vec![Backend::Rfq],
            BTreeSet::from([100]),
            ReadLimits::new(1_000_000, 1_000_000)?,
        )?)
        .await?;

    assert_eq!(plan.legs.len(), 1);
    assert_eq!(plan.legs[0].checkpoint.id, checkpoint.id);
    assert_eq!(plan.legs[0].checkpoint.rfq_observed_at_ms, Some(100_500));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn target_plan_keeps_safe_cells_when_one_block_time_is_missing(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 102).await?;
    sqlx::query(
        "DELETE FROM state_history.block_times
         WHERE chain_id = $1 AND block_number = 101",
    )
    .bind(database_i64(CHAIN_ID)?)
    .execute(&pool)
    .await?;
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_delta(&pool, 1, 1, 102, 1, &[Backend::Native]).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let plan = reader
        .plan_targets(&TargetPlanQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            BTreeSet::from([100, 101, 102]),
            ReadLimits::new(1_000_000, 1_000_000)?,
        )?)
        .await?;

    assert_eq!(plan.missing_block_times, BTreeSet::from([101]));
    assert!(plan.block_times.contains_key(&100));
    assert!(plan.block_times.contains_key(&102));
    assert!(!plan.legs.is_empty());
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn target_plan_marks_broken_canonical_lineage(pool: PgPool) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 111).await?;
    sqlx::query(
        "UPDATE state_history.block_times
         SET parent_hash = 'wrong-parent'
         WHERE chain_id = $1 AND block_number = 110",
    )
    .bind(database_i64(CHAIN_ID)?)
    .execute(&pool)
    .await?;
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_delta(&pool, 1, 1, 110, 1, &[Backend::Native]).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let plan = reader
        .plan_targets(&TargetPlanQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            BTreeSet::from([100, 110]),
            ReadLimits::new(1_000_000, 1_000_000)?,
        )?)
        .await?;

    assert_eq!(
        plan.lineage_invalid_intervals,
        vec![BlockInterval::new(110, 110)?]
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn token_anchor_stays_inside_the_selected_segment(pool: PgPool) -> anyhow::Result<()> {
    let first_boundary = seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    let interval = seed_checkpoint(&pool, 1, 10, 110, CheckpointKind::Interval, false).await?;
    let second_boundary =
        seed_checkpoint(&pool, 2, 0, 120, CheckpointKind::Boundary, false).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    assert_eq!(
        reader.select_token_anchor(&interval).await?,
        TokenAnchor::Available {
            checkpoint: Box::new(first_boundary),
            used_fallback: true,
        }
    );
    assert_eq!(
        reader.select_token_anchor(&second_boundary).await?,
        TokenAnchor::Missing
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
#[expect(
    clippy::expect_used,
    reason = "the rejected explicit pair is the fixture outcome"
)]
async fn checkpoint_pairs_are_adjacent_and_never_cross_segments(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_checkpoint(&pool, 1, 10, 110, CheckpointKind::Interval, true).await?;
    seed_checkpoint(&pool, 1, 20, 120, CheckpointKind::Interval, true).await?;
    seed_checkpoint(&pool, 2, 0, 200, CheckpointKind::Boundary, true).await?;
    seed_checkpoint(&pool, 2, 10, 210, CheckpointKind::Interval, true).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let pairs = reader
        .resolve_checkpoint_pairs(&CheckpointPairQuery::new(
            CHAIN_ID,
            CheckpointPairSelection::BlockRange(BlockInterval::new(100, 210)?),
        ))
        .await?;
    assert_eq!(pairs.len(), 3);
    assert_eq!(pairs[0].earlier.position, position(1, 0));
    assert_eq!(pairs[0].target.position, position(1, 10));
    assert_eq!(pairs[1].earlier.position, position(1, 10));
    assert_eq!(pairs[1].target.position, position(1, 20));
    assert_eq!(pairs[2].earlier.position, position(2, 0));
    assert_eq!(pairs[2].target.position, position(2, 10));

    let narrow_pairs = reader
        .resolve_checkpoint_pairs(&CheckpointPairQuery::new(
            CHAIN_ID,
            CheckpointPairSelection::BlockRange(BlockInterval::new(110, 120)?),
        ))
        .await?;
    assert_eq!(narrow_pairs.len(), 2);
    assert_eq!(narrow_pairs[0].earlier.position, position(1, 0));
    assert_eq!(narrow_pairs[0].target.position, position(1, 10));
    assert_eq!(narrow_pairs[1].earlier.position, position(1, 10));
    assert_eq!(narrow_pairs[1].target.position, position(1, 20));

    let bounded_pairs = reader
        .resolve_checkpoint_pairs(
            &CheckpointPairQuery::new(
                CHAIN_ID,
                CheckpointPairSelection::BlockRange(BlockInterval::new(100, 210)?),
            )
            .with_max_pairs(1),
        )
        .await?;
    assert_eq!(bounded_pairs.len(), 2);

    let error = reader
        .resolve_checkpoint_pairs(&CheckpointPairQuery::new(
            CHAIN_ID,
            CheckpointPairSelection::Explicit(vec![ExplicitCheckpointPair {
                earlier_position: position(1, 20),
                target_position: position(2, 0),
            }]),
        ))
        .await
        .expect_err("an explicit pair must not cross a segment boundary");
    assert!(error.to_string().contains("same segment"));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn backend_filter_keeps_incompatible_boundaries_as_segment_breaks(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_checkpoint(&pool, 1, 10, 110, CheckpointKind::Interval, true).await?;
    seed_checkpoint_with_backends(
        &pool,
        2,
        0,
        200,
        CheckpointKind::Boundary,
        false,
        &[Backend::Rfq],
    )
    .await?;
    seed_checkpoint(&pool, 2, 10, 210, CheckpointKind::Interval, true).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let pairs = reader
        .resolve_checkpoint_pairs(&CheckpointPairQuery::for_backends(
            CHAIN_ID,
            CheckpointPairSelection::BlockRange(BlockInterval::new(100, 210)?),
            vec![Backend::Native],
        ))
        .await?;

    assert_eq!(pairs.len(), 1);
    assert_eq!(pairs[0].earlier.position, position(1, 0));
    assert_eq!(pairs[0].target.position, position(1, 10));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn backend_filter_projects_out_incompatible_intervals_before_pairing(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_checkpoint(&pool, 1, 10, 110, CheckpointKind::Interval, true).await?;
    seed_checkpoint_with_backends(
        &pool,
        1,
        20,
        120,
        CheckpointKind::Interval,
        false,
        &[Backend::Rfq],
    )
    .await?;
    seed_checkpoint(&pool, 1, 30, 130, CheckpointKind::Interval, true).await?;
    seed_checkpoint(&pool, 1, 40, 140, CheckpointKind::Interval, true).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let pairs = reader
        .resolve_checkpoint_pairs(&CheckpointPairQuery::for_backends(
            CHAIN_ID,
            CheckpointPairSelection::BlockRange(BlockInterval::new(130, 140)?),
            vec![Backend::Native],
        ))
        .await?;

    assert_eq!(pairs.len(), 2);
    assert_eq!(pairs[0].earlier.position, position(1, 10));
    assert_eq!(pairs[0].target.position, position(1, 30));
    assert_eq!(pairs[1].earlier.position, position(1, 30));
    assert_eq!(pairs[1].target.position, position(1, 40));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn range_pairs_remain_globally_adjacent_across_nonmonotonic_blocks(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_checkpoint(&pool, 1, 10, 110, CheckpointKind::Interval, true).await?;
    seed_checkpoint(&pool, 1, 15, 999, CheckpointKind::Interval, true).await?;
    seed_checkpoint(&pool, 1, 20, 120, CheckpointKind::Interval, true).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let pairs = reader
        .resolve_checkpoint_pairs(&CheckpointPairQuery::new(
            CHAIN_ID,
            CheckpointPairSelection::BlockRange(BlockInterval::new(110, 120)?),
        ))
        .await?;

    assert_eq!(pairs.len(), 2);
    assert_eq!(pairs[0].earlier.position, position(1, 0));
    assert_eq!(pairs[0].target.position, position(1, 10));
    assert_eq!(pairs[1].earlier.position, position(1, 15));
    assert_eq!(pairs[1].target.position, position(1, 20));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn checkpoint_pair_plan_accounts_for_fallback_token_anchor_once(
    pool: PgPool,
) -> anyhow::Result<()> {
    let fallback = seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    let earlier = seed_checkpoint(&pool, 1, 10, 110, CheckpointKind::Interval, false).await?;
    let target = seed_checkpoint(&pool, 1, 20, 120, CheckpointKind::Interval, false).await?;

    let reader = StateHistoryReader::new(pool, object_store().await);
    let plan = reader
        .plan_checkpoint_pair(
            &state_history::CheckpointPair { earlier, target },
            vec![Backend::Native],
            ReadLimits::new(1_000, 2_100)?,
        )
        .await?;

    assert_eq!(
        plan.earlier_token_anchor,
        TokenAnchor::Available {
            checkpoint: Box::new(fallback.clone()),
            used_fallback: true,
        }
    );
    assert_eq!(
        plan.target_token_anchor,
        TokenAnchor::Available {
            checkpoint: Box::new(fallback),
            used_fallback: true,
        }
    );
    assert_eq!(plan.estimated_decoded_bytes, 2_100);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
#[expect(
    clippy::expect_used,
    reason = "the preflight rejection is the fixture outcome"
)]
async fn checkpoint_limit_fails_before_object_download(pool: PgPool) -> anyhow::Result<()> {
    let mut manifest = manifest(1, 0, 100, CheckpointKind::Boundary, true);
    manifest.compressed_bytes = Some(101);
    manifest.archive_bytes = Some(1_000);
    let reader = StateHistoryReader::new(pool, object_store().await);

    let error = reader
        .fetch_checkpoint_with_limit(&manifest, ReadLimits::new(100, 2_000)?)
        .await
        .expect_err("the declared compressed size exceeds the limit");
    assert!(matches!(
        error,
        ReadLimitError::CompressedBytesExceeded {
            declared: 101,
            limit: 100
        }
    ));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
#[expect(
    clippy::expect_used,
    reason = "the unknown-format rejection is the fixture outcome"
)]
async fn unknown_delta_format_fails_closed(pool: PgPool) -> anyhow::Result<()> {
    seed_block_times(&pool, 100, 101).await?;
    seed_checkpoint(&pool, 1, 0, 100, CheckpointKind::Boundary, true).await?;
    seed_delta(&pool, 1, 1, 101, 99, &[Backend::Native]).await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let error = reader
        .plan_targets(&TargetPlanQuery::new(
            CHAIN_ID,
            vec![Backend::Native],
            BTreeSet::from([100, 101]),
            ReadLimits::new(1_000_000, 1_000_000)?,
        )?)
        .await
        .expect_err("unknown delta formats must fail closed");
    assert!(error
        .to_string()
        .contains("unsupported delta payload format 99"));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn a_position_range_returns_the_stored_updates_between_its_ends(
    pool: PgPool,
) -> anyhow::Result<()> {
    // Stored out of order, and the latest one carries only RFQ.
    seed_delta(&pool, 1, 9, 109, 1, &[Backend::Native]).await?;
    seed_delta(&pool, 1, 12, 112, 1, &[Backend::Rfq]).await?;
    seed_delta(&pool, 1, 5, 105, 1, &[Backend::Native]).await?;
    seed_delta(&pool, 1, 8, 108, 1, &[Backend::Rfq]).await?;
    seed_delta(&pool, 1, 7, 107, 1, &[Backend::Native, Backend::Rfq]).await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let range = reader
        .read_position_range(
            &PositionRangeQuery::new(
                CHAIN_ID,
                position(1, 5),
                position(1, 9),
                vec![Backend::Native],
            ),
            ReadLimits::unbounded(),
        )
        .await?;

    let positions = range
        .deltas
        .iter()
        .map(|delta| delta.position)
        .collect::<Vec<_>>();
    assert_eq!(positions, [position(1, 7), position(1, 9)]);
    let backends = range
        .deltas
        .iter()
        .map(|delta| {
            delta
                .applicable_backends
                .iter()
                .map(|cursor| cursor.backend)
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(backends, [vec![Backend::Native], vec![Backend::Native]]);
    assert_eq!(
        range.deltas[0].raw_payload.get(),
        r#"{"generation":1,"messageSeq":7}"#
    );
    assert_eq!(range.last_stored, Some(position(1, 12)));
    assert!(range.gaps.is_empty() && range.boundaries.is_empty());
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn a_position_range_reports_the_gaps_and_boundaries_inside_it(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_delta(&pool, 1, 9, 109, 1, &[Backend::Native]).await?;
    seed_gap(&pool, 1, 3, 4, None, None).await?;
    seed_gap(&pool, 1, 6, 9, None, None).await?;
    seed_gap(&pool, 1, 10, 11, None, None).await?;
    seed_checkpoint(&pool, 1, 8, 108, CheckpointKind::Boundary, false).await?;
    seed_checkpoint(&pool, 1, 14, 114, CheckpointKind::Boundary, false).await?;
    sqlx::query(
        "UPDATE state_history.checkpoints SET status = 'failed', error = 'export failed'
         WHERE generation = 1 AND message_seq = 14",
    )
    .execute(&pool)
    .await?;
    seed_checkpoint(&pool, 2, 0, 120, CheckpointKind::Boundary, false).await?;
    seed_checkpoint(&pool, 2, 5, 125, CheckpointKind::Interval, false).await?;
    seed_delta(&pool, 2, 6, 126, 1, &[Backend::Native]).await?;
    seed_checkpoint(&pool, 2, 6, 126, CheckpointKind::Boundary, false).await?;
    seed_checkpoint(&pool, 3, 0, 130, CheckpointKind::Boundary, false).await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let range = reader
        .read_position_range(
            &PositionRangeQuery::new(
                CHAIN_ID,
                position(1, 8),
                position(2, 6),
                vec![Backend::Native],
            ),
            ReadLimits::unbounded(),
        )
        .await?;

    let gaps = range
        .gaps
        .iter()
        .map(|gap| (gap.from_position, gap.to_position))
        .collect::<Vec<_>>();
    assert_eq!(
        gaps,
        [
            (Some(position(1, 6)), Some(position(1, 9))),
            (Some(position(1, 10)), Some(position(1, 11)))
        ]
    );
    let boundaries = range
        .boundaries
        .iter()
        .map(|checkpoint| checkpoint.position)
        .collect::<Vec<_>>();
    assert_eq!(
        boundaries,
        [position(1, 14), position(2, 0), position(2, 6)]
    );
    assert_eq!(range.boundaries[0].status, CheckpointStatus::Failed);
    assert_eq!(range.deltas.len(), 2);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn only_a_stored_delta_bounds_what_is_stored_and_a_later_gap_does_not(
    pool: PgPool,
) -> anyhow::Result<()> {
    let reader = StateHistoryReader::new(pool.clone(), object_store().await);
    let query = PositionRangeQuery::new(
        CHAIN_ID,
        position(1, 100),
        position(1, 111),
        vec![Backend::Native],
    );

    let empty = reader
        .read_position_range(&query, ReadLimits::unbounded())
        .await?;
    // The writer stored 101, while 102 to 110 still wait in its queue and the
    // overflow of 111 is already recorded as a gap.
    seed_delta(&pool, 1, 101, 201, 1, &[Backend::Native]).await?;
    seed_gap(&pool, 1, 111, 111, None, None).await?;
    let queued = reader
        .read_position_range(&query, ReadLimits::unbounded())
        .await?;

    assert_eq!(empty.last_stored, None);
    assert_eq!(queued.last_stored, Some(position(1, 101)));
    assert_eq!(queued.gaps.len(), 1);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn a_newer_generation_does_not_bound_what_an_older_one_stored(
    pool: PgPool,
) -> anyhow::Result<()> {
    // The new writer of generation 469 already stored while the old writer of
    // 468 may still drain its queue.
    seed_delta(&pool, 468, 5, 105, 1, &[Backend::Native]).await?;
    seed_delta(&pool, 469, 1, 110, 1, &[Backend::Native]).await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let range = reader
        .read_position_range(
            &PositionRangeQuery::new(
                CHAIN_ID,
                position(468, 0),
                position(468, 10),
                vec![Backend::Native],
            ),
            ReadLimits::unbounded(),
        )
        .await?;

    assert_eq!(range.last_stored, Some(position(468, 5)));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn a_query_built_with_unsorted_backends_keeps_each_requested_partition(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_delta(&pool, 1, 7, 107, 1, &[Backend::Native, Backend::Rfq]).await?;
    let reader = StateHistoryReader::new(pool, object_store().await);
    let query = PositionRangeQuery {
        chain_id: CHAIN_ID,
        after: position(1, 5),
        through: position(1, 9),
        backends: vec![Backend::Rfq, Backend::Native],
    };

    let range = reader
        .read_position_range(&query, ReadLimits::unbounded())
        .await?;

    let mut backends = range.deltas[0]
        .applicable_backends
        .iter()
        .map(|cursor| cursor.backend)
        .collect::<Vec<_>>();
    backends.sort_unstable();
    assert_eq!(backends, [Backend::Native, Backend::Rfq]);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
#[expect(
    clippy::expect_used,
    reason = "the limit rejections are the fixture outcome"
)]
async fn a_position_range_holds_its_deltas_to_both_byte_limits(pool: PgPool) -> anyhow::Result<()> {
    seed_delta(&pool, 1, 7, 107, 1, &[Backend::Native]).await?;
    seed_delta(&pool, 1, 9, 109, 1, &[Backend::Native]).await?;
    let (compressed, largest_compressed): (i64, i64) = sqlx::query_as(
        "SELECT sum(octet_length(payload))::bigint, max(octet_length(payload))::bigint
         FROM state_history.deltas",
    )
    .fetch_one(&pool)
    .await?;
    let compressed = u64::try_from(compressed)?;
    let decoded = [7, 9]
        .map(|seq| format!(r#"{{"generation":1,"messageSeq":{seq}}}"#).len() as u64)
        .iter()
        .sum::<u64>();
    assert!(u64::try_from(largest_compressed)? < compressed);
    let reader = StateHistoryReader::new(pool, object_store().await);
    let query = PositionRangeQuery::new(
        CHAIN_ID,
        position(1, 5),
        position(1, 9),
        vec![Backend::Native],
    );

    let exact = reader
        .read_position_range(&query, ReadLimits::new(compressed, decoded)?)
        .await?;
    let compressed_short = reader
        .read_position_range(&query, ReadLimits::new(compressed - 1, decoded)?)
        .await
        .expect_err("the two deltas exceed the compressed limit together");
    let decoded_short = reader
        .read_position_range(&query, ReadLimits::new(compressed, decoded - 1)?)
        .await
        .expect_err("the two deltas exceed the decoded limit together");

    assert_eq!(exact.deltas.len(), 2);
    assert_eq!(exact.estimated_decoded_bytes, decoded);
    assert!(matches!(
        compressed_short.downcast_ref::<ReadLimitError>(),
        Some(ReadLimitError::CompressedBytesExceeded { .. })
    ));
    assert!(matches!(
        decoded_short.downcast_ref::<ReadLimitError>(),
        Some(ReadLimitError::DecodedBytesExceeded { .. })
    ));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL"]
async fn a_corrupt_delta_fails_the_whole_position_range(pool: PgPool) -> anyhow::Result<()> {
    seed_delta(&pool, 1, 7, 107, 1, &[Backend::Native]).await?;
    seed_delta(&pool, 1, 9, 109, 1, &[Backend::Native]).await?;
    sqlx::query(
        "UPDATE state_history.deltas SET payload_sha256 = repeat('0', 64)
         WHERE generation = 1 AND message_seq = 9",
    )
    .execute(&pool)
    .await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let read = reader
        .read_position_range(
            &PositionRangeQuery::new(
                CHAIN_ID,
                position(1, 5),
                position(1, 9),
                vec![Backend::Native],
            ),
            ReadLimits::unbounded(),
        )
        .await;

    let error = read
        .err()
        .context("a corrupt delta returns no partial range")?;
    assert!(matches!(
        error.downcast_ref::<StoredPayloadError>(),
        Some(StoredPayloadError::Sha256Mismatch(at)) if *at == position(1, 9)
    ));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_folds_the_stored_updates_into_its_checkpoint(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 21, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(
        &pool,
        position(21, 10),
        110,
        vec![vec![raw_message(
            110,
            vec![component("a", 0), component("b", 5)],
            None,
            &[],
        )]],
    )
    .await?;
    seed_raw_update(
        &pool,
        position(21, 11),
        raw_message(111, Vec::new(), Some(liquidity_change("a", 9)), &[]),
    )
    .await?;
    seed_raw_update(
        &pool,
        position(21, 12),
        raw_message(112, vec![component("c", 3)], None, &[]),
    )
    .await?;
    seed_raw_update(
        &pool,
        position(21, 13),
        raw_message(113, Vec::new(), None, &["b"]),
    )
    .await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let snapshot = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(21, 13), vec![Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await?;

    assert_eq!(snapshot.checkpoint.position, position(21, 10));
    let [partition] = snapshot.partitions.as_slice() else {
        anyhow::bail!("expected one native partition");
    };
    assert_eq!(partition.backend, BroadcasterBackend::Native);
    assert_eq!(partition.block_number, 113);
    let [message] = partition.messages.as_slice() else {
        anyhow::bail!("expected one protocol message");
    };
    assert_eq!(message.message.header.number, 113);
    assert!(message.message.deltas.is_none());
    assert_eq!(
        liquidities(message),
        [("a".to_string(), 9), ("c".to_string(), 3)]
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_at_a_checkpoint_is_that_checkpoint(pool: PgPool) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 22, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(
        &pool,
        position(22, 10),
        110,
        vec![vec![raw_message(110, vec![component("a", 4)], None, &[])]],
    )
    .await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let snapshot = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(22, 10), vec![Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await?;

    let [partition] = snapshot.partitions.as_slice() else {
        anyhow::bail!("expected one native partition");
    };
    assert_eq!(partition.block_number, 110);
    assert_eq!(liquidities(&partition.messages[0]), [("a".to_string(), 4)]);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_waits_until_its_position_is_stored(pool: PgPool) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 23, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(
        &pool,
        position(23, 10),
        110,
        vec![vec![raw_message(110, vec![component("a", 1)], None, &[])]],
    )
    .await?;
    seed_raw_update(
        &pool,
        position(23, 11),
        raw_message(111, Vec::new(), Some(liquidity_change("a", 2)), &[]),
    )
    .await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let error = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(23, 12), vec![Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await
        .err()
        .context("a position past the stored history must be refused")?;

    assert!(matches!(
        error,
        RawSnapshotError::NotYetStored { last_stored: Some(last), .. } if last == position(23, 11)
    ));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_refuses_a_recorded_gap_before_waiting_for_the_rest(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 24, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(
        &pool,
        position(24, 10),
        110,
        vec![vec![raw_message(110, vec![component("a", 1)], None, &[])]],
    )
    .await?;
    seed_raw_update(
        &pool,
        position(24, 11),
        raw_message(111, Vec::new(), Some(liquidity_change("a", 2)), &[]),
    )
    .await?;
    seed_gap(&pool, 24, 12, 12, Some((112, 112)), None).await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let error = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(24, 12), vec![Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await
        .err()
        .context("a gap before the position must be refused")?;

    assert!(matches!(error, RawSnapshotError::Gaps { ref gaps, .. } if gaps.len() == 1));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_refuses_a_boundary_before_waiting_for_the_rest(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 25, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(
        &pool,
        position(25, 10),
        110,
        vec![vec![raw_message(110, vec![component("a", 1)], None, &[])]],
    )
    .await?;
    sqlx::query(
        "INSERT INTO state_history.checkpoints
            (chain_id, generation, message_seq, kind, block_number, backends)
         VALUES ($1, 25, 12, 'boundary', 112, ARRAY['native'])",
    )
    .bind(database_i64(CHAIN_ID)?)
    .execute(&pool)
    .await?;
    seed_raw_update(
        &pool,
        position(25, 11),
        raw_message(111, Vec::new(), Some(liquidity_change("a", 2)), &[]),
    )
    .await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let error = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(25, 12), vec![Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await
        .err()
        .context("updates never carry state across a boundary")?;

    assert!(matches!(
        error,
        RawSnapshotError::Boundaries { ref boundaries, .. } if boundaries.len() == 1
    ));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_never_starts_before_its_segment(pool: PgPool) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 26, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(
        &pool,
        position(26, 10),
        110,
        vec![vec![raw_message(110, vec![component("a", 1)], None, &[])]],
    )
    .await?;
    seed_checkpoint_with_backends(
        &pool,
        26,
        12,
        112,
        CheckpointKind::Boundary,
        false,
        &[Backend::Rfq],
    )
    .await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let error = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(26, 13), vec![Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await
        .err()
        .context("a checkpoint before the segment boundary must not be used")?;

    assert!(matches!(error, RawSnapshotError::NoCheckpoint(at) if at == position(26, 13)));
    Ok(())
}

/// A position in a new generation never starts from the previous generation's
/// checkpoint. It waits while the new generation's boundary is missing or
/// writing, and is refused for good once a failed capture left its gap.
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_never_starts_from_an_earlier_generation(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 34, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(
        &pool,
        position(34, 10),
        110,
        vec![vec![raw_message(110, vec![component("a", 1)], None, &[])]],
    )
    .await?;
    seed_raw_update(
        &pool,
        position(35, 2),
        raw_message(111, Vec::new(), Some(liquidity_change("a", 2)), &[]),
    )
    .await?;
    let reader = StateHistoryReader::new(pool.clone(), object_store().await);
    let query = RawSnapshotQuery::new(CHAIN_ID, position(35, 2), vec![Backend::Native]);
    let read = || reader.read_raw_snapshot(&query, ReadLimits::unbounded());

    assert!(matches!(
        read().await,
        Err(RawSnapshotError::BoundaryNotYetStored(_))
    ));
    sqlx::query(
        "INSERT INTO state_history.checkpoints
            (chain_id, generation, message_seq, kind, block_number, backends)
         VALUES ($1, 35, 1, 'boundary', 111, ARRAY['native'])",
    )
    .bind(database_i64(CHAIN_ID)?)
    .execute(&pool)
    .await?;
    assert!(matches!(
        read().await,
        Err(RawSnapshotError::BoundaryNotYetStored(_))
    ));
    sqlx::query("DELETE FROM state_history.checkpoints WHERE chain_id = $1 AND generation = 35")
        .bind(database_i64(CHAIN_ID)?)
        .execute(&pool)
        .await?;
    sqlx::query(
        "INSERT INTO state_history.gaps
            (chain_id, generation, from_message_seq, to_message_seq, reason)
         VALUES ($1, 35, 1, 1, 'checkpoint_failed')",
    )
    .bind(database_i64(CHAIN_ID)?)
    .execute(&pool)
    .await?;
    assert!(matches!(
        read().await,
        Err(RawSnapshotError::NoCheckpoint(at)) if at == position(35, 2)
    ));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_joins_split_protocols_and_updates_only_the_changed_one(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 28, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(
        &pool,
        position(28, 10),
        110,
        vec![
            vec![
                raw_message(110, vec![component("a", 1), component("b", 2)], None, &[]),
                raw_protocol_message("uniswap_v3", 109, vec![component("x", 7)], None, &[]),
            ],
            vec![raw_message(110, vec![component("c", 3)], None, &[])],
        ],
    )
    .await?;
    let changed = raw_message(111, Vec::new(), Some(liquidity_change("a", 9)), &[]);
    let mut statuses = sync_statuses(std::slice::from_ref(&changed));
    statuses.insert(
        "uniswap_v3".to_string(),
        BroadcasterProtocolSyncStatus::from_synchronizer_state(&SynchronizerState::Ready(header(
            109,
        ))),
    );
    seed_raw_update_partition(
        &pool,
        position(28, 11),
        BroadcasterUpdatePartition::with_messages(
            BroadcasterBackend::Native,
            111,
            vec![changed],
            statuses.clone(),
        ),
    )
    .await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let snapshot = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(28, 11), vec![Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await?;

    let [partition] = snapshot.partitions.as_slice() else {
        anyhow::bail!("expected one native partition");
    };
    assert_eq!(partition.block_number, 111);
    assert_eq!(partition.sync_statuses, statuses);
    let [v2, v3] = partition.messages.as_slice() else {
        anyhow::bail!("expected two protocol messages");
    };
    assert_eq!(v2.protocol, "uniswap_v2");
    assert_eq!(v2.message.header, header(111));
    assert_eq!(
        liquidities(v2),
        [
            ("a".to_string(), 9),
            ("b".to_string(), 2),
            ("c".to_string(), 3)
        ]
    );
    assert_eq!(v3.protocol, "uniswap_v3");
    assert_eq!(v3.message.header, header(109));
    assert_eq!(liquidities(v3), [("x".to_string(), 7)]);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_refuses_a_checkpoint_without_the_declared_partition(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 29, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(&pool, position(29, 10), 110, Vec::new()).await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let error = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(29, 10), vec![Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await
        .err()
        .context("a declared partition missing from the chunks must be refused")?;

    assert!(matches!(
        error,
        RawSnapshotError::Read(ref error) if error.to_string().contains("has no native partition")
    ));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_takes_a_sync_only_update_and_keeps_the_market(
    pool: PgPool,
) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 30, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(
        &pool,
        position(30, 10),
        110,
        vec![vec![raw_message(110, vec![component("a", 1)], None, &[])]],
    )
    .await?;
    let statuses = BTreeMap::from([(
        "uniswap_v2".to_string(),
        BroadcasterProtocolSyncStatus::from_synchronizer_state(&SynchronizerState::Ready(header(
            111,
        ))),
    )]);
    seed_raw_update_partition(
        &pool,
        position(30, 11),
        BroadcasterUpdatePartition::with_messages(
            BroadcasterBackend::Native,
            111,
            Vec::new(),
            statuses.clone(),
        ),
    )
    .await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let snapshot = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(30, 11), vec![Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await?;

    let [partition] = snapshot.partitions.as_slice() else {
        anyhow::bail!("expected one native partition");
    };
    assert_eq!(partition.block_number, 111);
    assert_eq!(partition.sync_statuses, statuses);
    let [message] = partition.messages.as_slice() else {
        anyhow::bail!("expected one protocol message");
    };
    assert_eq!(message.message.header, header(110));
    assert_eq!(liquidities(message), [("a".to_string(), 1)]);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_passes_a_gap_that_lost_only_rfq(pool: PgPool) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 31, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(
        &pool,
        position(31, 10),
        110,
        vec![vec![raw_message(110, vec![component("a", 1)], None, &[])]],
    )
    .await?;
    seed_gap(&pool, 31, 11, 11, None, Some((111_000, 111_000))).await?;
    seed_raw_update(
        &pool,
        position(31, 12),
        raw_message(112, Vec::new(), Some(liquidity_change("a", 2)), &[]),
    )
    .await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let snapshot = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(31, 12), vec![Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await?;

    let [partition] = snapshot.partitions.as_slice() else {
        anyhow::bail!("expected one native partition");
    };
    assert_eq!(partition.block_number, 112);
    assert_eq!(liquidities(&partition.messages[0]), [("a".to_string(), 2)]);
    Ok(())
}

/// Books rebuild in stream order between native updates, and a gap that lost
/// only book updates loses a snapshot with books while one without passes.
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_rebuilds_books_between_native_updates(pool: PgPool) -> anyhow::Result<()> {
    let all = [Backend::Native, Backend::Rfq, Backend::PropAmm];
    seed_checkpoint_with_backends(&pool, 38, 1, 100, CheckpointKind::Boundary, false, &all).await?;
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../simulator-core/tests/fixtures/wire/rfq_update.json"
    ))?;
    let book: BroadcasterStateEntry =
        serde_json::from_value(fixture["partitions"][0]["newPairs"][0].clone())?;
    let mut repriced = serde_json::to_value(&book)?;
    repriced["state"]["state"]["book"]["bids"][0]["price"] = serde_json::json!(2_500.0);
    let repriced: BroadcasterStateEntry = serde_json::from_value(repriced)?;
    let native = raw_message(110, vec![component("a", 1)], None, &[]);
    seed_checkpoint_archive(
        &pool,
        position(38, 10),
        110,
        vec![
            BroadcasterBackend::Native,
            BroadcasterBackend::Rfq,
            BroadcasterBackend::PropAmm,
        ],
        vec![vec![
            BroadcasterSnapshotPartition::with_messages(
                BroadcasterBackend::Native,
                110,
                vec![native.clone()],
                sync_statuses(&[native]),
            ),
            BroadcasterSnapshotPartition::new(
                BroadcasterBackend::Rfq,
                110,
                vec![book.clone()],
                BTreeMap::new(),
            ),
            BroadcasterSnapshotPartition::new(
                BroadcasterBackend::PropAmm,
                110,
                Vec::new(),
                BTreeMap::new(),
            ),
        ]],
    )
    .await?;
    let liquidity = |block, liquidity| {
        raw_message(
            block,
            Vec::new(),
            Some(liquidity_change("a", liquidity)),
            &[],
        )
    };
    seed_raw_update(&pool, position(38, 11), liquidity(111, 2)).await?;
    seed_raw_update_partition(
        &pool,
        position(38, 12),
        BroadcasterUpdatePartition::new(
            BroadcasterBackend::Rfq,
            111,
            Vec::new(),
            vec![BroadcasterStateDelta::new(
                book.component_id.clone(),
                BroadcasterBackend::Rfq,
                repriced.state.clone(),
            )],
            Vec::new(),
            BTreeMap::new(),
        ),
    )
    .await?;
    seed_raw_update(&pool, position(38, 13), liquidity(112, 3)).await?;
    let reader = StateHistoryReader::new(pool.clone(), object_store().await);
    let query = |at, backends: &[Backend]| RawSnapshotQuery::new(CHAIN_ID, at, backends.to_vec());

    let snapshot = reader
        .read_raw_snapshot(&query(position(38, 13), &all), ReadLimits::unbounded())
        .await?;

    let [native, rfq, prop_amm] = snapshot.partitions.as_slice() else {
        anyhow::bail!("expected a native, an RFQ and a prop AMM partition");
    };
    assert_eq!(liquidities(&native.messages[0]), [("a".to_string(), 3)]);
    assert_eq!(rfq.block_number, 111);
    assert_eq!(
        serde_json::to_value(&rfq.states)?,
        serde_json::to_value([repriced])?
    );
    assert!(prop_amm.states.is_empty());

    seed_gap(&pool, 38, 14, 14, None, Some((112_000, 112_000))).await?;
    seed_raw_update(&pool, position(38, 15), liquidity(113, 4)).await?;
    reader
        .read_raw_snapshot(
            &query(position(38, 15), &[Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await?;
    assert!(matches!(
        reader
            .read_raw_snapshot(&query(position(38, 15), &all), ReadLimits::unbounded())
            .await,
        Err(RawSnapshotError::Gaps { .. })
    ));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_snapshot_refuses_an_update_with_decoded_state(pool: PgPool) -> anyhow::Result<()> {
    seed_checkpoint(&pool, 32, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint(
        &pool,
        position(32, 10),
        110,
        vec![vec![raw_message(110, vec![component("a", 1)], None, &[])]],
    )
    .await?;
    let removed = tycho_simulation::protocol::models::ProtocolComponent::new(
        Bytes::from([4u8; 20]),
        "uniswap_v2".to_string(),
        "uniswap_v2".to_string(),
        Chain::Base,
        Vec::new(),
        Vec::new(),
        HashMap::new(),
        Bytes::from([5u8; 32]),
        chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0)
            .unwrap_or_default()
            .naive_utc(),
    );
    seed_raw_update_partition(
        &pool,
        position(32, 11),
        BroadcasterUpdatePartition::new(
            BroadcasterBackend::Native,
            111,
            Vec::new(),
            Vec::new(),
            vec![BroadcasterRemovedPair::new("a", removed)],
            BTreeMap::new(),
        ),
    )
    .await?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let error = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(32, 11), vec![Backend::Native]),
            ReadLimits::unbounded(),
        )
        .await
        .err()
        .context("a decoded change to a raw partition must not be skipped")?;

    assert!(matches!(
        error,
        RawSnapshotError::Read(ref error) if error.to_string().contains("carries decoded state")
    ));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires the state-history integration PostgreSQL and MinIO"]
async fn a_raw_vm_snapshot_matches_the_live_merge_of_the_same_messages(
    pool: PgPool,
) -> anyhow::Result<()> {
    let (shared, deleted) = (vm_account(7, &[(1, 1)]), vm_account(8, &[(2, 2)]));
    let balancer = vm_message("vm:balancer_v2", 110, vec![shared.clone()], None);
    let curve = vm_message("vm:curve", 110, vec![shared.clone(), deleted.clone()], None);
    let mut changes = BlockAggregatedChanges::default();
    changes.account_deltas.insert(
        shared.address.clone(),
        AccountDelta::new(
            Chain::Base,
            shared.address.clone(),
            HashMap::from([(Bytes::from([1u8; 32]), Some(Bytes::from([9u8; 32])))]),
            None,
            None,
            ChangeType::Update,
        ),
    );
    changes.account_deltas.insert(
        deleted.address.clone(),
        AccountDelta::new(
            Chain::Base,
            deleted.address.clone(),
            HashMap::new(),
            None,
            None,
            ChangeType::Deletion,
        ),
    );
    let update = vm_message("vm:curve", 111, Vec::new(), Some(changes));
    seed_checkpoint(&pool, 33, 1, 100, CheckpointKind::Boundary, false).await?;
    seed_raw_checkpoint_for(
        &pool,
        position(33, 10),
        110,
        BroadcasterBackend::Vm,
        vec![
            vec![
                balancer.clone(),
                vm_message("vm:curve", 110, vec![shared.clone()], None),
            ],
            vec![vm_message("vm:curve", 110, vec![deleted.clone()], None)],
        ],
    )
    .await?;
    seed_raw_update_partition(
        &pool,
        position(33, 11),
        BroadcasterUpdatePartition::with_messages(
            BroadcasterBackend::Vm,
            111,
            vec![update.clone()],
            sync_statuses(std::slice::from_ref(&update)),
        ),
    )
    .await?;
    let mut live = vec![balancer, curve];
    apply_raw_protocol_messages(&mut live, std::slice::from_ref(&update))?;
    let reader = StateHistoryReader::new(pool, object_store().await);

    let snapshot = reader
        .read_raw_snapshot(
            &RawSnapshotQuery::new(CHAIN_ID, position(33, 11), vec![Backend::Vm]),
            ReadLimits::unbounded(),
        )
        .await?;

    let [partition] = snapshot.partitions.as_slice() else {
        anyhow::bail!("expected one VM partition");
    };
    assert_eq!(partition.backend, BroadcasterBackend::Vm);
    assert_eq!(partition.block_number, 111);
    assert_eq!(
        partition.sync_statuses,
        sync_statuses(std::slice::from_ref(&update))
    );
    assert_eq!(
        serde_json::to_value(&partition.messages)?,
        serde_json::to_value(&live)?
    );
    for message in &partition.messages {
        let storage = &message.message.snapshots.vm_storage;
        assert_eq!(
            storage[&shared.address].slots[&Bytes::from([1u8; 32])],
            Bytes::from([9u8; 32])
        );
        assert!(!storage.contains_key(&deleted.address));
    }
    Ok(())
}

async fn seed_checkpoint(
    pool: &PgPool,
    generation: u64,
    message_seq: u64,
    block_number: u64,
    kind: CheckpointKind,
    with_tokens: bool,
) -> anyhow::Result<CheckpointManifest> {
    seed_checkpoint_with_backends(
        pool,
        generation,
        message_seq,
        block_number,
        kind,
        with_tokens,
        &[Backend::Native],
    )
    .await
}

async fn seed_checkpoint_with_backends(
    pool: &PgPool,
    generation: u64,
    message_seq: u64,
    block_number: u64,
    kind: CheckpointKind,
    with_tokens: bool,
    backends: &[Backend],
) -> anyhow::Result<CheckpointManifest> {
    insert_complete_checkpoint(
        pool,
        manifest(generation, message_seq, block_number, kind, with_tokens),
        backends,
    )
    .await
}

async fn insert_complete_checkpoint(
    pool: &PgPool,
    checkpoint: CheckpointManifest,
    backends: &[Backend],
) -> anyhow::Result<CheckpointManifest> {
    let backend_values = backends
        .iter()
        .map(|backend| backend.as_str())
        .collect::<Vec<_>>();
    let token = checkpoint.token_reference.as_ref();
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO state_history.checkpoints
            (chain_id, generation, message_seq, kind, block_number, rfq_observed_at_ms, prop_amm_observed_at_ms,
             backends, s3_key, archive_sha256, archive_bytes, compressed_bytes,
             token_s3_key, token_sha256, token_count, token_bytes, status, completed_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
                 'complete', now())
         RETURNING id",
    )
    .bind(database_i64(CHAIN_ID)?)
    .bind(database_i64(checkpoint.position.generation)?)
    .bind(database_i64(checkpoint.position.message_seq)?)
    .bind(checkpoint.kind.as_str())
    .bind(database_i64(checkpoint.block_number)?)
    .bind(
        backends
            .contains(&Backend::Rfq)
            .then(|| database_i64(checkpoint.block_number * 1_000))
            .transpose()?,
    )
    .bind(
        backends.contains(&Backend::PropAmm).then(|| database_i64(checkpoint.block_number * 1_000)).transpose()?,
    )
    .bind(backend_values)
    .bind(checkpoint.s3_key.as_deref())
    .bind(checkpoint.archive_sha256.as_deref())
    .bind(checkpoint.archive_bytes.map(database_i64).transpose()?)
    .bind(checkpoint.compressed_bytes.map(database_i64).transpose()?)
    .bind(token.map(|reference| reference.s3_key.as_str()))
    .bind(token.map(|reference| reference.sha256.as_str()))
    .bind(
        token
            .map(|reference| database_i64(reference.token_count))
            .transpose()?,
    )
    .bind(
        token
            .map(|reference| database_i64(reference.token_bytes))
            .transpose()?,
    )
    .fetch_one(pool)
    .await?;
    Ok(CheckpointManifest {
        id,
        state_version: None,
        backends: backends.to_vec(),
        ..checkpoint
    })
}

async fn seed_delta(
    pool: &PgPool,
    generation: u64,
    message_seq: u64,
    block_number: u64,
    payload_format_version: i16,
    backends: &[Backend],
) -> anyhow::Result<()> {
    let raw = RawValue::from_string(format!(
        r#"{{"generation":{generation},"messageSeq":{message_seq}}}"#
    ))?;
    seed_delta_payload(
        pool,
        position(generation, message_seq),
        block_number,
        payload_format_version,
        backends,
        &raw,
    )
    .await
}

async fn seed_delta_payload(
    pool: &PgPool,
    position: StreamPosition,
    block_number: u64,
    payload_format_version: i16,
    backends: &[Backend],
    raw: &RawValue,
) -> anyhow::Result<()> {
    let StreamPosition {
        generation,
        message_seq,
    } = position;
    let canonical = raw.get().as_bytes();
    let payload = zstd::stream::encode_all(canonical, 3)?;
    let sha256 = hex::encode(sha2::Sha256::digest(canonical));
    let delta_id: i64 = sqlx::query_scalar(
        "INSERT INTO state_history.deltas
            (chain_id, generation, message_seq, block_number, observed_at_ms, payload,
             payload_sha256, payload_format_version)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         RETURNING id",
    )
    .bind(database_i64(CHAIN_ID)?)
    .bind(database_i64(generation)?)
    .bind(database_i64(message_seq)?)
    .bind(database_i64(block_number)?)
    .bind(database_i64(block_number * 1_000)?)
    .bind(payload)
    .bind(sha256)
    .bind(payload_format_version)
    .fetch_one(pool)
    .await?;
    for backend in backends {
        let (block_cursor, time_cursor) = match backend {
            Backend::Native | Backend::Vm => (Some(block_number), None),
            Backend::Rfq | Backend::PropAmm => (None, Some(block_number * 1_000)),
        };
        sqlx::query(
            "INSERT INTO state_history.delta_backends
                (delta_id, chain_id, backend, generation, message_seq, block_number, observed_at_ms)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(delta_id)
        .bind(database_i64(CHAIN_ID)?)
        .bind(backend.as_str())
        .bind(database_i64(generation)?)
        .bind(database_i64(message_seq)?)
        .bind(block_cursor.map(database_i64).transpose()?)
        .bind(time_cursor.map(database_i64).transpose()?)
        .execute(pool)
        .await?;
    }
    Ok(())
}

async fn seed_gap(
    pool: &PgPool,
    generation: u64,
    from_message_seq: u64,
    to_message_seq: u64,
    block_bounds: Option<(u64, u64)>,
    time_bounds: Option<(u64, u64)>,
) -> anyhow::Result<()> {
    seed_gap_with_cursors(
        pool,
        generation,
        from_message_seq,
        to_message_seq,
        GapCursors {
            from_block: block_bounds.map(|bounds| bounds.0),
            to_block: block_bounds.map(|bounds| bounds.1),
            from_observed_at_ms: time_bounds.map(|bounds| bounds.0),
            to_observed_at_ms: time_bounds.map(|bounds| bounds.1),
        },
    )
    .await
}

#[derive(Clone, Copy, Default)]
struct GapCursors {
    from_block: Option<u64>,
    to_block: Option<u64>,
    from_observed_at_ms: Option<u64>,
    to_observed_at_ms: Option<u64>,
}

async fn seed_gap_with_cursors(
    pool: &PgPool,
    generation: u64,
    from_message_seq: u64,
    to_message_seq: u64,
    cursors: GapCursors,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO state_history.gaps
            (chain_id, generation, from_message_seq, to_message_seq, reason,
             from_block_number, to_block_number, from_observed_at_ms, to_observed_at_ms)
         VALUES ($1, $2, $3, $4, 'write_failed', $5, $6, $7, $8)",
    )
    .bind(database_i64(CHAIN_ID)?)
    .bind(database_i64(generation)?)
    .bind(database_i64(from_message_seq)?)
    .bind(database_i64(to_message_seq)?)
    .bind(cursors.from_block.map(database_i64).transpose()?)
    .bind(cursors.to_block.map(database_i64).transpose()?)
    .bind(cursors.from_observed_at_ms.map(database_i64).transpose()?)
    .bind(cursors.to_observed_at_ms.map(database_i64).transpose()?)
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_block_times(pool: &PgPool, start: u64, end: u64) -> anyhow::Result<()> {
    for block_number in start..=end {
        sqlx::query(
            "INSERT INTO state_history.block_times
                (chain_id, block_number, timestamp_ms, block_hash, parent_hash,
                 source_generation, source_message_seq)
             VALUES ($1, $2, $3, $4, $5, 1, $6)",
        )
        .bind(database_i64(CHAIN_ID)?)
        .bind(database_i64(block_number)?)
        .bind(database_i64(block_number * 1_000)?)
        .bind(format!("hash-{block_number}"))
        .bind(format!("hash-{}", block_number.saturating_sub(1)))
        .bind(database_i64(block_number - start + 1)?)
        .execute(pool)
        .await?;
    }
    Ok(())
}

fn manifest(
    generation: u64,
    message_seq: u64,
    block_number: u64,
    kind: CheckpointKind,
    with_tokens: bool,
) -> CheckpointManifest {
    CheckpointManifest {
        id: 0,
        chain_id: CHAIN_ID,
        position: position(generation, message_seq),
        state_version: Some(message_seq),
        kind,
        block_number,
        rfq_observed_at_ms: None,
        prop_amm_observed_at_ms: None,
        backends: vec![Backend::Native],
        s3_key: Some(format!(
            "reader/chain={CHAIN_ID}/gen={generation}/seq={message_seq}/kind={}/checkpoint.zst",
            kind.as_str()
        )),
        archive_sha256: Some(format!("archive-{generation}-{message_seq}")),
        archive_bytes: Some(1_000),
        compressed_bytes: Some(100),
        token_reference: with_tokens.then(|| state_history::TokenSnapshotRef {
            s3_key: format!("reader/chain={CHAIN_ID}/tokens/token-{generation}-{message_seq}.zst"),
            sha256: format!("token-{generation}-{message_seq}"),
            token_count: 1,
            token_bytes: 100,
        }),
        status: CheckpointStatus::Complete,
        error: None,
    }
}

async fn seed_raw_checkpoint(
    pool: &PgPool,
    at: StreamPosition,
    block_number: u64,
    chunks: Vec<Vec<BroadcasterProtocolMessage>>,
) -> anyhow::Result<CheckpointManifest> {
    seed_raw_checkpoint_for(pool, at, block_number, BroadcasterBackend::Native, chunks).await
}

async fn seed_raw_checkpoint_for(
    pool: &PgPool,
    at: StreamPosition,
    block_number: u64,
    backend: BroadcasterBackend,
    chunks: Vec<Vec<BroadcasterProtocolMessage>>,
) -> anyhow::Result<CheckpointManifest> {
    let chunks = chunks
        .into_iter()
        .map(|messages| {
            let statuses = sync_statuses(&messages);
            vec![BroadcasterSnapshotPartition::with_messages(
                backend,
                block_number,
                messages,
                statuses,
            )]
        })
        .collect();
    seed_checkpoint_archive(pool, at, block_number, vec![backend], chunks).await
}

async fn seed_checkpoint_archive(
    pool: &PgPool,
    at: StreamPosition,
    block_number: u64,
    backends: Vec<BroadcasterBackend>,
    chunks: Vec<Vec<BroadcasterSnapshotPartition>>,
) -> anyhow::Result<CheckpointManifest> {
    let history_backends = backends
        .iter()
        .copied()
        .map(history_backend)
        .collect::<Vec<_>>();
    let observed_at_ms = |backend| {
        history_backends
            .contains(&backend)
            .then_some(block_number * 1_000)
    };
    let snapshot_id = format!("snapshot-{}-{}", at.generation, at.message_seq);
    let mut payloads = vec![BroadcasterPayload::SnapshotStart(
        BroadcasterSnapshotStart::new(
            snapshot_id.clone(),
            CHAIN_ID,
            backends,
            u32::try_from(chunks.len())?,
        )?,
    )];
    for (index, partitions) in chunks.into_iter().enumerate() {
        payloads.push(BroadcasterPayload::SnapshotChunk(
            BroadcasterSnapshotChunk::new(snapshot_id.clone(), u32::try_from(index)?, partitions)?,
        ));
    }
    payloads.push(BroadcasterPayload::SnapshotEnd(
        BroadcasterSnapshotEnd::new(snapshot_id),
    ));
    let encoded = encode_archive(CheckpointArchive {
        metadata: ArchiveMetadata {
            schema_version: ARCHIVE_SCHEMA_VERSION,
            chain_id: CHAIN_ID,
            position: at,
            state_version: None,
            kind: CheckpointKind::Interval,
            block_number,
            rfq_observed_at_ms: observed_at_ms(Backend::Rfq),
            prop_amm_observed_at_ms: observed_at_ms(Backend::PropAmm),
            backends: history_backends.clone(),
        },
        payloads_json: payloads
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<_, _>>()?,
    })?;
    let objects = object_store().await;
    let key = objects.key_for(CHAIN_ID, at, CheckpointKind::Interval);
    objects.put(&key, encoded.bytes).await?;
    insert_complete_checkpoint(
        pool,
        CheckpointManifest {
            s3_key: Some(key),
            archive_sha256: Some(encoded.info.sha256),
            archive_bytes: Some(encoded.info.archive_bytes),
            compressed_bytes: Some(encoded.info.compressed_bytes),
            ..manifest(
                at.generation,
                at.message_seq,
                block_number,
                CheckpointKind::Interval,
                false,
            )
        },
        &history_backends,
    )
    .await
}

fn history_backend(backend: BroadcasterBackend) -> Backend {
    match backend {
        BroadcasterBackend::Native => Backend::Native,
        BroadcasterBackend::Vm => Backend::Vm,
        BroadcasterBackend::Rfq => Backend::Rfq,
        BroadcasterBackend::PropAmm => Backend::PropAmm,
    }
}

async fn seed_raw_update(
    pool: &PgPool,
    at: StreamPosition,
    message: BroadcasterProtocolMessage,
) -> anyhow::Result<()> {
    let statuses = sync_statuses(std::slice::from_ref(&message));
    seed_raw_update_partition(
        pool,
        at,
        BroadcasterUpdatePartition::with_messages(
            BroadcasterBackend::Native,
            message.message.header.number,
            vec![message],
            statuses,
        ),
    )
    .await
}

async fn seed_raw_update_partition(
    pool: &PgPool,
    at: StreamPosition,
    partition: BroadcasterUpdatePartition,
) -> anyhow::Result<()> {
    let block_number = partition.block_number;
    let backends = [history_backend(partition.backend)];
    let update = BroadcasterUpdateMessage::new(vec![partition])?;
    let envelope = BroadcasterEnvelope::new(
        format!("stream-{}", at.generation),
        at.message_seq,
        BroadcasterPayload::Update(update),
    );
    let raw = RawValue::from_string(serde_json::to_string(&envelope)?)?;
    seed_delta_payload(pool, at, block_number, 1, &backends, &raw).await
}

fn raw_message(
    block_number: u64,
    states: Vec<ComponentWithState>,
    deltas: Option<BlockAggregatedChanges>,
    removed: &[&str],
) -> BroadcasterProtocolMessage {
    raw_protocol_message("uniswap_v2", block_number, states, deltas, removed)
}

fn raw_protocol_message(
    protocol: &str,
    block_number: u64,
    states: Vec<ComponentWithState>,
    deltas: Option<BlockAggregatedChanges>,
    removed: &[&str],
) -> BroadcasterProtocolMessage {
    let header = header(block_number);
    BroadcasterProtocolMessage::new(
        protocol,
        SynchronizerState::Ready(header.clone()),
        StateSyncMessage {
            header,
            snapshots: Snapshot {
                states: states
                    .into_iter()
                    .map(|state| (state.state.component_id.clone(), state))
                    .collect(),
                vm_storage: HashMap::new(),
            },
            deltas,
            removed_components: removed
                .iter()
                .map(|id| (id.to_string(), protocol_component(id)))
                .collect(),
        },
    )
}

fn header(block_number: u64) -> BlockHeader {
    BlockHeader {
        hash: Bytes::from([block_number as u8; 32]),
        number: block_number,
        parent_hash: Bytes::from([block_number.saturating_sub(1) as u8; 32]),
        revert: false,
        timestamp: block_number * 2,
        partial_block_index: None,
    }
}

fn sync_statuses(
    messages: &[BroadcasterProtocolMessage],
) -> BTreeMap<String, BroadcasterProtocolSyncStatus> {
    messages
        .iter()
        .map(|message| {
            (
                message.protocol.clone(),
                BroadcasterProtocolSyncStatus::from_synchronizer_state(&message.sync_state),
            )
        })
        .collect()
}

fn vm_account(seed: u8, slots: &[(u8, u8)]) -> Account {
    Account::new(
        Chain::Base,
        Bytes::from([seed; 20]),
        "vm-account".to_string(),
        slots
            .iter()
            .map(|(slot, value)| (Bytes::from([*slot; 32]), Bytes::from([*value; 32])))
            .collect(),
        Bytes::from([0u8; 32]),
        HashMap::new(),
        Bytes::from([seed; 4]),
        Bytes::from([seed; 32]),
        Bytes::from([0u8; 32]),
        Bytes::from([0u8; 32]),
        None,
    )
}

fn vm_message(
    protocol: &str,
    block_number: u64,
    accounts: Vec<Account>,
    deltas: Option<BlockAggregatedChanges>,
) -> BroadcasterProtocolMessage {
    let header = header(block_number);
    BroadcasterProtocolMessage::new(
        protocol,
        SynchronizerState::Ready(header.clone()),
        StateSyncMessage {
            header,
            snapshots: Snapshot {
                states: HashMap::new(),
                vm_storage: accounts
                    .into_iter()
                    .map(|account| (account.address.clone(), account))
                    .collect(),
            },
            deltas,
            removed_components: HashMap::new(),
        },
    )
}

fn component(id: &str, liquidity: u8) -> ComponentWithState {
    ComponentWithState {
        state: ProtocolComponentState {
            component_id: id.to_string(),
            attributes: HashMap::from([("liquidity".to_string(), Bytes::from([liquidity]))]),
            balances: HashMap::new(),
        },
        component: protocol_component(id),
        component_tvl: None,
        entrypoints: Vec::new(),
    }
}

fn protocol_component(id: &str) -> ProtocolComponent {
    ProtocolComponent {
        id: id.to_string(),
        protocol_system: "uniswap_v2".to_string(),
        protocol_type_name: "uniswap_v2".to_string(),
        chain: Chain::Base,
        tokens: vec![Bytes::from([1u8; 20]), Bytes::from([2u8; 20])],
        contract_addresses: Vec::new(),
        static_attributes: HashMap::new(),
        change: Default::default(),
        creation_tx: Bytes::from([3u8; 32]),
        created_at: chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0)
            .unwrap_or_default()
            .naive_utc(),
    }
}

fn liquidity_change(id: &str, liquidity: u8) -> BlockAggregatedChanges {
    let mut changes = BlockAggregatedChanges::default();
    changes.state_deltas.insert(
        id.to_string(),
        ProtocolComponentStateDelta::new(
            id,
            HashMap::from([("liquidity".to_string(), Bytes::from([liquidity]))]),
            HashSet::new(),
        ),
    );
    changes
}

fn liquidities(message: &BroadcasterProtocolMessage) -> Vec<(String, u8)> {
    let mut liquidities = message
        .message
        .snapshots
        .states
        .iter()
        .map(|(id, state)| (id.clone(), state.state.attributes["liquidity"][0]))
        .collect::<Vec<_>>();
    liquidities.sort();
    liquidities
}

async fn object_store() -> state_history::CheckpointObjectStore {
    state_history::CheckpointObjectStore::from_env_config(
        "state-history-analysis".to_owned(),
        "reader".to_owned(),
        "eu-central-1".to_owned(),
        Some("http://127.0.0.1:59000".to_owned()),
        true,
    )
    .await
}

const fn position(generation: u64, message_seq: u64) -> StreamPosition {
    StreamPosition {
        generation,
        message_seq,
    }
}

fn database_i64(value: u64) -> anyhow::Result<i64> {
    i64::try_from(value).context("fixture value exceeds PostgreSQL BIGINT")
}
