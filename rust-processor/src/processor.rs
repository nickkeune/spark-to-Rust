use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{
    BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer,
};
use rdkafka::{Message, Offset, TopicPartitionList};
use tokio::sync::{mpsc, watch};
use tracing::{error, info, warn};

use crate::config::ProcessorConfig;
use crate::health::HealthState;
use crate::iceberg_sink::IcebergSink;
use crate::schema::{ConfluentAvroCodec, MovieRating, SchemaError};
use crate::transform::{transform_record, PartitionedBatch};

/// Custom `rdkafka` consumer context that notifies the processor loop on partition revocations
/// so uncommitted buffers for revoked partitions are dropped immediately.
struct RebalanceContext {
    revoked_tx: mpsc::UnboundedSender<Vec<i32>>,
}

impl ClientContext for RebalanceContext {}

impl ConsumerContext for RebalanceContext {
    fn pre_rebalance(&self, _base_consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Revoke(tpl) = rebalance {
            let revoked: Vec<i32> = tpl.elements().iter().map(|e| e.partition()).collect();
            if !revoked.is_empty() {
                warn!(partitions = ?revoked, "Kafka partitions revoked; clearing uncommitted buffers");
                let _ = self.revoked_tx.send(revoked);
            }
        }
    }

    fn post_rebalance(&self, _base_consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Assign(tpl) = rebalance {
            let assigned: Vec<i32> = tpl.elements().iter().map(|e| e.partition()).collect();
            info!(partitions = ?assigned, "Kafka partitions assigned");
        }
    }
}

type RatingConsumer = StreamConsumer<RebalanceContext>;

/// Runs the Kafka -> Avro -> Transform -> Iceberg upsert stream processor until `shutdown_rx` fires.
///
/// Guarantees:
/// - Per-partition offset ordering via `PartitionedBatch`
/// - Manual synchronous offset commits ONLY after Iceberg snapshot commit succeeds
/// - Graceful shutdown on SIGTERM/SIGINT: stops consuming, flushes in-flight batch, commits offsets
pub async fn run_processor(
    config: ProcessorConfig,
    codec: ConfluentAvroCodec,
    sink: IcebergSink,
    health: Arc<HealthState>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let (revoked_tx, mut revoked_rx) = mpsc::unbounded_channel::<Vec<i32>>();
    let context = RebalanceContext { revoked_tx };

    let consumer: RatingConsumer = ClientConfig::new()
        .set("bootstrap.servers", &config.kafka_bootstrap_servers)
        .set("group.id", &config.kafka_group_id)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", &config.kafka_auto_offset_reset)
        .set("isolation.level", "read_committed")
        .set("session.timeout.ms", "30000")
        .create_with_context(context)
        .context("Failed to create Kafka StreamConsumer")?;

    consumer
        .subscribe(&[&config.kafka_topic])
        .with_context(|| format!("Failed to subscribe to topic {}", config.kafka_topic))?;

    info!(
        topic = %config.kafka_topic,
        group_id = %config.kafka_group_id,
        table = %config.iceberg_table_name,
        flush_interval_secs = config.batch_flush_interval.as_secs(),
        "Movie ratings Rust stream processor started"
    );

    health.set_ready(true);

    let mut batch = PartitionedBatch::new();
    let mut flush_ticker = tokio::time::interval(config.batch_flush_interval);
    flush_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate first tick so the first flush happens after `batch_flush_interval`.
    flush_ticker.tick().await;

    loop {
        tokio::select! {
            biased;

            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("Shutdown signal received; marking not-ready and draining in-flight batch");
                    health.set_ready(false);
                    flush_and_commit(&consumer, &config.kafka_topic, &sink, &mut batch, &health).await?;
                    info!("Graceful shutdown complete");
                    break;
                }
            }

            Some(revoked_partitions) = revoked_rx.recv() => {
                let dropped = batch.revoke_partitions(&revoked_partitions);
                if dropped > 0 {
                    warn!(dropped, partitions = ?revoked_partitions, "Dropped uncommitted records for revoked partitions");
                }
            }

            _ = flush_ticker.tick() => {
                if !batch.is_empty() {
                    flush_and_commit(&consumer, &config.kafka_topic, &sink, &mut batch, &health).await?;
                }
            }

            msg_res = consumer.recv() => {
                match msg_res {
                    Ok(msg) => {
                        let partition = msg.partition();
                        let offset = msg.offset();
                        let Some(payload) = msg.payload() else {
                            warn!(partition, offset, "Skipping Kafka message with empty payload");
                            continue;
                        };

                        match decode_with_registry_retry(&codec, payload, &mut shutdown_rx).await {
                            Ok((_schema_id, rating)) => {
                                health.messages_consumed_total.fetch_add(1, Ordering::Relaxed);
                                let enriched = transform_record(rating);
                                if !batch.push(partition, offset, enriched) {
                                    warn!(partition, offset, "Ignored out-of-order or already-buffered offset");
                                }
                                if batch.len() >= config.batch_max_records {
                                    flush_and_commit(&consumer, &config.kafka_topic, &sink, &mut batch, &health).await?;
                                }
                            }
                            Err(e @ (SchemaError::RegistryRequest { .. } | SchemaError::RegistryHttpStatus { .. })) => {
                                health.decode_errors_total.fetch_add(1, Ordering::Relaxed);
                                error!(
                                    partition,
                                    offset,
                                    error = %e,
                                    "Schema Registry lookup failed after retries; halting without advancing offsets"
                                );
                                health.set_ready(false);
                                health.set_alive(false);
                                return Err(e.into());
                            }
                            Err(e) => {
                                health.decode_errors_total.fetch_add(1, Ordering::Relaxed);
                                error!(partition, offset, error = %e, "Failed to decode Confluent Avro message");
                            }
                        }
                    }
                    Err(e) => {
                        error!(error = %e, "Kafka consumer error");
                    }
                }
            }
        }
    }

    health.set_alive(false);
    Ok(())
}

/// Decodes a Confluent Avro message, retrying transient Schema Registry failures with
/// bounded backoff before failing so offsets never advance past valid ratings.
async fn decode_with_registry_retry(
    codec: &ConfluentAvroCodec,
    payload: &[u8],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> std::result::Result<(i32, MovieRating), SchemaError> {
    const MAX_ATTEMPTS: usize = 3;
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        match codec.decode(payload).await {
            Ok(res) => return Ok(res),
            Err(
                err
                @ (SchemaError::RegistryRequest { .. } | SchemaError::RegistryHttpStatus { .. }),
            ) if attempt < MAX_ATTEMPTS => {
                let delay = Duration::from_millis(250 * (1u64 << (attempt - 1)));
                warn!(attempt, delay_ms = delay.as_millis(), error = %err, "Retrying Schema Registry lookup");
                tokio::select! {
                    _ = shutdown_rx.changed() => return Err(err),
                    _ = tokio::time::sleep(delay) => {}
                }
            }
            Err(err) => return Err(err),
        }
    }
}

/// Flushes the accumulated `PartitionedBatch` to Iceberg and commits Kafka offsets synchronously
/// ONLY after the Iceberg snapshot commit succeeds.
async fn flush_and_commit(
    consumer: &RatingConsumer,
    topic: &str,
    sink: &IcebergSink,
    batch: &mut PartitionedBatch,
    health: &HealthState,
) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }

    let deduped = batch.take_deduplicated();
    if deduped.duplicates_dropped > 0 {
        health
            .duplicates_dropped_total
            .fetch_add(deduped.duplicates_dropped as u64, Ordering::Relaxed);
    }

    let sink_clone = sink.clone();
    let records = deduped.records;
    let stats = tokio::task::spawn_blocking(move || sink_clone.upsert_batch(&records))
        .await
        .context("Iceberg upsert blocking task panicked")?;

    let stats = match stats {
        Ok(s) => s,
        Err(e) => {
            health.sink_errors_total.fetch_add(1, Ordering::Relaxed);
            error!(error = %e, "Iceberg upsert failed; Kafka offsets NOT committed");
            return Err(e);
        }
    };

    health
        .batches_committed_total
        .fetch_add(1, Ordering::Relaxed);
    health
        .records_inserted_total
        .fetch_add(stats.records_inserted as u64, Ordering::Relaxed);
    health
        .records_updated_total
        .fetch_add(stats.records_updated as u64, Ordering::Relaxed);

    commit_offsets(consumer, topic, &deduped.high_water_offsets)?;

    info!(
        snapshot_id = stats.snapshot_id,
        version = stats.metadata_version,
        raw_records = deduped.raw_count,
        duplicates_dropped = deduped.duplicates_dropped,
        inserted = stats.records_inserted,
        updated = stats.records_updated,
        partitions_written = stats.partitions_written,
        committed_partitions = deduped.high_water_offsets.len(),
        "Committed Iceberg snapshot and Kafka offsets"
    );
    Ok(())
}

fn commit_offsets(
    consumer: &RatingConsumer,
    topic: &str,
    high_water_offsets: &BTreeMap<i32, i64>,
) -> Result<()> {
    if high_water_offsets.is_empty() {
        return Ok(());
    }
    let mut tpl = TopicPartitionList::new();
    for (&partition, &last_offset) in high_water_offsets {
        // Kafka commits the next offset to fetch (`last_offset + 1`).
        tpl.add_partition_offset(topic, partition, Offset::Offset(last_offset + 1))?;
    }
    consumer
        .commit(&tpl, CommitMode::Sync)
        .context("Failed to synchronously commit Kafka offsets after Iceberg write")?;
    Ok(())
}
