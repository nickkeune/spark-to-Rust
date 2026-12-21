use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, NaiveDate, Utc};

use crate::schema::MovieRating;

pub const APPROVAL_RATING_THRESHOLD: f32 = 7.0;
const SECONDS_PER_DAY: i64 = 86_400;

/// Output record matching Spark's `MovieRatingsStream._transform`:
/// `["event_id", "user_id", "movie_id", "rating", "is_approved", "rating_timestamp"]`
#[derive(Debug, Clone, PartialEq)]
pub struct EnrichedMovieRating {
    pub event_id: String,
    pub user_id: String,
    pub movie_id: String,
    pub rating: f32,
    pub is_approved: bool,
    /// UTC timestamp in microseconds since Unix epoch (Iceberg `timestamptz` / Parquet `TIMESTAMP(MICROS, UTC)`).
    pub rating_timestamp_micros: i64,
    /// Iceberg `days(rating_timestamp)` partition value: days since 1970-01-01 UTC.
    pub partition_day: i32,
}

impl EnrichedMovieRating {
    /// Formats `partition_day` as `YYYY-MM-DD` for Iceberg partition directory naming (`rating_timestamp_day=YYYY-MM-DD`).
    pub fn partition_date_string(&self) -> String {
        partition_day_to_date_string(self.partition_day)
    }
}

/// Computes Iceberg's `days(timestamp)` hidden partition value (UTC calendar days since 1970-01-01).
pub fn timestamp_secs_to_partition_day(epoch_secs: i64) -> i32 {
    epoch_secs.div_euclid(SECONDS_PER_DAY) as i32
}

pub fn partition_day_to_date_string(partition_day: i32) -> String {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid epoch date");
    let date = epoch
        .checked_add_signed(chrono::TimeDelta::days(i64::from(partition_day)))
        .unwrap_or(epoch);
    date.format("%Y-%m-%d").to_string()
}

/// Transforms a source `MovieRating` using the exact same rules as Spark's `MovieRatingsStream._transform`.
pub fn transform_record(raw: MovieRating) -> EnrichedMovieRating {
    // Validate timestamp represents a valid UTC DateTime while preserving exact epoch seconds -> micros conversion.
    let _ = DateTime::<Utc>::from_timestamp(raw.rating_timestamp, 0);
    let rating_timestamp_micros = raw.rating_timestamp.saturating_mul(1_000_000);
    let partition_day = timestamp_secs_to_partition_day(raw.rating_timestamp);

    EnrichedMovieRating {
        event_id: raw.event_id,
        user_id: raw.user_id,
        movie_id: raw.movie_id,
        rating: raw.rating,
        is_approved: raw.rating >= APPROVAL_RATING_THRESHOLD,
        rating_timestamp_micros,
        partition_day,
    }
}

/// A transformed record tagged with its Kafka `(partition, offset)` coordinates.
#[derive(Debug, Clone, PartialEq)]
pub struct SequencedRecord {
    pub partition: i32,
    pub offset: i64,
    pub record: EnrichedMovieRating,
}

/// Per-partition ordered microbatch accumulator.
///
/// Guarantees:
/// - Records within each partition are appended and processed strictly in ascending Kafka offset order.
/// - Re-delivered/already-buffered offsets `<= high_water_offset` on a partition are ignored.
/// - On rebalance revoke, revoked partitions are dropped without committing their offsets.
#[derive(Debug, Default)]
pub struct PartitionedBatch {
    partitions: BTreeMap<i32, Vec<SequencedRecord>>,
    high_water_offsets: BTreeMap<i32, i64>,
    total_records: usize,
}

#[derive(Debug, Clone)]
pub struct DeduplicatedBatch {
    pub records: Vec<EnrichedMovieRating>,
    pub high_water_offsets: BTreeMap<i32, i64>,
    pub raw_count: usize,
    pub duplicates_dropped: usize,
}

impl PartitionedBatch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a record for `(partition, offset)`. Returns `false` if the offset is not strictly
    /// greater than the partition's current high-water mark (preventing out-of-order replays).
    pub fn push(&mut self, partition: i32, offset: i64, record: EnrichedMovieRating) -> bool {
        if let Some(&last_offset) = self.high_water_offsets.get(&partition) {
            if offset <= last_offset {
                return false;
            }
        }
        self.high_water_offsets.insert(partition, offset);
        self.partitions
            .entry(partition)
            .or_default()
            .push(SequencedRecord {
                partition,
                offset,
                record,
            });
        self.total_records += 1;
        true
    }

    pub fn len(&self) -> usize {
        self.total_records
    }

    pub fn is_empty(&self) -> bool {
        self.total_records == 0
    }

    /// Drops any uncommitted buffered state for revoked partitions during a Kafka rebalance.
    pub fn revoke_partitions(&mut self, revoked: &[i32]) -> usize {
        let mut dropped = 0;
        for part in revoked {
            if let Some(recs) = self.partitions.remove(part) {
                dropped += recs.len();
            }
            self.high_water_offsets.remove(part);
        }
        self.total_records = self.total_records.saturating_sub(dropped);
        dropped
    }

    /// Consumes the batch, deduplicating by `event_id` while preserving per-partition offset order.
    /// When duplicate `event_id`s occur within the batch, the latest record (highest offset within
    /// a partition) wins, matching idempotent upsert semantics.
    pub fn take_deduplicated(&mut self) -> DeduplicatedBatch {
        let raw_count = self.total_records;
        let high_water_offsets = std::mem::take(&mut self.high_water_offsets);
        let partitions = std::mem::take(&mut self.partitions);
        self.total_records = 0;

        // Track index in `ordered_records` for each `event_id` so we replace in-place with latest offset.
        let mut index_by_event_id: HashMap<String, usize> = HashMap::with_capacity(raw_count);
        let mut ordered_records: Vec<EnrichedMovieRating> = Vec::with_capacity(raw_count);

        for (_partition, records) in partitions {
            for seq in records {
                if let Some(&idx) = index_by_event_id.get(&seq.record.event_id) {
                    ordered_records[idx] = seq.record;
                } else {
                    let idx = ordered_records.len();
                    index_by_event_id.insert(seq.record.event_id.clone(), idx);
                    ordered_records.push(seq.record);
                }
            }
        }

        let duplicates_dropped = raw_count.saturating_sub(ordered_records.len());
        DeduplicatedBatch {
            records: ordered_records,
            high_water_offsets,
            raw_count,
            duplicates_dropped,
        }
    }
}
