use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use apache_avro::types::Value as AvroValue;
use apache_avro::{Reader as AvroReader, Schema as AvroSchema, Writer as AvroWriter};
use arrow_array::{
    Array, BooleanArray, Float32Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use chrono::Utc;
use fs2::FileExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::transform::{partition_day_to_date_string, EnrichedMovieRating};

/// Statistics returned after an atomic Iceberg upsert commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpsertStats {
    pub snapshot_id: i64,
    pub metadata_version: i64,
    pub records_in_batch: usize,
    pub records_inserted: usize,
    pub records_updated: usize,
    pub partitions_written: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TableMetadata {
    #[serde(rename = "format-version")]
    format_version: i32,
    #[serde(rename = "table-uuid")]
    table_uuid: String,
    location: String,
    #[serde(rename = "last-sequence-number")]
    last_sequence_number: i64,
    #[serde(rename = "last-updated-ms")]
    last_updated_ms: i64,
    #[serde(rename = "last-column-id")]
    last_column_id: i32,
    #[serde(rename = "current-schema-id")]
    current_schema_id: i32,
    schemas: Vec<serde_json::Value>,
    #[serde(rename = "default-spec-id")]
    default_spec_id: i32,
    #[serde(rename = "partition-specs")]
    partition_specs: Vec<serde_json::Value>,
    #[serde(rename = "last-partition-id")]
    last_partition_id: i32,
    #[serde(rename = "default-sort-order-id")]
    default_sort_order_id: i32,
    #[serde(rename = "sort-orders")]
    sort_orders: Vec<serde_json::Value>,
    properties: BTreeMap<String, String>,
    #[serde(rename = "current-snapshot-id")]
    current_snapshot_id: i64,
    snapshots: Vec<SnapshotEntry>,
    #[serde(rename = "snapshot-log")]
    snapshot_log: Vec<SnapshotLogEntry>,
    #[serde(rename = "metadata-log")]
    metadata_log: Vec<MetadataLogEntry>,
    /// Internal tracking of active data files per snapshot for fast copy-on-write merges.
    #[serde(default)]
    #[serde(rename = "x-active-data-files")]
    active_data_files: Vec<ActiveDataFile>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SnapshotEntry {
    #[serde(rename = "sequence-number")]
    sequence_number: i64,
    #[serde(rename = "snapshot-id")]
    snapshot_id: i64,
    #[serde(rename = "parent-snapshot-id", skip_serializing_if = "Option::is_none")]
    parent_snapshot_id: Option<i64>,
    #[serde(rename = "timestamp-ms")]
    timestamp_ms: i64,
    summary: BTreeMap<String, String>,
    #[serde(rename = "manifest-list")]
    manifest_list: String,
    #[serde(rename = "schema-id")]
    schema_id: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SnapshotLogEntry {
    #[serde(rename = "timestamp-ms")]
    timestamp_ms: i64,
    #[serde(rename = "snapshot-id")]
    snapshot_id: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MetadataLogEntry {
    #[serde(rename = "timestamp-ms")]
    timestamp_ms: i64,
    #[serde(rename = "metadata-file")]
    metadata_file: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ActiveDataFile {
    partition_day: i32,
    file_path: String,
    record_count: i64,
    file_size_in_bytes: i64,
    min_event_id: String,
    max_event_id: String,
}

/// Apache Iceberg v2 Hadoop-catalog sink supporting:
/// - Exact Spark `movie_ratings` Arrow/Parquet schema with Iceberg field IDs
/// - Hidden partitioning by `days(rating_timestamp)` (`rating_timestamp_day=YYYY-MM-DD`)
/// - Copy-on-write idempotent upsert (`MERGE INTO` semantics on `event_id`)
/// - Atomic metadata commits (`vN.metadata.json` + `version-hint.text` + Avro manifests)
#[derive(Debug, Clone)]
pub struct IcebergSink {
    table_root: PathBuf,
}

impl IcebergSink {
    pub fn new(warehouse_path: impl AsRef<Path>, table_name: &str) -> Result<Self> {
        let table_root = warehouse_path.as_ref().join(table_name);
        fs::create_dir_all(table_root.join("data"))
            .with_context(|| format!("Failed to create Iceberg data dir under {:?}", table_root))?;
        fs::create_dir_all(table_root.join("metadata")).with_context(|| {
            format!(
                "Failed to create Iceberg metadata dir under {:?}",
                table_root
            )
        })?;
        Ok(Self { table_root })
    }

    pub fn table_root(&self) -> &Path {
        &self.table_root
    }

    /// Returns the exact Arrow schema matching Spark's `movie_ratings` Iceberg table,
    /// including `PARQUET:field_id` metadata required by Iceberg v2 readers.
    pub fn arrow_schema() -> Arc<ArrowSchema> {
        let field_with_id = |name: &str, data_type: DataType, id: &str| {
            let mut meta = HashMap::new();
            meta.insert("PARQUET:field_id".to_string(), id.to_string());
            Field::new(name, data_type, false).with_metadata(meta)
        };

        Arc::new(ArrowSchema::new(vec![
            field_with_id("event_id", DataType::Utf8, "1"),
            field_with_id("user_id", DataType::Utf8, "2"),
            field_with_id("movie_id", DataType::Utf8, "3"),
            field_with_id("rating", DataType::Float32, "4"),
            field_with_id("is_approved", DataType::Boolean, "5"),
            field_with_id(
                "rating_timestamp",
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                "6",
            ),
        ]))
    }

    /// Atomically upserts a deduplicated batch of records into the Iceberg table,
    /// matching Spark's `MERGE INTO movie_ratings ON source.event_id = target.event_id`.
    pub fn upsert_batch(&self, records: &[EnrichedMovieRating]) -> Result<UpsertStats> {
        if records.is_empty() {
            let (version, meta) = self.load_or_init_metadata()?;
            return Ok(UpsertStats {
                snapshot_id: meta.current_snapshot_id,
                metadata_version: version,
                records_in_batch: 0,
                records_inserted: 0,
                records_updated: 0,
                partitions_written: 0,
            });
        }

        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(self.table_root.join("metadata").join(".commit.lock"))
            .context("Failed to open Iceberg commit lock file")?;
        lock_file
            .lock_exclusive()
            .context("Failed to acquire exclusive Iceberg commit lock")?;

        let result = self.upsert_batch_locked(records);
        let _ = lock_file.unlock();
        result
    }

    fn upsert_batch_locked(&self, records: &[EnrichedMovieRating]) -> Result<UpsertStats> {
        let (current_version, mut metadata) = self.load_or_init_metadata()?;

        // Index incoming records by event_id (latest wins if caller didn't pre-dedupe).
        let mut incoming_by_id: HashMap<String, EnrichedMovieRating> =
            HashMap::with_capacity(records.len());
        for rec in records {
            incoming_by_id.insert(rec.event_id.clone(), rec.clone());
        }

        // Determine which existing data files need to be rewritten:
        // Only load and rewrite files whose [min_event_id, max_event_id] range overlaps an
        // incoming event_id. Non-overlapping files stay untouched so pure inserts stay bounded
        // to O(batch_size) memory instead of reloading an entire day's traffic.
        let mut untouched_files: Vec<ActiveDataFile> = Vec::new();
        let mut merged_by_partition: BTreeMap<i32, BTreeMap<String, EnrichedMovieRating>> =
            BTreeMap::new();

        for file in &metadata.active_data_files {
            let overlaps_incoming_id = incoming_by_id
                .keys()
                .any(|id| id >= &file.min_event_id && id <= &file.max_event_id);

            if overlaps_incoming_id {
                let existing_rows = read_parquet_file(Path::new(&file.file_path))?;
                let part_map = merged_by_partition.entry(file.partition_day).or_default();
                for row in existing_rows {
                    part_map.insert(row.event_id.clone(), row);
                }
            } else {
                untouched_files.push(file.clone());
            }
        }

        // Apply upsert: remove any existing occurrence of an incoming event_id from loaded partitions
        // (so cross-day updates move cleanly without leaving a duplicate in the old partition),
        // then insert into the target partition.
        let mut records_updated = 0usize;
        let mut records_inserted = 0usize;

        for (event_id, rec) in incoming_by_id {
            let mut existed = false;
            for part_map in merged_by_partition.values_mut() {
                if part_map.remove(&event_id).is_some() {
                    existed = true;
                }
            }
            if existed {
                records_updated += 1;
            } else {
                records_inserted += 1;
            }
            merged_by_partition
                .entry(rec.partition_day)
                .or_default()
                .insert(event_id, rec);
        }

        // Write new Parquet data files for every rewritten partition.
        let mut new_active_files = untouched_files;
        let mut partitions_written = 0usize;

        for (partition_day, rows_map) in merged_by_partition {
            if rows_map.is_empty() {
                continue;
            }
            let mut rows: Vec<EnrichedMovieRating> = rows_map.into_values().collect();
            rows.sort_by(|a, b| {
                a.rating_timestamp_micros
                    .cmp(&b.rating_timestamp_micros)
                    .then_with(|| a.event_id.cmp(&b.event_id))
            });

            let data_file = self.write_partition_parquet(partition_day, &rows)?;
            new_active_files.push(data_file);
            partitions_written += 1;
        }

        // Commit Iceberg v2 manifest, manifest list, metadata JSON, and version-hint.text atomically.
        let now_ms = Utc::now().timestamp_millis();
        let next_sequence = metadata.last_sequence_number + 1;
        let snapshot_id = generate_snapshot_id(metadata.current_snapshot_id);
        let parent_snapshot_id = if metadata.current_snapshot_id > 0 {
            Some(metadata.current_snapshot_id)
        } else {
            None
        };

        let manifest_path =
            self.write_manifest_avro(snapshot_id, next_sequence, &new_active_files)?;
        let manifest_list_path = self.write_manifest_list_avro(
            snapshot_id,
            next_sequence,
            &manifest_path,
            &new_active_files,
        )?;

        let total_records: i64 = new_active_files.iter().map(|f| f.record_count).sum();
        let mut summary = BTreeMap::new();
        summary.insert("operation".to_string(), "overwrite".to_string());
        summary.insert(
            "added-data-files".to_string(),
            partitions_written.to_string(),
        );
        summary.insert("added-records".to_string(), records_inserted.to_string());
        summary.insert("updated-records".to_string(), records_updated.to_string());
        summary.insert("total-records".to_string(), total_records.to_string());
        summary.insert(
            "total-data-files".to_string(),
            new_active_files.len().to_string(),
        );

        let next_version = current_version + 1;
        if current_version > 0 {
            let prev_meta_file = self
                .table_root
                .join("metadata")
                .join(format!("v{current_version}.metadata.json"));
            metadata.metadata_log.push(MetadataLogEntry {
                timestamp_ms: metadata.last_updated_ms,
                metadata_file: prev_meta_file.to_string_lossy().to_string(),
            });
        }

        metadata.last_sequence_number = next_sequence;
        metadata.last_updated_ms = now_ms;
        metadata.current_snapshot_id = snapshot_id;
        metadata.snapshots.push(SnapshotEntry {
            sequence_number: next_sequence,
            snapshot_id,
            parent_snapshot_id,
            timestamp_ms: now_ms,
            summary,
            manifest_list: manifest_list_path.to_string_lossy().to_string(),
            schema_id: 0,
        });
        metadata.snapshot_log.push(SnapshotLogEntry {
            timestamp_ms: now_ms,
            snapshot_id,
        });
        metadata.active_data_files = new_active_files;

        self.write_metadata_atomically(next_version, &metadata)?;

        Ok(UpsertStats {
            snapshot_id,
            metadata_version: next_version,
            records_in_batch: records.len(),
            records_inserted,
            records_updated,
            partitions_written,
        })
    }

    /// Reads all live records from the current Iceberg snapshot (useful for verification & shadow diff).
    pub fn read_all_records(&self) -> Result<Vec<EnrichedMovieRating>> {
        let (_ver, metadata) = self.load_or_init_metadata()?;
        let mut all = Vec::new();
        for file in &metadata.active_data_files {
            let mut rows = read_parquet_file(Path::new(&file.file_path))?;
            all.append(&mut rows);
        }
        all.sort_by(|a, b| a.event_id.cmp(&b.event_id));
        Ok(all)
    }

    pub fn current_metadata_version(&self) -> Result<i64> {
        let meta_dir = self.table_root.join("metadata");
        let hint_path = meta_dir.join("version-hint.text");
        let mut latest_version = if hint_path.exists() {
            let content = fs::read_to_string(&hint_path)
                .with_context(|| format!("Failed to read {:?}", hint_path))?;
            content
                .trim()
                .parse::<i64>()
                .with_context(|| format!("Invalid version-hint.text content: {:?}", content))?
        } else {
            0
        };

        // Hadoop catalog treats version-hint.text as an advisory hint; scan metadata/ for any
        // newer v<N>.metadata.json files so we never overwrite an already-committed snapshot.
        if meta_dir.exists() {
            for entry in fs::read_dir(&meta_dir)? {
                let entry = entry?;
                let name = entry.file_name();
                let Some(name_str) = name.to_str() else {
                    continue;
                };
                if let Some(num_str) = name_str
                    .strip_prefix('v')
                    .and_then(|s| s.strip_suffix(".metadata.json"))
                {
                    if let Ok(ver) = num_str.parse::<i64>() {
                        if ver > latest_version {
                            latest_version = ver;
                        }
                    }
                }
            }
        }
        Ok(latest_version)
    }

    fn load_or_init_metadata(&self) -> Result<(i64, TableMetadata)> {
        let version = self.current_metadata_version()?;
        if version == 0 {
            return Ok((0, self.initial_metadata()));
        }
        let meta_path = self
            .table_root
            .join("metadata")
            .join(format!("v{version}.metadata.json"));
        let raw = fs::read_to_string(&meta_path)
            .with_context(|| format!("Failed to read Iceberg metadata {:?}", meta_path))?;
        let mut parsed: TableMetadata = serde_json::from_str(&raw)
            .with_context(|| format!("Failed to parse Iceberg metadata {:?}", meta_path))?;
        if parsed.active_data_files.is_empty() && parsed.current_snapshot_id > 0 {
            parsed.active_data_files = self.discover_active_data_files_from_snapshot(&parsed)?;
        }
        Ok((version, parsed))
    }

    fn initial_metadata(&self) -> TableMetadata {
        let location = self.table_root.to_string_lossy().to_string();
        let schema_json = serde_json::json!({
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "event_id", "required": true, "type": "string"},
                {"id": 2, "name": "user_id", "required": true, "type": "string"},
                {"id": 3, "name": "movie_id", "required": true, "type": "string"},
                {"id": 4, "name": "rating", "required": true, "type": "float"},
                {"id": 5, "name": "is_approved", "required": true, "type": "boolean"},
                {"id": 6, "name": "rating_timestamp", "required": true, "type": "timestamptz"}
            ]
        });
        let partition_spec = serde_json::json!({
            "spec-id": 0,
            "fields": [
                {
                    "source-id": 6,
                    "field-id": 1000,
                    "name": "rating_timestamp_day",
                    "transform": "day"
                }
            ]
        });
        let sort_order = serde_json::json!({
            "order-id": 0,
            "fields": []
        });
        let mut properties = BTreeMap::new();
        properties.insert("write.format.default".to_string(), "parquet".to_string());
        properties.insert(
            "write.parquet.compression-codec".to_string(),
            "snappy".to_string(),
        );

        TableMetadata {
            format_version: 2,
            table_uuid: Uuid::new_v4().to_string(),
            location,
            last_sequence_number: 0,
            last_updated_ms: Utc::now().timestamp_millis(),
            last_column_id: 6,
            current_schema_id: 0,
            schemas: vec![schema_json],
            default_spec_id: 0,
            partition_specs: vec![partition_spec],
            last_partition_id: 1000,
            default_sort_order_id: 0,
            sort_orders: vec![sort_order],
            properties,
            current_snapshot_id: -1,
            snapshots: Vec::new(),
            snapshot_log: Vec::new(),
            metadata_log: Vec::new(),
            active_data_files: Vec::new(),
        }
    }

    fn write_partition_parquet(
        &self,
        partition_day: i32,
        rows: &[EnrichedMovieRating],
    ) -> Result<ActiveDataFile> {
        let date_str = partition_day_to_date_string(partition_day);
        let partition_dir = self
            .table_root
            .join("data")
            .join(format!("rating_timestamp_day={date_str}"));
        fs::create_dir_all(&partition_dir)?;

        let file_name = format!("{}.parquet", Uuid::new_v4());
        let final_path = partition_dir.join(&file_name);
        let tmp_path = partition_dir.join(format!(".{file_name}.tmp"));

        let schema = Self::arrow_schema();
        let event_ids = StringArray::from_iter_values(rows.iter().map(|r| r.event_id.as_str()));
        let user_ids = StringArray::from_iter_values(rows.iter().map(|r| r.user_id.as_str()));
        let movie_ids = StringArray::from_iter_values(rows.iter().map(|r| r.movie_id.as_str()));
        let ratings = Float32Array::from_iter_values(rows.iter().map(|r| r.rating));
        let is_approved = BooleanArray::from_iter(rows.iter().map(|r| Some(r.is_approved)));
        let timestamps = TimestampMicrosecondArray::from_iter_values(
            rows.iter().map(|r| r.rating_timestamp_micros),
        )
        .with_timezone("UTC");

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(event_ids),
                Arc::new(user_ids),
                Arc::new(movie_ids),
                Arc::new(ratings),
                Arc::new(is_approved),
                Arc::new(timestamps),
            ],
        )?;

        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        {
            let file = File::create(&tmp_path)?;
            let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
            writer.write(&batch)?;
            let file = writer.into_inner()?;
            file.sync_all()?;
        }
        fs::rename(&tmp_path, &final_path)?;
        sync_dir(&partition_dir)?;

        let file_size_in_bytes = fs::metadata(&final_path)?.len() as i64;
        let min_event_id = rows
            .iter()
            .map(|r| r.event_id.as_str())
            .min()
            .unwrap_or_default()
            .to_string();
        let max_event_id = rows
            .iter()
            .map(|r| r.event_id.as_str())
            .max()
            .unwrap_or_default()
            .to_string();

        Ok(ActiveDataFile {
            partition_day,
            file_path: final_path.to_string_lossy().to_string(),
            record_count: rows.len() as i64,
            file_size_in_bytes,
            min_event_id,
            max_event_id,
        })
    }

    fn write_manifest_avro(
        &self,
        snapshot_id: i64,
        sequence_number: i64,
        files: &[ActiveDataFile],
    ) -> Result<PathBuf> {
        let manifest_schema_json = r#"{
            "type": "record",
            "name": "manifest_entry",
            "fields": [
                {"name": "status", "type": "int"},
                {"name": "snapshot_id", "type": ["null", "long"], "default": null},
                {"name": "sequence_number", "type": ["null", "long"], "default": null},
                {"name": "file_sequence_number", "type": ["null", "long"], "default": null},
                {"name": "data_file", "type": {
                    "type": "record",
                    "name": "r2",
                    "fields": [
                        {"name": "content", "type": "int"},
                        {"name": "file_path", "type": "string"},
                        {"name": "file_format", "type": "string"},
                        {"name": "partition", "type": {
                            "type": "record",
                            "name": "r102",
                            "fields": [
                                {"name": "rating_timestamp_day", "type": ["null", "int"], "default": null}
                            ]
                        }},
                        {"name": "record_count", "type": "long"},
                        {"name": "file_size_in_bytes", "type": "long"}
                    ]
                }}
            ]
        }"#;
        let schema = AvroSchema::parse_str(manifest_schema_json)?;
        let manifest_path = self
            .table_root
            .join("metadata")
            .join(format!("{}-m0.avro", Uuid::new_v4()));

        #[derive(Serialize)]
        struct PartitionData {
            rating_timestamp_day: Option<i32>,
        }
        #[derive(Serialize)]
        struct DataFileEntry<'a> {
            content: i32,
            file_path: &'a str,
            file_format: &'a str,
            partition: PartitionData,
            record_count: i64,
            file_size_in_bytes: i64,
        }
        #[derive(Serialize)]
        struct ManifestEntry<'a> {
            status: i32,
            snapshot_id: Option<i64>,
            sequence_number: Option<i64>,
            file_sequence_number: Option<i64>,
            data_file: DataFileEntry<'a>,
        }

        let file = File::create(&manifest_path)?;
        let mut writer = AvroWriter::new(&schema, file);
        for f in files {
            writer.append_ser(ManifestEntry {
                status: 1, // ADDED
                snapshot_id: Some(snapshot_id),
                sequence_number: Some(sequence_number),
                file_sequence_number: Some(sequence_number),
                data_file: DataFileEntry {
                    content: 0, // DATA
                    file_path: &f.file_path,
                    file_format: "PARQUET",
                    partition: PartitionData {
                        rating_timestamp_day: Some(f.partition_day),
                    },
                    record_count: f.record_count,
                    file_size_in_bytes: f.file_size_in_bytes,
                },
            })?;
        }
        let file = writer.into_inner()?;
        file.sync_all()?;
        Ok(manifest_path)
    }

    fn write_manifest_list_avro(
        &self,
        snapshot_id: i64,
        sequence_number: i64,
        manifest_path: &Path,
        files: &[ActiveDataFile],
    ) -> Result<PathBuf> {
        let list_schema_json = r#"{
            "type": "record",
            "name": "manifest_file",
            "fields": [
                {"name": "manifest_path", "type": "string"},
                {"name": "manifest_length", "type": "long"},
                {"name": "partition_spec_id", "type": "int"},
                {"name": "content", "type": "int"},
                {"name": "sequence_number", "type": "long"},
                {"name": "min_sequence_number", "type": "long"},
                {"name": "added_snapshot_id", "type": "long"},
                {"name": "added_files_count", "type": "int"},
                {"name": "existing_files_count", "type": "int"},
                {"name": "deleted_files_count", "type": "int"},
                {"name": "added_rows_count", "type": "long"},
                {"name": "existing_rows_count", "type": "long"},
                {"name": "deleted_rows_count", "type": "long"}
            ]
        }"#;
        let schema = AvroSchema::parse_str(list_schema_json)?;
        let list_path = self
            .table_root
            .join("metadata")
            .join(format!("snap-{snapshot_id}-1-{}.avro", Uuid::new_v4()));
        let manifest_length = fs::metadata(manifest_path)?.len() as i64;
        let total_rows: i64 = files.iter().map(|f| f.record_count).sum();

        #[derive(Serialize)]
        struct ManifestFileEntry {
            manifest_path: String,
            manifest_length: i64,
            partition_spec_id: i32,
            content: i32,
            sequence_number: i64,
            min_sequence_number: i64,
            added_snapshot_id: i64,
            added_files_count: i32,
            existing_files_count: i32,
            deleted_files_count: i32,
            added_rows_count: i64,
            existing_rows_count: i64,
            deleted_rows_count: i64,
        }

        let file = File::create(&list_path)?;
        let mut writer = AvroWriter::new(&schema, file);
        writer.append_ser(ManifestFileEntry {
            manifest_path: manifest_path.to_string_lossy().to_string(),
            manifest_length,
            partition_spec_id: 0,
            content: 0, // DATA
            sequence_number,
            min_sequence_number: sequence_number,
            added_snapshot_id: snapshot_id,
            added_files_count: files.len() as i32,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: total_rows,
            existing_rows_count: 0,
            deleted_rows_count: 0,
        })?;
        let file = writer.into_inner()?;
        file.sync_all()?;
        Ok(list_path)
    }

    fn write_metadata_atomically(&self, version: i64, metadata: &TableMetadata) -> Result<()> {
        let meta_dir = self.table_root.join("metadata");
        let meta_final = meta_dir.join(format!("v{version}.metadata.json"));
        let meta_tmp = meta_dir.join(format!(".v{version}.metadata.json.tmp"));

        let json = serde_json::to_string_pretty(metadata)?;
        {
            let mut f = File::create(&meta_tmp)?;
            std::io::Write::write_all(&mut f, json.as_bytes())?;
            f.sync_all()?;
        }
        fs::rename(&meta_tmp, &meta_final)?;
        sync_dir(&meta_dir)?;

        let hint_final = meta_dir.join("version-hint.text");
        let hint_tmp = meta_dir.join(".version-hint.text.tmp");
        {
            let mut f = File::create(&hint_tmp)?;
            std::io::Write::write_all(&mut f, format!("{version}\n").as_bytes())?;
            f.sync_all()?;
        }
        fs::rename(&hint_tmp, &hint_final)?;
        sync_dir(&meta_dir)?;
        Ok(())
    }
}

fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        File::open(path)
            .with_context(|| format!("Failed to open directory {:?} for fsync", path))?
            .sync_all()
            .with_context(|| format!("Failed to fsync directory {:?}", path))?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

fn strip_file_uri_prefix(path: &str) -> &str {
    if let Some(rest) = path.strip_prefix("file://") {
        rest
    } else if let Some(rest) = path.strip_prefix("file:") {
        rest
    } else {
        path
    }
}

fn resolve_table_path(table_root: &Path, metadata_location: &str, raw: &str) -> PathBuf {
    let normalized = strip_file_uri_prefix(raw);
    let candidate = PathBuf::from(normalized);
    if candidate.exists() {
        return candidate;
    }

    // If Spark wrote paths under a different mount prefix (metadata.location), rebase onto table_root.
    let loc_norm = strip_file_uri_prefix(metadata_location).trim_end_matches('/');
    if !loc_norm.is_empty() {
        if let Some(rel) = normalized
            .strip_prefix(loc_norm)
            .map(|r| r.trim_start_matches('/'))
        {
            let rebased = table_root.join(rel);
            if rebased.exists() {
                return rebased;
            }
        }
    }

    if candidate.is_relative() {
        return table_root.join(candidate);
    }
    candidate
}

fn avro_record_field<'a>(value: &'a AvroValue, field_name: &str) -> Option<&'a AvroValue> {
    if let AvroValue::Record(fields) = value {
        fields.iter().find(|(k, _)| k == field_name).map(|(_, v)| v)
    } else {
        None
    }
}

fn avro_as_str(value: &AvroValue) -> Option<&str> {
    match value {
        AvroValue::String(s) => Some(s.as_str()),
        AvroValue::Union(_, inner) => avro_as_str(inner),
        _ => None,
    }
}

fn avro_as_i64(value: &AvroValue) -> Option<i64> {
    match value {
        AvroValue::Long(n) => Some(*n),
        AvroValue::Int(n) => Some(i64::from(*n)),
        AvroValue::Union(_, inner) => avro_as_i64(inner),
        _ => None,
    }
}

impl IcebergSink {
    /// Discovers live data files from the current Iceberg snapshot's manifest-list and manifest Avro files.
    /// Used on cutover from Spark-written metadata where `x-active-data-files` is not present.
    fn discover_active_data_files_from_snapshot(
        &self,
        metadata: &TableMetadata,
    ) -> Result<Vec<ActiveDataFile>> {
        let Some(snapshot) = metadata
            .snapshots
            .iter()
            .find(|s| s.snapshot_id == metadata.current_snapshot_id)
        else {
            return Ok(Vec::new());
        };

        let manifest_list_path = resolve_table_path(
            &self.table_root,
            &metadata.location,
            &snapshot.manifest_list,
        );
        let list_file = File::open(&manifest_list_path)
            .with_context(|| format!("Failed to open manifest list {:?}", manifest_list_path))?;
        let list_reader = AvroReader::new(list_file)?;

        let mut manifest_paths = Vec::new();
        for entry_res in list_reader {
            let entry = entry_res?;
            // Skip delete manifests (content == 1); keep data manifests (content == 0 or absent).
            if avro_record_field(&entry, "content").and_then(avro_as_i64) == Some(1) {
                continue;
            }
            if let Some(mp) = avro_record_field(&entry, "manifest_path").and_then(avro_as_str) {
                manifest_paths.push(resolve_table_path(&self.table_root, &metadata.location, mp));
            }
        }

        let mut discovered = Vec::new();
        for manifest_path in manifest_paths {
            let mf = File::open(&manifest_path)
                .with_context(|| format!("Failed to open Iceberg manifest {:?}", manifest_path))?;
            let mf_reader = AvroReader::new(mf)?;
            for entry_res in mf_reader {
                let entry = entry_res?;
                // Iceberg manifest entry status: 0 = EXISTING, 1 = ADDED, 2 = DELETED.
                if avro_record_field(&entry, "status").and_then(avro_as_i64) == Some(2) {
                    continue;
                }
                let Some(data_file) = avro_record_field(&entry, "data_file") else {
                    continue;
                };
                // Skip delete files (content != 0).
                if avro_record_field(data_file, "content")
                    .and_then(avro_as_i64)
                    .unwrap_or(0)
                    != 0
                {
                    continue;
                }
                let Some(raw_path) =
                    avro_record_field(data_file, "file_path").and_then(avro_as_str)
                else {
                    continue;
                };
                let resolved_path =
                    resolve_table_path(&self.table_root, &metadata.location, raw_path);
                let rows = read_parquet_file(&resolved_path)?;
                if rows.is_empty() {
                    continue;
                }
                let file_path = resolved_path.to_string_lossy().to_string();
                let partition_day = avro_record_field(data_file, "partition")
                    .and_then(|p| avro_record_field(p, "rating_timestamp_day"))
                    .and_then(avro_as_i64)
                    .map(|d| d as i32)
                    .unwrap_or(rows[0].partition_day);
                let record_count = avro_record_field(data_file, "record_count")
                    .and_then(avro_as_i64)
                    .unwrap_or(rows.len() as i64);
                let file_size_in_bytes = avro_record_field(data_file, "file_size_in_bytes")
                    .and_then(avro_as_i64)
                    .unwrap_or_else(|| {
                        fs::metadata(&resolved_path)
                            .map(|m| m.len() as i64)
                            .unwrap_or(0)
                    });
                let min_event_id = rows
                    .iter()
                    .map(|r| r.event_id.as_str())
                    .min()
                    .unwrap_or_default()
                    .to_string();
                let max_event_id = rows
                    .iter()
                    .map(|r| r.event_id.as_str())
                    .max()
                    .unwrap_or_default()
                    .to_string();

                discovered.push(ActiveDataFile {
                    partition_day,
                    file_path,
                    record_count,
                    file_size_in_bytes,
                    min_event_id,
                    max_event_id,
                });
            }
        }

        Ok(discovered)
    }
}

fn generate_snapshot_id(previous: i64) -> i64 {
    let candidate = Utc::now().timestamp_nanos_opt().unwrap_or(1).abs();
    if candidate <= previous {
        previous + 1
    } else {
        candidate
    }
}

/// Reads an Iceberg Parquet data file back into `EnrichedMovieRating` rows.
pub fn read_parquet_file(path: &Path) -> Result<Vec<EnrichedMovieRating>> {
    let file =
        File::open(path).with_context(|| format!("Failed to open Parquet file {:?}", path))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let reader = builder.build()?;
    let mut rows = Vec::new();

    for batch_res in reader {
        let batch = batch_res?;
        let event_ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .context("column 0 (event_id) is not Utf8")?;
        let user_ids = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .context("column 1 (user_id) is not Utf8")?;
        let movie_ids = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .context("column 2 (movie_id) is not Utf8")?;
        let ratings = batch
            .column(3)
            .as_any()
            .downcast_ref::<Float32Array>()
            .context("column 3 (rating) is not Float32")?;
        let is_approved = batch
            .column(4)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .context("column 4 (is_approved) is not Boolean")?;
        let timestamps = batch
            .column(5)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .context("column 5 (rating_timestamp) is not Timestamp(Microsecond)")?;

        for i in 0..batch.num_rows() {
            let ts_micros = timestamps.value(i);
            let ts_secs = ts_micros.div_euclid(1_000_000);
            rows.push(EnrichedMovieRating {
                event_id: event_ids.value(i).to_string(),
                user_id: user_ids.value(i).to_string(),
                movie_id: movie_ids.value(i).to_string(),
                rating: ratings.value(i),
                is_approved: is_approved.value(i),
                rating_timestamp_micros: ts_micros,
                partition_day: crate::transform::timestamp_secs_to_partition_day(ts_secs),
            });
        }
    }
    Ok(rows)
}
