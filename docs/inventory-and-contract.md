# Spark Job Inventory & Consumer Contract

This document inventories the existing Spark Structured Streaming job in `spark-to-Rust` and defines the consumer, serialization, partitioning, and sink contracts that the Rust stream processor preserves verbatim.

---

## 1. Existing Spark Job Inventory

The repository contains one Spark Structured Streaming job implemented in PySpark (`pyspark~=4.1.3` with Apache Iceberg `1.12.0`).

| Property | Value | Source Reference |
| --- | --- | --- |
| Job class / entrypoint | `MovieRatingsStream` (`movie_ratings_streaming/entrypoint.py`, `movie_ratings_streaming/stream.py`) | `movie_ratings_streaming/entrypoint.py:10-12` |
| Spark App Name | `Movie ratings streaming data pipeline` | `movie_ratings_streaming/entrypoint.py:10` |
| Runtime packages | `spark-sql-kafka-0-10_2.13`, `spark-avro_2.13`, `iceberg-spark-runtime-4.1_2.13:1.12.0` | `Makefile:6` |
| Execution timezone | `TZ=UTC` | `Makefile:1` |
| Microbatch trigger | `processingTime = 1 minute` | `movie_ratings_streaming/config/config.ini:4` |
| Checkpointing | Local/shared filesystem path `checkpoint` (`checkpointLocation`) | `movie_ratings_streaming/config/config.ini:2`, `stream.py:62` |

### 1.1 Source

| Property | Value |
| --- | --- |
| Format | Kafka (`spark-sql-kafka-0-10`) |
| Topic (`subscribe`) | `movie.ratings.v1` |
| Bootstrap servers | `localhost:9092` (configurable via `kafka.bootstrap.servers`) |
| Schema Registry URL | `http://localhost:8081` (`schema.registry.url`) |
| Schema Registry Subject | `movie.ratings.v1-value` (Confluent `TopicNameStrategy`) |
| Starting offsets | `earliest` |
| `failOnDataLoss` | `false` |
| Wire format | Confluent Avro wire format: `0x00` magic byte (1 byte) + big-endian `int32` Schema Registry ID (4 bytes) + Avro binary datum (`SUBSTRING(value, 6)` in Spark) |

### 1.2 Source Avro Schema (`io.movies.MovieRating`)

Defined in `movie_ratings_streaming/config/movie-ratings-avro-schema.avsc`:

| Field | Avro Type | Nullable | Description |
| --- | --- | --- | --- |
| `event_id` | `string` | No | UUID of the event (primary deduplication/merge key) |
| `user_id` | `string` | No | UUID of the user |
| `movie_id` | `string` | No | UUID of the movie |
| `rating` | `float` | No | Rating value between `0` and `10` |
| `rating_timestamp` | `long` | No | Unix epoch timestamp in seconds (UTC) |

### 1.3 Transformations

Implemented in `MovieRatingsStream._transform` (`movie_ratings_streaming/stream.py:47-53`):

1. Derive `is_approved: boolean` as `rating >= 7` (`rating >= 7.0_f32`).
2. Cast `rating_timestamp` from epoch seconds (`long`) to UTC `timestamp` (Iceberg `timestamptz` / Parquet `TIMESTAMP(MICROS, UTC)`).
3. Project columns in exact order:
   `["event_id", "user_id", "movie_id", "rating", "is_approved", "rating_timestamp"]`.

### 1.4 Sink

| Property | Value |
| --- | --- |
| Format | Apache Iceberg table (`format-version: 2`, Parquet data files) |
| Catalog | Hadoop catalog (`spark.sql.catalog.local.type=hadoop`) |
| Warehouse path | `data-lake-dev` (`spark.sql.catalog.local.warehouse`) |
| Table name | `movie_ratings` (path: `<warehouse>/movie_ratings`) |
| Hidden partitioning | `days(rating_timestamp)` (Iceberg `day` transform, directory `rating_timestamp_day=YYYY-MM-DD`) |
| Deduplication | Microbatch `dropDuplicates(["event_id"])` before merge |
| Upsert semantics | `MERGE INTO movie_ratings` on `source.event_id = target.event_id`: `WHEN MATCHED THEN UPDATE ALL`, `WHEN NOT MATCHED THEN INSERT ALL` |
| Table creation | Auto-created on first write with `partitionedBy(days("rating_timestamp"))` |

### 1.5 Checkpointing & Partitioning

- **Spark checkpointing**: Spark stores committed Kafka `(topic, partition, offset)` ranges under `checkpoint/offsets/` and `checkpoint/commits/`.
- **Kafka partitioning**: `produce_test_events.py` produces events to `movie.ratings.v1` without an explicit key (or optionally keyed by `event_id`). Kafka guarantees total ordering within each partition by monotonically increasing offset.
- **Iceberg partitioning**: Hidden partition transform `days(rating_timestamp)` groups output Parquet files into UTC calendar day partitions (`rating_timestamp_day=YYYY-MM-DD`).

---

## 2. Consumer Contract

The Rust stream processor (`movie-ratings-processor`) upholds the following contract:

1. **Topic & Subject**:
   - Consumes from `movie.ratings.v1` (configurable via `KAFKA_TOPIC`).
   - Validates and decodes Confluent Avro wire-format payloads registered under subject `movie.ratings.v1-value` (Schema Registry lookup with local schema validation and caching).
   - Magic byte `0x00` and 4-byte big-endian schema ID are validated; writer schemas fetched from Schema Registry are resolved against the reader schema (`movie-ratings-avro-schema.avsc`) for full schema evolution support.

2. **Per-Partition Ordering**:
   - Records within each Kafka partition are processed strictly in ascending offset order.
   - Each partition maintains its own ordered buffer and high-water offset marker.
   - If duplicate `event_id` values appear within a microbatch on the same partition, the higher offset (latest event) wins deterministically; across partitions in a single batch, updates are applied deterministically by `(partition, offset)`.
   - On Kafka consumer group rebalance (`revoke`), uncommitted in-flight buffers for revoked partitions are flushed if safe or discarded without committing offsets, preventing stale writes.

3. **Offset Commit Semantics (At-Least-Once + Idempotent Sink = Effectively-Once)**:
   - `enable.auto.commit = false`.
   - Offsets (`last_offset + 1` per partition) are committed synchronously to Kafka (`__consumer_offsets`) **only after** the Iceberg snapshot commit succeeds durably on storage.
   - If the processor crashes or restarts after writing to Iceberg but before committing Kafka offsets, replayed records are merged idempotently by `event_id` via Iceberg copy-on-write upsert, producing zero duplicates.

4. **Output Byte & Schema Compatibility**:
   - Output Parquet files use the exact Iceberg schema and column order:
     1. `event_id` (`string`, required)
     2. `user_id` (`string`, required)
     3. `movie_id` (`string`, required)
     4. `rating` (`float`, required)
     5. `is_approved` (`boolean`, required)
     6. `rating_timestamp` (`timestamptz` / Arrow `Timestamp(Microsecond, Some("UTC"))`, required)
   - Partitioned by `days(rating_timestamp)` using Iceberg v2 metadata (`metadata/vN.metadata.json`, `metadata/version-hint.text`, Avro manifest lists and manifests).
   - Confluent Avro wire-format encoder/decoder is byte-compatible with `confluent-kafka`'s `AvroSerializer` (`0x00` + 4-byte BE schema ID + Avro datum).

5. **Privacy & Data-Path Invariance**:
   - **No new data stores**: State is limited to in-memory microbatch buffers, Kafka `__consumer_offsets`, and the existing Iceberg warehouse (`data-lake-dev`). No external database, cache, or key-value store is introduced.
   - **No new PII fields**: Input and output schemas contain the exact same fields as Spark (`event_id`, `user_id`, `movie_id`, `rating`, `is_approved`, `rating_timestamp`). No additional identifiers or metadata columns are persisted.
   - **No retention changes**: Kafka topic retention and Iceberg snapshot/file retention policies remain unchanged.
