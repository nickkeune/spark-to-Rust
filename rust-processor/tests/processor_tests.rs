use std::fs;
use std::sync::atomic::Ordering;

use arrow_schema::{DataType, TimeUnit};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;

use movie_ratings_processor::config::parse_spark_duration_secs;
use movie_ratings_processor::health::{serve_health, HealthState};
use movie_ratings_processor::iceberg_sink::IcebergSink;
use movie_ratings_processor::schema::{
    check_backward_compatibility, ConfluentAvroCodec, MovieRating, SchemaError,
    CONFLUENT_MAGIC_BYTE,
};
use movie_ratings_processor::transform::{transform_record, PartitionedBatch};

const SOURCE_SCHEMA_JSON: &str =
    include_str!("../../movie_ratings_streaming/config/movie-ratings-avro-schema.avsc");

#[test]
fn confluent_avro_wire_format_round_trip() {
    let codec = ConfluentAvroCodec::new(SOURCE_SCHEMA_JSON, None).expect("valid schema");
    let event = MovieRating {
        event_id: "ad8f6fa4-f2bf-11f0-8000-000000000001".to_string(),
        user_id: "ad8f6fb8-f2bf-11f0-8000-000000000002".to_string(),
        movie_id: "ad8f6fc2-f2bf-11f0-8000-000000000003".to_string(),
        rating: 4.1,
        rating_timestamp: 1_768_556_551, // 2026-01-16T09:42:31Z
    };

    let bytes = codec.encode(17, &event).expect("encode");
    assert_eq!(bytes[0], CONFLUENT_MAGIC_BYTE);
    assert_eq!(&bytes[1..5], &17_i32.to_be_bytes());

    let (schema_id, decoded) = codec.decode_with_local_schema(&bytes).expect("decode");
    assert_eq!(schema_id, 17);
    assert_eq!(decoded, event);
}

#[test]
fn confluent_wire_header_validation_rejects_malformed_payloads() {
    let err_short = ConfluentAvroCodec::strip_wire_header(&[0x00, 0x01]).unwrap_err();
    assert!(matches!(err_short, SchemaError::PayloadTooShort { len: 2 }));

    let err_magic = ConfluentAvroCodec::strip_wire_header(&[0x01, 0, 0, 0, 1]).unwrap_err();
    assert!(matches!(
        err_magic,
        SchemaError::InvalidMagicByte { actual: 0x01 }
    ));
}

#[test]
fn avro_schema_backward_compatibility_checks() {
    // Identical schema passes.
    assert!(check_backward_compatibility(SOURCE_SCHEMA_JSON, SOURCE_SCHEMA_JSON).is_ok());

    // Backward-compatible evolution: adding optional field with default null passes.
    let compatible_evolution = r#"{
        "type": "record",
        "namespace": "io.movies",
        "name": "MovieRating",
        "fields": [
            {"name": "event_id", "type": "string"},
            {"name": "user_id", "type": "string"},
            {"name": "movie_id", "type": "string"},
            {"name": "rating", "type": "float"},
            {"name": "rating_timestamp", "type": "long"},
            {"name": "source_region", "type": ["null", "string"], "default": null}
        ]
    }"#;
    assert!(check_backward_compatibility(SOURCE_SCHEMA_JSON, compatible_evolution).is_ok());

    // Breaking change: changing rating type from float to string fails.
    let breaking_type = r#"{
        "type": "record",
        "namespace": "io.movies",
        "name": "MovieRating",
        "fields": [
            {"name": "event_id", "type": "string"},
            {"name": "user_id", "type": "string"},
            {"name": "movie_id", "type": "string"},
            {"name": "rating", "type": "string"},
            {"name": "rating_timestamp", "type": "long"}
        ]
    }"#;
    assert!(check_backward_compatibility(SOURCE_SCHEMA_JSON, breaking_type).is_err());

    // Breaking change: adding required field with no default fails.
    let breaking_required = r#"{
        "type": "record",
        "namespace": "io.movies",
        "name": "MovieRating",
        "fields": [
            {"name": "event_id", "type": "string"},
            {"name": "user_id", "type": "string"},
            {"name": "movie_id", "type": "string"},
            {"name": "rating", "type": "float"},
            {"name": "rating_timestamp", "type": "long"},
            {"name": "mandatory_new_field", "type": "string"}
        ]
    }"#;
    assert!(check_backward_compatibility(SOURCE_SCHEMA_JSON, breaking_required).is_err());
}

#[test]
fn transform_matches_spark_approval_threshold_and_utc_day_partition() {
    let below = transform_record(MovieRating {
        event_id: "e1".into(),
        user_id: "u1".into(),
        movie_id: "m1".into(),
        rating: 6.9,
        rating_timestamp: 1_768_556_551, // 2026-01-16 09:42:31 UTC
    });
    assert!(!below.is_approved);
    assert_eq!(below.partition_date_string(), "2026-01-16");
    assert_eq!(below.rating_timestamp_micros, 1_768_556_551_000_000);

    let boundary = transform_record(MovieRating {
        event_id: "e2".into(),
        user_id: "u2".into(),
        movie_id: "m2".into(),
        rating: 7.0,
        rating_timestamp: 1_768_608_000, // 2026-01-17 00:00:00 UTC
    });
    assert!(boundary.is_approved);
    assert_eq!(boundary.partition_date_string(), "2026-01-17");

    assert_eq!(parse_spark_duration_secs("1 minute"), Some(60));
    assert_eq!(parse_spark_duration_secs("30 seconds"), Some(30));
    assert_eq!(parse_spark_duration_secs("2 hours"), Some(7200));
}

#[test]
fn partitioned_batch_preserves_ordering_dedupes_and_handles_rebalance_revoke() {
    let mut batch = PartitionedBatch::new();

    let mk = |id: &str, rating: f32| {
        transform_record(MovieRating {
            event_id: id.into(),
            user_id: "u1".into(),
            movie_id: "m1".into(),
            rating,
            rating_timestamp: 1_768_556_551,
        })
    };

    // Partition 0: offset 10 then offset 11 updates same event_id "e1".
    assert!(batch.push(0, 10, mk("e1", 4.0)));
    // Out-of-order replay on partition 0 must be rejected.
    assert!(!batch.push(0, 9, mk("e1", 1.0)));
    assert!(!batch.push(0, 10, mk("e1", 2.0)));
    // Higher offset wins.
    assert!(batch.push(0, 11, mk("e1", 8.5)));

    // Partition 1: offset 5 then revoked before flush.
    assert!(batch.push(1, 5, mk("e-revoked", 9.0)));
    assert_eq!(batch.revoke_partitions(&[1]), 1);

    let deduped = batch.take_deduplicated();
    assert_eq!(deduped.raw_count, 2);
    assert_eq!(deduped.duplicates_dropped, 1);
    assert_eq!(deduped.records.len(), 1);
    assert_eq!(deduped.records[0].event_id, "e1");
    assert_eq!(deduped.records[0].rating, 8.5);
    assert!(deduped.records[0].is_approved);
    assert_eq!(deduped.high_water_offsets.get(&0), Some(&11));
    assert_eq!(deduped.high_water_offsets.get(&1), None);
}

#[test]
fn iceberg_sink_idempotent_upsert_retries_and_cross_day_updates() {
    let dir = TempDir::new().expect("tempdir");
    let sink = IcebergSink::new(dir.path(), "movie_ratings").expect("sink");

    let r1 = transform_record(MovieRating {
        event_id: "evt-001".into(),
        user_id: "usr-001".into(),
        movie_id: "mov-001".into(),
        rating: 4.1,
        rating_timestamp: 1_768_556_551, // 2026-01-16
    });
    let r2 = transform_record(MovieRating {
        event_id: "evt-002".into(),
        user_id: "usr-002".into(),
        movie_id: "mov-002".into(),
        rating: 9.7,
        rating_timestamp: 1_768_556_552, // 2026-01-16
    });

    // 1. Initial insert.
    let s1 = sink
        .upsert_batch(&[r1.clone(), r2.clone()])
        .expect("batch 1");
    assert_eq!(s1.metadata_version, 1);
    assert_eq!(s1.records_inserted, 2);
    assert_eq!(s1.records_updated, 0);
    assert!(sink
        .table_root()
        .join("data/rating_timestamp_day=2026-01-16")
        .exists());
    assert!(sink.table_root().join("metadata/v1.metadata.json").exists());
    assert_eq!(
        fs::read_to_string(sink.table_root().join("metadata/version-hint.text"))
            .unwrap()
            .trim(),
        "1"
    );

    // 2. Simulate retry / restart replay of the exact same batch -> idempotent, zero duplicates.
    let s2 = sink
        .upsert_batch(&[r1.clone(), r2.clone()])
        .expect("replay");
    assert_eq!(s2.metadata_version, 2);
    assert_eq!(s2.records_inserted, 0);
    assert_eq!(s2.records_updated, 2);
    let rows_after_replay = sink.read_all_records().expect("read after replay");
    assert_eq!(rows_after_replay.len(), 2);

    // 3. Update evt-001 across a day boundary (2026-01-16 -> 2026-01-17) + insert evt-003.
    let r1_updated = transform_record(MovieRating {
        event_id: "evt-001".into(),
        user_id: "usr-001".into(),
        movie_id: "mov-001".into(),
        rating: 8.2,
        rating_timestamp: 1_768_642_951, // 2026-01-17
    });
    let r3 = transform_record(MovieRating {
        event_id: "evt-003".into(),
        user_id: "usr-003".into(),
        movie_id: "mov-003".into(),
        rating: 3.0,
        rating_timestamp: 1_768_642_955, // 2026-01-17
    });
    let s3 = sink
        .upsert_batch(&[r1_updated.clone(), r3.clone()])
        .expect("batch 3");
    assert_eq!(s3.metadata_version, 3);
    assert_eq!(s3.records_inserted, 1);
    assert_eq!(s3.records_updated, 1);

    let final_rows = sink.read_all_records().expect("read final");
    assert_eq!(final_rows.len(), 3);
    let evt1 = final_rows.iter().find(|r| r.event_id == "evt-001").unwrap();
    assert_eq!(evt1.rating, 8.2);
    assert!(evt1.is_approved);
    assert_eq!(evt1.partition_date_string(), "2026-01-17");

    // Verify Arrow/Parquet schema matches Spark's exact column order and types.
    let schema = IcebergSink::arrow_schema();
    assert_eq!(schema.fields().len(), 6);
    assert_eq!(schema.field(0).name(), "event_id");
    assert_eq!(schema.field(1).name(), "user_id");
    assert_eq!(schema.field(2).name(), "movie_id");
    assert_eq!(schema.field(3).name(), "rating");
    assert_eq!(schema.field(4).name(), "is_approved");
    assert_eq!(schema.field(5).name(), "rating_timestamp");
    assert_eq!(
        schema.field(5).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
}

#[test]
fn iceberg_sink_preserves_existing_files_on_spark_cutover_and_stale_version_hint() {
    let dir = TempDir::new().expect("tempdir");
    let sink = IcebergSink::new(dir.path(), "movie_ratings").expect("sink");

    let r1 = transform_record(MovieRating {
        event_id: "evt-100".into(),
        user_id: "usr-100".into(),
        movie_id: "mov-100".into(),
        rating: 8.0,
        rating_timestamp: 1_768_556_551, // 2026-01-16
    });
    sink.upsert_batch(&[r1]).expect("initial commit");

    // Simulate Spark-written metadata: remove `x-active-data-files` and delete `version-hint.text`.
    let meta_path = sink.table_root().join("metadata/v1.metadata.json");
    let mut meta_val: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&meta_path).unwrap()).unwrap();
    meta_val
        .as_object_mut()
        .unwrap()
        .remove("x-active-data-files");
    fs::write(&meta_path, serde_json::to_string_pretty(&meta_val).unwrap()).unwrap();
    fs::remove_file(sink.table_root().join("metadata/version-hint.text")).unwrap();

    // Next Rust batch should discover v1 + its live Parquet files from Avro manifests and write v2.
    let r2 = transform_record(MovieRating {
        event_id: "evt-200".into(),
        user_id: "usr-200".into(),
        movie_id: "mov-200".into(),
        rating: 5.5,
        rating_timestamp: 1_768_556_600, // 2026-01-16
    });
    let stats = sink.upsert_batch(&[r2]).expect("post-cutover commit");
    assert_eq!(stats.metadata_version, 2);
    assert_eq!(stats.records_inserted, 1);

    let all_rows = sink.read_all_records().expect("read all");
    assert_eq!(all_rows.len(), 2);
    assert!(all_rows.iter().any(|r| r.event_id == "evt-100"));
    assert!(all_rows.iter().any(|r| r.event_id == "evt-200"));
}

#[tokio::test]
async fn health_server_probes_and_graceful_readiness_drain() {
    let state = HealthState::new();
    let (tx, rx) = watch::channel(false);

    // Bind to an ephemeral port to verify HTTP responses without port conflicts.
    let probe_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe_listener.local_addr().unwrap();
    drop(probe_listener);

    let server = tokio::spawn(serve_health(addr.to_string(), state.clone(), rx));
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let http_get = |path: String| async move {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n");
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).await.unwrap();
        resp
    };

    // Before ready: /healthz is 200, /readyz is 503.
    assert!(http_get("/healthz".into())
        .await
        .starts_with("HTTP/1.1 200 OK"));
    assert!(http_get("/readyz".into())
        .await
        .starts_with("HTTP/1.1 503 Service Unavailable"));

    // Mark ready and increment a metric.
    state.set_ready(true);
    state
        .messages_consumed_total
        .fetch_add(42, Ordering::Relaxed);
    assert!(http_get("/readyz".into())
        .await
        .starts_with("HTTP/1.1 200 OK"));

    let metrics = http_get("/metrics".into()).await;
    assert!(metrics.contains("movie_ratings_messages_consumed_total 42"));
    assert!(metrics.contains("movie_ratings_ready 1"));

    // Graceful drain: flip ready=false, then stop server.
    state.set_ready(false);
    assert!(http_get("/readyz".into())
        .await
        .starts_with("HTTP/1.1 503 Service Unavailable"));

    let _ = tx.send(true);
    server.await.unwrap().unwrap();
}
