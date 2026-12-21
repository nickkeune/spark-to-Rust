# Spark-to-Rust Migration Runbook

This runbook defines the zero-downtime shadow-run validation, cutover, and rollback procedures for migrating `MovieRatingsStream` from Spark Structured Streaming to the Rust `movie-ratings-processor` on Kubernetes.

---

## 1. Pre-Flight Checklist

Before starting the shadow run:

1. **Schema compatibility CI gate**: Confirm `.github/workflows/ci.yml` (`schema-compatibility` job) is green for `movie-ratings-avro-schema.avsc` against `schemas/baseline/movie-ratings-avro-schema.avsc`.
2. **Data-path invariance**: Confirm no new data stores, PII fields, or retention changes are configured. The Rust processor only connects to the existing Kafka cluster (`movie.ratings.v1`), Schema Registry (`movie.ratings.v1-value`), and existing Iceberg warehouse PVC (`data-lake-dev`).
3. **Preserve Spark checkpoint**: Do **not** delete or modify the Spark `checkpoint/` directory until after the post-cutover soak period completes. It is the rollback anchor.

---

## 2. Phase 1: Shadow-Run Validation (Dual-Write to Shadow Table)

Run the Rust processor alongside Spark without touching the production `movie_ratings` table.

### 2.1 Deploy Shadow Processor

```bash
helm upgrade --install movie-ratings-shadow deploy/helm/movie-ratings-processor \
  --set config.kafkaGroupId=movie-ratings-rust-shadow \
  --set config.icebergTableName=movie_ratings_shadow \
  --set config.kafkaAutoOffsetReset=earliest
```

Verify pod health and metrics:

```bash
kubectl rollout status deployment/movie-ratings-shadow
kubectl port-forward svc/movie-ratings-shadow 8080:8080 &
curl -sf http://localhost:8080/healthz
curl -sf http://localhost:8080/readyz
curl -sf http://localhost:8080/metrics
```

### 2.2 Compare Rust Shadow Output vs. Spark Production Output

Allow both Spark (`movie_ratings`) and Rust (`movie_ratings_shadow`) to process at least 2–3 microbatch windows (or 24 hours in production), then run the parity verification in PySpark (`make pyspark`):

```python
spark_df = spark.read.table("movie_ratings")
rust_df = spark.read.table("movie_ratings_shadow")

# 1. Exact schema & column order parity
assert spark_df.columns == rust_df.columns, f"Columns differ: {spark_df.columns} vs {rust_df.columns}"

# 2. Zero duplicates in Rust shadow table
rust_total = rust_df.count()
rust_distinct = rust_df.select("event_id").distinct().count()
assert rust_total == rust_distinct, f"Duplicates found in shadow table: {rust_total} vs {rust_distinct}"

# 3. Compare overlapping event_ids (accounts for minor timing skew between live microbatches)
common_ids = spark_df.select("event_id").intersect(rust_df.select("event_id"))
spark_common = spark_df.join(common_ids, "event_id")
rust_common = rust_df.join(common_ids, "event_id")

mismatches = spark_common.exceptAll(rust_common).union(rust_common.exceptAll(spark_common))
assert mismatches.count() == 0, f"Value mismatches detected: {mismatches.show(20, truncate=False)}"

print(f"PARITY PASS: {common_ids.count()} overlapping events match 100% across all 6 columns.")
```

### 2.3 Graceful Shutdown & Restart Idempotency Drill

While in shadow mode, verify `SIGTERM` draining and idempotent replay:

```bash
# Trigger rolling restart (sends SIGTERM -> drains in-flight batch -> commits offsets -> exits 0)
kubectl rollout restart deployment/movie-ratings-shadow
kubectl rollout status deployment/movie-ratings-shadow

# Confirm zero decode/sink errors and zero duplicates after restart
curl -sf http://localhost:8080/metrics | grep -E 'decode_errors_total|sink_errors_total|batches_committed_total'
```

### 2.4 Exit Criteria for Cutover

- 0 schema or value mismatches across all 6 columns (`event_id`, `user_id`, `movie_id`, `rating`, `is_approved`, `rating_timestamp`).
- 0 duplicate `event_id` rows in `movie_ratings_shadow`.
- 0 `decode_errors_total` and 0 `sink_errors_total`.
- Verified `days(rating_timestamp)` partition directories (`rating_timestamp_day=YYYY-MM-DD`) match Spark's layout.
- Graceful restart drill completed cleanly within `terminationGracePeriodSeconds` (90s).

---

## 3. Phase 2: Production Cutover

1. **Gracefully stop Spark**:
   - Stop the Spark Structured Streaming job after its current microbatch finishes committing.
   - Leave `checkpoint/` intact on storage for rollback.
   - Record the latest committed offsets per partition from `checkpoint/offsets/<highest-batch-id>`.

2. **Align production Rust consumer group offsets (optional optimization)**:
   - Because `IcebergSink::upsert_batch` is fully idempotent on `event_id`, starting the Rust consumer group from slightly earlier offsets (or `earliest` on small topics) will not create duplicates.
   - To avoid re-reading large historical topics, initialize `movie-ratings-processor` consumer group offsets to Spark's last committed offsets:
     ```bash
     kafka-consumer-groups --bootstrap-server broker:29092 \
       --group movie-ratings-processor \
       --topic movie.ratings.v1 \
       --reset-offsets --to-offset <SPARK_LAST_OFFSET> --execute
     ```
     (Repeat per partition if the topic has multiple partitions.)

3. **Deploy production Rust processor**:
   ```bash
   helm upgrade --install movie-ratings-processor deploy/helm/movie-ratings-processor \
     --set config.kafkaGroupId=movie-ratings-processor \
     --set config.icebergTableName=movie_ratings
   kubectl rollout status deployment/movie-ratings-processor
   ```

4. **Verify production ingestion**:
   - Confirm `/readyz` returns `200 OK`.
   - Confirm `movie_ratings_batches_committed_total` increments in `/metrics`.
   - Confirm consumer group lag is draining via `kafka-consumer-groups --describe --group movie-ratings-processor`.
   - Spot-check `movie_ratings` in `make pyspark` for fresh `rating_timestamp` rows and zero duplicate `event_id`s.

5. **Post-soak cleanup** (after agreed soak window, e.g., 7 days):
   - Uninstall shadow deployment: `helm uninstall movie-ratings-shadow`.
   - Drop shadow table `movie_ratings_shadow` and archive Spark `checkpoint/`.

---

## 4. Rollback Procedure

If any anomaly is observed after cutover (elevated `decode_errors_total`, `sink_errors_total`, consumer lag growth, or downstream Iceberg read errors):

1. **Scale down Rust processor gracefully**:
   ```bash
   kubectl scale deployment/movie-ratings-processor --replicas=0
   kubectl wait --for=delete pod -l app.kubernetes.io/name=movie-ratings-processor --timeout=120s
   ```
   The pod handles `SIGTERM`, flushes its final in-flight batch, and commits offsets before exiting.

2. **Resume Spark Structured Streaming**:
   - Restart `MovieRatingsStream` (`make streaming-app-run` or your Spark cluster submit command) pointing at the **preserved `checkpoint/` directory**.
   - Spark resumes from its last pre-cutover checkpoint offsets. Any events already written by the Rust processor during the cutover window are merged idempotently by Spark's `MERGE INTO movie_ratings ON source.event_id = target.event_id` (`WHEN MATCHED THEN UPDATE ALL`), producing **zero duplicates and zero data loss**.

3. **Post-rollback verification**:
   - Confirm Spark microbatches commit cleanly without errors.
   - Verify `spark.read.table("movie_ratings")` row count equals distinct `event_id` count.
   - Inspect Rust processor logs (`kubectl logs -l app.kubernetes.io/name=movie-ratings-processor --previous`) to diagnose root cause before scheduling a retry.
