use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use configparser::ini::Ini;

#[derive(Debug, Clone)]
pub struct ProcessorConfig {
    pub kafka_bootstrap_servers: String,
    pub kafka_topic: String,
    pub kafka_group_id: String,
    pub kafka_auto_offset_reset: String,
    pub schema_registry_url: String,
    pub use_schema_registry: bool,
    pub avro_schema_path: PathBuf,
    pub iceberg_warehouse_path: PathBuf,
    pub iceberg_table_name: String,
    pub batch_flush_interval: Duration,
    pub batch_max_records: usize,
    pub health_bind_addr: String,
}

impl ProcessorConfig {
    pub fn load() -> Result<Self> {
        let mut ini = Ini::new();
        let config_ini_path = std::env::var("CONFIG_INI_PATH")
            .unwrap_or_else(|_| "movie_ratings_streaming/config/config.ini".to_string());

        let has_ini = if std::path::Path::new(&config_ini_path).exists() {
            ini.load(&config_ini_path)
                .map_err(|e| anyhow::anyhow!("Failed to load {config_ini_path}: {e}"))?;
            true
        } else {
            false
        };

        let ini_get = |section: &str, key: &str| -> Option<String> {
            if has_ini {
                ini.get(section, key)
            } else {
                None
            }
        };

        let kafka_bootstrap_servers = std::env::var("KAFKA_BOOTSTRAP_SERVERS")
            .ok()
            .or_else(|| ini_get("kafka", "kafka.bootstrap.servers"))
            .unwrap_or_else(|| "localhost:9092".to_string());

        let kafka_topic = std::env::var("KAFKA_TOPIC")
            .ok()
            .or_else(|| ini_get("kafka", "subscribe"))
            .unwrap_or_else(|| "movie.ratings.v1".to_string());

        let kafka_group_id = std::env::var("KAFKA_GROUP_ID")
            .unwrap_or_else(|_| "movie-ratings-processor".to_string());

        let kafka_auto_offset_reset = std::env::var("KAFKA_AUTO_OFFSET_RESET")
            .ok()
            .or_else(|| ini_get("kafka", "startingoffsets"))
            .unwrap_or_else(|| "earliest".to_string());

        let schema_registry_url = std::env::var("SCHEMA_REGISTRY_URL")
            .ok()
            .or_else(|| ini_get("kafka", "schema.registry.url"))
            .unwrap_or_else(|| "http://localhost:8081".to_string());

        let use_schema_registry = std::env::var("USE_SCHEMA_REGISTRY")
            .map(|v| !matches!(v.to_lowercase().as_str(), "0" | "false" | "no"))
            .unwrap_or(true);

        let avro_schema_path =
            PathBuf::from(std::env::var("AVRO_SCHEMA_PATH").unwrap_or_else(|_| {
                "movie_ratings_streaming/config/movie-ratings-avro-schema.avsc".to_string()
            }));

        let iceberg_warehouse_path = PathBuf::from(
            std::env::var("ICEBERG_WAREHOUSE_PATH").unwrap_or_else(|_| "data-lake-dev".to_string()),
        );

        let iceberg_table_name = std::env::var("ICEBERG_TABLE_NAME")
            .ok()
            .or_else(|| ini_get("stream", "output_table"))
            .unwrap_or_else(|| "movie_ratings".to_string());

        let flush_secs: u64 = match std::env::var("BATCH_FLUSH_INTERVAL_SECS") {
            Ok(v) => v
                .parse()
                .context("BATCH_FLUSH_INTERVAL_SECS must be a positive integer")?,
            Err(_) => ini_get("stream", "trigger_processing_time")
                .and_then(|s| parse_spark_duration_secs(&s))
                .unwrap_or(60),
        };

        let batch_max_records: usize = std::env::var("BATCH_MAX_RECORDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10_000);

        let health_bind_addr =
            std::env::var("HEALTH_BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".to_string());

        Ok(Self {
            kafka_bootstrap_servers,
            kafka_topic,
            kafka_group_id,
            kafka_auto_offset_reset,
            schema_registry_url,
            use_schema_registry,
            avro_schema_path,
            iceberg_warehouse_path,
            iceberg_table_name,
            batch_flush_interval: Duration::from_secs(flush_secs.max(1)),
            batch_max_records: batch_max_records.max(1),
            health_bind_addr,
        })
    }

    pub fn schema_registry_subject(&self) -> String {
        format!("{}-value", self.kafka_topic)
    }
}

/// Parses Spark `trigger_processing_time` strings such as `"1 minute"`, `"30 seconds"`, `"2 hours"`.
pub fn parse_spark_duration_secs(spec: &str) -> Option<u64> {
    let mut parts = spec.split_whitespace();
    let value: u64 = parts.next()?.parse().ok()?;
    let unit = parts.next()?.to_lowercase();
    match unit.as_str() {
        "second" | "seconds" | "sec" | "s" => Some(value),
        "minute" | "minutes" | "min" | "m" => Some(value * 60),
        "hour" | "hours" | "hr" | "h" => Some(value * 3600),
        _ => None,
    }
}
