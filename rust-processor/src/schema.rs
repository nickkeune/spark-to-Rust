use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use apache_avro::schema_compatibility::SchemaCompatibility;
use apache_avro::{from_avro_datum, from_value, to_avro_datum, to_value, Schema};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::RwLock;

/// Confluent Schema Registry wire-format magic byte.
/// Format: [0x00 (1 byte)] [schema_id big-endian i32 (4 bytes)] [Avro binary datum]
pub const CONFLUENT_MAGIC_BYTE: u8 = 0x00;
pub const CONFLUENT_HEADER_LEN: usize = 5;

/// Source event matching `movie_ratings_streaming/config/movie-ratings-avro-schema.avsc` (`io.movies.MovieRating`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MovieRating {
    pub event_id: String,
    pub user_id: String,
    pub movie_id: String,
    pub rating: f32,
    pub rating_timestamp: i64,
}

#[derive(Debug, Error)]
pub enum SchemaError {
    #[error("payload too short for Confluent wire format ({len} bytes, expected >= 5)")]
    PayloadTooShort { len: usize },

    #[error("invalid Confluent magic byte: expected 0x00, got 0x{actual:02x}")]
    InvalidMagicByte { actual: u8 },

    #[error("failed to parse Avro schema: {0}")]
    InvalidSchema(String),

    #[error("failed to decode Avro payload: {0}")]
    DecodeError(String),

    #[error("failed to encode Avro payload: {0}")]
    EncodeError(String),

    #[error("Schema Registry request failed for schema id {schema_id}: {source}")]
    RegistryRequest {
        schema_id: i32,
        #[source]
        source: reqwest::Error,
    },

    #[error("Schema Registry returned HTTP {status} for schema id {schema_id}")]
    RegistryHttpStatus { schema_id: i32, status: u16 },
}

#[derive(Debug, Deserialize)]
struct SchemaRegistryResponse {
    schema: String,
}

/// Confluent Avro wire-format codec with optional Schema Registry writer-schema lookup and caching.
#[derive(Clone)]
pub struct ConfluentAvroCodec {
    reader_schema: Arc<Schema>,
    schema_registry_url: Option<String>,
    http_client: reqwest::Client,
    writer_schema_cache: Arc<RwLock<HashMap<i32, Arc<Schema>>>>,
}

impl ConfluentAvroCodec {
    pub fn new(
        reader_schema_json: &str,
        schema_registry_url: Option<String>,
    ) -> Result<Self, SchemaError> {
        let schema = Schema::parse_str(reader_schema_json)
            .map_err(|e| SchemaError::InvalidSchema(e.to_string()))?;
        let http_client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| SchemaError::InvalidSchema(format!("Failed to build HTTP client: {e}")))?;
        Ok(Self {
            reader_schema: Arc::new(schema),
            schema_registry_url,
            http_client,
            writer_schema_cache: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub fn reader_schema(&self) -> &Schema {
        &self.reader_schema
    }

    /// Extracts `(schema_id, avro_payload_slice)` after validating the 5-byte Confluent wire header.
    pub fn strip_wire_header(payload: &[u8]) -> Result<(i32, &[u8]), SchemaError> {
        if payload.len() < CONFLUENT_HEADER_LEN {
            return Err(SchemaError::PayloadTooShort { len: payload.len() });
        }
        if payload[0] != CONFLUENT_MAGIC_BYTE {
            return Err(SchemaError::InvalidMagicByte { actual: payload[0] });
        }
        let schema_id = i32::from_be_bytes([payload[1], payload[2], payload[3], payload[4]]);
        Ok((schema_id, &payload[CONFLUENT_HEADER_LEN..]))
    }

    /// Encodes a `MovieRating` into byte-compatible Confluent Avro wire format.
    pub fn encode(&self, schema_id: i32, record: &MovieRating) -> Result<Vec<u8>, SchemaError> {
        let avro_val = to_value(record).map_err(|e| SchemaError::EncodeError(e.to_string()))?;
        let datum = to_avro_datum(&self.reader_schema, avro_val)
            .map_err(|e| SchemaError::EncodeError(e.to_string()))?;

        let mut buf = Vec::with_capacity(CONFLUENT_HEADER_LEN + datum.len());
        buf.push(CONFLUENT_MAGIC_BYTE);
        buf.extend_from_slice(&schema_id.to_be_bytes());
        buf.extend_from_slice(&datum);
        Ok(buf)
    }

    /// Decodes a Confluent wire-format Avro message.
    /// When `schema_registry_url` is configured, fetches and caches the writer schema by ID
    /// and resolves it against `reader_schema`. Otherwise decodes directly with `reader_schema`
    /// (matching Spark's `SUBSTRING(value, 6)` + `from_avro`).
    pub async fn decode(&self, payload: &[u8]) -> Result<(i32, MovieRating), SchemaError> {
        let (schema_id, avro_bytes) = Self::strip_wire_header(payload)?;
        let writer_schema = match &self.schema_registry_url {
            Some(base_url) => self.get_or_fetch_writer_schema(base_url, schema_id).await?,
            None => Arc::clone(&self.reader_schema),
        };

        let record = self.decode_datum(&writer_schema, avro_bytes)?;
        Ok((schema_id, record))
    }

    /// Synchronous decode using the local reader schema (no network I/O).
    pub fn decode_with_local_schema(
        &self,
        payload: &[u8],
    ) -> Result<(i32, MovieRating), SchemaError> {
        let (schema_id, avro_bytes) = Self::strip_wire_header(payload)?;
        let record = self.decode_datum(&self.reader_schema, avro_bytes)?;
        Ok((schema_id, record))
    }

    fn decode_datum(
        &self,
        writer_schema: &Schema,
        avro_bytes: &[u8],
    ) -> Result<MovieRating, SchemaError> {
        let mut cursor = Cursor::new(avro_bytes);
        let value = from_avro_datum(writer_schema, &mut cursor, Some(&self.reader_schema))
            .map_err(|e| SchemaError::DecodeError(e.to_string()))?;
        from_value::<MovieRating>(&value).map_err(|e| SchemaError::DecodeError(e.to_string()))
    }

    async fn get_or_fetch_writer_schema(
        &self,
        base_url: &str,
        schema_id: i32,
    ) -> Result<Arc<Schema>, SchemaError> {
        {
            let cache = self.writer_schema_cache.read().await;
            if let Some(schema) = cache.get(&schema_id) {
                return Ok(Arc::clone(schema));
            }
        }

        let url = format!(
            "{}/schemas/ids/{}",
            base_url.trim_end_matches('/'),
            schema_id
        );
        let resp = self
            .http_client
            .get(&url)
            .send()
            .await
            .map_err(|source| SchemaError::RegistryRequest { schema_id, source })?;

        if !resp.status().is_success() {
            return Err(SchemaError::RegistryHttpStatus {
                schema_id,
                status: resp.status().as_u16(),
            });
        }

        let body: SchemaRegistryResponse = resp
            .json()
            .await
            .map_err(|source| SchemaError::RegistryRequest { schema_id, source })?;

        let parsed = Arc::new(
            Schema::parse_str(&body.schema)
                .map_err(|e| SchemaError::InvalidSchema(e.to_string()))?,
        );

        let mut cache = self.writer_schema_cache.write().await;
        cache.insert(schema_id, Arc::clone(&parsed));
        Ok(parsed)
    }
}

/// Checks Avro BACKWARD compatibility (new reader schema can read data written with baseline schema)
/// and verifies that the required consumer-contract fields are still present with compatible types.
pub fn check_backward_compatibility(
    baseline_schema_json: &str,
    candidate_schema_json: &str,
) -> Result<(), Vec<String>> {
    let mut errors = Vec::new();

    let baseline = match Schema::parse_str(baseline_schema_json) {
        Ok(s) => s,
        Err(e) => return Err(vec![format!("Invalid baseline Avro schema: {e}")]),
    };

    let candidate = match Schema::parse_str(candidate_schema_json) {
        Ok(s) => s,
        Err(e) => return Err(vec![format!("Invalid candidate Avro schema: {e}")]),
    };

    if let Err(e) = SchemaCompatibility::can_read(&baseline, &candidate) {
        errors.push(format!(
            "BACKWARD compatibility violation (candidate reader cannot read baseline writer): {e}"
        ));
    }

    // Verify required consumer-contract fields exist with expected types.
    if let Schema::Record(rec) = &candidate {
        let required_fields = [
            ("event_id", Schema::String),
            ("user_id", Schema::String),
            ("movie_id", Schema::String),
            ("rating", Schema::Float),
            ("rating_timestamp", Schema::Long),
        ];

        for (name, expected_type) in required_fields {
            match rec.fields.iter().find(|f| f.name == name) {
                None => errors.push(format!("Required contract field '{name}' is missing")),
                Some(field) if field.schema != expected_type => errors.push(format!(
                    "Contract field '{name}' has incompatible type: expected {expected_type:?}, got {:?}",
                    field.schema
                )),
                Some(_) => {}
            }
        }
    } else {
        errors.push("Candidate schema must be an Avro record".to_string());
    }

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}
