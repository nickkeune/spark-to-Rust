use std::env;
use std::fs;
use std::io::Cursor;
use std::process;

use apache_avro::{from_avro_datum, from_value, Schema};
use movie_ratings_processor::iceberg_sink::IcebergSink;
use movie_ratings_processor::schema::{
    check_backward_compatibility, ConfluentAvroCodec, MovieRating, CONFLUENT_MAGIC_BYTE,
};

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 3 {
        eprintln!(
            "Usage: {} <baseline-schema.avsc> <candidate-schema.avsc>",
            args[0]
        );
        process::exit(2);
    }

    let baseline_path = &args[1];
    let candidate_path = &args[2];

    let baseline_json = fs::read_to_string(baseline_path).unwrap_or_else(|e| {
        eprintln!("ERROR: Failed to read baseline schema {baseline_path}: {e}");
        process::exit(1);
    });
    let candidate_json = fs::read_to_string(candidate_path).unwrap_or_else(|e| {
        eprintln!("ERROR: Failed to read candidate schema {candidate_path}: {e}");
        process::exit(1);
    });

    // 1. Check Avro BACKWARD compatibility + required consumer contract fields.
    if let Err(errors) = check_backward_compatibility(&baseline_json, &candidate_json) {
        eprintln!("Schema compatibility check FAILED:");
        for err in errors {
            eprintln!("  - {err}");
        }
        process::exit(1);
    }

    // 2. Verify Confluent Avro wire-format byte round-trip compatibility:
    // encode with the baseline writer schema and decode using the candidate reader schema
    // so backward-compatible additions (e.g., optional fields with defaults) succeed.
    let baseline_codec = ConfluentAvroCodec::new(&baseline_json, None).unwrap_or_else(|e| {
        eprintln!("ERROR: Failed to initialize baseline ConfluentAvroCodec: {e}");
        process::exit(1);
    });
    let candidate_schema = Schema::parse_str(&candidate_json).unwrap_or_else(|e| {
        eprintln!("ERROR: Failed to parse candidate schema: {e}");
        process::exit(1);
    });
    let sample = MovieRating {
        event_id: "ad8f6fa4-f2bf-11f0-8000-000000000001".to_string(),
        user_id: "ad8f6fb8-f2bf-11f0-8000-000000000002".to_string(),
        movie_id: "ad8f6fc2-f2bf-11f0-8000-000000000003".to_string(),
        rating: 8.5,
        rating_timestamp: 1_768_556_551,
    };
    let wire_bytes = baseline_codec.encode(42, &sample).unwrap_or_else(|e| {
        eprintln!("ERROR: Confluent Avro encode failed: {e}");
        process::exit(1);
    });
    assert_eq!(wire_bytes[0], CONFLUENT_MAGIC_BYTE);
    assert_eq!(&wire_bytes[1..5], &42_i32.to_be_bytes());
    let (decoded_id, avro_slice) = ConfluentAvroCodec::strip_wire_header(&wire_bytes)
        .unwrap_or_else(|e| {
            eprintln!("ERROR: Wire header parse failed: {e}");
            process::exit(1);
        });
    assert_eq!(decoded_id, 42);
    let mut cursor = Cursor::new(avro_slice);
    let avro_val = from_avro_datum(
        baseline_codec.reader_schema(),
        &mut cursor,
        Some(&candidate_schema),
    )
    .unwrap_or_else(|e| {
        eprintln!("ERROR: Candidate schema failed to read baseline Avro datum: {e}");
        process::exit(1);
    });
    let decoded = from_value::<MovieRating>(&avro_val).unwrap_or_else(|e| {
        eprintln!("ERROR: Failed to deserialize decoded Avro value into MovieRating: {e}");
        process::exit(1);
    });
    assert_eq!(decoded, sample);

    // 3. Verify Iceberg output Arrow schema contract (exact 6 columns + PARQUET:field_id).
    let arrow_schema = IcebergSink::arrow_schema();
    let expected_columns = [
        ("event_id", "1"),
        ("user_id", "2"),
        ("movie_id", "3"),
        ("rating", "4"),
        ("is_approved", "5"),
        ("rating_timestamp", "6"),
    ];
    assert_eq!(arrow_schema.fields().len(), expected_columns.len());
    for (idx, (name, field_id)) in expected_columns.iter().enumerate() {
        let field = arrow_schema.field(idx);
        assert_eq!(field.name(), name, "Column {idx} name mismatch");
        assert_eq!(
            field.metadata().get("PARQUET:field_id").map(String::as_str),
            Some(*field_id),
            "Column {name} PARQUET:field_id mismatch"
        );
    }

    println!(
        "PASS: Schema '{candidate_path}' is BACKWARD-compatible with '{baseline_path}', \
         Confluent wire-format round-trip succeeded ({} bytes), and Iceberg output schema matches Spark contract.",
        wire_bytes.len()
    );
}
