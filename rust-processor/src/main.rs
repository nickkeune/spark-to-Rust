use std::fs;
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::watch;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use movie_ratings_processor::config::ProcessorConfig;
use movie_ratings_processor::health::{serve_health, HealthState};
use movie_ratings_processor::iceberg_sink::IcebergSink;
use movie_ratings_processor::processor::run_processor;
use movie_ratings_processor::schema::ConfluentAvroCodec;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .json()
        .init();

    let config = ProcessorConfig::load()?;
    let schema_json = fs::read_to_string(&config.avro_schema_path).with_context(|| {
        format!(
            "Failed to read Avro schema from {:?}",
            config.avro_schema_path
        )
    })?;

    let registry_url = if config.use_schema_registry {
        Some(config.schema_registry_url.clone())
    } else {
        None
    };

    let codec = ConfluentAvroCodec::new(&schema_json, registry_url)?;
    let sink = IcebergSink::new(&config.iceberg_warehouse_path, &config.iceberg_table_name)?;
    let health = HealthState::new();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Spawn OS signal handler (SIGTERM + SIGINT) for Kubernetes graceful shutdown.
    let signal_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!("OS termination signal received; initiating graceful drain");
        let _ = signal_tx.send(true);
    });

    // Spawn HTTP health/readiness/metrics probe server.
    let health_handle = tokio::spawn(serve_health(
        config.health_bind_addr.clone(),
        Arc::clone(&health),
        shutdown_rx.clone(),
    ));

    let processor_result = run_processor(config, codec, sink, health, shutdown_rx).await;

    // Ensure health server stops after processor finishes draining.
    let _ = shutdown_tx.send(true);
    let _ = health_handle.await;

    if let Err(ref e) = processor_result {
        error!(error = %e, "Processor exited with error");
    }
    processor_result
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed to register SIGTERM handler");
        let mut sigint =
            signal(SignalKind::interrupt()).expect("failed to register SIGINT handler");
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = sigint.recv() => {}
        }
    }

    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
