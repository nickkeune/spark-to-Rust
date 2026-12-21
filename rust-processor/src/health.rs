use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{watch, Semaphore};
use tracing::{info, warn};

const MAX_CONCURRENT_HEALTH_CONNECTIONS: usize = 64;
const HEALTH_IO_TIMEOUT: Duration = Duration::from_secs(5);

/// Shared liveness, readiness, and Prometheus counter state for K8s probes and observability.
#[derive(Debug, Default)]
pub struct HealthState {
    alive: AtomicBool,
    ready: AtomicBool,
    pub messages_consumed_total: AtomicU64,
    pub duplicates_dropped_total: AtomicU64,
    pub batches_committed_total: AtomicU64,
    pub records_inserted_total: AtomicU64,
    pub records_updated_total: AtomicU64,
    pub decode_errors_total: AtomicU64,
    pub sink_errors_total: AtomicU64,
}

impl HealthState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            alive: AtomicBool::new(true),
            ready: AtomicBool::new(false),
            ..Self::default()
        })
    }

    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::SeqCst);
    }

    pub fn set_alive(&self, alive: bool) {
        self.alive.store(alive, Ordering::SeqCst);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }

    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    pub fn render_prometheus_metrics(&self) -> String {
        format!(
            concat!(
                "# TYPE movie_ratings_messages_consumed_total counter\n",
                "movie_ratings_messages_consumed_total {}\n",
                "# TYPE movie_ratings_duplicates_dropped_total counter\n",
                "movie_ratings_duplicates_dropped_total {}\n",
                "# TYPE movie_ratings_batches_committed_total counter\n",
                "movie_ratings_batches_committed_total {}\n",
                "# TYPE movie_ratings_records_inserted_total counter\n",
                "movie_ratings_records_inserted_total {}\n",
                "# TYPE movie_ratings_records_updated_total counter\n",
                "movie_ratings_records_updated_total {}\n",
                "# TYPE movie_ratings_decode_errors_total counter\n",
                "movie_ratings_decode_errors_total {}\n",
                "# TYPE movie_ratings_sink_errors_total counter\n",
                "movie_ratings_sink_errors_total {}\n",
                "# TYPE movie_ratings_ready gauge\n",
                "movie_ratings_ready {}\n"
            ),
            self.messages_consumed_total.load(Ordering::Relaxed),
            self.duplicates_dropped_total.load(Ordering::Relaxed),
            self.batches_committed_total.load(Ordering::Relaxed),
            self.records_inserted_total.load(Ordering::Relaxed),
            self.records_updated_total.load(Ordering::Relaxed),
            self.decode_errors_total.load(Ordering::Relaxed),
            self.sink_errors_total.load(Ordering::Relaxed),
            if self.is_ready() { 1 } else { 0 },
        )
    }
}

/// Runs a minimal HTTP/1.1 health & metrics server exposing `/healthz`, `/readyz`, and `/metrics`.
pub async fn serve_health(
    bind_addr: String,
    state: Arc<HealthState>,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&bind_addr).await?;
    let conn_limit = Arc::new(Semaphore::new(MAX_CONCURRENT_HEALTH_CONNECTIONS));
    info!(addr = %bind_addr, "Health/metrics HTTP server listening");

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    info!("Health/metrics HTTP server shutting down");
                    break;
                }
            }
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((mut stream, _peer)) => {
                        let permit = match Arc::clone(&conn_limit).try_acquire_owned() {
                            Ok(permit) => permit,
                            Err(_) => {
                                warn!("Rejecting health probe connection: max concurrent connections reached");
                                drop(stream);
                                continue;
                            }
                        };
                        let state = Arc::clone(&state);
                        tokio::spawn(async move {
                            let _permit = permit;
                            let mut buf = [0u8; 1024];
                            let n = match tokio::time::timeout(HEALTH_IO_TIMEOUT, stream.read(&mut buf)).await {
                                Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return,
                                Ok(Ok(n)) => n,
                            };
                            let req = String::from_utf8_lossy(&buf[..n]);
                            let path = req
                                .lines()
                                .next()
                                .and_then(|line| line.split_whitespace().nth(1))
                                .unwrap_or("/");

                            let (status, content_type, body) = match path {
                                "/healthz" => {
                                    if state.is_alive() {
                                        ("200 OK", "application/json", "{\"status\":\"alive\"}\n".to_string())
                                    } else {
                                        ("503 Service Unavailable", "application/json", "{\"status\":\"unhealthy\"}\n".to_string())
                                    }
                                }
                                "/readyz" => {
                                    if state.is_ready() {
                                        ("200 OK", "application/json", "{\"status\":\"ready\"}\n".to_string())
                                    } else {
                                        ("503 Service Unavailable", "application/json", "{\"status\":\"not_ready\"}\n".to_string())
                                    }
                                }
                                "/metrics" => (
                                    "200 OK",
                                    "text/plain; version=0.0.4",
                                    state.render_prometheus_metrics(),
                                ),
                                _ => ("404 Not Found", "text/plain", "not found\n".to_string()),
                            };

                            let response = format!(
                                "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            let _ = tokio::time::timeout(
                                HEALTH_IO_TIMEOUT,
                                stream.write_all(response.as_bytes()),
                            )
                            .await;
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "Failed to accept health probe connection");
                    }
                }
            }
        }
    }

    Ok(())
}
