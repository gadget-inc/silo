use clap::Parser;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info};

use silo::coordination::{Coordinator, create_coordinator};
use silo::factory::ShardFactory;
use silo::gubernator::{GubernatorClient, NullGubernatorClient, RateLimitClient};
use silo::metrics::{self, Metrics};
use silo::server::run_server;
use silo::settings::{self, CoordinationBackend};
use silo::webui::run_webui;
use tokio::net::TcpListener;

#[derive(Parser, Debug)]
#[clap(author = "Harry Brundage", version, about)]
/// Application CLI arguments
struct Args {
    /// whether to be verbose
    #[arg(short = 'v', global = true)]
    verbose: bool,

    /// path to a TOML config file
    #[arg(short = 'c', long = "config", global = true)]
    config: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    // Load configuration first (before tracing, so we can configure log format)
    let cfg = match settings::AppConfig::load(args.config.as_deref()) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("Config error: {}", e);
            std::process::exit(1);
        }
    };

    // Initialize tracing with configured log format
    silo::trace::init(cfg.logging.format)?;

    // Initialize metrics if enabled
    let metrics: Option<Metrics> = if cfg.metrics.enabled {
        match metrics::init() {
            Ok(m) => Some(m),
            Err(e) => {
                error!(error = %e, "failed to initialize metrics, continuing without metrics");
                None
            }
        }
    } else {
        None
    };

    // Create rate limiter based on configuration
    let rate_limiter: Arc<dyn RateLimitClient> = if let Some(guber_cfg) = cfg.gubernator.to_config()
    {
        let client = GubernatorClient::new(guber_cfg);
        client.connect().await?;
        client
    } else {
        NullGubernatorClient::new()
    };

    // Create factory first - coordinator will own a reference and manage shard lifecycle
    let factory = Arc::new(ShardFactory::new(
        cfg.database.clone(),
        rate_limiter,
        metrics.clone(),
    ));

    // Initialize coordination - coordinator will open/close shards as ownership changes
    let node_id = cfg
        .coordination
        .node_id
        .clone()
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    // Use advertised_grpc_addr if set, otherwise fall back to the bind address.
    // This allows separating the bind address (e.g., 0.0.0.0:7450) from the
    // address other nodes should use to connect (e.g., pod-ip:7450).
    let advertised_grpc_addr = cfg
        .coordination
        .advertised_grpc_addr
        .as_ref()
        .unwrap_or(&cfg.server.grpc_addr);
    let coord_result = create_coordinator(
        &cfg.coordination,
        &node_id,
        advertised_grpc_addr,
        cfg.coordination.initial_shard_count,
        factory.clone(),
    )
    .await;

    let (coordinator, _coord_handle): (Arc<dyn Coordinator>, Option<tokio::task::JoinHandle<()>>) =
        match coord_result {
            Ok((coord, handle)) => {
                match cfg.coordination.backend {
                    CoordinationBackend::None => {
                        tracing::info!("coordination: none (single-node mode)");
                    }
                    CoordinationBackend::Etcd => {
                        tracing::info!(endpoints = ?cfg.coordination.etcd_endpoints, "coordination: connected to etcd");
                    }
                    CoordinationBackend::K8s => {
                        tracing::info!(namespace = ?cfg.coordination.k8s_namespace, "coordination: connected to kubernetes");
                    }
                }
                (coord, handle)
            }
            Err(e) => {
                return Err(anyhow::anyhow!("coordination: {}", e));
            }
        };

    // Re-hydrate the paused-shards cache from any persisted split records
    // left behind by a previous incarnation. This ensures is_shard_paused
    // correctly rejects traffic to shards that were mid-split before the
    // process restarted. The split records themselves are NOT cleaned up —
    // an operator must decide whether to abandon them (e.g. via siloctl or
    // recover_stale_splits).
    {
        let splitter = silo::coordination::ShardSplitter::new(coordinator.clone());
        splitter.rehydrate_paused_shards().await.map_err(|e| {
            anyhow::anyhow!(
                "failed to re-hydrate paused shards from split records: {}",
                e
            )
        })?;
    }

    // Start gRPC server and scheduled reaper together
    let addr: SocketAddr = cfg.server.grpc_addr.parse()?;
    let (shutdown_tx, shutdown_rx) = tokio::sync::broadcast::channel::<()>(1);

    // Bind first so we can fail fast if the port is unavailable
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(err) => {
            error!(addr = %addr, error = %err, "failed to bind gRPC listener");
            return Err(anyhow::anyhow!(err));
        }
    };

    let server = tokio::spawn(run_server(
        listener,
        factory.clone(),
        coordinator.clone(),
        cfg.clone(),
        metrics.clone(),
        shutdown_rx,
    ));

    // Start WebUI server if enabled
    let webui_handle = if cfg.webui.enabled {
        let webui_addr: SocketAddr = cfg.webui.addr.parse()?;
        let webui_shutdown = shutdown_tx.subscribe();
        let webui_factory = factory.clone();
        let webui_cfg = cfg.clone();
        let webui_coordinator = coordinator.clone();
        Some(tokio::spawn(async move {
            if let Err(e) = run_webui(
                webui_addr,
                webui_factory,
                webui_coordinator,
                webui_cfg,
                webui_shutdown,
            )
            .await
            {
                error!(error = %e, "WebUI server error");
            }
        }))
    } else {
        None
    };

    // Start metrics server if enabled
    let metrics_handle = if let Some(ref m) = metrics {
        let metrics_addr: SocketAddr = cfg.metrics.addr.parse()?;
        let metrics_shutdown = shutdown_tx.subscribe();
        let metrics_for_server = m.clone();
        let metrics_factory = factory.clone();
        Some(tokio::spawn(async move {
            if let Err(e) = metrics::run_metrics_server(
                metrics_addr,
                metrics_for_server,
                metrics_factory,
                metrics_shutdown,
            )
            .await
            {
                error!(error = %e, "metrics server error");
            }
        }))
    } else {
        None
    };

    // Periodic tokio runtime metrics scrape: surfaces per-worker busy time,
    // queue depths, and mean poll time so we can spot starvation.
    let tokio_metrics_handle = metrics.as_ref().map(|m| {
        let runtime_metrics = m.tokio_runtime.clone();
        let shutdown = shutdown_tx.subscribe();
        tokio::spawn(silo::tokio_runtime_metrics::run_scraper(
            runtime_metrics,
            Duration::from_secs(1),
            shutdown,
        ))
    });

    // Periodic placement sample: owned-shard count, per-ring unassigned count,
    // and a warn/info line when a shard is stranded / recovers.
    let placement_metrics_handle = metrics.as_ref().map(|m| {
        let shutdown = shutdown_tx.subscribe();
        tokio::spawn(silo::placement_metrics::run_sampler(
            coordinator.clone(),
            m.clone(),
            shutdown,
        ))
    });

    // Periodic jemalloc stats scrape: lets us distinguish purgeable retained
    // pages from genuinely live allocations vs non-jemalloc mmaps.
    #[cfg(unix)]
    let _jemalloc_metrics_handle = metrics.as_ref().map(|m| {
        let jm = m.jemalloc.clone();
        let shutdown = shutdown_tx.subscribe();
        tokio::spawn(silo::jemalloc_metrics::run_scraper(
            jm,
            Duration::from_secs(1),
            shutdown,
        ))
    });

    // Log server startup with all enabled endpoints
    let webui_addr_str = if cfg.webui.enabled {
        Some(cfg.webui.addr.as_str())
    } else {
        None
    };
    let metrics_addr_str = if cfg.metrics.enabled {
        Some(cfg.metrics.addr.as_str())
    } else {
        None
    };
    info!(
        grpc = %addr,
        webui = webui_addr_str,
        metrics = metrics_addr_str,
        "server started"
    );

    // Wait for shutdown signal (SIGINT or SIGTERM)
    let shutdown_signal = async {
        let ctrl_c = tokio::signal::ctrl_c();

        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let mut sigterm =
                signal(SignalKind::terminate()).expect("failed to register SIGTERM handler");
            tokio::select! {
                _ = ctrl_c => info!("received SIGINT, shutting down"),
                _ = sigterm.recv() => info!("received SIGTERM, shutting down"),
            }
        }

        #[cfg(not(unix))]
        {
            ctrl_c.await.ok();
            info!("received SIGINT, shutting down");
        }
    };

    shutdown_signal.await;
    let _ = shutdown_tx.send(());

    // Drain the gRPC server: tonic's serve_with_incoming_shutdown sends HTTP/2
    // GOAWAY to all connections and waits for in-flight RPCs to complete. Since
    // all silo RPCs are quick unary operations, this should finish in < 1 second.
    //
    // However, tonic has no built-in drain timeout (hyperium/tonic#1820). If
    // clients don't close connections after GOAWAY (e.g., keepalive issues,
    // client bugs), the drain blocks indefinitely. The timeout is a safety net
    // for these pathological cases.
    const SERVER_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
    if tokio::time::timeout(SERVER_DRAIN_TIMEOUT, server)
        .await
        .is_err()
    {
        error!(
            timeout_secs = SERVER_DRAIN_TIMEOUT.as_secs(),
            "gRPC server drain timed out, proceeding with shutdown"
        );
    }

    if let Some(handle) = webui_handle {
        let _ = handle.await;
    }
    if let Some(handle) = metrics_handle {
        let _ = handle.await;
    }
    if let Some(handle) = tokio_metrics_handle {
        let _ = handle.await;
    }
    if let Some(handle) = placement_metrics_handle {
        let _ = handle.await;
    }

    // Gracefully shutdown the coordinator, releasing all shard leases.
    // This must happen before factory.close_all() because the coordinator's shutdown
    // closes each shard and then releases its lease (important for permanent leases
    // which persist across crashes and would otherwise block reacquisition).
    if let Err(e) = coordinator.shutdown().await {
        error!(error = %e, "failed to shutdown coordinator");
    }

    // Close any remaining shards not handled by the coordinator shutdown
    if let Err(e) = factory.close_all().await {
        error!(error = %e, "failed to close some shards during shutdown");
    }

    // Ensure all spans are flushed before process exit
    silo::trace::shutdown();
    Ok(())
}
