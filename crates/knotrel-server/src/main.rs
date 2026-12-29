//! Standalone in-memory Knotrel HTTP server.

use std::error::Error;
use tracing_subscriber::EnvFilter;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    // `knotrel-server cluster ...` runs an operator command of control-plane
    // layout 2 (#409) and exits before anything of the server exists: no
    // configuration is read, no log is set up, no listener is bound and no
    // multi-threaded runtime is started. Any other invocation starts the
    // server, configured by the environment only, exactly as before.
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("cluster") {
        operator_command(&args[1..]);
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(serve())
}

/// The server: what `knotrel-server` does without the `cluster` command.
async fn serve() -> Result<(), Box<dyn Error + Send + Sync>> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let json_format = std::env::var("LOG_FORMAT")
        .map(|v| v.eq_ignore_ascii_case("json"))
        .unwrap_or(false);
    if json_format {
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .try_init()?;
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .try_init()?;
    }
    let config = knotrel_server::ServerConfig::from_env()?;
    config.verify_etcd_cluster().await?;
    let address = config.address();
    let engine = config.engine();
    let max_pending_jobs = config.max_pending_jobs();
    let graph_limits = config.graph_limits();
    let exposed = config.is_exposed();
    let lifecycle = knotrel_server::Lifecycle::new();
    let app = knotrel_server::router_with_lifecycle(config.clone(), lifecycle.clone());
    // Installed before binding so a signal during startup is never fatal-by-default.
    let signals = Signals::install()?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    let (stop_sender, stop_receiver) = tokio::sync::oneshot::channel();
    tokio::spawn(forward_signals(signals, stop_sender));
    if exposed && config.tls() {
        tracing::warn!(
            "listening on a non-loopback address with TLS, which does not identify clients: \
             every client that can connect can read and change the graphs"
        );
    } else if exposed {
        tracing::warn!(
            "listening on a non-loopback address; v0.1.0 has no authentication, \
             authorization or TLS and is unsupported for untrusted clients"
        );
    }
    tracing::info!(
        address = %listener.local_addr()?, tls = config.tls(), engine = engine.as_str(),
        experimental = engine.is_experimental(), max_pending_jobs,
        max_nodes = ?graph_limits.max_nodes, max_edges = ?graph_limits.max_edges,
        max_connections = config.max_connections(),
        header_read_timeout_ms = config.header_read_timeout().as_millis(),
        request_timeout_ms = config.request_timeout().as_millis(),
        shutdown_timeout_ms = config.shutdown_timeout().as_millis(),
        metrics_enabled = config.metrics_enabled(),
        topology_lifecycle = config.topology_lifecycle(),
        "Knotrel listening; graph state is in memory"
    );
    let outcome = knotrel_server::serve(listener, app, &config, &lifecycle, async {
        // A dropped sender means signal handling is gone; keep serving.
        if stop_receiver.await.is_err() {
            std::future::pending::<()>().await;
        }
    })
    .await;
    match outcome {
        knotrel_server::ShutdownOutcome::Drained => {
            tracing::info!("shutdown complete");
            Ok(())
        }
        knotrel_server::ShutdownOutcome::DeadlineExceeded { abandoned } => {
            tracing::error!(abandoned, "shutdown deadline exceeded; exiting");
            // Worker threads may still be running a graph job; do not wait for them.
            std::process::exit(EXIT_DEADLINE_EXCEEDED);
        }
    }
}

/// Runs `knotrel-server cluster <args>` on a single-threaded runtime and
/// exits: status 0 when it succeeded, otherwise the reason on standard
/// error and the command's own status (1 refused, 2 wrong command line, 3
/// not decided: run it again).
fn operator_command(args: &[String]) -> ! {
    let env = |name: &str| std::env::var(name).ok();
    let mut out = std::io::stdout();
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("knotrel-server cluster: cannot start: {error}");
            std::process::exit(1);
        }
    };
    match runtime.block_on(knotrel_cluster::run_operator_command(args, &env, &mut out)) {
        Ok(()) => std::process::exit(0),
        Err(error) => {
            eprintln!("knotrel-server cluster: {error}");
            std::process::exit(i32::from(error.exit_code()));
        }
    }
}

/// Exit status when the drain deadline passes with connections still open.
const EXIT_DEADLINE_EXCEEDED: i32 = 2;
/// Exit status when a second signal forces an immediate stop (128 + SIGINT).
const EXIT_FORCED: i32 = 130;

/// Reports the first SIGINT/SIGTERM through `stop`; a second one exits at once.
async fn forward_signals(mut signals: Signals, stop: tokio::sync::oneshot::Sender<()>) {
    signals.next().await;
    tracing::info!("shutdown requested");
    // The receiver only disappears once serving has ended.
    let _ = stop.send(());
    signals.next().await;
    tracing::warn!("second shutdown signal; exiting immediately");
    std::process::exit(EXIT_FORCED);
}

#[cfg(unix)]
struct Signals {
    interrupt: tokio::signal::unix::Signal,
    terminate: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl Signals {
    fn install() -> std::io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    async fn next(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {},
            _ = self.terminate.recv() => {},
        }
    }
}

#[cfg(not(unix))]
struct Signals;

#[cfg(not(unix))]
impl Signals {
    fn install() -> std::io::Result<Self> {
        Ok(Self)
    }

    async fn next(&mut self) {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
