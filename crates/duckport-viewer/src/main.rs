//! duckport-viewer — read-only web viewer for duckport.
//!
//! Serves a small single-page app and a JSON API on `DUCKPORT_VIEWER_LISTEN`
//! (default `0.0.0.0:8816`). Every query goes to duckport-server over Flight
//! (`duckport.query`, read-only) on the address derived from `DUCKPORT_LISTEN_ADDR`.
//! Optional HTTP Basic password: `DUCKPORT_VIEWER_PASSWORD`.
//!
//! Unlike duckport-server, `--version` and `--help` are safe: they print and exit.

mod app;
mod catalog;
mod config;
mod convert;
mod flight;
mod sql;

use anyhow::{Context, Result};
use tracing::info;
use tracing_subscriber::EnvFilter;

const USAGE: &str = "duckport-viewer: read-only web viewer for duckport

Usage: duckport-viewer [--version | --help]

Configuration comes from the environment (normally /opt/duckport/server.env):
  DUCKPORT_LISTEN_ADDR      duckport-server address (a wildcard host means loopback)
  DUCKPORT_VIEWER_LISTEN    where the viewer listens (default 0.0.0.0:8816)
  DUCKPORT_VIEWER_PASSWORD  HTTP Basic password, any user name (default: none)
  DUCKPORT_VIEWER_STATIC_DIR  serve the page files from this directory (front-end work)";

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None => {}
        Some("--version" | "-V") => {
            println!("duckport-viewer {}", app::VERSION);
            return Ok(());
        }
        Some("--help" | "-h") => {
            println!("{USAGE}");
            return Ok(());
        }
        Some(other) => {
            eprintln!("unknown argument: {other}\n\n{USAGE}");
            std::process::exit(2);
        }
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_env("DUCKPORT_VIEWER_LOG").unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cfg = config::Config::from_env()?;
    let listener = tokio::net::TcpListener::bind(cfg.listen)
        .await
        .with_context(|| format!("bind {}", cfg.listen))?;
    info!(
        version = app::VERSION,
        listen = %cfg.listen,
        server = %cfg.flight_uri,
        password = cfg.password.is_some(),
        "duckport-viewer starting"
    );
    if let Some(dir) = &cfg.static_dir {
        tracing::warn!(dir = %dir.display(), "serving page files from disk (DUCKPORT_VIEWER_STATIC_DIR), not the built-in copies");
    }
    let state = app::AppState::new(cfg)?;
    axum::serve(listener, app::router(state))
        .with_graceful_shutdown(shutdown())
        .await?;
    info!("duckport-viewer stopped");
    Ok(())
}

async fn shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
}
