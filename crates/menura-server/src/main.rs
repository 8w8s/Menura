//! Menura relay entry point.

use std::sync::Arc;

use menura_server::metrics::Stats;
use menura_server::session::Registry;
use menura_server::Config;
use tokio::net::TcpListener;
use tokio::sync::watch;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = Config::from_env()
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    let listener = TcpListener::bind(&config.listen).await?;
    println!("menura-server listening on {}", listener.local_addr()?);
    if let Some(addr) = &config.metrics {
        println!("menura-server metrics on {addr}");
    }
    if config.password.is_none() && config.client_key.is_none() {
        eprintln!("menura-server has no credentials configured");
    }
    let registry = Arc::new(Registry::default());
    let stats = Arc::new(Stats::new());
    let (stop, stopped) = watch::channel(false);
    tokio::spawn(async move {
        wait_for_shutdown().await;
        eprintln!("menura-server draining, no new connections");
        let _ = stop.send(true);
    });
    menura_server::run_with(listener, config, registry, stats, stopped).await
}

/// Ctrl-C, and SIGTERM on unix because that is what a container runtime sends.
async fn wait_for_shutdown() {
    #[cfg(unix)]
    {
        let Ok(mut terminate) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        else {
            let _ = tokio::signal::ctrl_c().await;
            return;
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
