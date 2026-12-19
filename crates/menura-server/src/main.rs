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
    if config.password.is_none() && config.client_keys.is_empty() {
        eprintln!("menura-server has no credentials configured");
    }
    if config.client_keys.len() > 1 {
        println!("menura-server client keys: {}", config.client_keys.len());
    }
    if !config.tokens.is_empty() {
        println!("menura-server tokens: {}", config.tokens.names());
    }
    if let Some(fairness) = &config.fairness {
        println!("menura-server rate limit {}", fairness.describe());
    }
    if config.udp_ports.is_empty() {
        println!("menura-server udp disabled");
    } else {
        let ports: Vec<String> = config.udp_ports.iter().map(u16::to_string).collect();
        println!("menura-server udp ports {}", ports.join(","));
    }
    if let Some(turn_cfg) = &config.turn {
        println!("menura-server turn udp relay on {}", turn_cfg.listen);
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
