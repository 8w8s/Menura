//! Menura relay: stock WISP 2.1 plus negotiated Menura extensions.

use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;

pub mod session;
pub mod stream;

fn parse_key(text: &str) -> Option<[u8; 32]> {
    let text = text.trim();
    if text.len() != 64 {
        return None;
    }
    let mut key = [0u8; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(text.get(index * 2..index * 2 + 2)?, 16).ok()?;
    }
    Some(key)
}

#[derive(Clone, Debug)]
pub struct Config {
    pub listen: String,
    pub username: String,
    pub password: Option<String>,
    pub client_key: Option<[u8; 32]>,
    pub motd: String,
    pub buffer_packets: u32,
    pub window_bytes: u32,
    pub batch_ms: u64,
    pub max_streams: usize,
    pub resume_ttl: Duration,
    pub menura: bool,
}

impl Config {
    pub fn from_env() -> Self {
        let get = |key: &str| std::env::var(key).ok().filter(|value| !value.is_empty());
        Self {
            listen: get("MENURA_LISTEN").unwrap_or_else(|| "127.0.0.1:8080".to_owned()),
            username: get("MENURA_USERNAME").unwrap_or_else(|| "menura".to_owned()),
            password: get("MENURA_PASSWORD"),
            client_key: get("MENURA_CLIENT_KEY").and_then(|value| parse_key(&value)),
            motd: get("MENURA_MOTD").unwrap_or_else(|| "menura relay".to_owned()),
            buffer_packets: get("MENURA_BUFFER_PACKETS")
                .and_then(|value| value.parse().ok())
                .unwrap_or(64),
            window_bytes: get("MENURA_WINDOW_BYTES")
                .and_then(|value| value.parse().ok())
                .unwrap_or(256 * 1024),
            batch_ms: get("MENURA_BATCH_MS")
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
            max_streams: get("MENURA_MAX_STREAMS")
                .and_then(|value| value.parse().ok())
                .unwrap_or(256),
            resume_ttl: Duration::from_secs(
                get("MENURA_RESUME_TTL_SECS")
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(30),
            ),
            menura: get("MENURA_DISABLE_EXTENSIONS").is_none(),
        }
    }

    pub fn test_default() -> Self {
        Self {
            listen: "127.0.0.1:0".to_owned(),
            username: "menura".to_owned(),
            password: Some("secret".to_owned()),
            client_key: None,
            motd: "menura test relay".to_owned(),
            buffer_packets: 64,
            window_bytes: 64 * 1024,
            batch_ms: 0,
            max_streams: 16,
            resume_ttl: Duration::from_secs(10),
            menura: true,
        }
    }
}

pub async fn run(listener: TcpListener, config: Config) -> std::io::Result<()> {
    let registry = Arc::new(session::Registry::default());
    loop {
        let (socket, peer) = listener.accept().await?;
        let config = config.clone();
        let registry = registry.clone();
        tokio::spawn(async move {
            if let Err(error) = session::serve(socket, config, registry).await {
                eprintln!("session {peer} ended: {error}");
            }
        });
    }
}
