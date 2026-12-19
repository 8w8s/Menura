//! Menura relay: stock WISP 2.1 plus negotiated Menura extensions.

use std::sync::Arc;
use std::time::Duration;

use menura_core::Policy;

use crate::fairness::Fairness;
use crate::hints::Hints;
use crate::tokens::Tokens;
use tokio::net::TcpListener;
use tokio::sync::watch;

pub mod fairness;
pub mod hints;
pub mod metrics;
pub mod session;
pub mod stream;
pub mod tokens;
pub mod turn;
pub mod udp;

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

/// Reads the configured public keys.
///
/// An operator who set `MENURA_CLIENT_KEY` expects key auth, so a typo has to
/// stop the relay instead of quietly leaving it without auth.
fn client_keys_from(value: Option<&str>) -> Result<Vec<[u8; 32]>, String> {
    let Some(text) = value else {
        return Ok(Vec::new());
    };
    let mut keys: Vec<[u8; 32]> = Vec::new();
    for entry in text
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        let key = parse_key(entry)
            .ok_or_else(|| format!("MENURA_CLIENT_KEY must be 64 hex characters, got {entry:?}"))?;
        if !keys.contains(&key) {
            keys.push(key);
        }
    }
    Ok(keys)
}

/// UDP ports a stream may reach, from a comma separated list.
fn ports_from(text: &str) -> Vec<u16> {
    text.split(',')
        .filter_map(|entry| entry.trim().parse::<u16>().ok())
        .collect()
}

/// Normalises the optional path a websocket upgrade has to arrive on.
///
/// Engine clients cannot send auth metadata, so the path is the one credential a
/// browser can carry: hand out the whole URL and refuse everything else.
pub fn path_from(value: Option<&str>) -> Option<String> {
    let text = value?.trim();
    if text.is_empty() || text == "/" {
        return None;
    }
    let text = text.trim_end_matches('/');
    Some(if text.starts_with('/') {
        text.to_owned()
    } else {
        format!("/{text}")
    })
}

#[derive(Clone, Debug)]
pub struct Config {
    pub listen: String,
    pub username: String,
    pub password: Option<String>,
    pub client_keys: Vec<[u8; 32]>,
    /// Named bearer tokens. Empty means the path secret is the only credential.
    pub tokens: Arc<Tokens>,
    /// Per address handshake fairness. Off when unset.
    pub fairness: Option<Arc<Fairness>>,
    /// Key the bucket on the last X-Forwarded-For hop instead of the socket.
    pub trust_proxy: bool,
    /// Warm pool for hinted hosts. Off when unset.
    pub hints: Option<Arc<Hints>>,
    /// UDP ports a stream may reach. Empty disables UDP entirely.
    pub udp_ports: Vec<u16>,
    /// How long a UDP stream may stay silent before it is dropped.
    pub udp_idle: Duration,
    pub motd: String,
    pub buffer_packets: u32,
    pub window_bytes: u32,
    pub max_streams: usize,
    pub resume_ttl: Duration,
    pub menura: bool,
    /// Where an upstream connection is allowed to go. Public unicast by default.
    pub egress: Policy,
    /// Metrics listener. Off when empty.
    pub metrics: Option<String>,
    /// How long a client may sit around without finishing the handshake.
    pub handshake_timeout: Duration,
    /// Largest websocket message accepted from a client.
    pub max_frame_bytes: usize,
    /// When set, a websocket upgrade must arrive on exactly this path.
    pub path: Option<String>,
    /// Concurrent sessions the relay will hold open.
    pub max_connections: u64,
    /// Optional RFC 5766 TURN UDP relay for WebRTC (`MENURA_TURN_LISTEN`).
    pub turn: Option<turn::TurnConfig>,
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let get = |key: &str| std::env::var(key).ok().filter(|value| !value.is_empty());
        let egress = if get("MENURA_EGRESS_OPEN").is_some() {
            Policy::allow_all()
        } else {
            Policy::parse(get("MENURA_EGRESS_ALLOW").as_deref().unwrap_or_default())?
        };
        Ok(Self {
            listen: get("MENURA_LISTEN").unwrap_or_else(|| "127.0.0.1:8080".to_owned()),
            username: get("MENURA_USERNAME").unwrap_or_else(|| "menura".to_owned()),
            password: get("MENURA_PASSWORD"),
            client_keys: client_keys_from(
                get("MENURA_CLIENT_KEY")
                    .or_else(|| get("MENURA_CLIENT_KEYS"))
                    .as_deref(),
            )?,
            tokens: Arc::new(Tokens::parse(get("MENURA_TOKENS").as_deref())?),
            fairness: get("MENURA_RATE_LIMIT")
                .map(|text| Fairness::parse(&text).map(Arc::new))
                .transpose()?,
            trust_proxy: get("MENURA_TRUST_PROXY").is_some(),
            hints: get("MENURA_DISABLE_HINTS")
                .is_none()
                .then(|| Arc::new(Hints::new())),
            udp_ports: ports_from(get("MENURA_UDP_PORTS").as_deref().unwrap_or("53,443")),
            udp_idle: Duration::from_secs(
                get("MENURA_UDP_IDLE_SECS")
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(60),
            ),
            motd: get("MENURA_MOTD").unwrap_or_else(|| "menura relay".to_owned()),
            buffer_packets: get("MENURA_BUFFER_PACKETS")
                .and_then(|value| value.parse().ok())
                .unwrap_or(64),
            window_bytes: get("MENURA_WINDOW_BYTES")
                .and_then(|value| value.parse().ok())
                .unwrap_or(256 * 1024),
            max_streams: get("MENURA_MAX_STREAMS")
                .and_then(|value| value.parse().ok())
                .unwrap_or(256),
            resume_ttl: Duration::from_secs(
                get("MENURA_RESUME_TTL_SECS")
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(30),
            ),
            menura: get("MENURA_DISABLE_EXTENSIONS").is_none(),
            egress: egress.clone(),
            metrics: get("MENURA_METRICS_ADDR"),
            handshake_timeout: Duration::from_secs(
                get("MENURA_HANDSHAKE_TIMEOUT_SECS")
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(10),
            ),
            max_frame_bytes: get("MENURA_MAX_FRAME_BYTES")
                .and_then(|value| value.parse().ok())
                .unwrap_or(8 * 1024 * 1024),
            path: path_from(get("MENURA_PATH").as_deref()),
            max_connections: get("MENURA_MAX_CONNECTIONS")
                .and_then(|value| value.parse().ok())
                .unwrap_or(512),
            turn: match get("MENURA_TURN_LISTEN") {
                Some(listen) => {
                    let relay_ip = match get("MENURA_TURN_RELAY_IP") {
                        Some(raw) => Some(raw.parse::<std::net::IpAddr>().map_err(|e| {
                            format!("MENURA_TURN_RELAY_IP invalid IP {raw:?}: {e}")
                        })?),
                        None => None,
                    };
                    Some(turn::TurnConfig {
                        listen,
                        relay_ip,
                        realm: get("MENURA_TURN_REALM").unwrap_or_else(|| "menura".to_owned()),
                        username: get("MENURA_TURN_USERNAME")
                            .or_else(|| get("MENURA_USERNAME"))
                            .unwrap_or_else(|| "menura".to_owned()),
                        password: get("MENURA_TURN_PASSWORD").or_else(|| get("MENURA_PASSWORD")),
                        egress: egress.clone(),
                    })
                }
                None => None,
            },
        })
    }

    pub fn test_default() -> Self {
        Self {
            listen: "127.0.0.1:0".to_owned(),
            username: "menura".to_owned(),
            password: Some("secret".to_owned()),
            client_keys: Vec::new(),
            tokens: Arc::new(Tokens::default()),
            fairness: None,
            trust_proxy: false,
            hints: None,
            udp_ports: vec![53, 443],
            udp_idle: Duration::from_secs(5),
            motd: "menura test relay".to_owned(),
            buffer_packets: 64,
            window_bytes: 64 * 1024,
            max_streams: 16,
            resume_ttl: Duration::from_secs(10),
            menura: true,
            // A test relay talks to a loopback echo, so loopback is the one
            // range it is allowed to reach.
            egress: Policy::parse("127.0.0.1/32,::1/128").expect("loopback allowlist"),
            metrics: None,
            handshake_timeout: Duration::from_secs(10),
            max_frame_bytes: 8 * 1024 * 1024,
            path: None,
            max_connections: 512,
            turn: None,
        }
    }
}

pub async fn run(listener: TcpListener, config: Config) -> std::io::Result<()> {
    let registry = Arc::new(session::Registry::default());
    let stats = Arc::new(metrics::Stats::new());
    let (_stop, stop) = watch::channel(false);
    run_with(listener, config, registry, stats, stop).await
}

/// The accept loop with its dependencies handed in, so a test, a benchmark or a
/// supervisor can own the registry, the counters and the stop switch.
///
/// On a stop signal the relay stops accepting, tells every live connection to
/// finish what is in flight, and waits up to five seconds for them to leave.
/// That is a drain, not a handover: an upstream socket cannot outlive the
/// process that owns it, so a stream that is mid transfer still ends here.
pub async fn run_with(
    listener: TcpListener,
    config: Config,
    registry: Arc<session::Registry>,
    stats: Arc<metrics::Stats>,
    mut stop: watch::Receiver<bool>,
) -> std::io::Result<()> {
    if let Some(addr) = &config.metrics {
        let metrics_listener = TcpListener::bind(addr).await?;
        let stats = stats.clone();
        tokio::spawn(metrics::serve(metrics_listener, stats));
    }
    if let Some(turn_cfg) = config.turn.clone() {
        let turn_sock = Arc::new(tokio::net::UdpSocket::bind(&turn_cfg.listen).await?);
        let turn_stop = stop.clone();
        tokio::spawn(async move {
            if let Err(error) = turn::serve(turn_sock, turn_cfg, turn_stop).await {
                eprintln!("turn relay ended: {error}");
            }
        });
    }
    let (session_stop, _) = watch::channel(false);
    let session_stop = Arc::new(session_stop);
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = stop.changed() => break,
        };
        let (socket, peer) = accepted?;
        metrics::Stats::add(&stats.connections_total, 1);
        metrics::Stats::add(&stats.connections_active, 1);
        let config = config.clone();
        let registry = registry.clone();
        let stats_session = stats.clone();
        let stats_done = stats.clone();
        let stop = session_stop.subscribe();
        tokio::spawn(async move {
            if let Err(error) = session::serve(socket, config, registry, stats_session, stop).await
            {
                eprintln!("session {peer} ended: {error}");
            }
            stats_done
                .connections_active
                .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        });
    }
    let _ = session_stop.send(true);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while metrics::Stats::get(&stats.connections_active) > 0
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{client_keys_from, parse_key, ports_from};

    #[test]
    fn parse_key_needs_exactly_sixty_four_hex_characters() {
        let text = "ab".repeat(32);
        assert_eq!(parse_key(&text), Some([0xab; 32]));
        assert_eq!(parse_key(&text[..62]), None);
        assert_eq!(parse_key(&format!("{text}0")), None);
        assert_eq!(parse_key(&"zz".repeat(32)), None);
        assert_eq!(parse_key(""), None);
        assert_eq!(parse_key("   "), None);
    }

    #[test]
    fn a_bad_configured_key_stops_startup_instead_of_dropping_auth() {
        assert_eq!(client_keys_from(None), Ok(Vec::new()));
        assert_eq!(client_keys_from(Some("   ")), Ok(Vec::new()));
        assert_eq!(
            client_keys_from(Some(&"cd".repeat(32))),
            Ok(vec![[0xcd; 32]])
        );
        assert!(client_keys_from(Some("not-hex")).is_err());
        assert!(client_keys_from(Some(&"ab".repeat(31))).is_err());
    }

    #[test]
    fn overlapping_keys_let_a_relay_rotate_without_a_downtime() {
        let text = format!("{},{}", "ab".repeat(32), "cd".repeat(32));
        let keys = client_keys_from(Some(&text)).expect("keys");
        assert_eq!(keys.len(), 2);
        assert!(keys.contains(&[0xab; 32]));
        assert!(keys.contains(&[0xcd; 32]));
        // A key listed twice is one key.
        let doubled = format!("{text},{}", "ab".repeat(32));
        assert_eq!(client_keys_from(Some(&doubled)).expect("keys").len(), 2);
    }

    #[test]
    fn the_udp_port_list_ignores_noise_and_keeps_the_numbers() {
        assert_eq!(ports_from("53,443"), vec![53, 443]);
        assert_eq!(ports_from(" 53 , 443 , "), vec![53, 443]);
        assert_eq!(ports_from(""), Vec::<u16>::new());
        assert_eq!(ports_from("53,nope,443"), vec![53, 443]);
    }

    #[test]
    fn the_path_secret_is_normalised_or_absent() {
        use super::path_from;

        assert_eq!(path_from(None), None);
        assert_eq!(path_from(Some("   ")), None);
        assert_eq!(path_from(Some("/")), None);
        assert_eq!(path_from(Some("relay-abc")), Some("/relay-abc".to_owned()));
        assert_eq!(
            path_from(Some("/relay-abc/")),
            Some("/relay-abc".to_owned())
        );
        assert_eq!(
            path_from(Some(" /relay-abc ")),
            Some("/relay-abc".to_owned())
        );
    }

    #[test]
    fn a_test_relay_may_only_reach_loopback() {
        let config = super::Config::test_default();
        assert!(config.egress.permits("127.0.0.1".parse().expect("v4")));
        assert!(!config
            .egress
            .permits("169.254.169.254".parse().expect("v4")));
    }

    #[test]
    fn a_plain_probe_gets_a_status_and_an_upgrade_does_not() {
        use crate::session::plain_reply;

        let probe = plain_reply("GET / HTTP/1.1\r\nhost: relay\r\n\r\n").expect("plain probe");
        assert!(probe.starts_with("HTTP/1.1 200 OK"), "{:?}", probe);
        assert!(plain_reply("GET /healthz HTTP/1.1\r\n\r\n")
            .expect("health probe")
            .starts_with("HTTP/1.1 200 OK"));
        assert!(plain_reply("GET /wisp HTTP/1.1\r\n\r\n")
            .expect("unknown path")
            .starts_with("HTTP/1.1 404 Not Found"));
        assert!(plain_reply("").is_none());
        let upgrade =
            "GET /wisp HTTP/1.1\r\nHost: relay\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n";
        assert!(plain_reply(upgrade).is_none());
        assert!(plain_reply("GET / HTTP/1.1\r\nupgrade: WebSocket\r\n\r\n").is_none());
    }

    #[test]
    fn the_forwarded_address_wins_only_when_trusted() {
        use crate::session::client_address;

        let peer = Some("10.0.0.1".parse().expect("peer"));
        let single = "GET /wisp HTTP/1.1\r\nx-forwarded-for: 203.0.113.9\r\n\r\n";
        let chain = "GET /wisp HTTP/1.1\r\nx-forwarded-for: 198.51.100.4, 203.0.113.9\r\n\r\n";
        assert_eq!(
            client_address(single, true, peer),
            Some("203.0.113.9".parse().expect("forwarded"))
        );
        assert_eq!(
            client_address(chain, true, peer),
            Some("203.0.113.9".parse().expect("last hop")),
            "a forged entry stays to the left of the one the edge wrote"
        );
        assert_eq!(client_address(single, false, peer), peer);
        assert_eq!(client_address("GET / HTTP/1.1\r\n\r\n", true, peer), peer);
    }
}
