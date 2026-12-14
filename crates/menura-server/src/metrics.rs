//! Relay counters and the tiny endpoint that publishes them.
//!
//! An operator needs to see what a relay is doing without reading logs: how
//! many connections, how much traffic, how many resumes, how many auth
//! rejections, how many upstream targets the egress policy blocked. This is a
//! separate listener on purpose, so the counters cost nothing on the data path
//! and cannot be confused with the websocket protocol. It is not wired into the
//! wire protocol at all, which is why the METERING and DIAG extension ids stay
//! reserved.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug)]
pub struct Stats {
    started: Instant,
    pub connections_total: AtomicU64,
    pub connections_active: AtomicU64,
    pub streams_total: AtomicU64,
    pub bytes_up: AtomicU64,
    pub bytes_down: AtomicU64,
    pub resumes: AtomicU64,
    /// Streams whose request bytes arrived before the relay answered CONTINUE.
    pub early_streams: AtomicU64,
    pub rejects_auth: AtomicU64,
    pub blocked: AtomicU64,
    /// Handshakes refused by the connection cap or a wrong path.
    pub refused: AtomicU64,
    /// Handshakes refused because the token was missing, unknown or expired.
    pub token_rejected: AtomicU64,
    /// Sessions that spent their token byte budget and were cut off.
    pub quota_hits: AtomicU64,
    /// Handshakes that were served after waiting inside the fairness window.
    pub rate_waited: AtomicU64,
    /// Handshakes refused by the fairness bucket.
    pub rate_refused: AtomicU64,
    /// UDP streams opened.
    pub udp_streams: AtomicU64,
    /// UDP streams refused by the port allowlist or the egress policy.
    pub udp_blocked: AtomicU64,
    /// Datagrams written upstream.
    pub datagrams_up: AtomicU64,
    /// Datagrams read from upstream and sent to clients.
    pub datagrams_down: AtomicU64,
    pub hint_packets: AtomicU64,
    pub hint_refused: AtomicU64,
    pub hints_warmed: AtomicU64,
    pub hints_used: AtomicU64,
}

impl Default for Stats {
    fn default() -> Self {
        Self::new()
    }
}

impl Stats {
    pub fn new() -> Self {
        Self {
            started: Instant::now(),
            connections_total: AtomicU64::new(0),
            connections_active: AtomicU64::new(0),
            streams_total: AtomicU64::new(0),
            bytes_up: AtomicU64::new(0),
            bytes_down: AtomicU64::new(0),
            resumes: AtomicU64::new(0),
            early_streams: AtomicU64::new(0),
            rejects_auth: AtomicU64::new(0),
            blocked: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            token_rejected: AtomicU64::new(0),
            quota_hits: AtomicU64::new(0),
            rate_waited: AtomicU64::new(0),
            rate_refused: AtomicU64::new(0),
            udp_streams: AtomicU64::new(0),
            udp_blocked: AtomicU64::new(0),
            datagrams_up: AtomicU64::new(0),
            datagrams_down: AtomicU64::new(0),
            hint_packets: AtomicU64::new(0),
            hint_refused: AtomicU64::new(0),
            hints_warmed: AtomicU64::new(0),
            hints_used: AtomicU64::new(0),
        }
    }

    pub fn add(counter: &AtomicU64, value: u64) {
        counter.fetch_add(value, Ordering::Relaxed);
    }

    pub fn get(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }

    /// Prometheus text format, which is also perfectly readable in a browser.
    pub fn render(&self) -> String {
        let mut out = String::with_capacity(1024);
        let mut line = |name: &str, help: &str, kind: &str, value: u64| {
            out.push_str("# HELP ");
            out.push_str(name);
            out.push(' ');
            out.push_str(help);
            out.push_str("\n# TYPE ");
            out.push_str(name);
            out.push(' ');
            out.push_str(kind);
            out.push('\n');
            out.push_str(name);
            out.push(' ');
            out.push_str(&value.to_string());
            out.push('\n');
        };
        line(
            "menura_connections_total",
            "Accepted websocket connections",
            "counter",
            Self::get(&self.connections_total),
        );
        line(
            "menura_connections_active",
            "Websocket connections open right now",
            "gauge",
            Self::get(&self.connections_active),
        );
        line(
            "menura_streams_total",
            "Upstream streams opened",
            "counter",
            Self::get(&self.streams_total),
        );
        line(
            "menura_bytes_from_clients",
            "Bytes received from clients and written upstream",
            "counter",
            Self::get(&self.bytes_up),
        );
        line(
            "menura_bytes_to_clients",
            "Bytes read from upstream and sent to clients",
            "counter",
            Self::get(&self.bytes_down),
        );
        line(
            "menura_resumes",
            "Resume requests applied",
            "counter",
            Self::get(&self.resumes),
        );
        line(
            "menura_early_streams",
            "Streams whose request bytes arrived before CONTINUE",
            "counter",
            Self::get(&self.early_streams),
        );
        line(
            "menura_auth_rejections",
            "Connections refused by password or key auth",
            "counter",
            Self::get(&self.rejects_auth),
        );
        line(
            "menura_refused",
            "Handshakes refused by the connection cap or a wrong path",
            "counter",
            Self::get(&self.refused),
        );
        line(
            "menura_egress_blocks",
            "Upstream targets refused by the egress policy",
            "counter",
            Self::get(&self.blocked),
        );
        line(
            "menura_token_rejections",
            "Handshakes refused by a missing, unknown or expired token",
            "counter",
            Self::get(&self.token_rejected),
        );
        line(
            "menura_token_quota_hits",
            "Sessions cut off by their token byte budget",
            "counter",
            Self::get(&self.quota_hits),
        );
        line(
            "menura_rate_waits",
            "Handshakes served after waiting inside the fairness window",
            "counter",
            Self::get(&self.rate_waited),
        );
        line(
            "menura_rate_refusals",
            "Handshakes refused by the fairness bucket",
            "counter",
            Self::get(&self.rate_refused),
        );
        line(
            "menura_udp_streams",
            "UDP streams opened",
            "counter",
            Self::get(&self.udp_streams),
        );
        line(
            "menura_udp_blocked",
            "UDP streams refused by the port allowlist or the egress policy",
            "counter",
            Self::get(&self.udp_blocked),
        );
        line(
            "menura_datagrams_up",
            "Datagrams written upstream",
            "counter",
            Self::get(&self.datagrams_up),
        );
        line(
            "menura_hint_packets",
            "HINTS packets received",
            "counter",
            Self::get(&self.hint_packets),
        );
        line(
            "menura_hint_refused",
            "HINTS packets refused because the session was unauthenticated",
            "counter",
            Self::get(&self.hint_refused),
        );
        line(
            "menura_hints_warmed",
            "Sockets dialled from a hint",
            "counter",
            Self::get(&self.hints_warmed),
        );
        line(
            "menura_hints_used",
            "CONNECTs served by a warm socket",
            "counter",
            Self::get(&self.hints_used),
        );
        line(
            "menura_datagrams_down",
            "Datagrams read from upstream and sent to clients",
            "counter",
            Self::get(&self.datagrams_down),
        );
        line(
            "menura_uptime_seconds",
            "Seconds since the relay started",
            "gauge",
            self.started.elapsed().as_secs(),
        );
        out
    }
}

/// Serves GET /metrics until the listener fails. One request per connection,
/// no keep-alive, no paths to route: bind it to loopback or to a private
/// interface and let a real scraper do the rest.
pub async fn serve(listener: TcpListener, stats: Arc<Stats>) -> std::io::Result<()> {
    loop {
        let (mut socket, _) = listener.accept().await?;
        let stats = stats.clone();
        tokio::spawn(async move {
            let _ = socket.set_nodelay(true);
            let mut request = [0u8; 1024];
            let _ =
                tokio::time::timeout(std::time::Duration::from_secs(5), socket.read(&mut request))
                    .await;
            let body = stats.render();
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = socket.write_all(head.as_bytes()).await;
            let _ = socket.write_all(body.as_bytes()).await;
            let _ = socket.shutdown().await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::Stats;

    #[test]
    fn the_render_names_every_counter_and_quotes_a_number() {
        let stats = Stats::new();
        Stats::add(&stats.connections_total, 3);
        Stats::add(&stats.bytes_down, 4096);
        let text = stats.render();
        assert!(text.contains("menura_connections_total 3"));
        assert!(text.contains("menura_bytes_to_clients 4096"));
        assert!(text.contains("# TYPE menura_resumes counter"));
        assert!(text.contains("menura_uptime_seconds"));
        assert!(text.ends_with('\n'));
    }
}
