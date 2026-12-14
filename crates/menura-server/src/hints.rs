//! Warm pool for hosts a client says it will need next.
//!
//! A CONNECT pays a DNS lookup and a TCP handshake. A client that has just
//! read a page knows which hosts that page points at, so it can name them
//! before the browser gets there and turn the next CONNECT into a socket that
//! is already open. Nothing is ever reported back about a hint: the relay
//! dials, keeps or drops, and says nothing, so the pool cannot be turned into
//! a port scanner. Warming runs the same egress policy as a CONNECT.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use menura_core::Policy;
use tokio::net::TcpStream;

use crate::metrics::Stats;
use crate::stream::allowed_addresses;

/// How long a warm socket waits for the CONNECT it was opened for.
pub const TTL: Duration = Duration::from_secs(10);

/// Sockets kept across all hosts. A page cannot warm more than this.
const POOL_MAX: usize = 64;

/// Sockets kept per host and port. Without this one busy origin that a client
/// keeps naming would own the whole pool and leave every other host cold.
const PER_KEY_MAX: usize = 2;

/// Longest a hint may spend dialling, so one slow host cannot hold a slot.
const DIAL_TIMEOUT: Duration = Duration::from_secs(5);

struct Warm {
    socket: TcpStream,
    at: Instant,
}

#[derive(Default)]
pub struct Hints {
    pool: Mutex<HashMap<(String, u16), Vec<Warm>>>,
}

impl std::fmt::Debug for Hints {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pool = self.pool.lock().expect("hints");
        formatter
            .debug_struct("Hints")
            .field("hosts", &pool.len())
            .finish()
    }
}

impl Hints {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Dials every entry that the egress policy allows and parks the socket.
    pub async fn warm(&self, entries: &[(String, u16)], egress: &Policy, stats: &Stats) {
        for (host, port) in entries {
            let Ok(allowed) = allowed_addresses(host, *port, egress, stats).await else {
                continue;
            };
            for address in allowed.into_iter().take(2) {
                let Ok(Ok(socket)) =
                    tokio::time::timeout(DIAL_TIMEOUT, TcpStream::connect(address)).await
                else {
                    continue;
                };
                let _ = socket.set_nodelay(true);
                if !self.put(host.to_ascii_lowercase(), *port, socket) {
                    break;
                }
                Stats::add(&stats.hints_warmed, 1);
                break;
            }
        }
    }

    /// Parks a socket. Returns whether it was kept, so a full pool stops the
    /// caller from dialling the rest of the packet for nothing.
    fn put(&self, host: String, port: u16, socket: TcpStream) -> bool {
        let mut pool = self.pool.lock().expect("hints");
        let now = Instant::now();
        pool.retain(|_, list| {
            list.retain(|warm| warm.at.elapsed() < TTL);
            !list.is_empty()
        });
        let total: usize = pool.values().map(Vec::len).sum();
        if total >= POOL_MAX {
            return false;
        }
        let list = pool.entry((host, port)).or_default();
        if list.len() >= PER_KEY_MAX {
            return false;
        }
        list.push(Warm { socket, at: now });
        true
    }

    /// A warm socket for this host, if one is still open.
    pub async fn take(&self, host: &str, port: u16) -> Option<TcpStream> {
        let key = (host.to_ascii_lowercase(), port);
        loop {
            let warm = {
                let mut pool = self.pool.lock().expect("hints");
                let list = pool.get_mut(&key)?;
                let warm = list.pop()?;
                if list.is_empty() {
                    pool.remove(&key);
                }
                warm
            };
            if warm.at.elapsed() >= TTL {
                continue;
            }
            if still_open(&warm.socket).await {
                return Some(warm.socket);
            }
        }
    }
}

/// An origin that closed a pooled socket must not be handed to a stream, and a
/// socket that already carries bytes is not one this pool opened on purpose.
async fn still_open(socket: &TcpStream) -> bool {
    let mut probe = [0u8; 1];
    match tokio::time::timeout(Duration::from_millis(2), socket.peek(&mut probe)).await {
        Err(_) => true,
        Ok(Ok(0)) | Ok(Ok(_)) | Ok(Err(_)) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn a_closed_pooled_socket_is_skipped() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let hints = Hints::new();
        let policy = Policy::parse("127.0.0.1/32").expect("policy");
        let stats = Stats::default();
        hints
            .warm(&[("127.0.0.1".to_owned(), port)], &policy, &stats)
            .await;
        assert!(hints.take("127.0.0.1", port).await.is_some(), "first take");
        assert!(
            hints.take("127.0.0.1", port).await.is_none(),
            "pool is empty"
        );
    }

    #[tokio::test]
    async fn the_egress_policy_still_applies_to_a_hint() {
        let hints = Hints::new();
        let policy = Policy::parse("10.0.0.0/8").expect("policy");
        let stats = Stats::default();
        hints
            .warm(&[("127.0.0.1".to_owned(), 9)], &policy, &stats)
            .await;
        assert!(hints.take("127.0.0.1", 9).await.is_none());
    }

    #[tokio::test]
    async fn one_busy_host_cannot_own_the_pool() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let hints = Hints::new();
        let policy = Policy::parse("127.0.0.1/32").expect("policy");
        let stats = Stats::default();
        let entry = ("127.0.0.1".to_owned(), port);
        hints
            .warm(
                &[entry.clone(), entry.clone(), entry.clone(), entry],
                &policy,
                &stats,
            )
            .await;
        assert!(hints.take("127.0.0.1", port).await.is_some());
        assert!(hints.take("127.0.0.1", port).await.is_some());
        assert!(
            hints.take("127.0.0.1", port).await.is_none(),
            "third socket was dialled"
        );
        assert_eq!(Stats::get(&stats.hints_warmed), PER_KEY_MAX as u64);
    }
}
