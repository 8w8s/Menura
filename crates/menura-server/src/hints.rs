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

/// One entry of refill per this much time, so a long lived session keeps its
/// hints instead of spending the whole budget on the first five pages.
const REFILL_EVERY: Duration = Duration::from_secs(5);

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
        let tasks = entries.iter().map(|(host, port)| async move {
            if self.is_full(host, *port) {
                return;
            }
            let Ok(allowed) = allowed_addresses(host, *port, egress, stats).await else {
                return;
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
        });
        futures_util::future::join_all(tasks).await;
    }

    /// Whether this host and port already holds all the sockets it may park,
    /// so another hint for it costs nothing and cannot crowd the pool.
    fn is_full(&self, host: &str, port: u16) -> bool {
        let key = (host.to_ascii_lowercase(), port);
        let mut pool = self.pool.lock().expect("hints");
        let Some(list) = pool.get_mut(&key) else {
            return false;
        };
        list.retain(|warm| warm.at.elapsed() < TTL);
        let full = list.len() >= PER_KEY_MAX;
        if list.is_empty() {
            pool.remove(&key);
        }
        full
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

/// Entries a session may still spend on hints. Refills slowly, so a session
/// that lives for hours keeps working, while one page cannot dial without
/// bound.
pub struct Budget {
    capacity: f64,
    state: Mutex<(f64, Instant)>,
}

impl Budget {
    #[must_use]
    pub fn new(capacity: u32) -> Self {
        Self {
            capacity: f64::from(capacity),
            state: Mutex::new((f64::from(capacity), Instant::now())),
        }
    }

    /// Grants up to `want` entries and says how many were granted.
    pub fn take(&self, want: usize) -> usize {
        let mut state = self.state.lock().expect("budget");
        let elapsed = state.1.elapsed().as_secs_f64();
        if elapsed > 0.0 {
            state.0 = (state.0 + elapsed / REFILL_EVERY.as_secs_f64()).min(self.capacity);
            state.1 = Instant::now();
        }
        let granted = want.min(state.0.floor().max(0.0) as usize);
        state.0 -= granted as f64;
        granted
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

    #[tokio::test]
    async fn a_warm_host_is_not_dialled_past_its_cap() {
        let _listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = _listener.local_addr().expect("addr").port();
        let hints = Hints::new();
        let policy = Policy::parse("127.0.0.1/32").expect("policy");
        let stats = Stats::default();
        let entry = ("127.0.0.1".to_owned(), port);
        for _ in 0..4 {
            hints
                .warm(std::slice::from_ref(&entry), &policy, &stats)
                .await;
        }
        assert_eq!(
            Stats::get(&stats.hints_warmed),
            PER_KEY_MAX as u64,
            "a warm host was dialled past its cap"
        );
    }

    #[test]
    fn the_session_budget_refills_slowly() {
        let budget = Budget::new(64);
        assert_eq!(budget.take(16), 16);
        assert_eq!(budget.take(64), 48);
        assert_eq!(budget.take(1), 0, "the budget was exceeded");
        {
            let mut state = budget.state.lock().expect("budget");
            state.1 = Instant::now() - REFILL_EVERY * 3;
        }
        assert_eq!(budget.take(8), 3, "fifteen seconds refill three entries");
    }
}
