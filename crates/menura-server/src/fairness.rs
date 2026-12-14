//! Connection fairness: a token bucket per client address.
//!
//! A relay with only a hard connection cap refuses a burst and the page that
//! caused it looks broken. A bucket is the same protection without the cliff:
//! the first `count` handshakes in a window are served immediately, the next
//! few wait inside a bounded window, and only what is left over is refused with
//! `Retry-After`. Off unless `MENURA_RATE_LIMIT` is set, because a default that
//! silently slows traffic is worse than no default.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Buckets are cheap but not free, so a relay that sees a lot of addresses
/// drops the ones that have refilled instead of growing forever.
const PRUNE_AT: usize = 8192;

struct Shape {
    capacity: f64,
    per_second: f64,
    max_wait: Duration,
}

struct Bucket {
    tokens: f64,
    last: Instant,
}

/// What to do with one handshake.
pub enum Verdict {
    /// Bucket had a token: serve now.
    Go,
    /// Bucket is short by this much, and that is inside the allowed wait.
    Wait(Duration),
    /// Refuse, and say how long until the client should try again.
    Refuse(Duration),
}

pub struct Fairness {
    shape: Shape,
    buckets: Mutex<HashMap<IpAddr, Bucket>>,
}

impl std::fmt::Debug for Fairness {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Fairness")
            .field("capacity", &self.shape.capacity)
            .field("per_second", &self.shape.per_second)
            .field("max_wait", &self.shape.max_wait)
            .finish()
    }
}

impl Fairness {
    /// Parses `<count>/<seconds>` with an optional `@<max_wait_ms>`.
    ///
    /// `20/10@250` is twenty handshakes per ten seconds per address, with up to
    /// 250 ms of waiting before a refusal.
    pub fn parse(text: &str) -> Result<Self, String> {
        let text = text.trim();
        let (rate, wait) = match text.split_once('@') {
            Some((rate, wait)) => (rate, Some(wait)),
            None => (text, None),
        };
        let (count, seconds) = rate
            .split_once('/')
            .ok_or_else(|| format!("MENURA_RATE_LIMIT must look like 20/10@250, got {text:?}"))?;
        let count: f64 = count
            .trim()
            .parse()
            .map_err(|_| format!("MENURA_RATE_LIMIT count must be a number, got {count:?}"))?;
        let seconds: f64 = seconds
            .trim()
            .parse()
            .map_err(|_| format!("MENURA_RATE_LIMIT seconds must be a number, got {seconds:?}"))?;
        // NaN compares false with everything, so check it explicitly instead of
        // writing a negation of a comparison.
        if !count.is_finite() || !seconds.is_finite() || count < 1.0 || seconds <= 0.0 {
            return Err(format!(
                "MENURA_RATE_LIMIT needs a positive count and window, got {text:?}"
            ));
        }
        let max_wait = match wait {
            Some(millis) => Duration::from_millis(millis.trim().parse().map_err(|_| {
                format!("MENURA_RATE_LIMIT wait must be milliseconds, got {millis:?}")
            })?),
            None => Duration::from_millis(250),
        };
        Ok(Self {
            shape: Shape {
                capacity: count,
                per_second: count / seconds,
                max_wait,
            },
            buckets: Mutex::new(HashMap::new()),
        })
    }

    #[must_use]
    pub fn describe(&self) -> String {
        format!(
            "{} per {:.1}s, wait {}ms",
            self.shape.capacity,
            self.shape.capacity / self.shape.per_second,
            self.shape.max_wait.as_millis()
        )
    }

    /// Takes one token, or reports how long the bucket is short by.
    pub fn admit(&self, address: IpAddr) -> Verdict {
        let now = Instant::now();
        let mut buckets = self.buckets.lock().expect("fairness");
        if buckets.len() > PRUNE_AT {
            let capacity = self.shape.capacity;
            let stale = Duration::from_secs(60);
            buckets.retain(|_, bucket| {
                bucket.tokens < capacity && now.saturating_duration_since(bucket.last) < stale
            });
        }
        let shape = &self.shape;
        let bucket = buckets.entry(address).or_insert_with(|| Bucket {
            tokens: shape.capacity,
            last: now,
        });
        let elapsed = now.saturating_duration_since(bucket.last).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * shape.per_second).min(shape.capacity);
        bucket.last = now;
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            return Verdict::Go;
        }
        let short = (1.0 - bucket.tokens) / shape.per_second;
        let wait = Duration::from_secs_f64(short.max(0.0));
        if wait <= shape.max_wait {
            Verdict::Wait(wait)
        } else {
            Verdict::Refuse(wait)
        }
    }

    /// Serves this handshake, waiting inside the allowed window if it has to.
    ///
    /// `Ok(true)` means the caller waited, `Ok(false)` means it went straight
    /// through, and `Err` carries the wait a refusal should advertise.
    pub async fn admit_or_wait(&self, address: IpAddr) -> Result<bool, Duration> {
        let mut waited = false;
        loop {
            match self.admit(address) {
                Verdict::Go => return Ok(waited),
                Verdict::Wait(wait) if !waited => {
                    waited = true;
                    tokio::time::sleep(wait).await;
                }
                Verdict::Wait(wait) | Verdict::Refuse(wait) => return Err(wait),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Fairness, Verdict};
    use std::net::IpAddr;

    fn address(text: &str) -> IpAddr {
        text.parse().expect("address")
    }

    #[test]
    fn a_burst_is_served_up_to_the_bucket_and_then_refused() {
        let fairness = Fairness::parse("2/60@0").expect("limit");
        assert!(matches!(fairness.admit(address("10.0.0.1")), Verdict::Go));
        assert!(matches!(fairness.admit(address("10.0.0.1")), Verdict::Go));
        match fairness.admit(address("10.0.0.1")) {
            Verdict::Refuse(wait) => assert!(wait.as_secs_f64() >= 29.0, "{wait:?}"),
            _ => panic!("third handshake should be refused"),
        }
        // Another address has its own bucket.
        assert!(matches!(fairness.admit(address("10.0.0.2")), Verdict::Go));
    }

    #[test]
    fn a_short_bucket_waits_inside_the_window() {
        let fairness = Fairness::parse("1/1@5000").expect("limit");
        assert!(matches!(fairness.admit(address("10.0.0.1")), Verdict::Go));
        match fairness.admit(address("10.0.0.1")) {
            Verdict::Wait(wait) => assert!(wait <= std::time::Duration::from_secs(1), "{wait:?}"),
            _ => panic!("second handshake should wait, not go or refuse"),
        }
    }

    #[test]
    fn a_malformed_limit_stops_startup() {
        assert!(Fairness::parse("20/10").is_ok());
        assert!(Fairness::parse("20/10@250").is_ok());
        assert!(Fairness::parse("20").is_err());
        assert!(Fairness::parse("0/10").is_err());
        assert!(Fairness::parse("20/0").is_err());
        assert!(Fairness::parse("x/10").is_err());
        assert!(Fairness::parse("20/10@soon").is_err());
    }

    #[test]
    fn the_description_names_the_shape() {
        let fairness = Fairness::parse("20/10").expect("limit");
        assert_eq!(fairness.describe(), "20 per 10.0s, wait 250ms");
    }
}
