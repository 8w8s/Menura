//! Named bearer tokens: the credential a public relay can actually hand out.
//!
//! An engine client cannot send auth headers on a websocket upgrade, so the only
//! credential a browser can carry is in the URL. `MENURA_PATH` is one secret for
//! the whole relay and never expires. `MENURA_TOKENS` is a table of named
//! secrets, each with its own expiry and byte budget, taken from the `token`
//! query parameter. Revoking one is a config change, not a new URL for everyone,
//! and the budget means one leaked link cannot burn the relay's bandwidth.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Seconds since the epoch, which is the format `MENURA_TOKENS` takes.
#[must_use]
pub fn now_epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_secs())
        .unwrap_or(0)
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in left.iter().zip(right) {
        difference |= a ^ b;
    }
    difference == 0
}

/// One named secret with an expiry and a byte budget.
#[derive(Debug)]
pub struct Grant {
    name: String,
    secret: String,
    /// 0 means the token never expires.
    expires_at: u64,
    /// 0 means the token has no byte budget.
    quota_bytes: u64,
    used: AtomicU64,
}

impl Grant {
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    pub fn expires_at(&self) -> u64 {
        self.expires_at
    }

    #[must_use]
    pub fn quota(&self) -> u64 {
        self.quota_bytes
    }

    #[must_use]
    pub fn spent(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn expired(&self, now: u64) -> bool {
        self.expires_at != 0 && now >= self.expires_at
    }

    #[must_use]
    pub fn matches(&self, secret: &str) -> bool {
        constant_time_eq(self.secret.as_bytes(), secret.as_bytes())
    }

    /// Books `bytes` against the budget. False means the budget is gone.
    ///
    /// The last charge that crosses the line still counts, so a session cannot
    /// overshoot by writing one frame at a time and checking afterwards.
    pub fn charge(&self, bytes: u64) -> bool {
        if self.quota_bytes == 0 {
            return true;
        }
        let total = self.used.fetch_add(bytes, Ordering::Relaxed) + bytes;
        total <= self.quota_bytes
    }
}

#[derive(Debug, Default)]
pub struct Tokens {
    grants: Vec<Arc<Grant>>,
}

impl Tokens {
    /// Parses `name:secret:expiry:budget`, comma separated.
    ///
    /// `expiry` is epoch seconds or `-` for never; `budget` is MiB or `-` for
    /// unlimited. Anything malformed stops the relay at startup, because a token
    /// table with a typo would otherwise authenticate the wrong secret or leak
    /// an unmetered link.
    pub fn parse(text: Option<&str>) -> Result<Self, String> {
        let Some(text) = text else {
            return Ok(Self::default());
        };
        let mut grants: Vec<Arc<Grant>> = Vec::new();
        for entry in text
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
        {
            let mut parts = entry.split(':');
            let (Some(name), Some(secret), Some(expiry), Some(budget), None) = (
                parts.next(),
                parts.next(),
                parts.next(),
                parts.next(),
                parts.next(),
            ) else {
                return Err(format!(
                    "MENURA_TOKENS entry {entry:?} must be name:secret:expiry:budget"
                ));
            };
            if secret.len() < 16 {
                return Err(format!(
                    "MENURA_TOKENS entry {name:?} needs a secret of at least 16 characters"
                ));
            }
            if grants.iter().any(|grant| grant.name == name) {
                return Err(format!("MENURA_TOKENS entry {name:?} appears twice"));
            }
            let expires_at = match expiry {
                "-" => 0,
                text => text.parse().map_err(|_| {
                    format!("MENURA_TOKENS entry {name:?} expiry must be epoch seconds or -")
                })?,
            };
            let quota_bytes = match budget {
                "-" => 0,
                text => text
                    .parse::<u64>()
                    .map_err(|_| format!("MENURA_TOKENS entry {name:?} budget must be MiB or -"))?
                    .saturating_mul(1024 * 1024),
            };
            grants.push(Arc::new(Grant {
                name: name.to_owned(),
                secret: secret.to_owned(),
                expires_at,
                quota_bytes,
                used: AtomicU64::new(0),
            }));
        }
        Ok(Self { grants })
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.grants.is_empty()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.grants.len()
    }

    #[must_use]
    pub fn find(&self, secret: &str) -> Option<Arc<Grant>> {
        self.grants
            .iter()
            .find(|grant| grant.matches(secret))
            .cloned()
    }

    /// Names for the startup line. Never the secrets.
    #[must_use]
    pub fn names(&self) -> String {
        self.grants
            .iter()
            .map(|grant| grant.name.clone())
            .collect::<Vec<_>>()
            .join(",")
    }
}

#[cfg(test)]
mod tests {
    use super::{now_epoch, Tokens};

    const SECRET: &str = "0123456789abcdef0123";

    #[test]
    fn a_table_round_trips_and_finds_by_secret() {
        let table = Tokens::parse(Some(&format!("alice:{SECRET}:-:200"))).expect("table");
        assert_eq!(table.len(), 1);
        let grant = table.find(SECRET).expect("grant");
        assert_eq!(grant.name(), "alice");
        assert_eq!(grant.quota(), 200 * 1024 * 1024);
        assert!(!grant.expired(now_epoch()));
        assert!(table.find("nope").is_none());
        assert!(table.find(&SECRET[..SECRET.len() - 1]).is_none());
    }

    #[test]
    fn several_tokens_are_independent() {
        let text = format!("alice:{SECRET}:-:10,bob:fedcba9876543210fedc:-:20");
        let table = Tokens::parse(Some(&text)).expect("table");
        assert_eq!(table.len(), 2);
        assert_eq!(table.names(), "alice,bob");
        let bob = table.find("fedcba9876543210fedc").expect("bob");
        assert!(bob.charge(20 * 1024 * 1024));
        assert!(!bob.charge(1), "bob's budget is spent");
        assert_eq!(table.find(SECRET).expect("alice").spent(), 0);
    }

    #[test]
    fn an_expiry_in_the_past_is_expired_and_a_dash_never_is() {
        let table = Tokens::parse(Some(&format!("old:{SECRET}:1000:-"))).expect("table");
        let grant = table.find(SECRET).expect("grant");
        assert!(grant.expired(1000));
        assert!(grant.expired(2000));
        assert!(!grant.expired(999));
        assert!(!grant.expired(0));
        let forever = Tokens::parse(Some(&format!("new:{SECRET}:-:-"))).expect("table");
        assert!(!forever.find(SECRET).expect("grant").expired(u64::MAX));
    }

    #[test]
    fn a_malformed_table_stops_startup() {
        assert!(Tokens::parse(None).expect("empty").is_empty());
        assert!(Tokens::parse(Some("   ")).expect("blank").is_empty());
        assert!(Tokens::parse(Some("alice:short:-:-")).is_err());
        assert!(Tokens::parse(Some(&format!("alice:{SECRET}:-"))).is_err());
        assert!(Tokens::parse(Some(&format!("alice:{SECRET}:-:-:extra"))).is_err());
        assert!(Tokens::parse(Some(&format!("alice:{SECRET}:soon:-"))).is_err());
        assert!(Tokens::parse(Some(&format!("alice:{SECRET}:-:lots"))).is_err());
        assert!(
            Tokens::parse(Some(&format!("a:{SECRET}:-:-,a:fedcba9876543210fedc:-:-"))).is_err()
        );
    }

    #[test]
    fn a_zero_budget_means_unmetered() {
        let table = Tokens::parse(Some(&format!("open:{SECRET}:-:-"))).expect("table");
        let grant = table.find(SECRET).expect("grant");
        assert!(grant.charge(u64::MAX / 2));
        assert!(grant.charge(u64::MAX / 2));
    }
}
