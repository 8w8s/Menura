//! Which upstream addresses the relay is willing to reach.
//!
//! A relay that connects anywhere is an open door into the network it runs in:
//! loopback services, the cloud metadata endpoint (169.254.169.254), private
//! subnets, whatever the operator happens to have next to it. The default
//! policy is public unicast only; an operator re-permits ranges explicitly, and
//! a test relay permits loopback because that is where its origin lives.
//!
//! The check has to run on the *resolved* address, not on the hostname, or a
//! name that points at 127.0.0.1 walks straight through.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// One allowed range, written as `1.2.3.4`, `1.2.3.0/24`, `::1` or `fd00::/8`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Net {
    pub base: IpAddr,
    pub prefix: u8,
}

impl Net {
    pub fn parse(text: &str) -> Result<Self, String> {
        let text = text.trim();
        let (address, prefix) = match text.split_once('/') {
            Some((address, prefix)) => (
                address,
                Some(
                    prefix
                        .parse::<u8>()
                        .map_err(|_| format!("bad prefix in {text:?}"))?,
                ),
            ),
            None => (text, None),
        };
        let base: IpAddr = address
            .parse()
            .map_err(|_| format!("bad address in {text:?}"))?;
        let max = if base.is_ipv4() { 32 } else { 128 };
        let prefix = prefix.unwrap_or(max);
        if prefix > max {
            return Err(format!("prefix too long in {text:?}"));
        }
        Ok(Self { base, prefix })
    }

    pub fn contains(&self, address: IpAddr) -> bool {
        match (self.base, address) {
            (IpAddr::V4(base), IpAddr::V4(address)) => {
                masked_v4(base, self.prefix) == masked_v4(address, self.prefix)
            }
            (IpAddr::V6(base), IpAddr::V6(address)) => {
                masked_v6(base, self.prefix) == masked_v6(address, self.prefix)
            }
            _ => false,
        }
    }
}

fn masked_v4(address: Ipv4Addr, prefix: u8) -> u32 {
    let bits = u32::from(address);
    if prefix == 0 {
        0
    } else {
        bits & (u32::MAX << (32 - prefix))
    }
}

fn masked_v6(address: Ipv6Addr, prefix: u8) -> u128 {
    let bits = u128::from(address);
    if prefix == 0 {
        0
    } else {
        bits & (u128::MAX << (128 - prefix))
    }
}

/// True when the address is routable public unicast. Everything a relay has no
/// business touching is false: loopback, private, link-local, carrier grade
/// NAT, benchmarking, documentation, multicast, reserved and unspecified.
pub fn is_public(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => is_public_v4(address),
        IpAddr::V6(address) => match address.to_ipv4_mapped() {
            Some(mapped) => is_public_v4(mapped),
            None => is_public_v6(address),
        },
    }
}

fn is_public_v4(address: Ipv4Addr) -> bool {
    let octets = address.octets();
    let carrier_grade = octets[0] == 100 && (64..128).contains(&octets[1]);
    let ietf = octets[0] == 192 && octets[1] == 0 && octets[2] == 0;
    let benchmark = octets[0] == 198 && (octets[1] == 18 || octets[1] == 19);
    !(address.is_unspecified()
        || address.is_loopback()
        || address.is_private()
        || address.is_link_local()
        || address.is_broadcast()
        || address.is_multicast()
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 2)
        || (octets[0] == 198 && octets[1] == 51 && octets[2] == 100)
        || (octets[0] == 203 && octets[1] == 0 && octets[2] == 113)
        || octets[0] == 0
        || octets[0] >= 240
        || carrier_grade
        || ietf
        || benchmark)
}

fn is_public_v6(address: Ipv6Addr) -> bool {
    let octets = address.octets();
    let unique_local = octets[0] & 0xfe == 0xfc;
    let link_local = octets[0] == 0xfe && octets[1] & 0xc0 == 0x80;
    !(address.is_unspecified()
        || address.is_loopback()
        || address.is_multicast()
        || (octets[0] == 0x20 && octets[1] == 0x01 && octets[2] == 0x0d && octets[3] == 0xb8)
        || unique_local
        || link_local)
}

/// The relay's egress rules: everything public, plus whatever was allowed on
/// top of that.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Policy {
    allow: Vec<Net>,
}

impl Policy {
    /// Public unicast only. The safe default.
    pub const fn public_only() -> Self {
        Self { allow: Vec::new() }
    }

    /// Anything. Only for a relay that already sits behind a firewall.
    pub fn allow_all() -> Self {
        Self {
            allow: vec![
                Net {
                    base: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                    prefix: 0,
                },
                Net {
                    base: IpAddr::V6(Ipv6Addr::UNSPECIFIED),
                    prefix: 0,
                },
            ],
        }
    }

    /// Parses `127.0.0.1,10.0.0.0/8,::1`. An empty list is the default policy.
    pub fn parse(list: &str) -> Result<Self, String> {
        let mut policy = Self::public_only();
        for part in list.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            policy.allow.push(Net::parse(part)?);
        }
        Ok(policy)
    }

    pub fn permits(&self, address: IpAddr) -> bool {
        if let IpAddr::V6(address) = address {
            if let Some(mapped) = address.to_ipv4_mapped() {
                return self.permits(IpAddr::V4(mapped));
            }
        }
        if self.allow.iter().any(|net| net.contains(address)) {
            return true;
        }
        is_public(address)
    }
}

#[cfg(test)]
mod tests {
    use super::{is_public, Net, Policy};
    use std::net::IpAddr;

    fn address(text: &str) -> IpAddr {
        text.parse().expect("address")
    }

    #[test]
    fn the_default_policy_blocks_everything_local() {
        let policy = Policy::public_only();
        for blocked in [
            "127.0.0.1",
            "127.1.2.3",
            "0.0.0.0",
            "10.0.0.1",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "192.0.0.8",
            "198.18.0.1",
            "224.0.0.1",
            "255.255.255.255",
            "::1",
            "::",
            "fd00::1",
            "fe80::1",
            "ff02::1",
        ] {
            assert!(
                !policy.permits(address(blocked)),
                "{blocked} should be blocked"
            );
        }
    }

    #[test]
    fn the_default_policy_allows_public_unicast() {
        let policy = Policy::public_only();
        for allowed in [
            "1.1.1.1",
            "8.8.8.8",
            "93.184.215.14",
            "2606:4700:4700::1111",
        ] {
            assert!(
                policy.permits(address(allowed)),
                "{allowed} should be allowed"
            );
        }
    }

    #[test]
    fn an_allowlist_repermits_a_range() {
        let policy = Policy::parse("127.0.0.1/32, 10.0.0.0/8,::1").expect("policy");
        assert!(policy.permits(address("127.0.0.1")));
        assert!(policy.permits(address("10.9.9.9")));
        assert!(policy.permits(address("::1")));
        assert!(!policy.permits(address("127.0.0.2")));
        assert!(!policy.permits(address("172.16.0.1")));
        assert!(policy.permits(address("11.0.0.1")));
        assert!(!policy.permits(address("192.168.1.1")));
    }

    #[test]
    fn mapped_v6_follows_the_v4_rules() {
        let policy = Policy::parse("127.0.0.1").expect("policy");
        assert!(!Policy::public_only().permits(address("::ffff:127.0.0.1")));
        assert!(policy.permits(address("::ffff:127.0.0.1")));
    }

    #[test]
    fn a_hostname_that_resolves_inward_is_judged_by_the_address() {
        // The policy only ever sees an IpAddr, so the call site has to resolve
        // first. This test pins the rule the call site depends on.
        assert!(!Policy::public_only().permits(address("127.0.0.1")));
    }

    #[test]
    fn allow_all_permits_loopback_because_a_test_relay_needs_it() {
        let policy = Policy::allow_all();
        assert!(policy.permits(address("127.0.0.1")));
        assert!(policy.permits(address("::1")));
    }

    #[test]
    fn nets_parse_and_match_by_prefix() {
        let net = Net::parse("192.168.0.0/16").expect("net");
        assert!(net.contains(address("192.168.44.2")));
        assert!(!net.contains(address("192.169.0.1")));
        let single = Net::parse("203.0.113.7").expect("single");
        assert_eq!(single.prefix, 32);
        assert!(single.contains(address("203.0.113.7")));
        assert!(!single.contains(address("203.0.113.8")));
        let all = Net::parse("0.0.0.0/0").expect("all");
        assert!(all.contains(address("93.184.215.14")));
    }

    #[test]
    fn bad_networks_are_rejected_not_ignored() {
        assert!(Net::parse("").is_err());
        assert!(Net::parse("127.0.0.1/33").is_err());
        assert!(Net::parse("::1/129").is_err());
        assert!(Net::parse("127.0.0.1/x").is_err());
        assert!(Policy::parse("10.0.0.0/8, nonsense").is_err());
        assert!(Policy::parse("   ")
            .expect("empty is fine")
            .permits(address("8.8.8.8")));
    }

    #[test]
    fn documentation_ranges_are_not_public() {
        assert!(!is_public(address("198.51.100.7")));
        assert!(!is_public(address("203.0.113.7")));
        assert!(!is_public(address("2001:db8::1")));
    }
}
