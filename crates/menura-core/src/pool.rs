//! Channel pool: racing, RTT routing, per-origin stickiness.

use std::collections::HashMap;

pub const DEFAULT_CHANNELS: usize = 4;
pub const MAX_CHANNELS: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Channel {
    pub id: u8,
    pub rtt_micros: u32,
    pub inflight: u32,
    pub healthy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pool {
    channels: Vec<Channel>,
    sticky: HashMap<String, u8>,
}

impl Pool {
    pub fn new(count: usize) -> Self {
        let count = count.clamp(1, MAX_CHANNELS);
        let channels = (0..count)
            .map(|index| Channel {
                id: index as u8,
                rtt_micros: 0,
                inflight: 0,
                healthy: true,
            })
            .collect();
        Self {
            channels,
            sticky: HashMap::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.channels.len()
    }

    pub fn is_empty(&self) -> bool {
        self.channels.is_empty()
    }

    pub fn channel(&self, id: u8) -> Option<&Channel> {
        self.channels.iter().find(|channel| channel.id == id)
    }

    pub fn channel_mut(&mut self, id: u8) -> Option<&mut Channel> {
        self.channels.iter_mut().find(|channel| channel.id == id)
    }

    pub fn on_rtt_sample(&mut self, id: u8, micros: u32) {
        if let Some(channel) = self.channel_mut(id) {
            channel.rtt_micros = if channel.rtt_micros == 0 {
                micros
            } else {
                (channel.rtt_micros.saturating_mul(7) + micros) / 8
            };
        }
    }

    pub fn on_open_ok(&mut self, id: u8) {
        if let Some(channel) = self.channel_mut(id) {
            channel.healthy = true;
        }
    }

    pub fn on_open_failed(&mut self, id: u8) {
        if let Some(channel) = self.channel_mut(id) {
            channel.healthy = false;
            channel.inflight = 0;
        }
    }

    pub fn best(&self) -> Option<u8> {
        self.channels
            .iter()
            .filter(|channel| channel.healthy)
            .min_by_key(|channel| {
                let unknown = u8::from(channel.rtt_micros == 0);
                (unknown, channel.rtt_micros, channel.inflight, channel.id)
            })
            .map(|channel| channel.id)
    }

    pub fn pick(&mut self, origin: &str) -> Option<u8> {
        if let Some(id) = self.sticky.get(origin).copied() {
            if self.channel(id).is_some_and(|channel| channel.healthy) {
                return Some(id);
            }
        }
        let best = self.best()?;
        self.sticky.insert(origin.to_owned(), best);
        Some(best)
    }

    pub fn bind(&mut self, origin: &str, id: u8) {
        if self.channel(id).is_some() {
            self.sticky.insert(origin.to_owned(), id);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Race {
    ids: [u8; 2],
    winner: Option<u8>,
}

impl Race {
    pub const fn new(a: u8, b: u8) -> Self {
        Self {
            ids: [a, b],
            winner: None,
        }
    }

    pub fn on_open(&mut self, id: u8) -> bool {
        if self.winner.is_none() && self.ids.contains(&id) {
            self.winner = Some(id);
        }
        self.winner == Some(id)
    }

    pub const fn winner(&self) -> Option<u8> {
        self.winner
    }

    pub fn losers(&self) -> Vec<u8> {
        self.ids
            .iter()
            .copied()
            .filter(|id| Some(*id) != self.winner)
            .collect()
    }
}
