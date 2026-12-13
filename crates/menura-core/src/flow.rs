//! Additive byte-credit flow control on top of stock CONTINUE packet credit.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteCredit {
    limit: u32,
    used: u32,
}

impl ByteCredit {
    pub const fn new(limit: u32) -> Self {
        Self { limit, used: 0 }
    }

    pub const fn limit(&self) -> u32 {
        self.limit
    }

    pub const fn available(&self) -> u32 {
        self.limit.saturating_sub(self.used)
    }

    pub fn on_window_update(&mut self, credit: u32) {
        self.limit = self.limit.saturating_add(credit);
    }

    pub const fn can_send(&self, bytes: usize) -> bool {
        bytes as u64 <= self.available() as u64
    }

    pub fn on_sent(&mut self, bytes: usize) {
        self.used = self
            .used
            .saturating_add(u32::try_from(bytes).unwrap_or(u32::MAX));
    }

    pub fn release(&mut self, bytes: u32) {
        self.used = self.used.saturating_sub(bytes);
    }
}
