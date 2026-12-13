//! Per-stream send credit, driven by CONTINUE packets.

use crate::codec::{CloseReason, StreamId, StreamType};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamState {
    pub id: StreamId,
    pub kind: StreamType,
    credit: u32,
    closed: Option<CloseReason>,
}

impl StreamState {
    pub const fn new(id: StreamId, kind: StreamType, initial_credit: u32) -> Self {
        Self {
            id,
            kind,
            credit: initial_credit,
            closed: None,
        }
    }

    pub const fn credit(&self) -> u32 {
        self.credit
    }

    pub const fn is_closed(&self) -> bool {
        self.closed.is_some()
    }

    pub const fn close_reason(&self) -> Option<CloseReason> {
        self.closed
    }

    pub const fn can_send(&self) -> bool {
        if self.closed.is_some() {
            return false;
        }
        match self.kind {
            StreamType::Udp => true,
            StreamType::Tcp => self.credit > 0,
        }
    }

    pub fn on_continue(&mut self, buffer_remaining: u32) {
        if self.kind == StreamType::Tcp && self.closed.is_none() {
            self.credit = buffer_remaining;
        }
    }

    pub fn on_data_sent(&mut self) {
        if self.kind == StreamType::Tcp {
            self.credit = self.credit.saturating_sub(1);
        }
    }

    pub fn close(&mut self, reason: CloseReason) {
        if self.closed.is_none() {
            self.closed = Some(reason);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tcp(credit: u32) -> StreamState {
        StreamState::new(StreamId(1), StreamType::Tcp, credit)
    }

    #[test]
    fn credit_blocks_then_reopens_on_continue() {
        let mut stream = tcp(1);
        assert!(stream.can_send());
        stream.on_data_sent();
        assert_eq!(stream.credit(), 0);
        assert!(!stream.can_send());
        stream.on_continue(4);
        assert_eq!(stream.credit(), 4);
        assert!(stream.can_send());
    }

    #[test]
    fn data_without_credit_does_not_underflow() {
        let mut stream = tcp(0);
        stream.on_data_sent();
        assert_eq!(stream.credit(), 0);
    }

    #[test]
    fn udp_ignores_credit() {
        let mut stream = StreamState::new(StreamId(2), StreamType::Udp, 0);
        stream.on_data_sent();
        stream.on_continue(0);
        assert!(stream.can_send());
    }

    #[test]
    fn close_is_sticky_and_blocks_sends() {
        let mut stream = tcp(8);
        stream.close(CloseReason::Voluntary);
        stream.close(CloseReason::Blocked);
        assert_eq!(stream.close_reason(), Some(CloseReason::Voluntary));
        assert!(!stream.can_send());
    }
}
