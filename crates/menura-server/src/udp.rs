//! UDP streams: one datagram per DATA packet, no credit, no replay.
//!
//! Stock WISP allows `CONNECT` type 0x02 and the relay used to refuse it. A UDP
//! stream is what DNS over the tunnel and QUIC to an origin need, and both are
//! a privacy browser's bread and butter: without it the resolver of the visitor
//! sees every name a page touches.
//!
//! Datagrams are not reliable, so there is no replay buffer and no acknowledge:
//! a lost datagram is the protocol's problem, not the relay's. Flow credit would
//! only queue datagrams that are stale by the time the credit returns, so it is
//! off, and the only bounds are the port allowlist, the egress policy, one
//! datagram size check and an idle timeout.

use std::sync::Arc;
use std::time::Duration;

use menura_core::{CloseReason, Policy, StreamId};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;

use crate::metrics::Stats;
use crate::session::SessionShared;
use crate::stream::{self, StreamCmd};

/// Largest payload a client may put in one DATA packet on a UDP stream.
///
/// 65507 is the largest IPv4 UDP payload; anything above it cannot be a
/// datagram and is refused per stream instead of failing at the syscall.
pub const MAX_DATAGRAM: usize = 65507;

/// What a UDP stream needs to know before it starts.
pub struct UdpSpec {
    pub id: StreamId,
    pub host: String,
    pub port: u16,
    pub egress: Policy,
    pub idle: Duration,
    pub epoch: u64,
}

#[must_use]
pub fn datagram_fits(bytes: usize) -> bool {
    bytes > 0 && bytes <= MAX_DATAGRAM
}

pub fn spawn(session: Arc<SessionShared>, spec: UdpSpec, rx: mpsc::Receiver<StreamCmd>) {
    tokio::spawn(async move {
        if let Err(error) = run(session, spec, rx).await {
            eprintln!("udp stream ended: {error}");
        }
    });
}

async fn run(
    session: Arc<SessionShared>,
    spec: UdpSpec,
    mut cmd_rx: mpsc::Receiver<StreamCmd>,
) -> std::io::Result<()> {
    let stats = session.stats().clone();
    let addresses =
        match stream::allowed_addresses(&spec.host, spec.port, &spec.egress, &stats).await {
            Ok(addresses) => addresses,
            Err(reason) => {
                session.on_stream_closed(spec.epoch, spec.id, reason).await;
                return Ok(());
            }
        };
    let mut socket: Option<UdpSocket> = None;
    let mut reason = CloseReason::Unreachable;
    for address in addresses.into_iter().take(stream::CONNECT_ATTEMPTS) {
        let bind = if address.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        };
        let Ok(candidate) = UdpSocket::bind(bind).await else {
            continue;
        };
        match candidate.connect(address).await {
            Ok(()) => {
                socket = Some(candidate);
                break;
            }
            Err(_) => reason = CloseReason::Unreachable,
        }
    }
    let Some(socket) = socket else {
        session.on_stream_closed(spec.epoch, spec.id, reason).await;
        return Ok(());
    };
    // A UDP stream gets its CONTINUE like any other, so a stock client's
    // handshake is satisfied, but datagrams carry no credit: the stream is
    // marked open on the session side before the first DATA can arrive.
    session.on_stream_open(spec.id, 0, false).await;

    let mut inbound = vec![0u8; MAX_DATAGRAM];
    loop {
        tokio::select! {
            command = cmd_rx.recv() => match command {
                Some(StreamCmd::Data(payload)) => {
                    if !datagram_fits(payload.len()) {
                        reason = CloseReason::ClientError;
                        break;
                    }
                    if socket.send(&payload).await.is_err() {
                        reason = CloseReason::NetworkError;
                        break;
                    }
                    Stats::add(&stats.datagrams_up, 1);
                }
                Some(StreamCmd::Close) | Some(StreamCmd::Abort(_)) | None => {
                    reason = CloseReason::Voluntary;
                    break;
                }
                Some(StreamCmd::Window(_) | StreamCmd::Replay(_) | StreamCmd::Ack | StreamCmd::HalfClose) => {}
            },
            received = socket.recv(&mut inbound) => match received {
                Ok(0) => {}
                Ok(bytes) => {
                    Stats::add(&stats.datagrams_down, 1);
                    session.emit_data(spec.id, inbound[..bytes].to_vec()).await;
                }
                Err(_) => {
                    reason = CloseReason::NetworkError;
                    break;
                }
            },
            // Recreated every turn, so it measures silence and not total age.
            _ = tokio::time::sleep(spec.idle) => {
                reason = CloseReason::TransferTimeout;
                break;
            }
        }
    }
    session.on_stream_closed(spec.epoch, spec.id, reason).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{datagram_fits, MAX_DATAGRAM};

    #[test]
    fn a_datagram_has_a_lower_and_an_upper_bound() {
        assert!(!datagram_fits(0));
        assert!(datagram_fits(1));
        assert!(datagram_fits(512));
        assert!(datagram_fits(MAX_DATAGRAM));
        assert!(!datagram_fits(MAX_DATAGRAM + 1));
    }
}
