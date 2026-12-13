//! Upstream socket tasks: byte accounting, credit, offsets.

use std::sync::Arc;
use std::time::Duration;

use menura_core::{CloseReason, Priority, StreamId};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Mutex};
use tokio::time::timeout;

use crate::session::SessionShared;

/// Bytes kept per stream so a resumed client can be caught up from its offset.
const REPLAY_CAP: usize = 256 * 1024;
/// How many upstream bytes may go unacknowledged. The client keeps everything
/// after the last ack so a reconnect can resend exactly the missing tail.
const ACK_EVERY: u64 = 64 * 1024;

#[derive(Debug)]
pub enum StreamCmd {
    Data(Vec<u8>),
    Window(u32),
    Replay(u64),
    /// Acknowledge what has been written upstream, once everything queued before
    /// this command is on the wire. That ordering makes the resend point exact.
    Ack,
    Close,
}

pub struct Offsets {
    pub recv: u64,
    pub send: u64,
}

pub struct StreamHandle {
    pub cmd: mpsc::Sender<StreamCmd>,
    pub priority: Priority,
    pub offsets: Arc<Mutex<Offsets>>,
    /// Bumped on every CONNECT for this stream id. A task only reports a close
    /// if it still owns the id, so a reused id is not killed by the previous
    /// stream's shutdown.
    pub epoch: u64,
}

pub struct StreamSpec {
    pub id: StreamId,
    pub host: String,
    pub port: u16,
    pub window: u32,
    pub flow: bool,
}

/// Byte range to re-emit for a client that resumes at `offset`.
///
/// `None` means the offset is older than the replay buffer or ahead of what was
/// sent, so the missing bytes are gone and the stream has to be closed instead
/// of silently skipping them.
fn replay_window(offset: u64, sent: u64, buffered: usize) -> Option<(usize, usize)> {
    let start = sent.saturating_sub(buffered as u64);
    if offset < start || offset > sent {
        return None;
    }
    let skip = (offset - start) as usize;
    Some((skip, buffered - skip))
}

/// Starts the upstream task. The caller inserts the matching [`StreamHandle`]
/// into the session before calling this, so a stream that opens and closes
/// immediately always finds itself in the map.
pub fn spawn(
    session: Arc<SessionShared>,
    spec: StreamSpec,
    rx: mpsc::Receiver<StreamCmd>,
    offsets: Arc<Mutex<Offsets>>,
    epoch: u64,
) {
    tokio::spawn(async move {
        if let Err(error) = run(session, spec, rx, offsets, epoch).await {
            eprintln!("stream ended: {error}");
        }
    });
}

/// Adds returned credit without letting a peer inflate the window it was
/// granted. Without the clamp a client can hand itself an unlimited window and
/// make the relay buffer upstream bytes forever.
fn add_credit(credit: u32, extra: u32, window: u32) -> u32 {
    credit.saturating_add(extra).min(window.max(1))
}

fn connect_reason(error: &std::io::Error) -> CloseReason {
    match error.kind() {
        std::io::ErrorKind::ConnectionRefused => CloseReason::Refused,
        std::io::ErrorKind::TimedOut => CloseReason::ConnectTimeout,
        _ => CloseReason::Unreachable,
    }
}

async fn run(
    session: Arc<SessionShared>,
    spec: StreamSpec,
    mut cmd_rx: mpsc::Receiver<StreamCmd>,
    offsets: Arc<Mutex<Offsets>>,
    epoch: u64,
) -> std::io::Result<()> {
    let socket = match timeout(
        Duration::from_secs(15),
        TcpStream::connect((spec.host.as_str(), spec.port)),
    )
    .await
    {
        Ok(Ok(socket)) => socket,
        Ok(Err(error)) => {
            session
                .on_stream_closed(epoch, spec.id, connect_reason(&error))
                .await;
            return Ok(());
        }
        Err(_) => {
            session
                .on_stream_closed(epoch, spec.id, CloseReason::ConnectTimeout)
                .await;
            return Ok(());
        }
    };
    let _ = socket.set_nodelay(true);
    let (mut reader, mut writer) = socket.into_split();
    session
        .on_stream_open(spec.id, spec.window, spec.flow)
        .await;

    let mut credit = if spec.flow { spec.window } else { u32::MAX };
    let mut replay: std::collections::VecDeque<u8> = std::collections::VecDeque::new();
    let mut buffer = vec![0u8; 16 * 1024];
    let mut closed = false;
    let mut reason = CloseReason::Voluntary;
    let mut last_ack: u64 = 0;
    loop {
        if closed {
            break;
        }
        tokio::select! {
            biased;
            command = cmd_rx.recv() => match command {
                Some(StreamCmd::Data(data)) => {
                    if writer.write_all(&data).await.is_err() {
                        reason = CloseReason::NetworkError;
                        closed = true;
                    } else {
                        let applied = {
                            let mut offsets = offsets.lock().await;
                            offsets.send += data.len() as u64;
                            offsets.send
                        };
                        if applied - last_ack >= ACK_EVERY {
                            last_ack = applied;
                            session.ack(spec.id, applied).await;
                        }
                    }
                }
                Some(StreamCmd::Window(extra)) => {
                    if spec.flow {
                        credit = add_credit(credit, extra, spec.window);
                    }
                }
                Some(StreamCmd::Ack) => {
                    let applied = offsets.lock().await.send;
                    session.ack(spec.id, applied).await;
                }
                Some(StreamCmd::Replay(offset)) => {
                    let sent = offsets.lock().await.recv;
                    match replay_window(offset, sent, replay.len()) {
                        Some((skip, len)) => {
                            if len > 0 {
                                let bytes: Vec<u8> = replay.iter().skip(skip).copied().collect();
                                session.emit_data(spec.id, bytes).await;
                            }
                        }
                        None => {
                            reason = CloseReason::Unreachable;
                            closed = true;
                        }
                    }
                }
                Some(StreamCmd::Close) | None => {
                    closed = true;
                }
            },
            read = reader.read(&mut buffer), if credit > 0 => match read {
                Ok(0) => closed = true,
                Ok(read) => {
                    let chunk = buffer[..read].to_vec();
                    offsets.lock().await.recv += read as u64;
                    credit = credit.saturating_sub(read as u32);
                    replay.extend(chunk.iter().copied());
                    while replay.len() > REPLAY_CAP {
                        replay.pop_front();
                    }
                    session.emit_data(spec.id, chunk).await;
                }
                Err(_) => {
                    reason = CloseReason::NetworkError;
                    closed = true;
                }
            }
        }
    }
    session.on_stream_closed(epoch, spec.id, reason).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{add_credit, replay_window};

    #[test]
    fn credit_cannot_grow_past_the_window() {
        assert_eq!(add_credit(1024, 1024, 4096), 2048);
        assert_eq!(add_credit(4096, 4096, 4096), 4096);
        assert_eq!(add_credit(u32::MAX, u32::MAX, 4096), 4096);
    }

    #[test]
    fn replay_window_covers_the_requested_offset() {
        assert_eq!(replay_window(90, 100, 100), Some((90, 10)));
        assert_eq!(replay_window(100, 100, 100), Some((100, 0)));
        assert_eq!(replay_window(100, 100, 40), Some((40, 0)));
    }

    #[test]
    fn replay_window_rejects_offsets_older_than_the_buffer() {
        assert_eq!(replay_window(10, 100, 40), None);
    }

    #[test]
    fn replay_window_rejects_offsets_ahead_of_the_send_position() {
        assert_eq!(replay_window(101, 100, 40), None);
    }
}
