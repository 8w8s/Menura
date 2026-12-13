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

#[derive(Debug)]
pub enum StreamCmd {
    Data(Vec<u8>),
    Window(u32),
    Replay(u64),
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

pub fn spawn(session: Arc<SessionShared>, spec: StreamSpec) -> StreamHandle {
    let (tx, rx) = mpsc::channel(64);
    let offsets = Arc::new(Mutex::new(Offsets { recv: 0, send: 0 }));
    let task_offsets = offsets.clone();
    tokio::spawn(async move {
        if let Err(error) = run(session, spec, rx, task_offsets).await {
            eprintln!("stream ended: {error}");
        }
    });
    StreamHandle {
        cmd: tx,
        priority: Priority::Other,
        offsets,
    }
}

async fn run(
    session: Arc<SessionShared>,
    spec: StreamSpec,
    mut cmd_rx: mpsc::Receiver<StreamCmd>,
    offsets: Arc<Mutex<Offsets>>,
) -> std::io::Result<()> {
    let socket = timeout(
        Duration::from_secs(15),
        TcpStream::connect((spec.host.as_str(), spec.port)),
    )
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timeout"))??;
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
    loop {
        if closed {
            break;
        }
        tokio::select! {
            biased;
            command = cmd_rx.recv() => match command {
                Some(StreamCmd::Data(data)) => {
                    if writer.write_all(&data).await.is_err() {
                        break;
                    }
                    offsets.lock().await.send += data.len() as u64;
                }
                Some(StreamCmd::Window(extra)) => {
                    credit = credit.saturating_add(extra);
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
            read = reader.read(&mut buffer), if credit > 0 => {
                let read = read?;
                if read == 0 {
                    closed = true;
                } else {
                    let chunk = buffer[..read].to_vec();
                    offsets.lock().await.recv += read as u64;
                    credit = credit.saturating_sub(read as u32);
                    replay.extend(chunk.iter().copied());
                    while replay.len() > REPLAY_CAP {
                        replay.pop_front();
                    }
                    session.emit_data(spec.id, chunk).await;
                }
            }
        }
    }
    session.on_stream_closed(spec.id, reason).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::replay_window;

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
