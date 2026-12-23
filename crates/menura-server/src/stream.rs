//! Upstream socket tasks: byte accounting, credit, offsets.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use menura_core::{CloseReason, Policy, Priority, StreamId};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::mpsc;
use tokio::time::timeout;

use crate::hints::Hints;
use crate::metrics::Stats;
use crate::session::SessionShared;

/// Bytes kept per stream so a resumed client can be caught up from its offset.
const REPLAY_CAP: usize = 256 * 1024;
/// How many upstream bytes may go unacknowledged. The client keeps everything
/// after the last ack so a reconnect can resend exactly the missing tail.
const ACK_EVERY: u64 = 64 * 1024;
/// One read from the upstream socket. 64 KiB matches the size the kernel is
/// happy to hand over and cuts the syscall and packet count of a bulk transfer
/// by four against the old 16 KiB.
const READ_CHUNK: usize = 64 * 1024;
/// How many resolved addresses to try before giving up.
pub(crate) const CONNECT_ATTEMPTS: usize = 4;
/// Request bytes a client may hand over before the relay answers CONTINUE.
///
/// Without this the extension is a licence to queue unbounded bytes for a host
/// that may never answer, and the command lane, not the origin, becomes the
/// limit. 64 KiB is one full request for anything a browser opens.
pub const EARLY_CAP: u64 = 64 * 1024;

/// Tracks the bytes a stream accepted before CONTINUE went out.
///
/// Once CONTINUE is on the wire the ordinary credit rules apply and this stops
/// counting, so the hot path is one relaxed load.
#[derive(Debug, Default)]
pub struct Early {
    bytes: AtomicU64,
    opened: AtomicBool,
    counted: AtomicBool,
}

impl Early {
    pub fn opened(&self) -> bool {
        self.opened.load(Ordering::Relaxed)
    }

    /// Takes some bytes before CONTINUE. False means the budget is spent.
    pub fn admit(&self, bytes: usize) -> bool {
        if self.opened() {
            return true;
        }
        let taken = self.bytes.fetch_add(bytes as u64, Ordering::Relaxed) + bytes as u64;
        taken <= EARLY_CAP
    }

    /// True once per stream, so operators count streams rather than packets.
    pub fn first(&self) -> bool {
        !self.counted.swap(true, Ordering::Relaxed)
    }

    pub fn mark_opened(&self) {
        self.opened.store(true, Ordering::Relaxed);
    }
}

#[derive(Debug)]
pub enum StreamCmd {
    Data(Vec<u8>),
    Window(u32),
    Replay(u64),
    /// Acknowledge what has been written upstream, once everything queued before
    /// this command is on the wire. That ordering makes the resend point exact.
    Ack,
    /// No more request bytes: half-close the origin so it sees EOF, then answer
    /// with the final applied offset. That answer is the delivery evidence.
    HalfClose,
    /// Stop now, with this reason.
    Abort(CloseReason),
    Close,
}

#[derive(Default)]
pub struct Offsets {
    pub recv: AtomicU64,
    pub send: AtomicU64,
}

pub struct StreamHandle {
    pub cmd: mpsc::Sender<StreamCmd>,
    pub early: Arc<Early>,
    pub priority: Priority,
    pub offsets: Arc<Offsets>,
    /// Bumped on every CONNECT for this stream id. A task only reports a close
    /// if it still owns the id, so a reused id is not killed by the previous
    /// stream's shutdown.
    pub epoch: u64,
    /// A datagram stream: no credit, no replay, no early data rule. A stock
    /// client writes on a UDP stream before CONTINUE, so the relay must accept
    /// that without NATIVE.
    pub udp: bool,
}

pub struct StreamSpec {
    pub id: StreamId,
    pub host: String,
    pub port: u16,
    pub window: u32,
    pub flow: bool,
    pub egress: Policy,
    pub hints: Option<Arc<Hints>>,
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

/// The replay buffer: the last `REPLAY_CAP` bytes of the upstream stream, kept
/// in a ring so appending a chunk is two slice copies instead of one push per
/// byte. A per-byte deque was the single largest cost in the relay's read path.
struct Replay {
    buffer: Vec<u8>,
    cap: usize,
    head: usize,
    len: usize,
}

impl Replay {
    fn new(capacity: usize) -> Self {
        Self {
            buffer: Vec::new(),
            cap: capacity.max(1),
            head: 0,
            len: 0,
        }
    }

    fn len(&self) -> usize {
        self.len
    }

    fn push(&mut self, bytes: &[u8]) {
        let capacity = self.cap;
        if bytes.is_empty() || capacity == 0 {
            return;
        }
        if self.buffer.len() < capacity {
            if self.len + bytes.len() <= capacity {
                self.buffer.extend_from_slice(bytes);
                self.len = self.buffer.len();
                return;
            }
            self.buffer.resize(capacity, 0);
        }
        let take = bytes.len().min(capacity);
        let source = &bytes[bytes.len() - take..];
        let tail = (self.head + self.len) % capacity;
        let first = (capacity - tail).min(take);
        self.buffer[tail..tail + first].copy_from_slice(&source[..first]);
        if first < take {
            self.buffer[..take - first].copy_from_slice(&source[first..]);
        }
        self.len += take;
        if self.len > capacity {
            let over = self.len - capacity;
            self.head = (self.head + over) % capacity;
            self.len = capacity;
        }
    }

    /// Everything buffered from `skip` bytes ago to the end, in order.
    fn copy_from_offset(&self, skip: usize) -> Vec<u8> {
        let skip = skip.min(self.len);
        let length = self.len - skip;
        if length == 0 {
            return Vec::new();
        }
        if self.buffer.len() < self.cap {
            return self.buffer[skip..self.len].to_vec();
        }
        let capacity = self.cap;
        let start = (self.head + skip) % capacity;
        let first = (capacity - start).min(length);
        let mut out = Vec::with_capacity(length);
        out.extend_from_slice(&self.buffer[start..start + first]);
        if first < length {
            out.extend_from_slice(&self.buffer[..length - first]);
        }
        out
    }
}

/// Starts the upstream task. The caller inserts the matching [`StreamHandle`]
/// into the session before calling this, so a stream that opens and closes
/// immediately always finds itself in the map.
pub fn spawn(
    session: Arc<SessionShared>,
    spec: StreamSpec,
    rx: mpsc::Receiver<StreamCmd>,
    offsets: Arc<Offsets>,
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

/// Resolves the target and keeps the addresses the egress policy allows.
///
/// The policy check has to happen after resolution: a hostname that points at
/// 127.0.0.1 or at 169.254.169.254 has to be refused the same way a literal one
/// is, and a name with several addresses must not sneak past because only the
/// first one was inspected. UDP streams go through this same gate.
pub(crate) async fn allowed_addresses(
    host: &str,
    port: u16,
    egress: &Policy,
    stats: &Stats,
) -> Result<Vec<SocketAddr>, CloseReason> {
    let Ok(resolved) = tokio::net::lookup_host((host, port)).await else {
        return Err(CloseReason::Unreachable);
    };
    let resolved: Vec<SocketAddr> = resolved.collect();
    if resolved.is_empty() {
        return Err(CloseReason::Unreachable);
    }
    let allowed: Vec<SocketAddr> = resolved
        .into_iter()
        .filter(|address| egress.permits(address.ip()))
        .collect();
    if allowed.is_empty() {
        Stats::add(&stats.blocked, 1);
        return Err(CloseReason::Blocked);
    }
    Ok(allowed)
}

async fn connect_upstream(spec: &StreamSpec, stats: &Stats) -> Result<TcpStream, CloseReason> {
    if let Some(hints) = &spec.hints {
        if let Some(socket) = hints.take(&spec.host, spec.port).await {
            Stats::add(&stats.hints_used, 1);
            return Ok(socket);
        }
    }
    let allowed: Vec<SocketAddr> = allowed_addresses(&spec.host, spec.port, &spec.egress, stats)
        .await?
        .into_iter()
        .take(CONNECT_ATTEMPTS)
        .collect();
    if allowed.len() == 1 {
        return match timeout(Duration::from_secs(15), TcpStream::connect(allowed[0])).await {
            Ok(Ok(socket)) => Ok(socket),
            Ok(Err(error)) => Err(connect_reason(&error)),
            Err(_) => Err(CloseReason::ConnectTimeout),
        };
    }
    let mut racing = FuturesUnordered::new();
    for (idx, address) in allowed.into_iter().enumerate() {
        racing.push(async move {
            if idx > 0 {
                tokio::time::sleep(Duration::from_millis(250 * idx as u64)).await;
            }
            timeout(Duration::from_secs(15), TcpStream::connect(address)).await
        });
    }
    let mut reason = CloseReason::Unreachable;
    while let Some(outcome) = racing.next().await {
        match outcome {
            Ok(Ok(socket)) => return Ok(socket),
            Ok(Err(error)) => reason = connect_reason(&error),
            Err(_) => reason = CloseReason::ConnectTimeout,
        }
    }
    Err(reason)
}

async fn run(
    session: Arc<SessionShared>,
    spec: StreamSpec,
    mut cmd_rx: mpsc::Receiver<StreamCmd>,
    offsets: Arc<Offsets>,
    epoch: u64,
) -> std::io::Result<()> {
    let stats = session.stats().clone();
    let socket = match connect_upstream(&spec, &stats).await {
        Ok(socket) => socket,
        Err(reason) => {
            session.on_stream_closed(epoch, spec.id, reason).await;
            return Ok(());
        }
    };
    let _ = socket.set_nodelay(true);
    let (mut reader, mut writer) = socket.into_split();
    session
        .on_stream_open(spec.id, spec.window, spec.flow)
        .await;

    let mut credit = if spec.flow { spec.window } else { u32::MAX };
    let mut replay = Replay::new(REPLAY_CAP);
    let mut buffer = vec![0u8; READ_CHUNK];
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
                        Stats::add(&stats.bytes_up, data.len() as u64);
                        let applied = offsets.send.fetch_add(data.len() as u64, Ordering::Relaxed)
                            + data.len() as u64;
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
                    let applied = offsets.send.load(Ordering::Relaxed);
                    session.ack(spec.id, applied).await;
                }
                Some(StreamCmd::HalfClose) => {
                    if writer.shutdown().await.is_err() {
                        reason = CloseReason::NetworkError;
                        closed = true;
                    } else {
                        // The origin has every request byte now: ack the exact
                        // count before the response arrives, so the client can
                        // tell "delivered" from "the socket died mid body".
                        let applied = offsets.send.load(Ordering::Relaxed);
                        session.ack(spec.id, applied).await;
                    }
                }
                Some(StreamCmd::Abort(why)) => {
                    reason = why;
                    closed = true;
                }
                Some(StreamCmd::Replay(offset)) => {
                    let sent = offsets.recv.load(Ordering::Relaxed);
                    match replay_window(offset, sent, replay.len()) {
                        Some((skip, len)) => {
                            if len > 0 {
                                let bytes = replay.copy_from_offset(skip);
                                Stats::add(&stats.bytes_down, bytes.len() as u64);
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
            read = reader.read(&mut buffer[..(credit as usize).min(READ_CHUNK)]), if credit > 0 => match read {
                Ok(0) => closed = true,
                Ok(read) => {
                    let chunk = buffer[..read].to_vec();
                    offsets.recv.fetch_add(read as u64, Ordering::Relaxed);
                    credit = credit.saturating_sub(read as u32);
                    replay.push(&chunk);
                    Stats::add(&stats.bytes_down, read as u64);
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
    use super::{add_credit, replay_window, Early, Replay, EARLY_CAP};

    #[test]
    fn early_admits_up_to_the_cap_and_refuses_the_rest() {
        let early = Early::default();
        assert!(early.admit(EARLY_CAP as usize - 512));
        assert!(early.admit(512));
        assert!(!early.admit(1), "one byte past the cap has to be refused");
        assert!(!early.opened());
    }

    #[test]
    fn early_stops_policing_once_continue_went_out() {
        let early = Early::default();
        assert!(early.admit(1024));
        early.mark_opened();
        assert!(early.opened());
        assert!(early.admit(EARLY_CAP as usize * 4));
    }

    #[test]
    fn early_counts_one_stream_not_one_packet() {
        let early = Early::default();
        assert!(early.first());
        assert!(!early.first());
    }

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

    #[test]
    fn the_ring_keeps_the_tail_in_order() {
        let mut replay = Replay::new(8);
        replay.push(b"abcd");
        replay.push(b"efgh");
        assert_eq!(replay.len(), 8);
        assert_eq!(replay.copy_from_offset(0), b"abcdefgh".to_vec());
        assert_eq!(replay.copy_from_offset(6), b"gh".to_vec());
        replay.push(b"ij");
        assert_eq!(replay.len(), 8);
        assert_eq!(replay.copy_from_offset(0), b"cdefghij".to_vec());
        assert_eq!(replay.copy_from_offset(8), Vec::<u8>::new());
    }

    #[test]
    fn the_ring_survives_a_chunk_larger_than_itself() {
        let mut replay = Replay::new(4);
        replay.push(b"0123456789");
        assert_eq!(replay.len(), 4);
        assert_eq!(replay.copy_from_offset(0), b"6789".to_vec());
        replay.push(b"ab");
        assert_eq!(replay.copy_from_offset(0), b"89ab".to_vec());
    }

    #[test]
    fn a_wrapped_ring_returns_a_contiguous_copy() {
        let mut replay = Replay::new(6);
        replay.push(b"aaa");
        replay.push(b"bbb");
        replay.push(b"ccc");
        // Buffer now holds the last six bytes, split across the wrap point.
        assert_eq!(replay.copy_from_offset(0), b"bbbccc".to_vec());
        assert_eq!(replay.copy_from_offset(3), b"ccc".to_vec());
        assert_eq!(replay.copy_from_offset(1), b"bbccc".to_vec());
    }
}
