//! Upstream socket tasks: byte accounting, credit, offsets.

use std::sync::Arc;
use std::time::Duration;

use menura_core::{CloseReason, Priority, StreamId};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Mutex};
use tokio::time::timeout;

use crate::session::SessionShared;

#[derive(Debug)]
pub enum StreamCmd {
    Data(Vec<u8>),
    Window(u32),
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
    let (mut reader, mut writer) = socket.into_split();
    session
        .on_stream_open(spec.id, spec.window, spec.flow)
        .await;

    let mut credit = if spec.flow { spec.window } else { u32::MAX };
    let mut buffer = vec![0u8; 16 * 1024];
    let mut closed = false;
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
                    session.emit_data(spec.id, chunk).await;
                }
            }
        }
    }
    session
        .on_stream_closed(spec.id, CloseReason::Voluntary)
        .await;
    Ok(())
}
