mod frame;
use frame::*;

pub mod types;
pub use types::*;

pub mod config;
pub use config::*;

pub mod error;
pub use error::*;

use std::{
    collections::{HashMap, VecDeque},
    time::Instant,
};

use crate::StreamId;

pub enum TransportEvent<'a> {
    BiStreamOpened { id: StreamId },
    StreamReadable { id: StreamId, data: &'a [u8] },
    StreamWritable { id: StreamId }, // backpressure relieved
    StreamClosed { id: StreamId, code: u64 },
    DatagramReceived { data: &'a [u8] },
    ConnectionClosed { code: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Client,
    Server,
}

#[derive(Debug, Clone)]
pub struct StreamState {
    pub write_buffer: Vec<u8>,
    pub read_buffer: Vec<u8>,
}

pub struct Conn {
    role: Role, // Client or Server
    streams: HashMap<StreamId, StreamState>,
    pending_io: VecDeque<TransportCmd>, // what you want QUIC to do
    events: VecDeque<AppEvent>,         // what your app should react to
    next_timeout: Option<Instant>,
    config: ProtofishConfig,
}

/// Commands you emit *to* the QUIC layer. The caller executes these
/// against whatever real QUIC implementation it wired up.
pub enum TransportCmd {
    WriteStream {
        id: StreamId,
        data: Vec<u8>,
        fin: bool,
    },
    CloseStream {
        id: StreamId,
        code: u64,
    },
    WriteDatagram {
        data: Vec<u8>,
    },
    Close {
        code: u64,
    },
}

/// Events you emit *up* to the application.
pub enum AppEvent {
    /// Stream opened by peer.
    StreamOpened {
        id: StreamId,
    },
    UnrelStreamReadable {
        id: StreamId,
        data: Vec<u8>,
    },
    RelStreamReadable {
        id: StreamId,
        data: Vec<u8>,
    },
    StreamWritable {
        id: StreamId,
    },
    StreamClosed {
        id: StreamId,
        code: u64,
    },
}

impl Conn {
    pub fn new(role: Role, config: ProtofishConfig) -> Self {
        Self {
            role,
            streams: HashMap::new(),
            pending_io: VecDeque::new(),
            events: VecDeque::new(),
            next_timeout: None,
            config,
        }
    }

    // --- inputs ---
    pub fn handle_transport_event(
        &mut self,
        now: Instant,
        ev: TransportEvent,
    ) -> crate::Result<()> {
        match ev {
            TransportEvent::BiStreamOpened { id } => {
                self.streams.insert(
                    id,
                    StreamState {
                        write_buffer: vec![],
                        read_buffer: vec![],
                    },
                );

                self.events.push_back(AppEvent::StreamOpened { id });
            }
            TransportEvent::StreamReadable { id, data } => {
                if let Some(stream) = self.streams.get_mut(&id) {
                    stream.read_buffer.extend_from_slice(data);
                } else {
                    return Err(crate::Error::Unreachable(format!(
                        "Received StreamReadable for unknown stream id {id:?}"
                    )));
                }
            }
            TransportEvent::StreamWritable { id } => {
                // maybe emit an AppEvent::StreamWritable here?
            }
            TransportEvent::StreamClosed { id, code } => {
                self.streams.remove(&id);

                self.events.push_back(AppEvent::StreamClosed { id, code });
            }
            TransportEvent::DatagramReceived { data } => {
                // maybe emit an AppEvent::DatagramReceived here?
            }
            TransportEvent::ConnectionClosed { code } => {
                self.streams.clear();
                // maybe emit an AppEvent::ConnectionClosed here?
            }
        }

        Ok(())
    }

    pub fn handle_timeout(&mut self, now: Instant) -> crate::Result<()> {
        todo!()
    }

    // --- outputs (caller drains these) ---
    pub fn poll_transport(&mut self) -> Option<TransportCmd> {
        self.pending_io.pop_front()
    }
    pub fn poll_app_event(&mut self) -> Option<AppEvent> {
        self.events.pop_front()
    }

    pub fn poll_timeout(&mut self) -> Option<Instant> {
        self.next_timeout
    }
}
