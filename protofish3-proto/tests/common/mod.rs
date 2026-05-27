use std::time::Instant;

use protofish3_proto::transport::{TransportCmd, TransportEvent};
use protofish3_proto::{AppEvent, Conn, ProtofishConfig, Role};

pub struct Simulator {
    pub client: Conn,
    pub server: Conn,
    pub client_events: Vec<AppEvent>,
    pub server_events: Vec<AppEvent>,
    pub drop_datagrams: Vec<usize>,
    datagram_seen: usize,
}

impl Simulator {
    pub fn new(config: ProtofishConfig) -> Self {
        Self {
            client: Conn::new(Role::Client, config.clone()),
            server: Conn::new(Role::Server, config),
            client_events: Vec::new(),
            server_events: Vec::new(),
            drop_datagrams: Vec::new(),
            datagram_seen: 0,
        }
    }

    pub fn pump(&mut self) {
        let now = Instant::now();
        loop {
            let mut moved = false;
            while let Some(cmd) = self.client.poll_transport() {
                moved = true;
                self.deliver(cmd, now, true);
            }
            while let Some(cmd) = self.server.poll_transport() {
                moved = true;
                self.deliver(cmd, now, false);
            }
            while let Some(ev) = self.client.poll_app_event() {
                moved = true;
                self.client_events.push(ev);
            }
            while let Some(ev) = self.server.poll_app_event() {
                moved = true;
                self.server_events.push(ev);
            }
            if !moved {
                break;
            }
        }
    }

    fn deliver(&mut self, cmd: TransportCmd, now: Instant, from_client: bool) {
        let dst = if from_client {
            &mut self.server
        } else {
            &mut self.client
        };
        match cmd {
            TransportCmd::OpenBiStream { id } => {
                dst.handle_transport_event(now, TransportEvent::BiStreamOpened { id })
                    .unwrap();
            }
            TransportCmd::WriteStream { id, data, fin: _ } => {
                dst.handle_transport_event(
                    now,
                    TransportEvent::StreamReadable {
                        id,
                        data: data.as_slice(),
                    },
                )
                .unwrap();
            }
            TransportCmd::WriteDatagram { data } => {
                let idx = self.datagram_seen;
                self.datagram_seen += 1;
                if self.drop_datagrams.contains(&idx) {
                    return;
                }
                dst.handle_transport_event(
                    now,
                    TransportEvent::DatagramReceived {
                        data: data.as_slice(),
                    },
                )
                .unwrap();
            }
            TransportCmd::CloseStream { id, code } => {
                dst.handle_transport_event(now, TransportEvent::StreamClosed { id, code })
                    .unwrap();
            }
            TransportCmd::Close { code } => {
                dst.handle_transport_event(now, TransportEvent::ConnectionClosed { code })
                    .unwrap();
            }
        }
    }
}

