mod common;

use std::collections::HashMap;

use common::Simulator;
use protofish3_proto::{AppEvent, ChanId, ProtofishConfig};

#[test]
fn handshake_accept_completes_both_sides() {
    let mut sim = Simulator::new(ProtofishConfig::default());
    let mut headers = HashMap::new();
    headers.insert("auth".to_string(), "token-xyz".to_string());

    let chan = sim.client.open_chan(headers.clone()).unwrap();
    sim.pump();

    let req = sim
        .server_events
        .iter()
        .find_map(|e| match e {
            AppEvent::HandshakeRequested { id, headers } => Some((*id, headers.clone())),
            _ => None,
        })
        .expect("server should see handshake request");
    let (server_chan, recv_headers) = req;
    assert_eq!(recv_headers, headers);

    let mut res_headers = HashMap::new();
    res_headers.insert("session".to_string(), "abc".to_string());
    sim.server
        .accept_handshake(server_chan, true, res_headers.clone())
        .unwrap();
    sim.pump();

    let client_completed = sim
        .client_events
        .iter()
        .find_map(|e| match e {
            AppEvent::HandshakeCompleted {
                id,
                accepted,
                headers,
            } if *id == chan => Some((*accepted, headers.clone())),
            _ => None,
        })
        .expect("client must see HandshakeCompleted");
    assert!(client_completed.0);
    assert_eq!(client_completed.1, res_headers);

    assert_eq!(server_chan, ChanId(1));
    assert_eq!(chan, ChanId(1));
}

#[test]
fn handshake_reject_closes_conn() {
    let mut sim = Simulator::new(ProtofishConfig::default());
    let _chan = sim.client.open_chan(HashMap::new()).unwrap();
    sim.pump();

    let server_chan = sim
        .server_events
        .iter()
        .find_map(|e| match e {
            AppEvent::HandshakeRequested { id, .. } => Some(*id),
            _ => None,
        })
        .expect("server should see handshake request");

    sim.server
        .accept_handshake(server_chan, false, HashMap::new())
        .unwrap();
    sim.pump();

    let closed = sim
        .client_events
        .iter()
        .any(|e| matches!(e, AppEvent::ConnectionClosed { .. }));
    assert!(closed, "client should see connection closed after reject");
}
