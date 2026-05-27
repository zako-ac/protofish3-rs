mod common;

use std::collections::HashMap;

use common::Simulator;
use protofish3_proto::{AppEvent, ProtofishConfig, XferMode};

fn complete_handshake(sim: &mut Simulator) {
    let _chan = sim.client.open_chan(HashMap::new()).unwrap();
    sim.pump();
    let server_chan = sim
        .server_events
        .iter()
        .find_map(|e| match e {
            AppEvent::HandshakeRequested { id, .. } => Some(*id),
            _ => None,
        })
        .unwrap();
    sim.server
        .accept_handshake(server_chan, true, HashMap::new())
        .unwrap();
    sim.pump();
    sim.client_events.clear();
    sim.server_events.clear();
}

fn run_xfer(mode: XferMode) -> Vec<Vec<u8>> {
    let mut sim = Simulator::new(ProtofishConfig {
        initial_backpressure_credits: 32,
        ..ProtofishConfig::default()
    });
    complete_handshake(&mut sim);
    let chan = sim.client.handshake_chan().unwrap();

    sim.client.start_xfer(chan, mode).unwrap();
    sim.pump();

    let payloads: Vec<Vec<u8>> = (0..5).map(|i| vec![i as u8; 4]).collect();
    for p in &payloads {
        sim.client.send_xfer_data(chan, p.clone()).unwrap();
    }
    sim.client.end_xfer(chan).unwrap();
    sim.pump();

    let recv: Vec<Vec<u8>> = sim
        .server_events
        .iter()
        .filter_map(|e| match e {
            AppEvent::XferData { data, .. } => Some(data.clone()),
            _ => None,
        })
        .collect();
    recv
}

#[test]
fn rel_xfer_delivers_in_order() {
    let received = run_xfer(XferMode::Rel);
    let expected: Vec<Vec<u8>> = (0..5).map(|i| vec![i as u8; 4]).collect();
    assert_eq!(received, expected);
}

#[test]
fn unrel_xfer_delivers_with_no_loss() {
    let received = run_xfer(XferMode::Unrel);
    assert_eq!(received.len(), 5);
}

#[test]
fn dual_xfer_recovers_dropped_datagram_via_nack() {
    let mut sim = Simulator::new(ProtofishConfig {
        initial_backpressure_credits: 32,
        ..ProtofishConfig::default()
    });
    sim.drop_datagrams = vec![1];
    complete_handshake(&mut sim);
    let chan = sim.client.handshake_chan().unwrap();

    sim.client.start_xfer(chan, XferMode::Dual).unwrap();
    sim.pump();
    for i in 0..5u8 {
        sim.client.send_xfer_data(chan, vec![i, i, i, i]).unwrap();
    }
    sim.client.end_xfer(chan).unwrap();
    sim.pump();

    let recv: Vec<Vec<u8>> = sim
        .server_events
        .iter()
        .filter_map(|e| match e {
            AppEvent::XferData { data, .. } => Some(data.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(recv.len(), 5);
    let xfer_ended = sim
        .server_events
        .iter()
        .any(|e| matches!(e, AppEvent::XferEnded { .. }));
    assert!(xfer_ended, "FPV must complete after retrans");
}
