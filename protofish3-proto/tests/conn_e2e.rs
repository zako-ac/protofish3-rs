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

#[test]
fn dual_xfer_recovers_dropped_tail_datagram_via_nack() {
    // The last datagram is dropped, so `highest_seen` never reaches `final_seq`.
    // The receiver must still NACK the tail seq once `XferEnd` arrives.
    let mut sim = Simulator::new(ProtofishConfig {
        initial_backpressure_credits: 32,
        ..ProtofishConfig::default()
    });
    sim.drop_datagrams = vec![4]; // drop the 5th datagram (seq 5)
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
    assert!(xfer_ended, "FPV must complete after tail retrans");
}

#[test]
fn dual_xfer_buffers_datagrams_that_race_ahead_of_xferstart() {
    // Simulate quinn's real path: datagrams can be delivered to the receiver
    // before the `XferStart` stream frame is processed. The proto must buffer
    // them and replay on `recv_xfer_start` rather than silently dropping.
    use std::time::Instant;
    use protofish3_proto::transport::{TransportCmd, TransportEvent};

    let mut sim = Simulator::new(ProtofishConfig {
        initial_backpressure_credits: 32,
        ..ProtofishConfig::default()
    });
    complete_handshake(&mut sim);
    let chan = sim.client.handshake_chan().unwrap();

    sim.client.start_xfer(chan, XferMode::Dual).unwrap();
    for i in 0..3u8 {
        sim.client.send_xfer_data(chan, vec![i, i, i, i]).unwrap();
    }

    // Drain the client's transport queue and feed DATAGRAMS to the server
    // BEFORE the XferStart stream write.
    let now = Instant::now();
    let mut stream_writes: Vec<(_, _)> = Vec::new();
    let mut datagrams: Vec<Vec<u8>> = Vec::new();
    while let Some(cmd) = sim.client.poll_transport() {
        match cmd {
            TransportCmd::WriteStream { id, data, .. } => stream_writes.push((id, data)),
            TransportCmd::WriteDatagram { data } => datagrams.push(data),
            other => panic!("unexpected: {:?}", other),
        }
    }
    for data in &datagrams {
        sim.server
            .handle_transport_event(now, TransportEvent::DatagramReceived { data })
            .unwrap();
    }
    for (id, data) in stream_writes {
        sim.server
            .handle_transport_event(
                now,
                TransportEvent::StreamReadable {
                    id,
                    data: data.as_slice(),
                },
            )
            .unwrap();
    }
    sim.pump();
    while let Some(ev) = sim.server.poll_app_event() {
        sim.server_events.push(ev);
    }

    let recv: Vec<Vec<u8>> = sim
        .server_events
        .iter()
        .filter_map(|e| match e {
            AppEvent::XferData { data, .. } => Some(data.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        recv.len(),
        3,
        "all datagrams must be delivered even though they raced XferStart"
    );
}

#[test]
fn dual_xfer_recovers_when_all_datagrams_dropped_until_xferend() {
    // Every datagram is dropped, so the receiver observes nothing on the
    // datagram path before `XferEnd` arrives. The NACK driven by
    // `expected_final_seq` must still kick in and trigger full retrans on the
    // reliable stream.
    let mut sim = Simulator::new(ProtofishConfig {
        initial_backpressure_credits: 32,
        ..ProtofishConfig::default()
    });
    sim.drop_datagrams = vec![0, 1, 2, 3, 4];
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
    assert!(xfer_ended, "FPV must complete via full retrans path");
}
