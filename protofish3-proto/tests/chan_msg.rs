mod common;

use std::collections::HashMap;

use common::Simulator;
use protofish3_proto::{AppEvent, ProtofishConfig, XferMode};

fn complete_handshake(sim: &mut Simulator) {
    let chan = sim.client.open_chan(HashMap::new()).unwrap();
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
    assert_eq!(chan, server_chan);
}

#[test]
fn msg_can_interleave_with_rel_xfer() {
    let mut sim = Simulator::new(ProtofishConfig {
        initial_backpressure_credits: 8,
        ..ProtofishConfig::default()
    });
    complete_handshake(&mut sim);
    let chan = sim.client.handshake_chan().unwrap();

    sim.client.start_xfer(chan, XferMode::Rel).unwrap();
    sim.client.send_xfer_data(chan, vec![1, 2, 3]).unwrap();
    sim.client.send_msg(chan, vec![0xAA, 0xBB]).unwrap();
    sim.client.send_xfer_data(chan, vec![4, 5, 6]).unwrap();
    sim.pump();

    let msgs: Vec<Vec<u8>> = sim
        .server_events
        .iter()
        .filter_map(|e| match e {
            AppEvent::MsgReceived { data, .. } => Some(data.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(msgs, vec![vec![0xAA, 0xBB]]);

    let xfer_chunks: Vec<Vec<u8>> = sim
        .server_events
        .iter()
        .filter_map(|e| match e {
            AppEvent::XferData { data, .. } => Some(data.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(xfer_chunks, vec![vec![1, 2, 3], vec![4, 5, 6]]);
}
