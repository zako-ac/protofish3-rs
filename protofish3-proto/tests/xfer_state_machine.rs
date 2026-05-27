use protofish3_proto::ProtofishConfig;
use protofish3_proto::xfer::gap_tracker::GapTracker;
use protofish3_proto::xfer::receiver::XferReceiver;
use protofish3_proto::xfer::retrans_buffer::RetransBuffer;
use protofish3_proto::xfer::sender::XferSender;
use protofish3_proto::xfer::state::XferState;
use protofish3_proto::{SequenceNumber, XferMode};

fn cfg() -> ProtofishConfig {
    ProtofishConfig {
        initial_backpressure_credits: 4,
        max_retransmission_buffer_size: 16,
        xfer_credit_update_batch_size: Some(2),
        ..ProtofishConfig::default()
    }
}

#[test]
fn sender_assigns_sequential_seqs_and_consumes_credits() {
    let mut s = XferSender::new(XferMode::Rel, &cfg());
    let (seq1, _) = s.produce_chunk(vec![1, 2, 3]).unwrap();
    let (seq2, _) = s.produce_chunk(vec![4, 5, 6]).unwrap();
    let (seq3, _) = s.produce_chunk(vec![7, 8, 9]).unwrap();
    assert_eq!(seq1, SequenceNumber(1));
    assert_eq!(seq2, SequenceNumber(2));
    assert_eq!(seq3, SequenceNumber(3));
    assert_eq!(s.credits(), 1);
}

#[test]
fn sender_retrans_buffer_drains_on_ack() {
    let mut s = XferSender::new(XferMode::Rel, &cfg());
    for i in 1..=4 {
        let _ = s.produce_chunk(vec![i as u8]).unwrap();
    }
    assert_eq!(s.retrans_len(), 4);
    s.on_ack(SequenceNumber(2));
    assert_eq!(s.retrans_len(), 2);
    s.on_ack(SequenceNumber(4));
    assert_eq!(s.retrans_len(), 0);
}

#[test]
fn sender_finalize_records_last_seq() {
    let mut s = XferSender::new(XferMode::Dual, &cfg());
    let _ = s.produce_chunk(vec![0]).unwrap();
    let _ = s.produce_chunk(vec![0]).unwrap();
    let final_seq = s.finalize();
    assert_eq!(final_seq, SequenceNumber(2));
    assert_eq!(s.final_seq(), Some(SequenceNumber(2)));
}

#[test]
fn gap_tracker_advances_contiguous_prefix_in_order() {
    let mut g = GapTracker::new();
    g.observe(SequenceNumber(1));
    g.observe(SequenceNumber(2));
    g.observe(SequenceNumber(3));
    assert_eq!(g.contiguous_prefix(), SequenceNumber(3));
    assert!(g.missing_below_highest().is_empty());
}

#[test]
fn gap_tracker_detects_missing() {
    let mut g = GapTracker::new();
    g.observe(SequenceNumber(1));
    g.observe(SequenceNumber(2));
    g.observe(SequenceNumber(5));
    assert_eq!(g.contiguous_prefix(), SequenceNumber(2));
    assert_eq!(
        g.missing_below_highest(),
        vec![SequenceNumber(3), SequenceNumber(4)]
    );
}

#[test]
fn gap_tracker_collapses_after_fill() {
    let mut g = GapTracker::new();
    g.observe(SequenceNumber(1));
    g.observe(SequenceNumber(3));
    g.observe(SequenceNumber(4));
    g.observe(SequenceNumber(2));
    assert_eq!(g.contiguous_prefix(), SequenceNumber(4));
    assert!(g.missing_below_highest().is_empty());
}

#[test]
fn receiver_fpv_blocks_until_contiguous_reaches_final() {
    let mut r = XferReceiver::new(XferMode::Unrel, &cfg());
    r.observe_seq(SequenceNumber(1));
    r.observe_seq(SequenceNumber(3));
    r.set_expected_final_seq(SequenceNumber(3));
    assert!(!r.fpv_complete());
    r.observe_seq(SequenceNumber(2));
    assert!(r.fpv_complete());
}

#[test]
fn receiver_nacks_tail_when_final_seq_known() {
    let mut r = XferReceiver::new(XferMode::Dual, &cfg());
    r.observe_seq(SequenceNumber(1));
    r.observe_seq(SequenceNumber(2));
    r.set_expected_final_seq(SequenceNumber(5));
    assert_eq!(
        r.missing_seqs(),
        vec![SequenceNumber(3), SequenceNumber(4), SequenceNumber(5)]
    );
}

#[test]
fn receiver_no_tail_nack_before_final_seq() {
    let mut r = XferReceiver::new(XferMode::Dual, &cfg());
    r.observe_seq(SequenceNumber(1));
    r.observe_seq(SequenceNumber(2));
    assert!(r.missing_seqs().is_empty());
}

#[test]
fn receiver_nacks_when_no_datagrams_observed() {
    let mut r = XferReceiver::new(XferMode::Dual, &cfg());
    r.set_expected_final_seq(SequenceNumber(3));
    assert_eq!(
        r.missing_seqs(),
        vec![SequenceNumber(1), SequenceNumber(2), SequenceNumber(3)]
    );
}

#[test]
fn gap_tracker_missing_up_to_includes_unobserved_tail() {
    let mut g = GapTracker::new();
    g.observe(SequenceNumber(1));
    g.observe(SequenceNumber(2));
    assert_eq!(
        g.missing_up_to(SequenceNumber(5)),
        vec![SequenceNumber(3), SequenceNumber(4), SequenceNumber(5)]
    );
}

#[test]
fn gap_tracker_missing_up_to_handles_no_observations() {
    let g = GapTracker::new();
    assert_eq!(
        g.missing_up_to(SequenceNumber(3)),
        vec![SequenceNumber(1), SequenceNumber(2), SequenceNumber(3)]
    );
}

#[test]
fn receiver_batches_credits() {
    let mut r = XferReceiver::new(XferMode::Rel, &cfg());
    r.grant_app_credits(1);
    assert_eq!(r.drain_credit_announcement(), 0);
    r.grant_app_credits(1);
    assert_eq!(r.drain_credit_announcement(), 2);
    r.grant_app_credits(1);
    assert_eq!(r.drain_credit_announcement(), 0);
    assert_eq!(r.force_flush_credits(), 1);
}

#[test]
fn retrans_buffer_overflow() {
    let mut b = RetransBuffer::new(2);
    b.insert(SequenceNumber(1), vec![0]).unwrap();
    b.insert(SequenceNumber(2), vec![0]).unwrap();
    let err = b.insert(SequenceNumber(3), vec![0]).unwrap_err();
    assert!(matches!(
        err,
        protofish3_proto::Error::RetransBufferOverflow
    ));
}

#[test]
fn xfer_state_transitions() {
    assert!(XferState::Transfering.is_active());
    assert!(XferState::Transfering.can_send_data());
    assert!(XferState::Transfering.can_retrans());
    assert!(XferState::Finalizing.is_active());
    assert!(!XferState::Finalizing.can_send_data());
    assert!(XferState::Finalizing.can_retrans());
    assert!(!XferState::Done.is_active());
    assert!(!XferState::Done.can_send_data());
    assert!(!XferState::Done.can_retrans());
}
