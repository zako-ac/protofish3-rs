use std::collections::HashMap;

use proptest::collection::{hash_map, vec as pvec};
use proptest::prelude::*;
use protofish3_proto::codec::{
    decode_datagram_packet, decode_stream_frame, encode_datagram_packet, encode_stream_frame,
};
use protofish3_proto::frame::{
    Ack, DatagramPacket, HandshakeReq, HandshakeRes, Msg, Nack, Retrans, RetransEntry,
    StreamFrame, XferCreditUpdate, XferData, XferEnd,
};
use protofish3_proto::{ChanId, SequenceNumber, XferMode};

fn header_strategy() -> impl Strategy<Value = HashMap<String, String>> {
    hash_map("[a-zA-Z0-9_-]{0,16}", "[a-zA-Z0-9_ ]{0,32}", 0..4)
}

fn seq_strategy() -> impl Strategy<Value = SequenceNumber> {
    any::<u32>().prop_map(SequenceNumber)
}

fn xfer_mode_strategy() -> impl Strategy<Value = XferMode> {
    prop_oneof![
        Just(XferMode::Unrel),
        Just(XferMode::Rel),
        Just(XferMode::Dual),
    ]
}

fn stream_frame_strategy() -> impl Strategy<Value = StreamFrame> {
    prop_oneof![
        pvec(any::<u8>(), 0..64).prop_map(|data| StreamFrame::Msg(Msg { data })),
        xfer_mode_strategy().prop_map(StreamFrame::XferStart),
        seq_strategy().prop_map(|final_seq| StreamFrame::XferEnd(XferEnd { final_seq })),
        Just(StreamFrame::XferEndAck),
        Just(StreamFrame::XferRecvEnd),
        (seq_strategy(), pvec(any::<u8>(), 0..64))
            .prop_map(|(seq, data)| StreamFrame::XferData(XferData { seq, data })),
        any::<u32>().prop_map(|credits| StreamFrame::XferCreditUpdate(XferCreditUpdate { credits })),
        Just(StreamFrame::XferCreditRequest),
        seq_strategy().prop_map(|latest_contiguous_seq| {
            StreamFrame::Ack(Ack { latest_contiguous_seq })
        }),
        pvec(seq_strategy(), 0..8).prop_map(|missing_seqs| {
            StreamFrame::Nack(Nack { missing_seqs })
        }),
        pvec((seq_strategy(), pvec(any::<u8>(), 0..32)), 0..4).prop_map(|pairs| {
            StreamFrame::Retrans(Retrans {
                entries: pairs
                    .into_iter()
                    .map(|(seq, data)| RetransEntry { seq, data })
                    .collect(),
            })
        }),
        header_strategy().prop_map(|headers| StreamFrame::HandshakeReq(HandshakeReq { headers })),
        (any::<bool>(), header_strategy()).prop_map(|(accept, headers)| {
            StreamFrame::HandshakeRes(HandshakeRes { accept, headers })
        }),
        Just(StreamFrame::Ping),
    ]
}

proptest! {
    #[test]
    fn stream_frame_roundtrip(frame in stream_frame_strategy()) {
        let bytes = encode_stream_frame(&frame);
        let (decoded, n) = decode_stream_frame(&bytes).expect("decode ok");
        prop_assert_eq!(n, bytes.len());
        prop_assert_eq!(decoded, frame);
    }

    #[test]
    fn datagram_roundtrip(
        chan in any::<u32>(),
        seq in any::<u32>(),
        data in pvec(any::<u8>(), 0..128),
    ) {
        let pkt = DatagramPacket {
            chan_id: ChanId(chan as u64),
            seq: SequenceNumber(seq),
            data,
        };
        let bytes = encode_datagram_packet(&pkt);
        let decoded = decode_datagram_packet(&bytes).expect("decode ok");
        prop_assert_eq!(decoded, pkt);
    }
}
