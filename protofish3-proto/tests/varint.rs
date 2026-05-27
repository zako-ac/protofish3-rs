use proptest::prelude::*;
use protofish3_proto::VarInt;
use protofish3_proto::codec::serialize::{encode_to_vec, varint};

fn encode(v: u64) -> Vec<u8> {
    encode_to_vec(varint::<Vec<u8>>(VarInt(v)))
}

fn decode(bytes: &[u8]) -> u64 {
    let (rest, v) = VarInt::parse(bytes).expect("parse ok");
    assert!(rest.is_empty(), "trailing bytes after varint decode");
    v.0
}

#[test]
fn rfc9000_eight_byte_vector() {
    let bytes = [0xc2, 0x19, 0x7c, 0x5e, 0xff, 0x14, 0xe8, 0x8c];
    assert_eq!(decode(&bytes), 151_288_809_941_952_652);
}

#[test]
fn rfc9000_four_byte_vector() {
    let bytes = [0x9d, 0x7f, 0x3e, 0x7d];
    assert_eq!(decode(&bytes), 494_878_333);
}

#[test]
fn rfc9000_two_byte_vector() {
    let bytes = [0x7b, 0xbd];
    assert_eq!(decode(&bytes), 15_293);
}

#[test]
fn rfc9000_one_byte_vector() {
    let bytes = [0x25];
    assert_eq!(decode(&bytes), 37);
}

#[test]
fn rfc9000_two_byte_alt_encoding() {
    // 37 can be encoded in 2 bytes as 0x40 0x25 (non-minimal but still valid).
    let bytes = [0x40, 0x25];
    assert_eq!(decode(&bytes), 37);
}

#[test]
fn shortest_class_is_chosen_on_encode() {
    assert_eq!(encode(0), vec![0x00]);
    assert_eq!(encode(63), vec![0x3F]);
    assert_eq!(encode(64).len(), 2);
    assert_eq!(encode(16_383).len(), 2);
    assert_eq!(encode(16_384).len(), 4);
    assert_eq!(encode((1u64 << 30) - 1).len(), 4);
    assert_eq!(encode(1u64 << 30).len(), 8);
    assert_eq!(encode(VarInt::MAX).len(), 8);
}

proptest! {
    #[test]
    fn roundtrip(v in 0u64..=VarInt::MAX) {
        let bytes = encode(v);
        prop_assert_eq!(decode(&bytes), v);
    }
}
