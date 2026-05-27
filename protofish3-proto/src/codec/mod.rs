pub mod parse;
pub mod serialize;
pub mod varint;

pub use varint::VarInt;

use crate::error::{Error, Result};
use crate::frame::{DatagramPacket, StreamFrame};

pub fn encode_stream_frame(frame: &StreamFrame) -> Vec<u8> {
    serialize::encode_to_vec(serialize::stream_frame(frame))
}

pub fn encode_datagram_packet(pkt: &DatagramPacket) -> Vec<u8> {
    serialize::encode_to_vec(serialize::datagram_packet(pkt))
}

pub fn decode_stream_frame(input: &[u8]) -> Result<(StreamFrame, usize)> {
    let (rest, frame) = parse::parse_stream_frame(input).map_err(nom_to_codec_err)?;
    let consumed = input.len() - rest.len();
    Ok((frame, consumed))
}

pub fn decode_datagram_packet(input: &[u8]) -> Result<DatagramPacket> {
    let (_, pkt) = parse::parse_datagram_packet(input).map_err(nom_to_codec_err)?;
    Ok(pkt)
}

fn nom_to_codec_err<E: std::fmt::Debug>(e: nom::Err<E>) -> Error {
    match e {
        nom::Err::Incomplete(_) => Error::Codec("incomplete input".into()),
        nom::Err::Error(inner) | nom::Err::Failure(inner) => {
            Error::Codec(format!("parse error: {:?}", inner))
        }
    }
}
