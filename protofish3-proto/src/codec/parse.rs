use std::collections::HashMap;

use nom::IResult;
use nom::bytes::complete::take;
use nom::combinator::{map, rest};
use nom::error::{Error as NomError, ErrorKind};
use nom::multi::count;
use nom::number::complete::{be_u32, u8 as be_u8};

use crate::codec::varint::VarInt;
use crate::frame::{
    Ack, DatagramPacket, HandshakeReq, HandshakeRes, Msg, Nack, PacketTag, Retrans, RetransEntry,
    StreamFrame, XferData, XferEnd,
};
use crate::types::{ChanId, SequenceNumber, XferMode};

pub fn parse_varint(input: &[u8]) -> IResult<&[u8], VarInt> {
    VarInt::parse(input)
}

pub fn parse_seq_number(input: &[u8]) -> IResult<&[u8], SequenceNumber> {
    map(be_u32, SequenceNumber)(input)
}

pub fn parse_bytes_varint(input: &[u8]) -> IResult<&[u8], Vec<u8>> {
    let (input, len) = parse_varint(input)?;
    let len_usize = usize::try_from(len.0)
        .map_err(|_| nom::Err::Failure(NomError::new(input, ErrorKind::TooLarge)))?;
    let (input, slice) = take(len_usize)(input)?;
    Ok((input, slice.to_vec()))
}

pub fn parse_string_varint(input: &[u8]) -> IResult<&[u8], String> {
    let (input, raw) = parse_bytes_varint(input)?;
    let s = String::from_utf8(raw)
        .map_err(|_| nom::Err::Failure(NomError::new(input, ErrorKind::Verify)))?;
    Ok((input, s))
}

pub fn parse_array<'a, T, F>(mut item: F, input: &'a [u8]) -> IResult<&'a [u8], Vec<T>>
where
    F: FnMut(&'a [u8]) -> IResult<&'a [u8], T>,
{
    let (input, n) = parse_varint(input)?;
    let n_usize = usize::try_from(n.0)
        .map_err(|_| nom::Err::Failure(NomError::new(input, ErrorKind::TooLarge)))?;
    count(&mut item, n_usize)(input)
}

pub fn parse_headers(input: &[u8]) -> IResult<&[u8], HashMap<String, String>> {
    let (input, n) = parse_varint(input)?;
    let n_usize = usize::try_from(n.0)
        .map_err(|_| nom::Err::Failure(NomError::new(input, ErrorKind::TooLarge)))?;
    let mut map = HashMap::with_capacity(n_usize);
    let mut cursor = input;
    for _ in 0..n_usize {
        let (rest_in, k) = parse_string_varint(cursor)?;
        let (rest_in, v) = parse_string_varint(rest_in)?;
        map.insert(k, v);
        cursor = rest_in;
    }
    Ok((cursor, map))
}

pub fn parse_stream_frame(input: &[u8]) -> IResult<&[u8], StreamFrame> {
    let (input, tag_byte) = be_u8(input)?;
    let tag = PacketTag::try_from(tag_byte)
        .map_err(|_| nom::Err::Failure(NomError::new(input, ErrorKind::Tag)))?;

    match tag {
        PacketTag::Msg => {
            let (input, data) = parse_bytes_varint(input)?;
            Ok((input, StreamFrame::Msg(Msg { data })))
        }
        PacketTag::XferStartUnrel => Ok((input, StreamFrame::XferStart(XferMode::Unrel))),
        PacketTag::XferStartRel => Ok((input, StreamFrame::XferStart(XferMode::Rel))),
        PacketTag::XferStartDual => Ok((input, StreamFrame::XferStart(XferMode::Dual))),
        PacketTag::XferEnd => {
            let (input, final_seq) = parse_seq_number(input)?;
            Ok((input, StreamFrame::XferEnd(XferEnd { final_seq })))
        }
        PacketTag::XferEndAck => Ok((input, StreamFrame::XferEndAck)),
        PacketTag::XferRecvEnd => Ok((input, StreamFrame::XferRecvEnd)),
        PacketTag::XferData => {
            let (input, seq) = parse_seq_number(input)?;
            let (input, data) = parse_bytes_varint(input)?;
            Ok((input, StreamFrame::XferData(XferData { seq, data })))
        }
        PacketTag::XferCreditUpdate => {
            let (input, credits) = parse_varint(input)?;
            let credits = u32::try_from(credits.0)
                .map_err(|_| nom::Err::Failure(NomError::new(input, ErrorKind::TooLarge)))?;
            Ok((
                input,
                StreamFrame::XferCreditUpdate(crate::frame::XferCreditUpdate { credits }),
            ))
        }
        PacketTag::XferCreditRequest => Ok((input, StreamFrame::XferCreditRequest)),
        PacketTag::Ack => {
            let (input, latest_contiguous_seq) = parse_seq_number(input)?;
            Ok((
                input,
                StreamFrame::Ack(Ack {
                    latest_contiguous_seq,
                }),
            ))
        }
        PacketTag::Nack => {
            let (input, missing_seqs) = parse_array(parse_seq_number, input)?;
            Ok((input, StreamFrame::Nack(Nack { missing_seqs })))
        }
        PacketTag::Retrans => {
            let (input, entries) = parse_array(parse_retrans_entry, input)?;
            Ok((input, StreamFrame::Retrans(Retrans { entries })))
        }
        PacketTag::HandshakeReq => {
            let (input, headers) = parse_headers(input)?;
            Ok((input, StreamFrame::HandshakeReq(HandshakeReq { headers })))
        }
        PacketTag::HandshakeRes => {
            let (input, accept_byte) = be_u8(input)?;
            let accept = match accept_byte {
                0 => false,
                1 => true,
                _ => return Err(nom::Err::Failure(NomError::new(input, ErrorKind::Verify))),
            };
            let (input, headers) = parse_headers(input)?;
            Ok((
                input,
                StreamFrame::HandshakeRes(HandshakeRes { accept, headers }),
            ))
        }
        PacketTag::Ping => Ok((input, StreamFrame::Ping)),
    }
}

fn parse_retrans_entry(input: &[u8]) -> IResult<&[u8], RetransEntry> {
    let (input, seq) = parse_seq_number(input)?;
    let (input, data) = parse_bytes_varint(input)?;
    Ok((input, RetransEntry { seq, data }))
}

pub fn parse_datagram_packet(input: &[u8]) -> IResult<&[u8], DatagramPacket> {
    let (input, chan_id) = parse_varint(input)?;
    let (input, seq) = parse_seq_number(input)?;
    let (input, data) = rest(input)?;
    Ok((
        input,
        DatagramPacket {
            chan_id: ChanId(chan_id.0),
            seq,
            data: data.to_vec(),
        },
    ))
}
