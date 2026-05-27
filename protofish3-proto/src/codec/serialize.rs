use std::collections::HashMap;
use std::io::Write;

use cookie_factory::{
    GenError, SerializeFn, WriteContext,
    bytes::{be_u8, be_u32},
    combinator::slice,
    gen_simple,
    sequence::tuple,
};

use crate::codec::varint::VarInt;
use crate::frame::{DatagramPacket, RetransEntry, StreamFrame};
use crate::types::SequenceNumber;

pub fn varint<W: Write>(v: VarInt) -> impl SerializeFn<W> {
    move |out: WriteContext<W>| {
        let val = v.0;
        match v.encoded_len() {
            1 => be_u8(val as u8)(out),
            2 => be_u8(((val >> 8) as u8) | 0x40)(out).and_then(be_u8(val as u8)),
            4 => {
                let b0 = ((val >> 24) as u8) | 0x80;
                be_u8(b0)(out)
                    .and_then(be_u8((val >> 16) as u8))
                    .and_then(be_u8((val >> 8) as u8))
                    .and_then(be_u8(val as u8))
            }
            8 => {
                let b0 = ((val >> 56) as u8) | 0xC0;
                be_u8(b0)(out)
                    .and_then(be_u8((val >> 48) as u8))
                    .and_then(be_u8((val >> 40) as u8))
                    .and_then(be_u8((val >> 32) as u8))
                    .and_then(be_u8((val >> 24) as u8))
                    .and_then(be_u8((val >> 16) as u8))
                    .and_then(be_u8((val >> 8) as u8))
                    .and_then(be_u8(val as u8))
            }
            _ => Err(GenError::CustomError(0)),
        }
    }
}

pub fn seq_number<W: Write>(s: SequenceNumber) -> impl SerializeFn<W> {
    be_u32(s.0)
}

pub fn bytes_varint<'a, W: Write + 'a>(data: &'a [u8]) -> impl SerializeFn<W> + 'a {
    let len = VarInt::try_from(data.len()).expect("byte slice longer than VarInt::MAX");
    tuple((varint(len), slice(data)))
}

pub fn string_varint<'a, W: Write + 'a>(s: &'a str) -> impl SerializeFn<W> + 'a {
    bytes_varint(s.as_bytes())
}

pub fn headers<'a, W: Write + 'a>(
    headers: &'a HashMap<String, String>,
) -> impl SerializeFn<W> + 'a {
    move |out: WriteContext<W>| {
        let n = VarInt::try_from(headers.len()).expect("headers length exceeds VarInt::MAX");
        let mut ctx = varint(n)(out)?;
        for (k, v) in headers {
            ctx = tuple((string_varint(k), string_varint(v)))(ctx)?;
        }
        Ok(ctx)
    }
}

fn retrans_entry<'a, W: Write + 'a>(entry: &'a RetransEntry) -> impl SerializeFn<W> + 'a {
    tuple((seq_number(entry.seq), bytes_varint(&entry.data)))
}

pub fn stream_frame<'a, W: Write + 'a>(frame: &'a StreamFrame) -> impl SerializeFn<W> + 'a {
    move |out: WriteContext<W>| {
        let mut ctx = be_u8(frame.tag().as_u8())(out)?;
        ctx = match frame {
            StreamFrame::Msg(m) => bytes_varint(&m.data)(ctx)?,
            StreamFrame::XferStart(_)
            | StreamFrame::XferEndAck
            | StreamFrame::XferRecvEnd
            | StreamFrame::XferCreditRequest
            | StreamFrame::Ping => ctx,
            StreamFrame::XferEnd(e) => seq_number(e.final_seq)(ctx)?,
            StreamFrame::XferData(d) => {
                tuple((seq_number(d.seq), bytes_varint(&d.data)))(ctx)?
            }
            StreamFrame::XferCreditUpdate(u) => varint(VarInt::from(u.credits))(ctx)?,
            StreamFrame::Ack(a) => seq_number(a.latest_contiguous_seq)(ctx)?,
            StreamFrame::Nack(n) => {
                let count = VarInt::try_from(n.missing_seqs.len())
                    .expect("nack length exceeds VarInt::MAX");
                let mut c = varint(count)(ctx)?;
                for s in &n.missing_seqs {
                    c = seq_number(*s)(c)?;
                }
                c
            }
            StreamFrame::Retrans(r) => {
                let count = VarInt::try_from(r.entries.len())
                    .expect("retrans length exceeds VarInt::MAX");
                let mut c = varint(count)(ctx)?;
                for e in &r.entries {
                    c = retrans_entry(e)(c)?;
                }
                c
            }
            StreamFrame::HandshakeReq(req) => headers(&req.headers)(ctx)?,
            StreamFrame::HandshakeRes(res) => {
                tuple((be_u8(if res.accept { 1 } else { 0 }), headers(&res.headers)))(ctx)?
            }
        };
        Ok(ctx)
    }
}

pub fn datagram_packet<'a, W: Write + 'a>(pkt: &'a DatagramPacket) -> impl SerializeFn<W> + 'a {
    let chan = VarInt::new(pkt.chan_id.0).expect("chan id exceeds VarInt::MAX");
    tuple((varint(chan), seq_number(pkt.seq), slice(&pkt.data)))
}

pub fn encode_to_vec<F>(f: F) -> Vec<u8>
where
    F: SerializeFn<Vec<u8>>,
{
    gen_simple(f, Vec::new()).expect("serialization to Vec cannot fail")
}
