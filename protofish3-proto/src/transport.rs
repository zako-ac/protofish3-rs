use crate::types::StreamId;

#[derive(Debug, Clone)]
pub enum TransportEvent<'a> {
    BiStreamOpened { id: StreamId },
    StreamReadable { id: StreamId, data: &'a [u8] },
    StreamWritable { id: StreamId },
    StreamClosed { id: StreamId, code: u64 },
    DatagramReceived { data: &'a [u8] },
    ConnectionClosed { code: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportCmd {
    OpenBiStream { id: StreamId },
    WriteStream { id: StreamId, data: Vec<u8>, fin: bool },
    CloseStream { id: StreamId, code: u64 },
    WriteDatagram { data: Vec<u8> },
    Close { code: u64 },
}
