# API Differences: protofish2 → protofish3

This document covers every breaking change between `protofish2` and `protofish3`, plus a step-by-step migration guide.

---

## Table of Contents

1. [High-Level Architecture Changes](#1-high-level-architecture-changes)
2. [Crate Structure](#2-crate-structure)
3. [Configuration](#3-configuration)
4. [Endpoints: Server & Client](#4-endpoints-server--client)
5. [Handshake Flow](#5-handshake-flow)
6. [Connection Object](#6-connection-object)
7. [Data Channels (Chan vs ManiStream)](#7-data-channels-chan-vs-manistream)
8. [Transfer API](#8-transfer-api)
9. [Transfer Modes](#9-transfer-modes)
10. [Error Types](#10-error-types)
11. [Reconnection](#11-reconnection)
12. [Removed APIs](#12-removed-apis)
13. [Migration Guide](#13-migration-guide)
14. [Quick Reference Cheat Sheet](#14-quick-reference-cheat-sheet)

---

## 1. High-Level Architecture Changes

| Concept | protofish2 | protofish3 |
|---|---|---|
| Server type | `ProtofishServer` | `Server` |
| Client type | `ProtofishClient` | `Client` |
| Connection handle | `ProtofishConnection` | `Connection` (Arc, cheap clone) |
| Stream/Channel unit | `ManiStream` | `Chan` → split into `ChanSender` + `ChanReceiver` |
| Send transfer | `TransferSendStream` | `SendXfer` |
| Receive transfer | `ManiTransferRecvStreams` | `RecvXfer` |
| Reconnecting client | `ReconnectingConnection` (mut, not cloneable) | `ReconnectingClient` (interior mutability, Send) |
| Compression | Negotiated at connection level; per-transfer algorithm | **Removed from public API** |
| Keepalive | Negotiated during handshake; server dictates interval | Configured in `ProtofishConfig`; no in-band negotiation |
| Headers value type | `HashMap<String, Bytes>` | `HashMap<String, String>` |
| Chunk data type | `Bytes` (+ mandatory `Timestamp`) | `Vec<u8>` (no Timestamp) |
| Protocol identifier | `"protofish2"` (ALPN) | `"protofish3"` (ALPN) |

The biggest conceptual shift: **protofish2 exposes `ManiStream`** (a raw bidirectional QUIC stream) on which you layer transfers. **protofish3 exposes `Chan`**, a higher-level logical channel that already integrates message-passing and transfer, split cleanly into send and receive halves.

---

## 2. Crate Structure

### protofish2
```
protofish2
├── connection/     (ProtofishServer, ProtofishClient, ProtofishConnection, ReconnectingConnection)
├── mani/           (ManiStream, TransferSendStream, ManiTransferRecvStreams)
│   └── transfer/   (send, recv, assembler, jitter, backpressure, compression, opus)
├── compression/    (CompressionType — public API)
├── config.rs       (ProtofishConfig, ManiConfig, ReconnectConfig)
├── types.rs        (ManiStreamId, SequenceNumber, Timestamp, Chunk — public)
└── datagram/       (internal)
```

### protofish3
```
protofish3          (thin async layer; protocol logic lives in protofish3-proto)
├── endpoint/       (Server, Client, Incoming, HandshakeRequest)
├── connection/     (Connection — cheap-clone handle)
├── chan.rs          (Chan, ChanSender, ChanReceiver)
├── xfer.rs          (SendXfer, RecvXfer)
├── reconnect.rs    (ReconnectingClient, ReconnectConfig)
├── config.rs       (ServerConfig, ClientConfig — simplified constructors)
└── error.rs        (unified Error enum)

protofish3-proto    (protocol state machine, codec, config)
├── types.rs        (ChanId, StreamId, SequenceNumber, XferMode, Role, Direction)
└── config.rs       (ProtofishConfig — re-exported in protofish3)
```

**Migration note**: `ManiStreamId`, `Timestamp`, and `Chunk` have no equivalent in protofish3. `CompressionType` is gone.

---

## 3. Configuration

### 3.1 ProtofishConfig

**protofish2** — nested two-level config:
```rust
pub struct ProtofishConfig {
    pub retransmission_buffer_size: usize,
    pub mani_config: ManiConfig,           // nested
    pub handshake_timeout: Duration,
    pub keepalive_timeout: Duration,
}

pub struct ManiConfig {
    pub max_retransmission_buffer_size: usize,
    pub max_nack_channel_size: usize,
    pub max_datagram_channel_size: usize,
    pub max_chunk_buffer_size: usize,
    pub pending_chunk_timeout: Duration,
    pub pending_chunk_cleanup_interval: Duration,
    pub initial_backpressure_credits: usize,
    pub backpressure_credit_batch_size: usize,
    pub sender_transfer_credits_request_interval: Option<Duration>,
    pub max_datagram_size: Option<usize>,
}
```

**protofish3** — flat single struct (lives in `protofish3_proto`):
```rust
pub struct ProtofishConfig {
    pub max_datagram_size: usize,                       // was Option, now required (default 1200)
    pub keepalive_interval: Option<Duration>,           // was on ServerConfig
    pub keepalive_timeout: Option<Duration>,
    pub max_retransmission_buffer_size: usize,          // was in ManiConfig
    pub initial_backpressure_credits: u32,              // was usize
    pub xfer_credit_request_interval: Option<Duration>, // renamed
    pub xfer_credit_update_batch_size: Option<u32>,     // renamed & type changed
    pub ack_interval: Option<Duration>,                 // NEW
}
```

**Default value changes:**

| Field | v2 default | v3 default |
|---|---|---|
| `max_datagram_size` | `None` (auto from QUIC) | `1200` |
| `initial_backpressure_credits` | `100` | `64` |
| `max_retransmission_buffer_size` | `1024` | `4096` |
| `keepalive_interval` | (on `ServerConfig`) | `Some(15s)` |
| `keepalive_timeout` | `9s` | `Some(45s)` |
| `xfer_credit_update_batch_size` | `1` | `Some(16)` |
| `ack_interval` | N/A | `Some(50ms)` |

### 3.2 ServerConfig

**protofish2:**
```rust
pub struct ServerConfig {
    pub bind_address: SocketAddr,
    pub cert_chain: Vec<CertificateDer<'static>>,
    pub private_key: PrivateKeyDer<'static>,
    pub supported_compression_types: Vec<CompressionType>,  // REMOVED in v3
    pub keepalive_interval: Duration,                        // MOVED to ProtofishConfig
    pub protofish_config: ProtofishConfig,                   // renamed to `protofish`
}
```

**protofish3:**
```rust
pub struct ServerConfig {
    pub bind_address: SocketAddr,
    pub cert_chain: Vec<CertificateDer<'static>>,
    pub private_key: PrivateKeyDer<'static>,
    pub protofish: ProtofishConfig,       // was `protofish_config`
    pub handshake_timeout: Duration,      // was in ProtofishConfig
}

impl ServerConfig {
    pub fn new(bind_address, cert_chain, private_key) -> Self { ... }
}
```

### 3.3 ClientConfig

**protofish2:**
```rust
pub struct ClientConfig {
    pub bind_address: SocketAddr,
    pub root_certificates: Vec<CertificateDer<'static>>,
    pub supported_compression_types: Vec<CompressionType>,  // REMOVED
    pub keepalive_range: Range<Duration>,                    // REMOVED
    pub protofish_config: ProtofishConfig,                   // renamed to `protofish`
}
```

**protofish3:**
```rust
#[derive(Clone)]
pub struct ClientConfig {
    pub bind_address: SocketAddr,
    pub root_certificates: Vec<CertificateDer<'static>>,
    pub protofish: ProtofishConfig,
    pub handshake_timeout: Duration,
    pub dangerously_skip_verification: bool,   // NEW (test escape hatch)
}

impl ClientConfig {
    pub fn new(bind_address: SocketAddr) -> Self { ... }
}
```

---

## 4. Endpoints: Server & Client

### Server

**protofish2:**
```rust
let server = ProtofishServer::bind(ServerConfig { ... })?;
// returns Result<_, ProtofishConnectionError>

let addr = server.local_addr()?;
server.close(code, reason);
```

**protofish3:**
```rust
let server = Server::bind(ServerConfig::new(addr, cert, key))?;
// returns Result<_, Error>  (unified error type)

let addr = server.local_addr()?;
server.close(code, reason);
server.quinn_endpoint();   // NEW: raw endpoint access
```

### Client

**protofish2:**
```rust
let client = ProtofishClient::bind(ClientConfig { ... })?;
let conn: ProtofishConnection = client.connect(addr, "hostname", headers).await?;
```

**protofish3:**
```rust
let client = Client::bind(ClientConfig::new(addr))?;
let (conn, chan_tx, chan_rx): (Connection, ChanSender, ChanReceiver) =
    client.connect(addr, "hostname", headers).await?;
// Note: connect() now returns THREE values — the connection AND the handshake chan halves
client.quinn_endpoint();   // NEW
```

---

## 5. Handshake Flow

This is the most significant behavioural change.

### protofish2 — implicit, fire-and-forget
```
Client                           Server
  |--- QUIC + ClientHello ------> |
  |<-- ServerHello (selects       |
  |    compression + keepalive) --|
  |                               |
  // Connection is returned; no explicit accept/reject
```

Server code:
```rust
loop {
    let incoming = server.accept().await.unwrap();     // Option<IncomingProtofishConnection>
    let conn: ProtofishConnection = incoming.accept().await?;
    // Handshake was already completed; no way to reject
}
```

### protofish3 — two-phase, rejectable
```
Client                           Server
  |--- QUIC + OpenChan (chan 0) -> |
  |                               | // server can inspect headers
  |<-- AcceptHandshake / Reject --|
  |                               |
  // Both sides get (Connection, ChanSender, ChanReceiver) for the handshake chan
```

Server code:
```rust
loop {
    let incoming: Incoming = server.accept().await.unwrap();
    let req: HandshakeRequest = incoming.accept().await?;   // completes QUIC, waits for OpenChan

    // Inspect headers, decide accept or reject:
    println!("headers: {:?}", req.headers());
    println!("from: {}", req.remote_addr());

    // Accept:
    let (conn, tx, rx): (Connection, ChanSender, ChanReceiver) =
        req.accept(response_headers).await?;

    // Or reject:
    // req.reject(response_headers).await?;
}
```

Client code:
```rust
let (conn, tx, rx): (Connection, ChanSender, ChanReceiver) =
    client.connect(addr, "hostname", headers).await?;
// tx/rx are the handshake chan — use them as the application-layer handshake channel
```

---

## 6. Connection Object

### protofish2 — `ProtofishConnection`
- **Not** `Clone`; internally uses `Arc<RwLock<ConnectionState>>`
- Streams are opened/accepted directly on the connection:

```rust
pub struct ProtofishConnection { ... }

impl ProtofishConnection {
    pub async fn open_mani(&self) -> Result<ManiStream, ProtofishConnectionError>;
    pub async fn accept_mani(&self) -> Result<ManiStream, ProtofishConnectionError>;
    pub fn close(&self);  // no code parameter
}
```

### protofish3 — `Connection`
- **`Clone`** (cheap — wraps `Arc`); safe to share across tasks
- Opens/accepts `Chan` (not raw streams):

```rust
#[derive(Clone, Debug)]
pub struct Connection { ... }

impl Connection {
    pub fn remote_addr(&self) -> SocketAddr;            // NEW
    pub fn role(&self) -> Role;                         // NEW (Client/Server)
    pub async fn open_chan(&self) -> Result<(ChanSender, ChanReceiver)>;
    pub async fn accept_chan(&self) -> Result<(ChanSender, ChanReceiver)>;
    pub fn close(&self, code: u64);                     // now takes a close code
    pub async fn closed(&self);                         // NEW: await connection close
    pub fn close_code(&self) -> Option<u64>;            // NEW
}
```

---

## 7. Data Channels (Chan vs ManiStream)

### protofish2 — `ManiStream` (single object, both send and recv)

```rust
pub struct ManiStream {
    pub id: ManiStreamId,
    // ...
}

impl ManiStream {
    // Sending:
    pub async fn send_payload(&mut self, payload: Bytes) -> Result<(), ManiStreamError>;
    pub async fn start_transfer(&mut self, mode, compression, initial_seq, data_size)
        -> Result<TransferSendStream, TransferSendError>;
    pub async fn end_transfer(&mut self, final_seq) -> Result<(), TransferSendError>;

    // Receiving:
    pub async fn recv(&mut self) -> Option<ManiRecvMessage>;
    pub async fn recv_payload(&mut self) -> Result<Bytes, ManiStreamError>;
    pub async fn accept_transfer(&mut self) -> Result<ManiTransferRecvStreams, ManiStreamError>;
}
```

### protofish3 — `ChanSender` + `ChanReceiver` (split halves)

```rust
// Send half — Clone, can be shared across tasks:
#[derive(Clone, Debug)]
pub struct ChanSender {
    pub fn id(&self) -> ChanId;
    pub async fn send_msg(&self, data: Vec<u8>) -> Result<()>;
    pub async fn start_xfer(&self, mode: XferMode) -> Result<SendXfer>;
}

// Receive half — unique consumer, not Clone:
pub struct ChanReceiver {
    pub fn id(&self) -> ChanId;
    pub async fn recv_msg(&mut self) -> Result<Vec<u8>>;
    pub async fn accept_xfer(&mut self) -> Result<RecvXfer<'_>>;
}
```

Key changes:
- `send_payload` → `send_msg`; signature `Bytes` → `Vec<u8>`
- `recv_payload` → `recv_msg`; return `Bytes` → `Vec<u8>`
- `ManiStream` (single object) → split into `ChanSender` / `ChanReceiver`
- `ChanSender` is `Clone` — multiple tasks can send concurrently
- `ChanReceiver` is **not** `Clone` — single consumer enforced at compile time
- `id` type: `ManiStreamId(u64)` → `ChanId(u64)` (different newtypes)

---

## 8. Transfer API

### protofish2 — `TransferSendStream` / `ManiTransferRecvStreams`

**Sending:**
```rust
// Open stream first, then start transfer:
let mut stream: ManiStream = conn.open_mani().await?;
let mut send: TransferSendStream = stream.start_transfer(
    TransferMode::Dual,
    CompressionType::None,
    SequenceNumber(0),          // must specify initial sequence number
    None,                       // optional data_size hint
).await?;

send.send(Timestamp(1000), Bytes::from("chunk")).await?;  // Timestamp required!
// ... (end_transfer is called via stream, not send)
stream.end_transfer(send.sequence_counter()).await?;
```

**Receiving:**
```rust
let mut stream: ManiStream = conn.accept_mani().await?;
match stream.accept_transfer().await? {
    ManiTransferRecvStreams::Dual { reliable, unreliable } => {
        while let Some(chunk) = reliable.recv().await { ... }    // Chunk { timestamp, content }
        while let Some(chunk) = unreliable.recv().await { ... }
    }
    ManiTransferRecvStreams::UnreliableOnly { unreliable } => { ... }
}
```

### protofish3 — `SendXfer` / `RecvXfer`

**Sending:**
```rust
// Use the chan sender directly — no stream open step:
let (tx, rx) = conn.open_chan().await?;

let mut xfer: SendXfer = tx.start_xfer(XferMode::Dual).await?;
xfer.send(vec![1, 2, 3]).await?;        // Vec<u8>, no Timestamp
xfer.send(vec![4, 5, 6]).await?;
xfer.end().await?;                      // end is on the xfer, not the stream
```

**Receiving:**
```rust
let (tx, mut rx) = conn.accept_chan().await?;

let mut recv: RecvXfer<'_> = rx.accept_xfer().await?;
while let Some(chunk) = recv.recv().await {     // Vec<u8>, no Timestamp wrapper
    println!("{:?}", chunk);
}
// recv.end().await?;   // optional early termination
```

Key changes:
- **No separate stream open step**: xfer is started directly on `ChanSender`
- **No `Timestamp`**: removed entirely from the data path
- **No `SequenceNumber`** in the user API: managed internally
- **No `compression` parameter** on `start_xfer`: compression removed from API
- **`end()` is on `SendXfer`**, not on the stream; auto-ends on `Drop`
- **`RecvXfer` borrows `ChanReceiver`**: borrow checker prevents two concurrent receives
- **`RecvXfer::recv()` returns `Option<Vec<u8>>`** (not `Chunk`)
- Mode naming changed (see §9)

---

## 9. Transfer Modes

| protofish2 | protofish3 | Description |
|---|---|---|
| `TransferMode::Dual` | `XferMode::Dual` | Unreliable datagrams + reliable retransmission pipeline |
| `TransferMode::UnreliableOnly` | `XferMode::Unrel` | Unreliable datagrams only |
| *(not available)* | `XferMode::Rel` | **NEW**: reliable stream only (no datagrams) |

**New `XferMode::Rel`** replaces the pattern of using `send_payload` for reliable non-datagram sends. It uses QUIC streams end-to-end with no datagram component.

```rust
// v2: reliable stream-only by using send_payload
stream.send_payload(bytes).await?;

// v3: use XferMode::Rel for a true reliable ordered transfer
let mut xfer = tx.start_xfer(XferMode::Rel).await?;
xfer.send(data).await?;
xfer.end().await?;
```

---

## 10. Error Types

### protofish2 — multiple error types

```rust
// Connection-level errors
pub enum ProtofishConnectionError {
    QuicError(quinn::ConnectionError),
    EndpointError(String),
    HandshakeFailed(String),
    IoError(std::io::Error),
    WriteError(quinn::WriteError),
    ReadError(quinn::ReadError),
    MaxRetriesExceeded,
    HandshakeTimeout,
}

// Stream-level errors
pub enum ManiStreamError { StreamClosed, ExpectedPayload, ExpectedTransfer }
pub enum TransferSendError { RetransmissionBufferFull, DatagramSendFailed(String), CompressionFailed }
pub enum ProtofishError {} // empty placeholder
```

### protofish3 — unified `Error` enum

```rust
pub enum Error {
    Proto(protofish3_proto::Error),  // protocol state machine errors
    Quic(quinn::ConnectionError),
    Connect(quinn::ConnectError),    // NEW: connect vs connection errors split
    Write(quinn::WriteError),
    Read(quinn::ReadError),
    ReadExact(quinn::ReadExactError),// NEW
    SendDatagram(quinn::SendDatagramError), // NEW
    Io(std::io::Error),
    Tls(String),
    Endpoint(String),
    ConnectionClosed(u64),           // includes close code
    ChanClosed(ChanId),              // replaces ManiStreamError::StreamClosed
    HandshakeRejected,               // NEW: server explicitly rejected
    HandshakeTimeout,
    DriverGone,
    MaxRetriesExceeded,
    StreamIdMismatch { expected, got },  // NEW
}

pub type Result<T> = std::result::Result<T, Error>;
```

All protofish3 API functions return `protofish3::Result<T>` — no more juggling three different error types.

---

## 11. Reconnection

### protofish2 — `ReconnectingConnection`

```rust
pub struct ReconnectingConnection {
    // NOT Clone, requires &mut for operations
}

impl ReconnectingConnection {
    pub async fn connect(
        client: Arc<ProtofishClient>,
        server_addr: SocketAddr,
        server_name: String,
        headers: HashMap<String, Bytes>,    // Bytes values
        config: ReconnectConfig,
    ) -> Result<Self, ProtofishConnectionError>;

    pub async fn open_mani(&mut self) -> Result<ManiStream, ProtofishConnectionError>;
    pub async fn accept_mani(&mut self) -> Result<ManiStream, ProtofishConnectionError>;
    pub fn get_connection(&self) -> Option<&ProtofishConnection>;
    pub fn subscribe_reconnect(&self) -> watch::Receiver<u64>;
}
```

### protofish3 — `ReconnectingClient`

```rust
pub struct ReconnectingClient {
    // Uses interior Mutex — no &mut needed; Send + Sync
}

impl ReconnectingClient {
    pub async fn connect(
        client: Arc<Client>,
        server_addr: SocketAddr,
        server_name: impl Into<String>,
        headers: HashMap<String, String>,   // String values
        config: ReconnectConfig,
    ) -> Result<Self>;

    // Handshake chan is exposed separately (since connect() returns (conn, tx, rx)):
    pub async fn take_handshake_chan(&self) -> Result<(ChanSender, ChanReceiver)>;

    pub async fn open_chan(&self) -> Result<(ChanSender, ChanReceiver)>;   // no &mut!
    pub async fn accept_chan(&self) -> Result<(ChanSender, ChanReceiver)>; // no &mut!
    pub async fn close(&self, code: u64);
    pub fn subscribe_reconnect(&self) -> watch::Receiver<u64>;
    pub async fn current_generation(&self) -> u64;                         // NEW
}
```

Key changes:
- `&mut self` → `&self` on `open_chan` / `accept_chan`: the reconnecting client can be shared across `Arc` without a `Mutex` wrapper
- `open_mani` / `accept_mani` → `open_chan` / `accept_chan`
- Headers: `HashMap<String, Bytes>` → `HashMap<String, String>`
- `get_connection()` removed; no direct access to underlying `Connection`
- `take_handshake_chan()` is new — must be called once per connection generation to get the handshake channel

`ReconnectConfig` struct is **identical** between v2 and v3.

---

## 12. Removed APIs

| protofish2 item | Status in protofish3 |
|---|---|
| `CompressionType` (all variants) | **Removed** — compression not exposed |
| `compression` module | **Removed** |
| `ManiStreamId` | **Removed** (use `ChanId` or `StreamId` from proto) |
| `Timestamp` | **Removed** — no timestamp in data path |
| `Chunk` struct | **Removed** — recv returns `Vec<u8>` directly |
| `ManiTransferRecvStreams::Dual { reliable, unreliable }` | **Removed** — single `RecvXfer` |
| `TransferReliableRecvStream` | **Removed** |
| `TransferUnreliableRecvStream` | **Removed** |
| `ManiStreamError` | **Removed** → `Error::ChanClosed` |
| `TransferSendError` | **Removed** → `Error` |
| `ProtofishConnectionError` | **Removed** → `Error` |
| `ProtofishError` | **Removed** |
| `ManiStream::recv()` → `ManiRecvMessage` | **Removed** — split into `recv_msg`/`accept_xfer` |
| `ManiStream::recv_payload()` | **Removed** → `ChanReceiver::recv_msg()` |
| `ManiStream::accept_transfer()` | **Removed** → `ChanReceiver::accept_xfer()` |
| `ManiStream::send_payload()` | **Removed** → `ChanSender::send_msg()` |
| `ManiStream::start_transfer(mode, comp, seq, size)` | **Removed** → `ChanSender::start_xfer(mode)` |
| `ManiStream::end_transfer(final_seq)` | **Removed** → `SendXfer::end()` |
| `TransferSendStream::send(timestamp, bytes)` | **Removed** → `SendXfer::send(data)` |
| `ReconnectingConnection::get_connection()` | **Removed** |
| `ReconnectingConnection::open_mani()` | **Removed** → `open_chan()` |
| `ReconnectingConnection::accept_mani()` | **Removed** → `accept_chan()` |
| `ManiConfig` | **Removed** — fields merged into `ProtofishConfig` |
| `ServerConfig::supported_compression_types` | **Removed** |
| `ServerConfig::keepalive_interval` | **Removed** → `ProtofishConfig::keepalive_interval` |
| `ClientConfig::supported_compression_types` | **Removed** |
| `ClientConfig::keepalive_range` | **Removed** |
| `ProtofishConfig::mani_config` | **Removed** — flattened |
| `ProtofishConfig::retransmission_buffer_size` (duplicate) | **Removed** |
| `ProtofishConnection::open_mani()` | **Removed** → `Connection::open_chan()` |
| `ProtofishConnection::accept_mani()` | **Removed** → `Connection::accept_chan()` |
| Jitter buffer (opus feature) | **Removed** from library |

---

## 13. Migration Guide

### Step 1: Update `Cargo.toml`

```toml
# Remove:
protofish2 = "..."

# Add:
protofish3 = { path = "..." }  # or version once published
```

Remove optional `opus`/`jitter` features — they no longer exist.

### Step 2: Update imports

```rust
// Before:
use protofish2::connection::{ProtofishServer, ProtofishClient, ServerConfig, ClientConfig};
use protofish2::mani::stream::{ManiStream, ManiRecvMessage, ManiTransferRecvStreams};
use protofish2::compression::CompressionType;
use protofish2::config::{ProtofishConfig, ManiConfig, ReconnectConfig};
use protofish2::{SequenceNumber, Timestamp, ManiStreamId, TransferMode};

// After:
use protofish3::endpoint::{Server, Client, Incoming, HandshakeRequest};
use protofish3::connection::Connection;
use protofish3::chan::{ChanSender, ChanReceiver};
use protofish3::xfer::{SendXfer, RecvXfer};
use protofish3::config::{ServerConfig, ClientConfig};
use protofish3::{ReconnectConfig, ReconnectingClient, XferMode, SequenceNumber};
use protofish3::error::{Error, Result};
```

### Step 3: Migrate ServerConfig

```rust
// Before:
let config = ServerConfig {
    bind_address: addr,
    cert_chain,
    private_key,
    supported_compression_types: vec![CompressionType::None],
    keepalive_interval: Duration::from_secs(30),
    protofish_config: ProtofishConfig::default(),
};

// After:
let mut config = ServerConfig::new(addr, cert_chain, private_key);
// keepalive is now in ProtofishConfig:
config.protofish.keepalive_interval = Some(Duration::from_secs(30));
// or just use defaults — ProtofishConfig::default() has keepalive_interval = Some(15s)
```

### Step 4: Migrate ClientConfig

```rust
// Before:
let config = ClientConfig {
    bind_address: "0.0.0.0:0".parse()?,
    root_certificates: certs,
    supported_compression_types: vec![CompressionType::None],
    keepalive_range: Duration::from_secs(10)..Duration::from_secs(30),
    protofish_config: ProtofishConfig::default(),
};

// After:
let mut config = ClientConfig::new("0.0.0.0:0".parse()?);
config.root_certificates = certs;
// keepalive_range is gone — keepalive is configured server-side in ProtofishConfig
```

### Step 5: Migrate Server accept loop

```rust
// Before:
loop {
    let incoming = server.accept().await.unwrap();
    let conn: ProtofishConnection = incoming.accept().await?;
    tokio::spawn(handle(conn));
}

// After:
loop {
    let incoming: Incoming = server.accept().await.unwrap();
    let req: HandshakeRequest = incoming.accept().await?;

    // Optional: inspect client headers
    let client_info = req.headers().get("client-id").cloned();

    let (conn, tx, rx) = req.accept(HashMap::new()).await?;
    //  ^conn   ^handshake_chan_sender  ^handshake_chan_receiver

    tokio::spawn(handle(conn, tx, rx));
}
```

### Step 6: Migrate Client connect

```rust
// Before:
let conn: ProtofishConnection = client.connect(addr, "host", HashMap::new()).await?;

// After:
let (conn, tx, rx): (Connection, ChanSender, ChanReceiver) =
    client.connect(addr, "host", HashMap::new()).await?;
// tx/rx = handshake chan — treat these as your application-level handshake channel
```

### Step 7: Migrate send_payload / recv_payload

```rust
// Before (sending):
let mut stream: ManiStream = conn.open_mani().await?;
stream.send_payload(Bytes::from("hello")).await?;

// After (sending):
let (tx, _rx) = conn.open_chan().await?;
tx.send_msg(b"hello".to_vec()).await?;

// Before (receiving):
let mut stream: ManiStream = conn.accept_mani().await?;
let data: Bytes = stream.recv_payload().await?;

// After (receiving):
let (_tx, mut rx) = conn.accept_chan().await?;
let data: Vec<u8> = rx.recv_msg().await?;
```

### Step 8: Migrate transfer (send side)

```rust
// Before:
let mut stream = conn.open_mani().await?;
let mut send: TransferSendStream = stream.start_transfer(
    TransferMode::Dual,
    CompressionType::None,
    SequenceNumber(0),
    None,
).await?;
send.send(Timestamp(0), Bytes::from("chunk1")).await?;
send.send(Timestamp(10), Bytes::from("chunk2")).await?;
stream.end_transfer(SequenceNumber(2)).await?;

// After:
let (tx, _rx) = conn.open_chan().await?;
let mut xfer: SendXfer = tx.start_xfer(XferMode::Dual).await?;
xfer.send(b"chunk1".to_vec()).await?;
xfer.send(b"chunk2".to_vec()).await?;
xfer.end().await?;
// NOTE: No Timestamp, no initial SequenceNumber, no CompressionType, no data_size
```

### Step 9: Migrate transfer (receive side)

```rust
// Before:
let mut stream = conn.accept_mani().await?;
match stream.accept_transfer().await? {
    ManiTransferRecvStreams::Dual { reliable, unreliable } => {
        while let Some(chunk) = reliable.recv().await {
            process(chunk.timestamp, chunk.content);
        }
    }
    ManiTransferRecvStreams::UnreliableOnly { unreliable } => {
        while let Some(chunk) = unreliable.recv().await { ... }
    }
}

// After:
let (_tx, mut rx) = conn.accept_chan().await?;
let mut recv: RecvXfer<'_> = rx.accept_xfer().await?;
// Single recv() regardless of mode:
while let Some(data) = recv.recv().await {
    process(data);   // Vec<u8>, no Timestamp
}
// NOTE: No Dual/UnreliableOnly split — single RecvXfer handles all modes
```

### Step 10: Migrate ReconnectingConnection

```rust
// Before:
let mut rc = ReconnectingConnection::connect(
    Arc::new(client),
    addr,
    "hostname".to_string(),
    headers,              // HashMap<String, Bytes>
    ReconnectConfig::default(),
).await?;

let stream: ManiStream = rc.open_mani().await?;

// After:
let rc = ReconnectingClient::connect(
    Arc::new(client),
    addr,
    "hostname",
    headers,              // HashMap<String, String>
    ReconnectConfig::default(),
).await?;

// Get handshake chan (must call once per generation):
let (tx, rx) = rc.take_handshake_chan().await?;

// Open a regular chan (no &mut needed):
let (tx, rx) = rc.open_chan().await?;
```

### Step 11: Migrate error handling

```rust
// Before (multiple error types):
fn handle(e: ProtofishConnectionError) { ... }
fn handle_stream(e: ManiStreamError) { ... }
fn handle_send(e: TransferSendError) { ... }

// After (single error type):
fn handle(e: protofish3::error::Error) {
    match e {
        Error::HandshakeRejected => { ... }   // new variant
        Error::ChanClosed(id) => { ... }       // replaces ManiStreamError::StreamClosed
        Error::Quic(e) => { ... }
        Error::DriverGone => { ... }
        _ => { ... }
    }
}
```

---

## 14. Quick Reference Cheat Sheet

```
protofish2                          →  protofish3
────────────────────────────────────────────────────────────────────────────────
ProtofishServer                     →  Server
ProtofishClient                     →  Client
IncomingProtofishConnection         →  Incoming
(no type)                           →  HandshakeRequest  (NEW — inspect + accept/reject)
ProtofishConnection                 →  Connection  (Clone)
ManiStream                          →  (ChanSender, ChanReceiver)
TransferSendStream                  →  SendXfer
ManiTransferRecvStreams              →  RecvXfer
ReconnectingConnection              →  ReconnectingClient

server.accept() → IncomingConn      →  server.accept() → Incoming
incoming.accept() → Conn            →  incoming.accept() → HandshakeRequest
                                       req.accept(headers) → (Connection, Tx, Rx)
                                       req.reject(headers)  ← NEW

client.connect() → Conn             →  client.connect() → (Connection, ChanSender, ChanReceiver)

conn.open_mani() → ManiStream       →  conn.open_chan() → (ChanSender, ChanReceiver)
conn.accept_mani() → ManiStream     →  conn.accept_chan() → (ChanSender, ChanReceiver)
conn.close()                        →  conn.close(code)  [takes u64 close code]
(not available)                     →  conn.closed().await  ← NEW

stream.send_payload(Bytes)          →  tx.send_msg(Vec<u8>)
stream.recv_payload() → Bytes       →  rx.recv_msg() → Vec<u8>

stream.start_transfer(
    mode, compression, seq, size)   →  tx.start_xfer(mode)
send.send(Timestamp, Bytes)         →  xfer.send(Vec<u8>)
stream.end_transfer(final_seq)      →  xfer.end()

stream.accept_transfer()
  → ManiTransferRecvStreams::Dual {
      reliable, unreliable }        →  rx.accept_xfer() → RecvXfer
  → ManiTransferRecvStreams
      ::UnreliableOnly { unreliable }
reliable.recv() → Chunk             →  xfer.recv() → Option<Vec<u8>>
unreliable.recv() → Chunk

TransferMode::Dual                  →  XferMode::Dual
TransferMode::UnreliableOnly        →  XferMode::Unrel
(not available)                     →  XferMode::Rel  ← NEW

ServerConfig { keepalive_interval,
  supported_compression_types,
  protofish_config }                →  ServerConfig::new(addr, cert, key)
                                       .protofish.keepalive_interval = ...

ClientConfig { keepalive_range,
  supported_compression_types,
  protofish_config }                →  ClientConfig::new(addr)
                                       .protofish = ProtofishConfig { ... }

ProtofishConfig + ManiConfig        →  ProtofishConfig  (flat)

HashMap<String, Bytes>  (headers)   →  HashMap<String, String>

Timestamp(ms)                       →  (removed)
ManiStreamId(u64)                   →  ChanId(u64)  (from protofish3_proto)
SequenceNumber(u32)                 →  SequenceNumber(u32)  (same shape)
Chunk { timestamp, content }        →  Vec<u8>  (no wrapper)
CompressionType                     →  (removed)

ProtofishConnectionError            →  Error  (unified)
ManiStreamError                     →  Error::ChanClosed
TransferSendError                   →  Error
────────────────────────────────────────────────────────────────────────────────
```
