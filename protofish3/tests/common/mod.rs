#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Once;

use protofish3::{
    ChanReceiver, ChanSender, Client, ClientConfig, Connection, ProtofishConfig, Server,
    ServerConfig,
};
use protofish3_proto::AppEvent;

static CRYPTO_INIT: Once = Once::new();
static TRACING_INIT: Once = Once::new();

fn install_crypto_provider() {
    CRYPTO_INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
    TRACING_INIT.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_test_writer()
            .try_init();
    });
}

/// Generate a fresh self-signed cert+key for tests.
pub fn gen_cert() -> (
    Vec<rustls_pki_types::CertificateDer<'static>>,
    rustls_pki_types::PrivateKeyDer<'static>,
) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_der = cert.cert.der().clone();
    let key_der = rustls_pki_types::PrivateKeyDer::try_from(cert.signing_key.serialize_der())
        .unwrap();
    (vec![cert_der], key_der)
}

pub fn server_config(pf: ProtofishConfig) -> ServerConfig {
    let (chain, key) = gen_cert();
    install_crypto_provider();
    let mut cfg = ServerConfig::new("127.0.0.1:0".parse().unwrap(), chain, key);
    cfg.protofish = pf;
    cfg
}

pub fn client_config(pf: ProtofishConfig) -> ClientConfig {
    install_crypto_provider();
    let mut cfg = ClientConfig::new("127.0.0.1:0".parse().unwrap());
    cfg.dangerously_skip_verification = true;
    cfg.protofish = pf;
    cfg
}

pub struct Pair {
    pub client_conn: Connection,
    pub client_sender: ChanSender,
    pub client_receiver: ChanReceiver,
    pub server_conn: Connection,
    pub server_sender: ChanSender,
    pub server_receiver: ChanReceiver,
    pub _server: Arc<Server>,
    pub _client: Arc<Client>,
}

/// Default protofish config used by most tests: small backpressure credits to
/// exercise credit cycling, no driver-level keepalive.
pub fn test_pf() -> ProtofishConfig {
    ProtofishConfig {
        initial_backpressure_credits: 8,
        xfer_credit_update_batch_size: Some(2),
        keepalive_interval: None,
        keepalive_timeout: None,
        ..ProtofishConfig::default()
    }
}

/// Stand up a client+server, complete handshake, and return both halves on
/// both sides. Default headers are empty.
pub async fn pair() -> Pair {
    pair_with(test_pf(), HashMap::new(), HashMap::new()).await
}

pub async fn pair_with(
    pf: ProtofishConfig,
    client_headers: HashMap<String, String>,
    server_response_headers: HashMap<String, String>,
) -> Pair {
    let server = Arc::new(Server::bind(server_config(pf.clone())).unwrap());
    let server_addr: SocketAddr = server.local_addr().unwrap();

    let server_task = {
        let server = server.clone();
        let resp = server_response_headers;
        tokio::spawn(async move {
            let incoming = server.accept().await.expect("server accept");
            let hs = incoming.accept().await.expect("hs accept");
            let (conn, sender, receiver) = hs.accept(resp).await.expect("hs accept ok");
            (conn, sender, receiver)
        })
    };

    let client = Arc::new(Client::bind(client_config(pf)).unwrap());
    let (client_conn, client_sender, client_receiver) = client
        .connect(server_addr, "localhost", client_headers)
        .await
        .expect("client connect");

    let (server_conn, server_sender, server_receiver) = server_task.await.unwrap();

    Pair {
        client_conn,
        client_sender,
        client_receiver,
        server_conn,
        server_sender,
        server_receiver,
        _server: server,
        _client: client,
    }
}

/// Helper used by tests that bypass the wrapper: collect AppEvents from the
/// proto. Kept for symmetry with the proto-side `tests/common`.
#[allow(dead_code)]
pub fn matches_xfer_data(ev: &AppEvent) -> bool {
    matches!(ev, AppEvent::XferData { .. })
}
