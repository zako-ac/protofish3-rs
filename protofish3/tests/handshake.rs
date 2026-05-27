mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use common::{client_config, server_config, test_pf};
use protofish3::{Client, Error, Server};

#[tokio::test]
async fn handshake_accept_roundtrip_headers() {
    let mut client_headers = HashMap::new();
    client_headers.insert("auth".into(), "token".into());
    let mut server_resp = HashMap::new();
    server_resp.insert("session".into(), "abc".into());

    let pair = common::pair_with(test_pf(), client_headers.clone(), server_resp.clone()).await;
    assert_eq!(pair.client_conn.role(), protofish3::Role::Client);
    assert_eq!(pair.server_conn.role(), protofish3::Role::Server);
    assert_eq!(pair.client_sender.id(), pair.server_sender.id());
}

#[tokio::test]
async fn handshake_reject_closes_client() {
    let server = Arc::new(Server::bind(server_config(test_pf())).unwrap());
    let server_addr: SocketAddr = server.local_addr().unwrap();

    let server_task = {
        let server = server.clone();
        tokio::spawn(async move {
            let incoming = server.accept().await.unwrap();
            let hs = incoming.accept().await.unwrap();
            hs.reject(HashMap::new()).await.unwrap();
        })
    };

    let client = Client::bind(client_config(test_pf())).unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        client.connect(server_addr, "localhost", HashMap::new()),
    )
    .await
    .expect("not timeout");

    match result {
        Err(Error::HandshakeRejected) => {}
        Err(err) => panic!("expected HandshakeRejected, got {err:?}"),
        Ok(_) => panic!("expected HandshakeRejected, got Ok"),
    }

    server_task.await.unwrap();
}
