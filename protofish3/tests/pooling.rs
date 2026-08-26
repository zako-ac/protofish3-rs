mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use protofish3::{Client, ReconnectConfig, ReconnectingClient, Server};

#[tokio::test]
async fn pool_round_robins_and_survives_single_conn_close() {
    let server = Arc::new(Server::bind(common::server_config(common::test_pf())).unwrap());
    let addr: SocketAddr = server.local_addr().unwrap();

    // Tell the server which pooled connection to close, once the test says so.
    let (close_tx, close_rx) = tokio::sync::oneshot::channel::<usize>();

    let server_task = {
        let server = server.clone();
        tokio::spawn(async move {
            // Accept and handshake `pool_size` connections (one per slot).
            let mut conns = Vec::new();
            for _ in 0..2 {
                let incoming = server.accept().await.unwrap();
                let hs = incoming.accept().await.unwrap();
                let (conn, _s, _r) = hs.accept(HashMap::new()).await.unwrap();
                conns.push(conn);
            }
            // Hold until the test asks us to tear down one connection.
            let idx = close_rx.await.unwrap();
            conns[idx].close(7);
            // Keep the surviving connection (and any reconnection) alive.
            tokio::time::sleep(Duration::from_secs(3)).await;
        })
    };

    let client = Arc::new(Client::bind(common::client_config(common::test_pf())).unwrap());
    let cfg = ReconnectConfig {
        initial_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(40),
        backoff_multiplier: 1.5,
        max_retries: None,
        pool_size: 2,
    };
    let rc = ReconnectingClient::connect(client, addr, "localhost", HashMap::new(), cfg)
        .await
        .expect("pooled connect");

    // Opening channels must work across the pool.
    for _ in 0..8 {
        let (_s, _r) = rc.open_chan().await.expect("open_chan on pool");
    }

    // Tear down one pooled connection server-side.
    let _ = close_tx.send(0);

    // open_chan must keep working: either routed to the surviving connection or
    // after transparently reconnecting the closed slot.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut opened_after = 0usize;
    while tokio::time::Instant::now() < deadline && opened_after == 0 {
        match tokio::time::timeout(Duration::from_millis(500), rc.open_chan()).await {
            Ok(Ok((_s, _r))) => opened_after += 1,
            _ => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    assert!(
        opened_after > 0,
        "open_chan should succeed after one pooled connection is closed"
    );

    server_task.abort();
}
