mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use protofish3::{
    Client, ClientConfig, Error, ProtofishConfig, ReconnectConfig, ReconnectingClient, Server,
};

fn fast_pf() -> ProtofishConfig {
    ProtofishConfig {
        initial_backpressure_credits: 8,
        xfer_credit_update_batch_size: Some(2),
        // Very short keepalive so the QUIC idle timeout fails quickly when
        // the server is absent (no slow 45s default).
        keepalive_interval: Some(Duration::from_millis(50)),
        keepalive_timeout: Some(Duration::from_millis(200)),
        ..ProtofishConfig::default()
    }
}

fn fast_client_cfg() -> ClientConfig {
    let mut cfg = common::client_config(fast_pf());
    cfg.handshake_timeout = Duration::from_millis(300);
    cfg
}

#[tokio::test]
async fn max_retries_exceeded_when_server_absent() {
    let server = Server::bind(common::server_config(common::test_pf())).unwrap();
    let addr: SocketAddr = server.local_addr().unwrap();
    drop(server);

    let client = Arc::new(Client::bind(fast_client_cfg()).unwrap());
    let cfg = ReconnectConfig {
        initial_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(40),
        backoff_multiplier: 1.5,
        max_retries: Some(2),
        pool_size: 1,
    };
    let result = ReconnectingClient::connect(client, addr, "localhost", HashMap::new(), cfg).await;
    match result {
        Err(Error::MaxRetriesExceeded) => {}
        Err(other) => panic!("expected MaxRetriesExceeded, got {other:?}"),
        Ok(_) => panic!("expected error, got Ok"),
    }
}

#[tokio::test]
async fn reconnects_after_server_drop() {
    // Spin up a server, hold the bound socket so the address stays stable
    // across rebinds via an explicit reuse pattern.
    let server = Arc::new(Server::bind(common::server_config(common::test_pf())).unwrap());
    let addr: SocketAddr = server.local_addr().unwrap();

    // Coordinate the close with the test so the initial `client.connect` is
    // guaranteed to have completed before the server tears its conn down.
    // Without this, `client.connect` itself can race the close and silently
    // succeed on a retry — consuming the server's second accept slot before
    // the test ever asks for a reconnect.
    let (close_tx, close_rx) = tokio::sync::oneshot::channel::<()>();

    // Server task: accept first connection, wait for the test signal, close
    // the first connection, then accept a second connection and complete
    // handshake successfully.
    let server_task = {
        let server = server.clone();
        tokio::spawn(async move {
            // First attempt: complete handshake, then wait for signal to close.
            let incoming = server.accept().await.unwrap();
            let hs = incoming.accept().await.unwrap();
            let (conn, _s, _r) = hs.accept(HashMap::new()).await.unwrap();
            let _ = close_rx.await;
            conn.close(7);
            // Second attempt: accept normally.
            let incoming = server.accept().await.unwrap();
            let hs = incoming.accept().await.unwrap();
            let (_conn, _s, _r) = hs.accept(HashMap::new()).await.unwrap();
            // Keep the second connection open until the test finishes.
            tokio::time::sleep(Duration::from_secs(2)).await;
        })
    };

    let client = Arc::new(Client::bind(common::client_config(common::test_pf())).unwrap());
    let cfg = ReconnectConfig {
        initial_backoff: Duration::from_millis(30),
        max_backoff: Duration::from_millis(60),
        backoff_multiplier: 1.5,
        max_retries: Some(5),
        pool_size: 1,
    };
    let rc = ReconnectingClient::connect(client, addr, "localhost", HashMap::new(), cfg)
        .await
        .expect("initial connect");
    let gen_before = rc.current_generation().await;

    // Now that the initial connect is fully settled on both sides, tell the
    // server to close its first connection.
    let _ = close_tx.send(());

    // Wait until the cached connection has observed the server's close so the
    // next open_chan is forced through ensure_connected's reconnect path.
    {
        let mut sub = rc.subscribe_reconnect();
        // Drain "current" generation.
        let _ = sub.borrow_and_update();
        // Loop open_chan until the generation advances or we hit a hard
        // timeout. Each invocation may succeed/fail depending on whether the
        // close has propagated; we retry on failure.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut got_pair = None;
        loop {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            match tokio::time::timeout(Duration::from_millis(500), rc.open_chan()).await {
                Ok(Ok(pair)) => {
                    if rc.current_generation().await > gen_before {
                        got_pair = Some(pair);
                        break;
                    }
                    // Connection still on gen 1 — drop the pair so the cached
                    // connection notices the server's close, and loop.
                    drop(pair);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                _ => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
        let _pair = got_pair.expect("open_chan should eventually succeed after reconnect");
    }

    let gen_after = rc.current_generation().await;
    assert!(
        gen_after > gen_before,
        "generation should have advanced (before={gen_before}, after={gen_after})"
    );

    server_task.abort();
}
