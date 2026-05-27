mod common;

use std::time::Duration;

use protofish3::ProtofishConfig;

/// Sanity test: with both QUIC keep-alive and driver-level keepalive disabled,
/// an idle connection stays open (no spurious closes).
#[tokio::test]
async fn idle_connection_no_keepalive_stays_open() {
    let pf = ProtofishConfig {
        initial_backpressure_credits: 8,
        xfer_credit_update_batch_size: Some(2),
        keepalive_interval: None,
        keepalive_timeout: None,
        ..ProtofishConfig::default()
    };

    let pair = common::pair_with(pf, Default::default(), Default::default()).await;
    let server_conn = pair.server_conn.clone();
    let _hold = (
        pair.client_conn,
        pair.client_sender,
        pair.client_receiver,
        pair.server_sender,
        pair.server_receiver,
    );

    let closed_within = tokio::time::timeout(Duration::from_millis(300), server_conn.closed())
        .await
        .is_ok();
    assert!(!closed_within, "idle connection should remain open");
}

/// With keepalive enabled and both peers alive, an idle connection must NOT
/// be closed by the driver's passive timeout. Regression test for the bug
/// where `Conn::handle_timeout` emitted nothing and an idle but healthy
/// connection self-destructed after `keepalive_timeout`.
#[tokio::test]
async fn idle_with_keepalive_enabled_stays_open() {
    let pf = ProtofishConfig {
        initial_backpressure_credits: 8,
        xfer_credit_update_batch_size: Some(2),
        keepalive_interval: Some(Duration::from_millis(40)),
        keepalive_timeout: Some(Duration::from_millis(250)),
        ..ProtofishConfig::default()
    };

    let pair = common::pair_with(pf, Default::default(), Default::default()).await;
    let server_conn = pair.server_conn.clone();
    let _hold = (
        pair.client_conn,
        pair.client_sender,
        pair.client_receiver,
        pair.server_sender,
        pair.server_receiver,
    );

    // Wait well past keepalive_timeout; the application-level PING ticker must
    // keep last_peer_activity fresh on both sides.
    let closed_within = tokio::time::timeout(Duration::from_secs(1), server_conn.closed())
        .await
        .is_ok();
    assert!(
        !closed_within,
        "idle connection with keepalive enabled should stay open"
    );
}

/// Drop the QUIC connection and observe that the driver-level keepalive timer
/// (or QUIC idle timeout) closes the surviving side within the configured
/// budget.
#[tokio::test]
async fn lost_peer_triggers_close() {
    let pf = ProtofishConfig {
        initial_backpressure_credits: 8,
        xfer_credit_update_batch_size: Some(2),
        keepalive_interval: Some(Duration::from_millis(40)),
        keepalive_timeout: Some(Duration::from_millis(250)),
        ..ProtofishConfig::default()
    };

    let pair = common::pair_with(pf, Default::default(), Default::default()).await;
    let server_conn = pair.server_conn.clone();

    // Hard-drop the client side: drop ALL client handles + the client endpoint
    // (held by the Server reference is server-side; client is in `_client`).
    drop(pair.client_conn);
    drop(pair.client_sender);
    drop(pair.client_receiver);
    drop(pair._client);

    // The driver-level keepalive timer (or QUIC idle timeout) should close the
    // server-side connection within roughly keepalive_timeout + slack.
    tokio::time::timeout(Duration::from_secs(2), server_conn.closed())
        .await
        .expect("server should detect lost peer within budget");
}
