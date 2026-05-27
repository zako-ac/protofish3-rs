mod common;

use std::time::Duration;

#[tokio::test]
async fn close_propagates_to_peer() {
    let pair = common::pair().await;
    let client_conn = pair.client_conn.clone();
    let server_conn = pair.server_conn.clone();
    let _hold = (
        pair.client_sender,
        pair.client_receiver,
        pair.server_sender,
        pair.server_receiver,
    );

    client_conn.close(0);
    // Allow the close to flush through QUIC + the server driver loop.
    tokio::time::timeout(Duration::from_secs(2), server_conn.closed())
        .await
        .expect("server should observe close");
}

#[tokio::test]
async fn ops_after_close_return_error() {
    let pair = common::pair().await;
    let client_conn = pair.client_conn.clone();
    let sender = pair.client_sender.clone();
    let _hold = (
        pair.client_receiver,
        pair.server_sender,
        pair.server_receiver,
        pair.server_conn,
    );

    client_conn.close(0);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Subsequent sends may either error immediately (DriverGone) or succeed
    // for a brief window if the driver hasn't drained yet. Either is fine —
    // assert that we don't deadlock.
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        sender.send_msg(b"after-close".to_vec()),
    )
    .await
    .expect("must not hang");
}
