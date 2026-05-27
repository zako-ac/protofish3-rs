mod common;

use protofish3::{ProtofishConfig, XferMode, XferRecv};

#[tokio::test]
async fn rel_xfer_many_chunks_in_order_with_credit_cycling() {
    let pf = ProtofishConfig {
        initial_backpressure_credits: 4,
        xfer_credit_update_batch_size: Some(2),
        keepalive_interval: None,
        keepalive_timeout: None,
        ..ProtofishConfig::default()
    };
    let pair = common::pair_with(pf, Default::default(), Default::default()).await;
    let client_sender = pair.client_sender;
    let mut server_receiver = pair.server_receiver;
    let _hold = (
        pair.client_receiver,
        pair.server_sender,
        pair.client_conn,
        pair.server_conn,
    );

    const N: usize = 200;

    let recv_task = tokio::spawn(async move {
        let XferRecv::Single(mut recv) = server_receiver.accept_xfer().await.unwrap() else {
            panic!("expected Single");
        };
        let mut received = Vec::with_capacity(N);
        while let Some(chunk) = recv.recv().await {
            received.push(chunk);
        }
        received
    });

    let mut xfer = client_sender.start_xfer(XferMode::Rel).await.unwrap();
    for i in 0..N {
        xfer.send(vec![i as u8; 4]).await.unwrap();
    }
    xfer.end().await.unwrap();

    let received = recv_task.await.unwrap();
    assert_eq!(received.len(), N);
    for (i, chunk) in received.iter().enumerate() {
        assert_eq!(chunk, &vec![i as u8; 4]);
    }
}
