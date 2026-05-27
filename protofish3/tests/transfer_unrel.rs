mod common;

use protofish3::{XferMode, XferRecv};

#[tokio::test]
async fn unrel_xfer_loopback_no_loss() {
    let pair = common::pair().await;
    let client_sender = pair.client_sender;
    let mut server_receiver = pair.server_receiver;
    let _hold = (
        pair.client_receiver,
        pair.server_sender,
        pair.client_conn,
        pair.server_conn,
    );

    const N: usize = 16;

    let recv_task = tokio::spawn(async move {
        let XferRecv::Single(mut recv) = server_receiver.accept_xfer().await.unwrap() else {
            panic!("expected Single");
        };
        let mut received = Vec::new();
        while let Some(chunk) = recv.recv().await {
            received.push(chunk);
        }
        received
    });

    let mut xfer = client_sender.start_xfer(XferMode::Unrel).await.unwrap();
    for i in 0..N {
        xfer.send(vec![i as u8; 4]).await.unwrap();
    }
    xfer.end().await.unwrap();

    let received = recv_task.await.unwrap();
    assert_eq!(received.len(), N, "loopback should not drop datagrams");
}
