mod common;

#[tokio::test]
async fn send_recv_msg_each_direction() {
    let mut pair = common::pair().await;

    pair.client_sender.send_msg(b"hello".to_vec()).await.unwrap();
    let got = pair.server_receiver.recv_msg().await.unwrap();
    assert_eq!(got, b"hello");

    pair.server_sender.send_msg(b"world".to_vec()).await.unwrap();
    let got = pair.client_receiver.recv_msg().await.unwrap();
    assert_eq!(got, b"world");
}

#[tokio::test]
async fn msg_interleaved_with_rel_xfer() {
    let pair = common::pair().await;
    let client_sender = pair.client_sender;
    let mut server_receiver = pair.server_receiver;
    // Keep these to prevent connection-closed drop ordering issues.
    let _client_receiver = pair.client_receiver;
    let _server_sender = pair.server_sender;
    let _client_conn = pair.client_conn;
    let _server_conn = pair.server_conn;

    let mut send_xfer = client_sender
        .start_xfer(protofish3::XferMode::Rel)
        .await
        .unwrap();

    let server_accept = tokio::spawn(async move {
        let chunks;
        {
            let protofish3::XferRecv::Single(mut recv) =
                server_receiver.accept_xfer().await.unwrap()
            else {
                panic!("expected Single");
            };
            let mut buf = Vec::new();
            while let Some(chunk) = recv.recv().await {
                buf.push(chunk);
            }
            chunks = buf;
        }
        let msg = server_receiver.recv_msg().await.unwrap();
        (chunks, msg)
    });

    send_xfer.send(vec![1, 2, 3]).await.unwrap();
    client_sender.send_msg(b"ping".to_vec()).await.unwrap();
    send_xfer.send(vec![4, 5, 6]).await.unwrap();
    send_xfer.end().await.unwrap();

    let (chunks, msg) = server_accept.await.unwrap();
    assert_eq!(chunks, vec![vec![1, 2, 3], vec![4, 5, 6]]);
    assert_eq!(msg, b"ping");
}
