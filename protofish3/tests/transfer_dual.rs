mod common;

use protofish3::{XferMode, XferRecv};

#[tokio::test]
async fn dual_xfer_end_to_end() {
    let pair = common::pair().await;
    let client_sender = pair.client_sender;
    let mut server_receiver = pair.server_receiver;
    let _hold = (
        pair.client_receiver,
        pair.server_sender,
        pair.client_conn,
        pair.server_conn,
    );

    const N: usize = 8;

    // Run the sender concurrently so credit grants from the receiver can flow back.
    let send_task = tokio::spawn(async move {
        let mut xfer = client_sender.start_xfer(XferMode::Dual).await.unwrap();
        for i in 0..N {
            xfer.send(vec![i as u8; 4]).await.unwrap();
        }
        xfer.end().await.unwrap();
    });

    // Accept the xfer in the current task (borrows server_receiver).
    let XferRecv::Dual(mut dual) = server_receiver.accept_xfer().await.unwrap() else {
        panic!("expected Dual");
    };

    // Drain both streams concurrently via select until unrel closes.
    let mut unrel_received: Vec<Vec<u8>> = Vec::new();
    let mut rel_received: Vec<Vec<u8>> = Vec::new();

    loop {
        tokio::select! {
            chunk = dual.unrel.recv() => {
                match chunk {
                    Some(c) => unrel_received.push(c),
                    None => break,
                }
            }
            chunk = dual.rel.recv() => {
                if let Some(c) = chunk { rel_received.push(c); }
            }
        }
    }
    // Drain any rel items that arrived after the last unrel chunk.
    while let Some(c) = dual.rel.recv().await {
        rel_received.push(c);
    }

    send_task.await.unwrap();

    // Reliable stream must deliver all N chunks in order.
    assert_eq!(rel_received.len(), N, "rel must deliver all chunks");
    for (i, chunk) in rel_received.iter().enumerate() {
        assert_eq!(chunk, &vec![i as u8; 4], "rel chunk {i} wrong");
    }

    // Unreliable stream delivers each chunk exactly once (loopback = no loss).
    assert_eq!(unrel_received.len(), N, "unrel must deliver all chunks (loopback)");
}

#[tokio::test]
async fn dual_rel_is_ordered() {
    let pair = common::pair().await;
    let client_sender = pair.client_sender;
    let mut server_receiver = pair.server_receiver;
    let _hold = (
        pair.client_receiver,
        pair.server_sender,
        pair.client_conn,
        pair.server_conn,
    );

    // N > initial_backpressure_credits: requires the receiver to grant credits
    // back while the sender is still sending.
    const N: usize = 20;

    let send_task = tokio::spawn(async move {
        let mut xfer = client_sender.start_xfer(XferMode::Dual).await.unwrap();
        for i in 0..N {
            xfer.send(vec![i as u8]).await.unwrap();
        }
        xfer.end().await.unwrap();
    });

    let XferRecv::Dual(mut dual) = server_receiver.accept_xfer().await.unwrap() else {
        panic!("expected Dual");
    };

    let mut rel_received: Vec<Vec<u8>> = Vec::new();
    let mut unrel_count = 0usize;

    loop {
        tokio::select! {
            chunk = dual.unrel.recv() => {
                match chunk {
                    Some(_) => unrel_count += 1,
                    None => break,
                }
            }
            chunk = dual.rel.recv() => {
                if let Some(c) = chunk { rel_received.push(c); }
            }
        }
    }
    while let Some(c) = dual.rel.recv().await {
        rel_received.push(c);
    }

    send_task.await.unwrap();

    assert_eq!(rel_received.len(), N, "rel must deliver all {N} chunks");
    assert_eq!(unrel_count, N, "unrel must deliver all {N} chunks");
    for (i, chunk) in rel_received.iter().enumerate() {
        assert_eq!(chunk, &vec![i as u8], "rel chunk {i} out of order");
    }
}
