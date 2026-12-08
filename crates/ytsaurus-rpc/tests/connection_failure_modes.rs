//! The failure modes of a connection, and what a caller gets in each.
//!
//! Each test here is for a defect that occurred. A client of a multiplexed
//! protocol has failure modes that a request/response client does not have.
//! The worst are those in which a caller waits with no end and gets no error.
//! They look like a slow cluster and not like a defect.
//!
//! Each test uses a stub peer that has one incorrect behavior. An actual
//! proxy does not corrupt a packet or stop its reads when a test tells it to.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use ytsaurus_rpc::bus::packet::{self, Packet, PacketFlags};
use ytsaurus_rpc::bus::{DEFAULT_MAX_MESSAGE_SIZE, HANDSHAKE_SIGNATURE};
use ytsaurus_rpc::connection::Connection;
use ytsaurus_rpc::guid::Guid;
use ytsaurus_rpc::proto;

fn handshake_reply(id: Guid) -> Vec<u8> {
    let handshake = proto::bus::THandshake {
        connection_id: Guid::random().to_proto(),
        encryption_mode: Some(0),
        ..Default::default()
    };
    let mut part = Vec::new();
    part.extend_from_slice(&HANDSHAKE_SIGNATURE.to_le_bytes());
    handshake.encode(&mut part).unwrap();
    let reply = Packet::message(id, vec![Some(Bytes::from(part))], PacketFlags::NONE);
    let mut out = BytesMut::new();
    packet::encode(&reply, &mut out).unwrap();
    out.to_vec()
}

/// A corrupt packet stops the reader task. The connection must then give an
/// error for new calls and must not accept calls that get no answer.
///
/// The reader gives each response to its caller. Thus after the reader stops,
/// no call can complete. Without the error, a subsequent call with no timeout
/// waits with no end. The connection puts the request in the queue, the
/// writer sends it, and there is no reader to route the answer. The client
/// rejects a malformed packet by design. Thus each cause that corrupts a byte
/// on the wire gets to this point.
#[tokio::test]
async fn a_call_after_the_reader_dies_fails_rather_than_hanging() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();

    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut read_half, mut write_half) = stream.into_split();
        let mut buffer = BytesMut::new();
        // The stub reads the handshake.
        loop {
            if let Ok(Some(request)) = packet::decode(&mut buffer, DEFAULT_MAX_MESSAGE_SIZE) {
                write_half
                    .write_all(&handshake_reply(request.id))
                    .await
                    .unwrap();
                break;
            }
            if read_half.read_buf(&mut buffer).await.unwrap() == 0 {
                return;
            }
        }
        // The stub then sends one packet with a broken signature. The decoder
        // of the client gives an error, and that error stops its read loop.
        let mut junk = BytesMut::new();
        packet::encode(
            &Packet::message(
                Guid::random(),
                vec![Some(Bytes::from_static(b"x"))],
                PacketFlags::NONE,
            ),
            &mut junk,
        )
        .unwrap();
        junk[0] ^= 0xff;
        write_half.write_all(&junk).await.unwrap();
        // The stub keeps the socket open and continues to drain it. Thus the
        // writer half has no error.
        let mut sink = vec![0u8; 4096];
        loop {
            if read_half.read(&mut sink).await.unwrap_or(0) == 0 {
                return;
            }
        }
    });

    let connection = Connection::connect(&address, None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(connection.is_closed(), "the reader task should have died");

    let request = proto::api::TReqPingTransaction {
        transaction_id: Guid::random().to_proto(),
        ..Default::default()
    };
    let call = connection.invoke::<proto::api::TRspPingTransaction>(
        "PingTransaction",
        &request,
        Vec::new(),
        None,
        "TRspPingTransaction",
    );
    let outcome = tokio::time::timeout(Duration::from_millis(1500), call).await;
    let error = match outcome {
        Err(_) => panic!("the call never returned after the reader died"),
        Ok(result) => result.expect_err("a dead connection cannot answer"),
    };

    // The *type* of the error is important, not only that the call returned.
    // The connection rejected this call because the connection is closed. A
    // timeout report tells a caller to wait and try again, when there is
    // nothing to wait for.
    assert!(
        matches!(error, ytsaurus_rpc::Error::ConnectionClosed { .. }),
        "expected ConnectionClosed, got {error}"
    );
}

/// A deadline must include the time in the queue, not only the wait for the
/// reply.
///
/// The outbound channel has a limit, and that limit makes backpressure real.
/// But when a peer stops its reads, the writer stops, the channel becomes
/// full, and then `send` blocks. Thus a deadline that applies only to the
/// reply is no deadline in the condition in which a deadline is most
/// necessary for a caller.
/// With the deadline on the reply only, 134 of these 200 calls were not
/// complete three seconds after the start of a 100 ms deadline.
#[tokio::test]
async fn a_stalled_peer_does_not_outlast_the_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();

    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut read_half, mut write_half) = stream.into_split();
        let mut buffer = BytesMut::new();
        loop {
            if let Ok(Some(request)) = packet::decode(&mut buffer, DEFAULT_MAX_MESSAGE_SIZE) {
                write_half
                    .write_all(&handshake_reply(request.id))
                    .await
                    .unwrap();
                break;
            }
            if read_half.read_buf(&mut buffer).await.unwrap() == 0 {
                return;
            }
        }
        // The stub reads no more bytes and does not close the socket.
        tokio::time::sleep(Duration::from_secs(120)).await;
        drop(read_half);
    });

    let connection = Arc::new(Connection::connect(&address, None).await.unwrap());
    let finished = Arc::new(AtomicUsize::new(0));
    let attachment = Bytes::from(vec![0u8; 1024 * 1024]);

    let mut handles = Vec::new();
    for _ in 0..200 {
        let connection = Arc::clone(&connection);
        let finished = Arc::clone(&finished);
        let attachment = attachment.clone();
        handles.push(tokio::spawn(async move {
            let _ = connection
                .invoke::<proto::api::TRspPingTransaction>(
                    "PingTransaction",
                    &proto::api::TReqPingTransaction {
                        transaction_id: Guid::random().to_proto(),
                        ..Default::default()
                    },
                    vec![attachment],
                    Some(Duration::from_millis(100)),
                    "TRspPingTransaction",
                )
                .await;
            finished.fetch_add(1, Ordering::Relaxed);
        }));
    }

    tokio::time::sleep(Duration::from_secs(3)).await;
    let done = finished.load(Ordering::Relaxed);
    println!("after 3 s, {done}/200 calls with a 100 ms timeout have returned");
    assert_eq!(
        done,
        200,
        "HANG CONFIRMED: {} of 200 calls are still stuck 30x past their timeout",
        200 - done
    );
}

/// A drop of a call sends the cancellation of the protocol.
///
/// This test is a copy of a unit test by design. This test goes through a
/// real socket and not through the in-process stub. Thus it examines the
/// encoding and the framing of the cancellation message, and also the
/// decision to send it.
#[tokio::test]
async fn dropping_a_call_cancels_it_through_a_real_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (seen_sender, mut seen) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();

    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut read_half, mut write_half) = stream.into_split();
        let mut buffer = BytesMut::new();
        let mut handshaken = false;
        loop {
            match packet::decode(&mut buffer, DEFAULT_MAX_MESSAGE_SIZE) {
                Ok(Some(request)) => {
                    if !handshaken {
                        handshaken = true;
                        write_half
                            .write_all(&handshake_reply(request.id))
                            .await
                            .unwrap();
                    } else if let Some(Some(part)) = request.parts.first() {
                        let _ = seen_sender.send(part[0..4].to_vec());
                    }
                    continue;
                }
                Ok(None) => {}
                Err(_) => return,
            }
            if read_half.read_buf(&mut buffer).await.unwrap_or(0) == 0 {
                return;
            }
        }
    });

    let connection = Connection::connect(&address, None).await.unwrap();
    let request = proto::api::TReqPingTransaction {
        transaction_id: Guid::random().to_proto(),
        ..Default::default()
    };
    {
        let call = connection.invoke::<proto::api::TRspPingTransaction>(
            "PingTransaction",
            &request,
            Vec::new(),
            None,
            "TRspPingTransaction",
        );
        let _ = tokio::time::timeout(Duration::from_millis(150), call).await;
    }
    tokio::time::sleep(Duration::from_millis(400)).await;

    let mut tags = Vec::new();
    while let Ok(tag) = seen.try_recv() {
        tags.push(String::from_utf8_lossy(&tag).into_owned());
    }
    println!("messages the proxy saw: {tags:?}");
    assert!(
        tags.iter().any(|tag| tag == "rpcc"),
        "NO CANCELLATION: dropping the future sent {tags:?}, no rpcc"
    );
}
