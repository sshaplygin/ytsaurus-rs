//! Layer 1: bus, the TCP transport.
//!
//! [`packet`] is the sans-io half: pure functions between bytes and structs,
//! with no `async`. This module is the thin I/O part. It owns a socket, does
//! the handshake, and reads and writes full packets.

pub mod packet;

use bytes::{Bytes, BytesMut};
use prost::Message as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::error::{Error, Result};
use crate::guid::Guid;
use crate::le;
use crate::proto;
use packet::{Packet, PacketFlags, PacketType};

/// The four bytes before a serialized `THandshake`, which are the text "bush"
/// on the wire (`handshakeSignature` in `yt/go/bus/bus.go`).
pub const HANDSHAKE_SIGNATURE: u32 = 0x6873_7562;

/// The packet ID that the two sides use for the handshake: the GUID with a
/// first word of 1 and zeros in the other words.
fn handshake_packet_id() -> Guid {
    Guid::from_parts([1, 0, 0, 0])
}

/// `EEncryptionMode`. The crate implements only `Disabled`. TLS is a feature
/// for a subsequent version. The crate refuses a peer for which encryption
/// is mandatory, and does not silently continue without encryption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum EncryptionMode {
    /// No encryption. This client sends this value in its handshake.
    Disabled = 0,
    /// The handshake accepts a peer that sends this value. The connection
    /// stays without encryption.
    Optional = 1,
    /// The handshake fails with [`Error::Protocol`] for a peer that sends this
    /// value.
    Required = 2,
}

/// The maximum time for the connection and the handshake.
///
/// Without this limit, a proxy that accepts a connection and then sends
/// nothing looks the same as a slow proxy, and the caller waits forever. The
/// handshake is a plain read, and no layer above it sets a deadline.
pub const DEFAULT_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The number of bytes of one packet that the connection accepts.
///
/// The protocol permits 1 GB for each part. This default is much lower, so
/// that a corrupt or hostile length word cannot make the client read input
/// without a limit. A caller that reads very large rowsets can increase it.
///
/// This is a limit of the wire bytes. The memory that the received bytes use
/// is different: a part is 12 bytes of header on the wire and approximately
/// 44 bytes after decoding. `packet::DEFAULT_MAX_PART_COUNT` is the limit of
/// that multiplier, and the two limits are necessary together.
pub const DEFAULT_MAX_MESSAGE_SIZE: u64 = 512 * 1024 * 1024;

/// One TCP connection that uses bus, after the handshake is complete.
///
/// The read half and the write half are different items, so that the
/// connection actor can own one for each direction without a lock.
///
/// [`Bus::connect`] and [`Bus::connect_with`] make it. A pattern on it must
/// have `..`.
#[derive(Debug)]
#[non_exhaustive]
pub struct Bus {
    /// The read half of the connection.
    pub reader: BusReader,
    /// The write half of the connection.
    pub writer: BusWriter,
    /// The connection ID that this client sent in its handshake, for
    /// diagnostics.
    pub connection_id: Guid,
}

/// The read half of a [`Bus`]. It has the buffer for the bytes that arrive,
/// and the limits that it gives to the packet decoder.
#[derive(Debug)]
pub struct BusReader {
    stream: OwnedReadHalf,
    buffer: BytesMut,
    max_message_size: u64,
    max_part_count: u32,
}

/// The write half of a [`Bus`]. It has the buffer for the bytes of one
/// encoded packet.
#[derive(Debug)]
pub struct BusWriter {
    stream: OwnedWriteHalf,
    buffer: BytesMut,
}

impl Bus {
    /// Connects and does the handshake.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Bus::connect_with`].
    pub async fn connect(address: &str) -> Result<Self> {
        Self::connect_with(address, DEFAULT_MAX_MESSAGE_SIZE, DEFAULT_CONNECT_TIMEOUT).await
    }

    /// Connects with an explicit limit of the packet size and a connect
    /// deadline.
    ///
    /// The deadline includes the TCP connect and the handshake. A timeout for
    /// the connect alone does not find a peer that accepts and then sends
    /// nothing.
    ///
    /// # Errors
    ///
    /// - [`Error::Connect`]: the TCP connect fails, or the connect and the
    ///   handshake are not complete in `connect_timeout`.
    /// - [`Error::Io`]: an operation on the open socket fails, or the peer closes
    ///   the connection before its reply is complete.
    /// - [`Error::Packet`]: the reply is not a correct packet.
    /// - [`Error::Protocol`]: the reply is not a handshake message, or encryption
    ///   is mandatory for the peer.
    /// - [`Error::Decode`]: the `THandshake` of the peer does not parse.
    pub async fn connect_with(
        address: &str,
        max_message_size: u64,
        connect_timeout: std::time::Duration,
    ) -> Result<Self> {
        tokio::time::timeout(
            connect_timeout,
            Self::connect_inner(address, max_message_size),
        )
        .await
        .map_err(|_| Error::Connect {
            address: address.to_owned(),
            source: std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("no handshake within {connect_timeout:?}"),
            ),
        })?
    }

    async fn connect_inner(address: &str, max_message_size: u64) -> Result<Self> {
        let stream = TcpStream::connect(address)
            .await
            .map_err(|source| Error::Connect {
                address: address.to_owned(),
                source,
            })?;
        // Bus is a request/response protocol on connections that stay open
        // for a long time. Nagle adds a maximum of 40 ms to a small request,
        // and a small request must have low latency.
        stream.set_nodelay(true)?;

        let (read_half, write_half) = stream.into_split();
        let mut bus = Self {
            reader: BusReader {
                stream: read_half,
                buffer: BytesMut::with_capacity(64 * 1024),
                max_message_size,
                max_part_count: packet::DEFAULT_MAX_PART_COUNT,
            },
            writer: BusWriter {
                stream: write_half,
                buffer: BytesMut::with_capacity(64 * 1024),
            },
            connection_id: Guid::random(),
        };
        bus.handshake().await?;
        Ok(bus)
    }

    /// Sends the handshake of this client and reads the handshake of the
    /// peer.
    ///
    /// The client sends first. Each side sends a message packet with one
    /// part: the handshake signature, then a serialized `THandshake`.
    async fn handshake(&mut self) -> Result<()> {
        let handshake = proto::bus::THandshake {
            connection_id: self.connection_id.to_proto(),
            encryption_mode: Some(EncryptionMode::Disabled as i32),
            ..Default::default()
        };

        let mut part = Vec::with_capacity(4 + handshake.encoded_len());
        part.extend_from_slice(&HANDSHAKE_SIGNATURE.to_le_bytes());
        handshake
            .encode(&mut part)
            .expect("a Vec never runs out of room");

        self.writer
            .send(&Packet::message(
                handshake_packet_id(),
                vec![Some(Bytes::from(part))],
                PacketFlags::NONE,
            ))
            .await?;

        let reply = self.reader.receive().await?;
        if reply.packet_type != PacketType::Message {
            return Err(Error::Protocol(format!(
                "handshake reply is a {:?} packet, expected a message",
                reply.packet_type
            )));
        }
        if reply.id != handshake_packet_id() {
            return Err(Error::Protocol(format!(
                "handshake reply has packet id {}, expected {}",
                reply.id,
                handshake_packet_id()
            )));
        }
        let [Some(payload)] = reply.parts.as_slice() else {
            return Err(Error::Protocol(format!(
                "handshake reply has {} parts, expected exactly one",
                reply.parts.len()
            )));
        };
        if payload.len() < 4 {
            return Err(Error::Protocol(
                "handshake reply is too short to hold its signature".to_owned(),
            ));
        }
        let signature = le::u32_at(payload, 0);
        if signature != HANDSHAKE_SIGNATURE {
            return Err(Error::Protocol(format!(
                "handshake reply signature is {signature:#010x}, expected {HANDSHAKE_SIGNATURE:#010x}"
            )));
        }

        let peer =
            proto::bus::THandshake::decode(&payload[4..]).map_err(|source| Error::Decode {
                message: "THandshake",
                source,
            })?;
        if peer.encryption_mode == Some(EncryptionMode::Required as i32) {
            return Err(Error::Protocol(
                "the proxy requires encryption, which this crate does not implement yet".to_owned(),
            ));
        }

        Ok(())
    }
}

impl BusWriter {
    /// Writes one packet and flushes it.
    ///
    /// This function refuses a packet that is too large for the wire format.
    /// It does not write a truncated header, which breaks the connection
    /// permanently.
    ///
    /// # Errors
    ///
    /// - [`Error::Packet`]: [`packet::validate`] refuses the packet. The function
    ///   then writes no bytes.
    /// - [`Error::Io`]: the write or the flush fails.
    pub async fn send(&mut self, message: &Packet) -> Result<()> {
        self.buffer.clear();
        packet::encode(message, &mut self.buffer)?;
        self.stream.write_all(&self.buffer).await?;
        self.stream.flush().await?;
        Ok(())
    }

    /// Closes the write direction of the socket.
    /// # Errors
    ///
    /// Returns [`Error::Io`] if the socket gives an error.
    pub async fn shutdown(&mut self) -> Result<()> {
        self.stream.shutdown().await?;
        Ok(())
    }
}

impl BusReader {
    /// Reads until one full packet is available.
    ///
    /// # Errors
    ///
    /// - [`Error::Packet`]: [`packet::decode_with`] refuses the bytes.
    /// - [`Error::Io`]: the read fails, or the peer closes the connection before
    ///   a full packet arrives. In the second condition, the `ErrorKind` is
    ///   `UnexpectedEof`.
    pub async fn receive(&mut self) -> Result<Packet> {
        loop {
            if let Some(message) =
                packet::decode_with(&mut self.buffer, self.max_message_size, self.max_part_count)?
            {
                return Ok(message);
            }
            let read = self.stream.read_buf(&mut self.buffer).await?;
            if read == 0 {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "the proxy closed the connection",
                )));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    /// A stub that answers a handshake and implements no more of bus. It
    /// makes a test of the handshake possible without a cluster.
    async fn handshake_stub(reply: impl Fn(Packet) -> Option<Packet> + Send + 'static) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut read_half, mut write_half) = stream.into_split();
            let mut buffer = BytesMut::new();
            loop {
                match packet::decode(&mut buffer, DEFAULT_MAX_MESSAGE_SIZE) {
                    Ok(Some(request)) => {
                        if let Some(response) = reply(request) {
                            let mut out = BytesMut::new();
                            packet::encode(&response, &mut out).unwrap();
                            let _ = write_half.write_all(&out).await;
                            let _ = write_half.flush().await;
                        }
                        return;
                    }
                    Ok(None) => {}
                    Err(_) => return,
                }
                if read_half.read_buf(&mut buffer).await.unwrap_or(0) == 0 {
                    return;
                }
            }
        });
        address
    }

    /// The bytes of a handshake reply for a given packet ID.
    fn handshake_bytes(id: Guid) -> Vec<u8> {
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

    fn handshake_reply(mode: EncryptionMode) -> Packet {
        let handshake = proto::bus::THandshake {
            connection_id: Guid::random().to_proto(),
            encryption_mode: Some(mode as i32),
            ..Default::default()
        };
        let mut part = Vec::new();
        part.extend_from_slice(&HANDSHAKE_SIGNATURE.to_le_bytes());
        handshake.encode(&mut part).unwrap();
        Packet::message(
            handshake_packet_id(),
            vec![Some(Bytes::from(part))],
            PacketFlags::NONE,
        )
    }

    #[tokio::test]
    async fn the_client_speaks_first_and_its_handshake_is_well_formed() {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let sender = std::sync::Mutex::new(Some(sender));
        let address = handshake_stub(move |request| {
            if let Some(sender) = sender.lock().unwrap().take() {
                let _ = sender.send(request.clone());
            }
            Some(handshake_reply(EncryptionMode::Disabled))
        })
        .await;

        Bus::connect(&address)
            .await
            .expect("the handshake should succeed");

        let request = receiver.await.unwrap();
        assert_eq!(request.packet_type, PacketType::Message);
        assert_eq!(
            request.id,
            handshake_packet_id(),
            "the handshake packet id is 1-0-0-0"
        );
        assert_eq!(request.parts.len(), 1);

        let payload = request.parts[0].as_ref().unwrap();
        // All values are literals: these are the bytes that a proxy compares.
        // An assertion that uses the constants changes when the constants
        // change.
        assert_eq!(&payload[0..4], b"bush", "the signature spells bush");
        assert_eq!(HANDSHAKE_SIGNATURE, 0x6873_7562);
        assert_eq!(
            request.id.0,
            [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            "the handshake packet id is the GUID 1-0-0-0"
        );
        let handshake = proto::bus::THandshake::decode(&payload[4..]).unwrap();
        assert_eq!(handshake.encryption_mode, Some(0), "encryption is disabled");
    }

    #[tokio::test]
    async fn a_peer_that_requires_encryption_is_refused_not_downgraded() {
        let address = handshake_stub(|_| Some(handshake_reply(EncryptionMode::Required))).await;
        let error = Bus::connect(&address).await.unwrap_err();
        assert!(
            error.to_string().contains("requires encryption"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn a_handshake_with_the_wrong_signature_is_refused() {
        let address = handshake_stub(|_| {
            Some(Packet::message(
                handshake_packet_id(),
                vec![Some(Bytes::from_static(b"junk-and-more-junk"))],
                PacketFlags::NONE,
            ))
        })
        .await;
        let error = Bus::connect(&address).await.unwrap_err();
        assert!(
            error.to_string().contains("signature"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn a_handshake_with_the_wrong_packet_id_is_refused() {
        let address = handshake_stub(|_| {
            let mut reply = handshake_reply(EncryptionMode::Disabled);
            reply.id = Guid::from_parts([7, 0, 0, 0]);
            Some(reply)
        })
        .await;
        let error = Bus::connect(&address).await.unwrap_err();
        assert!(
            error.to_string().contains("packet id"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn a_closed_connection_is_an_error_not_a_hang() {
        let address = handshake_stub(|_| None).await;
        let error = Bus::connect(&address).await.unwrap_err();
        assert!(
            error.to_string().contains("closed the connection"),
            "unexpected error: {error}"
        );
    }

    /// A peer that accepts the connection and then sends nothing must not
    /// make the caller wait forever.
    #[tokio::test]
    async fn a_silent_peer_does_not_hang_the_connect() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        // The stub accepts the socket and keeps it open, and sends no reply.
        let _accepting = tokio::spawn(async move {
            let _held = listener.accept().await;
            std::future::pending::<()>().await;
        });

        let started = std::time::Instant::now();
        let error = Bus::connect_with(
            &address,
            DEFAULT_MAX_MESSAGE_SIZE,
            std::time::Duration::from_millis(200),
        )
        .await
        .unwrap_err();

        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "it waited too long"
        );
        assert!(
            error.to_string().contains("no handshake within"),
            "unexpected error: {error}"
        );
    }

    /// The reader must apply the limit that it got.
    ///
    /// The tests one layer down examine the limit fully: they give a limit
    /// directly to `packet::decode`. This test makes sure that `BusReader`
    /// passes its configured value. Only that value is between a hostile
    /// length word and a reservation without a limit.
    #[tokio::test]
    async fn the_reader_applies_its_own_size_ceiling() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();

        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut read_half, mut write_half) = stream.into_split();
            let mut buffer = BytesMut::new();
            // The stub answers the handshake, then announces a packet much
            // larger than the limit of this connection.
            loop {
                if let Ok(Some(request)) = packet::decode(&mut buffer, DEFAULT_MAX_MESSAGE_SIZE) {
                    let _ = write_half.write_all(&handshake_bytes(request.id)).await;
                    break;
                }
                if read_half.read_buf(&mut buffer).await.unwrap_or(0) == 0 {
                    return;
                }
            }
            let big = Packet::message(
                Guid::random(),
                vec![Some(Bytes::from(vec![0u8; 128 * 1024]))],
                PacketFlags::NONE,
            );
            let mut out = BytesMut::new();
            packet::encode(&big, &mut out).unwrap();
            let _ = write_half.write_all(&out).await;
            std::future::pending::<()>().await;
        });

        // A limit that is less than the packet that the peer sends next.
        let mut bus = Bus::connect_with(&address, 4096, DEFAULT_CONNECT_TIMEOUT)
            .await
            .expect("the handshake itself is small");
        let error = bus.reader.receive().await.unwrap_err();
        assert!(
            error.to_string().contains("more than the 4096"),
            "the reader ignored its ceiling: {error}"
        );
    }

    #[tokio::test]
    async fn connecting_to_a_closed_port_reports_the_address() {
        // Port 1 on loopback: reserved, and no process listens there.
        let error = Bus::connect("127.0.0.1:1").await.unwrap_err();
        assert!(
            error.to_string().contains("127.0.0.1:1"),
            "unexpected error: {error}"
        );
    }
}
