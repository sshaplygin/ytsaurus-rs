//! The connection actor.
//!
//! One TCP connection has many concurrent requests, so background tasks own
//! the socket and the caller does not. A writer task drains a bounded
//! channel. Thus backpressure applies, and a caller without control cannot
//! put memory without limit into the queue. A reader task gives each
//! response to the `oneshot` that waits for it, by request ID.
//!
//! Cancellation is at the protocol level. When the caller drops the future
//! that [`Connection::invoke`] returns, the connection sends the cancellation
//! message of the protocol. A timeout only on the client lets the proxy
//! continue to do work that no one reads.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use prost::Message;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

use crate::bus::packet::{Packet, PacketFlags, PacketType};
use crate::bus::{Bus, BusReader, BusWriter};
use crate::error::{Error, Result};
use crate::guid::Guid;
use crate::proto;
use crate::rpc::{self, ResponseMessage};

/// The number of outbound messages that the queue accepts before senders
/// wait.
const OUTBOUND_QUEUE: usize = 64;

/// The number of calls that can be in progress on one connection.
///
/// An outbound queue is a limit of the packets that the writer did not get.
/// It is not a limit of the requests that the proxy accepted and did not
/// answer. This constant is the second limit. One permit stays from the
/// registration until the response, or until the write of the cancellation
/// packet when the caller goes away.
const MAX_IN_FLIGHT: usize = 256;

/// The number of cancellations that the queue accepts.
///
/// A cancellation owns the permit of its call until the writer sends it. As
/// a result, a maximum of [`MAX_IN_FLIGHT`] cancellations can be there, and
/// this channel cannot be full while a new cancellation must have a slot.
/// The writer gets a cancellation first. Thus a backlog of requests cannot
/// prevent a cancellation.
const CANCEL_QUEUE: usize = MAX_IN_FLIGHT;

/// The callers that wait for responses, and the condition of the connection
/// (usable or not).
///
/// The two are in one lock by design. A caller registers itself, and the
/// reader task declares that the connection is dead. If the two can
/// interleave, a caller can register immediately after the reader cleared
/// the map. That caller then waits for a response that no one sends.
#[derive(Debug, Default)]
struct Waiters {
    closed: bool,
    by_request: HashMap<Guid, oneshot::Sender<ResponseMessage>>,
}

impl Waiters {
    /// Marks the connection as dead and wakes all callers that wait on it. The
    /// drop of the senders changes a connection that is gone into an error for
    /// each caller. Without the drop, each caller waits forever.
    fn close(&mut self) {
        self.closed = true;
        self.by_request.clear();
    }
}

type Pending = Arc<Mutex<Waiters>>;
type InFlight = Arc<Semaphore>;

/// A protocol cancellation that waits for the writer.
///
/// By design, the permit goes with the packet, and [`PendingGuard::drop`]
/// does not release it. If the release occurs when the packet goes into the
/// queue, a new call can time out. That call can then overflow this queue
/// while the socket blocks a cancellation that came before.
#[derive(Debug)]
struct Cancellation {
    packet: Packet,
    _permit: OwnedSemaphorePermit,
}

enum Outgoing {
    Request(Packet),
    Cancellation(Cancellation),
}

/// A live connection to one RPC proxy.
///
/// The drop of a connection stops the two background tasks and releases the
/// socket. This is not automatic. The writer stops when the last sender is
/// gone. But without an abort, the reader stays in `receive()` with the read
/// half until the peer closes. If the peer does not close, the task and its
/// file descriptor stay for the life of the process.
pub struct Connection {
    outbound: mpsc::Sender<Packet>,
    cancels: mpsc::Sender<Cancellation>,
    pending: Pending,
    in_flight: InFlight,
    address: String,
    token: Option<String>,
    closed: Arc<AtomicBool>,
    reader_task: tokio::task::JoinHandle<()>,
}

/// Shows if a token is set. It does not show the token.
impl std::fmt::Debug for Connection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Connection")
            .field("address", &self.address)
            .field("has_token", &self.token.is_some())
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // The abort stops `read_loop` before its end, so on this path nothing
        // sets `closed` and nothing wakes the waiters. This is sound only because
        // each pending call has a strong reference to the connection, directly
        // or through a borrow of its owner. `invoke` borrows the `Connection`,
        // and a `Client` or `Transaction` that a spawned future owns keeps the
        // `Arc` around it. Thus no waiter stays that must wake, and no one can
        // ask for a waiter after this. Code that gives calls that live longer
        // than the connection, for example a future that does not hold the
        // connection, must close the waiters here.
        self.reader_task.abort();
    }
}

impl Connection {
    /// Connects to a proxy and starts the reader task and the writer task.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Bus::connect`].
    pub async fn connect(address: &str, token: Option<String>) -> Result<Self> {
        let bus = Bus::connect(address).await?;
        Ok(Self::from_bus(bus, address.to_owned(), token))
    }

    fn from_bus(bus: Bus, address: String, token: Option<String>) -> Self {
        let Bus { reader, writer, .. } = bus;
        let pending: Pending = Arc::default();
        let in_flight = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
        let closed = Arc::new(AtomicBool::new(false));
        let (outbound, outbound_receiver) = mpsc::channel(OUTBOUND_QUEUE);
        let (cancels, cancel_receiver) = mpsc::channel(CANCEL_QUEUE);

        tokio::spawn(write_loop(
            writer,
            outbound_receiver,
            cancel_receiver,
            Arc::clone(&pending),
            Arc::clone(&in_flight),
            Arc::clone(&closed),
        ));
        let reader_task = tokio::spawn(read_loop(
            reader,
            Arc::clone(&pending),
            Arc::clone(&in_flight),
            Arc::clone(&closed),
        ));

        Self {
            outbound,
            cancels,
            pending,
            in_flight,
            address,
            token,
            closed,
            reader_task,
        }
    }

    /// The address of this connection.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// True if the connection failed or is closed.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Relaxed)
    }

    /// Calls one method and waits for its response.
    ///
    /// The request header sends the timeout to the server, and the client
    /// also applies it locally, so that the two agree. With only a local
    /// timeout, the proxy continues to do the work. With only a server
    /// timeout, the caller continues to wait if the connection stops.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`invoke_raw`](Self::invoke_raw), and the errors of
    /// [`ResponseMessage::decode_body`] for the body of the response.
    pub async fn invoke<Response: Message + Default>(
        &self,
        method: &str,
        body: &impl Message,
        attachments: Vec<Bytes>,
        timeout: Option<std::time::Duration>,
        response_name: &'static str,
    ) -> Result<(Response, Vec<Bytes>)> {
        let response = self
            .invoke_raw(rpc::API_SERVICE, method, body, attachments, timeout, None)
            .await?;
        let decoded = response.decode_body::<Response>(response_name)?;
        Ok((decoded, response.attachments))
    }

    /// Calls one method and returns the full response message.
    ///
    /// # Errors
    ///
    /// - [`Error::Timeout`]: `timeout` is set, and the call is not complete
    ///   before it. The time in the queues of the connection is in the deadline.
    /// - [`Error::ConnectionClosed`]: the connection is closed, or it closes
    ///   before the response arrives.
    /// - [`Error::Response`]: the response has an error with a code that is not
    ///   [`codes::OK`](crate::error::codes::OK).
    pub async fn invoke_raw(
        &self,
        service: &str,
        method: &str,
        body: &impl Message,
        attachments: Vec<Bytes>,
        timeout: Option<std::time::Duration>,
        mutation_id: Option<Guid>,
    ) -> Result<ResponseMessage> {
        let mut builder = rpc::RequestHeaderBuilder::new(service, method);
        builder.timeout = timeout;
        builder.mutation_id = mutation_id;
        let request_id = builder.request_id;
        let header = builder.build();

        // The deadline is for the full call, not only for the wait for a reply.
        // The request can also block in the queue. The outbound channel has a
        // limit, and a peer that does not read makes the writer wait until the
        // channel is full. Thus a deadline only for the reply is no deadline in
        // the case where a deadline is most necessary.
        let deadline = timeout.map(|limit| tokio::time::Instant::now() + limit);
        let timed_out = || Error::Timeout {
            service: service.to_owned(),
            method: method.to_owned(),
            timeout: timeout.unwrap_or_default(),
        };

        // This wait is in the deadline of the call, as the outbound queue is.
        // If not, a full set of calls in progress makes the wait without limit
        // that the semaphore prevents.
        let permit = match deadline {
            Some(deadline) => {
                match tokio::time::timeout_at(deadline, Arc::clone(&self.in_flight).acquire_owned())
                    .await
                {
                    Ok(Ok(permit)) => permit,
                    Ok(Err(_)) => return Err(Error::ConnectionClosed { request_id }),
                    Err(_) => return Err(timed_out()),
                }
            }
            None => Arc::clone(&self.in_flight)
                .acquire_owned()
                .await
                .map_err(|_| Error::ConnectionClosed { request_id })?,
        };

        let (sender, receiver) = oneshot::channel();
        {
            let mut waiters = self.pending.lock().await;
            // The check is in the same lock that the reader uses to close. Thus
            // a connection that is dead fails the call here, and the call does
            // not wait forever.
            if waiters.closed {
                return Err(Error::ConnectionClosed { request_id });
            }
            waiters.by_request.insert(request_id, sender);
        }

        // The guard is armed from this point. When this function stops, by a
        // return or because the caller drops the future before the end, the
        // guard removes the pending entry. If the request is in the queue, the
        // guard also tells the server to stop the work on a result that no one
        // reads.
        let mut guard = PendingGuard {
            pending: Arc::clone(&self.pending),
            cancels: self.cancels.clone(),
            request_id,
            service: service.to_owned(),
            method: method.to_owned(),
            completed: false,
            sent: false,
            permit: Some(permit),
        };

        let parts = rpc::encode_request(&header, self.token.as_deref(), body, attachments);
        let packet = Packet::message(Guid::random(), parts, PacketFlags::NONE);
        let queued = match deadline {
            Some(deadline) => {
                match tokio::time::timeout_at(deadline, self.outbound.send(packet)).await {
                    Ok(queued) => queued,
                    // The request was not in the queue, so the server has
                    // nothing to cancel. The guard removes the pending entry.
                    Err(_) => return Err(timed_out()),
                }
            }
            None => self.outbound.send(packet).await,
        };
        if queued.is_err() {
            // Not `complete()`: the entry is in the map and must go. The guard
            // removes it. `sent` is false, so the guard cancels nothing for a
            // request that the server did not receive.
            return Err(Error::ConnectionClosed { request_id });
        }
        guard.sent = true;

        let response = match deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, receiver).await {
                Ok(received) => received,
                // The drop of the guard sends the cancellation, so the timeout
                // path does nothing more.
                Err(_) => return Err(timed_out()),
            },
            None => receiver.await,
        };

        let response = match response {
            Ok(response) => response,
            // A dropped sender occurs only when the reader task stopped. The
            // connection is gone, and there is nothing to cancel.
            Err(_) => {
                guard.complete();
                return Err(Error::ConnectionClosed { request_id });
            }
        };
        // The answer is here: nothing to remove and nothing to cancel.
        guard.complete();

        if let Some(error) = response.error() {
            return Err(Error::response(service, method, error));
        }
        Ok(response)
    }
}

/// Removes the remaining data of a request in progress when its future ends.
/// This includes a future that the caller drops before the end.
///
/// The guard has two functions. It removes the entry from the pending map.
/// If not, the map grows without limit on a connection that stays open for a
/// long time. It also sends the cancellation of the protocol, because
/// cancellation is at the protocol level. A client that only stops its wait
/// lets the proxy calculate a result that no one reads. This crate is there
/// to prevent that cost.
///
/// The guard stops its work when the response arrives, because then there is
/// nothing to remove and nothing to cancel.
struct PendingGuard {
    pending: Pending,
    cancels: mpsc::Sender<Cancellation>,
    request_id: Guid,
    service: String,
    method: String,
    /// The call ended without help, and no cleanup is necessary.
    completed: bool,
    /// The request arrived in the outbound queue, so the server possibly does
    /// work on it. A request that did not arrive there has nothing to cancel.
    /// A `true` value for that request sends a cancellation for a request ID
    /// that the server does not know.
    sent: bool,
    /// The guard holds it until the call ends, or moves it into the
    /// cancellation packet of the call.
    permit: Option<OwnedSemaphorePermit>,
}

impl PendingGuard {
    fn complete(&mut self) {
        self.completed = true;
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }

        let pending = Arc::clone(&self.pending);
        let request_id = self.request_id;
        // `Drop` cannot await, so the runtime gets the removal, but only if
        // there is a runtime. `tokio::spawn` panics when no runtime context is
        // there. A drop of a future can occur there: after a poll in
        // `block_on`, or in a struct that lives longer than the runtime. A
        // panic in `Drop` during unwinding aborts the process. Thus this code
        // does a check first and uses the blocking path as a fallback. That
        // path is sound because a holder keeps the lock only for one map
        // operation.
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(async move {
                    pending.lock().await.by_request.remove(&request_id);
                });
            }
            Err(_) => {
                if let Ok(mut waiters) = pending.try_lock() {
                    waiters.by_request.remove(&request_id);
                }
                // When the lock is busy and there is no runtime, the entry
                // stays until `Waiters::close` removes it at the end of the
                // connection. The life of the connection is the limit of
                // that. In practice this cannot occur: the only other holders
                // are the reader task and other callers, and they run only
                // with a runtime.
            }
        }

        if !self.sent {
            return;
        }

        // Non-blocking, because the drop of a future must not block. The permit
        // moves with the packet, and the release occurs only after the writer
        // gets the packet. Thus the cancellation queue cannot be full while a
        // guard owns a permit that can become one more cancellation.
        let parts = rpc::encode_cancelation(request_id, &self.service, &self.method);
        let cancellation = Cancellation {
            packet: Packet::message(Guid::random(), parts, PacketFlags::NONE),
            _permit: self
                .permit
                .take()
                .expect("every unfinished call holds an in-flight permit"),
        };
        match self.cancels.try_send(cancellation) {
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
            // With one permit in each cancellation in the queue and a channel
            // as large as the semaphore, `Full` cannot occur. Drop must not
            // panic if a subsequent change breaks that invariant. Debug
            // builds show the break immediately.
            Err(mpsc::error::TrySendError::Full(_)) => {
                debug_assert!(false, "cancellation queue exceeded in-flight limit");
            }
        }
    }
}

async fn write_loop(
    mut writer: BusWriter,
    mut outbound: mpsc::Receiver<Packet>,
    mut cancels: mpsc::Receiver<Cancellation>,
    pending: Pending,
    in_flight: InFlight,
    closed: Arc<AtomicBool>,
) {
    loop {
        // `biased`, so that cancellations go before the requests in the queue.
        // A cancellation stops work that the proxy does for no one. Thus it
        // has more value than the request after it, and when the load is
        // high there is always a request after it.
        let outgoing = tokio::select! {
            biased;
            Some(cancellation) = cancels.recv() => Outgoing::Cancellation(cancellation),
            Some(packet) = outbound.recv() => Outgoing::Request(packet),
            else => break,
        };
        let packet = match &outgoing {
            Outgoing::Request(packet) => packet,
            Outgoing::Cancellation(cancellation) => &cancellation.packet,
        };
        if writer.send(packet).await.is_err() {
            break;
        }
    }
    closed.store(true, Ordering::Relaxed);
    in_flight.close();
    pending.lock().await.close();
    let _ = writer.shutdown().await;
}

async fn read_loop(
    mut reader: BusReader,
    pending: Pending,
    in_flight: InFlight,
    closed: Arc<AtomicBool>,
) {
    loop {
        let packet = match reader.receive().await {
            Ok(packet) => packet,
            Err(_) => break,
        };

        // An acknowledgement has no payload. It is of interest only when the
        // client asks for delivery tracking, and this client does not.
        if packet.packet_type != PacketType::Message {
            continue;
        }

        let Ok(response) = rpc::decode_response(packet.parts) else {
            // No caller can get a message that is not a response. The
            // connection stays usable for the other requests.
            continue;
        };
        let Some(request_id) = response.request_id() else {
            continue;
        };
        if let Some(sender) = pending.lock().await.by_request.remove(&request_id) {
            let _ = sender.send(response);
        }
    }

    closed.store(true, Ordering::Relaxed);
    in_flight.close();
    // The reader gives each response to its caller. Thus when the reader
    // stops, the connection is at its end. The waiters wake with an error,
    // and the connection refuses subsequent calls and does not make them wait
    // forever.
    pending.lock().await.close();
}

/// Asks a proxy for the set of RPC proxies at this time.
///
/// This is the `DiscoveryService` of RPC, not the HTTP command
/// `discover_proxies`. It uses a proxy that is connected. Thus it does a
/// refresh of a proxy list and does not make the first list
/// (`docs/rpc-compatibility.md`).
///
/// # Errors
///
/// Returns the errors of [`Connection::invoke_raw`], and the errors of
/// [`ResponseMessage::decode_body`] for the body of the response.
pub async fn discover_proxies(
    connection: &Connection,
    role: Option<&str>,
    timeout: Option<std::time::Duration>,
) -> Result<Vec<String>> {
    let request = proto::api::TReqDiscoverProxies {
        role: role.map(str::to_owned),
        ..Default::default()
    };
    let response = connection
        .invoke_raw(
            rpc::DISCOVERY_SERVICE,
            "DiscoverProxies",
            &request,
            Vec::new(),
            timeout,
            None,
        )
        .await?;
    let decoded = response.decode_body::<proto::api::TRspDiscoverProxies>("TRspDiscoverProxies")?;
    Ok(decoded.addresses)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::packet;
    use bytes::BytesMut;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// A stub proxy. It does the handshake, then answers each request through
    /// the supplied closure. This is sufficient for tests of routing,
    /// cancellation and connection loss without a cluster.
    ///
    /// The drop of the stub drops the connection. The spawned task owns the
    /// accepted socket, and this struct does not. Without the explicit abort,
    /// the socket stays open after the stub goes out of scope. Then a test
    /// that waits for the connection to fail waits forever.
    struct StubProxy {
        address: String,
        seen: mpsc::UnboundedReceiver<Packet>,
        task: tokio::task::JoinHandle<()>,
        inject: mpsc::UnboundedSender<Packet>,
    }

    impl StubProxy {
        /// Sends a packet that the client did not ask for.
        async fn inject(&self, packet: Packet) {
            let _ = self.inject.send(packet);
            // This wait lets the loop of the stub get the packet.
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    impl Drop for StubProxy {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    #[tokio::test]
    async fn the_debug_text_of_a_connection_does_not_show_the_token() {
        let stub = stub_proxy(|_| None).await;
        let connection = Connection::connect(&stub.address, Some("secret-token".to_owned()))
            .await
            .unwrap();
        let text = format!("{connection:?}");
        assert!(!text.contains("secret-token"), "{text}");
        assert!(text.contains("has_token: true"), "{text}");
    }

    async fn stub_proxy(
        answer: impl Fn(&proto::rpc::TRequestHeader) -> Option<Vec<Option<Bytes>>> + Send + 'static,
    ) -> StubProxy {
        stub_proxy_with_batching(answer, 1).await
    }

    /// A stub that collects `batch` requests before it answers one of them,
    /// and then answers them in the opposite sequence.
    ///
    /// With `batch = 1` this is an ordinary echo server. With more than 1, it
    /// is the only method to make sure that the request ID routes the
    /// responses. A serial stub answers in the sequence of the requests. Thus
    /// dispatch in arrival sequence and dispatch by ID give the same results,
    /// and a test cannot tell which one the client uses.
    async fn stub_proxy_with_batching(
        answer: impl Fn(&proto::rpc::TRequestHeader) -> Option<Vec<Option<Bytes>>> + Send + 'static,
        batch: usize,
    ) -> StubProxy {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (seen_sender, seen) = mpsc::unbounded_channel();
        let (inject, mut injected) = mpsc::unbounded_channel::<Packet>();

        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut read_half, mut write_half) = stream.into_split();
            let mut buffer = BytesMut::new();
            let mut handshaken = false;
            let mut pending_replies: Vec<Vec<Option<Bytes>>> = Vec::new();

            loop {
                // All that a test wants to send to the client without a
                // request.
                while let Ok(packet) = injected.try_recv() {
                    let mut out = BytesMut::new();
                    packet::encode(&packet, &mut out).unwrap();
                    if write_half.write_all(&out).await.is_err() {
                        return;
                    }
                }

                let decoded = packet::decode(&mut buffer, crate::bus::DEFAULT_MAX_MESSAGE_SIZE);
                match decoded {
                    Ok(Some(request)) => {
                        if !handshaken {
                            handshaken = true;
                            let handshake = proto::bus::THandshake {
                                connection_id: Guid::random().to_proto(),
                                encryption_mode: Some(0),
                                ..Default::default()
                            };
                            let mut part = Vec::new();
                            part.extend_from_slice(&crate::bus::HANDSHAKE_SIGNATURE.to_le_bytes());
                            handshake.encode(&mut part).unwrap();
                            let reply = Packet::message(
                                request.id,
                                vec![Some(Bytes::from(part))],
                                PacketFlags::NONE,
                            );
                            let mut out = BytesMut::new();
                            packet::encode(&reply, &mut out).unwrap();
                            if write_half.write_all(&out).await.is_err() {
                                return;
                            }
                            continue;
                        }

                        // Tolerant by design. A test can put packets on this
                        // connection that are not RPC requests. A stub that
                        // panics on them fails the test for the incorrect
                        // cause.
                        let Some(Some(header_part)) = request.parts.first().cloned() else {
                            continue;
                        };
                        let _ = seen_sender.send(request.clone());
                        if header_part.len() < 4 {
                            continue;
                        }
                        let Ok(header) = proto::rpc::TRequestHeader::decode(&header_part[4..])
                        else {
                            continue;
                        };

                        if let Some(parts) = answer(&header) {
                            pending_replies.push(parts);
                        }
                        if pending_replies.len() >= batch {
                            // Opposite sequence: the stub answers the last
                            // request first.
                            for parts in pending_replies.drain(..).rev() {
                                let reply =
                                    Packet::message(Guid::random(), parts, PacketFlags::NONE);
                                let mut out = BytesMut::new();
                                packet::encode(&reply, &mut out).unwrap();
                                if write_half.write_all(&out).await.is_err() {
                                    return;
                                }
                            }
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

        StubProxy {
            address,
            seen,
            task,
            inject,
        }
    }

    /// The next packet that the stub got, or `None` if no packet arrives in
    /// the time limit.
    ///
    /// The wait has a limit by design. With `recv().await` alone, "the client
    /// did not send the item that this test is for" becomes a test that waits
    /// forever and does not fail. In CI, that looks the same as a runner that
    /// does not move.
    async fn next_packet(stub: &mut StubProxy) -> Option<Packet> {
        tokio::time::timeout(std::time::Duration::from_secs(5), stub.seen.recv())
            .await
            .ok()
            .flatten()
    }

    fn success_reply(request_id: Guid, body: &impl Message) -> Vec<Option<Bytes>> {
        let header = proto::rpc::TResponseHeader {
            request_id: Some(request_id.to_proto()),
            ..Default::default()
        };
        let mut header_part = Vec::new();
        header_part.extend_from_slice(&(rpc::MessageType::Response as u32).to_le_bytes());
        header.encode(&mut header_part).unwrap();
        vec![
            Some(Bytes::from(header_part)),
            Some(Bytes::from(body.encode_to_vec())),
        ]
    }

    fn error_reply(request_id: Guid, code: i32, message: &str) -> Vec<Option<Bytes>> {
        let header = proto::rpc::TResponseHeader {
            request_id: Some(request_id.to_proto()),
            error: Some(proto::misc::TError {
                code,
                message: Some(message.to_owned()),
                attributes: None,
                inner_errors: vec![],
            }),
            ..Default::default()
        };
        let mut header_part = Vec::new();
        header_part.extend_from_slice(&(rpc::MessageType::Response as u32).to_le_bytes());
        header.encode(&mut header_part).unwrap();
        vec![Some(Bytes::from(header_part))]
    }

    #[tokio::test]
    async fn a_call_gets_its_own_response() {
        let mut stub = stub_proxy(|header| {
            let request_id = Guid::from_proto(header.request_id.as_ref().unwrap());
            Some(success_reply(
                request_id,
                &proto::api::TRspPingTransaction::default(),
            ))
        })
        .await;

        let connection = Connection::connect(&stub.address, None).await.unwrap();
        let request = proto::api::TReqPingTransaction {
            transaction_id: Guid::random().to_proto(),
            ..Default::default()
        };
        // The wait has a limit, as each other await on a call in this file
        // has. A test that waits forever when the client stops its answers
        // looks the same as a CI runner that does not move.
        let (_response, attachments) = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            connection.invoke::<proto::api::TRspPingTransaction>(
                "PingTransaction",
                &request,
                Vec::new(),
                None,
                "TRspPingTransaction",
            ),
        )
        .await
        .expect("the stub answers immediately")
        .unwrap();
        assert!(attachments.is_empty(), "the stub sent no attachments");

        // The stub answers only the request ID that it got, so if the test
        // arrives here, the ID routed the response. The assertions make sure
        // that the request that arrived is the request that the test made.
        let sent = next_packet(&mut stub).await.expect("the request");
        let header_part = sent.parts[0].as_ref().unwrap();
        let header = proto::rpc::TRequestHeader::decode(&header_part[4..]).unwrap();
        assert_eq!(header.method, "PingTransaction");
        assert_eq!(header.service, rpc::API_SERVICE);
        let body = proto::api::TReqPingTransaction::decode(sent.parts[1].as_ref().unwrap().clone())
            .unwrap();
        assert_eq!(body.transaction_id, request.transaction_id);
    }

    /// The function of the actor: more than one request is in progress on one
    /// connection. The answers come out of sequence, and each answer goes to
    /// its caller.
    ///
    /// The opposite sequence makes this test effective. A stub can answer in
    /// the sequence of the requests. That stub cannot show the difference
    /// between routing by request ID and an answer to the caller that asked
    /// first.
    /// The two give the correct bytes to the correct caller by accident. This
    /// stub holds all four requests and answers the last one first. Thus
    /// dispatch in arrival sequence gives each caller the answer of a
    /// different caller.
    #[tokio::test]
    async fn concurrent_requests_are_routed_by_request_id() {
        let stub = stub_proxy_with_batching(
            |header| {
                let request_id = Guid::from_proto(header.request_id.as_ref().unwrap());
                // The response contains the method name, so that each caller
                // can make sure that it got its own answer.
                Some(success_reply(
                    request_id,
                    &proto::api::TRspGetNode {
                        value: header.method.clone().into_bytes(),
                    },
                ))
            },
            4,
        )
        .await;

        let connection = Arc::new(Connection::connect(&stub.address, None).await.unwrap());
        let methods = ["GetNode", "ListNode", "ExistsNode", "SetNode"];
        let mut handles = Vec::new();
        for method in methods {
            let connection = Arc::clone(&connection);
            handles.push(tokio::spawn(async move {
                connection
                    .invoke::<proto::api::TRspGetNode>(
                        method,
                        &proto::api::TReqGetNode::default(),
                        Vec::new(),
                        None,
                        "TRspGetNode",
                    )
                    .await
                    .map(|(response, _)| String::from_utf8(response.value).unwrap())
            }));
        }

        for (method, handle) in methods.iter().zip(handles) {
            let answer = tokio::time::timeout(std::time::Duration::from_secs(10), handle)
                .await
                .expect("a call is stuck: the stub answers only once all four have arrived")
                .unwrap()
                .unwrap();
            assert_eq!(
                &answer, method,
                "the caller for {method} was handed another call's answer"
            );
        }
    }

    #[tokio::test]
    async fn a_server_error_becomes_a_rust_error_with_its_code() {
        let stub = stub_proxy(|header| {
            let request_id = Guid::from_proto(header.request_id.as_ref().unwrap());
            Some(error_reply(
                request_id,
                crate::error::codes::NO_SUCH_TRANSACTION,
                "no such transaction",
            ))
        })
        .await;

        let connection = Connection::connect(&stub.address, None).await.unwrap();
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            connection.invoke::<proto::api::TRspPingTransaction>(
                "PingTransaction",
                &proto::api::TReqPingTransaction {
                    transaction_id: Guid::random().to_proto(),
                    ..Default::default()
                },
                Vec::new(),
                None,
                "TRspPingTransaction",
            ),
        )
        .await
        .expect("the stub answers immediately")
        .unwrap_err();

        assert!(error.has_code(crate::error::codes::NO_SUCH_TRANSACTION));
        assert!(
            error
                .to_string()
                .contains("ApiService.PingTransaction failed")
        );
    }

    #[tokio::test]
    async fn a_timeout_reports_the_method_and_cancels_the_request() {
        // The stub does not answer, so the local timeout stops the call.
        let mut stub = stub_proxy(|_| None).await;
        let connection = Connection::connect(&stub.address, None).await.unwrap();

        // The limit is much more than the 50 ms deadline of the test. Without
        // this limit, a regression in that deadline makes the test wait
        // forever and not fail. In CI, that looks the same as a runner that
        // does not move.
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            connection.invoke::<proto::api::TRspPingTransaction>(
                "PingTransaction",
                &proto::api::TReqPingTransaction {
                    transaction_id: Guid::random().to_proto(),
                    ..Default::default()
                },
                Vec::new(),
                Some(std::time::Duration::from_millis(50)),
                "TRspPingTransaction",
            ),
        )
        .await
        .expect("the local deadline did not fire: the call outlived it twentyfold")
        .unwrap_err();
        assert!(matches!(error, Error::Timeout { .. }), "got {error}");

        // The request, then the cancellation for it.
        let request = next_packet(&mut stub).await.expect("the request");
        let header_part = request.parts[0].as_ref().unwrap();
        assert_eq!(&header_part[0..4], b"rpci");
        let header = proto::rpc::TRequestHeader::decode(&header_part[4..]).unwrap();
        let request_id = Guid::from_proto(header.request_id.as_ref().unwrap());
        // The header also has the deadline, so the server stops without help
        // if the cancellation does not arrive.
        assert_eq!(header.timeout, Some(50_000));

        let cancelation = next_packet(&mut stub)
            .await
            .expect("a cancellation must follow the timeout");
        let part = cancelation.parts[0].as_ref().unwrap();
        assert_eq!(&part[0..4], b"rpcc", "cancellation is an rpcc message");
        let cancel_header = proto::rpc::TRequestCancelationHeader::decode(&part[4..]).unwrap();
        assert_eq!(Guid::from_proto(&cancel_header.request_id), request_id);
    }

    /// The client must ignore a message that it cannot route, and the message
    /// must not be fatal.
    ///
    /// A proxy can send an acknowledgement, a response for a request that
    /// timed out before, or data that this crate does not parse. If the read
    /// loop stops on one of those, each other call on the connection stops.
    /// Two `continue`s prevent that, and without this test a mutation of them
    /// stays green.
    #[tokio::test]
    async fn junk_from_the_peer_does_not_kill_the_connection() {
        let stub = stub_proxy(|header| {
            let request_id = Guid::from_proto(header.request_id.as_ref().unwrap());
            Some(success_reply(
                request_id,
                &proto::api::TRspPingTransaction::default(),
            ))
        })
        .await;

        let connection = Connection::connect(&stub.address, None).await.unwrap();
        let request = proto::api::TReqPingTransaction {
            transaction_id: Guid::random().to_proto(),
            ..Default::default()
        };

        // A response that no caller waits for, and a message that is not a
        // response. The two arrive before the test makes a call.
        let orphan = {
            let header = proto::rpc::TResponseHeader {
                request_id: Some(Guid::random().to_proto()),
                ..Default::default()
            };
            let mut bytes = Vec::new();
            bytes.extend_from_slice(&(rpc::MessageType::Response as u32).to_le_bytes());
            header.encode(&mut bytes).unwrap();
            Packet::message(
                Guid::random(),
                vec![Some(Bytes::from(bytes))],
                PacketFlags::NONE,
            )
        };
        let unparseable = Packet::message(
            Guid::random(),
            vec![Some(Bytes::from_static(b"not an rpc message at all"))],
            PacketFlags::NONE,
        );
        let ack = Packet {
            packet_type: PacketType::Ack,
            flags: PacketFlags::NONE,
            id: Guid::random(),
            parts: Vec::new(),
        };

        for packet in [orphan, unparseable, ack] {
            stub.inject(packet).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        // The connection must continue to operate.
        assert!(!connection.is_closed(), "junk closed the connection");
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            connection.invoke::<proto::api::TRspPingTransaction>(
                "PingTransaction",
                &request,
                Vec::new(),
                Some(std::time::Duration::from_secs(5)),
                "TRspPingTransaction",
            ),
        )
        .await
        .expect("the connection stopped answering after the junk")
        .expect("a call after the junk must still work");
    }

    #[tokio::test]
    async fn a_dropped_connection_fails_the_calls_in_flight() {
        let stub = stub_proxy(|_| None).await;
        let connection = Connection::connect(&stub.address, None).await.unwrap();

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

        // The abort of the stub closes the socket. This must wake the caller
        // with an error and must not keep it in a wait forever.
        drop(stub);
        let error = tokio::time::timeout(std::time::Duration::from_secs(10), call)
            .await
            .expect("dropping the connection must fail the call, not park it")
            .unwrap_err();
        assert!(
            matches!(error, Error::ConnectionClosed { .. }),
            "got {error}"
        );
    }

    /// The drop of a call must tell the server to stop. It is not sufficient
    /// to stop the wait. A client that only stops its wait lets the proxy
    /// calculate a result that no one reads. This crate is there to prevent
    /// that cost, and for the same cause `TRequestHeader` has an
    /// `uncancelable` flag.
    #[tokio::test]
    async fn dropping_a_call_cancels_it_on_the_wire() {
        let mut stub = stub_proxy(|_| None).await;
        let connection = Connection::connect(&stub.address, None).await.unwrap();

        let request = proto::api::TReqSelectRows {
            query: "* from [//tmp/t]".to_owned(),
            ..Default::default()
        };
        {
            let call = connection.invoke::<proto::api::TRspSelectRows>(
                "SelectRows",
                &request,
                Vec::new(),
                // No timeout: the drop must do the cancellation.
                None,
                "TRspSelectRows",
            );
            let _ = tokio::time::timeout(std::time::Duration::from_millis(50), call).await;
        }

        let sent = next_packet(&mut stub).await.expect("the request");
        let header_part = sent.parts[0].as_ref().unwrap();
        assert_eq!(&header_part[0..4], b"rpci");
        let header = proto::rpc::TRequestHeader::decode(&header_part[4..]).unwrap();
        let request_id = Guid::from_proto(header.request_id.as_ref().unwrap());

        let cancelation = next_packet(&mut stub)
            .await
            .expect("dropping the future must send a cancellation");
        let part = cancelation.parts[0].as_ref().unwrap();
        assert_eq!(&part[0..4], b"rpcc");
        let cancel_header = proto::rpc::TRequestCancelationHeader::decode(&part[4..]).unwrap();
        assert_eq!(Guid::from_proto(&cancel_header.request_id), request_id);
        assert_eq!(cancel_header.method, "SelectRows");
    }

    /// The client must not cancel a call that is complete. The answer is
    /// there, and a cancellation for a completed request is noise on the wire.
    #[tokio::test]
    async fn a_completed_call_sends_no_cancellation() {
        let mut stub = stub_proxy(|header| {
            let request_id = Guid::from_proto(header.request_id.as_ref().unwrap());
            Some(success_reply(
                request_id,
                &proto::api::TRspPingTransaction::default(),
            ))
        })
        .await;

        let connection = Connection::connect(&stub.address, None).await.unwrap();
        let request = proto::api::TReqPingTransaction {
            transaction_id: Guid::random().to_proto(),
            ..Default::default()
        };
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            connection.invoke::<proto::api::TRspPingTransaction>(
                "PingTransaction",
                &request,
                Vec::new(),
                None,
                "TRspPingTransaction",
            ),
        )
        .await
        .expect("the stub answers immediately")
        .unwrap();

        let _request = next_packet(&mut stub).await.expect("the request");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            stub.seen.try_recv().is_err(),
            "a completed call must not be followed by a cancellation"
        );
    }

    /// A request that did not arrive in the outbound queue has nothing for
    /// the server to cancel. An `rpcc` with a request ID that the proxy does
    /// not know is noise. In the worst case it cancels a different request
    /// that uses the ID again.
    ///
    /// The test uses the guard directly and not a stub. The difference is one
    /// flag. A test cannot reliably keep a stub in the applicable condition,
    /// because the writer drains the queue as fast as the peer reads. If
    /// the code sets `sent` at construction, each other test in the crate
    /// stays green.
    #[tokio::test]
    async fn the_guard_cancels_only_what_it_actually_sent() {
        async fn drain(receiver: &mut mpsc::Receiver<Cancellation>) -> Vec<Packet> {
            // The guard gives its work to the runtime, so this wait lets the
            // runtime do it.
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let mut packets = Vec::new();
            while let Ok(cancellation) = receiver.try_recv() {
                packets.push(cancellation.packet);
            }
            packets
        }

        fn guard(
            pending: &Pending,
            cancels: &mpsc::Sender<Cancellation>,
            in_flight: &InFlight,
            request_id: Guid,
            sent: bool,
        ) -> PendingGuard {
            PendingGuard {
                pending: Arc::clone(pending),
                cancels: cancels.clone(),
                request_id,
                service: rpc::API_SERVICE.to_owned(),
                method: "LookupRows".to_owned(),
                completed: false,
                sent,
                permit: Some(
                    Arc::clone(in_flight)
                        .try_acquire_owned()
                        .expect("the test never holds more than one permit"),
                ),
            }
        }

        let pending: Pending = Arc::default();
        let in_flight = Arc::new(Semaphore::new(1));
        let (cancels, mut receiver) = mpsc::channel(16);
        let request_id = Guid::random();

        // Not in the queue: nothing must go out.
        drop(guard(&pending, &cancels, &in_flight, request_id, false));
        assert!(
            drain(&mut receiver).await.is_empty(),
            "cancelled a request the proxy never received"
        );

        // In the queue: the cancellation must name that request and no other.
        drop(guard(&pending, &cancels, &in_flight, request_id, true));
        let sent_packets = drain(&mut receiver).await;
        assert_eq!(sent_packets.len(), 1, "expected exactly one cancellation");
        let part = sent_packets[0].parts[0].as_ref().unwrap();
        assert_eq!(&part[0..4], b"rpcc");
        let header = proto::rpc::TRequestCancelationHeader::decode(&part[4..]).unwrap();
        assert_eq!(Guid::from_proto(&header.request_id), request_id);

        // Complete: the answer is there, so no removal and no cancellation.
        let mut done = guard(&pending, &cancels, &in_flight, request_id, true);
        done.complete();
        drop(done);
        assert!(
            drain(&mut receiver).await.is_empty(),
            "cancelled a call that had already returned"
        );
    }

    /// Each cancellation keeps the permit until the writer gets it. If
    /// `PendingGuard::drop` releases the permits, a writer that is
    /// permanently blocked fills this queue, and then the queue silently
    /// drops subsequent `try_send`s.
    #[tokio::test]
    async fn every_in_flight_call_has_room_for_its_cancellation() {
        let pending: Pending = Arc::default();
        let in_flight = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
        let (cancels, mut receiver) = mpsc::channel(CANCEL_QUEUE);

        for _ in 0..MAX_IN_FLIGHT {
            let guard = PendingGuard {
                pending: Arc::clone(&pending),
                cancels: cancels.clone(),
                request_id: Guid::random(),
                service: rpc::API_SERVICE.to_owned(),
                method: "LookupRows".to_owned(),
                completed: false,
                sent: true,
                permit: Some(
                    Arc::clone(&in_flight)
                        .try_acquire_owned()
                        .expect("the loop takes every permit exactly once"),
                ),
            };
            drop(guard);
        }

        assert_eq!(receiver.len(), MAX_IN_FLIGHT);
        assert!(
            Arc::clone(&in_flight).try_acquire_owned().is_err(),
            "a queued cancellation must retain its call's permit"
        );

        // The removal of one cancellation also releases one permit. Thus the
        // next call has a slot for the call and a slot for a cancellation.
        drop(receiver.recv().await.expect("the first cancellation"));
        assert!(
            Arc::clone(&in_flight).try_acquire_owned().is_ok(),
            "the consumed cancellation did not release its permit"
        );
    }

    /// The pending map has only callers that have a permit. An outbound
    /// channel alone cannot give this property: its writer can drain all
    /// packets while a proxy answers none.
    #[tokio::test]
    async fn the_in_flight_limit_bounds_pending_waiters() {
        let (outbound, _outbound_receiver) = mpsc::channel(MAX_IN_FLIGHT);
        let (cancels, _cancel_receiver) = mpsc::channel(CANCEL_QUEUE);
        let in_flight = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
        let connection = Connection {
            outbound,
            cancels,
            pending: Arc::default(),
            in_flight: Arc::clone(&in_flight),
            address: "test".to_owned(),
            token: None,
            closed: Arc::new(AtomicBool::new(false)),
            reader_task: tokio::spawn(std::future::pending()),
        };
        let request = proto::api::TReqPingTransaction {
            transaction_id: Guid::random().to_proto(),
            ..Default::default()
        };
        let mut calls = Vec::with_capacity(MAX_IN_FLIGHT);

        for _ in 0..MAX_IN_FLIGHT {
            let mut call = Box::pin(connection.invoke_raw(
                rpc::API_SERVICE,
                "PingTransaction",
                &request,
                Vec::new(),
                None,
                None,
            ));
            tokio::select! {
                biased;
                _ = call.as_mut() => panic!("the test connection cannot answer"),
                _ = tokio::task::yield_now() => {}
            }
            calls.push(call);
        }
        assert_eq!(
            connection.pending.lock().await.by_request.len(),
            MAX_IN_FLIGHT
        );

        let mut overflow = Box::pin(connection.invoke_raw(
            rpc::API_SERVICE,
            "PingTransaction",
            &request,
            Vec::new(),
            None,
            None,
        ));
        tokio::select! {
            biased;
            _ = overflow.as_mut() => panic!("the overflow call cannot complete"),
            _ = tokio::task::yield_now() => {}
        }
        assert_eq!(
            connection.pending.lock().await.by_request.len(),
            MAX_IN_FLIGHT,
            "a call waiting for capacity must not register another waiter"
        );
        assert!(
            Arc::clone(&in_flight).try_acquire_owned().is_err(),
            "all in-flight permits should be held by the registered calls"
        );

        drop(overflow);
        drop(calls);
    }

    /// The same rule, but through `invoke_raw`. That function sets the flag,
    /// so only a test of it can find an error there. A guard that a test
    /// makes directly, as in the test above, cannot find it.
    ///
    /// The request queue has a capacity of 1, is full, and no one drains it.
    /// Thus the call cannot send its request and times out while it waits
    /// for the queue. This is deterministic, and a real peer that stops is
    /// not: a socket accepts megabytes before it blocks. The cancellation
    /// channel is a different channel and is empty, so the test finds a
    /// cancellation for a request that did not go out.
    #[tokio::test]
    async fn a_call_that_times_out_while_queuing_cancels_nothing() {
        let (outbound, _outbound_receiver) = mpsc::channel(1);
        let (cancels, mut cancel_receiver) = mpsc::channel(CANCEL_QUEUE);
        let connection = Connection {
            outbound,
            cancels,
            pending: Arc::default(),
            in_flight: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
            address: "test".to_owned(),
            token: None,
            closed: Arc::new(AtomicBool::new(false)),
            // Nothing to read: this test does not use the wire.
            reader_task: tokio::spawn(std::future::pending()),
        };

        connection
            .outbound
            .try_send(Packet::message(
                Guid::random(),
                vec![Some(Bytes::from_static(b"blocker"))],
                PacketFlags::NONE,
            ))
            .expect("the queue starts empty");

        let request = proto::api::TReqPingTransaction {
            transaction_id: Guid::random().to_proto(),
            ..Default::default()
        };
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            connection.invoke_raw(
                rpc::API_SERVICE,
                "PingTransaction",
                &request,
                Vec::new(),
                Some(std::time::Duration::from_millis(50)),
                None,
            ),
        )
        .await
        .expect("the deadline must end a call that cannot even be queued")
        .unwrap_err();
        assert!(matches!(error, Error::Timeout { .. }), "got {error}");

        // The work that the guard gave to the runtime must run before the
        // check.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            cancel_receiver.try_recv().is_err(),
            "cancelled a request that never left the queue"
        );
        assert!(
            connection.pending.lock().await.by_request.is_empty(),
            "the timed-out call left its entry behind"
        );
    }

    /// The drop of a call without a runtime must not panic.
    ///
    /// `Drop` cannot await, so the runtime usually gets the cleanup. But a
    /// drop of a future can occur when no runtime is entered, and a panic
    /// during unwinding aborts the process.
    #[test]
    fn dropping_a_call_outside_a_runtime_does_not_panic() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        // Made in the runtime, but owned here, so that the call below can
        // borrow them and the drop can occur on a plain thread.
        let (stub, connection) = runtime.block_on(async {
            let stub = stub_proxy(|_| None).await;
            let connection = Connection::connect(&stub.address, None).await.unwrap();
            (stub, connection)
        });
        let request = proto::api::TReqPingTransaction {
            transaction_id: Guid::random().to_proto(),
            ..Default::default()
        };

        let mut call = Box::pin(connection.invoke_raw(
            rpc::API_SERVICE,
            "PingTransaction",
            &request,
            Vec::new(),
            None,
            None,
        ));
        // One poll is sufficient to register the waiter and arm the guard.
        runtime.block_on(async {
            let _ = tokio::time::timeout(std::time::Duration::from_millis(50), &mut call).await;
        });

        // The drop occurs here, on a plain thread with no runtime entered. A
        // panic in `Drop` in this case aborts the process.
        drop(call);
        drop(connection);
        drop(stub);
    }

    #[tokio::test]
    async fn the_pending_map_does_not_leak_when_a_call_is_dropped() {
        let stub = stub_proxy(|_| None).await;
        let connection = Connection::connect(&stub.address, None).await.unwrap();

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
            // A wait that is sufficient for the registration, then the test
            // drops the call.
            let _ = tokio::time::timeout(std::time::Duration::from_millis(50), call).await;
        }

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            connection.pending.lock().await.by_request.is_empty(),
            "a dropped call left its entry in the pending map"
        );
    }
}
