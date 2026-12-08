//! The bytes that the client puts on the wire, and what the client does with
//! the reply.
//!
//! `client.rs` has unit tests of the request builders. Those tests do not
//! examine the code between a builder and the socket:
//! - Which attachment the client sends.
//! - If the token gets to the header.
//! - What the client does with the rows of the reply.
//!
//! Mutation testing gave a number: twelve of thirteen deliberate defects in
//! that layer passed the full suite. Thus these tests use a real [`Client`]
//! with a stub proxy and read the bytes that the proxy gets.
//!
//! The tests use a stub and not a cluster because they assert on the
//! *request*. An actual proxy answers and does not tell what it got. The
//! live end-to-end example examines the other direction.

use std::sync::{Arc, Mutex};

use bytes::{Bytes, BytesMut};
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use ytsaurus_rpc::bus::packet::{self, Packet, PacketFlags};
use ytsaurus_rpc::bus::{DEFAULT_MAX_MESSAGE_SIZE, HANDSHAKE_SIGNATURE};
use ytsaurus_rpc::client::{Client, LookupOptions, SelectOptions, TransactionType};
use ytsaurus_rpc::guid::Guid;
use ytsaurus_rpc::proto;
use ytsaurus_rpc::wire::{self, MaybeRow, UnversionedValue, Value};

/// One request as the stub got it.
#[derive(Clone)]
struct SeenRequest {
    header: proto::rpc::TRequestHeader,
    /// The header part, with the same bytes as on the wire. A decode into
    /// `TRequestHeader` drops the extension fields for which `prost` makes
    /// no field. The credentials are one of those fields. Thus the raw bytes
    /// are the only place to find a token.
    raw_header: Bytes,
    body: Bytes,
    attachments: Vec<Bytes>,
}

/// A proxy that records each request and answers with a fixed reply.
struct StubProxy {
    address: String,
    seen: Arc<Mutex<Vec<SeenRequest>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for StubProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl StubProxy {
    fn requests(&self) -> Vec<SeenRequest> {
        self.seen.lock().unwrap().clone()
    }

    fn method(&self, name: &str) -> SeenRequest {
        self.requests()
            .into_iter()
            .find(|request| request.header.method == name)
            .unwrap_or_else(|| panic!("the client never sent {name}"))
    }
}

/// Answers each request by method name.
async fn stub_proxy(reply: impl Fn(&str) -> (Vec<u8>, Vec<Bytes>) + Send + 'static) -> StubProxy {
    stub_proxy_or_error(move |method| Ok(reply(method))).await
}

/// Answers each request by method name, with a body or with an error in the
/// response header.
async fn stub_proxy_or_error(
    reply: impl Fn(&str) -> Result<(Vec<u8>, Vec<Bytes>), proto::misc::TError> + Send + 'static,
) -> StubProxy {
    stub_proxy_answering(move |request| reply(&request.header.method)).await
}

/// Answers each request from the request itself.
async fn stub_proxy_answering(
    reply: impl Fn(&SeenRequest) -> Result<(Vec<u8>, Vec<Bytes>), proto::misc::TError> + Send + 'static,
) -> StubProxy {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let seen: Arc<Mutex<Vec<SeenRequest>>> = Arc::default();
    let recorded = Arc::clone(&seen);

    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (mut read_half, mut write_half) = stream.into_split();
        let mut buffer = BytesMut::new();
        let mut handshaken = false;

        loop {
            match packet::decode(&mut buffer, DEFAULT_MAX_MESSAGE_SIZE) {
                Ok(Some(request)) => {
                    if !handshaken {
                        handshaken = true;
                        let handshake = proto::bus::THandshake {
                            connection_id: Guid::random().to_proto(),
                            encryption_mode: Some(0),
                            ..Default::default()
                        };
                        let mut part = Vec::new();
                        part.extend_from_slice(&HANDSHAKE_SIGNATURE.to_le_bytes());
                        handshake.encode(&mut part).unwrap();
                        let mut out = BytesMut::new();
                        packet::encode(
                            &Packet::message(
                                request.id,
                                vec![Some(Bytes::from(part))],
                                PacketFlags::NONE,
                            ),
                            &mut out,
                        )
                        .unwrap();
                        if write_half.write_all(&out).await.is_err() {
                            return;
                        }
                        continue;
                    }

                    let Some(Some(header_part)) = request.parts.first().cloned() else {
                        continue;
                    };
                    let Ok(header) = proto::rpc::TRequestHeader::decode(&header_part[4..]) else {
                        continue;
                    };
                    let request_id = Guid::from_proto(header.request_id.as_ref().unwrap());

                    let seen = SeenRequest {
                        header,
                        raw_header: header_part.clone(),
                        body: request.parts.get(1).cloned().flatten().unwrap_or_default(),
                        attachments: request.parts[2..].iter().flatten().cloned().collect(),
                    };
                    let answer = reply(&seen);
                    recorded.lock().unwrap().push(seen);

                    let (error, body) = match answer {
                        Ok(body) => (None, Some(body)),
                        Err(error) => (Some(error), None),
                    };
                    let response_header = proto::rpc::TResponseHeader {
                        request_id: Some(request_id.to_proto()),
                        error,
                        ..Default::default()
                    };
                    let mut header_bytes = Vec::new();
                    header_bytes.extend_from_slice(&0x6f63_7072u32.to_le_bytes());
                    response_header.encode(&mut header_bytes).unwrap();

                    let mut parts = vec![Some(Bytes::from(header_bytes))];
                    if let Some((body, attachments)) = body {
                        parts.push(Some(Bytes::from(body)));
                        parts.extend(attachments.into_iter().map(Some));
                    }

                    let mut out = BytesMut::new();
                    packet::encode(
                        &Packet::message(Guid::random(), parts, PacketFlags::NONE),
                        &mut out,
                    )
                    .unwrap();
                    if write_half.write_all(&out).await.is_err() {
                        return;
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
    }
}

/// The rowset in a lookup reply, and the descriptor that names its columns.
fn lookup_reply(rows: &[MaybeRow]) -> (Vec<u8>, Vec<Bytes>) {
    let response = proto::api::TRspLookupRows {
        rowset_descriptor: proto::api::TRowsetDescriptor {
            wire_format_version: Some(1),
            rowset_kind: Some(proto::api::ERowsetKind::RkUnversioned as i32),
            name_table_entries: ["key", "value"]
                .iter()
                .map(|name| proto::api::t_rowset_descriptor::TNameTableEntry {
                    name: Some((*name).to_owned()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        ..Default::default()
    };
    (
        response.encode_to_vec(),
        vec![wire::encode_rowset(rows).unwrap()],
    )
}

fn transaction_reply() -> Vec<u8> {
    proto::api::TRspStartTransaction {
        id: Guid::from_parts([7, 0, 0, 0]).to_proto(),
        start_timestamp: 1234,
        ..Default::default()
    }
    .encode_to_vec()
}

fn key(value: i64) -> Vec<UnversionedValue> {
    vec![UnversionedValue::new(0, Value::Int64(value))]
}

#[tokio::test]
async fn a_lookup_sends_its_keys_as_a_rowset_and_reads_the_answer_back() {
    let found = vec![Some(vec![
        UnversionedValue::new(0, Value::Int64(1)),
        UnversionedValue::new(1, Value::String(Bytes::from_static(b"one"))),
    ])];
    let expected = found.clone();
    let stub = stub_proxy(move |_| lookup_reply(&expected)).await;

    let client = Client::connect(&stub.address).await.unwrap();
    let rows = client
        .lookup_rows("//tmp/t", &["key"], &[key(1)], LookupOptions::default())
        .await
        .unwrap();

    // The caller got the rows of the reply.
    assert_eq!(rows, found);

    // The client sent the keys as a wire rowset in an attachment, not in the
    // body.
    let request = stub.method("LookupRows");
    assert_eq!(request.attachments.len(), 1, "one attachment, the keys");
    assert_eq!(
        wire::decode_rowset(&request.attachments[0]).unwrap(),
        vec![Some(key(1))],
        "the attachment is the keys asked for"
    );

    // The body named the table and asked the proxy to report missing keys.
    let body = proto::api::TReqLookupRows::decode(request.body.clone()).unwrap();
    assert_eq!(body.path, b"//tmp/t".to_vec());
    assert_eq!(body.keep_missing_rows, Some(true));
    assert_eq!(body.timestamp, None, "no timestamp means latest, not zero");
}

#[tokio::test]
async fn a_missing_key_comes_back_as_a_null_row_in_place() {
    // The second key is absent. The proxy answers with a null row, and the
    // caller must get `None` at that position, not a shorter list.
    let answer = vec![
        Some(vec![UnversionedValue::new(0, Value::Int64(1))]),
        None,
        Some(vec![UnversionedValue::new(0, Value::Int64(3))]),
    ];
    let expected = answer.clone();
    let stub = stub_proxy(move |_| lookup_reply(&expected)).await;

    let client = Client::connect(&stub.address).await.unwrap();
    let rows = client
        .lookup_rows(
            "//tmp/t",
            &["key"],
            &[key(1), key(2), key(3)],
            LookupOptions::default(),
        )
        .await
        .unwrap();

    assert_eq!(rows.len(), 3, "one answer per key asked for");
    assert!(rows[0].is_some());
    assert!(rows[1].is_none(), "the missing key must stay in place");
    assert!(rows[2].is_some());
}

#[tokio::test]
async fn a_write_names_its_transaction_and_one_modification_type_per_row() {
    let stub = stub_proxy(|method| match method {
        "StartTransaction" => (transaction_reply(), Vec::new()),
        _ => (Vec::new(), Vec::new()),
    })
    .await;

    let client = Client::connect(&stub.address).await.unwrap();
    let transaction = client
        .start_transaction(TransactionType::Tablet, Default::default())
        .await
        .unwrap();

    let rows = vec![
        vec![
            UnversionedValue::new(0, Value::Int64(1)),
            UnversionedValue::new(1, Value::String(Bytes::from_static(b"one"))),
        ],
        vec![
            UnversionedValue::new(0, Value::Int64(2)),
            UnversionedValue::new(1, Value::String(Bytes::from_static(b"two"))),
        ],
    ];
    transaction
        .insert_rows("//tmp/t", &["key", "value"], &rows)
        .await
        .unwrap();

    let request = stub.method("ModifyRows");
    let body = proto::api::TReqModifyRows::decode(request.body.clone()).unwrap();

    assert_eq!(
        Guid::from_proto(&body.transaction_id),
        transaction.id(),
        "the write must name the transaction it belongs to"
    );
    assert_eq!(
        body.row_modification_types,
        vec![0, 0],
        "one RMT_WRITE per row, parallel to the attachment"
    );
    assert_eq!(request.attachments.len(), 1);
    assert_eq!(
        wire::decode_rowset(&request.attachments[0]).unwrap().len(),
        2,
        "both rows travelled in the attachment"
    );
}

#[tokio::test]
async fn a_delete_is_a_write_with_a_different_modification_type() {
    let stub = stub_proxy(|method| match method {
        "StartTransaction" => (transaction_reply(), Vec::new()),
        _ => (Vec::new(), Vec::new()),
    })
    .await;

    let client = Client::connect(&stub.address).await.unwrap();
    let transaction = client
        .start_transaction(TransactionType::Tablet, Default::default())
        .await
        .unwrap();
    transaction
        .delete_rows("//tmp/t", &["key"], &[key(1)])
        .await
        .unwrap();

    let body = proto::api::TReqModifyRows::decode(stub.method("ModifyRows").body.clone()).unwrap();
    assert_eq!(
        body.row_modification_types,
        vec![1],
        "RMT_DELETE is 1, and a delete that wrote instead would be silent data loss"
    );
}

#[tokio::test]
async fn a_read_inside_a_transaction_uses_its_start_timestamp() {
    let stub = stub_proxy(|method| match method {
        "StartTransaction" => (transaction_reply(), Vec::new()),
        "LookupRows" => lookup_reply(&[]),
        _ => (
            proto::api::TRspSelectRows {
                rowset_descriptor: proto::api::TRowsetDescriptor {
                    wire_format_version: Some(1),
                    ..Default::default()
                },
                ..Default::default()
            }
            .encode_to_vec(),
            vec![wire::encode_rowset(&[]).unwrap()],
        ),
    })
    .await;

    let client = Client::connect(&stub.address).await.unwrap();
    let transaction = client
        .start_transaction(TransactionType::Tablet, Default::default())
        .await
        .unwrap();
    assert_eq!(transaction.start_timestamp(), 1234);

    transaction
        .lookup_rows("//tmp/t", &["key"], &[key(1)], LookupOptions::default())
        .await
        .unwrap();
    transaction
        .select_rows("* from [//tmp/t]", SelectOptions::default())
        .await
        .unwrap();

    // The two messages have no transaction_id field. Only the timestamp
    // identifies the transaction. Thus an error here reads incorrect data and
    // gives no error to the caller.
    let lookup =
        proto::api::TReqLookupRows::decode(stub.method("LookupRows").body.clone()).unwrap();
    assert_eq!(lookup.timestamp, Some(1234));

    let select =
        proto::api::TReqSelectRows::decode(stub.method("SelectRows").body.clone()).unwrap();
    assert_eq!(select.timestamp, Some(1234));
    assert_eq!(select.query, "* from [//tmp/t]");
}

#[tokio::test]
async fn a_select_outside_a_transaction_omits_the_timestamp() {
    // An omitted timestamp means the proto default, which is the latest
    // committed data. A value of 0 is NullTimestamp and reads different data.
    let stub = stub_proxy(|_| {
        (
            proto::api::TRspSelectRows {
                rowset_descriptor: proto::api::TRowsetDescriptor {
                    wire_format_version: Some(1),
                    ..Default::default()
                },
                ..Default::default()
            }
            .encode_to_vec(),
            vec![wire::encode_rowset(&[]).unwrap()],
        )
    })
    .await;

    let client = Client::connect(&stub.address).await.unwrap();
    client
        .select_rows("* from [//tmp/t]", SelectOptions::default())
        .await
        .unwrap();

    let select =
        proto::api::TReqSelectRows::decode(stub.method("SelectRows").body.clone()).unwrap();
    assert_eq!(
        select.timestamp, None,
        "a select with no timestamp must omit the field, not send zero"
    );
    assert_eq!(select.fail_on_incomplete_result, None);
}

#[tokio::test]
async fn a_select_sends_fail_on_incomplete_result_when_set() {
    let stub = stub_proxy(|_| {
        (
            proto::api::TRspSelectRows {
                rowset_descriptor: proto::api::TRowsetDescriptor {
                    wire_format_version: Some(1),
                    ..Default::default()
                },
                ..Default::default()
            }
            .encode_to_vec(),
            vec![wire::encode_rowset(&[]).unwrap()],
        )
    })
    .await;

    let client = Client::connect(&stub.address).await.unwrap();
    client
        .select_rows(
            "* from [//tmp/t]",
            SelectOptions::default()
                .with_output_row_limit(3)
                .with_fail_on_incomplete_result(false),
        )
        .await
        .unwrap();

    let select =
        proto::api::TReqSelectRows::decode(stub.method("SelectRows").body.clone()).unwrap();
    assert_eq!(
        (select.output_row_limit, select.fail_on_incomplete_result),
        (Some(3), Some(false))
    );
}

#[tokio::test]
async fn the_token_reaches_the_request_header() {
    let stub = stub_proxy(|_| lookup_reply(&[])).await;

    let client = Client::builder(&stub.address)
        .token("secret-token")
        .connect()
        .await
        .unwrap();
    client
        .lookup_rows("//tmp/t", &["key"], &[key(1)], LookupOptions::default())
        .await
        .unwrap();

    // The credentials are in a proto2 extension for which `prost` makes no
    // field. Thus this test finds field 110 in the header bytes and decodes
    // it. If the client does not send the token, each cluster with
    // authentication rejects the request, and there is no local symptom.
    let request = stub.method("LookupRows");
    let mut expected_key = Vec::new();
    prost::encoding::encode_key(
        110,
        prost::encoding::WireType::LengthDelimited,
        &mut expected_key,
    );

    let body = &request.raw_header[4..];
    let at = body
        .windows(expected_key.len())
        .position(|window| window == expected_key)
        .expect("the credentials extension must be in the header the proxy received");

    let mut rest = &body[at + expected_key.len()..];
    let length = prost::encoding::decode_varint(&mut rest).unwrap() as usize;
    let credentials = proto::rpc::TCredentialsExt::decode(&rest[..length]).unwrap();
    assert_eq!(credentials.token.as_deref(), Some("secret-token"));
}

#[tokio::test]
async fn no_token_means_no_credentials_on_the_wire() {
    let stub = stub_proxy(|_| lookup_reply(&[])).await;

    let client = Client::connect(&stub.address).await.unwrap();
    client
        .lookup_rows("//tmp/t", &["key"], &[key(1)], LookupOptions::default())
        .await
        .unwrap();

    let request = stub.method("LookupRows");
    let mut expected_key = Vec::new();
    prost::encoding::encode_key(
        110,
        prost::encoding::WireType::LengthDelimited,
        &mut expected_key,
    );
    assert!(
        !request.raw_header[4..]
            .windows(expected_key.len())
            .any(|window| window == expected_key),
        "a client with no token must not send a credentials extension"
    );
}

#[tokio::test]
async fn a_server_error_keeps_its_tree_and_its_fields_can_be_read() {
    let stub = stub_proxy_or_error(|_| {
        Err(proto::misc::TError {
            code: 1,
            message: Some("Error getting mount info".to_owned()),
            attributes: None,
            inner_errors: vec![proto::misc::TError {
                code: 500,
                message: Some("Node //tmp/t has no child".to_owned()),
                attributes: None,
                inner_errors: vec![],
            }],
        })
    })
    .await;

    let client = Client::connect(&stub.address).await.unwrap();
    let error = client
        .lookup_rows("//tmp/t", &["key"], &[key(1)], LookupOptions::default())
        .await
        .unwrap_err();

    // `YtError` is `#[non_exhaustive]`. Code that is not in the crate reads
    // its fields. That code does not make a `YtError` and does not use an
    // exhaustive pattern on it.
    let ytsaurus_rpc::Error::Response { error, .. } = error else {
        panic!("{error:?}");
    };
    assert_eq!(
        (error.code, error.message.as_str(), error.attributes.len()),
        (1, "Error getting mount info", 0)
    );
    let inner = &error.inner_errors[0];
    assert_eq!(
        (inner.code, inner.message.as_str()),
        (500, "Node //tmp/t has no child")
    );
    assert_eq!(error.codes(), [1, 500]);
}

// The blocking facade, through `ytsaurus_api::TableClient`. The facade owns a
// runtime, and a call from a runtime is not possible. Thus these are plain
// tests, and the stub runs on a different runtime.

mod through_the_interface {
    use super::*;
    use ytsaurus_api::{
        Atomicity, DeleteOptions, Error as ApiError, InsertOptions, Row, StartTransactionOptions,
        TableClient, Transport,
    };
    use ytsaurus_rpc::blocking;

    /// A stub on its own runtime, which answers a transaction and empty
    /// writes.
    fn writable_stub() -> (tokio::runtime::Runtime, StubProxy) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let stub = runtime.block_on(stub_proxy(|method| match method {
            "StartTransaction" => (transaction_reply(), Vec::new()),
            _ => (Vec::new(), Vec::new()),
        }));
        (runtime, stub)
    }

    /// A stub that answers a transaction and empty writes, and answers each
    /// lookup with the keys of the request.
    async fn stub_proxy_echoing_lookups() -> StubProxy {
        stub_proxy_answering(|request| {
            Ok(match request.header.method.as_str() {
                "StartTransaction" => (transaction_reply(), Vec::new()),
                "LookupRows" => {
                    lookup_reply(&wire::decode_rowset(&request.attachments[0]).unwrap())
                }
                _ => (Vec::new(), Vec::new()),
            })
        })
        .await
    }

    /// The ID that each stub gives for a started transaction.
    fn started_id() -> Guid {
        Guid::from_parts([7, 0, 0, 0])
    }

    fn methods(stub: &StubProxy) -> Vec<String> {
        stub.requests()
            .into_iter()
            .map(|request| request.header.method)
            .collect()
    }

    fn start_request(stub: &StubProxy) -> proto::api::TReqStartTransaction {
        proto::api::TReqStartTransaction::decode(stub.method("StartTransaction").body).unwrap()
    }

    fn row() -> Row {
        Row::new().with("key", 1i64).with("value", "one")
    }

    #[test]
    fn update_false_is_refused_before_anything_is_sent() {
        let (_runtime, stub) = writable_stub();
        let client = blocking::Client::connect(&stub.address).unwrap();

        let error = client
            .insert_rows(
                "//tmp/t",
                &[row()],
                &InsertOptions::default().with_update(false),
            )
            .unwrap_err();
        assert!(
            matches!(
                error,
                ApiError::Unsupported {
                    transport: Transport::Rpc,
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(methods(&stub).is_empty(), "{:?}", methods(&stub));

        // RPC keeps the stored value without the option: the rows go as they
        // are.
        client
            .insert_rows(
                "//tmp/t",
                &[row()],
                &InsertOptions::default().with_update(true),
            )
            .unwrap();
        assert_eq!(
            methods(&stub),
            ["StartTransaction", "ModifyRows", "CommitTransaction"]
        );
    }

    #[test]
    fn a_write_outside_a_transaction_starts_one_with_its_atomicity() {
        let (_runtime, stub) = writable_stub();
        let client = blocking::Client::connect(&stub.address).unwrap();

        client
            .insert_rows(
                "//tmp/t",
                &[row()],
                &InsertOptions::default().with_atomicity(Atomicity::None),
            )
            .unwrap();
        assert_eq!(start_request(&stub).atomicity, Some(1));
        assert_eq!(
            methods(&stub),
            ["StartTransaction", "ModifyRows", "CommitTransaction"]
        );
    }

    #[test]
    fn a_delete_outside_a_transaction_starts_one_with_its_atomicity() {
        let (_runtime, stub) = writable_stub();
        let client = blocking::Client::connect(&stub.address).unwrap();

        client
            .delete_rows(
                "//tmp/t",
                &[Row::new().with("key", 1i64)],
                &DeleteOptions::default().with_atomicity(Atomicity::None),
            )
            .unwrap();
        assert_eq!(start_request(&stub).atomicity, Some(1));
        let body =
            proto::api::TReqModifyRows::decode(stub.method("ModifyRows").body.clone()).unwrap();
        assert_eq!(body.row_modification_types, vec![1], "RMT_DELETE");
    }

    #[test]
    fn a_default_write_starts_a_full_transaction() {
        let (_runtime, stub) = writable_stub();
        let client = blocking::Client::connect(&stub.address).unwrap();

        client
            .insert_rows("//tmp/t", &[row()], &InsertOptions::default())
            .unwrap();
        assert_eq!(start_request(&stub).atomicity, Some(0));
    }

    #[test]
    fn a_transaction_starts_with_its_options() {
        let (_runtime, stub) = writable_stub();
        let client = blocking::Client::connect(&stub.address).unwrap();

        let transaction = client
            .start_transaction(
                &StartTransactionOptions::default()
                    .with_atomicity(Atomicity::None)
                    .with_timeout(std::time::Duration::from_secs(40)),
            )
            .unwrap();
        let request = start_request(&stub);
        assert_eq!(request.atomicity, Some(1));
        assert_eq!(request.timeout, Some(40_000_000), "microseconds");
        transaction.abort().unwrap();
    }

    #[test]
    fn atomicity_inside_a_transaction_is_refused_locally() {
        let (_runtime, stub) = writable_stub();
        let client = blocking::Client::connect(&stub.address).unwrap();
        let transaction = client
            .start_transaction(&StartTransactionOptions::default())
            .unwrap();

        let insert = transaction
            .insert_rows(
                "//tmp/t",
                &[row()],
                &InsertOptions::default().with_atomicity(Atomicity::Full),
            )
            .unwrap_err();
        let delete = transaction
            .delete_rows(
                "//tmp/t",
                &[Row::new().with("key", 1i64)],
                &DeleteOptions::default().with_atomicity(Atomicity::None),
            )
            .unwrap_err();
        for (operation, error) in [("insert_rows", insert), ("delete_rows", delete)] {
            assert!(
                matches!(&error, ApiError::Local { operation: named, .. } if named == operation),
                "{error:?}"
            );
            assert!(!error.is_retryable());
        }
        assert_eq!(
            methods(&stub),
            ["StartTransaction"],
            "no ModifyRows was sent"
        );

        // Without atomicity, the client sends the same write.
        transaction
            .insert_rows("//tmp/t", &[row()], &InsertOptions::default())
            .unwrap();
        transaction.commit().unwrap();
        assert_eq!(
            methods(&stub),
            ["StartTransaction", "ModifyRows", "CommitTransaction"]
        );
    }

    /// A `Value::Any` that has the same map key two times. The client gives
    /// an error before it sends the row.
    fn unsendable_row() -> Row {
        Row::new()
            .with("key", 1i64)
            .with("value", ytsaurus_api::Value::Any(b"{a=1;a=2}".to_vec()))
    }

    fn conversion_operation(error: &ApiError) -> &str {
        match error {
            ApiError::Conversion { operation, .. } => operation,
            other => panic!("not a conversion failure: {other:?}"),
        }
    }

    #[test]
    fn a_row_that_cannot_be_sent_names_the_call_and_starts_nothing() {
        let (_runtime, stub) = writable_stub();
        let client = blocking::Client::connect(&stub.address).unwrap();

        let insert = client
            .insert_rows("//tmp/t", &[unsendable_row()], &InsertOptions::default())
            .unwrap_err();
        let delete = client
            .delete_rows("//tmp/t", &[unsendable_row()], &DeleteOptions::default())
            .unwrap_err();
        let lookup = client
            .lookup_rows("//tmp/t", &[unsendable_row()], &Default::default())
            .unwrap_err();
        assert_eq!(conversion_operation(&insert), "insert_rows");
        assert_eq!(conversion_operation(&delete), "delete_rows");
        assert_eq!(conversion_operation(&lookup), "lookup_rows");
        assert!(
            insert
                .to_string()
                .starts_with("insert_rows: refused before sending"),
            "{insert}"
        );
        assert!(methods(&stub).is_empty(), "{:?}", methods(&stub));

        let transaction = client
            .start_transaction(&StartTransactionOptions::default())
            .unwrap();
        let inside = transaction
            .insert_rows("//tmp/t", &[unsendable_row()], &InsertOptions::default())
            .unwrap_err();
        assert_eq!(conversion_operation(&inside), "insert_rows");
        transaction.abort().unwrap();
        assert_eq!(methods(&stub), ["StartTransaction", "AbortTransaction"]);
    }

    #[test]
    fn a_reply_that_cannot_be_read_names_the_call() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let stub = runtime.block_on(stub_proxy(|_| {
            lookup_reply(&[Some(vec![
                UnversionedValue::new(0, Value::Int64(1)),
                UnversionedValue::new(1, Value::Any(Bytes::from_static(b"{a="))),
            ])])
        }));
        let client = blocking::Client::connect(&stub.address).unwrap();

        let error = client
            .lookup_rows(
                "//tmp/t",
                &[Row::new().with("key", 1i64)],
                &Default::default(),
            )
            .unwrap_err();
        assert_eq!(conversion_operation(&error), "lookup_rows");
    }

    #[test]
    fn a_failed_commit_of_a_write_outside_a_transaction_names_the_write() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let stub = runtime.block_on(stub_proxy_or_error(|method| match method {
            "StartTransaction" => Ok((transaction_reply(), Vec::new())),
            "CommitTransaction" => Err(proto::misc::TError {
                code: 1,
                message: Some("Invalid atomicity mode".to_owned()),
                attributes: None,
                inner_errors: vec![],
            }),
            _ => Ok((Vec::new(), Vec::new())),
        }));
        let client = blocking::Client::connect(&stub.address).unwrap();

        let insert = client
            .insert_rows("//tmp/t", &[row()], &InsertOptions::default())
            .unwrap_err();
        let delete = client
            .delete_rows(
                "//tmp/t",
                &[Row::new().with("key", 1i64)],
                &DeleteOptions::default(),
            )
            .unwrap_err();
        let commit = client
            .start_transaction(&StartTransactionOptions::default())
            .unwrap()
            .commit()
            .unwrap_err();
        for (operation, error) in [
            ("insert_rows", insert),
            ("delete_rows", delete),
            ("commit_transaction", commit),
        ] {
            assert!(
                matches!(&error, ApiError::Cluster { operation: named, .. } if named == operation),
                "{error:?}"
            );
            assert_eq!(error.code(), Some(1));
        }
    }

    #[test]
    fn a_refused_write_outside_a_transaction_aborts_the_one_it_started() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let stub = runtime.block_on(stub_proxy_or_error(|method| match method {
            "StartTransaction" => Ok((transaction_reply(), Vec::new())),
            "ModifyRows" => Err(proto::misc::TError {
                code: 1700,
                message: Some("Table //tmp/t is not mounted".to_owned()),
                attributes: None,
                inner_errors: vec![],
            }),
            // The abort also returns an error. The caller must get the error
            // of the write.
            "AbortTransaction" => Err(proto::misc::TError {
                code: 11000,
                message: Some("No such transaction".to_owned()),
                attributes: None,
                inner_errors: vec![],
            }),
            _ => Ok((Vec::new(), Vec::new())),
        }));
        let client = blocking::Client::connect(&stub.address).unwrap();

        let insert = client
            .insert_rows("//tmp/t", &[row()], &InsertOptions::default())
            .unwrap_err();
        let delete = client
            .delete_rows(
                "//tmp/t",
                &[Row::new().with("key", 1i64)],
                &DeleteOptions::default(),
            )
            .unwrap_err();
        for (operation, error) in [("insert_rows", insert), ("delete_rows", delete)] {
            assert!(
                matches!(&error, ApiError::Cluster { operation: named, .. } if named == operation),
                "{error:?}"
            );
            assert_eq!(
                error.code(),
                Some(1700),
                "the write's error, not the abort's"
            );
        }

        assert_eq!(
            methods(&stub),
            [
                "StartTransaction",
                "ModifyRows",
                "AbortTransaction",
                "StartTransaction",
                "ModifyRows",
                "AbortTransaction",
            ],
            "each refused write aborts its transaction and commits nothing"
        );
        for request in stub.requests() {
            if request.header.method == "AbortTransaction" {
                let body = proto::api::TReqAbortTransaction::decode(request.body).unwrap();
                assert_eq!(
                    Guid::from_proto(&body.transaction_id),
                    started_id(),
                    "the abort names the transaction the write started"
                );
            }
        }
    }

    #[test]
    fn calls_from_several_threads_on_one_client_each_get_their_own_answer() {
        const THREADS: i64 = 8;
        const ROUNDS: i64 = 100;
        const WRITE_EVERY: i64 = 10;

        // The stub answers a lookup with the key of the request. Thus an
        // answer that goes to the incorrect caller is an incorrect row, and
        // the test fails.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let stub = runtime.block_on(stub_proxy_echoing_lookups());
        let client: Arc<dyn TableClient> =
            Arc::new(blocking::Client::connect(&stub.address).unwrap());

        let threads: Vec<_> = (0..THREADS)
            .map(|thread| {
                let client = Arc::clone(&client);
                std::thread::spawn(move || {
                    for round in 0..ROUNDS {
                        let asked = thread * ROUNDS + round;
                        let rows = client
                            .lookup_rows(
                                "//tmp/t",
                                &[Row::new().with("key", asked)],
                                &ytsaurus_api::LookupOptions::default(),
                            )
                            .unwrap();
                        assert_eq!(rows, [Some(Row::new().with("key", asked))]);

                        if round % WRITE_EVERY == 0 {
                            client
                                .insert_rows("//tmp/t", &[row()], &InsertOptions::default())
                                .unwrap();
                            let transaction = client
                                .start_transaction(&StartTransactionOptions::default())
                                .unwrap();
                            assert_eq!(transaction.id(), started_id().to_string());
                            transaction.ping().unwrap();
                            transaction.commit().unwrap();
                        }
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }

        // Each request arrived one time only. The client dropped no request
        // and sent no request again.
        let count = |method: &str| {
            stub.requests()
                .iter()
                .filter(|request| request.header.method == method)
                .count() as i64
        };
        let writes = THREADS * ROUNDS / WRITE_EVERY;
        assert_eq!(count("LookupRows"), THREADS * ROUNDS);
        assert_eq!(count("ModifyRows"), writes);
        assert_eq!(count("StartTransaction"), 2 * writes);
        assert_eq!(count("PingTransaction"), writes);
        assert_eq!(count("CommitTransaction"), 2 * writes);
        assert_eq!(count("AbortTransaction"), 0);
        assert_eq!(stub.requests().len() as i64, THREADS * ROUNDS + 6 * writes);
    }
}
