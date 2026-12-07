//! The interface error a refusal becomes, through `TableClient` over HTTP.
//!
//! The stub serves one request in-process and answers it with a refusal: an
//! `X-YT-Error` document, or an HTTP status with no error document. The
//! interface error must name the operation once, keep the codes the cluster
//! sent, and keep this crate's own error as its source.

use std::error::Error as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;

use ytsaurus_api::{InsertOptions, LookupOptions, Row, SelectOptions, TableClient};
use ytsaurus_client::{Client, ClientError, RetryPolicy};

#[test]
fn a_cluster_refusal_names_the_operation_once() {
    // The refusal of `update` on an ordered table, observed on a local
    // cluster.
    let text = r#"Cannot use \"update\" mode for ordered tables"#;
    let reply = refusal(400, &format!(r#"{{"code":1,"message":"{text}"}}"#));
    let error = answered_with(reply, |client| {
        client
            .insert_rows(
                "//tmp/ordered",
                &[Row::new().with("v", 1_i64)],
                &InsertOptions::default().with_update(true),
            )
            .expect_err("the stub refuses the write")
    });

    let shown = error.to_string();
    assert_eq!(
        shown.matches("insert_rows").count(),
        1,
        "the operation must appear once: {shown}"
    );
    assert!(shown.starts_with("insert_rows failed: "), "{shown}");

    let ytsaurus_api::Error::Cluster {
        operation,
        message,
        code,
        codes,
        ..
    } = &error
    else {
        panic!("a refusal by the cluster is Cluster: {error:?}");
    };
    assert_eq!(operation, "insert_rows");
    assert_eq!(*code, Some(1));
    assert_eq!(codes, &[1]);
    assert!(
        !message.contains("insert_rows"),
        "the message must not repeat the operation: {message}"
    );
    assert!(
        message.contains("cluster error 1"),
        "the message must keep the code: {message}"
    );
    assert!(
        message.contains(r#"Cannot use "update" mode for ordered tables"#),
        "the message must keep the cluster's text: {message}"
    );

    assert_eq!(
        message,
        r#"cluster error 1: Cannot use "update" mode for ordered tables"#
    );

    let source = error.source().expect("the transport's error is kept");
    assert_eq!(
        source.to_string().strip_prefix("insert_rows: "),
        Some(message.as_str()),
        "the message is the source's text without the command"
    );
    let Some(ClientError::Cluster {
        command,
        code,
        message,
        ..
    }) = source.downcast_ref::<ClientError>()
    else {
        panic!("the source must be the client's Cluster error: {source:?}");
    };
    assert_eq!(command, "insert_rows");
    assert_eq!(*code, 1);
    assert_eq!(message, r#"Cannot use "update" mode for ordered tables"#);
}

#[test]
fn a_nested_cluster_refusal_keeps_every_code_and_names_the_operation_once() {
    let document = r#"{"code":1,"message":"Error getting mount info",
        "inner_errors":[{"code":500,"message":"Node //tmp/missing has no child"}]}"#
        .replace('\n', "");
    let error = answered_with(refusal(400, &document), |client| {
        client
            .lookup_rows(
                "//tmp/missing",
                &[Row::new().with("k", 1_i64)],
                &LookupOptions::default(),
            )
            .expect_err("the stub refuses the lookup")
    });

    let shown = error.to_string();
    assert_eq!(
        shown.matches("lookup_rows").count(),
        1,
        "the operation must appear once: {shown}"
    );

    let ytsaurus_api::Error::Cluster {
        operation,
        message,
        code,
        codes,
        ..
    } = &error
    else {
        panic!("a refusal by the cluster is Cluster: {error:?}");
    };
    assert_eq!(operation, "lookup_rows");
    assert_eq!(*code, Some(1));
    assert_eq!(codes, &[1, 500]);
    assert!(
        error.has_code(ytsaurus_api::error::codes::RESOLVE_ERROR),
        "{error:?}"
    );
    assert_eq!(
        message,
        "cluster error 1: Error getting mount info: Node //tmp/missing has no child"
    );

    let source = error.source().expect("the transport's error is kept");
    assert_eq!(
        source.to_string().strip_prefix("lookup_rows: "),
        Some(message.as_str()),
        "the message is the source's text without the command"
    );
    assert!(
        matches!(
            source.downcast_ref::<ClientError>(),
            Some(ClientError::Cluster { command, code: 1, .. }) if command == "lookup_rows"
        ),
        "the source must be the client's Cluster error: {source:?}"
    );
}

#[test]
fn an_http_refusal_without_an_error_document_names_the_operation_once() {
    // 400 is not a status this client retries, so the interface reports a
    // refusal without a code.
    let reply = status_only(400, "<html>bad request</html>");
    let error = answered_with(reply, |client| {
        client
            .select_rows("* from [//tmp/d]", &SelectOptions::default())
            .expect_err("the stub refuses the select")
    });

    let shown = error.to_string();
    assert_eq!(
        shown.matches("select_rows").count(),
        1,
        "the operation must appear once: {shown}"
    );
    assert!(shown.starts_with("select_rows failed: "), "{shown}");

    let ytsaurus_api::Error::Cluster {
        operation,
        message,
        code,
        codes,
        ..
    } = &error
    else {
        panic!("a non-retriable HTTP refusal is Cluster: {error:?}");
    };
    assert_eq!(operation, "select_rows");
    assert_eq!(*code, None);
    assert!(codes.is_empty(), "{codes:?}");
    assert!(
        !message.contains("select_rows"),
        "the message must not repeat the operation: {message}"
    );
    assert_eq!(message, "unexpected HTTP 400: <html>bad request</html>");

    let source = error.source().expect("the transport's error is kept");
    assert_eq!(
        source.to_string().strip_prefix("select_rows: "),
        Some(message.as_str()),
        "the message is the source's text without the command"
    );
    assert!(
        matches!(
            source.downcast_ref::<ClientError>(),
            Some(ClientError::Http { command, status: 400, .. }) if command == "select_rows"
        ),
        "the source must be the client's Http error: {source:?}"
    );
}

// ------------------------------------------------------------------ the stub

/// Serves exactly one request, answers it with `reply`, and returns what
/// `call` returned. Retries are off, so one request is all the client sends.
fn answered_with<T>(reply: Vec<u8>, call: impl FnOnce(&Client) -> T) -> T {
    let listener = TcpListener::bind("127.0.0.1:0").expect("binds");
    let address = listener.local_addr().expect("has an address");

    let served = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accepts");
        let mut reader = BufReader::new(stream.try_clone().expect("clones"));

        let mut head = String::new();
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) if line == "\r\n" => break,
                Ok(_) => head.push_str(&line),
                Err(_) => break,
            }
        }

        // The body is read before the reply, or the client, still writing it,
        // reports a broken pipe instead of the answer under test.
        if let Some(length) = content_length(&head) {
            let mut body = vec![0_u8; length];
            reader.read_exact(&mut body).ok();
        } else if head.to_lowercase().contains("transfer-encoding: chunked") {
            drain_chunked(&mut reader);
        }

        stream.write_all(&reply).expect("replies");
        stream.flush().ok();
    });

    let client = Client::new(&format!("http://{address}")).with_retries(RetryPolicy::none());
    let result = call(&client);
    served.join().expect("the listener thread finished");
    result
}

/// A refusal with an `X-YT-Error` document, which is JSON.
fn refusal(status: u16, document: &str) -> Vec<u8> {
    format!("HTTP/1.1 {status} .\r\nX-YT-Error: {document}\r\nContent-Length: 0\r\n\r\n")
        .into_bytes()
}

/// A refusal with a status and a body, and no error document.
fn status_only(status: u16, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status} .\r\nContent-Length: {}\r\nContent-Type: text/html\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn content_length(head: &str) -> Option<usize> {
    head.lines()
        .find(|line| line.to_lowercase().starts_with("content-length:"))
        .and_then(|line| line.split_once(':'))
        .and_then(|(_, value)| value.trim().parse().ok())
}

fn drain_chunked(reader: &mut BufReader<std::net::TcpStream>) {
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).is_err() {
            return;
        }
        let size = usize::from_str_radix(header.trim(), 16).unwrap_or(0);
        let mut chunk = vec![0_u8; size + 2];
        if reader.read_exact(&mut chunk).is_err() || size == 0 {
            return;
        }
    }
}
