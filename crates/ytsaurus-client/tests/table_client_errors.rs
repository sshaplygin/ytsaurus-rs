//! The interface error that a refusal becomes, through `TableClient` with HTTP.
//!
//! The stub serves one request in-process and answers it with a refusal: an
//! `X-YT-Error` document, an HTTP status with no error document, or a redirect.
//! Other tests use no stub: a closed port, or a listener that does not answer.
//! The interface error must name the operation once, keep the codes the cluster
//! sent, and keep this crate's own error as its source.

use std::error::Error as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::time::Duration;

use ytsaurus_api::{InsertOptions, LookupOptions, Row, SelectOptions, TableClient};
use ytsaurus_client::{Client, ClientError, RedirectRefusal, RetryPolicy};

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

#[test]
fn a_refused_connection_names_the_operation_once() {
    // A port that the test bound and then closed gives a refused connection.
    let address = {
        let listener = TcpListener::bind("127.0.0.1:0").expect("binds");
        listener.local_addr().expect("has an address")
    };
    let client = Client::new(&format!("http://{address}")).with_retries(RetryPolicy::none());
    let error = client
        .select_rows("* from [//tmp/d]", &SelectOptions::default())
        .expect_err("nothing listens on the port");

    let ytsaurus_api::Error::Transport {
        operation, message, ..
    } = &error
    else {
        panic!("a refused connection is Transport: {error:?}");
    };
    assert_eq!(operation, "select_rows");
    assert!(error.is_retryable(), "{error:?}");
    let source = names_the_operation_once(&error, "select_rows", message);
    assert!(
        matches!(
            source,
            ClientError::Transport { command, .. } if command == "select_rows"
        ),
        "the source must be the client's Transport error: {source:?}"
    );
}

#[test]
fn a_retriable_http_status_names_the_operation_once() {
    // 503 is a status this client retries. With retries off, the interface
    // reports it as Transport, which the caller can retry.
    let error = answered_with(status_only(503, "busy"), |client| {
        client
            .select_rows("* from [//tmp/d]", &SelectOptions::default())
            .expect_err("the stub answers 503")
    });

    let ytsaurus_api::Error::Transport {
        operation, message, ..
    } = &error
    else {
        panic!("a retriable HTTP status is Transport: {error:?}");
    };
    assert_eq!(operation, "select_rows");
    assert!(error.is_retryable(), "{error:?}");
    let source = names_the_operation_once(&error, "select_rows", message);
    assert_eq!(message, "unexpected HTTP 503: busy");
    assert!(
        matches!(
            source,
            ClientError::Http { command, status: 503, .. } if command == "select_rows"
        ),
        "the source must be the client's Http error: {source:?}"
    );
}

#[test]
fn a_refused_redirect_names_the_operation_once() {
    // The redirect goes to a different origin, and the client has a token.
    // This client does not accept the redirect, and the same call gives the
    // same error again.
    let reply = b"HTTP/1.1 307 .\r\n\
        Location: http://elsewhere.invalid/\r\n\
        Content-Length: 0\r\n\r\n"
        .to_vec();
    let error = served_once(
        reply,
        |proxy| Client::with_token(&proxy, "token").with_retries(RetryPolicy::none()),
        |client| {
            client
                .select_rows("* from [//tmp/d]", &SelectOptions::default())
                .expect_err("the redirect is refused")
        },
    );

    let ytsaurus_api::Error::Local {
        operation, message, ..
    } = &error
    else {
        panic!("a refused redirect is Local: {error:?}");
    };
    assert_eq!(operation, "select_rows");
    assert!(!error.is_retryable(), "{error:?}");
    let source = names_the_operation_once(&error, "select_rows", message);
    assert!(
        matches!(
            source,
            ClientError::Redirected {
                command,
                status: 307,
                refusal: RedirectRefusal::Credentials,
                ..
            } if command == "select_rows"
        ),
        "the source must be the client's Redirected error: {source:?}"
    );
}

#[test]
fn a_timeout_names_the_operation_once() {
    // The listener accepts the connection in the kernel and does not answer.
    let listener = TcpListener::bind("127.0.0.1:0").expect("binds");
    let address = listener.local_addr().expect("has an address");
    let client = Client::new(&format!("http://{address}"))
        .with_retries(RetryPolicy::none())
        .with_timeout(Duration::from_millis(300));
    let error = client
        .select_rows("* from [//tmp/d]", &SelectOptions::default())
        .expect_err("the listener never answers");
    drop(listener);

    let ytsaurus_api::Error::Timeout { operation, .. } = &error else {
        panic!("a request past its deadline is Timeout: {error:?}");
    };
    assert_eq!(operation, "select_rows");
    assert!(error.is_retryable(), "{error:?}");
    assert_eq!(error.to_string(), "select_rows timed out");
}

/// Asserts that `error` shows `operation` once, as `{operation}: {message}`,
/// and that `message` is its source's text without the `{operation}: ` that
/// this crate puts first. Returns the source, which must be a `ClientError`.
fn names_the_operation_once<'a>(
    error: &'a ytsaurus_api::Error,
    operation: &str,
    message: &str,
) -> &'a ClientError {
    let shown = error.to_string();
    assert_eq!(
        shown.matches(operation).count(),
        1,
        "the operation must appear once: {shown}"
    );
    assert_eq!(shown, format!("{operation}: {message}"));

    let source = error.source().expect("the transport's error is kept");
    assert_eq!(
        source.to_string().strip_prefix(&format!("{operation}: ")),
        Some(message),
        "the message is the source's text without the command"
    );
    source
        .downcast_ref::<ClientError>()
        .unwrap_or_else(|| panic!("the source must be a ClientError: {source:?}"))
}

// ------------------------------------------------------------------ the stub

/// Serves one request only, answers it with `reply`, and returns the result
/// of `call`. Retries are off, so one request is all the client sends.
fn answered_with<T>(reply: Vec<u8>, call: impl FnOnce(&Client) -> T) -> T {
    served_once(
        reply,
        |proxy| Client::new(&proxy).with_retries(RetryPolicy::none()),
        call,
    )
}

/// As [`answered_with`], with the client that `client` makes for the stub's
/// address. That client must not retry.
fn served_once<T>(
    reply: Vec<u8>,
    client: impl FnOnce(String) -> Client,
    call: impl FnOnce(&Client) -> T,
) -> T {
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

        // The stub reads the body before it sends the reply. If it does not,
        // the client continues to write the body and reports a broken pipe,
        // not the answer that the test examines.
        if let Some(length) = content_length(&head) {
            let mut body = vec![0_u8; length];
            reader.read_exact(&mut body).ok();
        } else if head.to_lowercase().contains("transfer-encoding: chunked") {
            drain_chunked(&mut reader);
        }

        stream.write_all(&reply).expect("replies");
        stream.flush().ok();
    });

    let client = client(format!("http://{address}"));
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
