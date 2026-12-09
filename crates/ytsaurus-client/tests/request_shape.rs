//! The bytes that the client puts on the wire.
//!
//! A cluster gives the same answer to a correct request and to a request that
//! is not correct. Thus these tests serve the request in-process and read the
//! bytes that the client sent. The bytes show the compression that the client
//! asks for, the token, and the header that contains the parameters.
//!
//! The last section examines the address that a request went to. Two listeners
//! are necessary for that, thus [`Proxy`] and not [`capture`].

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};

use ytsaurus_client::{
    Client, ClientError, DataFormat, Key, Method, OperationFilter, OperationParameters,
    RetryPolicy, RowRange, SkiffFormat, SkiffSchema, SkiffSchemaRef, SkiffWireType, TablePath,
    TraceContext, yson_build,
};

/// Serves one request only and returns its headers as text.
///
/// The reply is a correct `exists` answer, so the client completes without an
/// error. Thus no retry opens a second connection, which this listener does not
/// accept.
fn capture(request_from: impl FnOnce(&str)) -> String {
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

        // The stub reads the body before the reply. If not, the client
        // continues to write the body and reports a broken pipe, not the
        // request that the test examines.
        if let Some(length) = content_length(&head) {
            let mut body = vec![0_u8; length];
            reader.read_exact(&mut body).ok();
        } else if head.to_lowercase().contains("transfer-encoding: chunked") {
            // The writers that send row by row send a chunked body.
            drain_chunked(&mut reader);
        }

        let body = br#"{"value"=%true}"#;
        let mut reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/x-yt-yson-text\r\n\r\n",
            body.len()
        )
        .into_bytes();
        reply.extend_from_slice(body);
        stream.write_all(&reply).expect("replies");
        stream.flush().ok();

        head
    });

    request_from(&format!("http://{address}"));
    served.join().expect("the listener thread finished")
}

/// Reads a chunked body to its last chunk, which has a length of zero.
fn drain_chunked(reader: &mut BufReader<std::net::TcpStream>) {
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).is_err() {
            return;
        }
        let size = usize::from_str_radix(header.trim(), 16).unwrap_or(0);
        if size == 0 {
            let mut trailer = String::new();
            reader.read_line(&mut trailer).ok();
            return;
        }
        let mut chunk = vec![0_u8; size + 2]; // the chunk and its CRLF
        if reader.read_exact(&mut chunk).is_err() {
            return;
        }
    }
}

/// The body length that a request gives, if it gives one.
fn content_length(head: &str) -> Option<usize> {
    head.lines()
        .find(|line| line.to_lowercase().starts_with("content-length:"))
        .and_then(|line| line.split(':').nth(1))
        .and_then(|value| value.trim().parse().ok())
}

/// One header of a captured request, as the client sent it.
///
/// The comparison of the name ignores the case. The value comes back with no
/// change, because some values are case-sensitive.
fn header_value(head: &str, name: &str) -> Option<String> {
    head.lines()
        .find(|line| {
            line.to_lowercase()
                .starts_with(&format!("{}:", name.to_lowercase()))
        })
        .map(|line| line[line.find(':').unwrap_or(0) + 1..].trim().to_owned())
}

/// The `X-YT-Parameters` header of a captured request.
fn parameters(head: &str) -> String {
    head.lines()
        .find(|line| line.to_lowercase().starts_with("x-yt-parameters:"))
        .map(|line| line[line.find(':').unwrap_or(0) + 1..].trim().to_owned())
        .unwrap_or_default()
}

#[test]
fn a_plain_write_replaces_and_says_nothing_about_it() {
    // A write that replaces sends the path only, with no `<append=%false>`.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        client.write_table("//tmp/out", b"").expect("writes");
    });

    assert!(
        parameters(&head).contains(r#"path="//tmp/out""#),
        "the path is not a bare string:\n{head}"
    );
    assert!(
        !parameters(&head).contains("append"),
        "a replacing write mentioned append:\n{head}"
    );
}

#[test]
fn an_appending_write_carries_the_attribute_on_the_path() {
    // The attribute goes on the path: a cluster that gets
    // `{path="//tmp/out";append=%true}` replaces the table and reports success.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        client
            .write_table(TablePath::new("//tmp/out").append(), b"")
            .expect("writes");
    });

    assert!(
        parameters(&head).contains(r#"path=<append=%true>"//tmp/out""#),
        "the path does not carry the attribute:\n{head}"
    );
}

#[test]
fn all_three_writers_can_append() {
    // The three writers make their parameter blocks independently. A path
    // without its attribute on one route replaces the table.
    let row = std::collections::BTreeMap::from([("n", 1_i64)]);

    let heads = [
        (
            "write_table",
            capture(|proxy| {
                let client = Client::new(proxy).with_retries(RetryPolicy::none());
                client
                    .write_table(TablePath::new("//tmp/out").append(), b"")
                    .expect("writes");
            }),
        ),
        (
            "write_table_rows",
            capture(|proxy| {
                let client = Client::new(proxy).with_retries(RetryPolicy::none());
                client
                    .write_table_rows(TablePath::new("//tmp/out").append(), [row])
                    .expect("writes");
            }),
        ),
        (
            "write_table_streaming",
            capture(|proxy| {
                let client = Client::new(proxy).with_retries(RetryPolicy::none());
                client
                    .write_table_streaming(
                        TablePath::new("//tmp/out").append(),
                        std::io::Cursor::new(Vec::new()),
                    )
                    .expect("writes");
            }),
        ),
    ];

    for (command, head) in heads {
        assert!(
            parameters(&head).contains(r#"path=<append=%true>"//tmp/out""#),
            "{command} sent a path without the attribute:\n{head}"
        );
    }
}

// The reads below ignore their result. The reply of the stub is not binary
// YSON. Thus the read gives an error after the request that the test examines
// is on the wire.

#[test]
fn a_column_selection_travels_as_an_attribute_on_the_path() {
    // `columns` is an attribute on the path, as the rich YPath reference lists
    // it for `read_table`. The cluster drops a sibling parameter without an
    // error.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.read_table(TablePath::new("//tmp/wide").columns(["host", "status"]));
    });

    assert!(
        head.starts_with("GET /api/v4/read_table"),
        "not a read_table:\n{head}"
    );
    assert!(
        parameters(&head).contains(r#"path=<columns=[host;status]>"//tmp/wide""#),
        "the selection is not on the path:\n{head}"
    );
}

#[test]
fn a_row_range_travels_in_the_documented_limits() {
    // `0..2` is rows 0 and 1 on the two sides. Each limit, but not key_bound,
    // is inclusive for the lower value and exclusive for the upper value, as
    // `..` of Rust is.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.read_table(TablePath::new("//tmp/t").range(0..2));
    });

    assert!(
        parameters(&head).contains(
            r#"path=<ranges=[{lower_limit={row_index=0};upper_limit={row_index=2}}]>"//tmp/t""#
        ),
        "the range is not on the path:\n{head}"
    );
}

#[test]
fn key_bounds_travel_in_the_clusters_representation() {
    // Bounds that are inclusive for the lower value and exclusive for the upper
    // value go as `key`. The other two go as `key_bound=[relation;prefix]`.
    // Each literal is fixed, so the test can assert the rendered text.
    let plain = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.read_table(
            TablePath::new("//tmp/sorted")
                .range(RowRange::keys(Key::from("alice")..Key::from("bob"))),
        );
    });
    assert!(
        parameters(&plain).contains(
            r#"path=<ranges=[{lower_limit={key=[alice]};upper_limit={key=[bob]}}]>"//tmp/sorted""#
        ),
        "an inclusive..exclusive key range is not the plain key form:\n{plain}"
    );

    let bounds = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.read_table(TablePath::new("//tmp/sorted").range(RowRange::keys((
            std::ops::Bound::Excluded(Key::from("alice")),
            std::ops::Bound::Included(Key::from("bob")),
        ))));
    });
    assert!(
        parameters(&bounds).contains(
            r#"path=<ranges=[{lower_limit={key_bound=[">";[alice]]};upper_limit={key_bound=["<=";[bob]]}}]>"//tmp/sorted""#
        ),
        "the other two inclusivities are not key_bound:\n{bounds}"
    );
}

#[test]
fn an_exact_key_read_asks_in_the_clusters_word_for_it() {
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.read_table(
            TablePath::new("//tmp/sorted").range(RowRange::exact_key(Key::from("alice"))),
        );
    });

    assert!(
        parameters(&head).contains(r#"path=<ranges=[{exact={key=[alice]}}]>"//tmp/sorted""#),
        "the exact selector is not on the path:\n{head}"
    );
}

#[test]
fn all_three_readers_carry_the_selection() {
    // The three readers make their parameter blocks independently. A selection
    // that does not go on one route reads the full table.
    let selected = || TablePath::new("//tmp/wide").columns(["host"]).range(0..100);
    let expected = r#"path=<columns=[host];ranges=[{lower_limit={row_index=0};upper_limit={row_index=100}}]>"//tmp/wide""#;

    let heads = [
        (
            "read_table",
            capture(|proxy| {
                let client = Client::new(proxy).with_retries(RetryPolicy::none());
                let _ = client.read_table(selected());
            }),
        ),
        (
            "read_table_rows",
            capture(|proxy| {
                let client = Client::new(proxy).with_retries(RetryPolicy::none());
                let _ =
                    client.read_table_rows::<std::collections::BTreeMap<String, i64>>(selected());
            }),
        ),
        (
            "read_table_streaming",
            capture(|proxy| {
                let client = Client::new(proxy).with_retries(RetryPolicy::none());
                let _ = client.read_table_streaming(selected());
            }),
        ),
    ];

    for (command, head) in heads {
        assert!(
            parameters(&head).contains(expected),
            "{command} sent a path without the selection:\n{head}"
        );
    }
}

#[test]
fn a_skiff_read_merges_a_row_range_with_its_schema_columns() {
    // The Skiff fields select columns and a typed range selects rows. The two
    // attributes must arrive on the path.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.read_skiff_table(TablePath::new("//tmp/t").range(0..2), &one_column());
    });

    // The full rendered text, so that the test fails if `columns` moves to a
    // sibling parameter. Attributes are in the BTreeMap sequence of the
    // encoder.
    assert!(
        parameters(&head).contains(
            r#"path=<columns=[n];ranges=[{lower_limit={row_index=0};upper_limit={row_index=2}}]>"//tmp/t""#
        ),
        "the Skiff read lost half the selection, or moved it off the path:\n{head}"
    );
}

#[test]
fn a_skiff_read_refuses_a_column_selection_spelled_into_the_string() {
    // A Skiff read makes `columns` from the fields of the format, so
    // `//tmp/t{n}` gives two column selections. The cluster keeps the attribute
    // and discards the selection of the string with a 200
    // (docs/protocol-reference.md, *Selecting columns and rows on a path*). The
    // client refuses a `<…>` at the start, because it cannot parse it to know
    // if it names `columns`.
    let client = Client::new(&nowhere()).with_retries(RetryPolicy::none());

    for path in [
        "//tmp/t{n}",
        "<columns=[n]>//tmp/t",
        "<primary_medium=default>//tmp/t",
    ] {
        let error = client
            .read_skiff_table(path, &one_column())
            .expect_err("refused");
        assert!(
            matches!(&error, ClientError::Config(_)),
            "{path} was not refused locally: {error}"
        );
    }
}

#[test]
fn a_skiff_read_sends_a_string_spelled_row_range() {
    // A row range written in the string operates together with the `columns`
    // that the client makes: `<columns=["n"]>"//tmp/t[#3:#5]"` answered rows
    // 3-4 with only `n`.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.read_skiff_table("//tmp/t[#0:#2]", &one_column());
    });

    assert!(
        parameters(&head).contains(r#"path=<columns=[n]>"//tmp/t[#0:#2]""#),
        "the string-spelled range did not reach the cluster intact:\n{head}"
    );
}

#[test]
fn a_skiff_read_refuses_a_second_column_selection() {
    // The fields of the schema and `TablePath::columns` are two projections on
    // one positional format, so the client refuses the read before it sends a
    // request.
    let client = Client::new(&nowhere()).with_retries(RetryPolicy::none());
    let error = client
        .read_skiff_table(TablePath::new("//tmp/t").columns(["n"]), &one_column())
        .expect_err("refused");

    assert!(
        matches!(&error, ClientError::Config(reason) if reason.contains("columns")),
        "not the local refusal: {error}"
    );
}

#[test]
fn a_write_with_a_read_selection_is_refused_before_anything_is_sent() {
    // A cluster ignores columns and ranges on a write and replaces the full
    // table with a 200 (docs/protocol-reference.md, *Selecting columns and rows
    // on a path*). Thus the client refuses them locally. Nothing answers at
    // this address, so an attempt to send gives a Transport error, not Config.
    let client = Client::new(&nowhere()).with_retries(RetryPolicy::none());
    let row = std::collections::BTreeMap::from([("n", 1_i64)]);

    let refusals: Vec<(&str, ClientError)> = vec![
        (
            "write_table with columns",
            client
                .write_table(TablePath::new("//tmp/out").columns(["a"]), b"")
                .expect_err("refused"),
        ),
        (
            "write_table with a range",
            client
                .write_table(TablePath::new("//tmp/out").range(0..2), b"")
                .expect_err("refused"),
        ),
        (
            "write_table_rows with a range",
            client
                .write_table_rows(TablePath::new("//tmp/out").range(0..2), [row])
                .expect_err("refused"),
        ),
        (
            "write_table_streaming with columns",
            client
                .write_table_streaming(
                    TablePath::new("//tmp/out").columns(["a"]),
                    std::io::Cursor::new(Vec::new()),
                )
                .expect_err("refused"),
        ),
        (
            "write_skiff_table with a range",
            client
                .write_skiff_table(TablePath::new("//tmp/out").range(0..2), b"", &one_column())
                .expect_err("refused"),
        ),
    ];

    for (writer, error) in refusals {
        assert!(
            matches!(&error, ClientError::Config(_)),
            "{writer} did not refuse locally: {error}"
        );
    }
}

#[test]
fn a_write_path_string_spelling_a_selection_is_refused() {
    // `write_table_rows("//tmp/t[#0:#2]", rows)` replaced the full table and
    // returned success, so a write path string must be a path only.
    let client = Client::new(&nowhere()).with_retries(RetryPolicy::none());

    for path in ["//tmp/t[#0:#2]", "//tmp/t{a,b}", "<append=%true>//tmp/t"] {
        let error = client.write_table(path, b"").expect_err("refused");
        assert!(
            matches!(&error, ClientError::Config(_)),
            "{path} was not refused locally: {error}"
        );
    }
}

#[test]
fn an_escaped_bracket_is_a_node_name_and_still_writable() {
    // Rich YPath escapes a literal bracket as `\[`: this is a table with the
    // name `t[x]`, not a range.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        client.write_table(r"//tmp/t\[x\]", b"").expect("writes");
    });

    assert!(
        head.starts_with("PUT /api/v4/write_table"),
        "the write was not sent:\n{head}"
    );
}

#[test]
fn a_read_keeps_passing_a_string_spelled_path_through() {
    // The cluster reads a range written in the string correctly. Thus a read
    // path goes as a string with no attributes, and the client does not parse
    // or change it.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.read_table("//tmp/t[#0:#2]");
    });

    assert!(
        parameters(&head).contains(r#"path="//tmp/t[#0:#2]""#),
        "the string-spelled path was rewritten:\n{head}"
    );
}

#[test]
fn a_read_refuses_a_selection_spelled_twice() {
    // A string that has `[…]` and also a typed range. The cluster keeps the
    // attribute and discards the range of the string with a 200 and no message.
    //
    // Each reader makes its parameters independently, so each must refuse.
    // Nothing answers at this address, so an attempt to send gives a Transport
    // error, not Config.
    let client = Client::new(&nowhere()).with_retries(RetryPolicy::none());
    let doubled = || TablePath::new("//tmp/t[#0:#2]").range(0..2);

    let refusals: Vec<(&str, ClientError)> = vec![
        (
            "read_table",
            client.read_table(doubled()).expect_err("refused"),
        ),
        (
            "read_table_rows",
            client
                .read_table_rows::<std::collections::BTreeMap<String, i64>>(doubled())
                .expect_err("refused"),
        ),
        (
            "read_table_streaming",
            // `expect_err` must have a success value with `Debug`, and a
            // `TableReader` has none, so the code writes the success case in
            // full.
            match client.read_table_streaming(doubled()) {
                Ok(_) => panic!("read_table_streaming did not refuse a doubled selection"),
                Err(error) => error,
            },
        ),
        (
            "read_skiff_table",
            client
                .read_skiff_table(TablePath::new("//tmp/t[#0:#2]").range(0..2), &one_column())
                .expect_err("refused"),
        ),
    ];

    for (reader, error) in refusals {
        assert!(
            matches!(&error, ClientError::Config(_)),
            "{reader} did not refuse locally: {error}"
        );
    }
}

#[test]
fn a_read_refuses_a_range_asking_for_rows_no_table_has() {
    // The cluster answers a range that goes backward with 200 and no rows. It
    // clamps a negative `row_index` to 0 (docs/protocol-reference.md,
    // *Selecting columns and rows on a path*). The cluster reports no error for
    // the two cases, so the client refuses them.
    let client = Client::new(&nowhere()).with_retries(RetryPolicy::none());
    // From variables, because clippy rejects the literal `5..3`.
    let (from, to) = (5_i64, 3_i64);

    let refusals: Vec<(&str, ClientError)> = vec![
        (
            "rows(5..3)",
            client
                .read_table(TablePath::new("//tmp/t").range(from..to))
                .expect_err("refused"),
        ),
        (
            "rows(-5..2), which the cluster would have read as rows(0..2)",
            client
                .read_table(TablePath::new("//tmp/t").range(-5..2))
                .expect_err("refused"),
        ),
        (
            "keys(b..a), the same mistake in the other selector",
            client
                .read_table(
                    TablePath::new("//tmp/t").range(RowRange::keys(Key::from("b")..Key::from("a"))),
                )
                .expect_err("refused"),
        ),
    ];

    for (selection, error) in refusals {
        assert!(
            matches!(&error, ClientError::Config(_)),
            "{selection} did not refuse locally: {error}"
        );
    }
}

#[test]
fn a_read_sends_an_empty_column_selection() {
    // `<columns=[]>` answers one empty map for each row and operates together
    // with a range. It counts the rows of a range with no column bytes, which
    // `Client::row_count` (the `@row_count` of the full table) cannot do. Thus
    // the client sends it as an empty list.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.read_table(
            TablePath::new("//tmp/t")
                .columns(Vec::<String>::new())
                .range(0..2),
        );
    });

    assert!(
        parameters(&head).contains(
            r#"path=<columns=[];ranges=[{lower_limit={row_index=0};upper_limit={row_index=2}}]>"//tmp/t""#
        ),
        "the empty projection did not travel as an empty `columns` attribute:\n{head}"
    );
}

#[test]
fn an_abort_reason_cannot_break_out_of_its_header() {
    // The abort message is text of the caller in an HTTP header: a raw newline
    // ends the header and starts a forged header. The YSON encoder escapes it.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        client
            .abort_operation(
                "1-2-3-4",
                Some("he said \"stop\"\r\nX-Forged: yes\nand meant it"),
            )
            .expect("aborts");
    });

    let params = parameters(&head);
    assert!(
        params.contains(r#"abort_message="he said \"stop\"\r\nX-Forged: yes\nand meant it""#),
        "the reason was not escaped as YSON text:\n{head}"
    );
    assert!(
        !head.lines().any(|line| line.starts_with("X-Forged")),
        "the reason smuggled a header into the request:\n{head}"
    );
    // One `X-YT-Parameters` line holds the full parameter block.
    assert_eq!(
        head.lines()
            .filter(|line| line.to_lowercase().starts_with("x-yt-parameters:"))
            .count(),
        1,
        "{head}"
    );
}

#[test]
fn an_abort_carries_its_reason_and_no_mutation_id() {
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        client
            .abort_operation("1-2-3-4", Some("stopped by the test"))
            .expect("aborts");
    });

    let params = parameters(&head);
    assert!(head.starts_with("POST /api/v4/abort_operation"), "{head}");
    assert!(params.contains(r#"operation_id="1-2-3-4""#), "{params}");
    // The message tells the person who finds the aborted operation who stopped
    // it.
    assert!(
        params.contains(r#"abort_message="stopped by the test""#),
        "{params}"
    );
    // No mutation ID, although the command mutates. The mutation cache of the
    // master does not cover scheduler commands. The cluster answers a second
    // send with the same ID with `No such operation` (verified on a cluster).
    assert!(!params.contains("mutation_id"), "{params}");
    assert!(!params.contains("retry="), "{params}");
}

#[test]
fn an_abort_without_a_reason_sends_no_empty_message() {
    // An empty `abort_message` shows as an empty line below "aborted by user
    // request" in the error document of the operation.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        client.abort_operation("1-2-3-4", None).expect("aborts");
    });

    assert!(
        !parameters(&head).contains("abort_message"),
        "{}",
        parameters(&head)
    );
}

#[test]
fn every_request_asks_for_a_compressed_answer() {
    // `ureq` asks for compression because its `gzip` feature is on
    // (docs/protocol-reference.md, *Authentication and compression*). A cluster
    // answers with or without compression, and the answer without it is only
    // larger.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        assert_eq!(client.exists("//tmp").ok(), Some(true));
    });

    let lowercase = head.to_lowercase();
    assert!(
        lowercase.contains("accept-encoding: gzip"),
        "the request did not ask for compression:\n{head}"
    );
}

#[test]
fn the_parameters_travel_as_a_header_and_not_a_query_string() {
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.exists("//tmp/some/path");
    });

    assert!(
        head.starts_with("GET /api/v4/exists HTTP/1.1"),
        "the command is the path, with nothing appended:\n{head}"
    );
    // The body contains a data stream, and API v4 does not read parameters from
    // the query string.
    assert!(
        head.contains(r#"x-yt-parameters: {path="//tmp/some/path"}"#)
            || head.contains(r#"X-YT-Parameters: {path="//tmp/some/path"}"#),
        "parameters are not in the header the protocol names:\n{head}"
    );
    assert!(
        head.to_lowercase()
            .contains("x-yt-header-format: <format=text>yson"),
        "the header format must say how the other headers are encoded:\n{head}"
    );
}

#[test]
fn a_dynamic_write_sends_update_and_atomicity_only_when_set() {
    use ytsaurus_api::{Atomicity, DeleteOptions, InsertOptions, Row};

    let rows = [Row::new().with("key", 1_i64)];
    let write = |options: InsertOptions| {
        let rows = rows.clone();
        parameters(&capture(move |proxy| {
            let client = Client::new(proxy).with_retries(RetryPolicy::none());
            client
                .insert_rows_dynamic("//tmp/d", &rows, &options)
                .expect("writes");
        }))
    };
    let delete = |options: DeleteOptions| {
        let rows = rows.clone();
        parameters(&capture(move |proxy| {
            let client = Client::new(proxy).with_retries(RetryPolicy::none());
            client
                .delete_rows_dynamic("//tmp/d", &rows, &options)
                .expect("deletes");
        }))
    };

    let set = write(
        InsertOptions::default()
            .with_update(true)
            .with_atomicity(Atomicity::None),
    );
    assert!(set.contains("update=%true"), "{set}");
    assert!(set.contains("atomicity=none"), "{set}");

    let nulls = write(InsertOptions::default().with_update(false));
    assert!(nulls.contains("update=%false"), "{nulls}");
    assert!(!nulls.contains("atomicity"), "{nulls}");

    let unset = write(InsertOptions::default());
    assert!(!unset.contains("update"), "{unset}");
    assert!(!unset.contains("atomicity"), "{unset}");

    let set = delete(DeleteOptions::default().with_atomicity(Atomicity::None));
    assert!(set.contains("atomicity=none"), "{set}");
    assert!(!set.contains("update"), "{set}");

    let full = delete(DeleteOptions::default().with_atomicity(Atomicity::Full));
    assert!(full.contains("atomicity=full"), "{full}");

    let unset = delete(DeleteOptions::default());
    assert!(!unset.contains("atomicity"), "{unset}");
}

#[test]
fn a_select_sends_fail_on_incomplete_result_only_when_set() {
    use ytsaurus_api::SelectOptions;

    let select = |options: SelectOptions| {
        parameters(&capture(move |proxy| {
            let client = Client::new(proxy).with_retries(RetryPolicy::none());
            let _ = client.select_rows_dynamic("* from [//tmp/d]", &options);
        }))
    };

    let cut = select(
        SelectOptions::default()
            .with_output_row_limit(3)
            .with_fail_on_incomplete_result(false),
    );
    assert!(cut.contains("output_row_limit=3u"), "{cut}");
    assert!(cut.contains("fail_on_incomplete_result=%false"), "{cut}");

    let fail = select(SelectOptions::default().with_fail_on_incomplete_result(true));
    assert!(fail.contains("fail_on_incomplete_result=%true"), "{fail}");

    let unset = select(SelectOptions::default().with_output_row_limit(3));
    assert!(!unset.contains("fail_on_incomplete_result"), "{unset}");
}

#[test]
fn a_token_is_carried_as_an_oauth_authorization() {
    let head = capture(|proxy| {
        let client = Client::with_token(proxy, "secret-token").with_retries(RetryPolicy::none());
        let _ = client.exists("//tmp");
    });

    assert!(
        head.contains("authorization: OAuth secret-token")
            || head.contains("Authorization: OAuth secret-token"),
        "the token is not on the request:\n{head}"
    );
}

#[test]
fn an_unauthenticated_client_sends_no_authorization_at_all() {
    // Absent, not empty: a proxy does not do the same for the two.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.exists("//tmp");
    });

    assert!(
        !head.to_lowercase().contains("authorization:"),
        "an unauthenticated client sent an authorization header:\n{head}"
    );
}

#[test]
fn a_trace_context_travels_as_a_traceparent_header() {
    // The proxy puts its span in a trace that the W3C `traceparent` header
    // names. `TryParseTraceParent` reads that header and all three official
    // clients send it.
    let context = TraceContext::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .expect("a W3C traceparent");

    let head = capture(|proxy| {
        let client = Client::new(proxy)
            .with_retries(RetryPolicy::none())
            .with_trace_context(&context);

        // The value that a caller reads back and logs, so that the caller can
        // find the trace again.
        assert_eq!(
            client.traceparent(),
            Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        );

        let _ = client.exists("//tmp");
    });

    // The comparison of the value is case-sensitive: in the standard, the hex
    // must be lowercase.
    let value = header_value(&head, "traceparent");
    assert_eq!(
        value.as_deref(),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        "the trace context is not on the request as sent:\n{head}"
    );
}

#[test]
fn a_tracestate_travels_beside_the_traceparent() {
    // The standard tells a client to forward `tracestate` with no change
    // together with its `traceparent`. The proxy ignores it. The backend of the
    // caller uses it as a key.
    let context = TraceContext::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .expect("a W3C traceparent")
        .with_tracestate("vendora=t61rcWkgMzE,vendorb=x9");

    let head = capture(|proxy| {
        let client = Client::new(proxy)
            .with_retries(RetryPolicy::none())
            .with_trace_context(&context);

        assert_eq!(client.tracestate(), Some("vendora=t61rcWkgMzE,vendorb=x9"));

        let _ = client.exists("//tmp");
    });

    assert_eq!(
        header_value(&head, "tracestate").as_deref(),
        Some("vendora=t61rcWkgMzE,vendorb=x9"),
        "the tracestate was dropped on the way to the cluster:\n{head}"
    );
    assert_eq!(
        header_value(&head, "traceparent").as_deref(),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        "a tracestate must not displace the traceparent it belongs to:\n{head}"
    );
}

#[test]
fn a_traced_client_sends_no_tracestate_it_was_not_given() {
    // The client sends no `tracestate` unless the caller gave one.
    let context = TraceContext::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .expect("a W3C traceparent");

    let head = capture(|proxy| {
        let client = Client::new(proxy)
            .with_retries(RetryPolicy::none())
            .with_trace_context(&context);
        let _ = client.exists("//tmp");
    });

    assert!(
        !head.to_lowercase().contains("tracestate"),
        "a tracestate appeared from nowhere:\n{head}"
    );
}

#[test]
fn a_transaction_inherits_the_clients_trace() {
    // `with_trace_context` promises this. It is true because
    // `Transaction::start` clones the client and does not build it again from
    // parts.
    let context = TraceContext::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .expect("a W3C traceparent");

    let head = capture(|proxy| {
        let client = Client::new(proxy)
            .with_retries(RetryPolicy::none())
            .with_trace_context(&context);
        // The reply is not a transaction ID, so the start cannot decode it and
        // no ping thread continues after this.
        let _ = client.start_transaction();
    });

    assert!(
        head.starts_with("POST /api/v4/start_transaction"),
        "the captured request is not the transaction start:\n{head}"
    );
    assert_eq!(
        header_value(&head, "traceparent").as_deref(),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        "a transaction started from a traced client left the trace:\n{head}"
    );
}

#[test]
fn a_client_without_a_trace_context_sends_no_traceparent() {
    // Sampling has a cost for the cluster, so a client without a trace starts
    // no trace.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.exists("//tmp");
    });

    assert!(
        !head.to_lowercase().contains("traceparent"),
        "an untraced client sent a trace context:\n{head}"
    );
}

#[test]
fn the_hosts_lookup_carries_the_trace_like_a_command_does() {
    // `/hosts` is not a command and makes its own request. It has the trace
    // context and the token, as a command has.
    let context = TraceContext::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .expect("a W3C traceparent");

    let head = capture(|proxy| {
        let client = Client::with_token(proxy, "secret-token")
            .with_retries(RetryPolicy::none())
            .with_trace_context(&context);
        // The reply is not a host list, so the decoding gives an error.
        let _ = client.heavy_proxy();
    });

    assert!(
        head.starts_with("GET /hosts HTTP/1.1"),
        "the lookup is not the documented one:\n{head}"
    );
    assert_eq!(
        header_value(&head, "traceparent").as_deref(),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        "the hosts lookup dropped the trace context:\n{head}"
    );
    assert_eq!(
        header_value(&head, "authorization").as_deref(),
        Some("OAuth secret-token"),
        "the hosts lookup dropped the token:\n{head}"
    );
}

#[test]
fn a_raw_command_is_dressed_like_every_other_command() {
    // A raw command has the token, the header format, the parameters header and
    // the compression request, as each other command has.
    let head = capture(|proxy| {
        let client = Client::with_token(proxy, "secret-token").with_retries(RetryPolicy::none());
        let _ = client.raw_command(
            Method::Get,
            "get_supported_features",
            &yson_build::empty_map(),
            None,
        );
    });

    let lowercase = head.to_lowercase();
    assert!(
        head.starts_with("GET /api/v4/get_supported_features HTTP/1.1"),
        "the command name is the path, with nothing appended:\n{head}"
    );
    assert!(
        lowercase.contains("authorization: oauth secret-token"),
        "a raw command must carry the token:\n{head}"
    );
    assert!(
        lowercase.contains("x-yt-header-format: <format=text>yson")
            && lowercase.contains("x-yt-parameters: {}"),
        "a raw command must encode its parameters the way the protocol says:\n{head}"
    );
    assert!(
        lowercase.contains("accept-encoding: gzip"),
        "a raw command must ask for compression like the rest:\n{head}"
    );
}

/// A refusal that must occur before the socket opens.
#[test]
fn a_multi_table_skiff_write_is_refused_before_anything_is_sent() {
    // Nothing listens on this port, so a Config error proves that the client
    // examined the format before it used the transport.
    let client = Client::new("http://127.0.0.1:1").with_retries(RetryPolicy::none());
    let two_tables = SkiffFormat::new(vec![
        SkiffSchemaRef::Inline(SkiffSchema::tuple([SkiffSchema::named(
            "a",
            SkiffWireType::Uint64,
        )])),
        SkiffSchemaRef::Inline(SkiffSchema::tuple([SkiffSchema::named(
            "b",
            SkiffWireType::Uint64,
        )])),
    ])
    .expect("two named tuples are a valid format");

    let error = client
        .write_table_with_format(
            // Truncated: with the checks in the opposite sequence, this byte
            // gives a decode error that is not the true cause.
            TablePath::from("//tmp/out"),
            b"\x00",
            &DataFormat::skiff(two_tables),
        )
        .expect_err("direct table I/O takes exactly one table schema");

    assert!(matches!(error, ClientError::Config(_)), "{error:?}");
    assert!(
        error.to_string().contains("exactly one table schema"),
        "{error}"
    );
}

// ------------------------------------------------- the operation lifecycle

#[test]
fn a_suspend_says_what_to_do_with_the_running_jobs() {
    // The client always sends `abort_running_jobs`, for the two values. One
    // value lets started jobs complete, and the other discards their work.
    for abort_running_jobs in [false, true] {
        let head = capture(|proxy| {
            let client = Client::new(proxy).with_retries(RetryPolicy::none());
            client
                .suspend_operation("1-2-3-4", abort_running_jobs)
                .expect("suspends");
        });

        let params = parameters(&head);
        assert!(head.starts_with("POST /api/v4/suspend_operation"), "{head}");
        assert!(params.contains(r#"operation_id="1-2-3-4""#), "{params}");
        assert!(
            params.contains(&format!("abort_running_jobs=%{abort_running_jobs}")),
            "{params}"
        );
    }
}

#[test]
fn the_scheduler_commands_carry_no_mutation_id() {
    // The mutation cache of the master does not cover scheduler commands: the
    // cluster answers a second send with the same ID with `No such operation`.
    // The client tries a suspend again because the suspend is idempotent: the
    // cluster accepts a second suspend.
    let heads = [
        (
            "suspend_operation",
            capture(|proxy| {
                let client = Client::new(proxy).with_retries(RetryPolicy::none());
                client
                    .suspend_operation("1-2-3-4", false)
                    .expect("suspends");
            }),
        ),
        (
            "resume_operation",
            capture(|proxy| {
                let client = Client::new(proxy).with_retries(RetryPolicy::none());
                client.resume_operation("1-2-3-4").expect("resumes");
            }),
        ),
        (
            "complete_operation",
            capture(|proxy| {
                let client = Client::new(proxy).with_retries(RetryPolicy::none());
                client.complete_operation("1-2-3-4").expect("completes");
            }),
        ),
    ];

    for (command, head) in heads {
        let params = parameters(&head);
        assert!(
            head.starts_with(&format!("POST /api/v4/{command}")),
            "a mutating command is a POST: {head}"
        );
        assert!(!params.contains("mutation_id"), "{command}: {params}");
        assert!(!params.contains("retry="), "{command}: {params}");
    }
}

#[test]
fn updated_parameters_travel_in_the_header_and_not_in_the_body() {
    // The command reference calls the input "structured", but the registry that
    // the proxy uses has `null`: the parameters go in `X-YT-Parameters`.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        client
            .update_operation_parameters(
                "1-2-3-4",
                &OperationParameters::new()
                    .with_pool("fast")
                    .with_weight(2.5),
            )
            .expect("updates");
    });

    let params = parameters(&head);
    assert!(
        head.starts_with("POST /api/v4/update_operation_parameters"),
        "{head}"
    );
    assert!(params.contains(r#"operation_id="1-2-3-4""#), "{params}");
    assert!(
        params.contains("parameters={pool=fast;weight=2.5}"),
        "the parameters are one nested dict, and the weight is a double: {params}"
    );
    assert!(
        !head.to_lowercase().contains("content-length: ")
            || head.to_lowercase().contains("content-length: 0"),
        "the command takes no body:\n{head}"
    );
}

#[test]
fn an_update_that_changes_nothing_is_refused_before_it_is_sent() {
    // A cluster answers an empty update with 200 and does nothing. Nothing
    // listens on this port, so a Config error proves that the client did the
    // check first.
    let client = Client::new("http://127.0.0.1:1").with_retries(RetryPolicy::none());
    let error = client
        .update_operation_parameters("1-2-3-4", &OperationParameters::new())
        .expect_err("an empty update is not a request worth sending");

    assert!(matches!(error, ClientError::Config(_)), "{error:?}");
}

#[test]
fn an_alias_lookup_asks_for_runtime_information() {
    // Without `include_runtime` the cluster refuses: "Operation alias cannot
    // be resolved without using runtime information".
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.get_operation_by_alias("*nightly", &["state"]);
    });

    let params = parameters(&head);
    assert!(head.starts_with("GET /api/v4/get_operation"), "{head}");
    assert!(params.contains(r#"operation_alias="*nightly""#), "{params}");
    assert!(params.contains("include_runtime=%true"), "{params}");
    assert!(params.contains("attributes=[state]"), "{params}");
    assert!(
        !params.contains("operation_id"),
        "an alias lookup names no id: {params}"
    );
}

#[test]
fn the_whole_operation_document_is_asked_for_by_naming_no_attributes() {
    // `attributes=[]` asks for no attributes and gets `{}`. A request without
    // it asks for all attributes, so the client does not send an empty slice.
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.get_operation("1-2-3-4", &[]);
    });

    let params = parameters(&head);
    assert_eq!(params, r#"{operation_id="1-2-3-4"}"#);
}

#[test]
fn a_filtered_listing_sends_its_filter_and_nothing_else() {
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        let _ = client.list_operations(
            &OperationFilter::new()
                .with_user("robot-loader")
                .with_state("running")
                .with_limit(20),
        );
    });

    assert!(head.starts_with("GET /api/v4/list_operations"), "{head}");
    assert_eq!(
        parameters(&head),
        "{limit=20;state=running;user=robot-loader}"
    );
}

#[test]
fn a_job_is_asked_for_by_operation_and_job() {
    let head = capture(|proxy| {
        let client = Client::new(proxy).with_retries(RetryPolicy::none());
        // The answer of the stub names no job. The test examines only the
        // request.
        let _ = client.get_job("1-2-3-4", "5-6-7-8");
    });

    assert!(head.starts_with("GET /api/v4/get_job "), "{head}");
    assert_eq!(
        parameters(&head),
        r#"{job_id="5-6-7-8";operation_id="1-2-3-4"}"#
    );
}

// ---------------------------------------------- where a command goes, and why
//
// A cluster answers a heavy command the same for each proxy that gets it. Thus
// only a record of which listener got the request shows the routing.

/// A substitute proxy that continues to serve and keeps a record of the
/// requests.
///
/// [`capture`] serves one request. This proxy stays in operation and records
/// each request, because routing is about the address that each request went
/// to.
struct Proxy {
    address: std::net::SocketAddr,
    seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

/// What a substitute proxy does with `GET /hosts`.
#[derive(Clone)]
enum Hosts {
    /// Answers 200 with this JSON body.
    List(String),
    /// Answers 404: a cluster with no such endpoint.
    Absent,
    /// Answers a "not now" status, as a proxy that starts again does.
    Status(u16),
    /// Accepts the request and does not answer it.
    Hang,
    /// Answers this body after the delay: a cluster slower than the budget.
    Slow(std::time::Duration, String),
    /// Answers each request with the next `(status, body)`, and uses the last
    /// one again after that. This is a `/hosts` with an answer that changes
    /// with time, for the refresh tests.
    Sequence(Vec<(u16, String)>),
}

/// What a substitute proxy does with a heavy command.
///
/// `Any` serves all commands, as an installation with one node does. The
/// control proxy of an actual cluster refuses a heavy request, and `Control`
/// also refuses it. Thus a client that stopped routing gets an error.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    /// Serves each command, heavy or light.
    Any,
    /// Refuses a heavy command as the control proxy of an actual cluster does.
    Control,
}

/// The commands that a control proxy does not serve. They are the modeled
/// commands that are `isHeavy` in `REGISTER_ALL` and `REGISTER` in
/// `driver.cpp`.
const HEAVY_COMMANDS: &[&str] = &[
    "write_table",
    "write_file",
    "read_table",
    "read_file",
    "get_job_input",
    "get_job_stderr",
    "lookup_rows",
    "select_rows",
    "insert_rows",
    "delete_rows",
];

impl Proxy {
    /// A proxy that answers `/hosts` with `hosts`, or 404 for `None`.
    fn new(hosts: Option<String>) -> Self {
        Self::answering(hosts.map_or(Hosts::Absent, Hosts::List), 200)
    }

    /// A proxy that answers `/hosts` as `hosts` tells it and commands with
    /// `commands`.
    fn answering(hosts: Hosts, commands: u16) -> Self {
        Self::in_role(hosts, commands, Role::Any)
    }

    /// A control proxy: it names heavy proxies and does none of their work
    /// itself.
    fn control(hosts: String) -> Self {
        Self::in_role(Hosts::List(hosts), 200, Role::Control)
    }

    fn in_role(hosts: Hosts, commands: u16, role: Role) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("binds");
        let address = listener.local_addr().expect("has an address");
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));

        let served = std::sync::Arc::clone(&seen);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let hosts = hosts.clone();
                let seen = std::sync::Arc::clone(&served);
                // One thread for each connection. A client can open a second
                // connection while the first is in the pool. With a server that
                // answers connections one after the other, the result is a
                // deadlock.
                std::thread::spawn(move || serve(stream, hosts, commands, role, seen));
            }
        });

        Self { address, seen }
    }

    /// The address for the configuration of a client.
    fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// The address as `/hosts` names one: a host and a port only, with no
    /// scheme.
    fn host(&self) -> String {
        self.address.to_string()
    }

    /// The request line of each request that the proxy served.
    fn requests(&self) -> Vec<String> {
        self.seen
            .lock()
            .expect("nothing panicked holding it")
            .iter()
            .map(|head| head.lines().next().unwrap_or_default().to_owned())
            .collect()
    }

    /// Each request that the proxy served, with its headers.
    fn heads(&self) -> Vec<String> {
        self.seen
            .lock()
            .expect("nothing panicked holding it")
            .clone()
    }
}

/// Answers requests on one connection until the client closes it.
fn serve(
    mut stream: std::net::TcpStream,
    hosts: Hosts,
    commands: u16,
    role: Role,
    seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
) {
    let mut reader = BufReader::new(stream.try_clone().expect("clones"));
    // For `Hosts::Hang`: the proxy holds the socket open and does not answer. A
    // dropped socket is a connection reset and not a hang.
    let mut hung = Vec::new();

    loop {
        let mut head = String::new();
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) => return,
                Ok(_) if line == "\r\n" => break,
                Ok(_) => head.push_str(&line),
                Err(_) => return,
            }
        }
        if head.is_empty() {
            return;
        }

        // The body first, as in `capture`.
        if let Some(length) = content_length(&head) {
            let mut body = vec![0_u8; length];
            if reader.read_exact(&mut body).is_err() {
                return;
            }
        } else if head.to_lowercase().contains("transfer-encoding: chunked") {
            drain_chunked(&mut reader);
        }

        let asked_where_to_go = head.starts_with("GET /hosts ");
        let heavy = HEAVY_COMMANDS
            .iter()
            .any(|command| head.contains(&format!("/api/v4/{command} ")));
        let asked_so_far = {
            let mut seen = seen.lock().expect("nothing panicked holding it");
            seen.push(head);
            seen.iter()
                .filter(|head| head.starts_with("GET /hosts "))
                .count()
        };

        let answer = if asked_where_to_go {
            match &hosts {
                Hosts::List(list) => reply(200, list.as_bytes()),
                Hosts::Absent => reply(404, b""),
                Hosts::Status(status) => reply(*status, b""),
                Hosts::Hang => {
                    hung.push(stream.try_clone().expect("clones"));
                    continue;
                }
                Hosts::Slow(delay, list) => {
                    std::thread::sleep(*delay);
                    reply(200, list.as_bytes())
                }
                Hosts::Sequence(answers) => {
                    let (status, body) = &answers[(asked_so_far - 1).min(answers.len() - 1)];
                    reply(*status, body.as_bytes())
                }
            }
        } else if role == Role::Control && heavy {
            refusal()
        } else {
            reply(commands, br#"{"value"=%true}"#)
        };

        if stream.write_all(&answer).is_err() {
            return;
        }
        stream.flush().ok();
    }
}

/// A response that contains `body`, on a connection that stays open.
fn reply(status: u16, body: &[u8]) -> Vec<u8> {
    let mut reply = format!(
        "HTTP/1.1 {status} .\r\nContent-Length: {}\r\nContent-Type: application/x-yt-yson-text\r\n\r\n",
        body.len()
    )
    .into_bytes();
    reply.extend_from_slice(body);
    reply
}

/// The answer of a control proxy to a heavy request with input data.
///
/// The shape is that of the cluster, from `TContext::TryRedirectHeavyRequests`:
/// 503 with `Retry-After` and the cause in `X-YT-Error`, which the client
/// reports.
fn refusal() -> Vec<u8> {
    let error =
        r#"{"code":1,"message":"Control proxy may not serve heavy requests with input data"}"#;
    format!("HTTP/1.1 503 .\r\nContent-Length: 0\r\nRetry-After: 60\r\nX-YT-Error: {error}\r\n\r\n")
        .into_bytes()
}

/// An address on which nothing listens, for a proxy that is gone.
///
/// The OS must refuse a connection to it immediately, and no other stub in the
/// suite can bind to it. A bind of `127.0.0.1:0` and then a drop of the
/// listener breaks the second rule. In a suite that binds thousands of sockets,
/// the OS gives the released port to the `TcpListener::bind` of a different
/// test.
///
/// The OS cannot give a privileged port by that method: `bind("127.0.0.1:0")`
/// gets ports only from the ephemeral range (32768+ on Linux, 49152+ on macOS).
/// The function makes sure of the refusal, so it does not use a port on which a
/// process of the machine listens.
fn nowhere() -> String {
    for port in 1u16..=16 {
        let address = format!("127.0.0.1:{port}");
        let socket = address.parse().expect("a valid loopback address");
        match TcpStream::connect_timeout(&socket, std::time::Duration::from_millis(200)) {
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionRefused => return address,
            // A listener answered, or the connect timed out: the loop tries the
            // next port.
            _ => continue,
        }
    }
    panic!("no reserved loopback port refused a connection; cannot address nowhere");
}

/// A client that does discovery, although it connects to a listener on
/// loopback.
///
/// Discovery is off by default for a loopback address, and each listener in
/// this file is on loopback. Thus the tests about discovery set it to on
/// explicitly.
fn discovering(proxy: &Proxy) -> Client {
    Client::new(&proxy.url())
        .with_retries(RetryPolicy::none())
        .with_proxy_discovery(true)
}

#[test]
fn a_heavy_command_goes_to_the_proxy_the_cluster_names() {
    // A heavy command goes to the proxy that `/hosts` names, not to the
    // configured address (`YT_PROXY`). With different roles for the proxies,
    // the configured address is a control proxy that refuses the command.
    let heavy = Proxy::new(None);
    let control = Proxy::new(Some(format!(r#"["{}"]"#, heavy.host())));

    Client::with_token(&control.url(), "secret-token")
        .with_retries(RetryPolicy::none())
        .with_proxy_discovery(true)
        .write_table("//tmp/t", b"")
        .expect("writes");

    assert_eq!(
        control.requests(),
        ["GET /hosts HTTP/1.1"],
        "the configured address served the upload itself"
    );
    assert_eq!(heavy.requests(), ["PUT /api/v4/write_table HTTP/1.1"]);

    // It arrives with its token and parameters.
    let head = &heavy.heads()[0];
    assert_eq!(
        header_value(head, "authorization").as_deref(),
        Some("OAuth secret-token"),
        "the upload reached the heavy proxy without its token:\n{head}"
    );
    assert!(
        parameters(head).contains(r#"path="//tmp/t""#),
        "the upload lost its parameters on the way:\n{head}"
    );
}

/// One table with one named column, which is sufficient to make a correctly
/// formed Skiff call.
fn one_column() -> SkiffFormat {
    SkiffFormat::new(vec![SkiffSchemaRef::Inline(SkiffSchema::tuple([
        SkiffSchema::named("n", SkiffWireType::Int64),
    ]))])
    .expect("one named tuple is a valid format")
}

#[test]
fn every_heavy_shape_goes_there_and_the_cluster_is_asked_once() {
    // Each route through the transport (`call`, `upload`, `open`): tables,
    // files and Skiff in the two directions, the stderr of a job, and the four
    // dynamic-table commands. One lookup serves them all, because the client
    // keeps the answer for the refresh interval, one minute by default.
    // `a_stale_answer_is_refreshed_by_the_next_heavy_command_and_a_fresh_one_is_not`
    // is the test of the default.
    //
    // The pool has one host, so the random selection keeps the sequence of the
    // calls. The reads give an error on the answer after a 200, which removes
    // no host.
    //
    // Each call site is one `Repeatable::Heavy` away from the control proxy.
    // `write_file` does each worker upload.
    let heavy = Proxy::new(None);
    let control = Proxy::new(Some(format!(r#"["{}"]"#, heavy.host())));
    let client = discovering(&control);
    let skiff = one_column();

    client.write_table("//tmp/t", b"").expect("buffered write");
    client
        .write_table_rows(
            "//tmp/t",
            [std::collections::BTreeMap::from([("n", 1_i64)])],
        )
        .expect("streamed write");
    client.write_file("//tmp/f", b"x").expect("file write");
    client
        .write_skiff_table("//tmp/t", b"", &skiff)
        .expect("skiff write");
    // The answer of the stub is not a table: these calls give an error after
    // the request.
    let _ = client.read_table("//tmp/t");
    let _ = client.read_table_streaming("//tmp/t");
    let _ = client.read_skiff_table("//tmp/t", &skiff);
    let _ = client.read_file("//tmp/f");
    let _ = client.read_file_streaming("//tmp/f");
    let _ = client.get_job_stderr("1-2-3-4", "5-6-7-8");
    let key = [ytsaurus_api::Row::new().with("k", 1_i64)];
    let _ = client.lookup_rows_dynamic("//tmp/d", &key, &Default::default());
    let _ = client.select_rows_dynamic("* from [//tmp/d]", &Default::default());
    let _ = client.insert_rows_dynamic("//tmp/d", &key, &Default::default());
    let _ = client.delete_rows_dynamic("//tmp/d", &key, &Default::default());

    // The `get` is the size check of the buffered `read_file`. It is a light
    // command, so it stays on the configured address.
    assert_eq!(
        control.requests(),
        ["GET /hosts HTTP/1.1", "GET /api/v4/get HTTP/1.1"],
        "a heavy command was served by the control proxy"
    );
    assert_eq!(
        heavy.requests(),
        [
            "PUT /api/v4/write_table HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
            "PUT /api/v4/write_file HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
            "GET /api/v4/read_table HTTP/1.1",
            "GET /api/v4/read_table HTTP/1.1",
            "GET /api/v4/read_table HTTP/1.1",
            "GET /api/v4/read_file HTTP/1.1",
            "GET /api/v4/read_file HTTP/1.1",
            "GET /api/v4/get_job_stderr HTTP/1.1",
            "PUT /api/v4/lookup_rows HTTP/1.1",
            "GET /api/v4/select_rows HTTP/1.1",
            "PUT /api/v4/insert_rows HTTP/1.1",
            "PUT /api/v4/delete_rows HTTP/1.1",
        ]
    );
}

#[test]
fn a_light_command_stays_where_the_client_was_pointed() {
    // Cypress, scheduler and master commands are the work of the control proxy,
    // and no `/hosts` lookup comes before them.
    let heavy = Proxy::new(None);
    let control = Proxy::new(Some(format!(r#"["{}"]"#, heavy.host())));
    let client = discovering(&control);

    let _ = client.exists("//tmp");
    let _ = client.create("table", "//tmp/t");
    let _ = client.abort_operation("1-2-3-4", None);

    assert_eq!(
        control.requests(),
        [
            "GET /api/v4/exists HTTP/1.1",
            "POST /api/v4/create HTTP/1.1",
            "POST /api/v4/abort_operation HTTP/1.1",
        ]
    );
    assert!(
        heavy.requests().is_empty(),
        "a light command was routed away: {:?}",
        heavy.requests()
    );
}

#[test]
fn a_cluster_that_names_no_heavy_proxy_keeps_serving_the_uploads_itself() {
    // An installation with one node, or one without different roles: the client
    // keeps the empty answer, and the configured address serves the uploads.
    let control = Proxy::new(Some("[]".to_owned()));
    let client = discovering(&control);

    client.write_table("//tmp/t", b"").expect("writes");
    client.write_file("//tmp/f", b"x").expect("writes");

    assert_eq!(
        control.requests(),
        [
            "GET /hosts HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
            "PUT /api/v4/write_file HTTP/1.1",
        ]
    );
}

#[test]
fn a_cluster_with_no_hosts_endpoint_is_not_asked_before_every_upload() {
    // A 404 is deterministic, so the client does not ask again before each
    // upload. The rule of the retry policy decides about an error that is
    // possibly temporary.
    let control = Proxy::new(None);
    let client = discovering(&control);

    client.write_table("//tmp/t", b"").expect("writes");
    client.write_table("//tmp/t", b"").expect("writes");

    assert_eq!(
        control.requests(),
        [
            "GET /hosts HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
        ]
    );
}

#[test]
fn a_heavy_proxy_that_cannot_be_reached_gives_the_configured_address_back() {
    // A container with one node at `172.17.0.2` is not local, so discovery
    // runs. `/hosts` names a host internal to the container, to which no
    // external process can connect. The first upload gives an error and the
    // client does not send it again (heavy commands get no retry). The client
    // removes the dead host, and subsequent uploads go to the configured
    // address without a new lookup.
    let dead = nowhere();
    let control = Proxy::new(Some(format!(r#"["{dead}"]"#)));
    let client = discovering(&control);

    let first = client.write_table("//tmp/t", b"");
    let second = client.write_table("//tmp/t", b"");

    assert!(first.is_err(), "nothing was listening on {dead}");
    assert!(
        second.is_ok(),
        "the second upload was sent to the dead host too: {second:?}"
    );
    assert_eq!(
        control.requests(),
        ["GET /hosts HTTP/1.1", "PUT /api/v4/write_table HTTP/1.1"],
        "the client kept resolving an address it could not reach"
    );
}

#[test]
fn a_failure_at_a_discovered_proxy_says_which_one() {
    // A discovered address is not in the code of the caller, so the error names
    // it: `write_table at <host>:`.
    let dead = nowhere();
    let control = Proxy::new(Some(format!(r#"["{dead}"]"#)));

    let error = discovering(&control)
        .write_table("//tmp/t", b"")
        .expect_err("nothing was listening");

    assert!(
        error
            .to_string()
            .starts_with(&format!("write_table at {dead}:")),
        "the failure did not name the proxy it went to: {error}"
    );
}

#[test]
fn a_failure_at_the_configured_address_is_not_dressed_up_as_a_routed_one() {
    // The error does not name a failure at the configured address as a routed
    // failure. The two uploads get the same 503. Only the first went to an
    // address that the client selected.
    let heavy = Proxy::answering(Hosts::Absent, 503);
    let control = Proxy::answering(Hosts::List(format!(r#"["{}"]"#, heavy.host())), 503);
    let client = discovering(&control);

    let chosen = client.write_table("//tmp/t", b"").expect_err("503");
    let given = client.write_table("//tmp/t", b"").expect_err("503");

    assert!(
        chosen
            .to_string()
            .starts_with(&format!("write_table at {}:", heavy.host())),
        "{chosen}"
    );
    assert!(
        given.to_string().starts_with("write_table:"),
        "a failure at the address the caller gave was reported as a routed one: {given}"
    );
}

#[test]
fn a_settled_lookup_survives_a_failed_upload() {
    // A 404 from `/hosts` settles that the cluster serves its own heavy
    // commands, and a 503 at that address tells nothing about the lookup.
    //
    // The retry window is zero: with the default of ten seconds, a forgotten
    // answer and a settled answer look the same for the full test.
    let control = Proxy::answering(Hosts::Absent, 503);
    let client = discovering(&control).with_hosts_retry_after(std::time::Duration::ZERO);

    assert!(client.write_table("//tmp/t", b"").is_err());
    assert!(client.write_table("//tmp/t", b"").is_err());

    assert_eq!(
        control.requests(),
        [
            "GET /hosts HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
        ],
        "a settled lookup was restarted by a failure that had nothing to do with it"
    );
}

#[test]
fn a_lookup_that_did_not_settle_is_asked_again_and_a_settled_one_is_not() {
    // `Configured` and `FellBack` are different only after the retry window, so
    // the window is zero in this test. 404 is deterministic and settles the
    // question. 503 tells only "not now".
    let settled = Proxy::answering(Hosts::Absent, 200);
    let client = discovering(&settled).with_hosts_retry_after(std::time::Duration::ZERO);

    client.write_table("//tmp/t", b"").expect("writes");
    client.write_table("//tmp/t", b"").expect("writes");

    assert_eq!(
        settled.requests(),
        [
            "GET /hosts HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
        ],
        "a settled answer was asked about again"
    );

    // An answer that the client declined in full is also settled: the names and
    // the domain rule are the same the next time.
    let refused = Proxy::new(Some(r#"["n0132-sas.somewhere-else.net"]"#.to_owned()));
    let client = discovering(&refused).with_hosts_retry_after(std::time::Duration::ZERO);

    client.write_table("//tmp/t", b"").expect("writes");
    client.write_table("//tmp/t", b"").expect("writes");

    assert_eq!(
        refused.requests(),
        [
            "GET /hosts HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
        ],
        "an answer that was declined in full was asked for again"
    );

    let unsettled = Proxy::answering(Hosts::Status(503), 200);
    let client = discovering(&unsettled).with_hosts_retry_after(std::time::Duration::ZERO);

    client.write_table("//tmp/t", b"").expect("writes");
    client.write_table("//tmp/t", b"").expect("writes");

    assert_eq!(
        unsettled.requests(),
        [
            "GET /hosts HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
            "GET /hosts HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
        ],
        "a lookup that failed for a reason that might pass was never repeated"
    );
}

#[test]
fn the_control_proxy_in_these_tests_refuses_a_heavy_command_as_a_real_one_does() {
    // The routing tests below use this fact. A stub that serves each upload
    // cannot show the difference between a client that routed and one that did
    // not.
    let control = Proxy::control("[]".to_owned());

    let error = Client::new(&control.url())
        .with_retries(RetryPolicy::none())
        .write_table("//tmp/t", b"")
        .expect_err("a control proxy refuses a heavy request with input data");

    assert!(
        error
            .to_string()
            .contains("Control proxy may not serve heavy requests with input data"),
        "{error}"
    );
    // And the refusal names the switch that is necessary to route the command.
    assert!(
        error.to_string().contains("with_proxy_discovery"),
        "the refusal says nothing about the routing that would have avoided it: {error}"
    );
}

#[test]
fn a_proxy_that_stumbles_is_dropped_from_the_pool_not_for_the_control_proxy() {
    // The client removes from the pool a heavy proxy that answers with one
    // temporary 503 status. The client does not use the configured address as a
    // fallback. With different roles, that address is a balancer in front of
    // control proxies that refuse heavy commands.
    //
    // The selection is random, so the bad host costs one command only. Writes
    // go to the good proxy until one write goes to the bad proxy and the client
    // removes that proxy. The bound is 64 tries, which a fair selection does
    // not miss by chance.
    let bad = Proxy::answering(Hosts::Absent, 503);
    let good = Proxy::new(None);
    let control = Proxy::control(format!(r#"["{}", "{}"]"#, bad.host(), good.host()));
    let client = discovering(&control);

    let mut failures = 0;
    for _ in 0..64 {
        if client.write_table("//tmp/t", b"").is_err() {
            failures += 1;
            break;
        }
    }
    assert_eq!(failures, 1, "the bad host was never picked in 64 writes");

    for _ in 0..8 {
        client
            .write_table("//tmp/t", b"")
            .expect("a write after the drop still reached the dropped host");
    }

    assert_eq!(
        control.requests(),
        ["GET /hosts HTTP/1.1"],
        "an upload went back to the control proxy, which is what refuses one"
    );
    assert_eq!(
        bad.requests(),
        ["PUT /api/v4/write_table HTTP/1.1"],
        "the host that failed was not dropped after its first failure"
    );
}

#[test]
fn heavy_commands_spread_across_the_pool_rather_than_piling_onto_the_first() {
    // A client that always uses `[0]` of the `/hosts` list, which is in load
    // sequence, does not balance again. Thus each command selects at random, as
    // the two official clients do.
    //
    // In 64 commands and three hosts, a fair selection misses a host with
    // probability 3·(2/3)^64 ≈ 1.6e-11. With a selection that is fixed to a
    // subset, the test fails.
    let (a, b, c) = (Proxy::new(None), Proxy::new(None), Proxy::new(None));
    let control = Proxy::control(format!(
        r#"["{}", "{}", "{}"]"#,
        a.host(),
        b.host(),
        c.host()
    ));
    let client = discovering(&control);

    std::thread::scope(|scope| {
        for _ in 0..64 {
            scope.spawn(|| client.write_table("//tmp/t", b"").expect("writes"));
        }
    });

    assert_eq!(
        control.requests(),
        ["GET /hosts HTTP/1.1"],
        "a fresh answer was re-asked, or an upload went to the control proxy"
    );
    for (name, proxy) in [("first", &a), ("second", &b), ("third", &c)] {
        assert!(
            !proxy.requests().is_empty(),
            "64 uploads over a pool of three never once landed on the {name} host"
        );
    }
}

#[test]
fn a_stale_answer_is_refreshed_by_the_next_heavy_command_and_a_fresh_one_is_not() {
    // The documentation says "re-query the /hosts list every minute or every
    // few queries". The refresh is lazy, as in the C++ SDK: the heavy command
    // that finds a stale answer asks first, and no background thread asks.
    //
    // With an interval of zero, each answer is stale, so the second write asks
    // again. With an interval of one hour, it does not.
    // `every_heavy_shape_goes_there_and_the_cluster_is_asked_once` is the test
    // of the default interval.
    let heavy = Proxy::new(None);
    let stale = Proxy::new(Some(format!(r#"["{}"]"#, heavy.host())));
    let client = discovering(&stale).with_host_list_refresh_interval(std::time::Duration::ZERO);

    client.write_table("//tmp/t", b"").expect("writes");
    client.write_table("//tmp/t", b"").expect("writes");

    assert_eq!(
        stale.requests(),
        ["GET /hosts HTTP/1.1", "GET /hosts HTTP/1.1"],
        "a stale answer was not refreshed before the next heavy command"
    );
    assert_eq!(heavy.requests().len(), 2);

    let heavy = Proxy::new(None);
    let fresh = Proxy::new(Some(format!(r#"["{}"]"#, heavy.host())));
    let client =
        discovering(&fresh).with_host_list_refresh_interval(std::time::Duration::from_secs(3600));

    client.write_table("//tmp/t", b"").expect("writes");
    client.write_table("//tmp/t", b"").expect("writes");

    assert_eq!(
        fresh.requests(),
        ["GET /hosts HTTP/1.1"],
        "an answer well inside its interval was asked about again"
    );
    assert_eq!(heavy.requests().len(), 2);
}

/// An interval that is sufficiently long to act in and sufficiently short to
/// sleep through (each sleep adds ~0.4 s). Zero cannot show the difference
/// between "delayed for one more interval" and "tried again before the next
/// upload".
const TEST_INTERVAL: std::time::Duration = std::time::Duration::from_millis(300);

/// Sleeps for more than `TEST_INTERVAL`, with a margin.
fn outlive_the_interval() {
    std::thread::sleep(TEST_INTERVAL + std::time::Duration::from_millis(100));
}

#[test]
fn a_refresh_that_fails_keeps_the_pool_and_waits_out_another_interval() {
    // After a refresh that gives an error (a coordinator that starts again),
    // the client keeps the pool. The next try waits a full interval, not the
    // short retry window: nothing waits for the answer, and a retry before that
    // stalls heavy traffic. With a retry window of zero, a refresh that uses
    // the incorrect clock asks before the third write.
    let heavy = Proxy::new(None);
    let flaky = Proxy::answering(
        Hosts::Sequence(vec![
            (200, format!(r#"["{}"]"#, heavy.host())),
            (503, String::new()),
        ]),
        200,
    );
    let client = discovering(&flaky)
        .with_host_list_refresh_interval(TEST_INTERVAL)
        .with_hosts_retry_after(std::time::Duration::ZERO);

    client.write_table("//tmp/t", b"").expect("writes");
    outlive_the_interval();
    client
        .write_table("//tmp/t", b"")
        .expect("a failed refresh dropped the pool");
    client
        .write_table("//tmp/t", b"")
        .expect("a failed refresh dropped the pool");

    assert_eq!(
        flaky.requests(),
        ["GET /hosts HTTP/1.1", "GET /hosts HTTP/1.1"],
        "a refresh that failed was retried in front of the very next upload"
    );
    assert_eq!(
        heavy.requests().len(),
        3,
        "an upload left the pool while the refresh was the only thing failing"
    );
}

#[test]
fn a_refresh_adopts_the_answer_it_fetched() {
    // A new answer replaces the pool: the cluster names one host, then a
    // different host, and the traffic moves. This also restores removed hosts.
    let (first, second) = (Proxy::new(None), Proxy::new(None));
    let moving = Proxy::answering(
        Hosts::Sequence(vec![
            (200, format!(r#"["{}"]"#, first.host())),
            (200, format!(r#"["{}"]"#, second.host())),
        ]),
        200,
    );
    let client = discovering(&moving).with_host_list_refresh_interval(std::time::Duration::ZERO);

    client.write_table("//tmp/t", b"").expect("writes");
    client.write_table("//tmp/t", b"").expect("writes");

    assert_eq!(
        first.requests(),
        ["PUT /api/v4/write_table HTTP/1.1"],
        "the first answer went unused, or was never given up"
    );
    assert_eq!(
        second.requests(),
        ["PUT /api/v4/write_table HTTP/1.1"],
        "the refreshed answer was fetched and thrown away"
    );
}

#[test]
fn a_dropped_host_is_restored_by_the_next_refresh() {
    // Without a ban list, a host that is always bad (a certificate issued
    // incorrectly) costs one failed command for each interval. A host that
    // drained comes back when the cluster lists it again. A second failure
    // after the interval shows that the refresh restored the host.
    let bad = Proxy::answering(Hosts::Absent, 503);
    let good = Proxy::new(None);
    let control = Proxy::control(format!(r#"["{}", "{}"]"#, bad.host(), good.host()));
    let client = discovering(&control).with_host_list_refresh_interval(TEST_INTERVAL);

    let mut failures = 0;
    for _ in 0..64 {
        if client.write_table("//tmp/t", b"").is_err() {
            failures += 1;
            break;
        }
    }
    assert_eq!(failures, 1, "the bad host was never picked before the drop");

    outlive_the_interval();

    for _ in 0..64 {
        if client.write_table("//tmp/t", b"").is_err() {
            failures += 1;
            break;
        }
    }
    assert_eq!(
        failures, 2,
        "the dropped host was never restored by the refresh"
    );
    assert_eq!(
        bad.requests().len(),
        2,
        "restoration reached the bad host more (or less) than the drop accounts for"
    );
}

#[test]
fn a_refresh_that_answers_nobody_keeps_the_pool_in_hand() {
    // A fleet in the middle of a rotation can answer `[]` for a short time. The
    // client keeps its pool for one more interval, and uploads continue to go
    // to the discovered host.
    let heavy = Proxy::new(None);
    let briefly_empty = Proxy::answering(
        Hosts::Sequence(vec![
            (200, format!(r#"["{}"]"#, heavy.host())),
            (200, "[]".to_owned()),
        ]),
        200,
    );
    let client =
        discovering(&briefly_empty).with_host_list_refresh_interval(std::time::Duration::ZERO);

    client.write_table("//tmp/t", b"").expect("writes");
    client.write_table("//tmp/t", b"").expect("writes");
    client.write_table("//tmp/t", b"").expect("writes");

    assert_eq!(
        heavy.requests().len(),
        3,
        "an empty refresh answer took the pool down with it"
    );
}

#[test]
fn an_emptied_pool_asks_the_cluster_again_after_the_window() {
    // A pool with each host removed uses the configured address for the retry
    // window. The first heavy command after the window asks again.
    let dead = nowhere();
    let control = Proxy::new(Some(format!(r#"["{dead}"]"#)));
    let client = discovering(&control).with_hosts_retry_after(std::time::Duration::ZERO);

    let first = client.write_table("//tmp/t", b"");
    assert!(first.is_err(), "nothing was listening on {dead}");
    let _ = client.write_table("//tmp/t", b"");

    let asked = control
        .requests()
        .iter()
        .filter(|line| line.starts_with("GET /hosts"))
        .count();
    assert_eq!(asked, 2, "the fallback never ended");
}

#[test]
fn an_interval_of_forever_disables_the_refresh() {
    // `Duration::MAX` does not elapse and does not panic: the pool compares
    // `elapsed()` with the interval and does not add the interval to an
    // `Instant`.
    let heavy = Proxy::new(None);
    let control = Proxy::new(Some(format!(r#"["{}"]"#, heavy.host())));
    let client = discovering(&control).with_host_list_refresh_interval(std::time::Duration::MAX);

    client.write_table("//tmp/t", b"").expect("writes");
    client.write_table("//tmp/t", b"").expect("writes");

    assert_eq!(
        control.requests(),
        ["GET /hosts HTTP/1.1"],
        "an interval of forever still refreshed"
    );
    assert_eq!(heavy.requests().len(), 2);
}

#[test]
fn a_cluster_that_named_nobody_is_asked_again_an_interval_later() {
    // An empty answer, as during a rolling restart, expires with the refresh
    // interval, as a pool does. The sequence is an empty answer, then an answer
    // with a host, and the third upload routes.
    let heavy = Proxy::new(None);
    let recovering = Proxy::answering(
        Hosts::Sequence(vec![
            (200, "[]".to_owned()),
            (200, format!(r#"["{}"]"#, heavy.host())),
        ]),
        200,
    );
    let client = discovering(&recovering).with_host_list_refresh_interval(TEST_INTERVAL);

    client.write_table("//tmp/t", b"").expect("writes");
    client.write_table("//tmp/t", b"").expect("writes");
    assert!(
        heavy.requests().is_empty(),
        "an answer well inside its interval was given up early"
    );

    outlive_the_interval();
    client.write_table("//tmp/t", b"").expect("writes");

    assert_eq!(
        heavy.requests(),
        ["PUT /api/v4/write_table HTTP/1.1"],
        "a cluster that named nobody was never asked again"
    );
}

#[test]
fn a_proxy_that_refuses_heavy_work_is_given_up_like_one_that_cannot_be_reached() {
    // `/hosts` lists the proxies of `default_role_filter`, a coordinator
    // parameter that an operator sets, so it can name a control proxy. That
    // proxy refuses with cluster code 1, which is not retriable, but the host
    // is the cause. Thus the client removes it as it removes an unreachable
    // host: a maximum of one command gets to it.
    let good = Proxy::new(None);
    let wrong_role = Proxy::control("[]".to_owned());
    let control = Proxy::control(format!(r#"["{}", "{}"]"#, wrong_role.host(), good.host()));
    let client = discovering(&control);

    let mut failures = 0;
    for _ in 0..64 {
        if client.write_table("//tmp/t", b"").is_err() {
            failures += 1;
            break;
        }
    }
    assert_eq!(failures, 1, "the wrong-role host was never picked");

    for _ in 0..8 {
        client
            .write_table("//tmp/t", b"")
            .expect("a write after the drop still reached the refusing host");
    }

    assert_eq!(
        wrong_role.requests().len(),
        1,
        "the refusing host was not dropped after its first refusal"
    );
    assert_eq!(control.requests(), ["GET /hosts HTTP/1.1"]);
}

#[test]
fn a_refusal_at_the_configured_address_says_what_would_have_routed_it() {
    // After the client declined a name because of the domain rule, the refusal
    // of the control proxy stays. The error names
    // `with_heavy_proxies_anywhere`, the builder call that lets the client use
    // the name.
    //
    // A literal `127.0.0.1` admits only itself, so the client refuses
    // `localhost`.
    let elsewhere = Proxy::new(None);
    let named = format!("localhost:{}", elsewhere.address.port());
    let control = Proxy::control(format!(r#"["{named}"]"#));

    let error = discovering(&control)
        .write_table("//tmp/t", b"")
        .expect_err("a control proxy refuses a heavy request with input data");

    assert!(
        error.to_string().contains("with_heavy_proxies_anywhere"),
        "the refusal does not say that a name was declined: {error}"
    );
    assert!(
        elsewhere.requests().is_empty(),
        "the token went to a host the caller never named: {:?}",
        elsewhere.requests()
    );
}

#[test]
fn a_list_of_proxies_written_out_by_hand_is_what_is_used() {
    // An explicit list is a boundary: `anywhere` is all or nothing. The domain
    // rule is a guard against a name written incorrectly, and it admits each
    // tenant of a shared parent domain.
    let allowed = Proxy::new(None);
    let refused = Proxy::new(None);
    let control = Proxy::control(format!(
        r#"["localhost:{}", "localhost:{}"]"#,
        refused.address.port(),
        allowed.address.port()
    ));

    Client::new(&control.url())
        .with_retries(RetryPolicy::none())
        .with_proxy_discovery(true)
        .with_heavy_proxies_in([format!("localhost:{}", allowed.address.port())])
        .write_table("//tmp/t", b"")
        .expect("writes");

    assert_eq!(control.requests(), ["GET /hosts HTTP/1.1"]);
    assert_eq!(allowed.requests(), ["PUT /api/v4/write_table HTTP/1.1"]);
    assert!(
        refused.requests().is_empty(),
        "a name outside the list was used: {:?}",
        refused.requests()
    );
}

#[test]
fn the_lookup_budget_can_be_raised_and_not_only_lowered() {
    // The default lookup budget stops on a `/hosts` that answers after 1.2 s.
    // `with_hosts_timeout` increases the budget. The first heavy command is
    // frequently the first request of the client, with DNS, TCP and TLS in the
    // budget.
    let heavy = Proxy::new(None);
    let slow = Hosts::Slow(
        std::time::Duration::from_millis(1200),
        format!(r#"["{}"]"#, heavy.host()),
    );
    let control = Proxy::answering(slow, 200);

    Client::new(&control.url())
        .with_retries(RetryPolicy::none())
        .with_proxy_discovery(true)
        .write_table("//tmp/t", b"")
        .expect("writes");

    assert!(
        heavy.requests().is_empty(),
        "the default budget waited out a cluster it is meant to give up on"
    );

    Client::new(&control.url())
        .with_retries(RetryPolicy::none())
        .with_proxy_discovery(true)
        .with_hosts_timeout(std::time::Duration::from_secs(3))
        .write_table("//tmp/t", b"")
        .expect("writes");

    assert_eq!(
        heavy.requests(),
        ["PUT /api/v4/write_table HTTP/1.1"],
        "the budget could not be raised, so this cluster is unroutable"
    );
}

#[test]
fn a_mistake_at_the_heavy_proxy_does_not_send_the_client_back_to_ask() {
    // A missing table is missing at each proxy. The client discards a resolved
    // address only for an error that possibly does not occur at a different
    // proxy (a refused connection, a 503, a banned proxy).
    let heavy = Proxy::answering(Hosts::Absent, 404);
    let control = Proxy::new(Some(format!(r#"["{}"]"#, heavy.host())));
    let client = discovering(&control);

    assert!(client.write_table("//tmp/t", b"").is_err());
    assert!(client.write_table("//tmp/t", b"").is_err());

    assert_eq!(control.requests(), ["GET /hosts HTTP/1.1"]);
    assert_eq!(
        heavy.requests(),
        [
            "PUT /api/v4/write_table HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
        ],
        "the client threw away a working address because a command was wrong"
    );
}

#[test]
fn a_discovery_off_client_never_touches_the_routing_state() {
    // `with_proxy_discovery(false)` sets the full feature to off: a heavy
    // failure costs no lock and no lookup.
    let control = Proxy::answering(Hosts::List(r#"["heavy.example.net"]"#.to_owned()), 503);

    let client = Client::new(&control.url())
        .with_retries(RetryPolicy::none())
        .with_proxy_discovery(false);

    assert!(client.write_table("//tmp/t", b"").is_err());
    assert!(client.write_table("//tmp/t", b"").is_err());

    assert_eq!(
        control.requests(),
        [
            "PUT /api/v4/write_table HTTP/1.1",
            "PUT /api/v4/write_table HTTP/1.1",
        ]
    );
}

#[test]
fn a_blank_name_in_the_answer_is_passed_over_rather_than_believed() {
    // A blank name is one of the shapes that `heavy_base` refuses. The client
    // continues to use the other names of the list.
    let heavy = Proxy::new(None);
    let control = Proxy::new(Some(format!(r#"["", "   ", "{}"]"#, heavy.host())));
    let client = discovering(&control);

    client.write_table("//tmp/t", b"").expect("writes");

    assert_eq!(control.requests(), ["GET /hosts HTTP/1.1"]);
    assert_eq!(heavy.requests(), ["PUT /api/v4/write_table HTTP/1.1"]);
}

#[test]
fn an_answer_that_is_not_a_list_of_host_names_settles_the_question() {
    // The client settles a body that it cannot read as it settles an empty
    // list. The configured address serves the uploads, and no lookup comes
    // before them.
    for nonsense in [
        "not json at all",
        r#"{"hosts": ["n0132-sas.example.net"]}"#,
        "[1, 2, 3]",
        "null",
    ] {
        let control = Proxy::answering(Hosts::List(nonsense.to_owned()), 200);
        let client = discovering(&control);

        client.write_table("//tmp/t", b"").expect("writes");
        client.write_table("//tmp/t", b"").expect("writes");

        assert_eq!(
            control.requests(),
            [
                "GET /hosts HTTP/1.1",
                "PUT /api/v4/write_table HTTP/1.1",
                "PUT /api/v4/write_table HTTP/1.1",
            ],
            "{nonsense:?} was asked about twice, or routed somewhere"
        );
    }
}

#[test]
fn a_host_outside_the_configured_domain_is_refused() {
    // A heavy command has the token. On plain http, the `/hosts` body is as
    // easy to forge as a `Location` header. Thus the client ignores a name from
    // a different domain, and the upload goes to the configured address.
    //
    // A literal `127.0.0.1` admits only itself, so the client refuses
    // `localhost`.
    let elsewhere = Proxy::new(None);
    let named = format!("localhost:{}", elsewhere.address.port());
    let control = Proxy::new(Some(format!(r#"["{named}"]"#)));

    discovering(&control)
        .write_table("//tmp/t", b"")
        .expect("writes");

    assert_eq!(
        control.requests(),
        ["GET /hosts HTTP/1.1", "PUT /api/v4/write_table HTTP/1.1"],
    );
    assert!(
        elsewhere.requests().is_empty(),
        "the token went to a host the caller never named: {:?}",
        elsewhere.requests()
    );
}

#[test]
fn an_installation_that_really_does_answer_elsewhere_can_opt_in() {
    // An installation with a `/hosts` that names a different domain (a vanity
    // address, heavy proxies in a different zone) opts in with one builder
    // call.
    let heavy = Proxy::new(None);
    let named = format!("localhost:{}", heavy.address.port());
    let control = Proxy::new(Some(format!(r#"["{named}"]"#)));

    Client::new(&control.url())
        .with_retries(RetryPolicy::none())
        .with_proxy_discovery(true)
        .with_heavy_proxies_anywhere(true)
        .write_table("//tmp/t", b"")
        .expect("writes");

    assert_eq!(control.requests(), ["GET /hosts HTTP/1.1"]);
    assert_eq!(heavy.requests(), ["PUT /api/v4/write_table HTTP/1.1"]);
}

#[test]
fn the_lookup_has_its_own_budget_and_a_heavy_command_does_not_wait_out_the_clients() {
    // The lookup has its own budget, not the retry policy of the client (five
    // attempts, backoff, two minutes each). With that policy, a 503 `/hosts`
    // cost a heavy command 15 s and a hung `/hosts` cost 615 s (measured). The
    // 5 s bound is loose. The 615 s that the bound prevents is two orders of
    // magnitude away.
    for (what, hosts) in [
        ("503", Hosts::Status(503)),
        ("no answer at all", Hosts::Hang),
    ] {
        let control = Proxy::answering(hosts, 200);
        // The default policy, not `none()`: the lookup must not inherit it.
        let client = Client::new(&control.url()).with_proxy_discovery(true);

        let started = std::time::Instant::now();
        client.write_table("//tmp/t", b"").expect("writes");
        let elapsed = started.elapsed();

        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "a heavy command waited {elapsed:?} on a /hosts that answered {what}"
        );
    }
}

#[test]
fn waiting_threads_do_not_queue_up_behind_a_failing_lookup() {
    // Eight threads, one hung `/hosts`. A failed lookup gives a result (the
    // configured address, for the retry window), so the seven threads behind
    // the first do not do the lookup again. In a measurement, the lookup used
    // the five-attempt policy of the client and a failure kept the state as not
    // asked. The cost was 8 x 5 = 40 lookups and 240 s.
    let control = Proxy::answering(Hosts::Hang, 200);
    let client = Client::new(&control.url()).with_proxy_discovery(true);

    let started = std::time::Instant::now();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| client.write_table("//tmp/t", b"").expect("writes"));
        }
    });
    let elapsed = started.elapsed();

    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "eight threads took {elapsed:?}, which is a queue rather than one lookup"
    );
    let asked = control
        .requests()
        .iter()
        .filter(|line| line.starts_with("GET /hosts"))
        .count();
    assert!(asked <= 2, "{asked} lookups for one question");
}

#[test]
fn eight_threads_against_a_healthy_cluster_still_ask_exactly_once() {
    // The client holds the lock during the lookup, so that the seven threads
    // behind the first read its answer and do not ask again.
    let heavy = Proxy::new(None);
    let control = Proxy::new(Some(format!(r#"["{}"]"#, heavy.host())));
    let client = discovering(&control);

    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| client.write_table("//tmp/t", b"").expect("writes"));
        }
    });

    assert_eq!(control.requests(), ["GET /hosts HTTP/1.1"]);
    assert_eq!(heavy.requests().len(), 8);
}

#[test]
fn a_local_cluster_is_never_asked_where_to_send_a_heavy_command() {
    // A cluster on loopback is local or behind a tunnel, and a client on this
    // machine cannot connect to the address that it publishes. Thus by default
    // the client does no lookup.
    let control = Proxy::new(Some(r#"["heavy.example.net"]"#.to_owned()));

    Client::new(&control.url())
        .with_retries(RetryPolicy::none())
        .write_table("//tmp/t", b"")
        .expect("writes");

    assert_eq!(control.requests(), ["PUT /api/v4/write_table HTTP/1.1"]);
}

#[test]
fn an_incomplete_skiff_stream_is_refused_before_sending() {
    // A port on which nothing listens: a request that went out comes back as a
    // transport error, not as this refusal.
    let client = Client::new("http://127.0.0.1:1");
    // Table index 0, then three of the eight bytes of an int64.
    let rows = [0u8, 0, 1, 2, 3];

    let error = client
        .write_skiff_table("//tmp/t", &rows, &one_column())
        .expect_err("the stream ends mid-row");
    assert!(
        matches!(&error, ClientError::Encode { command, .. } if command == "write_table"),
        "{error:?}"
    );
    assert!(
        error
            .to_string()
            .starts_with("write_table: refused before sending: //tmp/t: "),
        "{error}"
    );
}
