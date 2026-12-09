//! A map with keys written as `@x` or `$value`, in a node, a row or a batch
//! part, gets to the caller as that map.
//!
//! YSON holds attributes only in `<...>`
//! (<https://ytsaurus.tech/docs/en/user-guide/storage/yson>). The official
//! Python client reads these keys as plain keys (*any columns* in
//! docs/protocol-reference.md). `ytsaurus_yson::parse_value` also reads them as
//! plain keys and is the reference in these tests. Each test serves one answer
//! in-process.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};

use ytsaurus_client::{BatchRequest, Client, RetryPolicy};
use ytsaurus_yson::{YsonFormat, YsonValue, parse_value, to_vec};

/// The map that each test serves, as text YSON.
const MAP: &str = r#"{"@type"="x";"$value"=1;v=2}"#;

/// The same map with no `$value`. serde reads this map without an error.
const MAP_WITHOUT_VALUE_KEY: &str = r#"{"@type"="x";v=2}"#;

/// Serves `body` with status 200 to each request, and returns the address.
fn serving(body: Vec<u8>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("binds");
    let address = listener.local_addr().expect("has an address");
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let body = body.clone();
            std::thread::spawn(move || serve(stream, &body));
        }
    });
    format!("http://{address}")
}

/// Answers requests on one connection until the client closes it. Reads the
/// full request before it sends the answer.
fn serve(mut stream: TcpStream, body: &[u8]) {
    let mut reader = BufReader::new(stream.try_clone().expect("clones"));
    loop {
        let mut length = 0_usize;
        let mut head_lines = 0;
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) if line == "\r\n" => break,
                Ok(_) => {
                    head_lines += 1;
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap_or(0);
                    }
                }
            }
        }
        if head_lines == 0 {
            return;
        }
        let mut request_body = vec![0_u8; length];
        if reader.read_exact(&mut request_body).is_err() {
            return;
        }

        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/octet-stream\r\n\r\n",
            body.len()
        );
        if stream.write_all(head.as_bytes()).is_err() || stream.write_all(body).is_err() {
            return;
        }
        stream.flush().ok();
    }
}

fn client(url: &str) -> Client {
    Client::new(url).with_retries(RetryPolicy::none())
}

fn reference(text: &str) -> YsonValue {
    parse_value(text.as_bytes(), YsonFormat::Text)
        .unwrap_or_else(|e| panic!("parse_value reads {text}: {e}"))
        .value
}

/// Fails with each answer that has a value different from `expected`, not only
/// the first answer.
fn assert_all_match(what: &str, cases: Vec<(String, Option<YsonValue>, String, YsonValue)>) {
    let mismatches: Vec<String> = cases
        .into_iter()
        .filter(|(_, read, _, expected)| read.as_ref() != Some(expected))
        .map(|(answer, _, outcome, expected)| {
            format!("{answer}\n    read:     {outcome}\n    expected: {expected:?}")
        })
        .collect();
    assert!(
        mismatches.is_empty(),
        "{what} differs from parse_value:\n  {}",
        mismatches.join("\n  ")
    );
}

#[test]
fn get_keeps_map_keys_that_look_like_attributes() {
    let cases = [MAP, MAP_WITHOUT_VALUE_KEY]
        .into_iter()
        .map(|map| {
            let url = serving(format!("{{\"value\"={map}}}").into_bytes());
            let read = client(&url).get("//tmp/node");
            let outcome = format!("{read:?}");
            (map.to_owned(), read.ok(), outcome, reference(map))
        })
        .collect();
    assert_all_match("Client::get", cases);
}

#[test]
fn get_as_a_yson_value_keeps_map_keys_that_look_like_attributes() {
    let cases = [MAP, MAP_WITHOUT_VALUE_KEY]
        .into_iter()
        .map(|map| {
            let url = serving(format!("{{\"value\"={map}}}").into_bytes());
            let read = client(&url).get_as::<YsonValue>("//tmp/node");
            let outcome = format!("{read:?}");
            (map.to_owned(), read.ok(), outcome, reference(map))
        })
        .collect();
    assert_all_match("Client::get_as::<YsonValue>", cases);
}

#[test]
fn a_batch_get_keeps_map_keys_that_look_like_attributes() {
    let cases = [MAP, MAP_WITHOUT_VALUE_KEY]
        .into_iter()
        .map(|map| {
            let url = serving(
                format!("{{\"results\"=[{{\"output\"={{\"value\"={map}}}}};]}}").into_bytes(),
            );
            let mut batch = BatchRequest::new();
            batch.get("//tmp/node");
            let read = client(&url).execute_batch(&batch);
            let outcome = format!("{read:?}");
            let value = match read {
                Ok(parts) => match parts.as_slice() {
                    [Ok(output)] => Some(output["value"].clone()),
                    _ => None,
                },
                Err(_) => None,
            };
            (map.to_owned(), value, outcome, reference(map))
        })
        .collect();
    assert_all_match("a batch get's value", cases);
}

#[test]
fn read_table_rows_as_yson_values_keeps_map_keys_that_look_like_attributes() {
    let cases = [MAP, MAP_WITHOUT_VALUE_KEY]
        .into_iter()
        .map(|map| {
            let row = format!("{{doc={map};k=1}}");
            let expected = reference(&row);
            let mut fragment = to_vec(&expected, YsonFormat::Binary).expect("serialises");
            assert_eq!(
                parse_value(&fragment, YsonFormat::Binary)
                    .expect("parse_value reads the binary row")
                    .value,
                expected,
                "the binary row carries the value {row} does"
            );
            fragment.push(b';');

            let url = serving(fragment);
            let read = client(&url).read_table_rows::<YsonValue>("//tmp/table");
            let outcome = format!("{read:?}");
            let value = match read {
                Ok(rows) if rows.len() == 1 => rows.into_iter().next(),
                _ => None,
            };
            (row, value, outcome, expected)
        })
        .collect();
    assert_all_match("Client::read_table_rows::<YsonValue>", cases);
}
