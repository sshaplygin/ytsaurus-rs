//! A typed read through `get_as` and `read_table_rows` makes a newtype struct
//! from its inner value. It makes an `Option<YsonValue>` that has the
//! attributes of the value itself. Each test serves one answer in-process.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};

use serde::Deserialize;
use ytsaurus_client::{Client, RetryPolicy};
use ytsaurus_yson::{YsonFormat, YsonValue, parse_value, to_vec};

#[derive(Deserialize, Debug, PartialEq)]
struct UserId(i64);

#[derive(Deserialize, Debug, PartialEq)]
struct Row {
    id: UserId,
    note: Option<YsonValue>,
}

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

#[test]
fn get_as_reads_a_newtype_from_its_inner_value() {
    let url = serving(b"{\"value\"=5}".to_vec());
    let read = client(&url).get_as::<UserId>("//tmp/node");
    assert_eq!(read.expect("reads"), UserId(5));
}

#[test]
fn get_as_an_optional_yson_value_keeps_its_attributes() {
    let url = serving(b"{\"value\"=<a=1>5}".to_vec());
    let read = client(&url).get_as::<Option<YsonValue>>("//tmp/node");
    assert_eq!(read.expect("reads"), Some(reference("<a=1>5")));

    let url = serving(b"{\"value\"=<a=1>#}".to_vec());
    let read = client(&url).get_as::<Option<YsonValue>>("//tmp/node");
    assert_eq!(read.expect("reads"), None);
}

#[test]
fn read_table_rows_reads_newtype_columns_and_attributed_optional_columns() {
    let mut fragment = Vec::new();
    for row in [r#"{id=5;note=<lang="en">"hi"}"#, "{id=6;note=#}"] {
        fragment.extend(to_vec(&reference(row), YsonFormat::Binary).expect("serialises"));
        fragment.push(b';');
    }
    let url = serving(fragment);
    let read = client(&url).read_table_rows::<Row>("//tmp/table");
    let expected = vec![
        Row {
            id: UserId(5),
            note: Some(reference(r#"<lang="en">"hi""#)),
        },
        Row {
            id: UserId(6),
            note: None,
        },
    ];
    assert_eq!(read.expect("reads"), expected);
}
