//! The time that the client uses to move typed rows, without the cluster.
//!
//! `examples/append.rs` measures the time of a write to an actual cluster, and
//! the cluster uses most of that time. This benchmark measures the part of the
//! client: Rust values go into a request body, and a response body goes back
//! into Rust values. The server is a loopback socket that reads the body and
//! discards it. Thus the measured time is the serialization, the HTTP framing
//! and one loopback round trip. The measurement is the evidence for two
//! statements:
//!
//! - `write_table_rows` encodes in the request body, one full buffer at a time.
//!   The cost is not more than the cost to encode the full table into a `Vec`
//!   first.
//! - A read of rows into a type does not cost much more than a read of the
//!   bytes. The difference is not a cause for a caller to prefer the bytes.
//!
//! ```sh
//! cargo bench -p ytsaurus-client
//! ```

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use serde::{Deserialize, Serialize};
use ytsaurus_client::{Client, RetryPolicy};
use ytsaurus_yson::{YsonFormat, to_vec};

/// The number of rows that each measurement moves.
const SIZES: [usize; 3] = [1_000, 10_000, 100_000];

#[derive(Serialize, Deserialize, Clone)]
struct Row {
    n: i64,
    name: String,
    payload: String,
    ratio: f64,
    flag: bool,
}

fn row(n: usize) -> Row {
    Row {
        n: n as i64,
        name: format!("row-{n:08}"),
        payload: "0123456789abcdef0123456789abcdef".to_owned(),
        ratio: n as f64 / 7.0,
        flag: n.is_multiple_of(2),
    }
}

/// The full table, encoded before the request: one `Vec` for each row, then a
/// copy into the buffer. This is the baseline that the streaming encoder must
/// be equal to.
fn encoded_by_hand(rows: usize) -> Vec<u8> {
    let mut out = Vec::new();
    for n in 0..rows {
        out.extend_from_slice(&to_vec(&row(n), YsonFormat::Binary).expect("encodes"));
        out.push(b';');
    }
    out
}

/// A socket that gives the same answer to each request until its owner stops
/// it. The connections stay open, and each connection serves all the requests
/// that it gets. With a new connection for each iteration, the TCP handshake
/// and the close used approximately half of the time at 1000 rows. Also, one
/// arm with the defaults of criterion left tens of thousands of sockets in
/// `TIME_WAIT`, which used all the ephemeral ports on macOS.
struct NullCluster {
    address: String,
    stop: Arc<AtomicBool>,
}

impl NullCluster {
    fn new(reply_body: Vec<u8>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("binds");
        let address = format!("http://{}", listener.local_addr().expect("has an address"));
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);

        std::thread::spawn(move || {
            for connection in listener.incoming() {
                if stopping.load(Ordering::Relaxed) {
                    return;
                }
                let Ok(stream) = connection else { return };
                // One thread for each connection: the pool of `ureq` keeps one
                // connection open. Without its own thread, a second connection
                // waits behind the first connection for the full run.
                let body = reply_body.clone();
                std::thread::spawn(move || serve(stream, &body));
            }
        });

        Self { address, stop }
    }
}

impl Drop for NullCluster {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        // This connection releases the accept call. Then the thread sees the
        // flag and stops.
        let _ = TcpStream::connect(self.address.trim_start_matches("http://"));
    }
}

/// Answers requests on one connection until the client closes it.
fn serve(mut stream: TcpStream, body: &[u8]) {
    let mut reader = BufReader::new(stream.try_clone().expect("clones"));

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

        // The server reads the full body before it replies. An early reply
        // measures a broken pipe. After a partial read, the next request starts
        // in the middle of a body.
        let lowercase = head.to_lowercase();
        if let Some(length) = lowercase
            .lines()
            .find(|line| line.starts_with("content-length:"))
            .and_then(|line| line.split(':').nth(1))
            .and_then(|value| value.trim().parse::<usize>().ok())
        {
            let mut sink = vec![0_u8; length];
            if reader.read_exact(&mut sink).is_err() {
                return;
            }
        } else if lowercase.contains("transfer-encoding: chunked") {
            // `write_table_rows` sends a stream, so its body arrives in chunks.
            // The server knows the length only when the last chunk arrives.
            if !drain_chunked(&mut reader) {
                return;
            }
        }

        let mut reply =
            format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
        reply.extend_from_slice(body);
        if stream.write_all(&reply).is_err() {
            return;
        }
        stream.flush().ok();
    }
}

/// Reads a chunked body to its last chunk, which has a length of zero. Returns
/// `false` if it cannot read the body to its end. Then the caller closes the
/// connection.
fn drain_chunked(reader: &mut BufReader<TcpStream>) -> bool {
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).is_err() {
            return false;
        }
        // A chunk size can have extensions after a `;`. The server must not
        // read an extension as a terminator, because that truncates the body.
        let size = header.trim().split(';').next().unwrap_or("");
        let Ok(size) = usize::from_str_radix(size, 16) else {
            return false;
        };
        if size == 0 {
            let mut trailer = String::new();
            reader.read_line(&mut trailer).ok();
            return true;
        }
        let mut chunk = vec![0_u8; size + 2]; // the chunk and its CRLF
        if reader.read_exact(&mut chunk).is_err() {
            return false;
        }
    }
}

fn client_for(cluster: &NullCluster) -> Client {
    Client::new(&cluster.address).with_retries(RetryPolicy::none())
}

fn writing(c: &mut Criterion) {
    let mut group = c.benchmark_group("write");

    for rows in SIZES {
        let bytes = encoded_by_hand(rows).len() as u64;
        group.throughput(Throughput::Bytes(bytes));

        // The method that this crate supplies: rows go in as values, and the
        // encoder operates in the request body.
        group.bench_with_input(
            BenchmarkId::new("write_table_rows", rows),
            &rows,
            |b, &n| {
                let cluster = NullCluster::new(br#"{}"#.to_vec());
                let client = client_for(&cluster);
                b.iter(|| {
                    client
                        .write_table_rows("//tmp/bench", (0..n).map(row))
                        .expect("writes");
                });
            },
        );

        // The full table encoded into a `Vec`, then sent. The streaming encoder
        // is useful only if this arm is not faster.
        group.bench_with_input(
            BenchmarkId::new("encode_then_write_table", rows),
            &rows,
            |b, &n| {
                let cluster = NullCluster::new(br#"{}"#.to_vec());
                let client = client_for(&cluster);
                b.iter(|| {
                    let encoded = encoded_by_hand(n);
                    client.write_table("//tmp/bench", &encoded).expect("writes");
                });
            },
        );
    }

    group.finish();
}

fn reading(c: &mut Criterion) {
    let mut group = c.benchmark_group("read");

    for rows in SIZES {
        let table = encoded_by_hand(rows);
        group.throughput(Throughput::Bytes(table.len() as u64));

        // Rows as values: this arm measures the decoding.
        group.bench_with_input(BenchmarkId::new("read_table_rows", rows), &rows, |b, _| {
            let cluster = NullCluster::new(table.clone());
            let client = client_for(&cluster);
            b.iter(|| {
                let rows: Vec<Row> = client.read_table_rows("//tmp/bench").expect("reads");
                assert!(!rows.is_empty());
            });
        });

        // The floor: the same bytes, not decoded. The difference is the cost of
        // a type.
        group.bench_with_input(BenchmarkId::new("read_table", rows), &rows, |b, _| {
            let cluster = NullCluster::new(table.clone());
            let client = client_for(&cluster);
            b.iter(|| {
                let bytes = client.read_table("//tmp/bench").expect("reads");
                assert!(!bytes.is_empty());
            });
        });
    }

    group.finish();
}

criterion_group!(benches, writing, reading);
criterion_main!(benches);
