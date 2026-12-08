//! The end-to-end throughput of a job, with the costs that a real job has.
//!
//! The microbenchmarks in `ytsaurus-yson` and `ytsaurus-skiff` parse one large
//! slice. A job is different: it reads a stream from a pipe, finds the record
//! boundaries, and decodes one row at a time. This benchmark measures that job
//! path for the two formats.
//!
//! Each case shows a different cost:
//!
//! - `pass_through` reads and finds the boundaries, and does not decode. It
//!   is the lowest cost: the cost of an identity job, and the part of the
//!   time that is only framing.
//! - `parse_borrowed` decodes into a struct that borrows `&str`/`&[u8]`. It
//!   is the cost of a well-written job.
//! - `parse_owned` decodes into `String`, which makes a copy for each string
//!   column.
//! - `parse_dynamic` decodes into `YsonValue`, which allocates a full DOM for
//!   each row.
//! - `skiff_dynamic` decodes the equivalent Skiff schema into the dynamic
//!   `Value` representation that Skiff has at this time.
//!
//! The difference between `pass_through` and `parse_borrowed` is the answer to
//! "how much of job cpu is YSON parsing". `skiff_dynamic` is a different case
//! by design. At this time Skiff gives dynamic rows. Thus a comparison with a
//! Serde struct that borrows hides the allocation cost of the public job API
//! of Skiff.
//!
//! The `YSON vs Skiff dynamic job API` group is the comparison of equal work.
//! The two cases decode these same rows and then read `duration` through
//! their public dynamic representations. The group reports rows/sec and not
//! bytes/sec, because the two wire encodings have different sizes.
//!
//! `YSON vs Skiff dynamic encoding` is the same comparison for writes. The two
//! cases make the same logical dynamic rows and encode them into one table
//! stream. The stream has the row separator or the table tag of each format.

use std::{
    collections::BTreeMap,
    hint::black_box,
    io::{BufReader, Cursor},
};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use serde::{Deserialize, Serialize};
use ytsaurus_job::{Event, JobReader, SkiffJobReader};
use ytsaurus_skiff::{Encoder, Format, Schema, SchemaRef, Value, WireType};
use ytsaurus_yson::{YsonNode, YsonValue, ser::Serializer};

const ROWS: usize = 100_000;
const INPUT_BUFFER_BYTES: usize = 1024 * 1024;

/// A usual table row: some string columns and some numeric columns.
#[derive(Deserialize)]
#[expect(dead_code)]
struct BorrowedRow<'a> {
    #[serde(borrow)]
    user_id: &'a str,
    #[serde(borrow)]
    url: &'a str,
    #[serde(borrow)]
    referer: &'a str,
    timestamp: i64,
    duration: i64,
    is_mobile: bool,
    score: f64,
}

#[derive(Deserialize)]
#[expect(dead_code)]
struct OwnedRow {
    user_id: String,
    url: String,
    referer: String,
    timestamp: i64,
    duration: i64,
    is_mobile: bool,
    score: f64,
}

// --- Binary YSON that this file makes by hand. Thus the benchmark input does
// --- not come from the serializer that the benchmark measures.

fn uvarint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn string(s: &[u8], out: &mut Vec<u8>) {
    out.push(0x01);
    uvarint(zigzag(s.len() as i64), out);
    out.extend_from_slice(s);
}

fn int64(v: i64, out: &mut Vec<u8>) {
    out.push(0x02);
    uvarint(zigzag(v), out);
}

fn column(key: &[u8], out: &mut Vec<u8>, first: &mut bool) {
    if !*first {
        out.push(b';');
    }
    *first = false;
    string(key, out);
    out.push(b'=');
}

/// 100 000 rows, approximately 17.7 MiB. This is sufficient to make the
/// warm-up small in comparison and to fill the 1 MiB buffer of the reader
/// many times.
fn generate_yson_input() -> Vec<u8> {
    let mut out = Vec::with_capacity(32 * 1024 * 1024);
    for i in 0..ROWS {
        out.push(b'{');
        let mut first = true;

        column(b"user_id", &mut out, &mut first);
        string(format!("user-{i:08}").as_bytes(), &mut out);

        column(b"url", &mut out, &mut first);
        string(
            format!("https://example.com/page/{}/section/{}", i % 997, i % 31).as_bytes(),
            &mut out,
        );

        column(b"referer", &mut out, &mut first);
        string(
            format!("https://referer.example.org/{}", i % 613).as_bytes(),
            &mut out,
        );

        column(b"timestamp", &mut out, &mut first);
        int64(1_700_000_000 + i as i64, &mut out);

        column(b"duration", &mut out, &mut first);
        int64((i % 3600) as i64, &mut out);

        column(b"is_mobile", &mut out, &mut first);
        out.push(if i % 3 == 0 { 0x05 } else { 0x04 });

        column(b"score", &mut out, &mut first);
        out.push(0x03);
        out.extend_from_slice(&(i as f64 / 7.0).to_le_bytes());

        out.push(b'}');
        out.push(b';');
    }
    out
}

fn skiff_schema() -> Schema {
    Schema::tuple([
        Schema::named("user_id", WireType::String32),
        Schema::named("url", WireType::String32),
        Schema::named("referer", WireType::String32),
        Schema::named("timestamp", WireType::Int64),
        Schema::named("duration", WireType::Int64),
        Schema::named("is_mobile", WireType::Boolean),
        Schema::named("score", WireType::Double),
    ])
}

fn skiff_row(i: usize) -> Value {
    Value::Tuple(vec![
        Value::Bytes(format!("user-{i:08}").into_bytes()),
        Value::Bytes(
            format!("https://example.com/page/{}/section/{}", i % 997, i % 31).into_bytes(),
        ),
        Value::Bytes(format!("https://referer.example.org/{}", i % 613).into_bytes()),
        Value::Int64(1_700_000_000 + i as i64),
        Value::Int64((i % 3600) as i64),
        Value::Boolean(i.is_multiple_of(3)),
        Value::Double(i as f64 / 7.0),
    ])
}

fn yson_value(node: YsonNode) -> YsonValue {
    YsonValue {
        attributes: None,
        node,
    }
}

fn yson_dynamic_row(i: usize) -> YsonValue {
    yson_value(YsonNode::Map(BTreeMap::from([
        (
            b"user_id".to_vec(),
            yson_value(YsonNode::String(format!("user-{i:08}").into_bytes())),
        ),
        (
            b"url".to_vec(),
            yson_value(YsonNode::String(
                format!("https://example.com/page/{}/section/{}", i % 997, i % 31).into_bytes(),
            )),
        ),
        (
            b"referer".to_vec(),
            yson_value(YsonNode::String(
                format!("https://referer.example.org/{}", i % 613).into_bytes(),
            )),
        ),
        (
            b"timestamp".to_vec(),
            yson_value(YsonNode::Int64(1_700_000_000 + i as i64)),
        ),
        (
            b"duration".to_vec(),
            yson_value(YsonNode::Int64((i % 3600) as i64)),
        ),
        (
            b"is_mobile".to_vec(),
            yson_value(YsonNode::Boolean(i.is_multiple_of(3))),
        ),
        (
            b"score".to_vec(),
            yson_value(YsonNode::Double(i as f64 / 7.0)),
        ),
    ])))
}

fn encode_yson_dynamic() -> Vec<u8> {
    let mut serializer = Serializer::new(true);
    for i in 0..ROWS {
        yson_dynamic_row(i).serialize(&mut serializer).unwrap();
        serializer.output.push(b';');
    }
    serializer.output
}

fn generate_skiff_input(schema: &Schema) -> Vec<u8> {
    let mut encoder = Encoder::new(Vec::with_capacity(16 * 1024 * 1024), schema.clone()).unwrap();
    for i in 0..ROWS {
        encoder.write(&skiff_row(i)).unwrap();
    }
    encoder.into_inner().unwrap()
}

fn skiff_duration(row: &Value) -> i64 {
    match row {
        Value::Tuple(fields) => match fields.get(4) {
            Some(Value::Int64(duration)) => *duration,
            _ => unreachable!("the benchmark schema fixes duration at tuple index four"),
        },
        _ => unreachable!("the benchmark table schema has a tuple root"),
    }
}

fn yson_dynamic_duration(input: &[u8]) -> i64 {
    let mut reader = JobReader::binary(input);
    let mut total = 0i64;
    while let Some(event) = reader.next_event().unwrap() {
        if let Event::Row(row) = event {
            let value: YsonValue = row.value().unwrap();
            total += value["duration"]
                .as_i64()
                .expect("the benchmark fixture gives duration an int64 value");
        }
    }
    total
}

fn skiff_dynamic_duration(input: &[u8], format: &Format) -> i64 {
    let input = BufReader::with_capacity(INPUT_BUFFER_BYTES, Cursor::new(input));
    let mut reader = SkiffJobReader::new(input, format.clone()).unwrap();
    let mut total = 0i64;
    while let Some(row) = reader.next_row().unwrap() {
        total += skiff_duration(row.value());
    }
    total
}

fn benchmark(c: &mut Criterion) {
    let yson_input = generate_yson_input();

    let mut group = c.benchmark_group("YSON job throughput");
    group.throughput(Throughput::Bytes(yson_input.len() as u64));
    group.sample_size(20);

    // Framing only: the cost of an identity job.
    group.bench_function("pass_through", |b| {
        b.iter(|| {
            let mut reader = JobReader::binary(black_box(yson_input.as_slice()));
            let mut total = 0usize;
            while let Some(event) = reader.next_event().unwrap() {
                if let Event::Row(row) = event {
                    total += row.raw().len();
                }
            }
            black_box(total)
        });
    });

    group.bench_function("parse_borrowed", |b| {
        b.iter(|| {
            let mut reader = JobReader::binary(black_box(yson_input.as_slice()));
            let mut total = 0i64;
            while let Some(event) = reader.next_event().unwrap() {
                if let Event::Row(row) = event {
                    let parsed: BorrowedRow = row.parse().unwrap();
                    total += parsed.duration;
                }
            }
            black_box(total)
        });
    });

    group.bench_function("parse_owned", |b| {
        b.iter(|| {
            let mut reader = JobReader::binary(black_box(yson_input.as_slice()));
            let mut total = 0i64;
            while let Some(event) = reader.next_event().unwrap() {
                if let Event::Row(row) = event {
                    let parsed: OwnedRow = row.parse().unwrap();
                    total += parsed.duration;
                }
            }
            black_box(total)
        });
    });

    group.bench_function("parse_dynamic", |b| {
        b.iter(|| {
            let mut reader = JobReader::binary(black_box(yson_input.as_slice()));
            let mut rows = 0usize;
            while let Some(event) = reader.next_event().unwrap() {
                if let Event::Row(row) = event {
                    let value: YsonValue = row.value().unwrap();
                    rows += usize::from(!matches!(value.node, ytsaurus_yson::YsonNode::Entity));
                }
            }
            black_box(rows)
        });
    });

    group.finish();

    let skiff_schema = skiff_schema();
    let skiff_format = Format::new(vec![SchemaRef::Inline(skiff_schema.clone())]).unwrap();
    let skiff_input = generate_skiff_input(&skiff_schema);

    let mut group = c.benchmark_group("Skiff job throughput");
    group.throughput(Throughput::Bytes(skiff_input.len() as u64));
    group.sample_size(20);
    group.bench_function("skiff_dynamic", |b| {
        b.iter(|| {
            black_box(skiff_dynamic_duration(
                black_box(skiff_input.as_slice()),
                &skiff_format,
            ))
        });
    });
    group.finish();

    // Row throughput, not the throughput of wire bytes: by design, the same
    // logical rows are byte streams of different sizes in the two formats.
    let mut group = c.benchmark_group("YSON vs Skiff dynamic job API");
    group.throughput(Throughput::Elements(ROWS as u64));
    group.sample_size(20);
    group.bench_function("yson_dynamic", |b| {
        b.iter(|| black_box(yson_dynamic_duration(black_box(yson_input.as_slice()))));
    });
    group.bench_function("skiff_dynamic", |b| {
        b.iter(|| {
            black_box(skiff_dynamic_duration(
                black_box(skiff_input.as_slice()),
                &skiff_format,
            ))
        });
    });
    group.finish();

    // The two loops make the dynamic rows: a YSON map in one case and a
    // positional Skiff tuple in the other case. That is the public encoding
    // work that a caller does before the bytes can get to a job output stream.
    let mut group = c.benchmark_group("YSON vs Skiff dynamic encoding");
    group.throughput(Throughput::Elements(ROWS as u64));
    group.sample_size(20);
    group.bench_function("yson_dynamic", |b| {
        b.iter(|| black_box(encode_yson_dynamic()));
    });
    group.bench_function("skiff_dynamic", |b| {
        b.iter(|| black_box(generate_skiff_input(&skiff_schema)));
    });
    group.finish();
}

criterion_group!(benches, benchmark);
criterion_main!(benches);
