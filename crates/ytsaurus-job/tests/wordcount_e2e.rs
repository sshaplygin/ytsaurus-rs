//! End-to-end test of the map phase and the reduce phase of the `wordcount`
//! worker.
//!
//! This test runs the actual compiled binary for the two phases, and does the
//! work of the cluster between them. It sorts the mapper output by the reduce
//! key and puts a `<key_switch=%true>#` record at each group boundary.
//! `map-reduce` with `--reduce-by word` gives the same input to a reducer.
//! Thus this is an actual test of the reduce phase, with
//! [`JobReader::groups`].

use std::collections::BTreeMap;
use std::io::Write;
use std::process::{Command, Stdio};

use ytsaurus_yson::{Scan, YsonFormat, YsonNode, YsonValue, from_slice, scan::scan_value, to_vec};

mod common;

// ------------------------------------------------------------ YSON helpers

fn uvarint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn bin_string(s: &[u8], out: &mut Vec<u8>) {
    out.push(0x01);
    uvarint(((s.len() as i64) << 1) as u64, out);
    out.extend_from_slice(s);
}

/// `{text="..."}`
fn line_row(text: &[u8]) -> Vec<u8> {
    let mut out = vec![b'{'];
    bin_string(b"text", &mut out);
    out.push(b'=');
    bin_string(text, &mut out);
    out.push(b'}');
    out
}

fn fragment(records: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for r in records {
        out.extend_from_slice(r);
        out.push(b';');
    }
    out
}

/// `<key_switch=%true>#`
fn key_switch() -> Vec<u8> {
    let mut out = vec![b'<'];
    bin_string(b"key_switch", &mut out);
    out.push(b'=');
    out.push(0x05);
    out.extend_from_slice(b">#");
    out
}

/// Divides a list fragment into its records.
fn split_records(mut data: &[u8]) -> Vec<Vec<u8>> {
    let mut records = Vec::new();
    loop {
        while data.first() == Some(&b';') {
            data = &data[1..];
        }
        if data.is_empty() {
            return records;
        }
        match scan_value(data, YsonFormat::Binary).expect("mapper output must be valid YSON") {
            Scan::Complete { len } => {
                records.push(data[..len].to_vec());
                data = &data[len..];
            }
            Scan::Incomplete => panic!("mapper produced a truncated record"),
        }
    }
}

// ---------------------------------------------------------------- the phases

/// Runs one phase of the worker. It sends `input` on stdin and returns the
/// data of fd 1.
fn run_phase(mode: &str, input: &[u8]) -> Vec<u8> {
    let mut child = Command::new(common::example("wordcount"))
        .arg(mode)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn wordcount");

    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(input)
        .expect("write input");

    let output = child.wait_with_output().expect("wait");
    assert!(
        output.status.success(),
        "wordcount {mode} failed: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

/// Replaces the shuffle of the cluster: it sorts by the reduce key, then puts
/// a key switch between adjacent keys that are different.
fn shuffle(mapper_output: &[u8]) -> Vec<u8> {
    let mut rows: Vec<(Vec<u8>, Vec<u8>)> = split_records(mapper_output)
        .into_iter()
        .map(|record| {
            let value: YsonValue =
                from_slice(&record, YsonFormat::Binary).expect("mapper row parses");
            let YsonNode::Map(ref map) = value.node else {
                panic!("mapper emitted a non-map row");
            };
            let word = match &map.get(b"word".as_slice()).expect("word column").node {
                YsonNode::String(bytes) => bytes.clone(),
                other => panic!("word must be a string, got {other:?}"),
            };
            (word, record)
        })
        .collect();

    // A stable sort by key, which is the sequence that `--reduce-by word`
    // gives the reducer input.
    rows.sort_by(|a, b| a.0.cmp(&b.0));

    let mut out = Vec::new();
    let mut previous: Option<&[u8]> = None;
    for (word, record) in &rows {
        if previous.is_some_and(|p| p != word.as_slice()) {
            out.extend_from_slice(&key_switch());
            out.push(b';');
        }
        out.extend_from_slice(record);
        out.push(b';');
        previous = Some(word);
    }
    out
}

/// Decodes the output of the reducer into a map from word to count.
fn totals(reducer_output: &[u8]) -> BTreeMap<String, i64> {
    split_records(reducer_output)
        .into_iter()
        .map(|record| {
            let value: YsonValue =
                from_slice(&record, YsonFormat::Binary).expect("reducer row parses");
            let YsonNode::Map(ref map) = value.node else {
                panic!("reducer emitted a non-map row");
            };
            let word = match &map.get(b"word".as_slice()).expect("word column").node {
                YsonNode::String(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                other => panic!("word must be a string, got {other:?}"),
            };
            let count = map
                .get(b"count".as_slice())
                .and_then(YsonValue::as_i64)
                .expect("count column");
            (word, count)
        })
        .collect()
}

/// The full pipeline: map, shuffle, reduce.
fn word_count(lines: &[&[u8]]) -> BTreeMap<String, i64> {
    let input = fragment(&lines.iter().map(|l| line_row(l)).collect::<Vec<_>>());
    let mapped = run_phase("map", &input);
    let shuffled = shuffle(&mapped);
    let reduced = run_phase("reduce", &shuffled);
    totals(&reduced)
}

fn expect(pairs: &[(&str, i64)]) -> BTreeMap<String, i64> {
    pairs.iter().map(|(w, c)| ((*w).to_string(), *c)).collect()
}

// -------------------------------------------------------------------- tests

#[test]
fn wordcount_matches_the_reference_result() {
    let got = word_count(&[
        b"the quick brown fox",
        b"jumps over the lazy dog",
        b"the fox and the dog",
        b"quick quick fox",
    ]);

    assert_eq!(
        got,
        expect(&[
            ("and", 1),
            ("brown", 1),
            ("dog", 2),
            ("fox", 3),
            ("jumps", 1),
            ("lazy", 1),
            ("over", 1),
            ("quick", 3),
            ("the", 4),
        ])
    );
}

/// All rows have one key, thus the reducer gets one group that contains all
/// the input. In this case, a defect in the code that ends a group shows as
/// rows at the end that are missing, with no error.
#[test]
fn a_single_group_spanning_the_whole_input() {
    let got = word_count(&[b"word", b"word", b"word", b"word word"]);
    assert_eq!(got, expect(&[("word", 5)]));
}

/// The opposite extreme: each group has one row only.
#[test]
fn single_row_groups() {
    let got = word_count(&[b"alpha beta gamma delta"]);
    assert_eq!(
        got,
        expect(&[("alpha", 1), ("beta", 1), ("delta", 1), ("gamma", 1)])
    );
}

#[test]
fn empty_input_produces_no_output() {
    assert_eq!(word_count(&[]), BTreeMap::new());
}

/// Rows that contain no words must not give output and must not cause a crash.
#[test]
fn input_with_no_words() {
    assert_eq!(word_count(&[b"", b"   ", b",,, ... !!!"]), BTreeMap::new());
}

/// The mapper reads `text` as bytes, thus a column that is not UTF-8 must not
/// fail the job. A mapper that uses `String` aborts the full operation because
/// of one bad row.
#[test]
fn non_utf8_input_is_processed() {
    let got = word_count(&[&[b'a', b'b', 0xFF, 0xFE, b'c', b'd'], b"ab"]);
    assert_eq!(got, expect(&[("ab", 2), ("cd", 1)]));
}

/// Many different keys, to make sure that the groups stay correct when the
/// input is larger than the buffer of the reader.
#[test]
fn many_groups() {
    const WORDS: usize = 5_000;

    let line: Vec<u8> = (0..WORDS)
        .map(|i| format!("w{i:06}"))
        .collect::<Vec<_>>()
        .join(" ")
        .into_bytes();

    let got = word_count(&[&line, &line]);

    assert_eq!(got.len(), WORDS, "expected one group per distinct word");
    assert!(
        got.values().all(|c| *c == 2),
        "every word appeared twice, so every count must be 2"
    );
}

/// The reducer must also operate when the mapper gave counts larger than one.
/// That is the usual case for a word that occurs more than one time in a row.
#[test]
fn pre_aggregated_counts_are_summed() {
    let got = word_count(&[b"a a a a a", b"a a"]);
    assert_eq!(got, expect(&[("a", 7)]));
}

/// A reducer that runs with no key switches (the operation did not set
/// `enable_key_switch`) gets one group. This test documents the failure mode
/// and does not hide it: the reducer adds all counts to the first word.
#[test]
fn without_key_switches_everything_collapses_into_one_group() {
    let input = fragment(&[line_row(b"alpha beta")]);
    let mapped = run_phase("map", &input);

    // Send the mapper output directly to the reducer, with no key switches.
    let reduced = run_phase("reduce", &mapped);
    let got = totals(&reduced);

    assert_eq!(got.len(), 1, "no key switches must yield exactly one group");
    assert_eq!(got.values().sum::<i64>(), 2);
}

/// A check of the harness itself. The shuffle must put one key switch only
/// between adjacent keys that are different, and no key switch before the
/// first group.
#[test]
fn the_shuffle_harness_inserts_boundaries_correctly() {
    let input = fragment(&[line_row(b"b a c")]);
    let mapped = run_phase("map", &input);
    let shuffled = shuffle(&mapped);

    let records = split_records(&shuffled);
    let switches = records
        .iter()
        .filter(|r| {
            let v: YsonValue = from_slice(r, YsonFormat::Binary).expect("parses");
            matches!(v.node, YsonNode::Entity)
        })
        .count();

    // Three different words give three groups, and three groups give two
    // boundaries.
    assert_eq!(switches, 2, "records: {records:?}");
    assert!(
        !matches!(
            from_slice::<YsonValue>(&records[0], YsonFormat::Binary)
                .expect("parses")
                .node,
            YsonNode::Entity
        ),
        "a key switch must not precede the first group"
    );
}

/// A round trip through `to_vec` keeps the harness correct about the format
/// that it gives the reducer.
#[test]
fn key_switch_record_matches_the_documented_encoding() {
    let encoded = key_switch();
    let value: YsonValue = from_slice(&encoded, YsonFormat::Binary).expect("parses");

    assert_eq!(value.node, YsonNode::Entity);
    assert_eq!(
        value.attr("key_switch").map(|v| &v.node),
        Some(&YsonNode::Boolean(true))
    );
    assert_eq!(
        to_vec(&value, YsonFormat::Binary).expect("re-encodes"),
        encoded
    );
}
