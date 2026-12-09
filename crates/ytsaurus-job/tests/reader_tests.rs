//! Tests of the reader. The input is the control-record stream from the
//! YTsaurus documentation.

mod common;

use common::*;
use serde::Deserialize;
use ytsaurus_job::{Event, JobError, JobReader};

/// Collects each event as an owned description. Thus the assertions do not
/// hold the borrows that the streaming API gives.
#[derive(Debug, PartialEq)]
enum Seen {
    Row {
        table_index: i64,
        row_index: Option<i64>,
        range_index: Option<i64>,
        raw: Vec<u8>,
    },
    KeySwitch,
}

fn drain<R: std::io::Read>(reader: &mut JobReader<R>) -> Result<Vec<Seen>, JobError> {
    let mut seen = Vec::new();
    while let Some(event) = reader.next_event()? {
        seen.push(match event {
            Event::Row(row) => Seen::Row {
                table_index: row.table_index,
                row_index: row.row_index,
                range_index: row.range_index,
                raw: row.raw().to_vec(),
            },
            Event::KeySwitch => Seen::KeySwitch,
            other => panic!("an event this test does not know: {other:?}"),
        });
    }
    Ok(seen)
}

fn rows_only(seen: &[Seen]) -> Vec<&Vec<u8>> {
    seen.iter()
        .filter_map(|s| match s {
            Seen::Row { raw, .. } => Some(raw),
            Seen::KeySwitch => None,
        })
        .collect()
}

#[test]
fn reads_a_plain_row_stream() {
    let rows = vec![
        bin_row_str(b"a", b"1"),
        bin_row_str(b"a", b"2"),
        bin_row_str(b"a", b"3"),
    ];
    let input = fragment(&rows);

    let mut reader = JobReader::binary(input.as_slice());
    let seen = drain(&mut reader).expect("stream reads");

    assert_eq!(rows_only(&seen), rows.iter().collect::<Vec<_>>());
}

#[test]
fn empty_input_produces_no_events() {
    let mut reader = JobReader::binary(&[][..]);
    assert_eq!(drain(&mut reader).expect("empty is fine"), vec![]);
}

/// A fragment can end with a separator or without one. The two forms are
/// legal.
#[test]
fn trailing_separator_is_optional() {
    let row = bin_row_str(b"a", b"1");

    for input in [fragment(std::slice::from_ref(&row)), row.clone()] {
        let mut reader = JobReader::binary(input.as_slice());
        let seen = drain(&mut reader).expect("reads");
        assert_eq!(rows_only(&seen), vec![&row]);
    }
}

/// The same sequence of control records as in the io-configuration
/// documentation.
#[test]
fn applies_every_documented_control_record() {
    let row_a = bin_row_str(b"a", b"2");
    let row_b = bin_row_str(b"a", b"3");
    let row_c = bin_row_str(b"a", b"1");

    let input = fragment(&[
        bin_control_i64(b"table_index", 0),
        bin_control_i64(b"range_index", 0),
        bin_control_i64(b"row_index", 2),
        row_a.clone(),
        bin_control_bool(b"key_switch", true),
        row_b.clone(),
        bin_control_bool(b"key_switch", true),
        bin_control_i64(b"row_index", 0),
        row_c.clone(),
    ]);

    let mut reader = JobReader::binary(input.as_slice());
    let seen = drain(&mut reader).expect("stream reads");

    assert_eq!(
        seen,
        vec![
            Seen::Row {
                table_index: 0,
                row_index: Some(2),
                range_index: Some(0),
                raw: row_a,
            },
            Seen::KeySwitch,
            // No control record is before this row. Each consecutive row
            // increases the index by one with no record. For that cause the
            // stream sends `row_index` again before the third row, which is
            // not consecutive.
            Seen::Row {
                table_index: 0,
                row_index: Some(3),
                range_index: Some(0),
                raw: row_b,
            },
            Seen::KeySwitch,
            Seen::Row {
                table_index: 0,
                row_index: Some(0),
                range_index: Some(0),
                raw: row_c,
            },
        ]
    );
}

/// `\v` is whitespace in YSON, thus a control record after it stays a control
/// record.
#[test]
fn a_vertical_tab_before_a_control_record_is_whitespace() {
    let rows = [bin_row_str(b"a", b"1"), bin_row_str(b"a", b"2")];
    let mut control = b"\x0b".to_vec();
    control.extend(bin_control_i64(b"row_index", 7));
    let input = fragment(&[rows[0].clone(), control, rows[1].clone()]);

    let mut reader = JobReader::binary(input.as_slice());
    let seen = drain(&mut reader).expect("reads");

    assert_eq!(rows_only(&seen), rows.iter().collect::<Vec<_>>());
    assert!(matches!(
        seen.last(),
        Some(Seen::Row {
            row_index: Some(7),
            ..
        })
    ));
}

#[test]
fn a_vertical_tab_before_a_text_control_record_is_whitespace() {
    let input = b"{a=1};\x0b<row_index=7>#;{a=2};";
    let mut reader = JobReader::text(&input[..]);
    let seen = drain(&mut reader).expect("reads");

    assert_eq!(rows_only(&seen).len(), 2);
    assert!(matches!(
        seen.last(),
        Some(Seen::Row {
            row_index: Some(7),
            ..
        })
    ));
}

/// A `row_index` control record gives the number of the next row. Each row
/// after it increases the index by one with no other control record.
#[test]
fn row_index_advances_across_consecutive_rows() {
    let rows: Vec<_> = (0..4).map(|i| bin_row_str(b"n", &[b'0' + i])).collect();

    let input = fragment(&[
        bin_control_i64(b"row_index", 7),
        rows[0].clone(),
        rows[1].clone(),
        rows[2].clone(),
        bin_control_i64(b"row_index", 40),
        rows[3].clone(),
    ]);

    let mut reader = JobReader::binary(input.as_slice());
    let seen = drain(&mut reader).expect("reads");

    let indices: Vec<Option<i64>> = seen
        .iter()
        .filter_map(|s| match s {
            Seen::Row { row_index, .. } => Some(*row_index),
            Seen::KeySwitch => None,
        })
        .collect();
    assert_eq!(indices, vec![Some(7), Some(8), Some(9), Some(40)]);
}

/// A table switch starts the row numbers and the range numbers again. Stale
/// values from the table before must not go to the rows of the new table.
#[test]
fn table_switch_drops_stale_row_and_range_indices() {
    let r0 = bin_row_str(b"t", b"0");
    let r1 = bin_row_str(b"t", b"1");

    let input = fragment(&[
        bin_control_i64(b"row_index", 5),
        bin_control_i64(b"range_index", 2),
        r0.clone(),
        bin_control_i64(b"table_index", 1),
        r1.clone(),
    ]);

    let mut reader = JobReader::binary(input.as_slice());
    let seen = drain(&mut reader).expect("reads");

    assert_eq!(
        seen,
        vec![
            Seen::Row {
                table_index: 0,
                row_index: Some(5),
                range_index: Some(2),
                raw: r0,
            },
            Seen::Row {
                table_index: 1,
                row_index: None,
                range_index: None,
                raw: r1,
            },
        ]
    );
}

#[test]
fn tracks_table_index_across_switches() {
    let r0 = bin_row_str(b"t", b"0");
    let r1 = bin_row_str(b"t", b"1");
    let r2 = bin_row_str(b"t", b"2");

    let input = fragment(&[
        bin_control_i64(b"table_index", 0),
        r0.clone(),
        bin_control_i64(b"table_index", 2),
        r1.clone(),
        r2.clone(),
    ]);

    let mut reader = JobReader::binary(input.as_slice());
    let seen = drain(&mut reader).expect("reads");

    let indices: Vec<i64> = seen
        .iter()
        .filter_map(|s| match s {
            Seen::Row { table_index, .. } => Some(*table_index),
            Seen::KeySwitch => None,
        })
        .collect();
    assert_eq!(indices, vec![0, 2, 2]);
}

/// `<key_switch=%false>#` is not a group boundary.
#[test]
fn false_key_switch_is_not_a_boundary() {
    let row = bin_row_str(b"a", b"1");
    let input = fragment(&[
        row.clone(),
        bin_control_bool(b"key_switch", false),
        row.clone(),
    ]);

    let mut reader = JobReader::binary(input.as_slice());
    let seen = drain(&mut reader).expect("reads");

    assert_eq!(seen.iter().filter(|s| **s == Seen::KeySwitch).count(), 0);
    assert_eq!(rows_only(&seen).len(), 2);
}

/// The reader must ignore unknown control attributes, and they must not be
/// fatal. YTsaurus can add new ones, and a job built today must continue when
/// it gets them.
#[test]
fn unknown_control_records_are_ignored() {
    let row = bin_row_str(b"a", b"1");
    let input = fragment(&[bin_control_i64(b"some_future_attribute", 7), row.clone()]);

    let mut reader = JobReader::binary(input.as_slice());
    let seen = drain(&mut reader).expect("reads");
    assert_eq!(rows_only(&seen), vec![&row]);
}

/// The reader must give the same result for all divisions of the stream by the
/// OS. One byte for each read does a test of each possible division point,
/// also in the middle of a varint length prefix.
#[test]
fn records_split_across_reads_are_reassembled() {
    let rows: Vec<Vec<u8>> = (0..40)
        .map(|i| bin_row_str(format!("key_{i:03}").as_bytes(), &vec![b'v'; i * 7]))
        .collect();
    let input = fragment(&rows);

    for chunk in [1usize, 2, 3, 7, 64, 4096] {
        let mut reader =
            JobReader::binary(ChunkedReader::new(input.clone(), chunk)).with_buffer_size(64);
        let seen = drain(&mut reader).unwrap_or_else(|e| panic!("chunk {chunk}: {e}"));
        assert_eq!(
            rows_only(&seen),
            rows.iter().collect::<Vec<_>>(),
            "chunk size {chunk}"
        );
    }
}

/// A record larger than the full buffer must increase the buffer, and must not
/// fail.
#[test]
fn records_larger_than_the_buffer_grow_it() {
    let big = bin_row_str(b"payload", &vec![b'x'; 300_000]);
    let input = fragment(&[bin_row_str(b"a", b"1"), big.clone()]);

    let mut reader = JobReader::binary(ChunkedReader::new(input, 1024)).with_buffer_size(128);
    let seen = drain(&mut reader).expect("reads");

    assert_eq!(rows_only(&seen).len(), 2);
    assert_eq!(rows_only(&seen)[1], &big);
}

#[test]
fn interrupted_reads_are_retried() {
    let rows = vec![bin_row_str(b"a", b"1"), bin_row_str(b"a", b"2")];
    let input = fragment(&rows);

    let mut reader = JobReader::binary(InterruptingReader::new(input, 3)).with_buffer_size(64);
    let seen = drain(&mut reader).expect("EINTR must be retried, not reported");
    assert_eq!(rows_only(&seen), rows.iter().collect::<Vec<_>>());
}

/// A stream that stops in the middle of a record is an error, and not a silent
/// short read. A job that silently processes a truncated input gives an
/// incorrect output table.
#[test]
fn truncated_input_is_an_error() {
    let rows = vec![bin_row_str(b"a", b"1"), bin_row_str(b"key", b"value")];
    let full = fragment(&rows);

    // Cut in the second record.
    let cut = full.len() - 4;
    let mut reader = JobReader::binary(&full[..cut]);

    let mut events = 0;
    let err = loop {
        match reader.next_event() {
            Ok(Some(_)) => events += 1,
            Ok(None) => panic!("truncated stream reported a clean end after {events} events"),
            Err(e) => break e,
        }
    };

    assert!(
        matches!(err, JobError::TruncatedRecord { .. }),
        "expected TruncatedRecord, got {err:?}"
    );
}

#[test]
fn malformed_input_is_an_error() {
    // 0x07 is not a binary YSON marker.
    let input = vec![0x07, 0x07];
    let mut reader = JobReader::binary(input.as_slice());

    let err = reader.next_event().expect_err("must reject");
    assert!(
        matches!(err, JobError::Yson { .. }),
        "expected Yson, got {err:?}"
    );
}

/// A corrupt length prefix must not cause an out-of-memory abort.
///
/// The record declares approximately 2 GiB and has sufficient actual bytes.
/// Thus the reader continues to increase its buffer and does not get to the
/// end of the stream first. As a result, the limit stops the reader, and not
/// the truncation.
#[test]
fn absurd_record_length_hits_the_limit() {
    const LIMIT: usize = 1 << 20;

    let mut input = vec![b'{', 0x01];
    uvarint(zigzag(2 * 1024 * 1024 * 1024), &mut input);
    input.extend(std::iter::repeat_n(b'x', 2 * LIMIT));

    let mut reader = JobReader::binary(ChunkedReader::new(input, 64 * 1024))
        .with_buffer_size(64 * 1024)
        .with_max_record_bytes(LIMIT);

    let err = reader.next_event().expect_err("must refuse");
    assert!(
        matches!(err, JobError::RecordTooLarge { .. }),
        "expected RecordTooLarge, got {err:?}"
    );
}

/// A record that stops short is a truncation, which is different from the
/// limit in the test before this one.
#[test]
fn short_oversized_record_reports_truncation() {
    let mut input = vec![b'{', 0x01];
    uvarint(zigzag(2 * 1024 * 1024 * 1024), &mut input);
    input.extend_from_slice(b"abc");

    let mut reader = JobReader::binary(ChunkedReader::new(input, 64))
        .with_buffer_size(64)
        .with_max_record_bytes(1 << 20);

    let err = reader.next_event().expect_err("must refuse");
    assert!(
        matches!(err, JobError::TruncatedRecord { .. }),
        "expected TruncatedRecord, got {err:?}"
    );
}

#[test]
fn rows_deserialize_into_typed_structs() {
    #[derive(Deserialize, PartialEq, Debug)]
    struct Record<'a> {
        #[serde(borrow)]
        key: &'a str,
        count: i64,
    }

    let mut row = vec![b'{'];
    bin_string(b"key", &mut row);
    row.push(b'=');
    bin_string(b"alpha", &mut row);
    row.push(b';');
    bin_string(b"count", &mut row);
    row.push(b'=');
    bin_i64(7, &mut row);
    row.push(b'}');

    let input = fragment(&[row]);
    let mut reader = JobReader::binary(input.as_slice());

    let Some(Event::Row(r)) = reader.next_event().expect("reads") else {
        panic!("expected a row");
    };
    let parsed: Record = r.parse().expect("parses");
    assert_eq!(
        parsed,
        Record {
            key: "alpha",
            count: 7
        }
    );
}

/// Byte columns are not UTF-8. The raw bytes must come to the job with no
/// change.
#[test]
fn non_utf8_columns_survive() {
    let payload: &[u8] = &[0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0xFF];
    let row = bin_row_str(b"blob", payload);
    let input = fragment(std::slice::from_ref(&row));

    let mut reader = JobReader::binary(input.as_slice());
    let Some(Event::Row(r)) = reader.next_event().expect("reads") else {
        panic!("expected a row");
    };

    assert_eq!(r.raw(), row.as_slice());

    #[derive(Deserialize)]
    struct Blob {
        #[serde(with = "serde_bytes")]
        blob: Vec<u8>,
    }
    let parsed: Blob = r.parse().expect("parses");
    assert_eq!(parsed.blob, payload);
}

#[test]
fn text_format_streams_too() {
    let input = b"{a=1};{a=2};{a=3}";
    let mut reader = JobReader::text(&input[..]).with_buffer_size(8);
    let seen = drain(&mut reader).expect("reads");
    assert_eq!(rows_only(&seen).len(), 3);
}

#[test]
fn row_offsets_advance_through_the_stream() {
    let rows = vec![bin_row_str(b"a", b"1"), bin_row_str(b"a", b"2")];
    let input = fragment(&rows);

    let mut reader = JobReader::binary(input.as_slice());

    let Some(Event::Row(first)) = reader.next_event().expect("reads") else {
        panic!("expected a row");
    };
    let first_offset = first.offset();

    let Some(Event::Row(second)) = reader.next_event().expect("reads") else {
        panic!("expected a row");
    };
    assert_eq!(first_offset, 0);
    assert_eq!(second.offset(), (rows[0].len() + 1) as u64);
}

// ------------------------------------------------------------------- groups

fn collect_groups(input: &[u8]) -> Vec<Vec<Vec<u8>>> {
    let mut reader = JobReader::binary(input);
    let mut groups = reader.groups();
    let mut out = Vec::new();

    while let Some(mut group) = groups.next_group().expect("group reads") {
        let mut rows = Vec::new();
        while let Some(row) = group.next_row().expect("row reads") {
            rows.push(row.raw().to_vec());
        }
        out.push(rows);
    }
    out
}

#[test]
fn groups_split_on_key_switch() {
    let a = bin_row_str(b"k", b"a");
    let b = bin_row_str(b"k", b"b");
    let c = bin_row_str(b"k", b"c");

    let input = fragment(&[
        a.clone(),
        a.clone(),
        bin_control_bool(b"key_switch", true),
        b.clone(),
        bin_control_bool(b"key_switch", true),
        c.clone(),
        c.clone(),
        c.clone(),
    ]);

    assert_eq!(
        collect_groups(&input),
        vec![vec![a.clone(), a], vec![b], vec![c.clone(), c.clone(), c],]
    );
}

/// One group that contains all the input (no key switches).
#[test]
fn one_group_when_there_are_no_key_switches() {
    let row = bin_row_str(b"k", b"a");
    let input = fragment(&[row.clone(), row.clone(), row.clone()]);
    assert_eq!(
        collect_groups(&input),
        vec![vec![row.clone(), row.clone(), row]]
    );
}

#[test]
fn single_row_groups() {
    let row = bin_row_str(b"k", b"a");
    let input = fragment(&[
        row.clone(),
        bin_control_bool(b"key_switch", true),
        row.clone(),
    ]);
    assert_eq!(collect_groups(&input), vec![vec![row.clone()], vec![row]]);
}

#[test]
fn empty_input_has_no_groups() {
    assert_eq!(collect_groups(b""), Vec::<Vec<Vec<u8>>>::new());
}

/// The reader must keep the group boundary when it discards rows that the
/// caller did not read.
#[test]
fn unread_rows_are_skipped_when_advancing_groups() {
    let a = bin_row_str(b"k", b"a");
    let b = bin_row_str(b"k", b"b");

    let input = fragment(&[
        a.clone(),
        a.clone(),
        a.clone(),
        bin_control_bool(b"key_switch", true),
        b.clone(),
        b.clone(),
    ]);

    let mut reader = JobReader::binary(input.as_slice());
    let mut groups = reader.groups();

    // Read only the first row of group 1, and not the other two rows. Each
    // scope ends the borrow of its group, thus the next `next_group` call can
    // continue.
    {
        let mut group = groups.next_group().expect("reads").expect("a group");
        let first = group
            .next_row()
            .expect("reads")
            .expect("a row")
            .raw()
            .to_vec();
        assert_eq!(first, a);
    }

    // Group 2 must start in the correct position.
    {
        let mut group = groups.next_group().expect("reads").expect("a second group");
        let mut rows = Vec::new();
        while let Some(row) = group.next_row().expect("reads") {
            rows.push(row.raw().to_vec());
        }
        assert_eq!(rows, vec![b.clone(), b]);
    }

    assert!(groups.next_group().expect("reads").is_none());
}

#[test]
fn groups_work_when_split_across_reads() {
    let a = bin_row_str(b"k", b"aaaaaaaaaaaaaaaa");
    let b = bin_row_str(b"k", b"bbbbbbbbbbbbbbbb");

    let input = fragment(&[
        a.clone(),
        a.clone(),
        bin_control_bool(b"key_switch", true),
        b.clone(),
    ]);

    for chunk in [1usize, 2, 5, 17] {
        let mut reader =
            JobReader::binary(ChunkedReader::new(input.clone(), chunk)).with_buffer_size(16);
        let mut groups = reader.groups();
        let mut collected = Vec::new();
        while let Some(mut group) = groups.next_group().expect("reads") {
            let mut rows = Vec::new();
            while let Some(row) = group.next_row().expect("reads") {
                rows.push(row.raw().to_vec());
            }
            collected.push(rows);
        }
        assert_eq!(
            collected,
            vec![vec![a.clone(), a.clone()], vec![b.clone()]],
            "chunk {chunk}"
        );
    }
}

/// Two adjacent key switches are an empty group, and the reader must give an
/// empty group. If the reader gives a live group, that group reads the rows of
/// the next group with the key of the empty group. Then the caller does not
/// get the next group.
#[test]
fn an_empty_group_does_not_swallow_the_group_after_it() {
    let a = bin_row_str(b"k", b"a");
    let b = bin_row_str(b"k", b"b");

    let input = fragment(&[
        a.clone(),
        bin_control_bool(b"key_switch", true),
        bin_control_bool(b"key_switch", true),
        b.clone(),
    ]);

    assert_eq!(
        collect_groups(&input),
        vec![vec![a], vec![], vec![b]],
        "the middle group is empty and b's group survives"
    );

    // The same structure through `groups_by`: the groups that are not empty
    // keep their keys.
    let a = bin_row_str(b"k", b"a");
    let b = bin_row_str(b"k", b"b");
    let input = fragment(&[
        a,
        bin_control_bool(b"key_switch", true),
        bin_control_bool(b"key_switch", true),
        b,
    ]);
    let mut reader = JobReader::binary(input.as_slice());
    let mut groups = reader.groups_by(["k"]);

    let mut keys = Vec::new();
    while let Some(mut group) = groups.next_group().expect("group reads") {
        keys.push(group.key().bytes("k").map(<[u8]>::to_vec));
        while group.next_row().expect("row reads").is_some() {}
    }
    assert_eq!(
        keys,
        vec![Some(b"a".to_vec()), None, Some(b"b".to_vec())],
        "an empty group has no key; the groups around it keep theirs"
    );
}

/// Control records in a group must not end the group.
#[test]
fn control_records_inside_a_group_do_not_split_it() {
    let a = bin_row_str(b"k", b"a");

    let input = fragment(&[
        bin_control_i64(b"table_index", 0),
        a.clone(),
        bin_control_i64(b"row_index", 5),
        a.clone(),
        bin_control_bool(b"key_switch", true),
        a.clone(),
    ]);

    assert_eq!(
        collect_groups(&input),
        vec![vec![a.clone(), a.clone()], vec![a]]
    );
}

// ------------------------------------------------------------ reduce keys

#[test]
fn groups_by_decodes_the_reduce_key() {
    let a1 = bin_row_str(b"user", b"alice");
    let a2 = bin_row_str(b"user", b"alice");
    let b1 = bin_row_str(b"user", b"bob");

    let input = fragment(&[
        a1.clone(),
        a2.clone(),
        bin_control_bool(b"key_switch", true),
        b1.clone(),
    ]);

    let mut reader = JobReader::binary(input.as_slice());
    let mut groups = reader.groups_by(["user"]);

    let mut seen = Vec::new();
    while let Some(mut group) = groups.next_group().expect("reads") {
        let key = group.key().bytes("user").expect("key present").to_vec();
        let mut rows = 0;
        while group.next_row().expect("reads").is_some() {
            rows += 1;
        }
        seen.push((key, rows));
    }

    assert_eq!(seen, vec![(b"alice".to_vec(), 2), (b"bob".to_vec(), 1)]);
}

/// The key must stay the same when it is a byte string that is not UTF-8.
/// Reduce keys frequently are not UTF-8.
#[test]
fn a_non_utf8_reduce_key_is_preserved() {
    let key: &[u8] = &[0xDE, 0xAD, 0xBE, 0xEF];
    let input = fragment(&[bin_row_str(b"id", key)]);

    let mut reader = JobReader::binary(input.as_slice());
    let mut groups = reader.groups_by(["id"]);
    let group = groups.next_group().expect("reads").expect("a group");

    assert_eq!(group.key().bytes("id"), Some(key));
    assert_eq!(group.key().str("id"), None, "must not claim it is UTF-8");
}

#[test]
fn a_multi_column_key_keeps_every_column() {
    let mut row = vec![b'{'];
    bin_string(b"shard", &mut row);
    row.push(b'=');
    bin_i64(7, &mut row);
    row.push(b';');
    bin_string(b"user", &mut row);
    row.push(b'=');
    bin_string(b"carol", &mut row);
    row.push(b'}');

    let input = fragment(&[row]);
    let mut reader = JobReader::binary(input.as_slice());
    let mut groups = reader.groups_by(["shard", "user"]);
    let group = groups.next_group().expect("reads").expect("a group");

    assert_eq!(group.key().i64("shard"), Some(7));
    assert_eq!(group.key().str("user"), Some("carol"));
    assert_eq!(group.key().columns().len(), 2);
}

/// A key column that is absent from the row must not fail the job.
#[test]
fn a_missing_key_column_is_simply_absent() {
    let input = fragment(&[bin_row_str(b"other", b"x")]);
    let mut reader = JobReader::binary(input.as_slice());
    let mut groups = reader.groups_by(["user"]);
    let group = groups.next_group().expect("reads").expect("a group");

    assert!(group.key().is_empty());
    assert_eq!(group.key().bytes("user"), None);
}

/// `groups()` gives no key and has no cost for a key.
#[test]
fn plain_groups_carry_no_key() {
    let input = fragment(&[bin_row_str(b"user", b"alice")]);
    let mut reader = JobReader::binary(input.as_slice());
    let mut groups = reader.groups();
    let group = groups.next_group().expect("reads").expect("a group");
    assert!(group.key().is_empty());
}

/// When the caller reads the key, the row from which the key came must stay
/// available.
#[test]
fn reading_the_key_leaves_every_row_available() {
    let row = bin_row_str(b"user", b"alice");
    let input = fragment(&[row.clone(), row.clone(), row.clone()]);

    let mut reader = JobReader::binary(input.as_slice());
    let mut groups = reader.groups_by(["user"]);
    let mut group = groups.next_group().expect("reads").expect("a group");

    assert_eq!(group.key().str("user"), Some("alice"));

    let mut rows = 0;
    while group.next_row().expect("reads").is_some() {
        rows += 1;
    }
    assert_eq!(rows, 3, "the row the key came from must still be delivered");
}

#[test]
fn keys_survive_being_split_across_reads() {
    let a = bin_row_str(b"user", b"aaaaaaaaaaaaaaaa");
    let b = bin_row_str(b"user", b"bbbbbbbbbbbbbbbb");
    let input = fragment(&[a, bin_control_bool(b"key_switch", true), b]);

    for chunk in [1usize, 3, 17] {
        let mut reader =
            JobReader::binary(ChunkedReader::new(input.clone(), chunk)).with_buffer_size(16);
        let mut groups = reader.groups_by(["user"]);
        let mut keys = Vec::new();
        while let Some(mut group) = groups.next_group().expect("reads") {
            keys.push(group.key().bytes("user").expect("key").to_vec());
            while group.next_row().expect("reads").is_some() {}
        }
        assert_eq!(
            keys,
            vec![b"aaaaaaaaaaaaaaaa".to_vec(), b"bbbbbbbbbbbbbbbb".to_vec()],
            "chunk {chunk}"
        );
    }
}

// --------------------------------------------------- error classification

/// A job that puts bad rows in quarantine must have a stable cause at a small
/// cost. It must also tell "this row is bad" from "the stream is bad".
#[test]
fn errors_classify_themselves_without_formatting() {
    // A row of correct YSON that does not parse into the struct: a bad row,
    // and the job continues.
    let input = fragment(&[bin_row_str(b"a", b"1")]);
    let mut reader = JobReader::binary(input.as_slice());
    let Some(Event::Row(row)) = reader.next_event().expect("reads") else {
        panic!("expected a row");
    };

    #[derive(serde::Deserialize, Debug)]
    struct Mismatch {
        #[expect(dead_code)]
        missing_column: i64,
    }
    let err = row.parse::<Mismatch>().expect_err("must not parse");
    assert_eq!(err.kind(), "invalid_yson");
    assert!(err.is_row_local(), "a bad row must not stop the job");

    // A truncated stream: the error is not row-local, and the job must stop.
    let full = fragment(&[bin_row_str(b"key", b"value")]);
    let mut reader = JobReader::binary(&full[..full.len() - 4]);
    let err = loop {
        match reader.next_event() {
            Ok(Some(_)) => continue,
            Ok(None) => panic!("expected an error"),
            Err(e) => break e,
        }
    };
    assert_eq!(err.kind(), "truncated_record");
    assert!(
        !err.is_row_local(),
        "a truncated stream means every later row is suspect"
    );
}

/// `kind()` must not allocate or change form, because it goes into an output
/// column.
#[test]
fn error_kinds_are_stable_identifiers() {
    let mut input = vec![b'{', 0x01];
    uvarint(zigzag(1024), &mut input);
    input.extend(std::iter::repeat_n(b'x', 1024));
    let err = JobReader::binary(ChunkedReader::new(input, 64))
        .with_buffer_size(64)
        .with_max_record_bytes(256)
        .next_event()
        .expect_err("the record is over the limit");
    assert!(matches!(err, JobError::RecordTooLarge { .. }), "{err:?}");
    assert_eq!(err.kind(), "record_too_large");
    assert!(
        err.kind()
            .chars()
            .all(|c| c.is_ascii_lowercase() || c == '_'),
        "a kind is written into a table; keep it a plain identifier"
    );
}
