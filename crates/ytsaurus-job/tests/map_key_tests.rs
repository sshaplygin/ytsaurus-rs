//! A column holding a map whose keys are spelled `@x` or `$value` reaches the
//! job as that map.
//!
//! YSON holds attributes only inside `<...>`
//! (<https://ytsaurus.tech/docs/en/user-guide/storage/yson>), so these keys are
//! ordinary map keys; `ytsaurus_yson::parse_value` reads them that way and is
//! the reference here.

use ytsaurus_job::{Event, JobReader};
use ytsaurus_yson::{YsonFormat, YsonNode, YsonValue, parse_value, to_vec};

/// `text` in `format`, checked to carry the value `text` does.
fn encoded(text: &str, format: YsonFormat) -> Vec<u8> {
    if format == YsonFormat::Text {
        return text.as_bytes().to_vec();
    }
    let value = parse_value(text.as_bytes(), YsonFormat::Text)
        .unwrap_or_else(|e| panic!("parse_value reads {text}: {e}"))
        .value;
    let binary = to_vec(&value, YsonFormat::Binary).expect("serialises");
    assert_eq!(
        parse_value(&binary, YsonFormat::Binary)
            .expect("parse_value reads the binary form")
            .value,
        value,
        "the binary form of {text} carries the same value"
    );
    binary
}

/// A list fragment of `records`, each in `format`.
fn fragment(records: &[&str], format: YsonFormat) -> Vec<u8> {
    let mut out = Vec::new();
    for record in records {
        out.extend_from_slice(&encoded(record, format));
        out.push(b';');
    }
    out
}

fn reader(input: &[u8], format: YsonFormat) -> JobReader<&[u8]> {
    match format {
        YsonFormat::Binary => JobReader::binary(input),
        YsonFormat::Text => JobReader::text(input),
    }
}

fn reference(text: &str) -> YsonValue {
    parse_value(text.as_bytes(), YsonFormat::Text)
        .unwrap_or_else(|e| panic!("parse_value reads {text}: {e}"))
        .value
}

const FORMATS: [YsonFormat; 2] = [YsonFormat::Text, YsonFormat::Binary];

#[test]
fn a_row_value_keeps_map_keys_that_look_like_attributes() {
    let row = r#"{a={"@x"=1;"$value"=2}}"#;
    let expected = reference(row);

    let mut mismatches = Vec::new();
    for format in FORMATS {
        let input = fragment(&[row], format);
        let mut reader = reader(&input, format);
        let Some(Event::Row(read)) = reader.next_event().expect("reads") else {
            panic!("{format:?}: the record is a row");
        };
        let value = read.value();
        if value.as_ref().ok() != Some(&expected) {
            mismatches.push(format!(
                "{format:?}\n    read:     {value:?}\n    expected: {expected:?}"
            ));
        }
    }
    assert!(
        mismatches.is_empty(),
        "Row::value differs from parse_value:\n  {}",
        mismatches.join("\n  ")
    );
}

#[test]
fn a_reduce_key_keeps_map_keys_that_look_like_attributes() {
    let row = r#"{k={"@x"=1;"$value"=2};v=1}"#;
    let YsonNode::Map(columns) = reference(row).node else {
        unreachable!("the row is a map")
    };
    let expected = columns[&b"k"[..]].clone();

    let mut mismatches = Vec::new();
    for format in FORMATS {
        let input = fragment(&[row, row], format);
        let mut reader = reader(&input, format);
        let mut groups = reader.groups_by(["k"]);
        let key = match groups.next_group() {
            Ok(Some(group)) => Ok(group.key().get("k").cloned()),
            Ok(None) => panic!("{format:?}: the input has a group"),
            Err(e) => Err(e),
        };
        if !matches!(&key, Ok(Some(read)) if *read == expected) {
            mismatches.push(format!(
                "{format:?}\n    read:     {key:?}\n    expected: {expected:?}"
            ));
        }
    }
    assert!(
        mismatches.is_empty(),
        "the reduce key differs from parse_value:\n  {}",
        mismatches.join("\n  ")
    );
}

#[test]
fn an_attributed_row_whose_map_has_a_value_key_is_still_a_row() {
    // A map with attributes is a data record; only an attributed entity is a
    // control record. The body here is the map `{"$value"=#}`, not `#`.
    let row = r#"<x=1>{"$value"=#}"#;

    let mut mismatches = Vec::new();
    for format in FORMATS {
        let input = fragment(&[row], format);
        let mut reader = reader(&input, format);
        let event = match reader.next_event() {
            Ok(Some(Event::Row(read))) => format!("a row of {} bytes", read.raw().len()),
            Ok(Some(Event::KeySwitch)) => "a key switch".to_owned(),
            Ok(Some(other)) => format!("an unknown event {other:?}"),
            Ok(None) => "nothing".to_owned(),
            Err(e) => format!("an error: {e}"),
        };
        if !event.starts_with("a row") {
            mismatches.push(format!("{format:?}: {event}"));
        }
    }
    assert!(
        mismatches.is_empty(),
        "{row} was not handed to the job as a row:\n  {}",
        mismatches.join("\n  ")
    );
}

#[test]
fn an_attributed_row_with_a_key_switch_key_is_a_row_and_not_a_boundary() {
    let row = r#"<x=1>{"@key_switch"=%true}"#;

    let mut mismatches = Vec::new();
    for format in FORMATS {
        let input = fragment(&[row], format);
        let mut reader = reader(&input, format);
        let event = match reader.next_event() {
            Ok(Some(Event::Row(read))) => format!("a row of {} bytes", read.raw().len()),
            Ok(Some(Event::KeySwitch)) => "a key switch".to_owned(),
            Ok(Some(other)) => format!("an unknown event {other:?}"),
            Ok(None) => "nothing".to_owned(),
            Err(e) => format!("an error: {e}"),
        };
        if !event.starts_with("a row") {
            mismatches.push(format!("{format:?}: {event}"));
        }
    }
    assert!(
        mismatches.is_empty(),
        "{row} was not handed to the job as a row:\n  {}",
        mismatches.join("\n  ")
    );
}
