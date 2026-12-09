//! A map key with the form `@x` or `$value` is a map key.
//!
//! YSON holds attributes only in `<...>`
//! (<https://ytsaurus.tech/docs/en/user-guide/storage/yson>), so
//! `{"@type"=x}` is a map with one key. [`parse_value`] reads it as such.
//! These tests make sure that each serde path that gives a [`YsonValue`]
//! gives the same answer, in text and in binary.

use serde::Deserialize;
use ytsaurus_yson::{
    StreamDeserializer, YsonFormat, YsonNode, YsonValue, from_slice, parse_value, to_vec,
};

/// `text` as binary YSON. The function makes sure that it has the same value.
fn binary_of(text: &str) -> Vec<u8> {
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

/// `from_slice::<YsonValue>` reads each of `texts`, and its binary form, as
/// [`parse_value`] does. The function reports each difference, not only the
/// first.
fn assert_read_as_parse_value(texts: &[&str]) {
    let mut mismatches = Vec::new();
    for text in texts {
        let expected = parse_value(text.as_bytes(), YsonFormat::Text)
            .unwrap_or_else(|e| panic!("parse_value reads {text}: {e}"))
            .value;
        let binary = binary_of(text);

        for (format, bytes) in [
            (YsonFormat::Text, text.as_bytes()),
            (YsonFormat::Binary, binary.as_slice()),
        ] {
            let read = from_slice::<YsonValue>(bytes, format);
            if read.as_ref().ok() != Some(&expected) {
                mismatches.push(format!(
                    "{format:?} {text}\n    read:     {read:?}\n    expected: {expected:?}"
                ));
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "from_slice::<YsonValue> differs from parse_value:\n  {}",
        mismatches.join("\n  ")
    );
}

fn map_of(value: &YsonValue) -> &std::collections::BTreeMap<Vec<u8>, YsonValue> {
    match &value.node {
        YsonNode::Map(map) => map,
        other => panic!(
            "expected a map, got {other:?} (attributes {:?})",
            value.attributes
        ),
    }
}

#[test]
fn a_map_key_that_looks_like_an_attribute_is_a_key() {
    for (format, bytes) in [
        (YsonFormat::Text, br#"{"@type"=x}"#.to_vec()),
        (YsonFormat::Binary, binary_of(r#"{"@type"=x}"#)),
    ] {
        let value: YsonValue = from_slice(&bytes, format).expect("reads");
        assert_eq!(
            value.attributes, None,
            "{format:?}: no <...>, no attributes"
        );
        assert_eq!(
            map_of(&value)[&b"@type"[..]].as_str(),
            Some("x"),
            "{format:?}"
        );
    }
}

#[test]
fn a_value_key_alone_is_a_key() {
    for (format, bytes) in [
        (YsonFormat::Text, br#"{"$value"=1}"#.to_vec()),
        (YsonFormat::Binary, binary_of(r#"{"$value"=1}"#)),
    ] {
        let value: YsonValue = from_slice(&bytes, format).expect("reads");
        assert_eq!(
            map_of(&value)[&b"$value"[..]].as_i64(),
            Some(1),
            "{format:?}"
        );
    }
}

#[test]
fn attribute_like_keys_alone_read_as_parse_value_reads_them() {
    assert_read_as_parse_value(&[r#"{"@x"=1}"#, r#"{"@type"=x}"#, r#"{"$value"=1}"#]);
}

#[test]
fn attribute_like_keys_beside_ordinary_keys_read_as_parse_value_reads_them() {
    assert_read_as_parse_value(&[
        r#"{"@x"=1;a=2}"#,
        r#"{"$value"=1;a=2}"#,
        r#"{"@type"="x";"$value"=1;v=2}"#,
    ]);
}

#[test]
fn attribute_like_keys_nested_in_lists_and_maps_read_as_parse_value_reads_them() {
    assert_read_as_parse_value(&[
        r#"[{"@x"=1};{"$value"=2};{"@type"=x;v=3}]"#,
        r#"{outer={"@type"="x";"$value"=1;v=2}}"#,
        r#"{a={b=[{"@x"=1}]}}"#,
    ]);
}

#[test]
fn attribute_like_keys_in_the_body_of_an_attributed_map_stay_keys() {
    // `a` is an attribute. `@x`, `$value` and `b` are keys of the body.
    assert_read_as_parse_value(&[
        r#"<a=1>{"@x"=2;b=3}"#,
        r#"<a=1>{"$value"=2}"#,
        r#"<a=1>{"@type"="x";"$value"=1;v=2}"#,
    ]);
}

#[test]
fn an_attribute_value_whose_map_has_attribute_like_keys_keeps_them_as_keys() {
    assert_read_as_parse_value(&[r#"<a={"@x"=1}>5"#, r#"<a={"$value"=1;b=2}>#"#]);
}

#[test]
fn a_yson_value_inside_a_typed_struct_keeps_its_map_keys() {
    #[derive(Debug, Deserialize)]
    struct Envelope {
        value: YsonValue,
    }

    let inner = r#"{"@type"="x";"$value"=1;v=2}"#;
    let expected = parse_value(inner.as_bytes(), YsonFormat::Text)
        .expect("parse_value reads it")
        .value;
    let text = format!("{{value={inner}}}");
    let binary = binary_of(&text);

    for (format, bytes) in [
        (YsonFormat::Text, text.as_bytes()),
        (YsonFormat::Binary, binary.as_slice()),
    ] {
        let read = from_slice::<Envelope>(bytes, format);
        assert_eq!(
            read.as_ref().ok().map(|envelope| &envelope.value),
            Some(&expected),
            "{format:?}: {read:?}"
        );
    }
}

#[test]
fn a_stream_of_yson_values_keeps_its_map_keys() {
    let rows = [r#"{"@type"=x;v=2}"#, r#"{"$value"=1;v=2}"#];
    let mut fragment = Vec::new();
    for row in rows {
        fragment.extend_from_slice(&binary_of(row));
        fragment.push(b';');
    }

    let mut stream = StreamDeserializer::<YsonValue>::new(&fragment, true);
    for row in rows {
        let expected = parse_value(row.as_bytes(), YsonFormat::Text)
            .expect("parse_value reads it")
            .value;
        let read = stream.next_item();
        assert_eq!(
            read.as_ref().ok().and_then(Option::as_ref),
            Some(&expected),
            "row {row}: {read:?}"
        );
    }
}

#[test]
fn a_struct_field_named_for_an_attribute_still_reads_the_attribute() {
    #[derive(Debug, Deserialize, PartialEq)]
    struct Control {
        #[serde(rename = "@table_index")]
        table_index: i64,
    }

    let text = "<table_index=1>#";
    for (format, bytes) in [
        (YsonFormat::Text, text.as_bytes().to_vec()),
        (YsonFormat::Binary, binary_of(text)),
    ] {
        let control: Control = from_slice(&bytes, format)
            .unwrap_or_else(|e| panic!("{format:?}: reads the attribute: {e}"));
        assert_eq!(control, Control { table_index: 1 }, "{format:?}");
    }
}
