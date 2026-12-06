//! `Row::parse` takes a newtype struct from its inner value, and an
//! `Option<YsonValue>` column with the value's own attributes.

use serde::Deserialize;
use ytsaurus_job::{Event, JobReader};
use ytsaurus_yson::{YsonFormat, YsonValue, parse_value, to_vec};

#[derive(Deserialize, Debug, PartialEq)]
struct UserId(i64);

#[derive(Deserialize, Debug, PartialEq)]
struct Row {
    id: UserId,
    note: Option<YsonValue>,
}

fn reference(text: &str) -> YsonValue {
    parse_value(text.as_bytes(), YsonFormat::Text)
        .unwrap_or_else(|e| panic!("parse_value reads {text}: {e}"))
        .value
}

#[test]
fn a_row_parses_newtype_columns_and_attributed_optional_columns() {
    let rows = [r#"{id=5;note=<lang="en">"hi"}"#, "{id=6;note=<a=1>#}"];
    let expected = [
        Row {
            id: UserId(5),
            note: Some(reference(r#"<lang="en">"hi""#)),
        },
        Row {
            id: UserId(6),
            note: None,
        },
    ];
    for format in [YsonFormat::Text, YsonFormat::Binary] {
        let mut input = Vec::new();
        for row in rows {
            match format {
                YsonFormat::Text => input.extend_from_slice(row.as_bytes()),
                YsonFormat::Binary => {
                    input.extend(to_vec(&reference(row), format).expect("serialises"));
                }
            }
            input.push(b';');
        }
        let mut reader = match format {
            YsonFormat::Text => JobReader::text(&input[..]),
            YsonFormat::Binary => JobReader::binary(&input[..]),
        };
        for want in &expected {
            let Some(Event::Row(row)) = reader.next_event().expect("reads") else {
                panic!("{format:?}: the record is a row");
            };
            assert_eq!(&row.parse::<Row>().expect("parses"), want, "{format:?}");
        }
    }
}
