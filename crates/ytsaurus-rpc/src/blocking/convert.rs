//! The conversion between the neutral row model and the wire format.
//!
//! The interface gives names to columns. The wire gives numbers to columns
//! and resolves the numbers through a name table. All the complexity of this
//! module comes from that one difference. One module has that complexity, so
//! that it is not in many places of the client.

use bytes::Bytes;
use ytsaurus_api::{Error as ApiError, Result as ApiResult, Row, Value};

use crate::wire::{self, UnversionedValue};

/// Changes a named row into a wire row, with value numbers from `columns`.
///
/// A column that the name table does not contain is an error and not a
/// silent omission. Without the error, the row arrives at the cluster without
/// a field that the caller thinks is there.
///
/// # Errors
///
/// Returns [`ApiError::Conversion`] in these conditions:
///
/// - `columns` does not contain a column of the row.
/// - The index of a column in `columns` is more than `u16::MAX`.
/// - [`Value::to_yson`] refuses a `Value::Any`.
/// - A value has a variant that this crate has no wire type for.
pub fn row_to_wire(row: &Row, columns: &[String]) -> ApiResult<wire::Row> {
    let mut values = Vec::with_capacity(row.len());
    for (name, value) in row.columns() {
        let id = columns
            .iter()
            .position(|column| column == name)
            .ok_or_else(|| {
                ApiError::conversion(
                    "row_to_wire",
                    format!("column {name:?} is not in the name table {columns:?}"),
                )
            })?;
        let id = u16::try_from(id).map_err(|_| {
            ApiError::conversion(
                "row_to_wire",
                format!("a row cannot have more than {} columns", u16::MAX),
            )
        })?;
        values.push(UnversionedValue::new(id, to_wire_value(name, value)?));
    }
    Ok(values)
}

/// Changes a wire row into a named row, and resolves IDs through `columns`.
///
/// An ID that the name table does not contain is an error. A silent drop of
/// the column looks the same as a cluster that did not send the column.
///
/// # Errors
///
/// Returns [`ApiError::Conversion`] if `columns` has no entry for the ID of a
/// value, or if [`Value::from_yson`] refuses an `Any` or `Composite` value.
pub fn row_from_wire(row: &wire::Row, columns: &[String]) -> ApiResult<Row> {
    let mut named = Row::new();
    for value in row {
        let name = columns.get(value.id as usize).ok_or_else(|| {
            ApiError::conversion(
                "row_from_wire",
                format!(
                    "the reply used column id {} but named only {} columns",
                    value.id,
                    columns.len()
                ),
            )
        })?;
        named.set(name.clone(), from_wire_value(name, &value.value)?);
    }
    Ok(named)
}

/// Writes a `Value::Any` as [`Value::to_yson`] makes it. The value must be
/// one YSON value, binary or text, without top-level attributes and without
/// a repeated map key. The function sends it as canonical binary YSON, which
/// are the bytes that the HTTP proxy stores for it. The wire accepts all
/// length-prefixed bytes, and the cluster refuses bad bytes only after a
/// round trip.
///
/// The function sends a scalar with its type, for each column type: the
/// client has no schema. The proxy refuses a typed scalar in an `any` column
/// with 307.
fn to_wire_value(column: &str, value: &Value) -> ApiResult<wire::Value> {
    Ok(match value {
        Value::Null => wire::Value::Null,
        Value::Int64(number) => wire::Value::Int64(*number),
        Value::Uint64(number) => wire::Value::Uint64(*number),
        Value::Double(number) => wire::Value::Double(*number),
        Value::Boolean(flag) => wire::Value::Boolean(*flag),
        Value::String(bytes) => wire::Value::String(Bytes::from(bytes.clone())),
        Value::Any(_) => wire::Value::Any(Bytes::from(value.to_yson().map_err(|error| {
            ApiError::conversion(
                "row_to_wire",
                format!(
                    "refused before sending: column {column:?}: {}",
                    message(error)
                ),
            )
        })?)),
        other => {
            return Err(ApiError::conversion(
                "row_to_wire",
                format!(
                    "refused before sending: column {column:?}: this client cannot send {other:?}"
                ),
            ));
        }
    })
}

/// A wire `Any` or `Composite` is YSON. [`Value::from_yson`] reads it, as the
/// HTTP client reads the same column. A stored scalar is the scalar, and `#`
/// is null. A list or a map is binary YSON with sorted map keys.
fn from_wire_value(column: &str, value: &wire::Value) -> ApiResult<Value> {
    Ok(match value {
        wire::Value::Null => Value::Null,
        wire::Value::Int64(number) => Value::Int64(*number),
        wire::Value::Uint64(number) => Value::Uint64(*number),
        wire::Value::Double(number) => Value::Double(*number),
        wire::Value::Boolean(flag) => Value::Boolean(*flag),
        wire::Value::String(bytes) => Value::String(bytes.to_vec()),
        wire::Value::Any(bytes) | wire::Value::Composite(bytes) => Value::from_yson(bytes)
            .map_err(|error| {
                ApiError::conversion(
                    "row_from_wire",
                    format!("column {column:?} in the reply: {}", message(error)),
                )
            })?,
    })
}

/// The text of a conversion error, without its operation.
fn message(error: ApiError) -> String {
    match error {
        ApiError::Conversion { message, .. } => message,
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns() -> Vec<String> {
        vec!["key".to_owned(), "value".to_owned(), "extra".to_owned()]
    }

    #[test]
    fn a_row_round_trips_through_the_wire_model() {
        let row = Row::new()
            .with("key", 42i64)
            .with("value", "hello")
            .with("extra", None::<i64>);

        let wire_row = row_to_wire(&row, &columns()).unwrap();
        assert_eq!(wire_row[0].id, 0, "columns are numbered by the name table");
        assert_eq!(wire_row[1].id, 1);
        assert_eq!(wire_row[2].id, 2);

        assert_eq!(row_from_wire(&wire_row, &columns()).unwrap(), row);
    }

    #[test]
    fn every_value_type_survives() {
        let row = Row::new()
            .with("a", 1i64)
            .with("b", 2u64)
            .with("c", 1.5f64)
            .with("d", true)
            .with("e", vec![0xff, 0x00])
            .with("f", None::<i64>);
        let names: Vec<String> = ["a", "b", "c", "d", "e", "f"]
            .iter()
            .map(|name| (*name).to_owned())
            .collect();

        let wire_row = row_to_wire(&row, &names).unwrap();
        assert_eq!(row_from_wire(&wire_row, &names).unwrap(), row);
    }

    #[test]
    fn an_any_value_must_be_one_yson_value_in_binary_or_text() {
        let names = vec!["v".to_owned()];
        for valid in [&b"[1;2]"[..], b"{a=1}", b"\x02\x02"] {
            let row = Row::new().with("v", Value::Any(valid.to_vec()));
            assert!(row_to_wire(&row, &names).is_ok(), "{valid:?}");
        }

        for invalid in [
            &b"not a yson value"[..],
            b"[1;2",
            b"1 2",
            b"<a=1>{}",
            b"{a=1;a=2}",
        ] {
            let row = Row::new().with("v", Value::Any(invalid.to_vec()));
            let error = row_to_wire(&row, &names).unwrap_err();
            assert!(
                matches!(&error, ApiError::Conversion { message, .. }
                    if message.starts_with("refused before sending: column \"v\": Value::Any")),
                "{invalid:?}: {error:?}"
            );
            assert!(!error.is_retryable());
        }
    }

    #[test]
    fn an_any_value_is_sent_as_canonical_binary_yson() {
        let names = vec!["v".to_owned()];
        for (sent, wire_bytes) in [
            (
                &b"{b=1;a=2}"[..],
                &b"{\x01\x02a=\x02\x04;\x01\x02b=\x02\x02}"[..],
            ),
            (b" [1; 2] ", b"[\x02\x02;\x02\x04]"),
            (b"2", b"\x02\x04"),
            (b"\x02\x04", b"\x02\x04"),
        ] {
            let row = Row::new().with("v", Value::Any(sent.to_vec()));
            let wire_row = row_to_wire(&row, &names).unwrap();
            assert_eq!(
                wire_row[0].value,
                wire::Value::Any(Bytes::from_static(wire_bytes)),
                "{sent:?}"
            );
        }
    }

    #[test]
    fn a_wire_any_reads_as_the_http_client_reads_it() {
        for (stored, expected) in [
            (&b"\x02\x04"[..], Value::Int64(2)),
            (b"2", Value::Int64(2)),
            (b"#", Value::Null),
            (b"%true", Value::Boolean(true)),
            (b"\x01\x06abc", Value::String(b"abc".to_vec())),
            (
                b"{b=1;a=2}",
                Value::Any(b"{\x01\x02a=\x02\x04;\x01\x02b=\x02\x02}".to_vec()),
            ),
        ] {
            let wire_row = vec![UnversionedValue::new(
                1,
                wire::Value::Any(Bytes::from_static(stored)),
            )];
            let row = row_from_wire(&wire_row, &columns()).unwrap();
            assert_eq!(row.get("value"), Some(&expected), "{stored:?}");
        }
    }

    /// A scalar that comes from an `any` column is the scalar, and it goes
    /// back with its type. The proxy refuses that for an `any` column with
    /// 307. With `Value::to_yson` around it, the scalar goes back as the
    /// `Any` that it came from.
    #[test]
    fn a_scalar_read_from_an_any_column_is_written_back_typed_unless_wrapped() {
        let stored = wire::Value::Any(Bytes::from_static(b"\x02\x04"));
        let wire_row = vec![UnversionedValue::new(1, stored.clone())];
        let read = row_from_wire(&wire_row, &columns()).unwrap();
        assert_eq!(read.get("value"), Some(&Value::Int64(2)));

        let sent = row_to_wire(&read, &columns()).unwrap();
        assert_eq!(sent[0].value, wire::Value::Int64(2));

        let wrapped = Value::Any(read.get("value").unwrap().to_yson().unwrap());
        let sent = row_to_wire(&Row::new().with("value", wrapped), &columns()).unwrap();
        assert_eq!(sent[0].value, stored);
    }

    #[test]
    fn a_wire_any_with_a_key_that_looks_like_an_attribute_round_trips() {
        let stored = wire::Value::Any(Bytes::from_static(
            b"{\x01\x0a@type=\x01\x02x;\x01\x02v=\x02\x02}",
        ));
        let read =
            row_from_wire(&vec![UnversionedValue::new(1, stored.clone())], &columns()).unwrap();
        assert_eq!(
            read.get("value"),
            Some(&Value::Any(
                b"{\x01\x0a@type=\x01\x02x;\x01\x02v=\x02\x02}".to_vec()
            ))
        );
        let sent = row_to_wire(&read, &columns()).unwrap();
        assert_eq!(sent[0].value, stored);
    }

    #[test]
    fn a_wire_any_nested_as_deep_as_upstream_allows_reads() {
        let mut deep = vec![b'['; 256];
        deep.extend(std::iter::repeat_n(b']', 256));
        let stored = wire::Value::Any(Bytes::from(deep));
        assert!(row_from_wire(&vec![UnversionedValue::new(1, stored)], &columns()).is_ok());
    }

    #[test]
    fn a_wire_any_that_is_not_yson_is_an_error_naming_the_column() {
        let wire_row = vec![UnversionedValue::new(
            1,
            wire::Value::Any(Bytes::from_static(b"{a=")),
        )];
        let error = row_from_wire(&wire_row, &columns()).unwrap_err();
        assert!(
            matches!(&error, ApiError::Conversion { message, .. }
                if message.starts_with("column \"value\" in the reply: ")),
            "{error:?}"
        );
        assert!(!error.is_retryable());
    }

    #[test]
    fn a_column_outside_the_name_table_is_an_error_not_a_silent_drop() {
        let row = Row::new().with("key", 1i64).with("unknown", 2i64);
        let error = row_to_wire(&row, &columns()).unwrap_err();
        assert!(
            error.to_string().contains("unknown"),
            "the error must name the column: {error}"
        );
    }

    #[test]
    fn an_id_beyond_the_name_table_is_reported() {
        let wire_row = vec![UnversionedValue::new(99, wire::Value::Int64(1))];
        let error = row_from_wire(&wire_row, &columns()).unwrap_err();
        assert!(error.to_string().contains("column id 99"), "{error}");
    }

    /// `Composite` has no neutral equivalent, and its payload is YSON in the
    /// two cases. The function reads it as `Any` and does not drop it.
    #[test]
    fn a_composite_value_arrives_as_any_rather_than_vanishing() {
        let wire_row = vec![UnversionedValue::new(
            0,
            wire::Value::Composite(Bytes::from_static(b"[1;2;3]")),
        )];
        let row = row_from_wire(&wire_row, &columns()).unwrap();
        assert_eq!(
            row.get("key"),
            Some(&Value::Any(b"[\x02\x02;\x02\x04;\x02\x06]".to_vec()))
        );
    }

    #[test]
    fn doubles_keep_their_bits() {
        let names = vec!["d".to_owned()];
        for number in [0.0f64, -0.0, 1.5, f64::MIN, f64::MAX] {
            let row = Row::new().with("d", number);
            let wire_row = row_to_wire(&row, &names).unwrap();
            let back = row_from_wire(&wire_row, &names).unwrap();
            assert_eq!(
                back.get("d").unwrap().as_f64().unwrap().to_bits(),
                number.to_bits()
            );
        }
    }
}
