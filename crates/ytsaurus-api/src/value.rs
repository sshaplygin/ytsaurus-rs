//! The row model that the two transports use.
//!
//! HTTP sends rows as YSON, and RPC sends rows in the wire protocol. An
//! interface that the two transports implement cannot contain one of these
//! types. This model is the common part: a column name, and a value from the
//! set that the two formats can contain.
//!
//! The model has column **names**, not IDs. The RPC wire format gives a
//! number to each value and resolves the number through a name table. HTTP
//! names each value directly. It is not necessary for a caller to know which
//! transport it uses. Thus the ID is internal data of the RPC transport.

use std::collections::BTreeMap;
use std::fmt;

use ytsaurus_yson::{ParsedValue, YsonFormat, YsonNode, YsonValue};

use crate::{Error, Result};

/// One column value.
///
/// The variants are the YTsaurus value types that the two transports send
/// without a change. `Composite` is not a variant by design. HTTP renders it
/// as YSON, and RPC uses a different wire type. A common variant tells the
/// caller that a round trip is safe, and this crate cannot make sure that it
/// is. [`Value::Any`] with a read of the YSON is the alternative.
///
/// The enum is `#[non_exhaustive]`, thus a subsequent variant is not a
/// breaking change. A `match` that is not in this crate must have a `_` arm.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Value {
    /// No value. In YSON, it is the entity `#`.
    Null,
    /// A signed 64-bit integer.
    Int64(i64),
    /// An unsigned 64-bit integer.
    Uint64(u64),
    /// A 64-bit floating-point number.
    Double(f64),
    /// A boolean.
    Boolean(bool),
    /// A byte string. YTsaurus strings are bytes, not text, thus the type is
    /// not `String`. A column can correctly contain bytes that are not UTF-8.
    String(Vec<u8>),
    /// A YSON-encoded value of each possible shape. It is one value and no
    /// more, in binary or text YSON, without top-level attributes. No map
    /// has the same key more than one time. The nesting has a maximum of 256
    /// levels, as upstream permits. Only `<...>` contains attributes: a map
    /// key `@x` or `$value` is a key as all other keys.
    /// [`Value::to_yson_value`] gives [`Error::Conversion`] for other input.
    ///
    /// A read gives `Any` only for a list or a map, as binary YSON. A stored
    /// scalar comes back as the scalar ([`Value::from_yson_value`]). A map
    /// with the same key more than one time keeps the last value when the
    /// cluster stores it.
    ///
    /// **Through RPC, send a scalar for an `any` column as
    /// `Value::Any(value.to_yson()?)`.** The RPC proxy does not accept a typed
    /// scalar there (code 307). Thus a row that a caller read through RPC
    /// from such a column does not write back without a change. HTTP accepts
    /// the two forms
    /// ([why](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#any-columns)).
    Any(Vec<u8>),
}

impl Value {
    /// The value as a byte string, if it is one.
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::String(bytes) | Self::Any(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// The value as text, if it is a byte string that is UTF-8.
    pub fn as_str(&self) -> Option<&str> {
        std::str::from_utf8(self.as_bytes()?).ok()
    }

    /// The value as an `i64`, if it is a [`Value::Int64`]. The method does
    /// not convert a [`Value::Uint64`].
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int64(value) => Some(*value),
            _ => None,
        }
    }

    /// The value as a `u64`, if it is a [`Value::Uint64`]. The method does
    /// not convert a [`Value::Int64`].
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Uint64(value) => Some(*value),
            _ => None,
        }
    }

    /// The value as an `f64`, if it is a [`Value::Double`]. The method does
    /// not convert an integer.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Double(value) => Some(*value),
            _ => None,
        }
    }

    /// The value as a `bool`, if it is a [`Value::Boolean`].
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Boolean(value) => Some(*value),
            _ => None,
        }
    }

    /// Returns `true` if the value is [`Value::Null`].
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Converts one decoded YSON value to a column value. The two transports
    /// read with this mapping.
    ///
    /// `#` is [`Value::Null`]. An integer, a double, a boolean or a string is
    /// the scalar of the same type. A list or a map is [`Value::Any`] with its
    /// binary YSON and sorted map keys. The function drops top-level
    /// attributes, because a table value cannot have them. Nested attributes
    /// stay in the encoding.
    ///
    /// ```
    /// use ytsaurus_api::Value;
    /// use ytsaurus_yson::{YsonNode, YsonValue};
    ///
    /// let two = YsonValue { attributes: None, node: YsonNode::Int64(2) };
    /// assert_eq!(Value::from_yson_value(&two), Value::Int64(2));
    /// ```
    pub fn from_yson_value(value: &YsonValue) -> Self {
        match &value.node {
            YsonNode::Entity => Self::Null,
            YsonNode::Int64(number) => Self::Int64(*number),
            YsonNode::Uint64(number) => Self::Uint64(*number),
            YsonNode::Double(number) => Self::Double(*number),
            YsonNode::Boolean(flag) => Self::Boolean(*flag),
            YsonNode::String(bytes) => Self::String(bytes.clone()),
            YsonNode::List(_) | YsonNode::Map(_) => match encode_binary(&value.node) {
                Ok(bytes) => Self::Any(bytes),
                // The `Serialize` of `YsonNode` has no path that returns an
                // error.
                Err(_) => Self::Null,
            },
        }
    }

    /// Parses one YSON value and no more, binary or text, and converts it
    /// with [`Value::from_yson_value`]. [`Value::to_yson`] always accepts the
    /// result.
    ///
    /// # Errors
    ///
    /// [`Error::Conversion`] if `bytes` is not one YSON value and no more in
    /// one of the two encodings, or has more than 256 levels of nesting. The
    /// message names the two parse errors.
    ///
    /// ```
    /// use ytsaurus_api::Value;
    ///
    /// assert_eq!(Value::from_yson(b"\x02\x04")?, Value::Int64(2));
    /// assert_eq!(Value::from_yson(b"2")?, Value::Int64(2));
    /// assert_eq!(Value::from_yson(b"#")?, Value::Null);
    /// assert_eq!(Value::from_yson(b"{b=1;a=2}")?, Value::from_yson(b"{a=2;b=1}")?);
    /// assert_eq!(Value::from_yson(b"<a=1>[1]")?, Value::from_yson(b"[1]")?);
    /// assert!(Value::from_yson(b"1 2").is_err());
    /// # Ok::<(), ytsaurus_api::Error>(())
    /// ```
    pub fn from_yson(bytes: &[u8]) -> Result<Self> {
        Ok(Self::from_yson_value(
            &parse_one("Value::from_yson", bytes, "the bytes are")?.value,
        ))
    }

    /// The value as a YSON node. The two transports write with this mapping.
    /// A scalar becomes its node, [`Value::Null`] becomes `#`, and the method
    /// parses [`Value::Any`], binary first and then text. For each value that
    /// [`Value::from_yson_value`] returns, this method gives the node that
    /// the function read, without the top-level attributes.
    ///
    /// # Errors
    ///
    /// [`Error::Conversion`] if a [`Value::Any`] is one of these:
    /// - Not one YSON value and no more in one of the two encodings, with a
    ///   maximum of 256 levels of nesting.
    /// - A value with top-level attributes, empty attributes included
    ///   (`<a=1>{}`, `<>{}`). The cluster does not accept them on the two
    ///   transports and gives "Table values cannot have top-level attributes"
    ///   (observed on a local cluster).
    /// - A value with the same key more than one time in a map or an
    ///   attribute map, at each depth (`{a=1;a=2}`). A decoded node cannot
    ///   contain such a map.
    pub fn to_yson_value(&self) -> Result<YsonValue> {
        let node = match self {
            Self::Null => YsonNode::Entity,
            Self::Int64(number) => YsonNode::Int64(*number),
            Self::Uint64(number) => YsonNode::Uint64(*number),
            Self::Double(number) => YsonNode::Double(*number),
            Self::Boolean(flag) => YsonNode::Boolean(*flag),
            Self::String(bytes) => YsonNode::String(bytes.clone()),
            Self::Any(bytes) => {
                let parsed = parse_one("Value::to_yson_value", bytes, "Value::Any is")?;
                if parsed.top_level_attributes {
                    return Err(Error::conversion(
                        "Value::to_yson_value",
                        "Value::Any has top-level attributes, which a table value cannot have",
                    ));
                }
                // A decoded map keeps one value for each key. For a key that
                // occurs more than one time, the data that goes out is thus
                // different from the data that the caller wrote. The message
                // shows an attribute name with an `@` before it.
                if let Some(repeated) = parsed.repeated_key {
                    let prefix = if repeated.in_attributes { "@" } else { "" };
                    let key = format!("{prefix}{}", String::from_utf8_lossy(&repeated.key));
                    return Err(Error::conversion(
                        "Value::to_yson_value",
                        format!(
                            "Value::Any repeats the key {key:?} in one map, and only one of \
                             its values would be sent"
                        ),
                    ));
                }
                return Ok(parsed.value);
            }
        };
        Ok(YsonValue {
            attributes: None,
            node,
        })
    }

    /// The value as binary YSON, from [`Value::to_yson_value`]. The bytes are
    /// canonical: the map keys are sorted.
    ///
    /// # Errors
    ///
    /// The errors of [`Value::to_yson_value`].
    ///
    /// ```
    /// use ytsaurus_api::Value;
    ///
    /// assert_eq!(Value::Int64(2).to_yson()?, b"\x02\x04");
    /// let any = Value::Any(b"{b=1;a=2}".to_vec());
    /// assert_eq!(any.to_yson()?, Value::Any(b"{a=2;b=1}".to_vec()).to_yson()?);
    /// # Ok::<(), ytsaurus_api::Error>(())
    /// ```
    pub fn to_yson(&self) -> Result<Vec<u8>> {
        encode_binary(&self.to_yson_value()?).map_err(|error| {
            Error::conversion(
                "Value::to_yson",
                format!("cannot encode as binary YSON: {error}"),
            )
        })
    }
}

/// Parses one YSON value and no more, binary first and then text, and keeps
/// attributes apart from map keys. `operation` names the caller in an error.
fn parse_one(operation: &str, bytes: &[u8], subject: &str) -> Result<ParsedValue> {
    ytsaurus_yson::parse_value(bytes, YsonFormat::Binary).or_else(|binary| {
        ytsaurus_yson::parse_value(bytes, YsonFormat::Text).map_err(|text| {
            Error::conversion(
                operation,
                format!("{subject} not one YSON value (binary: {binary}; text: {text})"),
            )
        })
    })
}

fn encode_binary(
    value: &impl serde::Serialize,
) -> std::result::Result<Vec<u8>, ytsaurus_yson::YsonError> {
    let mut serializer = ytsaurus_yson::ser::Serializer::with_buffer(Vec::new(), true);
    value.serialize(&mut serializer)?;
    Ok(serializer.into_output())
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Self::Int64(value)
    }
}

impl From<u64> for Value {
    fn from(value: u64) -> Self {
        Self::Uint64(value)
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Self::Double(value)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Boolean(value)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::String(value.as_bytes().to_vec())
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Self::String(value.into_bytes())
    }
}

impl From<Vec<u8>> for Value {
    fn from(value: Vec<u8>) -> Self {
        Self::String(value)
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(value: Option<T>) -> Self {
        match value {
            Some(value) => value.into(),
            None => Self::Null,
        }
    }
}

/// One row: named columns, in the sequence in which the caller added them.
///
/// The row is a sequence and not a map. The column sequence of a key row is
/// the key sequence of the table. A lookup that changes the sequence of the
/// key columns asks for a different row. `BTreeMap` sorts the columns and
/// gives no report.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Row {
    columns: Vec<(String, Value)>,
}

impl Row {
    /// Makes a row with no columns.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a column and keeps the sequence of the additions.
    #[must_use]
    pub fn with(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.columns.push((name.into(), value.into()));
        self
    }

    /// Adds a column in place.
    pub fn set(&mut self, name: impl Into<String>, value: impl Into<Value>) {
        self.columns.push((name.into(), value.into()));
    }

    /// The value of a column, if the row has one.
    pub fn get(&self, name: &str) -> Option<&Value> {
        self.columns
            .iter()
            .find(|(column, _)| column == name)
            .map(|(_, value)| value)
    }

    /// The columns, in sequence.
    pub fn columns(&self) -> &[(String, Value)] {
        &self.columns
    }

    /// The column names, in sequence.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|(name, _)| name.as_str())
    }

    /// The number of columns. A name that the caller added two times
    /// counts two times.
    pub fn len(&self) -> usize {
        self.columns.len()
    }

    /// Returns `true` if the row has no columns.
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// The row as a map, for callers that find columns by name and do not go
    /// through them in sequence. The map does not keep the sequence, and thus
    /// the map is not the representation of the row.
    pub fn to_map(&self) -> BTreeMap<&str, &Value> {
        self.columns
            .iter()
            .map(|(name, value)| (name.as_str(), value))
            .collect()
    }
}

impl FromIterator<(String, Value)> for Row {
    fn from_iter<I: IntoIterator<Item = (String, Value)>>(iterator: I) -> Self {
        Self {
            columns: iterator.into_iter().collect(),
        }
    }
}

impl fmt::Display for Row {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("{")?;
        for (index, (name, value)) in self.columns.iter().enumerate() {
            if index > 0 {
                formatter.write_str(", ")?;
            }
            match value {
                Value::String(bytes) | Value::Any(bytes) => match std::str::from_utf8(bytes) {
                    Ok(text) => write!(formatter, "{name}={text:?}")?,
                    Err(_) => write!(formatter, "{name}=<{} bytes>", bytes.len())?,
                },
                other => write!(formatter, "{name}={other:?}")?,
            }
        }
        formatter.write_str("}")
    }
}

/// A row that is possibly absent.
///
/// A lookup returns one `MaybeRow` for each key, in the sequence of the keys.
/// `None` means that the key had no row. A shorter list puts each answer
/// after the missing one at an incorrect position and gives no report.
pub type MaybeRow = Option<Row>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_keeps_the_order_its_columns_were_added_in() {
        // The key sequence is the table sequence. A sort asks for a different
        // row.
        let row = Row::new().with("b", 2i64).with("a", 1i64).with("c", 3i64);
        assert_eq!(row.names().collect::<Vec<_>>(), ["b", "a", "c"]);
    }

    #[test]
    fn columns_are_read_by_name() {
        let row = Row::new().with("key", 42i64).with("value", "hello");
        assert_eq!(row.get("key"), Some(&Value::Int64(42)));
        assert_eq!(row.get("value").and_then(Value::as_str), Some("hello"));
        assert_eq!(row.get("absent"), None);
    }

    #[test]
    fn strings_are_bytes_and_need_not_be_utf8() {
        let row = Row::new().with("raw", vec![0xff, 0xfe]);
        assert_eq!(row.get("raw").unwrap().as_bytes(), Some(&[0xff, 0xfe][..]));
        assert_eq!(
            row.get("raw").unwrap().as_str(),
            None,
            "not UTF-8, and that is allowed"
        );
    }

    #[test]
    fn an_option_becomes_null() {
        let row = Row::new()
            .with("present", Some(1i64))
            .with("absent", None::<i64>);
        assert_eq!(row.get("present"), Some(&Value::Int64(1)));
        assert!(row.get("absent").unwrap().is_null());
    }

    #[test]
    fn display_is_readable_and_does_not_choke_on_binary() {
        let row = Row::new().with("key", 1i64).with("blob", vec![0xff, 0x00]);
        assert_eq!(row.to_string(), r#"{key=Int64(1), blob=<2 bytes>}"#);
    }

    fn assert_refused(result: Result<impl fmt::Debug>, expected: &str) {
        match result {
            Err(error @ Error::Conversion { .. }) => {
                assert!(!error.is_retryable());
                let message = error.to_string();
                assert!(message.contains(expected), "{message}");
            }
            other => panic!("expected a conversion error, got {other:?}"),
        }
    }

    #[test]
    fn every_variant_survives_the_round_trip_through_yson() {
        let values = [
            Value::Null,
            Value::Int64(-7),
            Value::Uint64(u64::MAX),
            Value::Double(1.5),
            Value::Boolean(true),
            Value::String(vec![0xff, 0x00, b'a']),
            Value::Any(b"[\x02\x02;\x02\x04]".to_vec()),
            Value::Any(b"{\x01\x02a=\x02\x04;\x01\x02b=\x02\x02}".to_vec()),
        ];
        for value in values {
            let encoded = value.to_yson().unwrap();
            assert_eq!(Value::from_yson(&encoded).unwrap(), value, "{encoded:?}");
            assert_eq!(
                Value::from_yson_value(&value.to_yson_value().unwrap()),
                value
            );
        }
    }

    #[test]
    fn scalars_read_as_scalars_in_either_encoding() {
        assert_eq!(Value::from_yson(b"\x02\x04").unwrap(), Value::Int64(2));
        assert_eq!(Value::from_yson(b"2").unwrap(), Value::Int64(2));
        assert_eq!(Value::from_yson(b"#").unwrap(), Value::Null);
        assert_eq!(Value::from_yson(b"%true").unwrap(), Value::Boolean(true));
        assert_eq!(Value::from_yson(b"3u").unwrap(), Value::Uint64(3));
        assert_eq!(Value::from_yson(b"x").unwrap(), Value::from("x"));
    }

    #[test]
    fn a_map_reads_as_binary_yson_with_sorted_keys() {
        assert_eq!(
            Value::from_yson(b"{b=1;a=2}").unwrap(),
            Value::Any(b"{\x01\x02a=\x02\x04;\x01\x02b=\x02\x02}".to_vec())
        );
    }

    #[test]
    fn a_list_reads_as_binary_yson() {
        assert_eq!(
            Value::from_yson(b"[1;2]").unwrap(),
            Value::Any(b"[\x02\x02;\x02\x04]".to_vec())
        );
    }

    #[test]
    fn top_level_attributes_on_a_read_value_are_dropped() {
        for (read, plain) in [
            (&b"<a=1>2"[..], &b"2"[..]),
            (b"<a=1>#", b"#"),
            (b"<a=1>[1]", b"[1]"),
            (b"<\x01\x02a=\x02\x02>{b=[<c=1>2]}", b"{b=[<c=1>2]}"),
        ] {
            let value = Value::from_yson(read).unwrap();
            assert_eq!(value, Value::from_yson(plain).unwrap(), "{read:?}");
            // A write accepts what a read gives.
            assert_eq!(Value::from_yson(&value.to_yson().unwrap()).unwrap(), value);
        }
        assert_eq!(
            Value::from_yson(b"<a=1>[1]").unwrap(),
            Value::Any(b"[\x02\x02]".to_vec())
        );
    }

    #[test]
    fn a_repeated_map_key_is_refused_on_write() {
        for input in [
            &b"{a=1;a=2}"[..],
            b"{\x01\x02a=\x02\x02;\x01\x02a=\x02\x04}",
            b"[1;{b=2;a=1;a=2}]",
            b"{x={a=1;a=2}}",
        ] {
            assert_refused(
                Value::Any(input.to_vec()).to_yson_value(),
                "Value::Any repeats the key \"a\" in one map",
            );
            assert_refused(Value::Any(input.to_vec()).to_yson(), "repeats the key");
        }
        // A nested attribute map is also a map.
        assert_refused(
            Value::Any(b"[<a=1;a=2>3]".to_vec()).to_yson(),
            "repeats the key \"@a\"",
        );
        // The same key in two different maps is permitted.
        assert!(
            Value::Any(b"{a=1;b={a=2};c=[{a=3};{a=4}]}".to_vec())
                .to_yson()
                .is_ok()
        );
    }

    #[test]
    fn a_repeated_map_key_read_keeps_the_last_value() {
        assert_eq!(
            Value::from_yson(b"{a=1;a=2}").unwrap(),
            Value::Any(b"{\x01\x02a=\x02\x04}".to_vec())
        );
    }

    #[test]
    fn any_in_text_is_written_as_canonical_binary() {
        assert_eq!(
            Value::Any(b"{b=1;a=2}".to_vec()).to_yson().unwrap(),
            b"{\x01\x02a=\x02\x04;\x01\x02b=\x02\x02}"
        );
        assert_eq!(Value::Any(b"#".to_vec()).to_yson().unwrap(), b"#");
        assert_eq!(Value::Null.to_yson().unwrap(), b"#");
    }

    #[test]
    fn any_with_nested_attributes_is_accepted() {
        assert!(Value::Any(b"[<a=1>2]".to_vec()).to_yson().is_ok());
    }

    #[test]
    fn invalid_yson_is_a_conversion_error() {
        for input in [&b""[..], b"{a=", b"1 2", b"\x02"] {
            assert_refused(Value::from_yson(input), "not one YSON value (binary: ");
            assert_refused(
                Value::Any(input.to_vec()).to_yson_value(),
                "Value::Any is not one YSON value (binary: ",
            );
            assert_refused(Value::Any(input.to_vec()).to_yson(), "; text: ");
        }
    }

    #[test]
    fn any_with_top_level_attributes_is_refused() {
        // The parser reads `\v` as whitespace, thus the check must also.
        for input in [&b"<a=1>{}"[..], b"<a=1>2", b"<>[1]", b" <>1", b"\x0b<>[1]"] {
            assert_refused(
                Value::Any(input.to_vec()).to_yson_value(),
                "top-level attributes",
            );
            assert_refused(Value::Any(input.to_vec()).to_yson(), "top-level attributes");
        }
    }

    fn plain(node: YsonNode) -> YsonValue {
        YsonValue {
            attributes: None,
            node,
        }
    }

    fn map(entries: &[(&[u8], YsonValue)]) -> YsonValue {
        plain(YsonNode::Map(
            entries
                .iter()
                .map(|(key, value)| (key.to_vec(), value.clone()))
                .collect(),
        ))
    }

    /// The canonical bytes of a value that the test makes without a parser.
    fn canonical(value: &YsonValue) -> Vec<u8> {
        match Value::from_yson_value(value) {
            Value::Any(bytes) => bytes,
            other => panic!("expected a list or a map, got {other:?}"),
        }
    }

    fn nested_lists(depth: usize, innermost: &[u8]) -> Vec<u8> {
        let mut bytes = vec![b'['; depth];
        bytes.extend_from_slice(innermost);
        bytes.extend(std::iter::repeat_n(b']', depth));
        bytes
    }

    #[test]
    fn map_keys_that_look_like_attributes_are_plain_keys() {
        // Only `<...>` contains attributes. `@x` and `$value` are keys as all
        // other keys.
        let x = || plain(YsonNode::String(b"x".to_vec()));
        let int = |value| plain(YsonNode::Int64(value));
        let cases = [
            (
                &b"{\"@timestamp\"=1;msg=x}"[..],
                map(&[(b"@timestamp", int(1)), (b"msg", x())]),
            ),
            (b"{\"@type\"=x}", map(&[(b"@type", x())])),
            (b"{\x01\x0a@type=\x01\x02x}", map(&[(b"@type", x())])),
            (b"{\"$value\"=1}", map(&[(b"$value", int(1))])),
            (
                b"{\"$value\"=1;a=2}",
                map(&[(b"$value", int(1)), (b"a", int(2))]),
            ),
            (
                b"[{\"@type\"=x;v=1}]",
                plain(YsonNode::List(vec![map(&[
                    (b"@type", x()),
                    (b"v", int(1)),
                ])])),
            ),
        ];
        for (input, expected) in cases {
            let expected = canonical(&expected);
            assert_eq!(
                Value::from_yson(input).unwrap(),
                Value::Any(expected.clone()),
                "read {input:?}"
            );
            assert_eq!(
                Value::Any(input.to_vec()).to_yson().unwrap(),
                expected,
                "write {input:?}"
            );
        }
    }

    #[test]
    fn an_attribute_and_a_map_key_of_the_same_name_are_not_a_repeat() {
        // Attribute `a` on a map that has the key `@a`.
        let input = b"[<a=1>{\"@a\"=2}]";
        let attributed = YsonValue {
            attributes: Some(BTreeMap::from([(b"a".to_vec(), plain(YsonNode::Int64(1)))])),
            node: YsonNode::Map(BTreeMap::from([(
                b"@a".to_vec(),
                plain(YsonNode::Int64(2)),
            )])),
        };
        let expected = canonical(&plain(YsonNode::List(vec![attributed])));
        assert_eq!(Value::Any(input.to_vec()).to_yson().unwrap(), expected);
        assert_eq!(Value::from_yson(input).unwrap(), Value::Any(expected));
    }

    #[test]
    fn top_level_attributes_after_a_comment_are_refused() {
        for input in [&b"/* c */<>1"[..], b"/**/ <a=1>[1]", b"// c\n<>{}"] {
            assert_refused(
                Value::Any(input.to_vec()).to_yson_value(),
                "top-level attributes",
            );
            assert_refused(Value::Any(input.to_vec()).to_yson(), "top-level attributes");
        }
    }

    #[test]
    fn nesting_is_limited_at_the_upstream_256_levels() {
        // Upstream counts each node, the innermost node included
        // (`yt/yt/core/yson/parser_detail.h:171-177`, limit 256 from
        // `public.h:72-75`, at b335ac71193e69d9e943a4d8d7dc971121331e8c).
        for input in [nested_lists(256, b""), nested_lists(255, b"1")] {
            assert!(Value::from_yson(&input).is_ok(), "read {}", input.len());
            assert!(
                Value::Any(input.clone()).to_yson().is_ok(),
                "write {}",
                input.len()
            );
        }
        for input in [nested_lists(257, b""), nested_lists(256, b"1")] {
            assert!(Value::from_yson(&input).is_err(), "read {}", input.len());
            assert!(
                Value::Any(input.clone()).to_yson().is_err(),
                "write {}",
                input.len()
            );
        }
    }

    #[test]
    fn accessors_report_the_wrong_type_as_absent() {
        let value = Value::Int64(1);
        assert_eq!(value.as_i64(), Some(1));
        assert_eq!(value.as_u64(), None);
        assert_eq!(value.as_str(), None);
        assert!(!value.is_null());
    }
}
