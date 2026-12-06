//! The row model both transports speak.
//!
//! HTTP carries rows as YSON and RPC carries them in the wire protocol, and
//! neither type belongs in an interface the other has to implement. This is the
//! meeting point: a column name, and a value from the set both formats can
//! represent.
//!
//! Column **names**, not ids. The RPC wire format numbers its values and
//! resolves them through a name table; HTTP names them directly. A caller
//! should not have to know which, so the id is an implementation detail of the
//! RPC side.

use std::collections::{BTreeMap, HashSet};
use std::fmt;

use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use ytsaurus_yson::{YsonFormat, YsonNode, YsonValue};

use crate::{Error, Result};

/// One column value.
///
/// The variants are the YTsaurus value types that survive both transports
/// unchanged. `Composite` is deliberately absent: HTTP renders it as YSON and
/// RPC as a distinct wire type, and unifying them would mean claiming a
/// round-trip this crate cannot guarantee. Use [`Value::Any`] and read the YSON.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Int64(i64),
    Uint64(u64),
    Double(f64),
    Boolean(bool),
    /// A byte string. YTsaurus strings are bytes, not text, so this is not
    /// `String`: a column may legitimately hold something that is not UTF-8.
    String(Vec<u8>),
    /// A YSON-encoded value of any shape: exactly one value, in binary or text
    /// YSON, without top-level attributes and with no map that repeats a key.
    /// [`Value::to_yson_value`] refuses anything else with [`Error::Conversion`].
    ///
    /// A read gives `Any` only for a list or a map, as binary YSON; a stored
    /// scalar reads back as the scalar ([`Value::from_yson_value`]), and a map
    /// stored with a repeated key keeps the last value.
    ///
    /// **Over RPC, send a scalar bound for an `any` column as
    /// `Value::Any(value.to_yson()?)`.** The RPC proxy refuses a typed scalar
    /// there with code 307, so a row read over RPC from such a column does not
    /// write back unchanged. HTTP accepts both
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

    /// The value as text, if it is a byte string that happens to be UTF-8.
    pub fn as_str(&self) -> Option<&str> {
        std::str::from_utf8(self.as_bytes()?).ok()
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int64(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Uint64(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Double(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Boolean(value) => Some(*value),
            _ => None,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Maps one decoded YSON value onto a column value: the mapping both
    /// transports read with.
    ///
    /// `#` is [`Value::Null`]; an integer, a double, a boolean or a string is
    /// the matching scalar; a list or a map is [`Value::Any`] holding its
    /// binary YSON, map keys sorted. Top-level attributes are dropped, as a
    /// table value cannot have them; nested ones stay in the encoding.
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
                // `YsonNode`'s `Serialize` has no failing path.
                Err(_) => Self::Null,
            },
        }
    }

    /// Parses exactly one YSON value, binary or text, and maps it with
    /// [`Value::from_yson_value`]. The result is always accepted by
    /// [`Value::to_yson`].
    ///
    /// # Errors
    ///
    /// [`Error::Conversion`] if `bytes` is not exactly one YSON value in
    /// either encoding; the message names both parse errors.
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
        Ok(Self::from_yson_value(&parse_one(bytes, "the bytes are")?.0))
    }

    /// The value as a YSON node: the mapping both transports write with. A
    /// scalar becomes its node, [`Value::Null`] becomes `#`, and
    /// [`Value::Any`] is parsed, binary first and then text. For every value
    /// [`Value::from_yson_value`] returns, this gives back the node it read,
    /// top-level attributes aside.
    ///
    /// # Errors
    ///
    /// [`Error::Conversion`] if a [`Value::Any`] is not exactly one YSON value
    /// in either encoding; has top-level attributes, empty ones included
    /// (`<a=1>{}`, `<>{}`), which the cluster refuses on both transports with
    /// "Table values cannot have top-level attributes" (observed on a local
    /// cluster); or repeats a key in a map or an attribute map at any depth
    /// (`{a=1;a=2}`), which a decoded node cannot hold.
    pub fn to_yson_value(&self) -> Result<YsonValue> {
        let node = match self {
            Self::Null => YsonNode::Entity,
            Self::Int64(number) => YsonNode::Int64(*number),
            Self::Uint64(number) => YsonNode::Uint64(*number),
            Self::Double(number) => YsonNode::Double(*number),
            Self::Boolean(flag) => YsonNode::Boolean(*flag),
            Self::String(bytes) => YsonNode::String(bytes.clone()),
            Self::Any(bytes) => {
                let (value, format) = parse_one(bytes, "Value::Any is")?;
                // The parser drops an empty `<>`, so look at the bytes too: `<`
                // is not a binary marker, and only attributes start with it.
                // Whitespace is the parser's: `\t`, `\n`, `\v`, `\f`, `\r`, space.
                let first = bytes
                    .iter()
                    .find(|byte| !matches!(byte, b'\t'..=b'\r' | b' '));
                if value.attributes.is_some() || first == Some(&b'<') {
                    return Err(Error::Conversion(
                        "Value::Any has top-level attributes, which a table value cannot have"
                            .to_owned(),
                    ));
                }
                // A decoded map keeps one value per key, so a repeated key
                // would be sent as different data than the caller wrote.
                if let Ok(RepeatedKey(Some(key))) = ytsaurus_yson::from_slice(bytes, format) {
                    return Err(Error::Conversion(format!(
                        "Value::Any repeats the key {:?} in one map, and only one of its \
                         values would be sent",
                        String::from_utf8_lossy(&key)
                    )));
                }
                return Ok(value);
            }
        };
        Ok(YsonValue {
            attributes: None,
            node,
        })
    }

    /// The value as binary YSON, from [`Value::to_yson_value`]. Canonical: map
    /// keys come out sorted.
    ///
    /// # Errors
    ///
    /// As [`Value::to_yson_value`].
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
        encode_binary(&self.to_yson_value()?)
            .map_err(|error| Error::Conversion(format!("cannot encode as binary YSON: {error}")))
    }
}

/// Parses exactly one YSON value, binary first and then text, and says which
/// encoding read it.
fn parse_one(bytes: &[u8], subject: &str) -> Result<(YsonValue, YsonFormat)> {
    match ytsaurus_yson::from_slice(bytes, YsonFormat::Binary) {
        Ok(value) => Ok((value, YsonFormat::Binary)),
        Err(binary) => match ytsaurus_yson::from_slice(bytes, YsonFormat::Text) {
            Ok(value) => Ok((value, YsonFormat::Text)),
            Err(text) => Err(Error::Conversion(format!(
                "{subject} not one YSON value (binary: {binary}; text: {text})"
            ))),
        },
    }
}

fn encode_binary(
    value: &impl serde::Serialize,
) -> std::result::Result<Vec<u8>, ytsaurus_yson::YsonError> {
    let mut serializer = ytsaurus_yson::ser::Serializer::with_buffer(Vec::new(), true);
    value.serialize(&mut serializer)?;
    Ok(serializer.into_output())
}

/// The first key a YSON value repeats within one map or one attribute map, at
/// any depth. The deserializer hands an attribute name to a map visitor with
/// an `@` in front, so a repeated attribute is reported as `@name`.
struct RepeatedKey(Option<Vec<u8>>);

impl<'de> Deserialize<'de> for RepeatedKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        deserializer.deserialize_any(RepeatedKeyVisitor)
    }
}

struct RepeatedKeyVisitor;

impl<'de> Visitor<'de> for RepeatedKeyVisitor {
    type Value = RepeatedKey;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("any YSON value")
    }

    fn visit_bool<E>(self, _: bool) -> std::result::Result<RepeatedKey, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_i64<E>(self, _: i64) -> std::result::Result<RepeatedKey, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_u64<E>(self, _: u64) -> std::result::Result<RepeatedKey, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_f64<E>(self, _: f64) -> std::result::Result<RepeatedKey, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_str<E>(self, _: &str) -> std::result::Result<RepeatedKey, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_bytes<E>(self, _: &[u8]) -> std::result::Result<RepeatedKey, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_unit<E>(self) -> std::result::Result<RepeatedKey, E> {
        Ok(RepeatedKey(None))
    }

    fn visit_seq<A: SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<RepeatedKey, A::Error> {
        let mut repeated = None;
        while let Some(RepeatedKey(found)) = seq.next_element()? {
            repeated = repeated.or(found);
        }
        Ok(RepeatedKey(repeated))
    }

    fn visit_map<A: MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<RepeatedKey, A::Error> {
        let mut seen = HashSet::new();
        let mut repeated = None;
        while let Some(Key(key)) = map.next_key()? {
            let RepeatedKey(found) = map.next_value()?;
            repeated = repeated.or(found);
            if repeated.is_none() && seen.contains(&key) {
                repeated = Some(key);
            } else {
                seen.insert(key);
            }
        }
        Ok(RepeatedKey(repeated))
    }
}

/// A map key or attribute name, as bytes.
struct Key(Vec<u8>);

impl<'de> Deserialize<'de> for Key {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct KeyVisitor;

        impl Visitor<'_> for KeyVisitor {
            type Value = Key;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a map key")
            }

            fn visit_str<E>(self, key: &str) -> std::result::Result<Key, E> {
                Ok(Key(key.as_bytes().to_vec()))
            }

            fn visit_bytes<E>(self, key: &[u8]) -> std::result::Result<Key, E> {
                Ok(Key(key.to_vec()))
            }
        }

        deserializer.deserialize_any(KeyVisitor)
    }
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

/// One row: named columns, in insertion order.
///
/// Ordered rather than a map because a key row's column order is the table's
/// key order, and a lookup that reordered the key columns would ask for a
/// different row. `BTreeMap` would silently sort them.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Row {
    columns: Vec<(String, Value)>,
}

impl Row {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a column, keeping the order it was added in.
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

    /// The columns, in order.
    pub fn columns(&self) -> &[(String, Value)] {
        &self.columns
    }

    /// The column names, in order.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|(name, _)| name.as_str())
    }

    pub fn len(&self) -> usize {
        self.columns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// The row as a map, for callers that would rather look columns up than
    /// walk them. Loses the ordering, which is why it is not the representation.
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

/// A row that may be absent.
///
/// A lookup returns one of these per key asked for, in order, and `None` means
/// the key had no row. Shortening the list instead would silently misalign
/// every answer after the missing one.
pub type MaybeRow = Option<Row>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_keeps_the_order_its_columns_were_added_in() {
        // Key order is table order; sorting would ask for a different row.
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
            Err(error @ Error::Conversion(_)) => {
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
            // What a read gives, a write takes.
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
        // A nested attribute map is a map too.
        assert_refused(
            Value::Any(b"[<a=1;a=2>3]".to_vec()).to_yson(),
            "repeats the key \"@a\"",
        );
        // The same key in two different maps is not a repeat.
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
        // `\v` is whitespace to the parser, so it must be to the check too.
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

    /// Canonical bytes of a value built without parsing anything.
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
        // Only `<...>` holds attributes; `@x` and `$value` are ordinary keys.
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
        // Attribute `a` on a map whose own key is `@a`.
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
        // Upstream counts every node, the innermost one included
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
