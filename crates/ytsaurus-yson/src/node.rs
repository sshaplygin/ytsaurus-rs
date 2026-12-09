use serde::ser::{Serialize, SerializeMap, SerializeSeq, SerializeStruct, Serializer};
use std::{borrow::Cow, collections::BTreeMap};

/// A complete YSON value: its optional attributes and its data node.
///
/// When this crate decodes a value, attributes come only from `<...>`:
/// `{"@x"=1}` is a map with the key `@x`, as [`crate::parse_value`] reads
/// it. The exception is a value that serde keeps in a buffer before it
/// decodes the value. That occurs in an untagged or internally tagged enum,
/// in an adjacently tagged enum with the content before the tag, and in a
/// `#[serde(flatten)]` field. There, a key `@x` is an attribute and `$value`
/// is the body.
#[derive(Debug, Clone, PartialEq)]
pub struct YsonValue {
    /// The optional attributes of this value.
    /// In YSON, the attributes are a map from byte strings to other YSON values.
    pub attributes: Option<BTreeMap<Vec<u8>, YsonValue>>,
    /// The data content of this YSON node.
    pub node: YsonNode,
}

impl YsonValue {
    /// Returns the node as a UTF-8 string.
    /// Returns `None` if the node is not a string or if the bytes are not correct UTF-8.
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        if let YsonNode::String(bytes) = &self.node {
            std::str::from_utf8(bytes).ok()
        } else {
            None
        }
    }

    /// Returns the node as a 64-bit signed integer.
    /// Returns `None` if the node is not an `Int64`.
    #[must_use]
    pub fn as_i64(&self) -> Option<i64> {
        if let YsonNode::Int64(v) = self.node {
            Some(v)
        } else {
            None
        }
    }

    /// Returns an attribute by its string key.
    /// Returns `None` if the value has no attributes or does not have the key.
    #[must_use]
    pub fn attr(&self, key: &str) -> Option<&YsonValue> {
        self.attributes.as_ref()?.get(key.as_bytes())
    }
}

impl<'a> std::ops::Index<&'a str> for YsonValue {
    type Output = YsonValue;

    /// Gives access to map elements or attributes with index notation.
    ///
    /// # Panics
    /// Panics if the value does not have the key or if the value is not a map.
    ///
    /// # Examples
    /// ```
    /// use ytsaurus_yson::{YsonValue, from_slice, YsonFormat};
    ///
    /// let input = b"<status=\"ok\">{id=1u}";
    /// let value: YsonValue = from_slice(input, YsonFormat::Text)?;
    ///
    /// // Access an attribute with '@' prefix
    /// assert_eq!(value["@status"].as_str(), Some("ok"));
    ///
    /// // Access a map field directly
    /// // Note: value["id"] would work if it were a map
    /// # Ok::<(), ytsaurus_yson::YsonError>(())
    /// ```
    fn index(&self, key: &'a str) -> &Self::Output {
        if let Some(attr_name) = key.strip_prefix('@') {
            return self
                .attributes
                .as_ref()
                .and_then(|a| a.get(attr_name.as_bytes()))
                .expect("Attribute not found");
        }
        if let YsonNode::Map(m) = &self.node {
            return m.get(key.as_bytes()).expect("Key not found in map");
        }
        panic!("Value is not a map");
    }
}

/// The variants of data in the YSON data model.
#[derive(Debug, Clone, PartialEq)]
pub enum YsonNode {
    /// An empty value. In text format, it is `#`.
    Entity,
    /// A boolean value (`%true` or `%false`).
    Boolean(bool),
    /// A signed 64-bit integer.
    Int64(i64),
    /// An unsigned 64-bit integer. In text format, `u` comes after it (for example, `42u`).
    Uint64(u64),
    /// A double-precision floating point number.
    Double(f64),
    /// A byte string.
    String(Vec<u8>),
    /// A list of YSON values, in `[...]`.
    List(Vec<YsonValue>),
    /// A map from byte strings to YSON values, in `{...}`.
    Map(BTreeMap<Vec<u8>, YsonValue>),
}

/// Serializes a key or a value that is a YSON string, which is an arbitrary
/// byte string.
///
/// Correct UTF-8 goes through `serialize_str`, so that text output can use
/// the identifier form without quotation marks where possible. All other
/// strings go through `serialize_bytes`, which keeps the bytes that are not
/// UTF-8. In binary format, the two paths write only
/// `0x01 + zigzag(len) + raw bytes`.
struct ByteString<'a>(&'a [u8]);

impl Serialize for ByteString<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match std::str::from_utf8(self.0) {
            Ok(s) => serializer.serialize_str(s),
            Err(_) => serializer.serialize_bytes(self.0),
        }
    }
}

/// Serializes a `BTreeMap<Vec<u8>, YsonValue>` and keeps the keys that are not UTF-8.
struct ByteKeyedMap<'a>(&'a BTreeMap<Vec<u8>, YsonValue>);

impl Serialize for ByteKeyedMap<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in self.0 {
            map.serialize_entry(&ByteString(key), value)?;
        }
        map.end()
    }
}

impl Serialize for YsonNode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            YsonNode::Entity => serializer.serialize_unit(),
            YsonNode::Boolean(v) => serializer.serialize_bool(*v),
            YsonNode::Int64(v) => serializer.serialize_i64(*v),
            YsonNode::Uint64(v) => serializer.serialize_u64(*v),
            YsonNode::Double(v) => serializer.serialize_f64(*v),
            YsonNode::String(bytes) => ByteString(bytes).serialize(serializer),
            YsonNode::List(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(item)?;
                }
                seq.end()
            }
            YsonNode::Map(entries) => ByteKeyedMap(entries).serialize(serializer),
        }
    }
}

impl Serialize for YsonValue {
    /// Makes a round trip through [`crate::to_vec`] and [`crate::from_slice`].
    ///
    /// A `BTreeMap` holds each map, so the keys come out in sorted order,
    /// not in the order of the input. Thus the round trip keeps the value,
    /// but not the byte layout.
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.attributes {
            Some(attributes) if !attributes.is_empty() => {
                // `$__yson_attributes` is the marker that tells the serializer
                // to write `<attrs>value` and not a plain map (refer to
                // `ser.rs`).
                let mut state = serializer.serialize_struct("$__yson_attributes", 2)?;
                state.serialize_field("$attributes", &ByteKeyedMap(attributes))?;
                state.serialize_field("$value", &self.node)?;
                state.end()
            }
            _ => self.node.serialize(serializer),
        }
    }
}

/// The lexical units (tokens) that the YSON lexer makes.
#[derive(Debug, Clone, PartialEq)]
pub enum Token<'a> {
    /// The bracket that starts attributes: `<`.
    BeginAttributes,
    /// The bracket that ends attributes: `>`.
    EndAttributes,
    /// The bracket that starts a list: `[`.
    BeginList,
    /// The bracket that ends a list: `]`.
    EndList,
    /// The bracket that starts a map: `{`.
    BeginMap,
    /// The bracket that ends a map: `}`.
    EndMap,

    /// A string literal, with or without quotation marks. Uses `Cow` to borrow with no copy.
    String(Cow<'a, [u8]>),
    /// A signed 64-bit integer literal.
    Int64(i64),
    /// An unsigned 64-bit integer literal.
    Uint64(u64),
    /// A floating point literal.
    Double(f64),
    /// A boolean literal.
    Boolean(bool),
    /// The entity literal: `#`.
    Entity,

    /// The separator of a key and its value: `=`.
    KeyValueSeparator,
    /// The separator of items: `;`.
    ItemSeparator,
}
