//! Small constructors for the YSON documents that the API uses.
//!
//! Command parameters and operation specifications are YSON maps.
//! `YsonValue` can hold all of them. But the code that makes a `YsonValue`
//! directly is long: its map keys are `Vec<u8>` and each leaf must have a
//! wrapper. These functions keep the call sites easy to read.
//!
//! The client encodes parameters with the codec of this project, not with
//! JSON. That keeps the dependency list short, and each request is a test of
//! `ytsaurus-yson` against the actual cluster.

use std::collections::BTreeMap;

use ytsaurus_yson::{YsonNode, YsonValue};

/// A YSON string.
#[must_use]
pub fn string(value: impl AsRef<[u8]>) -> YsonValue {
    YsonValue {
        attributes: None,
        node: YsonNode::String(value.as_ref().to_vec()),
    }
}

/// A YSON int64.
#[must_use]
pub fn int(value: i64) -> YsonValue {
    YsonValue {
        attributes: None,
        node: YsonNode::Int64(value),
    }
}

/// A YSON uint64.
///
/// This type is different from the YSON type of [`int`]. But on a `uint64`
/// key column the cluster accepts the two types for a value that it can
/// read. Measured: `{exact={key=[42]}}` and `{exact={key=[42u]}}` returned
/// the same row, so [`Key::from`](crate::Key)`(42_i64)` finds the row.
///
/// The important difference is the range. The maximum of `Key::from(i64)` is
/// `i64::MAX`, so it cannot give a key that is larger. Only this function
/// gets to such a row: `Key::new([yson_build::uint(u64::MAX)])` returned the
/// row with the key `18446744073709551615u`.
#[must_use]
pub fn uint(value: u64) -> YsonValue {
    YsonValue {
        attributes: None,
        node: YsonNode::Uint64(value),
    }
}

/// A YSON double.
///
/// A scheduler weight has this type: `update_operation_parameters` accepts
/// `weight=2.5`, and an int64 in its place is a different YSON value.
#[must_use]
pub fn double(value: f64) -> YsonValue {
    YsonValue {
        attributes: None,
        node: YsonNode::Double(value),
    }
}

/// A YSON boolean.
#[must_use]
pub fn boolean(value: bool) -> YsonValue {
    YsonValue {
        attributes: None,
        node: YsonNode::Boolean(value),
    }
}

/// A YSON list.
#[must_use]
pub fn list(items: impl IntoIterator<Item = YsonValue>) -> YsonValue {
    YsonValue {
        attributes: None,
        node: YsonNode::List(items.into_iter().collect()),
    }
}

/// A YSON map.
#[must_use]
pub fn map<K: AsRef<[u8]>>(entries: impl IntoIterator<Item = (K, YsonValue)>) -> YsonValue {
    let mut out = BTreeMap::new();
    for (key, value) in entries {
        out.insert(key.as_ref().to_vec(), value);
    }
    YsonValue {
        attributes: None,
        node: YsonNode::Map(out),
    }
}

/// An empty YSON map: the parameters of a command that has no parameters.
///
/// `map([])` cannot give this value. The compiler has nothing from which to
/// infer the key type. `map` gets its entries as an `impl Trait` argument,
/// so a turbofish is not permitted. But a command (for example,
/// `get_supported_features`) must send `{}` in `X-YT-Parameters`, so this
/// function is necessary.
#[must_use]
pub fn empty_map() -> YsonValue {
    YsonValue {
        attributes: None,
        node: YsonNode::Map(BTreeMap::new()),
    }
}

/// Adds attributes to a value, as in `<format=binary>yson`.
#[must_use]
pub fn with_attributes<K: AsRef<[u8]>>(
    value: YsonValue,
    attributes: impl IntoIterator<Item = (K, YsonValue)>,
) -> YsonValue {
    let mut attrs = BTreeMap::new();
    for (key, v) in attributes {
        attrs.insert(key.as_ref().to_vec(), v);
    }
    YsonValue {
        attributes: if attrs.is_empty() { None } else { Some(attrs) },
        node: value.node,
    }
}

/// `<format=binary>yson`: the format that a `ytsaurus-job` worker uses.
#[must_use]
pub fn binary_yson_format() -> YsonValue {
    with_attributes(string("yson"), [("format", string("binary"))])
}

/// Inserts an entry into a value that is a YSON map. Panics if the value is
/// not a YSON map.
///
/// A `Result` here adds text and no information at each call site, so the
/// callers keep the invariant. A builder that reads a value from `with_raw`
/// sends the value through `map_or_empty` first. The raw command functions
/// do not accept parameters that are not a YSON map, and they do that check
/// before they add an entry. A new caller must use one of those functions.
/// This function must not accept more types.
pub(crate) fn insert(target: &mut YsonValue, key: impl AsRef<[u8]>, value: YsonValue) {
    match &mut target.node {
        YsonNode::Map(m) => {
            m.insert(key.as_ref().to_vec(), value);
        }
        other => panic!("expected a dict, got {other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ytsaurus_yson::{YsonFormat, to_string};

    #[test]
    fn no_parameters_still_encodes_as_a_dict() {
        // `X-YT-Parameters` is a YSON map on each command, and also on the
        // commands that have no parameters. An empty list or no header tells
        // the proxy a different thing.
        assert_eq!(
            to_string(&empty_map(), YsonFormat::Text).expect("encodes"),
            "{}"
        );
    }

    #[test]
    fn builds_the_documents_the_api_expects() {
        let spec = map([
            ("input_table_paths", list([string("//tmp/in")])),
            ("output_table_paths", list([string("//tmp/out")])),
            (
                "mapper",
                map([
                    ("command", string("./worker")),
                    ("memory_limit", int(536_870_912)),
                ]),
            ),
        ]);

        let encoded = to_string(&spec, YsonFormat::Text).expect("encodes");
        assert!(
            encoded.contains("input_table_paths=[\"//tmp/in\"]"),
            "{encoded}"
        );
        assert!(encoded.contains("memory_limit=536870912"), "{encoded}");
    }

    #[test]
    fn format_attributes_render_as_yson_expects() {
        let encoded = to_string(&binary_yson_format(), YsonFormat::Text).expect("encodes");
        assert_eq!(encoded, "<format=binary>yson");
    }

    #[test]
    fn booleans_use_the_yson_spelling() {
        let encoded = to_string(&map([("enable", boolean(true))]), YsonFormat::Text).unwrap();
        assert_eq!(encoded, "{enable=%true}");
    }

    #[test]
    fn an_unsigned_integer_is_not_the_same_value_as_a_signed_one() {
        // YSON writes a uint64 with a `u` suffix, and the two are different
        // values in the model of this crate.
        let encoded = to_string(&map([("n", uint(42))]), YsonFormat::Text).unwrap();
        assert_eq!(encoded, "{n=42u}");
        assert_ne!(uint(42), int(42));
        // But the cluster does not make the caller select a type. Measured
        // on a table with a `uint64` key: `{exact={key=[42]}}` and
        // `{exact={key=[42u]}}` each returned the row. Only this function
        // can give a key that is larger than `i64::MAX`. `Key::from(i64)`
        // cannot get to that half of `u64`. The row with the key
        // `18446744073709551615u` came back for this text of the key.
        let encoded = to_string(&map([("n", uint(u64::MAX))]), YsonFormat::Text).unwrap();
        assert_eq!(encoded, "{n=18446744073709551615u}");
        assert!(i64::try_from(u64::MAX).is_err());
    }
}
