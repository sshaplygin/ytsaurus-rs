//! `Option<T>` and newtype structs through the `Deserializer` of this crate.
//!
//! On a value that is not `#`, `Option<T>` gives `Some` of the result of `T`
//! on the same bytes, with the same attributes and errors. `#` and
//! `<attrs>#` are `None` for each `T`. A newtype struct reads its inner
//! value, which is the form that the serializer writes. Each check runs on
//! text YSON and on binary YSON.

use serde::de::{self, DeserializeOwned, Deserializer as _, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::Debug;
use ytsaurus_yson::{
    StreamDeserializer, WithAttributes, YsonError, YsonFormat, YsonNode, YsonValue, from_slice,
    to_vec,
};

const FORMATS: [YsonFormat; 2] = [YsonFormat::Text, YsonFormat::Binary];

// ---------------------------------------------------------------------------
// Encoding helpers
// ---------------------------------------------------------------------------

fn push_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn push_zigzag(out: &mut Vec<u8>, v: i64) {
    push_varint(out, ((v << 1) ^ (v >> 63)) as u64);
}

fn push_binary_string(out: &mut Vec<u8>, s: &[u8]) {
    out.push(0x01);
    push_zigzag(out, i64::try_from(s.len()).expect("short string"));
    out.extend_from_slice(s);
}

/// Writes a text document again, token by token, with binary scalars.
/// Strings, integers and booleans become their binary markers, and structural
/// bytes are the same in the two formats. The function reads only the subset
/// of text YSON that these tests use (no escapes, no doubles). It accepts
/// incorrect documents and correct documents.
fn to_binary(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        match c {
            b'<' | b'>' | b'[' | b']' | b'{' | b'}' | b'=' | b';' | b'#' => {
                out.push(c);
                i += 1;
            }
            b' ' => i += 1,
            b'"' => {
                let len = bytes[i + 1..]
                    .iter()
                    .position(|&b| b == b'"')
                    .expect("closing quote");
                push_binary_string(&mut out, &bytes[i + 1..i + 1 + len]);
                i += len + 2;
            }
            b'%' => {
                if bytes[i..].starts_with(b"%true") {
                    out.push(0x05);
                    i += 5;
                } else if bytes[i..].starts_with(b"%false") {
                    out.push(0x04);
                    i += 6;
                } else {
                    panic!("unsupported literal at {i} in {text}");
                }
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                let digits = &text[start..i];
                if bytes.get(i) == Some(&b'u') {
                    out.push(0x06);
                    push_varint(&mut out, digits.parse().expect("uint64"));
                    i += 1;
                } else {
                    out.push(0x02);
                    push_zigzag(&mut out, digits.parse().expect("int64"));
                }
            }
            _ if c.is_ascii_alphabetic() || c == b'_' => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                push_binary_string(&mut out, &bytes[start..i]);
            }
            _ => panic!("unsupported byte {c:#04x} at {i} in {text}"),
        }
    }
    out
}

/// `text` in `format`.
fn encode(text: &str, format: YsonFormat) -> Vec<u8> {
    match format {
        YsonFormat::Text => text.as_bytes().to_vec(),
        YsonFormat::Binary => to_binary(text),
        _ => unreachable!("the tests run text and binary"),
    }
}

fn read<T: DeserializeOwned>(text: &str, format: YsonFormat) -> Result<T, YsonError> {
    from_slice(&encode(text, format), format)
}

fn yv(text: &str) -> YsonValue {
    from_slice(text.as_bytes(), YsonFormat::Text).expect("valid YSON")
}

/// `Option<T>` on `text` is `Some` of `T` on `text`, or the same error.
fn assert_option_is_some_of_plain<T>(text: &str)
where
    T: DeserializeOwned + PartialEq + Debug,
{
    for format in FORMATS {
        let plain = read::<T>(text, format);
        let wrapped = read::<Option<T>>(text, format);
        assert_eq!(
            wrapped,
            plain.map(Some),
            "Option<{}> on {text:?} ({format:?})",
            std::any::type_name::<T>()
        );
    }
}

fn assert_none<T>(text: &str)
where
    T: DeserializeOwned + PartialEq + Debug,
{
    for format in FORMATS {
        assert_eq!(
            read::<Option<T>>(text, format),
            Ok(None),
            "Option<{}> on {text:?} ({format:?})",
            std::any::type_name::<T>()
        );
    }
}

/// Runs `check` on a 16 MiB stack. In a build without optimization, serde
/// recursion of 256 levels uses more stack than the 2 MiB of a test thread.
fn on_a_large_stack(check: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(check)
        .expect("spawns")
        .join()
        .expect("the check passes");
}

fn nested(open: &str, inner: &str, close: &str, depth: usize) -> String {
    format!("{}{inner}{}", open.repeat(depth), close.repeat(depth))
}

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

type Attrs = BTreeMap<String, i64>;

/// A scalar with its attributes as `@` fields.
#[derive(Deserialize, Debug, PartialEq)]
struct Attributed {
    #[serde(rename = "@a")]
    a: Option<i64>,
    #[serde(rename = "$value")]
    value: i64,
}

/// A map body with a necessary attribute.
#[derive(Deserialize, Debug, PartialEq)]
struct AttributedMap {
    #[serde(rename = "@a")]
    a: i64,
    x: i64,
}

/// An `@` field with a value that can have attributes of its own.
#[derive(Deserialize, Debug, PartialEq)]
struct AttributeOfAnyValue {
    #[serde(rename = "@a")]
    a: Option<YsonValue>,
    #[serde(rename = "$value")]
    value: i64,
}

#[derive(Deserialize, Debug, PartialEq)]
struct Row {
    v: Option<YsonValue>,
}

#[derive(Deserialize, Debug, PartialEq)]
struct AttrsWithAnyValue {
    a: Option<YsonValue>,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
struct User {
    name: String,
    age: u32,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
struct WI(i64);

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
struct W(YsonValue);

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
struct WV(Vec<i64>);

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
struct WS(String);

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
struct WO(Option<i64>);

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
struct WU(User);

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
struct WA(Attrs);

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
struct HoldsNewtypes {
    id: WI,
    tags: Vec<WI>,
    maybe: Option<WI>,
    by_name: BTreeMap<String, WI>,
    any: W,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
struct Pair(i64, i64);

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
struct Unit;

#[derive(Deserialize, Debug, PartialEq)]
enum Variant {
    V(YsonValue),
}

/// A list tree with optional elements: each level reads through `Option`.
#[derive(Debug, PartialEq)]
enum OptTree {
    Leaf(i64),
    List(Vec<Option<OptTree>>),
}

/// The same tree with no `Option`. `#` is a leaf of its own.
#[derive(Debug, PartialEq)]
enum PlainTree {
    Leaf(i64),
    Entity,
    List(Vec<PlainTree>),
}

macro_rules! tree_deserialize {
    ($tree:ident, $elem:ty, $entity:expr) => {
        impl<'de> Deserialize<'de> for $tree {
            fn deserialize<D: de::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                struct V;
                impl<'de> Visitor<'de> for V {
                    type Value = $tree;
                    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                        f.write_str("a list tree")
                    }
                    fn visit_i64<E: de::Error>(self, v: i64) -> Result<$tree, E> {
                        Ok($tree::Leaf(v))
                    }
                    fn visit_unit<E: de::Error>(self) -> Result<$tree, E> {
                        $entity.ok_or_else(|| E::custom("unexpected entity"))
                    }
                    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<$tree, A::Error> {
                        let mut items = Vec::new();
                        while let Some(item) = seq.next_element::<$elem>()? {
                            items.push(item);
                        }
                        Ok($tree::List(items))
                    }
                }
                d.deserialize_seq(V)
            }
        }
    };
}

tree_deserialize!(OptTree, Option<OptTree>, None::<OptTree>);
tree_deserialize!(PlainTree, PlainTree, Some(PlainTree::Entity));

// ---------------------------------------------------------------------------
// Tests of the encoding helper
// ---------------------------------------------------------------------------

#[test]
fn to_binary_writes_binary_scalars() {
    assert_eq!(to_binary("5"), [0x02, 0x0a]);
    assert_eq!(to_binary("-1"), [0x02, 0x01]);
    assert_eq!(to_binary("3u"), [0x06, 0x03]);
    assert_eq!(to_binary("%true"), [0x05]);
    assert_eq!(to_binary("ab"), [0x01, 0x04, b'a', b'b']);
    assert_eq!(to_binary("\"a b\""), [0x01, 0x06, b'a', b' ', b'b']);
    assert_eq!(
        to_binary("<a=1>[x;#]"),
        [
            b'<', 0x01, 0x02, b'a', b'=', 0x02, 0x02, b'>', b'[', 0x01, 0x02, b'x', b';', b'#',
            b']'
        ]
    );
    let text = "<a=1;b=<c=%true>\"s t\">{x=[1;-2;3u];y=#}";
    assert_eq!(
        from_slice::<YsonValue>(&to_binary(text), YsonFormat::Binary),
        Ok(yv(text))
    );
}

// ---------------------------------------------------------------------------
// Option<T> keeps the attributes of the value
// ---------------------------------------------------------------------------

#[test]
fn option_of_yson_value_keeps_attributes() {
    for text in [
        "<a=1>5",
        "<a=1>\"s\"",
        "<a=1>{x=<b=2>3}",
        "<a=1>[1;<c=3>2]",
        "<a=1;a=2>5",
        "<>5",
        "<a=<b=1>2>%true",
    ] {
        assert_option_is_some_of_plain::<YsonValue>(text);
    }
    let read: Option<YsonValue> = read("<a=1>5", YsonFormat::Text).unwrap();
    assert_eq!(read.unwrap().attr("a"), Some(&yv("1")));
}

#[test]
fn option_of_with_attributes_keeps_attributes() {
    for text in ["<a=1>5", "<a=1;b=2>-3", "<>5", "5"] {
        assert_option_is_some_of_plain::<WithAttributes<i64, Attrs>>(text);
        assert_option_is_some_of_plain::<WithAttributes<YsonValue, Attrs>>(text);
    }
    for format in FORMATS {
        assert_eq!(
            read::<Option<WithAttributes<i64, Attrs>>>("<a=1>5", format),
            Ok(Some(WithAttributes {
                attributes: BTreeMap::from([("a".to_string(), 1)]),
                value: 5
            })),
            "{format:?}"
        );
    }
}

#[test]
fn option_of_struct_with_attribute_fields_keeps_attributes() {
    assert_option_is_some_of_plain::<Attributed>("<a=1>5");
    assert_option_is_some_of_plain::<AttributedMap>("<a=1>{x=2}");
    assert_option_is_some_of_plain::<AttributeOfAnyValue>("<a=<x=1>5>1");
    for format in FORMATS {
        assert_eq!(
            read::<Option<Attributed>>("<a=1>5", format),
            Ok(Some(Attributed {
                a: Some(1),
                value: 5
            })),
            "{format:?}"
        );
        assert_eq!(
            read::<Option<AttributedMap>>("<a=1>{x=2}", format),
            Ok(Some(AttributedMap { a: 1, x: 2 })),
            "{format:?}"
        );
    }
}

#[test]
fn option_of_yson_value_keeps_attributes_inside_containers() {
    for format in FORMATS {
        assert_eq!(
            read::<Row>("{v=<a=1>5}", format),
            Ok(Row {
                v: Some(yv("<a=1>5"))
            }),
            "struct field, {format:?}"
        );
        assert_eq!(
            read::<BTreeMap<String, Option<YsonValue>>>("{k=<a=1>5;n=#;e=<a=1>#}", format),
            Ok(BTreeMap::from([
                ("k".to_string(), Some(yv("<a=1>5"))),
                ("n".to_string(), None),
                ("e".to_string(), None),
            ])),
            "map value, {format:?}"
        );
        assert_eq!(
            read::<Vec<Option<YsonValue>>>("[<a=1>5;#;<b=2>#;6]", format),
            Ok(vec![Some(yv("<a=1>5")), None, None, Some(yv("6"))]),
            "list element, {format:?}"
        );
        assert_eq!(
            read::<WithAttributes<i64, BTreeMap<String, Option<YsonValue>>>>(
                "<a=<x=1>5;b=#>1",
                format
            ),
            Ok(WithAttributes {
                attributes: BTreeMap::from([
                    ("a".to_string(), Some(yv("<x=1>5"))),
                    ("b".to_string(), None),
                ]),
                value: 1
            }),
            "attribute value, {format:?}"
        );
        assert_eq!(
            read::<WithAttributes<i64, AttrsWithAnyValue>>("<a=<x=1>5>1", format),
            Ok(WithAttributes {
                attributes: AttrsWithAnyValue {
                    a: Some(yv("<x=1>5"))
                },
                value: 1
            }),
            "typed attribute struct, {format:?}"
        );
        assert_eq!(
            read::<AttributeOfAnyValue>("<a=<x=1>5>1", format),
            Ok(AttributeOfAnyValue {
                a: Some(yv("<x=1>5")),
                value: 1
            }),
            "@ field, {format:?}"
        );
    }
}

#[test]
fn nested_option_keeps_attributes() {
    assert_option_is_some_of_plain::<Option<YsonValue>>("<a=1>5");
    for format in FORMATS {
        assert_eq!(
            read::<Option<Option<YsonValue>>>("<a=1>5", format),
            Ok(Some(Some(yv("<a=1>5")))),
            "{format:?}"
        );
    }
}

/// Inputs on which `Option<T>` and `T` agree: attributes that a `T` ignores,
/// type errors, incorrect attribute blocks, truncation.
#[test]
fn option_gives_what_plain_gives_where_plain_ignores_attributes() {
    for text in [
        "5",
        "<a=1>5",
        "<>5",
        "<a=1>\"x\"",
        "<a=1;b=>5",
        "<a=1>",
        "<a=1",
        "<a=[1;2]>5",
    ] {
        assert_option_is_some_of_plain::<i64>(text);
        assert_option_is_some_of_plain::<String>(text);
    }
    for text in ["[1;2]", "<a=1>[1;2]", "<a=1>[1;\"x\"]", "<a=1>5"] {
        assert_option_is_some_of_plain::<Vec<i64>>(text);
    }
    for text in ["{a=1}", "<a=1>{a=1}", "<a=1>[]"] {
        assert_option_is_some_of_plain::<Attrs>(text);
    }
    for text in ["{name=n;age=3}", "<a=1>{name=n;age=3}", "<a=1>{name=n}"] {
        assert_option_is_some_of_plain::<User>(text);
    }
    for text in ["<a=1;b=>5", "<a=1>", "\"x\"", "<a=1"] {
        assert_option_is_some_of_plain::<YsonValue>(text);
    }
}

/// A second attribute block is an error for each `T` that reads one value.
/// `Option<T>` must not ignore the first block and give `T` the second.
#[test]
fn option_refuses_a_second_attribute_block_as_plain_does() {
    for text in ["<a=1><b=2>5", "<a=1><b=2>#", "<a=1><>5"] {
        assert_option_is_some_of_plain::<i64>(text);
        assert_option_is_some_of_plain::<YsonValue>(text);
        assert_option_is_some_of_plain::<WithAttributes<i64, Attrs>>(text);
        for format in FORMATS {
            assert!(
                read::<Option<YsonValue>>(text, format).is_err(),
                "{text:?} ({format:?})"
            );
        }
    }
}

/// Read through `deserialize_any`, which shows a value with attributes as a
/// map of `@` fields and `$value`.
#[derive(Deserialize, Debug, PartialEq)]
#[serde(untagged)]
enum Untagged {
    Int(i64),
    Text(String),
}

/// A `T` read through `deserialize_any` gets the attributes in `Option` also,
/// and an empty block also. It returns the same error on them as it does
/// alone.
#[test]
fn option_of_an_untagged_enum_sees_the_attributes() {
    for format in FORMATS {
        assert_eq!(
            read::<Option<Untagged>>("5", format),
            Ok(Some(Untagged::Int(5)))
        );
        for text in ["<a=1>5", "<>5"] {
            assert!(
                read::<Untagged>(text, format).is_err(),
                "{text:?} ({format:?})"
            );
        }
    }
    for text in ["5", "<a=1>5", "<>5", "<a=1>\"x\""] {
        assert_option_is_some_of_plain::<Untagged>(text);
    }
    assert_none::<Untagged>("<a=1>#");
}

// ---------------------------------------------------------------------------
// `#` and `<attrs>#` are None, for each T
// ---------------------------------------------------------------------------

#[test]
fn entity_with_or_without_attributes_is_none() {
    for text in ["#", "<a=1>#", "<>#", "<a=<b=2>[1;2];c=#>#"] {
        assert_none::<YsonValue>(text);
        assert_none::<i64>(text);
        assert_none::<String>(text);
        assert_none::<Vec<i64>>(text);
        assert_none::<Attrs>(text);
        assert_none::<User>(text);
        assert_none::<WithAttributes<i64, Attrs>>(text);
        assert_none::<WithAttributes<YsonValue, Attrs>>(text);
        assert_none::<WithAttributes<Option<i64>, Attrs>>(text);
        assert_none::<Attributed>(text);
        assert_none::<AttributedMap>(text);
        assert_none::<Option<YsonValue>>(text);
        assert_none::<Unit>(text);
        assert_none::<WI>(text);
        assert_none::<W>(text);
    }
}

#[test]
fn yson_value_alone_keeps_the_attributes_of_an_entity() {
    for format in FORMATS {
        let value: YsonValue = read("<a=1>#", format).unwrap();
        assert_eq!(value.node, YsonNode::Entity);
        assert_eq!(value.attr("a"), Some(&yv("1")));
    }
}

#[test]
fn malformed_attributes_before_an_entity_are_an_error() {
    for text in ["<a=1;b=>#", "<a=1#", "<a>#", "<1=2>#"] {
        for format in FORMATS {
            assert!(
                read::<Option<YsonValue>>(text, format).is_err(),
                "Option<YsonValue> on {text:?} ({format:?})"
            );
            assert!(
                read::<Option<i64>>(text, format).is_err(),
                "Option<i64> on {text:?} ({format:?})"
            );
        }
    }
}

#[test]
fn entities_inside_containers_are_none() {
    for format in FORMATS {
        assert_eq!(
            read::<Vec<Option<i64>>>("[#;<a=1>#;<a=1>5;6]", format),
            Ok(vec![None, None, Some(5), Some(6)]),
            "{format:?}"
        );
        assert_eq!(
            read::<BTreeMap<String, Option<User>>>("{u=<a=1>#}", format),
            Ok(BTreeMap::from([("u".to_string(), None)])),
            "{format:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Attribute mode: the attributes element of WithAttributes
// ---------------------------------------------------------------------------

#[test]
fn optional_attributes_of_with_attributes_are_unchanged() {
    for format in FORMATS {
        assert_eq!(
            read::<WithAttributes<i64, Option<YsonValue>>>("<a=1>5", format),
            Ok(WithAttributes {
                attributes: Some(YsonValue {
                    attributes: None,
                    node: YsonNode::Map(BTreeMap::from([(b"a".to_vec(), yv("1"))])),
                }),
                value: 5
            }),
            "{format:?}"
        );
        assert_eq!(
            read::<WithAttributes<i64, Option<YsonValue>>>("5", format),
            Ok(WithAttributes {
                attributes: None,
                value: 5
            }),
            "{format:?}"
        );
        assert_eq!(
            read::<WithAttributes<i64, Option<YsonValue>>>("<>5", format),
            Ok(WithAttributes {
                attributes: Some(YsonValue {
                    attributes: None,
                    node: YsonNode::Map(BTreeMap::new()),
                }),
                value: 5
            }),
            "{format:?}"
        );
        assert_eq!(
            read::<WithAttributes<i64, Option<Attrs>>>("<a=1>5", format),
            Ok(WithAttributes {
                attributes: Some(BTreeMap::from([("a".to_string(), 1)])),
                value: 5
            }),
            "{format:?}"
        );
        assert_eq!(
            read::<WithAttributes<i64, Option<Attrs>>>("5", format),
            Ok(WithAttributes {
                attributes: None,
                value: 5
            }),
            "{format:?}"
        );
        assert_eq!(
            read::<WithAttributes<i64, Option<Attrs>>>("<>5", format),
            Ok(WithAttributes {
                attributes: Some(BTreeMap::new()),
                value: 5
            }),
            "{format:?}"
        );
        assert_eq!(
            read::<WithAttributes<i64, Option<YsonValue>>>("<a=<x=1>5>1", format),
            Ok(WithAttributes {
                attributes: Some(YsonValue {
                    attributes: None,
                    node: YsonNode::Map(BTreeMap::from([(b"a".to_vec(), yv("<x=1>5"))])),
                }),
                value: 1
            }),
            "{format:?}"
        );
    }
}

#[test]
fn optional_value_of_with_attributes_is_unchanged() {
    for format in FORMATS {
        assert_eq!(
            read::<WithAttributes<Option<i64>, Attrs>>("<a=1>#", format),
            Ok(WithAttributes {
                attributes: BTreeMap::from([("a".to_string(), 1)]),
                value: None
            }),
            "{format:?}"
        );
        assert_eq!(
            read::<WithAttributes<Option<i64>, Attrs>>("<a=1>5", format),
            Ok(WithAttributes {
                attributes: BTreeMap::from([("a".to_string(), 1)]),
                value: Some(5)
            }),
            "{format:?}"
        );
        // The block is the block of the `WithAttributes`. The value reads the
        // data after it.
        assert_eq!(
            read::<WithAttributes<Option<YsonValue>, Attrs>>("<a=1>5", format),
            Ok(WithAttributes {
                attributes: BTreeMap::from([("a".to_string(), 1)]),
                value: Some(yv("5"))
            }),
            "{format:?}"
        );
        assert_eq!(
            read::<WithAttributes<Option<YsonValue>, Attrs>>("5", format),
            Ok(WithAttributes {
                attributes: BTreeMap::new(),
                value: Some(yv("5"))
            }),
            "{format:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Depth limit: Option changes nothing
// ---------------------------------------------------------------------------

/// The cases of `every_reader_limits_nesting_at_the_same_depth`, at the top
/// level. Near the limit, `Option<YsonValue>` accepts the same inputs as
/// `YsonValue`.
fn top_level_depth_cases() -> Vec<(String, bool)> {
    vec![
        (nested("[", "", "]", 256), true),
        (nested("[", "", "]", 257), false),
        (nested("[", "1", "]", 255), true),
        (nested("[", "1", "]", 256), false),
        (nested("{a=", "1", "}", 255), true),
        (nested("{a=", "1", "}", 256), false),
        (nested("<x=1>[", "1", "]", 255), true),
        (nested("<x=1>[", "1", "]", 256), false),
        (nested("<x=1>[", "", "]", 255), true),
        (nested("<x=1>[", "", "]", 256), false),
        (nested("<x=", "1", ">#", 255), true),
        (nested("<x=", "1", ">#", 256), false),
        (nested("<x=", "1", ">5", 255), true),
        (nested("<x=", "1", ">5", 256), false),
        (format!("<x={}>5", nested("[", "1", "]", 254)), true),
        (format!("<x={}>5", nested("[", "1", "]", 255)), false),
        (format!("<x={}>#", nested("[", "1", "]", 254)), true),
        (format!("<x={}>#", nested("[", "1", "]", 255)), false),
        (nested("[", "<x=1>1", "]", 254), true),
        (nested("[", "<x=1>1", "]", 255), false),
        (nested("[", "<x=[]>1", "]", 254), true),
        (nested("[", "<x=[]>1", "]", 255), false),
        (nested("[", "<x=[]>#", "]", 254), true),
        (nested("[", "<x=[]>#", "]", 255), false),
    ]
}

#[test]
fn option_accepts_the_depth_plain_accepts() {
    on_a_large_stack(|| {
        for (text, accepted) in top_level_depth_cases() {
            for format in FORMATS {
                let plain = read::<YsonValue>(&text, format);
                let wrapped = read::<Option<YsonValue>>(&text, format);
                let head = &text[..text.len().min(24)];
                assert_eq!(plain.is_ok(), accepted, "YsonValue {head}… ({format:?})");
                assert_eq!(
                    wrapped.is_ok(),
                    accepted,
                    "Option<YsonValue> {head}… ({format:?}): {wrapped:?}"
                );
            }
        }
    });
}

/// More than acceptance: where the outermost value is not an entity, the
/// result is `Some` of the plain result, with the same attributes and error.
#[test]
fn option_depth_results_equal_plain_results() {
    on_a_large_stack(|| {
        for (text, _) in top_level_depth_cases() {
            if text.ends_with('#') && text.starts_with('<') {
                continue;
            }
            for format in FORMATS {
                let plain = read::<YsonValue>(&text, format);
                let wrapped = read::<Option<YsonValue>>(&text, format);
                let head = &text[..text.len().min(24)];
                assert!(
                    wrapped == plain.clone().map(Some),
                    "{head}… ({format:?}): Option {:?} vs plain {:?}",
                    wrapped
                        .as_ref()
                        .map(|v| v.as_ref().map(|v| v.attributes.is_some())),
                    plain.as_ref().map(|v| v.attributes.is_some()),
                );
            }
        }
    });
}

/// An `Option` at each level adds no depth to the count. A tree read through
/// `Option` at each level accepts the same depth as the same tree without
/// `Option`, with or without attributes.
#[test]
fn option_at_every_level_counts_no_depth() {
    on_a_large_stack(|| {
        let cases = [
            (nested("[", "", "]", 256), true),
            (nested("[", "", "]", 257), false),
            (nested("[", "1", "]", 255), true),
            (nested("[", "1", "]", 256), false),
            (nested("[", "#", "]", 255), true),
            (nested("[", "#", "]", 256), false),
            (nested("<x=1>[", "1", "]", 255), true),
            (nested("<x=1>[", "1", "]", 256), false),
            (nested("<x=1>[", "<x=1>#", "]", 254), true),
            (nested("<x=1>[", "<x=1>#", "]", 255), false),
            (nested("[", "<x=[]>1", "]", 254), true),
            (nested("[", "<x=[]>1", "]", 255), false),
            (nested("[", "<x=[]>#", "]", 254), true),
            (nested("[", "<x=[]>#", "]", 255), false),
            (nested("[<y=[]>#;", "1", "]", 254), true),
            (nested("[<y=[]>#;", "1", "]", 255), false),
        ];
        for (text, accepted) in cases {
            for format in FORMATS {
                let head = &text[..text.len().min(24)];
                let plain = read::<PlainTree>(&text, format);
                let wrapped = read::<OptTree>(&text, format);
                let top = read::<Option<OptTree>>(&text, format);
                assert_eq!(plain.is_ok(), accepted, "PlainTree {head}… ({format:?})");
                assert_eq!(
                    wrapped.is_ok(),
                    accepted,
                    "OptTree {head}… ({format:?}): {wrapped:?}"
                );
                assert_eq!(
                    top.is_ok(),
                    accepted,
                    "Option<OptTree> {head}… ({format:?})"
                );
                assert_eq!(
                    wrapped.as_ref().err(),
                    plain.as_ref().err(),
                    "OptTree and PlainTree errors, {head}… ({format:?})"
                );
            }
        }
    });
}

/// A value with an `@next` attribute that is a second, optional `Chain`. Each
/// level is an `Option` in the attribute block that the level above it
/// scanned.
#[derive(Deserialize, Debug, PartialEq)]
struct Chain {
    #[serde(rename = "@next")]
    next: Option<Box<Chain>>,
    #[serde(rename = "$value")]
    value: i64,
}

fn chain(values: &[i64]) -> Option<Box<Chain>> {
    values.split_first().map(|(&value, rest)| {
        Box::new(Chain {
            next: chain(rest),
            value,
        })
    })
}

#[test]
fn options_nested_through_attribute_blocks() {
    for format in FORMATS {
        assert_eq!(
            read::<Chain>("<next=<next=<next=<x=1>#;y=[<z=2>3]>3>2>1", format),
            Ok(*chain(&[1, 2, 3]).unwrap()),
            "{format:?}"
        );
        assert_eq!(
            read::<Option<Chain>>("<next=<next=<pad=<q=1>2>3>2>1", format),
            Ok(chain(&[1, 2, 3]).map(|c| *c)),
            "{format:?}"
        );
        assert_eq!(
            read::<Option<Chain>>("<next=<next=<x=1>#>2>1", format),
            Ok(chain(&[1, 2]).map(|c| *c)),
            "{format:?}"
        );
        assert_none::<Chain>("<next=<next=1>2>#");
    }
    // The reader does a check of each level when it reads the level. An
    // incorrect block at a deep level is the error of each level, not `None`.
    assert_option_is_some_of_plain::<Chain>("<next=<next=<a=1 b=2>3>2>1");
    assert_option_is_some_of_plain::<Chain>("<next=<next=<a=[>3>2>1");
}

#[test]
fn options_nested_through_attribute_blocks_accept_the_depth_yson_value_accepts() {
    on_a_large_stack(|| {
        for (levels, accepted) in [(254, true), (255, true), (256, false)] {
            for inner in ["1", "#"] {
                let text = nested("<next=", inner, ">1", levels);
                for format in FORMATS {
                    let plain = read::<YsonValue>(&text, format);
                    let typed = read::<Chain>(&text, format);
                    let wrapped = read::<Option<Chain>>(&text, format);
                    let what = format!("{levels} levels around {inner} ({format:?})");
                    assert_eq!(plain.is_ok(), accepted, "YsonValue, {what}");
                    assert_eq!(typed.is_ok(), accepted, "Chain, {what}: {typed:?}");
                    assert_eq!(wrapped, typed.map(Some), "Option<Chain>, {what}");
                }
            }
        }
    });
}

// ---------------------------------------------------------------------------
// Newtype structs read their inner value
// ---------------------------------------------------------------------------

#[test]
fn newtype_reads_a_scalar() {
    for format in FORMATS {
        assert_eq!(read::<WI>("5", format), Ok(WI(5)), "{format:?}");
        assert_eq!(read::<WI>("<a=1>5", format), Ok(WI(5)), "{format:?}");
        assert_eq!(
            read::<WS>("\"s\"", format),
            Ok(WS("s".into())),
            "{format:?}"
        );
        assert_eq!(read::<WO>("#", format), Ok(WO(None)), "{format:?}");
        assert_eq!(read::<WO>("5", format), Ok(WO(Some(5))), "{format:?}");
    }
}

#[test]
fn newtype_reads_a_container() {
    for format in FORMATS {
        assert_eq!(
            read::<WV>("[1;2]", format),
            Ok(WV(vec![1, 2])),
            "{format:?}"
        );
        assert_eq!(read::<WV>("[5]", format), Ok(WV(vec![5])), "{format:?}");
        assert_eq!(
            read::<WU>("{name=n;age=3}", format),
            Ok(WU(User {
                name: "n".into(),
                age: 3
            })),
            "{format:?}"
        );
        assert_eq!(
            read::<WA>("{a=1}", format),
            Ok(WA(BTreeMap::from([("a".to_string(), 1)]))),
            "{format:?}"
        );
    }
}

#[test]
fn newtype_of_yson_value_keeps_attributes() {
    for text in ["<a=1>{x=1}", "5", "[5]", "<a=1>#", "#", "<a=1>[1;<b=2>2]"] {
        for format in FORMATS {
            assert_eq!(
                read::<W>(text, format),
                Ok(W(yv(text))),
                "{text:?} ({format:?})"
            );
        }
    }
}

#[test]
fn newtype_in_option_and_containers() {
    for format in FORMATS {
        assert_eq!(
            read::<Option<WI>>("5", format),
            Ok(Some(WI(5))),
            "{format:?}"
        );
        assert_eq!(
            read::<Option<W>>("<a=1>5", format),
            Ok(Some(W(yv("<a=1>5")))),
            "{format:?}"
        );
        assert_eq!(
            read::<Vec<WI>>("[1;2]", format),
            Ok(vec![WI(1), WI(2)]),
            "{format:?}"
        );
        assert_eq!(
            read::<BTreeMap<String, WI>>("{a=1}", format),
            Ok(BTreeMap::from([("a".to_string(), WI(1))])),
            "{format:?}"
        );
        assert_eq!(
            read::<HoldsNewtypes>("{id=1;tags=[2;3];maybe=#;by_name={k=4};any=<a=1>5}", format),
            Ok(HoldsNewtypes {
                id: WI(1),
                tags: vec![WI(2), WI(3)],
                maybe: None,
                by_name: BTreeMap::from([("k".to_string(), WI(4))]),
                any: W(yv("<a=1>5")),
            }),
            "{format:?}"
        );
    }
}

#[test]
fn newtype_inside_with_attributes() {
    for format in FORMATS {
        assert_eq!(
            read::<WithAttributes<WI, Attrs>>("<a=1>5", format),
            Ok(WithAttributes {
                attributes: BTreeMap::from([("a".to_string(), 1)]),
                value: WI(5)
            }),
            "value, {format:?}"
        );
        assert_eq!(
            read::<WithAttributes<i64, WA>>("<a=1>5", format),
            Ok(WithAttributes {
                attributes: WA(BTreeMap::from([("a".to_string(), 1)])),
                value: 5
            }),
            "attributes, {format:?}"
        );
        assert_eq!(
            read::<WithAttributes<i64, WA>>("5", format),
            Ok(WithAttributes {
                attributes: WA(BTreeMap::new()),
                value: 5
            }),
            "no attributes, {format:?}"
        );
    }
}

#[test]
fn newtype_in_a_stream() {
    for format in FORMATS {
        let input = encode("1;2;<a=1>3", format);
        let mut stream = StreamDeserializer::<WI>::new(&input, format == YsonFormat::Binary);
        assert_eq!(stream.next_item(), Ok(Some(WI(1))), "{format:?}");
        assert_eq!(stream.next_item(), Ok(Some(WI(2))), "{format:?}");
        assert_eq!(stream.next_item(), Ok(Some(WI(3))), "{format:?}");
        assert_eq!(stream.next_item(), Ok(None), "{format:?}");
    }
}

/// A newtype is its inner value. A list of one element is not an integer.
#[test]
fn bracketed_scalar_newtype_is_an_error() {
    for format in FORMATS {
        assert!(read::<WI>("[5]", format).is_err(), "{format:?}");
        assert!(read::<WS>("[s]", format).is_err(), "{format:?}");
        assert!(read::<Vec<WI>>("[[1];[2]]", format).is_err(), "{format:?}");
    }
}

fn round_trip<T>(value: &T)
where
    T: Serialize + DeserializeOwned + PartialEq + Debug,
{
    for format in FORMATS {
        let bytes = to_vec(value, format).expect("serializes");
        assert_eq!(
            from_slice::<T>(&bytes, format).as_ref(),
            Ok(value),
            "{} ({format:?}): {:?}",
            std::any::type_name::<T>(),
            String::from_utf8_lossy(&bytes)
        );
    }
}

#[test]
fn newtype_round_trips() {
    round_trip(&WI(5));
    round_trip(&WI(-7));
    round_trip(&WS("s t".into()));
    round_trip(&WO(None));
    round_trip(&WO(Some(3)));
    round_trip(&WV(vec![1, 2]));
    round_trip(&WV(vec![]));
    round_trip(&WU(User {
        name: "n".into(),
        age: 3,
    }));
    round_trip(&WA(BTreeMap::from([("a".to_string(), 1)])));
    round_trip(&W(yv("<a=1>{x=<b=2>[1;2]}")));
    round_trip(&W(yv("<a=1>#")));
    round_trip(&Some(WI(5)));
    round_trip(&None::<WI>);
    round_trip(&vec![WI(1), WI(2)]);
    round_trip(&BTreeMap::from([("k".to_string(), WI(1))]));
    round_trip(&WithAttributes {
        attributes: BTreeMap::from([("a".to_string(), 1)]),
        value: WI(5),
    });
    round_trip(&WithAttributes {
        attributes: WA(BTreeMap::from([("a".to_string(), 1)])),
        value: 5,
    });
    round_trip(&HoldsNewtypes {
        id: WI(1),
        tags: vec![WI(2), WI(3)],
        maybe: Some(WI(9)),
        by_name: BTreeMap::from([("k".to_string(), WI(4))]),
        any: W(yv("<a=1>5")),
    });
}

// ---------------------------------------------------------------------------
// Neighbors of the newtype path
// ---------------------------------------------------------------------------

#[test]
fn newtype_serializes_as_its_inner_value() {
    assert_eq!(to_vec(&WI(5), YsonFormat::Text).unwrap(), b"5");
    assert_eq!(to_vec(&WI(5), YsonFormat::Binary).unwrap(), [0x02, 0x0a]);
    assert_eq!(to_vec(&WV(vec![1, 2]), YsonFormat::Text).unwrap(), b"[1;2]");
}

#[test]
fn tuples_and_unit_structs_are_unchanged() {
    for format in FORMATS {
        assert_eq!(read::<(i64,)>("[5]", format), Ok((5,)), "{format:?}");
        assert_eq!(read::<(i64,)>("<a=1>[5]", format), Ok((5,)), "{format:?}");
        assert_eq!(read::<Pair>("[1;2]", format), Ok(Pair(1, 2)), "{format:?}");
        assert_eq!(read::<Unit>("#", format), Ok(Unit), "{format:?}");
        assert!(read::<(i64,)>("5", format).is_err(), "{format:?}");
    }
    round_trip(&(5i64,));
    round_trip(&Pair(1, 2));
}

#[test]
fn yson_value_and_enum_variants_keep_attributes() {
    for text in ["<a=1>5", "<a=1>#", "{x=<b=2>1}", "<>[]"] {
        for format in FORMATS {
            let value: YsonValue = read(text, format).unwrap();
            assert_eq!(value, yv(text), "{text:?} ({format:?})");
        }
    }
    for format in FORMATS {
        assert_eq!(
            read::<Variant>("{V=<a=1>5}", format),
            Ok(Variant::V(yv("<a=1>5"))),
            "{format:?}"
        );
    }
}

/// A visitor that implements only `visit_newtype_struct` gets the inner
/// value, as it does from `serde_json`.
#[test]
fn deserialize_newtype_struct_called_directly() {
    struct Inner;
    impl<'de> Visitor<'de> for Inner {
        type Value = i64;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a newtype")
        }
        fn visit_newtype_struct<D: de::Deserializer<'de>>(self, d: D) -> Result<i64, D::Error> {
            i64::deserialize(d)
        }
    }
    for format in FORMATS {
        let input = encode("5", format);
        let mut de =
            ytsaurus_yson::de::Deserializer::from_bytes(&input, format == YsonFormat::Binary);
        assert_eq!(
            (&mut de).deserialize_newtype_struct("N", Inner),
            Ok(5),
            "{format:?}"
        );
    }
}
