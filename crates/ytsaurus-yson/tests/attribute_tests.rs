use serde::{Deserialize, Serialize};
use ytsaurus_yson::{attributes::WithAttributes, de::Deserializer, ser::Serializer};
mod common;

fn roundtrip<T>(value: &T, is_binary: bool) -> T
where
    T: Serialize + for<'de> Deserialize<'de> + PartialEq + std::fmt::Debug,
{
    let mut serializer = Serializer::new(is_binary);
    value
        .serialize(&mut serializer)
        .expect("Serialization failed");

    let mut deserializer = Deserializer::from_bytes(&serializer.output, is_binary);
    T::deserialize(&mut deserializer).expect("Deserialization failed")
}

#[cfg(test)]
mod unit_tests {
    use ytsaurus_yson::{YsonFormat, from_slice};

    use crate::common::*;

    use super::*;

    #[test]
    fn test_serialize_with_attributes_text() {
        let data = WithAttributes {
            attributes: Meta {
                active: true,
                role: "admin".to_string(),
            },
            value: User {
                name: "Alice".to_string(),
                age: 30,
            },
        };

        let mut serializer = Serializer::new(false);
        data.serialize(&mut serializer).unwrap();
        let result = String::from_utf8(serializer.output).unwrap();

        assert!(result.starts_with('<'));
        assert!(result.contains("active=%true"));
        assert!(result.contains("role=admin"));
        assert!(result.contains('>'));
        assert!(result.contains("name=Alice"));
        assert!(result.contains("age=30u"));
    }

    #[test]
    fn test_deserialize_with_attributes_text() {
        let input = b"<\"active\"=%true; \"role\"=\"admin\">{\"name\"=\"Alice\"; \"age\"=30u}";

        let mut deserializer = Deserializer::from_bytes(input, false);
        let result: WithAttributes<User, Meta> =
            WithAttributes::deserialize(&mut deserializer).expect("Failed to deserialize");

        assert!(result.attributes.active);
        assert_eq!(result.attributes.role, "admin");
        assert_eq!(result.value.name, "Alice");
        assert_eq!(result.value.age, 30);
    }

    #[test]
    fn test_deserialize_fallback_without_attributes() {
        let input = b"{name=Bob; age=25u}";

        let mut deserializer = Deserializer::from_bytes(input, false);
        let result: WithAttributes<User, Option<Meta>> =
            WithAttributes::deserialize(&mut deserializer).unwrap();

        assert!(result.attributes.is_none());
        assert_eq!(result.value.name, "Bob");
        assert_eq!(result.value.age, 25);
    }

    #[test]
    fn test_serialize_deserialize_binary_mode() {
        let data = WithAttributes {
            attributes: Meta {
                active: true,
                role: "superuser".to_string(),
            },
            value: User {
                name: "Dave".to_string(),
                age: 40,
            },
        };

        let result = roundtrip(&data, true);
        assert_eq!(data, result);
    }

    #[test]
    fn test_nested_with_attributes() {
        let nested = WithAttributes {
            attributes: Meta {
                active: true,
                role: "outer".to_string(),
            },
            value: WithAttributes {
                attributes: Meta {
                    active: false,
                    role: "inner".to_string(),
                },
                value: 42i64,
            },
        };

        assert_eq!(nested, roundtrip(&nested, false));
        assert_eq!(nested, roundtrip(&nested, true));
    }

    #[test]
    fn test_attribute_skipping() {
        let yson = b"<system_attr=123>42";

        let val: i64 = from_slice(yson, YsonFormat::Text)
            .expect("Parser should skip attributes for primitives");
        assert_eq!(val, 42);
    }

    /// A map with attributes keeps its body. If `<a=b>{x=10}` decodes to an
    /// entity with attributes, the decoder discards the body with no error.
    /// Map keys in the flat form (`@x`, `$value`) are map keys, not
    /// attributes.
    #[test]
    fn an_attributed_map_keeps_its_body() {
        use ytsaurus_yson::{YsonNode, YsonValue};

        let val: YsonValue =
            from_slice(b"<a=b; c=d> {x=10}", YsonFormat::Text).expect("attributed map");
        assert!(val.attributes.is_some());
        assert_eq!(
            val["x"].as_i64(),
            Some(10),
            "the body must survive the attributes: {val:?}"
        );

        // The flat form, written in a map, is a usual map.
        for input in [
            &b"{\"@x\"=1; other=2}"[..],
            b"{\"@x\"=1; \"$value\"=2}",
            b"{\"$value\"=1; other=2}",
        ] {
            let val: YsonValue = from_slice(input, YsonFormat::Text).expect("plain map");
            assert_eq!(val.attributes, None, "{val:?}");
            let YsonNode::Map(map) = &val.node else {
                panic!("expected a map: {val:?}")
            };
            assert_eq!(map.len(), 2, "{val:?}");
        }

        // A round trip through the serializer keeps all the data.
        let source: YsonValue =
            from_slice(b"<a=b> {x=10}", YsonFormat::Text).expect("attributed map");
        let encoded = ytsaurus_yson::to_vec(&source, YsonFormat::Text).expect("encodes");
        let back: YsonValue = from_slice(&encoded, YsonFormat::Text).expect("decodes back");
        assert!(back.attr("a").is_some());
        assert!(matches!(back.node, YsonNode::Map(_)), "{back:?}");
    }

    /// The flat form. A deserializer shows a value with attributes as a map
    /// of `@` keys and a `$value` body. This is the form that serde uses when
    /// it keeps a value in a buffer for an untagged or adjacently tagged
    /// enum. The attributes and the body stay, and `$value` together with a
    /// plain key is an error.
    #[test]
    fn a_yson_value_reads_the_flat_form_from_other_deserializers() {
        use serde::de::value::{Error, MapDeserializer};
        use ytsaurus_yson::{YsonNode, YsonValue};

        let flat = |entries: Vec<(&'static str, i64)>| {
            YsonValue::deserialize(MapDeserializer::<_, Error>::new(entries.into_iter()))
        };

        let val = flat(vec![("@x", 1), ("$value", 2)]).expect("attributed scalar");
        assert_eq!(
            val.attr("x").and_then(YsonValue::as_i64),
            Some(1),
            "{val:?}"
        );
        assert_eq!(val.node, YsonNode::Int64(2), "{val:?}");

        let val = flat(vec![("@x", 1), ("y", 2)]).expect("attributed map");
        assert_eq!(
            val.attr("x").and_then(YsonValue::as_i64),
            Some(1),
            "{val:?}"
        );
        assert_eq!(val["y"].as_i64(), Some(2), "{val:?}");

        let err = flat(vec![("$value", 1), ("y", 2)]).expect_err("two bodies");
        assert!(err.to_string().contains("beside a plain key"), "{err}");

        #[derive(Deserialize, Debug)]
        #[serde(untagged)]
        enum Untagged {
            V(YsonValue),
        }
        #[derive(Deserialize, Debug)]
        #[serde(tag = "t", content = "c")]
        enum Adjacent {
            V(YsonValue),
        }
        let read = |input: &[u8]| -> [YsonValue; 2] {
            let Untagged::V(untagged) = from_slice(input, YsonFormat::Text).expect("untagged");
            let wrapped = [&b"{c="[..], input, b";t=V}"].concat();
            let Adjacent::V(adjacent) = from_slice(&wrapped, YsonFormat::Text).expect("adjacent");
            [untagged, adjacent]
        };
        for val in read(b"<a=b> {x=10}") {
            assert_eq!(
                val.attr("a").and_then(YsonValue::as_str),
                Some("b"),
                "{val:?}"
            );
            assert_eq!(val["x"].as_i64(), Some(10), "{val:?}");
        }
        for val in read(b"<a=b> 5") {
            assert_eq!(
                val.attr("a").and_then(YsonValue::as_str),
                Some("b"),
                "{val:?}"
            );
            assert_eq!(val.node, YsonNode::Int64(5), "{val:?}");
        }
    }

    /// Four struct shapes serialize to correct YSON or to an error, not to
    /// output with an incorrect structure. An `@` field after a plain field
    /// (which gives `{a=1<x=2>}`) is an error, because YSON attributes must
    /// be immediately before their value. A `$value` field together with a
    /// plain field is also an error. An empty struct gives `{}`, not zero
    /// bytes. A struct with only attributes gives `<x=1>#`, not `<x=1>` with
    /// no value node.
    #[test]
    fn struct_shapes_serialize_to_valid_yson_or_error() {
        use ytsaurus_yson::{YsonFormat, YsonValue, to_vec};

        #[derive(Serialize)]
        struct AttrAfterValue {
            a: i64,
            #[serde(rename = "@x")]
            x: i64,
        }
        let err = to_vec(&AttrAfterValue { a: 1, x: 2 }, YsonFormat::Text)
            .expect_err("an attribute after a value field cannot serialize");
        assert!(err.to_string().contains("@x"), "{err}");

        #[derive(Serialize)]
        struct ValueBesidePlain {
            a: i64,
            #[serde(rename = "$value")]
            v: i64,
        }
        let err = to_vec(&ValueBesidePlain { a: 1, v: 2 }, YsonFormat::Text)
            .expect_err("$value beside a plain field cannot serialize");
        assert!(err.to_string().contains("$value"), "{err}");

        #[derive(Serialize)]
        struct Empty {}
        let bytes = to_vec(&Empty {}, YsonFormat::Text).expect("an empty struct serializes");
        assert_eq!(bytes, b"{}");
        let _: YsonValue = from_slice(&bytes, YsonFormat::Text).expect("and parses back");

        #[derive(Serialize)]
        struct OnlyAttributes {
            #[serde(rename = "@x")]
            x: i64,
        }
        let bytes =
            to_vec(&OnlyAttributes { x: 1 }, YsonFormat::Text).expect("attributes serialize");
        assert_eq!(bytes, b"<x=1>#");
        let back: YsonValue = from_slice(&bytes, YsonFormat::Text).expect("and parse back");
        assert_eq!(back.attr("x").and_then(|a| a.as_i64()), Some(1));
    }

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    #[serde(untagged)]
    enum Untagged {
        Number(i64),
        Text(String),
    }

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    #[serde(tag = "type", content = "payload")]
    enum AdjacentlyTagged {
        Message { text: String },
    }

    #[test]
    fn test_advanced_enums() {
        let num = Untagged::Number(42);
        assert_eq!(num, roundtrip(&num, false));

        let msg = AdjacentlyTagged::Message {
            text: "Hello".into(),
        };
        assert_eq!(msg, roundtrip(&msg, false));
    }
}
