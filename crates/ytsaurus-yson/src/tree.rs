//! Reading one YSON value as a [`YsonValue`] straight from the tokens.
//!
//! Attributes are read only from `<...>`, so every map key stays a map key,
//! `@x` and `$value` included. [`parse_value`] reads a whole document this
//! way; this crate's serde `Deserializer` reads a `YsonValue` with the same
//! parser unless serde buffers the value first (see [`YsonValue`]).

use std::collections::BTreeMap;

use crate::{
    MAX_DEPTH, error::YsonError, lexer::YsonIterator, node::Token, node::YsonNode, node::YsonValue,
    ser::YsonFormat,
};

/// One YSON value read by [`parse_value`], and what the input said beyond it.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedValue {
    /// The value. A repeated key keeps its last value; an empty attribute
    /// block (`<>`) is `attributes: None`.
    pub value: YsonValue,
    /// Whether the top-level value has an attribute block, `<>` included.
    pub top_level_attributes: bool,
    /// The first key, in input order, that one map or one attribute map
    /// repeats, at any depth.
    pub repeated_key: Option<RepeatedKey>,
}

/// A key that one map or one attribute map repeats.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepeatedKey {
    /// The key, as bytes.
    pub key: Vec<u8>,
    /// Whether the key is an attribute name rather than a map key.
    pub in_attributes: bool,
}

/// Reads exactly one YSON value, with its attributes apart from its map keys.
///
/// Only `<...>` holds attributes: `{"@x"=1;"$value"=2}` is a map with two
/// keys. Whitespace may surround the value, and comments too in text format.
/// Nesting is limited as upstream limits it: 256 nodes, the innermost counted.
///
/// # Errors
///
/// Returns [`YsonError`] if `input` is not exactly one value in `format`,
/// or nests deeper than 256 nodes.
///
/// ```
/// use ytsaurus_yson::{YsonFormat, YsonNode, parse_value};
///
/// let parsed = parse_value(b"{\"@type\"=x;a=1;a=2}", YsonFormat::Text)?;
/// let YsonNode::Map(map) = &parsed.value.node else { panic!() };
/// assert_eq!(map[&b"@type"[..]].as_str(), Some("x"));
/// assert_eq!(map[&b"a"[..]].as_i64(), Some(2));
/// assert_eq!(parsed.repeated_key.unwrap().key, b"a");
/// assert!(parse_value(b"<>1", YsonFormat::Text)?.top_level_attributes);
/// # Ok::<(), ytsaurus_yson::YsonError>(())
/// ```
pub fn parse_value(input: &[u8], format: YsonFormat) -> Result<ParsedValue, YsonError> {
    let mut lexer = YsonIterator::new(input, matches!(format, YsonFormat::Binary));
    let mut parser = Parser {
        lexer: &mut lexer,
        repeated_key: None,
        max_depth: MAX_DEPTH,
        attributes_only: false,
    };
    let (top_level_attributes, value) = parser.value()?;
    let repeated_key = parser.repeated_key;
    match lexer.peek_byte() {
        Err(YsonError::Eof) => {}
        Ok(byte) => {
            return Err(YsonError::Custom(format!(
                "trailing data after the value: byte {byte:#04x} at offset {}",
                lexer.pos()
            )));
        }
        Err(other) => return Err(other),
    }
    Ok(ParsedValue {
        value,
        top_level_attributes,
        repeated_key,
    })
}

/// Reads the value at the lexer's position, which `max_depth` nodes may
/// enclose, the value itself counted. A repeated key keeps its last value.
pub(crate) fn read_value(
    lexer: &mut YsonIterator<'_>,
    max_depth: usize,
) -> Result<YsonValue, YsonError> {
    let mut parser = Parser {
        lexer,
        repeated_key: None,
        max_depth,
        attributes_only: false,
    };
    Ok(parser.value()?.1)
}

/// Reads the attribute block at the lexer's position as a map, and leaves the
/// value it belongs to unread. No block is an empty map. `max_depth` counts
/// as [`read_value`]'s does, the block standing for the node.
pub(crate) fn read_attributes(
    lexer: &mut YsonIterator<'_>,
    max_depth: usize,
) -> Result<YsonValue, YsonError> {
    if lexer.peek_byte()? != b'<' {
        return Ok(YsonValue {
            attributes: None,
            node: YsonNode::Map(Map::new()),
        });
    }
    let mut parser = Parser {
        lexer,
        repeated_key: None,
        max_depth,
        attributes_only: true,
    };
    Ok(parser.value()?.1)
}

type Map = BTreeMap<Vec<u8>, YsonValue>;

/// A list, a map or an attribute block whose closing bracket is still ahead.
struct Frame {
    /// The attributes of the node this list or map is the body of.
    attributes: Option<Map>,
    kind: Kind,
}

enum Kind {
    List(Vec<YsonValue>),
    /// A map, or an attribute block; `key` is the key whose value is read next.
    Map {
        map: Map,
        key: Vec<u8>,
        in_attributes: bool,
    },
}

impl Kind {
    fn end(&self) -> u8 {
        match self {
            Kind::List(_) => b']',
            Kind::Map {
                in_attributes: true,
                ..
            } => b'>',
            Kind::Map { .. } => b'}',
        }
    }
}

/// What the parser reads next.
enum Step {
    /// A node, or the body of a node whose attributes have been read.
    Node,
    /// A key and its `=`, in the innermost frame.
    Key,
    /// The closing bracket of the innermost frame has been read.
    Close,
    /// A value is complete; it goes into the innermost frame, if there is one.
    Done(YsonValue),
}

struct Parser<'l, 'a> {
    lexer: &'l mut YsonIterator<'a>,
    repeated_key: Option<RepeatedKey>,
    /// How many nodes deep the value may nest, itself counted.
    max_depth: usize,
    /// Whether the value is an attribute block alone, read as a map.
    attributes_only: bool,
}

impl Parser<'_, '_> {
    /// Reads one value and whether it has top-level attributes. Open
    /// containers are kept in `stack`, not in recursion, so no input can
    /// overflow the call stack; `stack.len()` is the depth of the node read
    /// next, less one.
    fn value(&mut self) -> Result<(bool, YsonValue), YsonError> {
        let mut stack: Vec<Frame> = Vec::new();
        let mut top_level_attributes = false;
        // The attributes of the node whose body is read next.
        let mut attributes: Option<Map> = None;
        let mut step = Step::Node;
        loop {
            step = match step {
                Step::Node => {
                    if stack.len() >= self.max_depth {
                        return Err(YsonError::Custom("Recursion limit exceeded".into()));
                    }
                    match self.lexer.next_token()? {
                        Token::BeginAttributes if attributes.is_none() => {
                            top_level_attributes |= stack.is_empty();
                            stack.push(Frame {
                                attributes: None,
                                kind: Kind::Map {
                                    map: Map::new(),
                                    key: Vec::new(),
                                    in_attributes: true,
                                },
                            });
                            self.after_open(b'>')?
                        }
                        Token::BeginList => {
                            stack.push(Frame {
                                attributes: attributes.take(),
                                kind: Kind::List(Vec::new()),
                            });
                            if self.lexer.peek_byte()? == b']' {
                                self.lexer.next_token()?;
                                Step::Close
                            } else {
                                Step::Node
                            }
                        }
                        Token::BeginMap => {
                            stack.push(Frame {
                                attributes: attributes.take(),
                                kind: Kind::Map {
                                    map: Map::new(),
                                    key: Vec::new(),
                                    in_attributes: false,
                                },
                            });
                            self.after_open(b'}')?
                        }
                        token => Step::Done(YsonValue {
                            attributes: non_empty(attributes.take()),
                            node: self.scalar(token)?,
                        }),
                    }
                }
                Step::Key => {
                    let key = match self.lexer.next_token()? {
                        Token::String(key) => key.into_owned(),
                        other => return Err(self.unexpected("a map key", &other)),
                    };
                    match self.lexer.next_token()? {
                        Token::KeyValueSeparator => {}
                        other => return Err(self.unexpected("'='", &other)),
                    }
                    if let Some(Frame {
                        kind:
                            Kind::Map {
                                map,
                                key: slot,
                                in_attributes,
                            },
                        ..
                    }) = stack.last_mut()
                    {
                        if self.repeated_key.is_none() && map.contains_key(&key) {
                            self.repeated_key = Some(RepeatedKey {
                                key: key.clone(),
                                in_attributes: *in_attributes,
                            });
                        }
                        *slot = key;
                    }
                    Step::Node
                }
                Step::Close => {
                    let frame = stack.pop().expect("Close follows an open frame");
                    match frame.kind {
                        Kind::Map {
                            map,
                            in_attributes: true,
                            ..
                        } if self.attributes_only && stack.is_empty() => Step::Done(YsonValue {
                            attributes: None,
                            node: YsonNode::Map(map),
                        }),
                        Kind::Map {
                            map,
                            in_attributes: true,
                            ..
                        } => {
                            attributes = Some(map);
                            Step::Node
                        }
                        Kind::Map { map, .. } => Step::Done(YsonValue {
                            attributes: non_empty(frame.attributes),
                            node: YsonNode::Map(map),
                        }),
                        Kind::List(items) => Step::Done(YsonValue {
                            attributes: non_empty(frame.attributes),
                            node: YsonNode::List(items),
                        }),
                    }
                }
                Step::Done(value) => {
                    let Some(frame) = stack.last_mut() else {
                        return Ok((top_level_attributes, value));
                    };
                    let end = frame.kind.end();
                    match &mut frame.kind {
                        Kind::List(items) => items.push(value),
                        Kind::Map { map, key, .. } => {
                            map.insert(std::mem::take(key), value);
                        }
                    }
                    match self.lexer.next_token()? {
                        Token::ItemSeparator if self.lexer.peek_byte()? == end => {
                            self.lexer.next_token()?;
                            Step::Close
                        }
                        Token::ItemSeparator if end == b']' => Step::Node,
                        Token::ItemSeparator => Step::Key,
                        Token::EndList if end == b']' => Step::Close,
                        Token::EndMap if end == b'}' => Step::Close,
                        Token::EndAttributes if end == b'>' => Step::Close,
                        other => {
                            let expected = match end {
                                b']' => "';' or ']'",
                                b'>' => "';' or '>'",
                                _ => "';' or '}'",
                            };
                            return Err(self.unexpected(expected, &other));
                        }
                    }
                }
            };
        }
    }

    /// After the opening bracket of a map or an attribute block.
    fn after_open(&mut self, end: u8) -> Result<Step, YsonError> {
        if self.lexer.peek_byte()? == end {
            self.lexer.next_token()?;
            Ok(Step::Close)
        } else {
            Ok(Step::Key)
        }
    }

    fn scalar(&self, token: Token<'_>) -> Result<YsonNode, YsonError> {
        Ok(match token {
            Token::Entity => YsonNode::Entity,
            Token::Boolean(flag) => YsonNode::Boolean(flag),
            Token::Int64(number) => YsonNode::Int64(number),
            Token::Uint64(number) => YsonNode::Uint64(number),
            Token::Double(number) => YsonNode::Double(number),
            Token::String(bytes) => YsonNode::String(bytes.into_owned()),
            other => return Err(self.unexpected("a YSON value", &other)),
        })
    }

    fn unexpected(&self, expected: &'static str, found: &Token<'_>) -> YsonError {
        YsonError::UnexpectedToken {
            expected,
            found: format!("{found:?}"),
            pos: self.lexer.pos(),
        }
    }
}

/// An empty attribute block is no attributes.
fn non_empty(attributes: Option<Map>) -> Option<Map> {
    attributes.filter(|map| !map.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(input: &[u8]) -> ParsedValue {
        parse_value(input, YsonFormat::Text)
            .unwrap_or_else(|error| panic!("{}: {error}", String::from_utf8_lossy(input)))
    }

    fn int(value: i64) -> YsonValue {
        YsonValue {
            attributes: None,
            node: YsonNode::Int64(value),
        }
    }

    #[test]
    fn keys_that_look_like_attributes_are_map_keys() {
        let parsed = text(b"{\"@a\"=1;\"$value\"=2}");
        assert_eq!(
            parsed.value.node,
            YsonNode::Map(Map::from([
                (b"$value".to_vec(), int(2)),
                (b"@a".to_vec(), int(1)),
            ]))
        );
        assert_eq!(parsed.value.attributes, None);
        assert!(!parsed.top_level_attributes);
    }

    #[test]
    fn attributes_are_kept_apart() {
        let parsed = text(b"<a=1>{\"@a\"=2}");
        assert_eq!(
            parsed.value.attributes,
            Some(Map::from([(b"a".to_vec(), int(1))]))
        );
        assert_eq!(
            parsed.value.node,
            YsonNode::Map(Map::from([(b"@a".to_vec(), int(2))]))
        );
        assert!(parsed.top_level_attributes);
        assert_eq!(parsed.repeated_key, None);
    }

    #[test]
    fn an_empty_attribute_block_is_reported_at_the_top_only() {
        for input in [
            &b"<>1"[..],
            b" <>1",
            b"/* c */<>1",
            b"// c\n<>1",
            b"\x0b<>1",
        ] {
            let parsed = text(input);
            assert!(parsed.top_level_attributes, "{input:?}");
            assert_eq!(parsed.value, int(1));
        }
        let nested = text(b"[<>1]");
        assert!(!nested.top_level_attributes);
        assert_eq!(nested.value.node, YsonNode::List(vec![int(1)]));
    }

    #[test]
    fn the_first_repeated_key_is_reported_and_the_last_value_kept() {
        let parsed = text(b"{a=1;x={b=1;b=2};a=3}");
        let YsonNode::Map(map) = &parsed.value.node else {
            panic!("{parsed:?}")
        };
        assert_eq!(map[&b"a"[..]], int(3));
        assert_eq!(
            parsed.repeated_key,
            Some(RepeatedKey {
                key: b"b".to_vec(),
                in_attributes: false
            })
        );
        assert_eq!(
            text(b"{a=1;a={b=1;b=2}}").repeated_key.unwrap().key,
            b"a",
            "the outer key comes first in the input"
        );
        assert_eq!(
            text(b"[<a=1;a=2>3]").repeated_key,
            Some(RepeatedKey {
                key: b"a".to_vec(),
                in_attributes: true
            })
        );
        assert_eq!(text(b"<a=1>{a=2}").repeated_key, None);
    }

    #[test]
    fn binary_reads_the_same_tree() {
        let binary = parse_value(
            b"{\x01\x04@a=\x02\x02;\x01\x02b=[\x02\x04;#]}",
            YsonFormat::Binary,
        )
        .unwrap();
        assert_eq!(binary, text(b"{\"@a\"=1;b=[2;#]}"));
    }

    #[test]
    fn malformed_input_is_an_error() {
        for input in [
            &b""[..],
            b"1 2",
            b"[1 2]",
            b"[1;;2]",
            b"{a=1 b=2}",
            b"{a}",
            b"{1=2}",
            b"<a=1><b=2>3",
            b"<a=1>",
            b"]",
            b"[1;2",
            b"1/",
        ] {
            assert!(
                parse_value(input, YsonFormat::Text).is_err(),
                "{}",
                String::from_utf8_lossy(input)
            );
        }
        // Binary mode reads no comments.
        assert!(parse_value(b"/* c */1", YsonFormat::Binary).is_err());
    }

    #[test]
    fn separators_may_trail() {
        assert_eq!(text(b"[1;]").value.node, YsonNode::List(vec![int(1)]));
        assert_eq!(text(b"<a=1;>{b=2;}").value.attributes.unwrap().len(), 1);
    }

    #[test]
    fn deep_input_is_an_error_not_a_stack_overflow() {
        let deep = vec![b'['; 200_000];
        assert!(parse_value(&deep, YsonFormat::Text).is_err());
        assert!(parse_value(&deep, YsonFormat::Binary).is_err());
    }
}
