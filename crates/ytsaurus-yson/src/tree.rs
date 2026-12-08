//! Reads one YSON value as a [`YsonValue`] directly from the tokens.
//!
//! The parser reads attributes only from `<...>`, so each map key stays a map
//! key, and that includes `@x` and `$value`. [`parse_value`] reads a full
//! document with these rules. The serde `Deserializer` of this crate reads a
//! `YsonValue` with the same parser, unless serde first keeps the value in a
//! buffer (refer to [`YsonValue`]).

use std::collections::BTreeMap;

use crate::{
    MAX_DEPTH, error::YsonError, lexer::YsonIterator, node::Token, node::YsonNode, node::YsonValue,
    ser::YsonFormat,
};

/// One YSON value that [`parse_value`] read, and the other facts that the
/// input gave.
///
/// Only [`parse_value`] makes it. A caller reads its fields, and a pattern on
/// it must have `..`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ParsedValue {
    /// The value. A repeated key keeps its last value. An empty attribute
    /// block (`<>`) is `attributes: None`.
    pub value: YsonValue,
    /// `true` if the top-level value has an attribute block. `<>` is also an
    /// attribute block.
    pub top_level_attributes: bool,
    /// The first key, in input order, that one map or one attribute map
    /// repeats, at all depths.
    pub repeated_key: Option<RepeatedKey>,
}

/// A key that one map or one attribute map repeats.
///
/// Only [`parse_value`] makes it, in [`ParsedValue::repeated_key`]. A caller
/// reads its fields, and a pattern on it must have `..`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RepeatedKey {
    /// The key, as bytes.
    pub key: Vec<u8>,
    /// `true` if the key is an attribute name, `false` if it is a map key.
    pub in_attributes: bool,
}

/// Reads one YSON value, and only one, with its attributes apart from its
/// map keys.
///
/// Only `<...>` holds attributes: `{"@x"=1;"$value"=2}` is a map with two
/// keys. Whitespace can be around the value, and in text format comments
/// also. The nesting limit is the limit of upstream: 256 nodes, with the
/// innermost node in the count.
///
/// # Errors
///
/// Returns [`YsonError`] if `input` is not one value, and only one, in
/// `format`, or has more than 256 levels of nodes.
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
    let (top_level_attributes, read, repeated_key) = parse(input, format, false)?;
    Ok(ParsedValue {
        value: read.into_value(),
        top_level_attributes,
        repeated_key,
    })
}

/// One YSON value that [`parse_entries`] read.
///
/// A subsequent version can add variants and fields. Thus a `match` on this
/// type must have a `_` arm, and a pattern on `Map` must have `..`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Entries {
    /// The value is a map. The variant has its entries in input order. A
    /// repeated key occurs one time, at its first position, with its last
    /// value. Maps in the values are [`YsonNode::Map`], sorted.
    #[non_exhaustive]
    Map {
        /// The attributes of the map. An empty block (`<>`) is `None`.
        attributes: Option<BTreeMap<Vec<u8>, YsonValue>>,
        /// The entries, in input order.
        entries: Vec<(Vec<u8>, YsonValue)>,
    },
    /// The value is not a map. It is the value as [`parse_value`] reads it.
    Other(YsonValue),
}

/// Reads one YSON value, and only one, as [`parse_value`] does, but a map at
/// the top level keeps its entries in input order.
///
/// # Errors
///
/// The errors are those of [`parse_value`].
///
/// ```
/// use ytsaurus_yson::{Entries, YsonFormat, parse_entries};
///
/// let Entries::Map { entries, .. } = parse_entries(b"{z=1;a=2;z=3}", YsonFormat::Text)? else {
///     panic!()
/// };
/// let keys: Vec<&[u8]> = entries.iter().map(|(key, _)| key.as_slice()).collect();
/// assert_eq!(keys, [&b"z"[..], b"a"]);
/// assert_eq!(entries[0].1.as_i64(), Some(3));
/// # Ok::<(), ytsaurus_yson::YsonError>(())
/// ```
pub fn parse_entries(input: &[u8], format: YsonFormat) -> Result<Entries, YsonError> {
    Ok(match parse(input, format, true)?.1 {
        Read::Value(value) => Entries::Other(value),
        Read::Entries {
            attributes,
            entries,
        } => Entries::Map {
            attributes,
            entries,
        },
    })
}

/// Reads one value and makes sure that nothing comes after it. With
/// `ordered`, it reads a top-level map as [`Read::Entries`].
fn parse(
    input: &[u8],
    format: YsonFormat,
    ordered: bool,
) -> Result<(bool, Read, Option<RepeatedKey>), YsonError> {
    let mut lexer = YsonIterator::new(input, matches!(format, YsonFormat::Binary));
    let mut parser = Parser {
        lexer: &mut lexer,
        repeated_key: None,
        ordered,
        max_depth: MAX_DEPTH,
        attributes_only: false,
    };
    let (top_level_attributes, read) = parser.value()?;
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
    Ok((top_level_attributes, read, repeated_key))
}

/// Reads the value at the position of the lexer. A maximum of `max_depth`
/// nodes can be around the value, with the value in the count. A repeated
/// key keeps its last value.
pub(crate) fn read_value(
    lexer: &mut YsonIterator<'_>,
    max_depth: usize,
) -> Result<YsonValue, YsonError> {
    let mut parser = Parser {
        lexer,
        repeated_key: None,
        ordered: false,
        max_depth,
        attributes_only: false,
    };
    Ok(parser.value()?.1.into_value())
}

/// Reads the attribute block at the position of the lexer as a map, and does
/// not read the value of the block. No block gives an empty map. `max_depth`
/// counts as it does in [`read_value`], and the block counts as the node.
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
        ordered: false,
        max_depth,
        attributes_only: true,
    };
    Ok(parser.value()?.1.into_value())
}

type Map = BTreeMap<Vec<u8>, YsonValue>;

/// The result of [`Parser::value`].
enum Read {
    Value(YsonValue),
    /// A top-level map that the parser read in order.
    Entries {
        attributes: Option<Map>,
        entries: Vec<(Vec<u8>, YsonValue)>,
    },
}

impl Read {
    fn into_value(self) -> YsonValue {
        match self {
            Read::Value(value) => value,
            Read::Entries {
                attributes,
                entries,
            } => YsonValue {
                attributes,
                node: YsonNode::Map(entries.into_iter().collect()),
            },
        }
    }
}

/// Keeps each repeated key one time, at its first position, with its last
/// value. The function compares the keys one time, sorted, so a wide map
/// costs `n log n`.
fn merge_repeated_keys(entries: &mut Vec<(Vec<u8>, YsonValue)>) {
    let mut order: Vec<usize> = (0..entries.len()).collect();
    order.sort_unstable_by(|&a, &b| entries[a].0.cmp(&entries[b].0).then(a.cmp(&b)));
    if order
        .windows(2)
        .all(|pair| entries[pair[0]].0 != entries[pair[1]].0)
    {
        return;
    }
    let mut keep = vec![true; entries.len()];
    let mut moves = Vec::new();
    for run in order.chunk_by(|&a, &b| entries[a].0 == entries[b].0) {
        if let [first, .., last] = *run {
            moves.push((first, last));
            for &at in &run[1..] {
                keep[at] = false;
            }
        }
    }
    // The keys of a run are equal, so a swap moves only the last value.
    for (first, last) in moves {
        entries.swap(first, last);
    }
    let mut keep = keep.into_iter();
    entries.retain(|_| keep.next().unwrap_or(true));
}

/// A list, a map or an attribute block before the parser reads the bracket
/// that ends it.
struct Frame {
    /// The attributes of the node that has this list or map as its body.
    attributes: Option<Map>,
    kind: Kind,
}

enum Kind {
    List(Vec<YsonValue>),
    /// A map, or an attribute block. `key` is the key of the value that the
    /// parser reads next.
    Map {
        map: Map,
        key: Vec<u8>,
        in_attributes: bool,
    },
    /// A top-level map that the parser reads in order. The parser reads the
    /// value of the last entry next. The parser merges a repeated key when
    /// the map closes.
    Entries(Vec<(Vec<u8>, YsonValue)>),
}

impl Kind {
    fn end(&self) -> u8 {
        match self {
            Kind::List(_) => b']',
            Kind::Map {
                in_attributes: true,
                ..
            } => b'>',
            Kind::Map { .. } | Kind::Entries(_) => b'}',
        }
    }
}

/// The item that the parser reads next.
enum Step {
    /// A node, or the body of a node after the parser read its attributes.
    Node,
    /// A key and its `=`, in the innermost frame.
    Key,
    /// The parser read the bracket that ends the innermost frame.
    Close,
    /// A value is complete. It goes into the innermost frame, if there is one.
    Done(YsonValue),
}

struct Parser<'l, 'a> {
    lexer: &'l mut YsonIterator<'a>,
    repeated_key: Option<RepeatedKey>,
    /// `true` if the parser reads a top-level map as [`Kind::Entries`].
    ordered: bool,
    /// The maximum number of node levels in the value, with the value in the
    /// count.
    max_depth: usize,
    /// `true` if the value is only an attribute block, which the parser reads
    /// as a map.
    attributes_only: bool,
}

impl Parser<'_, '_> {
    /// Reads one value and returns `true` with it if it has top-level
    /// attributes. The parser keeps open containers in `stack`, not in
    /// recursion, so no input can overflow the call stack. `stack.len()` is
    /// the depth of the node that the parser reads next, minus one.
    fn value(&mut self) -> Result<(bool, Read), YsonError> {
        let mut stack: Vec<Frame> = Vec::new();
        let mut top_level_attributes = false;
        // The attributes of the node for which the parser reads the body next.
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
                            let kind = if self.ordered && stack.is_empty() {
                                Kind::Entries(Vec::new())
                            } else {
                                Kind::Map {
                                    map: Map::new(),
                                    key: Vec::new(),
                                    in_attributes: false,
                                }
                            };
                            stack.push(Frame {
                                attributes: attributes.take(),
                                kind,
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
                    match stack.last_mut().map(|frame| &mut frame.kind) {
                        Some(Kind::Map {
                            map,
                            key: slot,
                            in_attributes,
                        }) => {
                            if self.repeated_key.is_none() && map.contains_key(&key) {
                                self.repeated_key = Some(RepeatedKey {
                                    key: key.clone(),
                                    in_attributes: *in_attributes,
                                });
                            }
                            *slot = key;
                        }
                        Some(Kind::Entries(entries)) => {
                            entries.push((
                                key,
                                YsonValue {
                                    attributes: None,
                                    node: YsonNode::Entity,
                                },
                            ));
                        }
                        _ => {}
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
                        // This is always the outermost frame, so there is no
                        // frame to put the value into.
                        Kind::Entries(mut entries) => {
                            merge_repeated_keys(&mut entries);
                            return Ok((
                                top_level_attributes,
                                Read::Entries {
                                    attributes: non_empty(frame.attributes),
                                    entries,
                                },
                            ));
                        }
                    }
                }
                Step::Done(value) => {
                    let Some(frame) = stack.last_mut() else {
                        return Ok((top_level_attributes, Read::Value(value)));
                    };
                    let end = frame.kind.end();
                    match &mut frame.kind {
                        Kind::List(items) => items.push(value),
                        Kind::Map { map, key, .. } => {
                            map.insert(std::mem::take(key), value);
                        }
                        Kind::Entries(entries) => {
                            if let Some(entry) = entries.last_mut() {
                                entry.1 = value;
                            }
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

    /// After the bracket that starts a map or an attribute block.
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

/// An empty attribute block is the same as no attributes.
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

    fn entries(input: &[u8]) -> (Option<Map>, Vec<(Vec<u8>, YsonValue)>) {
        match parse_entries(input, YsonFormat::Text) {
            Ok(Entries::Map {
                attributes,
                entries,
            }) => (attributes, entries),
            other => panic!("{}: {other:?}", String::from_utf8_lossy(input)),
        }
    }

    fn keys(entries: &[(Vec<u8>, YsonValue)]) -> Vec<&[u8]> {
        entries.iter().map(|(key, _)| key.as_slice()).collect()
    }

    #[test]
    fn entries_keep_the_input_order_and_inner_maps_sort() {
        let (attributes, read) = entries(b"<b=1;a=2>{z=1;a={y=1;x=2};\"@k\"=3}");
        assert_eq!(keys(&read), [&b"z"[..], b"a", b"@k"]);
        assert_eq!(
            read[1].1.node,
            YsonNode::Map(Map::from([
                (b"x".to_vec(), int(2)),
                (b"y".to_vec(), int(1))
            ]))
        );
        assert_eq!(attributes.unwrap().len(), 2);
        assert_eq!(entries(b"<>{}"), (None, Vec::new()));
    }

    #[test]
    fn a_repeated_entry_stays_where_it_first_was_with_its_last_value() {
        let (_, read) = entries(b"{b=1;a=2;b=3;}");
        assert_eq!(keys(&read), [&b"b"[..], b"a"]);
        assert_eq!((&read[0].1, &read[1].1), (&int(3), &int(2)));
        let (_, read) = entries(b"{b=1;a=2;b=3;c=4;b=5;a=6}");
        assert_eq!(keys(&read), [&b"b"[..], b"a", b"c"]);
        assert_eq!(
            read.iter()
                .map(|(_, value)| value.as_i64())
                .collect::<Vec<_>>(),
            [Some(5), Some(6), Some(4)]
        );

        // The map is sufficiently wide to show a quadratic search.
        let mut wide = b"{".to_vec();
        for n in (0..100).rev() {
            wide.extend_from_slice(format!("k{n}={n};").as_bytes());
        }
        wide.extend_from_slice(b"k99=-1;k0=-2;k70=-3}");
        let (_, read) = entries(&wide);
        assert_eq!(read.len(), 100);
        assert_eq!(read[0], (b"k99".to_vec(), int(-1)));
        assert_eq!(read[29], (b"k70".to_vec(), int(-3)));
        assert_eq!(read[99], (b"k0".to_vec(), int(-2)));
        assert_eq!(read[50], (b"k49".to_vec(), int(49)));
    }

    #[test]
    fn anything_but_a_map_reads_as_parse_value_reads_it() {
        for input in [&b"<a=1>#"[..], b"[{b=1;a=2}]", b"5"] {
            assert_eq!(
                parse_entries(input, YsonFormat::Text).unwrap(),
                Entries::Other(text(input).value)
            );
        }
    }

    #[test]
    fn entries_are_read_as_strictly_as_a_value() {
        let at_limit = [&b"{a="[..], &[b'['; 255], &[b']'; 255], b"}"].concat();
        assert!(parse_entries(&at_limit, YsonFormat::Text).is_ok());
        let past = [&b"{a="[..], &[b'['; 256], &[b']'; 256], b"}"].concat();
        for input in [&past[..], b"{a=1} 2", b"{a=1 b=2}", b"{a}", b"{a=1"] {
            assert_eq!(
                parse_entries(input, YsonFormat::Text).is_err(),
                parse_value(input, YsonFormat::Text).is_err(),
                "{}",
                String::from_utf8_lossy(input)
            );
            assert!(parse_entries(input, YsonFormat::Text).is_err());
        }
        let binary = parse_entries(b"{\x01\x02z=\x02\x02;\x01\x02a=#}", YsonFormat::Binary);
        let Ok(Entries::Map { entries, .. }) = binary else {
            panic!("{binary:?}")
        };
        assert_eq!(keys(&entries), [&b"z"[..], b"a"]);
    }
}
