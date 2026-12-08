//! Binary mode also reads text tokens, as the lexer of YTsaurus does.
//!
//! The HTTP proxy copies a stored `any` value into a binary response byte for
//! byte. A value that a client wrote as text YSON stays text there, so a
//! binary `lookup_rows` response can hold `{\x01\x02a=2}`. Each test compares
//! a mixed input below with the same document fully in text.

use std::collections::BTreeMap;

use serde::Deserialize;
use ytsaurus_yson::{StreamDeserializer, YsonFormat, YsonNode, YsonValue, from_slice, to_vec};

/// `(mixed, text)`: the input in binary mode and the same input fully in text.
const MIXED: &[(&[u8], &[u8])] = &[
    // Text scalars in a binary list, with no whitespace.
    (
        b"[\x02\x04;2;-1;2u;1.5;%true;%false;#;\"quoted\";ident;[1;2];{b=1;a=2}]",
        b"[2;2;-1;2u;1.5;%true;%false;#;\"quoted\";ident;[1;2];{b=1;a=2}]",
    ),
    // The same with whitespace between all tokens.
    (
        b"[ \x02\x04 ; 2 ;\n-1;\t2u ; 1.5; %true ;%false; # ; \"quoted\" ; ident ; \
          [ 1 ; 2 ] ; { b = 1 ; a = 2 } ]",
        b"[2;2;-1;2u;1.5;%true;%false;#;\"quoted\";ident;[1;2];{b=1;a=2}]",
    ),
    // Binary keys, text values: the shape of a row that a client reads through
    // HTTP.
    (
        b"{\x01\x06key=\x02\x02;\x01\x06val={b=1;a=2};\x01\x02c=\"x\"}",
        b"{key=1;val={b=1;a=2};c=x}",
    ),
    // Text keys, binary values.
    (b"{a=\x02\x04;b=\x05;c=\x06\x07}", b"{a=2;b=%true;c=7u}"),
    // Binary nested in text, which is nested in binary.
    (b"[\x02\x02;[2;[\x01\x02x;y]]]", b"[1;[2;[x;y]]]"),
    // Attributes in each of the two forms.
    (b"<\x01\x02a=1>\x02\x04", b"<a=1>2"),
    (b"<a=\x02\x02>{b=%false}", b"<a=1>{b=%false}"),
    // The whitespace of upstream includes `\v`. `%` continues an unquoted
    // string. `%+inf` is infinity.
    (b"[\x02\x02;\x0b2]", b"[1;2]"),
    (b"{\x01\x02a=b%c}", b"{a=\"b%c\"}"),
    (b"[\x02\x02;%+inf]", b"[1;%inf]"),
    // Top-level text scalars, with whitespace around them.
    (b" -7 ", b"-7"),
    (b"%nan", b"%nan"),
    (b"#", b"#"),
];

fn decode(input: &[u8], format: YsonFormat) -> YsonValue {
    from_slice(input, format)
        .unwrap_or_else(|e| panic!("{:?}: {e}", String::from_utf8_lossy(input)))
}

/// `NaN != NaN`, so the function compares through the binary encoding.
fn assert_same(left: &YsonValue, right: &YsonValue, input: &[u8]) {
    let left = to_vec(left, YsonFormat::Binary).expect("encode");
    let right = to_vec(right, YsonFormat::Binary).expect("encode");
    assert_eq!(left, right, "{:?}", String::from_utf8_lossy(input));
}

#[test]
fn binary_mode_reads_text_tokens_as_their_text_spelling() {
    for (mixed, text) in MIXED {
        assert_same(
            &decode(mixed, YsonFormat::Binary),
            &decode(text, YsonFormat::Text),
            mixed,
        );
    }
}

#[test]
fn text_scalars_decode_to_the_expected_nodes() {
    let value = decode(
        b"[2;-1;2u;1.5;%true;%false;#;\"quoted\";ident]",
        YsonFormat::Binary,
    );
    let YsonNode::List(items) = value.node else {
        panic!("not a list: {value:?}");
    };
    let nodes: Vec<YsonNode> = items.into_iter().map(|item| item.node).collect();
    assert_eq!(
        nodes,
        [
            YsonNode::Int64(2),
            YsonNode::Int64(-1),
            YsonNode::Uint64(2),
            YsonNode::Double(1.5),
            YsonNode::Boolean(true),
            YsonNode::Boolean(false),
            YsonNode::Entity,
            YsonNode::String(b"quoted".to_vec()),
            YsonNode::String(b"ident".to_vec()),
        ]
    );
}

#[test]
fn a_mixed_row_decodes_into_a_typed_struct() {
    #[derive(Deserialize, Debug, PartialEq)]
    struct Row {
        key: i64,
        val: BTreeMap<String, i64>,
        c: String,
    }

    let row: Row = from_slice(MIXED[2].0, YsonFormat::Binary).expect("decode");
    assert_eq!(
        row,
        Row {
            key: 1,
            val: BTreeMap::from([("a".to_owned(), 2), ("b".to_owned(), 1)]),
            c: "x".to_owned(),
        }
    );
}

/// The lexer removes the escapes of a quoted string as `UnescapeC` of
/// upstream does (`util/string/escape.cpp` at ytsaurus/ytsaurus@b335ac7), in
/// the two modes.
#[test]
fn quoted_string_escapes_follow_upstream() {
    let cases: [(&[u8], &[u8]); 16] = [
        (br#""\a\b\f\v""#, b"\x07\x08\x0c\x0b"),
        (br#""\n\r\t\\\"""#, b"\n\r\t\\\""),
        (br#""\x41\x7""#, b"A\x07"),
        (br#""\x4g""#, b"\x04g"),
        (br#""\x""#, b"x"),
        (br#""\xg""#, b"xg"),
        (br#""\u0041\u00e9""#, "A\u{e9}".as_bytes()),
        (br#""\u004""#, b"u004"),
        (br#""\U0001F600""#, "\u{1F600}".as_bytes()),
        (br#""\U0001F60""#, b"U0001F60"),
        (br#""\ud83d\ude00""#, "\u{1F600}".as_bytes()),
        // A lead surrogate before a `\u` that is not a trail surrogate: one
        // broken rune.
        (br#""\ud83d\u0041""#, "\u{FFFD}".as_bytes()),
        // The lexer encodes a lone surrogate as it encodes each other code
        // point.
        (br#""\ud83dx""#, b"\xed\xa0\xbdx"),
        (br#""\101\0\777""#, b"A\x00\x3f7"),
        // An unknown escape is the character.
        (br#""\q\'""#, b"q'"),
        (br#""\u""#, b"u"),
    ];
    for (input, expected) in cases {
        for format in [YsonFormat::Binary, YsonFormat::Text] {
            assert_eq!(
                decode(input, format).node,
                YsonNode::String(expected.to_vec()),
                "{format:?} {:?}",
                String::from_utf8_lossy(input)
            );
        }
    }
}

/// Whitespace and bytes that look like text in a binary string payload are
/// part of the string. The lexer reads the payload by its length and does not
/// divide it into tokens.
#[test]
fn binary_string_payloads_are_not_lexed() {
    let value = decode(b"[\x01\x0c 2;/*\n;3]", YsonFormat::Binary);
    let YsonNode::List(items) = value.node else {
        panic!("not a list: {value:?}");
    };
    assert_eq!(items[0].node, YsonNode::String(b" 2;/*\n".to_vec()));
    assert_eq!(items[1].node, YsonNode::Int64(3));
}

#[test]
fn the_streaming_parser_reads_mixed_list_fragments() {
    let input = b"{\x01\x02a=1};\n2;\x02\x06; [\x02\x02;x] ;";
    let mut stream = StreamDeserializer::<YsonValue>::new(input, true);
    let mut nodes = Vec::new();
    while let Some(item) = stream.next_item().expect("valid fragment") {
        nodes.push(item.node);
    }
    assert_eq!(nodes.len(), 4);
    assert_eq!(nodes[1], YsonNode::Int64(2));
    assert_eq!(nodes[2], YsonNode::Int64(3));
}

/// Incorrect mixed input is an error, not a panic and not an endless loop.
/// Binary mode rejects a `/`, with or without a comment after it: comments
/// are not YSON.
#[test]
fn malformed_mixed_input_errors_without_hanging() {
    use std::{sync::mpsc, thread, time::Duration};

    let cases: [&[u8]; 15] = [
        b"/",
        b"/a",
        b"/* comment */\x02\x02",
        b"// comment\n\x02\x02",
        b"[\x02\x04;/]",
        b"{\x01\x02a=/b}",
        b"[%tru]",
        b"[%x]",
        b"[1e]",
        b"[-]",
        b"{\x01\x02a 2}",
        b"{a=}",
        b"[2;!]",
        b"[\x07]",
        b"[\"unterminated",
    ];

    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for case in cases {
            let result: Result<YsonValue, _> = from_slice(case, YsonFormat::Binary);
            assert!(
                result.is_err(),
                "{:?} decoded to {result:?}",
                String::from_utf8_lossy(case)
            );
        }
        let _ = tx.send(());
    });

    assert!(
        rx.recv_timeout(Duration::from_secs(10)).is_ok(),
        "the binary-mode parser panicked or hung on malformed mixed input"
    );
}
