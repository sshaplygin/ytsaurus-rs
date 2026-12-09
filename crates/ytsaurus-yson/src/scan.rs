//! Finds where records end and does not decode them.
//!
//! A YTsaurus job reads a list fragment (`value; value; value;`) from a pipe,
//! and that stream can be much larger than memory. To read the stream in
//! parts, a reader must know two things about a buffer that is not full. The
//! reader must know where the next complete value ends, and if there is a
//! complete value.
//!
//! [`scan_value`] gives those two answers. It goes through the token stream,
//! allocates nothing and makes no value. It returns the length of the first
//! complete value, or reports that more bytes are necessary. For truncated
//! input, it returns [`Scan::Incomplete`] and not an error. Thus a call on a
//! buffer that stops in a record is safe.

use crate::{MAX_DEPTH, error::YsonError, lexer::YsonIterator, node::Token, ser::YsonFormat};

/// The result of a scan for one complete value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scan {
    /// A complete value is in the first `len` bytes of the input.
    Complete {
        /// The length of the value in bytes, from the start of the input.
        len: usize,
    },
    /// The input ends in a value. More bytes are necessary before the next
    /// call.
    ///
    /// An empty input is also `Incomplete`. The caller decides if that is the
    /// end of the stream or if more data will come.
    Incomplete,
}

/// Returns the length of the first complete YSON value in `input`.
///
/// The length includes whitespace and, in text format, comments before the
/// value, so `&input[..len]` can go directly to [`crate::from_slice`]. The
/// function does not read an item separator there: the caller removes it.
///
/// # Errors
///
/// Returns [`YsonError`] if the input is incorrect and more data cannot
/// correct it, for example an incorrect marker or a bracket with no pair.
/// An end of the bytes is not an error: it is [`Scan::Incomplete`].
///
/// # Examples
///
/// ```
/// use ytsaurus_yson::{YsonFormat, scan::{Scan, scan_value}};
///
/// // Two records; only the first is measured.
/// let input = b"{a=1};{b=2}";
/// assert_eq!(scan_value(input, YsonFormat::Text)?, Scan::Complete { len: 5 });
///
/// // A record cut short asks for more bytes instead of failing.
/// assert_eq!(scan_value(b"{a=", YsonFormat::Text)?, Scan::Incomplete);
/// # Ok::<(), ytsaurus_yson::YsonError>(())
/// ```
pub fn scan_value(input: &[u8], format: YsonFormat) -> Result<Scan, YsonError> {
    let mut lexer = YsonIterator::new(input, matches!(format, YsonFormat::Binary));

    match scan_tree(&mut lexer, 1, &mut ()) {
        Ok(()) => Ok(Scan::Complete { len: lexer.pos() }),
        // The end of the buffer in a value means that more bytes are
        // necessary, not that the input is corrupt. The caller knows if the
        // stream has more data, and thus knows which of the two it is.
        Err(YsonError::Eof | YsonError::UnexpectedEof(_)) => Ok(Scan::Incomplete),
        Err(e) => Err(e),
    }
}

/// Receives each attribute block that a scan finds to be correct.
pub(crate) trait AttributeLog {
    /// The `<` of the block ends at byte `start`. The block ends at byte
    /// `end`, after its `>`. The scan finds its values at a depth of `depth`
    /// levels.
    fn record(&mut self, start: usize, end: usize, depth: usize);
}

/// Records nothing.
impl AttributeLog for () {
    fn record(&mut self, _start: usize, _end: usize, _depth: usize) {}
}

/// `<tree> = [ <attributes> ], <object>` for a node at a depth of `depth`
/// levels.
///
/// The depth limit is [`MAX_DEPTH`], which is also the limit of the
/// deserializer and of [`crate::parse_value`]. Thus the crate can decode all
/// input that this function accepts, and a hostile stream cannot cause deep
/// recursion in the scanner.
fn scan_tree(
    lexer: &mut YsonIterator<'_>,
    depth: usize,
    log: &mut impl AttributeLog,
) -> Result<(), YsonError> {
    if depth > MAX_DEPTH {
        return Err(YsonError::Custom("Recursion limit exceeded".into()));
    }

    let mut token = lexer.next_token()?;

    if matches!(token, Token::BeginAttributes) {
        let start = lexer.pos();
        scan_fragment(lexer, depth + 1, Token::EndAttributes, log)?;
        log.record(start, lexer.pos(), depth + 1);
        token = lexer.next_token()?;
    }

    scan_object(lexer, depth, token, log)
}

fn scan_object(
    lexer: &mut YsonIterator<'_>,
    depth: usize,
    token: Token<'_>,
    log: &mut impl AttributeLog,
) -> Result<(), YsonError> {
    match token {
        Token::String(_)
        | Token::Int64(_)
        | Token::Uint64(_)
        | Token::Double(_)
        | Token::Boolean(_)
        | Token::Entity => Ok(()),

        Token::BeginList => scan_list(lexer, depth + 1, log),
        Token::BeginMap => scan_fragment(lexer, depth + 1, Token::EndMap, log),

        other => Err(YsonError::UnexpectedToken {
            expected: "a YSON value",
            found: format!("{other:?}"),
            pos: lexer.pos(),
        }),
    }
}

/// `<list-fragment> = { <list-item>, ";" }, [ <list-item> ]` until `]`. Each
/// item is at a depth of `depth` levels.
fn scan_list(
    lexer: &mut YsonIterator<'_>,
    depth: usize,
    log: &mut impl AttributeLog,
) -> Result<(), YsonError> {
    loop {
        match lexer.peek_byte()? {
            b']' => {
                lexer.next_token()?;
                return Ok(());
            }
            b';' => {
                lexer.next_token()?;
            }
            _ => scan_tree(lexer, depth, log)?,
        }
    }
}

/// `<map-fragment> = { <key-value-pair>, ";" }, [ <key-value-pair> ]` until
/// `end` (`}` for a map, `>` for an attribute block). Each value is at a
/// depth of `depth` levels. Each attribute block in the fragment goes to
/// `log`.
pub(crate) fn scan_fragment(
    lexer: &mut YsonIterator<'_>,
    depth: usize,
    end: Token<'static>,
    log: &mut impl AttributeLog,
) -> Result<(), YsonError> {
    let end_byte = match end {
        Token::EndMap => b'}',
        Token::EndAttributes => b'>',
        _ => unreachable!("scan_fragment is only called for maps and attributes"),
    };

    loop {
        let peeked = lexer.peek_byte()?;
        if peeked == end_byte {
            lexer.next_token()?;
            return Ok(());
        }
        if peeked == b';' {
            lexer.next_token()?;
            continue;
        }

        // <key-value-pair> = <string>, "=", <tree>
        match lexer.next_token()? {
            Token::String(_) => {}
            other => {
                return Err(YsonError::UnexpectedToken {
                    expected: "a map key",
                    found: format!("{other:?}"),
                    pos: lexer.pos(),
                });
            }
        }
        match lexer.next_token()? {
            Token::KeyValueSeparator => {}
            other => {
                return Err(YsonError::UnexpectedToken {
                    expected: "'='",
                    found: format!("{other:?}"),
                    pos: lexer.pos(),
                });
            }
        }
        scan_tree(lexer, depth, log)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn complete(input: &[u8], format: YsonFormat) -> usize {
        match scan_value(input, format).expect("scan must not fail") {
            Scan::Complete { len } => len,
            Scan::Incomplete => panic!("expected a complete value in {input:?}"),
        }
    }

    #[test]
    fn scans_text_scalars() {
        assert_eq!(complete(b"42", YsonFormat::Text), 2);
        assert_eq!(complete(b"42;43", YsonFormat::Text), 2);
        assert_eq!(complete(b"#", YsonFormat::Text), 1);
        assert_eq!(complete(b"%true", YsonFormat::Text), 5);
        assert_eq!(complete(br#""a;b""#, YsonFormat::Text), 5);
    }

    #[test]
    fn scans_text_composites() {
        assert_eq!(complete(b"{a=1}", YsonFormat::Text), 5);
        assert_eq!(complete(b"{a=1};{b=2}", YsonFormat::Text), 5);
        assert_eq!(complete(b"[1;2;3]", YsonFormat::Text), 7);
        assert_eq!(complete(b"{a={b=[1;2]}}", YsonFormat::Text), 13);
        assert_eq!(complete(b"{a=1;}", YsonFormat::Text), 6);
    }

    #[test]
    fn scans_attributed_values() {
        assert_eq!(complete(b"<a=1>#", YsonFormat::Text), 6);
        assert_eq!(complete(b"<a=1>#;{b=2}", YsonFormat::Text), 6);
        assert_eq!(complete(b"<a=1;b=2>[1]", YsonFormat::Text), 12);
        assert_eq!(complete(b"<a=<b=1>#>#", YsonFormat::Text), 11);
    }

    #[test]
    fn reports_truncation_as_incomplete() {
        for input in [
            b"{a=1".as_slice(),
            b"{a=",
            b"{",
            b"[1;2",
            b"<a=1>",
            b"<a=1",
            b"",
            b"\"unterminated",
        ] {
            assert_eq!(
                scan_value(input, YsonFormat::Text).expect("no error"),
                Scan::Incomplete,
                "input {:?}",
                String::from_utf8_lossy(input)
            );
        }
    }

    #[test]
    fn scans_binary_values() {
        // 0x02 int64, zigzag(1) = 2
        assert_eq!(complete(&[0x02, 0x02], YsonFormat::Binary), 2);
        // 0x01 string, zigzag(3) = 6, "abc"
        assert_eq!(complete(b"\x01\x06abc", YsonFormat::Binary), 5);
        // YSON punctuation in the bytes of a string must not change the
        // result of the scan.
        assert_eq!(complete(b"\x01\x06};]", YsonFormat::Binary), 5);
        // 0x03 double + 8 bytes
        assert_eq!(
            complete(&[0x03, 0, 0, 0, 0, 0, 0, 0, 0], YsonFormat::Binary),
            9
        );
    }

    #[test]
    fn scans_a_binary_map_and_stops_at_the_boundary() {
        // `{a=1};{a=1}`
        let one = b"{\x01\x02a=\x02\x02}";
        let mut two = one.to_vec();
        two.push(b';');
        two.extend_from_slice(one);

        assert_eq!(complete(one, YsonFormat::Binary), one.len());
        assert_eq!(complete(&two, YsonFormat::Binary), one.len());
    }

    #[test]
    fn binary_truncation_is_incomplete() {
        let full = b"{\x01\x02a=\x02\x02}";
        for cut in 0..full.len() {
            assert_eq!(
                scan_value(&full[..cut], YsonFormat::Binary).expect("no error"),
                Scan::Incomplete,
                "cut at {cut}"
            );
        }
        // A string header that gives more bytes than the input has.
        assert_eq!(
            scan_value(b"\x01\x14abc", YsonFormat::Binary).expect("no error"),
            Scan::Incomplete
        );
    }

    #[test]
    fn scans_text_tokens_in_binary_mode() {
        assert_eq!(complete(b"2;", YsonFormat::Binary), 1);
        assert_eq!(complete(b" -1 ;", YsonFormat::Binary), 3);
        assert_eq!(complete(b"%true;", YsonFormat::Binary), 5);
        assert_eq!(complete(b"[\x02\x04;2u;1.5]", YsonFormat::Binary), 11);
        assert_eq!(complete(b"[ \x02\x04 ; x ]", YsonFormat::Binary), 10);

        // `{a={b=1;a=2}};{a=#}`. The first record has a binary key and a text
        // value.
        let one = b"{\x01\x02a={b=1;a=2}}";
        let mut two = one.to_vec();
        two.extend_from_slice(b";{a=#}");
        assert_eq!(complete(one, YsonFormat::Binary), one.len());
        assert_eq!(complete(&two, YsonFormat::Binary), one.len());
    }

    #[test]
    fn a_cut_inside_a_text_token_is_incomplete() {
        // The test cuts each text token at some position: `-`, `1.5e`, `%fal`,
        // `%`, `"q`, `ide`, `-.`, `%+`, a uint64 larger than `i64::MAX` before
        // its `u`. Not one of those cuts is incorrect input.
        let mixed = b"{\x01\x02a=[-12;1.5e3;%false;\"q\";2u;ident;18446744073709551615u;-.5;\
                      %+inf;b%c];b=%true}";
        let text = b"{a=[-12;1.5e3;%false;\"q\";2u;ident;18446744073709551615u;-.5;\
                     %+inf;b%c];b=%true}";
        for (full, format) in [(&mixed[..], YsonFormat::Binary), (text, YsonFormat::Text)] {
            assert_eq!(complete(full, format), full.len());
            for cut in 0..full.len() {
                assert_eq!(
                    scan_value(&full[..cut], format).expect("no error"),
                    Scan::Incomplete,
                    "{format:?} cut at {cut}"
                );
            }
        }
    }

    #[test]
    fn a_cut_inside_a_text_comment_is_incomplete() {
        for full in [&b"/* c */1"[..], b"// c\n1", b"[1;/* c */2]"] {
            assert_eq!(complete(full, YsonFormat::Text), full.len());
            for cut in 0..full.len() {
                assert_eq!(
                    scan_value(&full[..cut], YsonFormat::Text).expect("no error"),
                    Scan::Incomplete,
                    "{:?} cut at {cut}",
                    String::from_utf8_lossy(full)
                );
            }
        }
    }

    #[test]
    fn nesting_is_limited_at_the_upstream_256_levels() {
        // Each node counts, the innermost node also, as the parser of upstream
        // counts them (`yt/yt/core/yson/parser_detail.h:171-177`).
        let nested = |depth: usize, innermost: &[u8]| {
            let mut bytes = vec![b'['; depth];
            bytes.extend_from_slice(innermost);
            bytes.extend(std::iter::repeat_n(b']', depth));
            bytes
        };
        for format in [YsonFormat::Binary, YsonFormat::Text] {
            for input in [nested(256, b""), nested(255, b"1")] {
                assert_eq!(complete(&input, format), input.len(), "{format:?}");
            }
            for input in [nested(257, b""), nested(256, b"1")] {
                assert!(
                    scan_value(&input, format).is_err(),
                    "{format:?} {}",
                    input.len()
                );
            }
        }
    }

    #[test]
    fn rejects_malformed_input() {
        // A marker that has no definition.
        assert!(scan_value(&[0x07], YsonFormat::Binary).is_err());
        // Binary mode does not read comments.
        assert!(scan_value(b"/* c */\x02\x02", YsonFormat::Binary).is_err());
        assert!(scan_value(b"[\x02\x02;/]", YsonFormat::Binary).is_err());
        // An incorrect text literal in a binary list.
        assert!(scan_value(b"[%x]", YsonFormat::Binary).is_err());
        // A number that does not parse and does not go to the end of the input.
        assert!(scan_value(b"[18446744073709551616u]", YsonFormat::Binary).is_err());
        assert!(scan_value(b"[-.]", YsonFormat::Binary).is_err());
        assert!(scan_value(b"[18446744073709551615]", YsonFormat::Binary).is_err());
        // A map with no `=`.
        assert!(scan_value(b"{a 1}", YsonFormat::Text).is_err());
        // A bracket that ends a list, with no list open.
        assert!(scan_value(b"]", YsonFormat::Text).is_err());
    }

    #[test]
    fn rejects_deep_nesting() {
        let deep = vec![b'['; MAX_DEPTH + 10];
        assert!(scan_value(&deep, YsonFormat::Text).is_err());
    }

    #[test]
    fn text_comments_count_toward_the_value() {
        // The length includes the comment before the value, so the parser
        // can parse the slice again with no change.
        assert_eq!(complete(b"/* c */42", YsonFormat::Text), 9);
        assert_eq!(complete(b"  42", YsonFormat::Text), 4);
    }
}
