use std::borrow::Cow;

use crate::{error::YsonError, node::Token};

#[derive(Clone, Copy)]
pub(crate) struct YsonIterator<'a> {
    input: &'a [u8],
    pos: usize,
    pub(crate) is_binary: bool,
}

impl<'a> YsonIterator<'a> {
    pub fn new(input: &'a [u8], is_binary: bool) -> Self {
        Self {
            input,
            pos: 0,
            is_binary,
        }
    }

    /// Byte offset of the cursor, i.e. how much of `input` has been consumed.
    pub(crate) fn pos(&self) -> usize {
        self.pos
    }

    /// Moves the cursor to `pos`, which must be a token boundary of the input.
    pub(crate) fn set_pos(&mut self, pos: usize) {
        self.pos = pos;
    }

    pub(crate) fn peek_byte(&mut self) -> Result<u8, YsonError> {
        // Most cursors sit on a token already; skip nothing then.
        if let Some(&byte) = self.input.get(self.pos)
            && !is_space(byte)
            && byte != b'/'
        {
            return Ok(byte);
        }
        self.skip_ignored();
        if self.pos >= self.input.len() {
            return Err(YsonError::Eof);
        }
        Ok(self.input[self.pos])
    }

    /// Reads the next token.
    ///
    /// Binary mode reads text tokens too. YSON is one grammar with two
    /// spellings per scalar, and YTsaurus's own lexer reads both in one
    /// stream: `TLexer::ParseToken` in `yt/yt/core/yson/lexer_detail.h`
    /// dispatches every byte through one table holding the binary markers
    /// next to the text starts. Servers do emit mixed streams: the HTTP proxy
    /// copies stored `any` bytes into a binary response unchanged, and those
    /// bytes may have been written as text. Text mode reads text only.
    pub(crate) fn next_token(&mut self) -> Result<Token<'a>, YsonError> {
        // Binary input is markers and structural bytes, read here directly;
        // whitespace and text tokens take the general path.
        if self.is_binary
            && let Some(&byte) = self.input.get(self.pos)
        {
            let token = match byte {
                0x01..=0x06 => return self.parse_binary_token(),
                b'#' => Token::Entity,
                b'<' => Token::BeginAttributes,
                b'>' => Token::EndAttributes,
                b'[' => Token::BeginList,
                b']' => Token::EndList,
                b'{' => Token::BeginMap,
                b'}' => Token::EndMap,
                b'=' => Token::KeyValueSeparator,
                b';' => Token::ItemSeparator,
                _ => return self.next_mixed_token(),
            };
            self.pos += 1;
            return Ok(token);
        }
        self.skip_ignored();
        if self.pos >= self.input.len() {
            return Err(YsonError::Eof);
        }
        self.parse_text_token()
    }

    /// Binary mode, cursor on whitespace or a text token: skips the
    /// whitespace and reads whichever token follows.
    #[inline(never)]
    fn next_mixed_token(&mut self) -> Result<Token<'a>, YsonError> {
        self.skip_ignored();
        if self.pos >= self.input.len() {
            return Err(YsonError::Eof);
        }
        match self.input[self.pos] {
            0x01..=0x06 => self.parse_binary_token(),
            _ => self.parse_text_token(),
        }
    }

    /// Reads a binary scalar; the byte at the cursor is one of `0x01..=0x06`.
    fn parse_binary_token(&mut self) -> Result<Token<'a>, YsonError> {
        let byte = self.input[self.pos];
        self.pos += 1;

        match byte {
            0x01 => {
                // String 0x01 + length + data(<length> bytes)

                let (len, read) = crate::varint::read_varint(&self.input[self.pos..])?;
                self.pos += read;
                if len < 0 {
                    return Err(YsonError::Custom("String length cannot be negative".into()));
                }
                let len = len as usize;
                let s = self
                    .input
                    .get(self.pos..self.pos + len)
                    .ok_or(YsonError::UnexpectedEof(self.pos))?;
                self.pos += len;
                Ok(Token::String(Cow::Borrowed(s)))
            }

            0x02 => {
                // Int64 0x02 + value

                let (val, read) = crate::varint::read_varint(&self.input[self.pos..])?;
                self.pos += read;
                Ok(Token::Int64(val))
            }

            0x03 => {
                // Double 0x03 + double

                let bytes = self
                    .input
                    .get(self.pos..self.pos + 8)
                    .ok_or(YsonError::UnexpectedEof(self.pos))?;
                let val = f64::from_le_bytes(bytes.try_into().unwrap());
                self.pos += 8;
                Ok(Token::Double(val))
            }

            // Boolean 0x04 => False | 0x05 => True
            0x04 => Ok(Token::Boolean(false)),
            0x05 => Ok(Token::Boolean(true)),

            0x06 => {
                // UInt64 0x06 + value

                let (val, read) = crate::varint::read_uvarint(&self.input[self.pos..])?;
                self.pos += read;
                Ok(Token::Uint64(val))
            }

            _ => unreachable!("next_token dispatches only 0x01..=0x06 here"),
        }
    }

    fn parse_text_token(&mut self) -> Result<Token<'a>, YsonError> {
        let byte = self.input[self.pos];

        match byte {
            b'[' => {
                self.pos += 1;
                Ok(Token::BeginList)
            }
            b']' => {
                self.pos += 1;
                Ok(Token::EndList)
            }
            b'{' => {
                self.pos += 1;
                Ok(Token::BeginMap)
            }
            b'}' => {
                self.pos += 1;
                Ok(Token::EndMap)
            }
            b'<' => {
                self.pos += 1;
                Ok(Token::BeginAttributes)
            }
            b'>' => {
                self.pos += 1;
                Ok(Token::EndAttributes)
            }
            b'=' => {
                self.pos += 1;
                Ok(Token::KeyValueSeparator)
            }
            b';' => {
                self.pos += 1;
                Ok(Token::ItemSeparator)
            }
            b'#' => {
                self.pos += 1;
                Ok(Token::Entity)
            }

            b'"' => self.parse_text_quoted_string(),

            b'0'..=b'9' | b'-' | b'+' => self.parse_text_number(),

            b'%' => self.parse_text_special_value(),

            _ if byte.is_ascii_alphabetic() || byte == b'_' => self.parse_text_unquoted_string(),

            // A `/` that ends the input may open a comment once more bytes
            // arrive: truncated, not malformed. Binary mode reads no comments.
            b'/' if !self.is_binary && self.pos + 1 == self.input.len() => {
                Err(YsonError::UnexpectedEof(self.input.len()))
            }

            _ => Err(YsonError::InvalidMarker(byte, self.pos)),
        }
    }

    /// Skips whitespace in both modes, and comments in text mode only.
    ///
    /// Whitespace is upstream's set, `\t`, `\n`, `\v`, `\f`, `\r` and space
    /// (`IsSpace` in `yt/yt/core/misc/parser_helpers.cpp`). No binary token
    /// starts with one of those bytes, so skipping them leaves pure binary
    /// input decoding as before. Comments are not YSON: upstream skips
    /// whitespace alone (`SkipSpaceAndGetChar` in `yt/yt/core/yson/detail.h`)
    /// and reads `/` as a token. Text mode keeps the comments this crate
    /// inherited; binary mode reads what a server sends, which has none, so
    /// there a `/` is an invalid marker.
    fn skip_ignored(&mut self) {
        while self.pos < self.input.len() {
            let byte = self.input[self.pos];

            if is_space(byte) {
                self.pos += 1;
                continue;
            }

            if !self.is_binary && byte == b'/' && self.pos + 1 < self.input.len() {
                match self.input[self.pos + 1] {
                    b'/' => {
                        self.pos += 2;
                        while self.pos < self.input.len() && self.input[self.pos] != b'\n' {
                            self.pos += 1;
                        }
                        continue;
                    }
                    b'*' => {
                        self.pos += 2;
                        let mut terminated = false;
                        while self.pos + 1 < self.input.len() {
                            if self.input[self.pos] == b'*' && self.input[self.pos + 1] == b'/' {
                                self.pos += 2;
                                terminated = true;
                                break;
                            }
                            self.pos += 1;
                        }
                        if !terminated {
                            // Unterminated block comment: consume to EOF rather
                            // than leaving a stray byte for the tokenizer.
                            self.pos = self.input.len();
                        }
                        continue;
                    }
                    // A `/` that opens neither a line nor a block comment is not
                    // ignorable. Falling through to `continue` here would spin
                    // forever, because neither branch advanced `pos`; break
                    // instead and let the tokenizer reject the byte.
                    _ => break,
                }
            }
            break;
        }
    }

    fn parse_text_quoted_string(&mut self) -> Result<Token<'a>, YsonError> {
        self.pos += 1;
        let start = self.pos;
        let mut has_escapes = false;

        let mut current = self.pos;
        while current < self.input.len() {
            match self.input[current] {
                b'"' => break,
                b'\\' => {
                    has_escapes = true;
                    current += 2;
                }
                _ => current += 1,
            }
        }

        if current >= self.input.len() {
            return Err(YsonError::UnexpectedEof(current));
        }

        if !has_escapes {
            let slice = &self.input[start..current];
            self.pos = current + 1;
            return Ok(Token::String(Cow::Borrowed(slice)));
        }

        let mut buf = Vec::with_capacity(current - start);
        while self.pos < self.input.len() {
            let b = self.input[self.pos];
            if b == b'"' {
                self.pos += 1;
                return Ok(Token::String(Cow::Owned(buf)));
            }

            if b == b'\\' {
                self.pos += 1;
                if self.pos >= self.input.len() {
                    return Err(YsonError::UnexpectedEof(self.pos));
                }

                // Upstream's escape set, `UnescapeC` in `util/string/escape.cpp`.
                // The closing quote is known to exist, and no hex digit is a
                // quote, so the digit runs below end inside the string.
                let rest = &self.input[self.pos + 1..];
                match self.input[self.pos] {
                    b'a' => buf.push(0x07),
                    b'b' => buf.push(0x08),
                    b'f' => buf.push(0x0C),
                    b'n' => buf.push(b'\n'),
                    b'r' => buf.push(b'\r'),
                    b't' => buf.push(b'\t'),
                    b'v' => buf.push(0x0B),
                    // One or two hex digits; with none, the `x` itself.
                    b'x' => match hex_digits(rest, 2) {
                        0 => buf.push(b'x'),
                        digits => {
                            buf.push(hex_value(&rest[..digits]) as u8);
                            self.pos += digits;
                        }
                    },
                    // Four hex digits, a surrogate pair as two `\u` escapes;
                    // fewer digits leave the `u` itself.
                    b'u' if hex_digits(rest, 4) == 4 => {
                        let lead = hex_value(&rest[..4]);
                        let trail = rest
                            .get(4..6)
                            .filter(|escape| *escape == b"\\u")
                            .and_then(|_| rest.get(6..))
                            .filter(|digits| hex_digits(digits, 4) == 4)
                            .map(|digits| hex_value(&digits[..4]));
                        match trail {
                            Some(trail) if (0xD800..=0xDBFF).contains(&lead) => {
                                let rune = if (0xDC00..=0xDFFF).contains(&trail) {
                                    0x10000 + ((lead - 0xD800) << 10) + (trail - 0xDC00)
                                } else {
                                    0xFFFD
                                };
                                push_utf8(&mut buf, rune);
                                self.pos += 10;
                            }
                            _ => {
                                push_utf8(&mut buf, lead);
                                self.pos += 4;
                            }
                        }
                    }
                    b'U' if hex_digits(rest, 8) == 8 => {
                        push_utf8(&mut buf, hex_value(&rest[..8]));
                        self.pos += 8;
                    }
                    b'0'..=b'7' => {
                        let mut val = self.input[self.pos] - b'0';
                        if self.pos + 1 < self.input.len()
                            && (b'0'..=b'7').contains(&self.input[self.pos + 1])
                        {
                            val = val * 8 + (self.input[self.pos + 1] - b'0');
                            self.pos += 1;
                            if self.pos + 1 < self.input.len()
                                && (b'0'..=b'7').contains(&self.input[self.pos + 1])
                            {
                                let next_val =
                                    u16::from(val) * 8 + u16::from(self.input[self.pos + 1] - b'0');
                                if next_val <= 255 {
                                    val = next_val as u8;
                                    self.pos += 1;
                                }
                            }
                        }
                        buf.push(val);
                    }
                    c => buf.push(c),
                }
            } else {
                buf.push(b);
            }
            self.pos += 1;
        }

        Err(YsonError::UnexpectedEof(self.pos))
    }

    fn parse_text_number(&mut self) -> Result<Token<'a>, YsonError> {
        let start = self.pos;
        let mut has_dot_or_exp = false;
        let mut is_unsigned = false;

        while self.pos < self.input.len() {
            let b = self.input[self.pos];
            match b {
                b'0'..=b'9' | b'-' | b'+' => {}
                b'.' | b'e' | b'E' => {
                    has_dot_or_exp = true;
                }
                b'u' => {
                    is_unsigned = true;
                    self.pos += 1;
                    break;
                }
                _ => break,
            }
            self.pos += 1;
        }

        let slice = &self.input[start..self.pos];

        // A number that does not parse and runs into the end of the input,
        // with no `u` read, is truncated, not malformed: more bytes can still
        // make it valid (`-` + `1`, `-.` + `5`, `18446744073709551615` + `u`).
        // Report it as such so that `scan_value` asks for more bytes instead
        // of failing; a whole document ending there is an error either way.
        let truncated = self.pos == self.input.len() && !is_unsigned;
        let invalid = |kind: &str, s: &str| {
            if truncated {
                YsonError::UnexpectedEof(self.pos)
            } else {
                YsonError::Custom(format!("Invalid {kind}: {s}"))
            }
        };

        let s = std::str::from_utf8(slice)
            .map_err(|_| YsonError::Custom("Invalid UTF-8 in number".into()))?;

        if is_unsigned {
            let val = s
                .trim_end_matches('u')
                .parse::<u64>()
                .map_err(|_| invalid("uint64", s))?;
            Ok(Token::Uint64(val))
        } else if has_dot_or_exp {
            let val = s.parse::<f64>().map_err(|_| invalid("double", s))?;
            Ok(Token::Double(val))
        } else {
            let val = s.parse::<i64>().map_err(|_| invalid("int64", s))?;
            Ok(Token::Int64(val))
        }
    }

    /// Reads an unquoted string: a letter or `_`, then letters, digits, `_`,
    /// `-`, `%` and `.` (`ReadUnquotedString` in `yt/yt/core/yson/detail.h`).
    fn parse_text_unquoted_string(&mut self) -> Result<Token<'a>, YsonError> {
        let start = self.pos;
        while self.pos < self.input.len() {
            let b = self.input[self.pos];
            if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'%' | b'.') {
                self.pos += 1;
            } else {
                break;
            }
        }

        let slice = &self.input[start..self.pos];
        if slice.is_empty() {
            return Err(YsonError::Custom("Empty unquoted string".into()));
        }

        Ok(Token::String(Cow::Borrowed(slice)))
    }

    fn parse_text_special_value(&mut self) -> Result<Token<'a>, YsonError> {
        self.pos += 1;
        let remaining = &self.input[self.pos..];

        if remaining.starts_with(b"true") {
            self.pos += 4;
            Ok(Token::Boolean(true))
        } else if remaining.starts_with(b"false") {
            self.pos += 5;
            Ok(Token::Boolean(false))
        } else if remaining.starts_with(b"nan") {
            self.pos += 3;
            Ok(Token::Double(f64::NAN))
        } else if remaining.starts_with(b"inf") {
            self.pos += 3;
            Ok(Token::Double(f64::INFINITY))
        } else if remaining.starts_with(b"+inf") {
            self.pos += 4;
            Ok(Token::Double(f64::INFINITY))
        } else if remaining.starts_with(b"-inf") {
            self.pos += 4;
            Ok(Token::Double(f64::NEG_INFINITY))
        } else if [&b"true"[..], b"false", b"nan", b"inf", b"+inf", b"-inf"]
            .iter()
            .any(|literal| literal.starts_with(remaining))
        {
            // The input ends inside a literal (`%tr`): truncated, not malformed.
            Err(YsonError::UnexpectedEof(self.input.len()))
        } else {
            Err(YsonError::Custom(
                "Invalid special value: expected 'true', 'false', 'nan', 'inf', '+inf' or '-inf' \
                 after '%'"
                    .into(),
            ))
        }
    }
}

/// Whether `byte` is YSON whitespace: `\t`, `\n`, `\v`, `\f`, `\r` or space,
/// upstream's set (`IsSpace` in `yt/yt/core/misc/parser_helpers.cpp`).
///
/// Both formats skip these bytes between tokens. Code that finds record
/// boundaries by hand should skip the same set.
///
/// ```
/// assert!(ytsaurus_yson::is_space(0x0B));
/// assert!(!ytsaurus_yson::is_space(b';'));
/// ```
#[inline]
#[must_use]
pub fn is_space(byte: u8) -> bool {
    matches!(byte, b'\t'..=b'\r' | b' ')
}

/// How many of the first `max` bytes of `bytes` are hex digits, in a row.
fn hex_digits(bytes: &[u8], max: usize) -> usize {
    bytes
        .iter()
        .take(max)
        .take_while(|byte| byte.is_ascii_hexdigit())
        .count()
}

/// The value of at most eight hex digits.
fn hex_value(digits: &[u8]) -> u32 {
    digits.iter().fold(0, |value, &digit| {
        // `hex_digits` has checked every byte.
        value * 16 + char::from(digit).to_digit(16).unwrap_or(0)
    })
}

/// Appends `rune` as UTF-8 the way upstream's `WriteUTF8Char`
/// (`util/charset/utf8.h`) does: surrogates are encoded like any other code
/// point, and a value above U+FFFF takes four bytes, its top bits masked.
fn push_utf8(buf: &mut Vec<u8>, rune: u32) {
    if rune < 0x80 {
        buf.push(rune as u8);
    } else if rune < 0x800 {
        buf.extend_from_slice(&[0xC0 | (rune >> 6) as u8, 0x80 | (rune & 0x3F) as u8]);
    } else if rune < 0x10000 {
        buf.extend_from_slice(&[
            0xE0 | (rune >> 12) as u8,
            0x80 | ((rune >> 6) & 0x3F) as u8,
            0x80 | (rune & 0x3F) as u8,
        ]);
    } else {
        buf.extend_from_slice(&[
            0xF0 | ((rune >> 18) & 0x07) as u8,
            0x80 | ((rune >> 12) & 0x3F) as u8,
            0x80 | ((rune >> 6) & 0x3F) as u8,
            0x80 | (rune & 0x3F) as u8,
        ]);
    }
}
