use crate::access::{AttributesWrapperAccess, CommaSeparated, EmptyMapAccess, EnumAccess};
use crate::lexer::YsonIterator;
use crate::node::{Token, YsonNode, YsonValue};
use crate::{
    MAX_DEPTH,
    scan::{AttributeLog, scan_fragment},
};
use crate::{access::FlatStructAccess, error::YsonError};
use serde::Deserialize;
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use std::borrow::Cow;
use std::cell::Cell;
use std::collections::BTreeMap;

/// The newtype-struct name that the `Deserialize` of [`YsonValue`] asks for.
/// The [`Deserializer`] of this crate answers: it reads the value with
/// [`crate::tree`], and gets attributes only from `<...>`. Each other
/// deserializer reads the name as that of a usual newtype struct.
const YSON_VALUE_TOKEN: &str = "$__ytsaurus_yson_private_YsonValue";

thread_local! {
    /// Holds a [`YsonValue`] that [`Deserializer`] read, for the visitor of
    /// the `Deserialize` of `YsonValue`. The generic `Visitor` of serde cannot
    /// get the value directly. The deserializer fills this cell immediately
    /// before that visitor runs. That visitor empties the cell, or the
    /// deserializer does if a different visitor ran.
    static READ_VALUE: Cell<Option<YsonValue>> = const { Cell::new(None) };
}

/// The item that [`Deserializer`] gives the `YsonValue` visitor together with
/// [`READ_VALUE`]. A visitor that reads it finds no value there.
struct ReadValueHandoff;

impl<'de> de::Deserializer<'de> for ReadValueHandoff {
    type Error = YsonError;

    fn deserialize_any<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, Self::Error> {
        Err(YsonError::Custom(format!(
            "{YSON_VALUE_TOKEN} is reserved for ytsaurus_yson::YsonValue"
        )))
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map struct enum identifier ignored_any
    }
}

/// A structure that deserializes YSON data into Rust types.
///
/// `Option<T>` is `None` on `#`, with or without attributes (`<a=1>#`), for
/// each `T`, and also for [`YsonValue`]. An `Option` means "absent or
/// entity". A caller reads the attributes of an entity through `YsonValue`,
/// not `Option<YsonValue>`. On each other value, `Option<T>` is `Some` of
/// what `T` reads from the same bytes, with the same attributes and errors.
///
/// A newtype struct reads as its inner value, which is the form that the
/// serializer writes: `struct Id(i64)` reads `5`, not `[5]`.
pub struct Deserializer<'de> {
    pub(crate) lexer: YsonIterator<'de>,
    pub(crate) is_reading_attributes: bool,
    /// `true` if the container that the visitor read last also read its
    /// terminator.
    ///
    /// The `Drop` of `CommaSeparated` writes it, and `end_container` reads it
    /// immediately after the visit returns. Thus it always applies to the
    /// container that closed last, not to a container before that.
    pub(crate) container_ended: bool,
    /// The number of nodes around the value that the deserializer reads
    /// next: containers, values with attributes and enums in a map.
    depth: usize,
    max_depth: usize,
    /// The attribute blocks that the last scan of `entity_follows` found to
    /// be correct, sorted by `start`. The `Option`s in that block find their
    /// blocks here and do not scan them again.
    scanned: Vec<ScannedBlock>,
}

/// An attribute block that a scan found to be correct (refer to
/// [`AttributeLog::record`]).
struct ScannedBlock {
    start: usize,
    end: usize,
    depth: usize,
}

impl AttributeLog for Vec<ScannedBlock> {
    fn record(&mut self, start: usize, end: usize, depth: usize) {
        self.push(ScannedBlock { start, end, depth });
    }
}

/// Shows the name of the type only.
impl std::fmt::Debug for Deserializer<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Deserializer")
            .finish_non_exhaustive()
    }
}

impl<'de> Deserializer<'de> {
    /// Makes a YSON deserializer from the byte slice.
    ///
    /// # Arguments
    ///
    /// * `input` - The raw byte slice that contains YSON data.
    /// * `is_binary` - `true` if the input is in YSON binary format, or
    ///   `false` if it is in YSON text format.
    ///
    /// # Examples
    ///
    /// ```
    /// use ytsaurus_yson::de::Deserializer;
    /// use serde::Deserialize;
    ///
    /// let input = b"42";
    /// let mut de = Deserializer::from_bytes(input, false);
    /// let value = i64::deserialize(&mut de)?;
    ///
    /// assert_eq!(value, 42);
    /// # Ok::<(), ytsaurus_yson::YsonError>(())
    /// ```
    #[must_use]
    pub fn from_bytes(input: &'de [u8], is_binary: bool) -> Self {
        Deserializer {
            lexer: YsonIterator::new(input, is_binary),
            is_reading_attributes: false,
            container_ended: false,
            depth: 0,
            max_depth: MAX_DEPTH,
            scanned: Vec::new(),
        }
    }

    /// Closes a container if its visitor stopped before the end of it.
    ///
    /// A `Vec` asks for one element more than the container has, and the
    /// `None` answer reads the `]`. A visitor with a fixed length (a tuple, a
    /// tuple struct, an array) asks only for its length and stops, so nothing
    /// reads the terminator. Without this function, the terminator goes to
    /// the container around it. Then `[[1;2];3]` into `(Vec<i32>, i32)` ends
    /// the outer list at the inner `]` and drops the `3`.
    ///
    /// Thus the code that opened the container closes it, if the visitor did
    /// not.
    ///
    /// # Errors
    ///
    /// Returns [`YsonError`] if the next token is not the terminator. Thus a
    /// list longer than its target tuple is an error, and the function does
    /// not truncate the list.
    fn end_container(&mut self, end_byte: u8) -> Result<(), YsonError> {
        if self.container_ended {
            return Ok(());
        }

        // A `;` is permitted before the terminator, as it is between
        // elements: `[10;20;]` is a list of two elements.
        if self.lexer.peek_byte()? == b';' {
            self.lexer.next_token()?;
        }

        let byte = self.lexer.peek_byte()?;
        if byte != end_byte {
            return Err(YsonError::Custom(format!(
                "expected {:?} to close the value, found byte {byte:#04x} at offset {}",
                end_byte as char,
                self.lexer.pos()
            )));
        }
        self.lexer.next_token()?;
        Ok(())
    }

    /// Makes sure that the input has no more bytes, other than whitespace.
    ///
    /// [`crate::from_slice`] calls this after the value. Bytes after the
    /// value show a corrupt document or two joined documents. A reader that
    /// reads only the start of such a document as a correct value hides the
    /// damage.
    ///
    /// # Errors
    ///
    /// Returns a [`YsonError`] that names the offset of the first byte after
    /// the value.
    pub fn end(&mut self) -> Result<(), YsonError> {
        match self.lexer.peek_byte() {
            Err(YsonError::Eof) => Ok(()),
            Ok(byte) => Err(YsonError::Custom(format!(
                "trailing data after the value: byte {byte:#04x} at offset {}",
                self.lexer.pos()
            ))),
            Err(other) => Err(other),
        }
    }

    pub(crate) fn enter_recursion(&mut self) -> Result<(), YsonError> {
        self.depth += 1;
        if self.depth > self.max_depth {
            return Err(YsonError::Custom("Recursion limit exceeded".into()));
        }
        Ok(())
    }

    pub(crate) fn leave_recursion(&mut self) {
        self.depth -= 1;
    }

    /// Rejects a child of the innermost open node when that child is one
    /// level more than the limit. Each node counts, scalars also.
    pub(crate) fn check_child_depth(&self) -> Result<(), YsonError> {
        if self.depth >= self.max_depth {
            return Err(YsonError::Custom("Recursion limit exceeded".into()));
        }
        Ok(())
    }

    /// Reads the next value as a [`YsonValue`], with attributes only from
    /// `<...>`. While the deserializer reads attributes, the result is only
    /// the attribute block, as a map, and the value of the block stays unread.
    fn read_yson_value(&mut self) -> Result<YsonValue, YsonError> {
        let max_depth = self.max_depth.saturating_sub(self.depth);
        if std::mem::take(&mut self.is_reading_attributes) {
            crate::tree::read_attributes(&mut self.lexer, max_depth)
        } else {
            crate::tree::read_value(&mut self.lexer, max_depth)
        }
    }

    /// Moves the cursor after the attribute block of the next value, if the
    /// value has one. The function does the same check of the block as
    /// `scan_value`, with the values of the block one level below the value.
    fn skip_attributes(&mut self) -> Result<(), YsonError> {
        if self.lexer.peek_byte()? == b'<' {
            self.lexer.next_token()?;
            scan_fragment(
                &mut self.lexer,
                self.depth + 2,
                Token::EndAttributes,
                &mut (),
            )?;
        }
        Ok(())
    }

    /// Reads the next value and returns `true` if it is `#`, with or without
    /// an attribute block. If not, it reads nothing and returns `false`, so
    /// the caller reads the full value with its attributes.
    ///
    /// If an attribute block does not scan, the function does not read it.
    /// The reader of the value reads it, and the error comes from that reader.
    fn entity_follows(&mut self) -> Result<bool, YsonError> {
        let start = self.lexer;
        if self.lexer.peek_byte()? == b'<' && !self.pass_attributes() {
            self.lexer = start;
            return Ok(false);
        }
        if self.lexer.peek_byte().ok() == Some(b'#') {
            self.lexer.next_token()?;
            return Ok(true);
        }
        self.lexer = start;
        Ok(false)
    }

    /// Moves the cursor after the attribute block, with the check of
    /// `skip_attributes`, and returns `true` if the block is correct.
    ///
    /// A block can be in the block that the function scanned last. If
    /// the deserializer reads it at the same depth as in the scan, the
    /// function finds it in `scanned` and does not scan it again. Thus
    /// `Option`s nested through attribute blocks cause one scan of the
    /// outermost block, not one scan for each level.
    fn pass_attributes(&mut self) -> bool {
        if self.lexer.next_token().is_err() {
            return false;
        }
        let start = self.lexer.pos();
        let depth = self.depth + 2;
        if let Ok(i) = self.scanned.binary_search_by_key(&start, |b| b.start)
            && self.scanned[i].depth == depth
        {
            self.lexer.set_pos(self.scanned[i].end);
            self.scanned.drain(..i);
            return true;
        }
        self.scanned.clear();
        let log = &mut self.scanned;
        if scan_fragment(&mut self.lexer, depth, Token::EndAttributes, log).is_err() {
            return false;
        }
        log.record(start, self.lexer.pos(), depth);
        log.sort_unstable_by_key(|b| b.start);
        true
    }
}

macro_rules! delegate_skip_attributes {
    ( $($method:ident),* $(,)? ) => {
        $(
            fn $method<V>(self, visitor: V) -> Result<V::Value, Self::Error>
            where
                V: Visitor<'de>,
            {
                if !self.is_reading_attributes {
                    self.skip_attributes()?;
                }
                self.deserialize_any(visitor)
            }
        )*
    };
}

impl<'de> de::Deserializer<'de> for &mut Deserializer<'de> {
    type Error = YsonError;

    fn deserialize_any<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let was_reading_attributes = self.is_reading_attributes;
        self.is_reading_attributes = false;

        if was_reading_attributes {
            if self.lexer.peek_byte()? != b'<' {
                return visitor.visit_map(EmptyMapAccess);
            }
            self.lexer.next_token()?;
            return visitor.visit_map(CommaSeparated::new(self, b'>')?);
        }

        if self.lexer.peek_byte()? == b'<' {
            return visitor.visit_map(FlatStructAccess::new(self)?);
        }

        match self.lexer.next_token()? {
            Token::Entity => visitor.visit_unit(),
            Token::Boolean(b) => visitor.visit_bool(b),
            Token::Int64(i) => visitor.visit_i64(i),
            Token::Uint64(u) => visitor.visit_u64(u),
            Token::Double(d) => visitor.visit_f64(d),
            Token::String(s) => match s {
                Cow::Borrowed(b) => {
                    if let Ok(utf8) = std::str::from_utf8(b) {
                        visitor.visit_borrowed_str(utf8)
                    } else {
                        visitor.visit_borrowed_bytes(b)
                    }
                }
                Cow::Owned(vec) => match String::from_utf8(vec) {
                    Ok(utf8) => visitor.visit_string(utf8),
                    Err(e) => visitor.visit_byte_buf(e.into_bytes()),
                },
            },
            Token::BeginList => {
                let value = visitor.visit_seq(CommaSeparated::new(&mut *self, b']')?)?;
                self.end_container(b']')?;
                Ok(value)
            }
            Token::BeginMap => {
                let value = visitor.visit_map(CommaSeparated::new(&mut *self, b'}')?)?;
                self.end_container(b'}')?;
                Ok(value)
            }
            Token::BeginAttributes => {
                let value = visitor.visit_map(CommaSeparated::new(&mut *self, b'>')?)?;
                self.end_container(b'>')?;
                Ok(value)
            }
            t => Err(YsonError::Custom(format!("Unexpected token: {t:?}"))),
        }
    }

    fn deserialize_option<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let was_reading_attributes = self.is_reading_attributes;
        self.is_reading_attributes = false;

        if was_reading_attributes {
            if self.lexer.peek_byte()? == b'<' {
                self.is_reading_attributes = true;
                let res = visitor.visit_some(&mut *self);
                self.is_reading_attributes = false;
                res
            } else {
                visitor.visit_none()
            }
        } else if self.entity_follows()? {
            visitor.visit_none()
        } else {
            visitor.visit_some(self)
        }
    }

    fn deserialize_struct<V>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        if name == "$__yson_attributes" {
            return visitor.visit_seq(AttributesWrapperAccess::new(self));
        }
        if fields.iter().any(|f| f.starts_with('@')) {
            return visitor.visit_map(FlatStructAccess::new(self)?);
        }

        if !self.is_reading_attributes {
            self.skip_attributes()?;
        }
        self.deserialize_any(visitor)
    }

    fn deserialize_enum<V>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        if !self.is_reading_attributes {
            self.skip_attributes()?;
        }

        let peeked = self.lexer.peek_byte()?;
        if peeked == b'{' {
            self.lexer.next_token()?;
            // The map is a node. The value of the variant is one level below
            // it.
            self.enter_recursion()?;
            let val = visitor.visit_enum(EnumAccess::new(self, true));
            self.leave_recursion();
            let val = val?;

            loop {
                match self.lexer.peek_byte() {
                    Ok(b';' | b'}') => break,
                    Ok(_) => {
                        self.lexer.next_token()?;
                    }
                    Err(_) => break,
                }
            }

            if let Ok(b';') = self.lexer.peek_byte() {
                self.lexer.next_token()?;
            }

            match self.lexer.next_token()? {
                Token::EndMap => Ok(val),
                t => Err(YsonError::Custom(format!(
                    "Expected '}}' after variant, got {t:?}"
                ))),
            }
        } else {
            visitor.visit_enum(EnumAccess::new(self, false))
        }
    }

    delegate_skip_attributes! {
        deserialize_bool, deserialize_i8, deserialize_i16, deserialize_i32,
        deserialize_i64, deserialize_i128, deserialize_u8, deserialize_u16,
        deserialize_u32, deserialize_u64, deserialize_u128, deserialize_f32,
        deserialize_f64, deserialize_char, deserialize_str, deserialize_string,
        deserialize_bytes, deserialize_byte_buf, deserialize_unit,
        deserialize_seq, deserialize_map, deserialize_identifier,
        deserialize_ignored_any
    }

    fn deserialize_unit_struct<V>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        if !self.is_reading_attributes {
            self.skip_attributes()?;
        }
        self.deserialize_any(visitor)
    }

    fn deserialize_newtype_struct<V>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        if name == YSON_VALUE_TOKEN {
            let value = self.read_yson_value()?;
            READ_VALUE.with(|slot| slot.set(Some(value)));
            let result = visitor.visit_newtype_struct(ReadValueHandoff);
            READ_VALUE.with(Cell::take);
            return result;
        }
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_tuple<V>(self, _len: usize, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        if !self.is_reading_attributes {
            self.skip_attributes()?;
        }
        self.deserialize_any(visitor)
    }

    fn deserialize_tuple_struct<V>(
        self,
        _name: &'static str,
        _len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        if !self.is_reading_attributes {
            self.skip_attributes()?;
        }
        self.deserialize_any(visitor)
    }
}

/// A streaming deserializer that reads a sequence of YSON values from an input buffer.
///
/// In many uses of YSON, the data is a sequence of top-level values, with
/// or without semicolons between them (for example, `1; 2; 3;`).
/// `StreamDeserializer` reads these values one at a time, and a list `[...]`
/// around them is not necessary.
///
/// # Examples
///
/// ```
/// use ytsaurus_yson::de::StreamDeserializer;
///
/// let input = b"1; 2; 3";
/// let mut stream = StreamDeserializer::<i32>::new(input, false);
///
/// assert_eq!(stream.next_item()?, Some(1));
/// assert_eq!(stream.next_item()?, Some(2));
/// assert_eq!(stream.next_item()?, Some(3));
/// assert_eq!(stream.next_item()?, None); // End of stream
/// # Ok::<(), ytsaurus_yson::YsonError>(())
/// ```
pub struct StreamDeserializer<'de, T> {
    de: Deserializer<'de>,
    first: bool,
    _marker: std::marker::PhantomData<T>,
}

/// Shows the name of the type only.
impl<T> std::fmt::Debug for StreamDeserializer<'_, T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StreamDeserializer")
            .finish_non_exhaustive()
    }
}

impl<'de, T> StreamDeserializer<'de, T>
where
    T: de::Deserialize<'de>,
{
    /// Makes a `StreamDeserializer` from the byte slice.
    ///
    /// # Arguments
    ///
    /// * `input` - The raw byte slice that contains a sequence of YSON values.
    /// * `is_binary` - `true` for binary format, `false` for text format.
    #[must_use]
    pub fn new(input: &'de [u8], is_binary: bool) -> Self {
        Self {
            de: Deserializer::from_bytes(input, is_binary),
            first: true,
            _marker: std::marker::PhantomData,
        }
    }

    /// Deserializes the next item in the stream.
    ///
    /// # Returns
    ///
    /// - `Ok(Some(T))` if the method deserialized a value.
    /// - `Ok(None)` at the end of the input.
    /// - `Err(YsonError)` if a parse error occurred or if the data does not agree with type `T`.
    ///
    /// # Errors
    ///
    /// This method returns an error in these conditions:
    /// - The YSON syntax is incorrect.
    /// - The data does not agree with type `T`.
    pub fn next_item(&mut self) -> Result<Option<T>, YsonError> {
        let peek_res = self.de.lexer.peek_byte();

        if matches!(peek_res, Err(YsonError::Eof)) {
            return Ok(None);
        }

        let next_byte = peek_res?;

        if self.first {
            self.first = false;
        } else if next_byte == b';' {
            self.de.lexer.next_token()?;
            if matches!(self.de.lexer.peek_byte(), Err(YsonError::Eof)) {
                return Ok(None);
            }
        }

        let item = T::deserialize(&mut self.de)?;
        Ok(Some(item))
    }
}

/// A YSON map key or attribute name.
///
/// YSON keys are byte strings, not UTF-8, and [`YsonNode::Map`] keeps them
/// as `Vec<u8>`. Thus a key decoded through `String` rejects correct
/// documents. This type accepts the UTF-8 visitor call and the raw-bytes
/// visitor call, and keeps the bytes complete in the two cases.
struct MapKey(Vec<u8>);

impl<'de> Deserialize<'de> for MapKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: de::Deserializer<'de>,
    {
        struct MapKeyVisitor;

        impl Visitor<'_> for MapKeyVisitor {
            type Value = MapKey;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a YSON map key (byte string)")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(MapKey(v.as_bytes().to_vec()))
            }

            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(MapKey(v.into_bytes()))
            }

            fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(MapKey(v.to_vec()))
            }

            fn visit_byte_buf<E: de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(MapKey(v))
            }
        }

        deserializer.deserialize_any(MapKeyVisitor)
    }
}

macro_rules! impl_visit_primitives {
    ( $( $method:ident ( $v_type:ty ) => $node_variant:ident ),* ) => {
        $(
            fn $method<E>(self, v: $v_type) -> Result<Self::Value, E> {
                Ok(YsonValue {
                    attributes: None,
                    node: YsonNode::$node_variant(v),
                })
            }
        )*
    };
}

impl<'de> Deserialize<'de> for YsonValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: de::Deserializer<'de>,
    {
        struct YsonValueVisitor;

        impl<'de> Visitor<'de> for YsonValueVisitor {
            type Value = YsonValue;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("any YSON value")
            }

            impl_visit_primitives! {
                visit_bool(bool) => Boolean,
                visit_i64(i64) => Int64,
                visit_u64(u64) => Uint64,
                visit_f64(f64) => Double
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(YsonValue {
                    attributes: None,
                    node: YsonNode::String(v.as_bytes().to_vec()),
                })
            }

            fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(YsonValue {
                    attributes: None,
                    node: YsonNode::String(v.to_vec()),
                })
            }

            fn visit_byte_buf<E: de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
                Ok(YsonValue {
                    attributes: None,
                    node: YsonNode::String(v),
                })
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(YsonValue {
                    attributes: None,
                    node: YsonNode::Entity,
                })
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut vec = Vec::new();
                while let Some(elem) = seq.next_element()? {
                    vec.push(elem);
                }
                Ok(YsonValue {
                    attributes: None,
                    node: YsonNode::List(vec),
                })
            }

            /// The [`Deserializer`] of this crate read the value before this
            /// call. Each other deserializer gets the request for it here.
            fn visit_newtype_struct<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: de::Deserializer<'de>,
            {
                match READ_VALUE.with(Cell::take) {
                    Some(value) => Ok(value),
                    None => deserializer.deserialize_any(self),
                }
            }

            /// A map from a deserializer that is not the deserializer of this
            /// crate. The visitor reads its `@` keys and `$value` as the
            /// attributes and the body. The buffered copy that serde makes of
            /// the output of this crate (an untagged enum, a
            /// `#[serde(flatten)]` field) shows a value with attributes in
            /// this form.
            fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
            where
                M: MapAccess<'de>,
            {
                let mut attributes = BTreeMap::new();
                let mut plain_map = BTreeMap::new();
                let mut body_node = None;
                let mut is_attributed = false;

                while let Some(MapKey(key)) = map.next_key::<MapKey>()? {
                    if let Some(attr_name) = key.strip_prefix(b"@") {
                        is_attributed = true;
                        attributes.insert(attr_name.to_vec(), map.next_value()?);
                    } else if key == b"$value" {
                        is_attributed = true;
                        let val: YsonValue = map.next_value()?;
                        body_node = Some(val.node);
                        if let Some(inner_attrs) = val.attributes {
                            attributes.extend(inner_attrs);
                        }
                    } else {
                        plain_map.insert(key, map.next_value()?);
                    }
                }

                if is_attributed {
                    // This is the flat form of a value with attributes. The
                    // "@" keys are the attributes. The body is a "$value"
                    // entry (for a body that is not a map) or the other plain
                    // keys (for a map body: its entries come at this level).
                    // Without the plain keys, a map with attributes decodes
                    // to an entity with attributes, and the decoder discards
                    // the body with no error.
                    if !plain_map.is_empty() {
                        if body_node.is_some() {
                            let (key, _) = plain_map.iter().next().expect("checked non-empty");
                            return Err(serde::de::Error::custom(format!(
                                "map carries \"$value\" beside a plain key {:?}; \
                                 one value cannot have two bodies",
                                String::from_utf8_lossy(key)
                            )));
                        }
                        body_node = Some(YsonNode::Map(plain_map));
                    }
                    Ok(YsonValue {
                        attributes: if attributes.is_empty() {
                            None
                        } else {
                            Some(attributes)
                        },
                        node: body_node.unwrap_or(YsonNode::Entity),
                    })
                } else {
                    Ok(YsonValue {
                        attributes: None,
                        node: YsonNode::Map(plain_map),
                    })
                }
            }
        }

        deserializer.deserialize_newtype_struct(YSON_VALUE_TOKEN, YsonValueVisitor)
    }
}
