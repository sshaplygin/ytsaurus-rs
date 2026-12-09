//! # ytsaurus-yson
//!
//! A Rust library that serializes values to the YSON format and deserializes
//! values from it.

#![warn(missing_docs)]

// Internal modules. They are not in the public API, which keeps it small.
pub(crate) mod access;
/// Tools for YSON attributes and metadata.
pub mod attributes;
/// Code and types that deserialize YSON.
pub mod de;
/// The error types and their `serde` conversions.
pub mod error;
pub(crate) mod lexer;
/// The abstract syntax tree (AST) of YSON values.
pub mod node;
#[cfg(doctest)]
mod non_exhaustive_variants;
/// Finds the end of each record in a buffer that holds only a part of the
/// input.
pub mod scan;
/// Code and types that serialize values to YSON.
pub mod ser;
/// Reads a value as a tree and does not mix attributes with map keys.
pub mod tree;
pub(crate) mod varint;

// Public re-exports
pub use crate::attributes::WithAttributes;
pub use crate::de::StreamDeserializer;
pub use crate::error::YsonError;
pub use crate::lexer::is_space;
pub use crate::node::{YsonNode, YsonValue};
pub use crate::scan::{Scan, scan_value};
pub use crate::ser::YsonFormat;
pub use crate::tree::{Entries, ParsedValue, RepeatedKey, parse_entries, parse_value};

use crate::de::Deserializer;
use crate::ser::Serializer;
use serde::{Deserialize, Serialize};

/// The maximum number of node levels in a value. The count includes the
/// outermost node and the innermost node: 256 empty lists, or 255 lists
/// around a scalar. This is the limit of upstream
/// (`yt/yt/core/yson/public.h:72-75`), and the count is the count of its
/// parser (`parser_detail.h:171-177`, ytsaurus/ytsaurus@b335ac7). An
/// attribute value is one level below the node that has the attribute.
pub(crate) const MAX_DEPTH: usize = 256;

/// Returns `true` if the format is binary.
fn is_binary(format: YsonFormat) -> bool {
    match format {
        YsonFormat::Binary => true,
        YsonFormat::Text => false,
    }
}

/// Deserializes an instance of `T` from a byte slice in the specified YSON format.
///
/// # Examples
///
/// ```
/// use ytsaurus_yson::{from_slice, YsonFormat};
/// use std::collections::HashMap;
///
/// let data = b"{key=\"42\"; status=\"active\"}";
/// let map: HashMap<String, String> = from_slice(data, YsonFormat::Text)?;
///
/// assert_eq!(map["key"], "42");
/// # Ok::<(), ytsaurus_yson::YsonError>(())
/// ```
///
/// # Errors
///
/// Returns [`YsonError`] in these conditions:
/// - The input data has YSON syntax that is not correct.
/// - The input has UTF-8 sequences that are not correct (in text mode).
/// - The data structure does not agree with the requirements of type `T`.
/// - Bytes that are not whitespace come after the value. `42 garbage` is an
///   error, not `Ok(42)`. Thus the function does not read a corrupt
///   document, or two joined documents, as a correct document.
///   [`StreamDeserializer`] reads a sequence of values.
pub fn from_slice<'a, T>(bytes: &'a [u8], format: YsonFormat) -> Result<T, YsonError>
where
    T: Deserialize<'a>,
{
    let mut de = Deserializer::from_bytes(bytes, is_binary(format));
    let value = T::deserialize(&mut de)?;
    de.end()?;
    Ok(value)
}

/// Serializes the value into a byte vector in the specified YSON format.
///
/// # Examples
///
/// ```
/// use ytsaurus_yson::{to_vec, YsonFormat};
///
/// let data = vec![1, 2, 3];
/// let bytes = to_vec(&data, YsonFormat::Binary)?;
/// assert!(!bytes.is_empty());
/// # Ok::<(), ytsaurus_yson::YsonError>(())
/// ```
///
/// # Errors
///
/// Returns [`YsonError`] in these conditions:
/// - The value has more levels than the recursion limit.
/// - The type `T` gives a custom error when the serializer writes it.
pub fn to_vec<T: Serialize>(value: &T, format: YsonFormat) -> Result<Vec<u8>, YsonError> {
    let mut ser = Serializer::new(is_binary(format));
    value.serialize(&mut ser)?;
    Ok(ser.output)
}

/// Serializes the value into a string in the YSON format.
///
/// # Examples
///
/// ```
/// use ytsaurus_yson::{to_string, YsonFormat};
///
/// let val = ("answer", 42);
/// let res = to_string(&val, YsonFormat::Text)?;
/// assert_eq!(res, "[answer;42]");
/// # Ok::<(), ytsaurus_yson::YsonError>(())
/// ```
///
/// # Errors
///
/// Returns an error in these conditions:
/// - The format is [`YsonFormat::Binary`] (a UTF-8 string cannot hold binary YSON).
/// - The output of the serializer has UTF-8 sequences that are not correct.
/// - The serializer returns an error because of a structural limit.
pub fn to_string<T: Serialize>(value: &T, format: YsonFormat) -> Result<String, YsonError> {
    if matches!(format, YsonFormat::Binary) {
        return Err(YsonError::Custom(
            "Cannot use to_string for binary format".into(),
        ));
    }
    let bytes = to_vec(value, format)?;
    String::from_utf8(bytes).map_err(|_| YsonError::Custom("Invalid UTF-8 output".into()))
}
