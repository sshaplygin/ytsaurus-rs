use std::fmt::Display;

use serde::de;
use thiserror::Error;

/// Errors that can occur when the crate serializes or deserializes YSON.
///
/// A subsequent version can add variants and fields. Thus a `match` on this
/// type must have a `_` arm, and a pattern on a struct variant must have `..`.
#[derive(Error, Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum YsonError {
    /// The input stream ended where an end is permitted.
    #[error("End of input")]
    Eof,

    /// The input ended where an end is not permitted (for example, in a string).
    /// Contains the byte position of the end of the input.
    #[error("Unexpected end of input at position {0}")]
    UnexpectedEof(usize),

    /// A byte that is not a correct YSON marker.
    /// Contains the byte and its position.
    #[error("Invalid binary marker 0x{0:x} at position {1}")]
    InvalidMarker(u8, usize),

    /// A variable-length integer (varint) that the parser cannot parse.
    /// Contains the start position of the incorrect varint.
    #[error("Malformed varint at position {0}")]
    MalformedVarint(usize),

    /// A string that is not correct UTF-8.
    /// Contains the start position of the string.
    #[error("Invalid UTF-8 string at position {0}")]
    InvalidUtf8(usize),

    /// A token that the YSON structure does not permit at its position.
    #[error("Expected {expected}, found {found} at position {pos}")]
    #[non_exhaustive]
    UnexpectedToken {
        /// A description of the token that is necessary at the position.
        expected: &'static str,
        /// The token that the parser found, as a string.
        found: String,
        /// The byte position of the token that the parser found.
        pos: usize,
    },

    /// All custom errors that `serde` or the data types of the user make.
    #[error("Custom error from serde: {0}")]
    Custom(String),
}

impl de::Error for YsonError {
    fn custom<T: Display>(msg: T) -> Self {
        YsonError::Custom(msg.to_string())
    }
}

impl serde::ser::Error for YsonError {
    fn custom<T: Display>(msg: T) -> Self {
        YsonError::Custom(msg.to_string())
    }
}
