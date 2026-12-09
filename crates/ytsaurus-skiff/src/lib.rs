//! YTsaurus [Skiff] schemas and formats.
//!
//! A schema controls Skiff: it is not possible to decode a byte stream
//! without its table schemas. This crate validates that contract and gives a
//! dynamic codec with limits. Typed rows and the integration with the job
//! runtime use those layers.
//!
//! [Skiff]: https://ytsaurus.tech/docs/en/user-guide/storage/skiff

#![warn(missing_docs)]

#[cfg(doctest)]
mod non_exhaustive_variants;
/// Skiff schema and format types.
pub mod schema;
/// Encoding and decoding of Skiff streams, with limits.
pub mod wire;

pub use crate::schema::{Format, Schema, SchemaError, SchemaRef, WireType};
pub use crate::wire::{
    CodecError, DEFAULT_MAX_BLOB_BYTES, DEFAULT_MAX_ROW_BYTES, Decoder, Encoder, Value, Variant,
};
