//! The interface as another crate sees it.
//!
//! `#[non_exhaustive]` only bites outside the defining crate, so these are an
//! integration test. Each `match` names every variant, so without the
//! attribute its `_` arm is unreachable, which `deny(unreachable_patterns)`
//! makes a compile error.
//!
//! The struct variants of `SchemaError` and `CodecError` are checked by the
//! `compile_fail` doctests in `src/non_exhaustive_variants.rs` instead: no
//! lint, rustc's or clippy's, flags a `..` that a variant pattern does not
//! need.

#![deny(unreachable_patterns)]

use ytsaurus_skiff::{CodecError, Format, SchemaError};

fn schema_error_kind(error: &SchemaError) -> &'static str {
    match error {
        SchemaError::UnknownWireType(_)
        | SchemaError::UnexpectedChildren { .. }
        | SchemaError::TooManyChildren { .. }
        | SchemaError::EmptyTableSchemas
        | SchemaError::UnknownRegistryReference(_)
        | SchemaError::MissingTableSchema { .. }
        | SchemaError::FormatMustBeSkiff
        | SchemaError::MissingFormatAttribute(_)
        | SchemaError::InvalidRegistryReference
        | SchemaError::InvalidSchemaReference
        | SchemaError::UnexpectedAttributes { .. }
        | SchemaError::ExpectedMap { .. }
        | SchemaError::ExpectedList { .. }
        | SchemaError::MissingField { .. }
        | SchemaError::ExpectedString { .. }
        | SchemaError::InvalidUtf8 { .. }
        | SchemaError::UnknownField { .. }
        | SchemaError::TableSchemaRootMustBeTuple { .. }
        | SchemaError::TableSchemaChildMissingName { .. } => "known",
        _ => "unknown",
    }
}

fn codec_error_kind(error: &CodecError) -> &'static str {
    match error {
        CodecError::InvalidSchema(_)
        | CodecError::TableSchemaMustBeTuple { .. }
        | CodecError::Truncated { .. }
        | CodecError::RowTooLarge { .. }
        | CodecError::BlobTooLarge { .. }
        | CodecError::ValueDoesNotMatchSchema { .. }
        | CodecError::TupleLength { .. }
        | CodecError::InvalidVariantTag { .. }
        | CodecError::VariantTagTooWide { .. }
        | CodecError::BlobLengthOverflowsU32 { .. }
        | CodecError::Write(_)
        | CodecError::Read(_) => "known",
        _ => "unknown",
    }
}

/// A `match` on `SchemaError` here needs the `_` arm: variants may be added.
#[test]
fn a_match_on_a_schema_error_needs_a_wildcard_arm() {
    let error = Format::new(Vec::new()).unwrap_err();
    assert_eq!(error, SchemaError::EmptyTableSchemas);
    assert_eq!(schema_error_kind(&error), "known");
}

/// A `match` on `CodecError` here needs the `_` arm: variants may be added.
#[test]
fn a_match_on_a_codec_error_needs_a_wildcard_arm() {
    let error = CodecError::InvalidSchema(SchemaError::EmptyTableSchemas);
    assert_eq!(codec_error_kind(&error), "known");
}
