//! In a crate that uses this crate, a struct expression of a
//! `#[non_exhaustive]` struct variant does not compile. Each case is a
//! `compile_fail` doctest, which rustdoc compiles as a different crate. Thus
//! a case that compiles fails the test. Each case names each field, thus only
//! the attribute stops the case. A case with a field list that does not agree
//! with the variant does not compile for that cause, and the test passes.
//! Thus the lists must stay the same as the source.

macro_rules! cannot_build {
    ($($variant:ident: $expression:literal;)*) => {$(
        #[doc = concat!(
            "```compile_fail\nfn any<T>() -> T {\n    unimplemented!()\n}\nlet _ = ",
            $expression,
            ";\n```"
        )]
        struct $variant;
    )*};
}

mod schema_error {
    cannot_build! {
        UnexpectedChildren: "ytsaurus_skiff::SchemaError::UnexpectedChildren { wire_type: any(), count: any() }";
        TooManyChildren: "ytsaurus_skiff::SchemaError::TooManyChildren { wire_type: any(), count: any(), maximum: any() }";
        MissingTableSchema: "ytsaurus_skiff::SchemaError::MissingTableSchema { index: any() }";
        UnexpectedAttributes: "ytsaurus_skiff::SchemaError::UnexpectedAttributes { context: any() }";
        ExpectedMap: "ytsaurus_skiff::SchemaError::ExpectedMap { context: any() }";
        ExpectedList: "ytsaurus_skiff::SchemaError::ExpectedList { context: any() }";
        MissingField: "ytsaurus_skiff::SchemaError::MissingField { context: any(), field: any() }";
        ExpectedString: "ytsaurus_skiff::SchemaError::ExpectedString { context: any(), field: any() }";
        InvalidUtf8: "ytsaurus_skiff::SchemaError::InvalidUtf8 { field: any() }";
        UnknownField: "ytsaurus_skiff::SchemaError::UnknownField { context: any(), field: any() }";
        TableSchemaRootMustBeTuple: "ytsaurus_skiff::SchemaError::TableSchemaRootMustBeTuple { found: any() }";
        TableSchemaChildMissingName: "ytsaurus_skiff::SchemaError::TableSchemaChildMissingName { index: any() }";
    }
}

mod codec_error {
    cannot_build! {
        TableSchemaMustBeTuple: "ytsaurus_skiff::CodecError::TableSchemaMustBeTuple { found: any() }";
        Truncated: "ytsaurus_skiff::CodecError::Truncated { context: any() }";
        RowTooLarge: "ytsaurus_skiff::CodecError::RowTooLarge { limit: any() }";
        BlobTooLarge: "ytsaurus_skiff::CodecError::BlobTooLarge { wire_type: any(), length: any(), limit: any() }";
        ValueDoesNotMatchSchema: "ytsaurus_skiff::CodecError::ValueDoesNotMatchSchema { expected: any(), actual: any() }";
        TupleLength: "ytsaurus_skiff::CodecError::TupleLength { expected: any(), actual: any() }";
        InvalidVariantTag: "ytsaurus_skiff::CodecError::InvalidVariantTag { wire_type: any(), tag: any(), children: any() }";
        VariantTagTooWide: "ytsaurus_skiff::CodecError::VariantTagTooWide { wire_type: any(), tag: any() }";
        BlobLengthOverflowsU32: "ytsaurus_skiff::CodecError::BlobLengthOverflowsU32 { wire_type: any(), length: any() }";
    }
}
