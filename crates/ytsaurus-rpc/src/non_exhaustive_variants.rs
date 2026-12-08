//! In a different crate, a struct expression of a `#[non_exhaustive]` struct
//! variant does not compile. Each case is a `compile_fail` doctest. Because
//! rustdoc compiles a doctest as a different crate, a case that compiles
//! fails the test. Each case names each field, so only the attribute stops
//! the compilation. If the field list of a case does not agree with the
//! variant, the case does not compile for that cause and the test passes.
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

mod wire_error {
    cannot_build! {
        Truncated: "ytsaurus_rpc::wire::WireError::Truncated { offset: any(), needed: any() }";
        TooManyRows: "ytsaurus_rpc::wire::WireError::TooManyRows { count: any() }";
        TooManyValues: "ytsaurus_rpc::wire::WireError::TooManyValues { row: any(), count: any() }";
        ValueTooLong: "ytsaurus_rpc::wire::WireError::ValueTooLong { length: any() }";
        RowsetTooLarge: "ytsaurus_rpc::wire::WireError::RowsetTooLarge { size: any() }";
        AllocationFailed: "ytsaurus_rpc::wire::WireError::AllocationFailed { size: any() }";
    }
}

mod packet_error {
    cannot_build! {
        TooManyParts: "ytsaurus_rpc::bus::packet::PacketError::TooManyParts { count: any() }";
        PartTooLarge: "ytsaurus_rpc::bus::packet::PacketError::PartTooLarge { index: any(), size: any() }";
        FixedHeaderChecksum: "ytsaurus_rpc::bus::packet::PacketError::FixedHeaderChecksum { expected: any(), actual: any() }";
        VariableHeaderChecksum: "ytsaurus_rpc::bus::packet::PacketError::VariableHeaderChecksum { expected: any(), actual: any() }";
        PartChecksum: "ytsaurus_rpc::bus::packet::PacketError::PartChecksum { index: any(), expected: any(), actual: any() }";
        MessageTooLarge: "ytsaurus_rpc::bus::packet::PacketError::MessageTooLarge { size: any(), limit: any() }";
    }
}
