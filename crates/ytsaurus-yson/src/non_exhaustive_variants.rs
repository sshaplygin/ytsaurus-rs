//! In a different crate, a struct expression of a `#[non_exhaustive]` struct
//! variant does not compile. Each case is a `compile_fail` doctest. rustdoc
//! compiles a doctest as a different crate, so a case that compiles fails
//! the test. Each case names all the fields, so only the attribute causes
//! the compile error. If the field list of a case does not agree with the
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

mod yson_error {
    cannot_build! {
        UnexpectedToken: "ytsaurus_yson::YsonError::UnexpectedToken { expected: any(), found: any(), pos: any() }";
    }
}

mod entries {
    cannot_build! {
        Map: "ytsaurus_yson::Entries::Map { attributes: any(), entries: any() }";
    }
}
