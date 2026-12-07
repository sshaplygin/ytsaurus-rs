//! Outside this crate, a struct expression of a `#[non_exhaustive]` struct
//! variant does not compile. Each case is a `compile_fail` doctest, which
//! rustdoc compiles as another crate, so a case that compiles fails the test.
//! Each names every field, so the attribute is all that stops it.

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
