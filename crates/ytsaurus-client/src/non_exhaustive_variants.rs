//! In a different crate, a struct expression of a `#[non_exhaustive]` struct
//! variant does not compile. Each case is a `compile_fail` doctest. Rustdoc
//! compiles a doctest as a different crate, so a case that compiles fails
//! the test. Each case names all the fields, so only the attribute stops the
//! compilation. If the field list of a case does not agree with the variant,
//! the case does not compile for that cause and the test passes. Thus the
//! lists must stay the same as the source.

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

mod client_error {
    cannot_build! {
        Transport: "ytsaurus_client::ClientError::Transport { command: any(), source: any() }";
        Cluster: "ytsaurus_client::ClientError::Cluster { command: any(), code: any(), message: any(), raw: any() }";
        Http: "ytsaurus_client::ClientError::Http { command: any(), status: any(), body: any() }";
        Redirected: "ytsaurus_client::ClientError::Redirected { command: any(), status: any(), location: any(), refusal: any(), heavy: any() }";
        Encode: "ytsaurus_client::ClientError::Encode { command: any(), reason: any() }";
        Decode: "ytsaurus_client::ClientError::Decode { command: any(), reason: any() }";
        ResponseTooLarge: "ytsaurus_client::ClientError::ResponseTooLarge { command: any(), limit: any() }";
        BatchInterrupted: "ytsaurus_client::ClientError::BatchInterrupted { answered: any(), parts: any(), cause: any() }";
        Io: "ytsaurus_client::ClientError::Io { path: any(), source: any() }";
        OperationFailed: "ytsaurus_client::ClientError::OperationFailed { id: any(), state: any(), error: any(), jobs: any() }";
        NotAWorker: "ytsaurus_client::ClientError::NotAWorker { path: any(), reason: any() }";
        BoundTransaction: "ytsaurus_client::ClientError::BoundTransaction { command: any(), transaction: any() }";
    }
}
