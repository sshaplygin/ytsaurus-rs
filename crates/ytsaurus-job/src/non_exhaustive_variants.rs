//! In a different crate, a struct expression of a `#[non_exhaustive]` struct
//! variant does not compile. Each case is a `compile_fail` doctest. Rustdoc
//! compiles a doctest as a different crate, and thus a case that compiles
//! fails the test. Each case names all the fields, and thus only the
//! attribute stops the compilation.
//!
//! If the field list of a case does not agree with the variant, the case
//! does not compile for that cause, and the test passes. Thus you must keep
//! the lists the same as the source.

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

mod job_error {
    cannot_build! {
        Write: "ytsaurus_job::JobError::Write { table: any(), source: any() }";
        Yson: "ytsaurus_job::JobError::Yson { offset: any(), source: any() }";
        TruncatedRecord: "ytsaurus_job::JobError::TruncatedRecord { offset: any(), buffered: any() }";
        RecordTooLarge: "ytsaurus_job::JobError::RecordTooLarge { offset: any(), limit: any() }";
        BadControlRecord: "ytsaurus_job::JobError::BadControlRecord { offset: any(), reason: any() }";
        BadSkiffSchema: "ytsaurus_job::JobError::BadSkiffSchema { table: any(), reason: any() }";
        BadSkiffControl: "ytsaurus_job::JobError::BadSkiffControl { table: any(), column: any(), reason: any() }";
        SkiffOutputSchemaCount: "ytsaurus_job::JobError::SkiffOutputSchemaCount { sinks: any(), schemas: any() }";
        SkiffWrite: "ytsaurus_job::JobError::SkiffWrite { table: any(), source: any() }";
        WorkerRowFormatMismatch: "ytsaurus_job::JobError::WorkerRowFormatMismatch { writer: any(), row: any() }";
        UnknownTable: "ytsaurus_job::JobError::UnknownTable { index: any(), count: any(), names: any() }";
        Serialize: "ytsaurus_job::JobError::Serialize { table: any(), source: any() }";
        TooManyStatistics: "ytsaurus_job::JobError::TooManyStatistics { limit: any(), name: any() }";
        Statistics: "ytsaurus_job::JobError::Statistics { reason: any() }";
        WriteAfterFinish: "ytsaurus_job::JobError::WriteAfterFinish { table: any() }";
    }
}
