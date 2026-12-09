//! Errors that a job can fail with.

use thiserror::Error;
use ytsaurus_skiff::CodecError;
use ytsaurus_yson::YsonError;

/// A short name for the result of a job.
pub type Result<T, E = JobError> = std::result::Result<T, E>;

/// An error that occurred when the job read input or wrote output.
///
/// After each variant, the job cannot continue. YTsaurus uses the exit code to
/// find if a job failed. Thus the correct response is to report the error on
/// stderr, where the operation UI shows it, and to exit with a non-zero
/// status. [`crate::run`] does that for you.
///
/// A `match` on it must have a `_` arm, and a pattern on a struct variant must
/// have `..`. A subsequent version can add variants and fields.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum JobError {
    /// The job could not read the input stream.
    #[error("reading job input: {0}")]
    Read(#[source] std::io::Error),

    /// The job could not write to an output table.
    ///
    /// After this error, the job cannot continue. After a partial write, the
    /// output table does not have all its rows. A truncated table with no
    /// error is worse than a failed job.
    #[error("writing to output table {table}: {source}")]
    #[non_exhaustive]
    Write {
        /// The index of the output table that the job could not write to.
        table: usize,
        /// The I/O error that was the cause.
        #[source]
        source: std::io::Error,
    },

    /// The input was not correct YSON.
    #[error("invalid YSON at byte {offset} of the input stream: {source}")]
    #[non_exhaustive]
    Yson {
        /// The offset of the incorrect record from the start of the stream.
        offset: u64,
        /// The parse error that was the cause.
        #[source]
        source: YsonError,
    },

    /// The stream ended before the end of a record.
    #[error(
        "input stream ended {buffered} bytes into an incomplete record at byte {offset}; \
         the job was most likely killed or the upstream writer failed"
    )]
    #[non_exhaustive]
    TruncatedRecord {
        /// The offset of the incomplete record from the start of the stream.
        offset: u64,
        /// The number of bytes of the record that the reader got.
        buffered: usize,
    },

    /// One record was larger than the limit of the reader buffer.
    ///
    /// The parser must have a full record in one contiguous block of memory.
    /// Without the limit, an incorrect, very large length prefix in corrupt
    /// input causes an out-of-memory abort (refer to
    /// [`crate::JobReader::with_max_record_bytes`]).
    #[error(
        "record at byte {offset} needs more than the {limit} byte buffer limit; \
         raise it with JobReader::with_max_record_bytes if the data is genuinely this wide"
    )]
    #[non_exhaustive]
    RecordTooLarge {
        /// The offset of the record that is too large, from the start of the
        /// stream.
        offset: u64,
        /// The limit that is set, in bytes.
        limit: usize,
    },

    /// A control record had an attribute value of the incorrect type.
    #[error("malformed control record at byte {offset}: {reason}")]
    #[non_exhaustive]
    BadControlRecord {
        /// Offset of the control record from the start of the stream.
        offset: u64,
        /// What was incorrect in the control record.
        reason: String,
    },

    /// The framing or the decoding of the Skiff stream gave an error.
    #[error("invalid Skiff job stream: {0}")]
    Skiff(#[source] CodecError),

    /// The Skiff schema of the operation had system fields in an incorrect
    /// layout.
    #[error("invalid Skiff system schema for table {table}: {reason}")]
    #[non_exhaustive]
    BadSkiffSchema {
        /// The input table that has the incorrect schema.
        table: usize,
        /// What does not obey the rules of the job format.
        reason: String,
    },

    /// A Skiff system field had a value that does not have the specified form.
    #[error("malformed Skiff {column} field for table {table}: {reason}")]
    #[non_exhaustive]
    BadSkiffControl {
        /// The input table that supplied the incorrect row.
        table: usize,
        /// The name of the system field.
        column: &'static str,
        /// What is incorrect in its value.
        reason: String,
    },

    /// The number of Skiff output descriptors was not the same as the number
    /// of table schemas in the format.
    #[error("Skiff output has {sinks} descriptor(s), but its format has {schemas} table schema(s)")]
    #[non_exhaustive]
    SkiffOutputSchemaCount {
        /// The number of output descriptors that the caller supplied.
        sinks: usize,
        /// The number of schemas that the output format supplied.
        schemas: usize,
    },

    /// The job could not write or flush a Skiff output table.
    #[error("writing Skiff output table {table}: {source}")]
    #[non_exhaustive]
    SkiffWrite {
        /// The output table that the job could not write or flush.
        table: usize,
        /// The framing, validation or I/O error.
        #[source]
        source: CodecError,
    },

    /// This version of the worker runtime does not know a
    /// [`ytsaurus_format::DataFormat`] or [`ytsaurus_yson::YsonFormat`] variant
    /// that a subsequent version added.
    #[error("this ytsaurus-job version does not support the selected data format")]
    UnsupportedDataFormat,

    /// The representation of a row did not agree with the format that the
    /// writer selected.
    #[error("cannot write a {row} row through a {writer} output")]
    #[non_exhaustive]
    WorkerRowFormatMismatch {
        /// The format that the writer selected.
        writer: &'static str,
        /// The representation that the caller supplied.
        row: &'static str,
    },

    /// The caller wrote a row to an output table that the job does not have.
    #[error(
        "output table {index} does not exist; this job has {count} output table(s){}",
        known_tables(.names)
    )]
    #[non_exhaustive]
    UnknownTable {
        /// The index that the caller gave.
        index: usize,
        /// The number of output tables that the job has.
        count: usize,
        /// The declared table names, when [`crate::JobWriter::named`] made the
        /// writer. The names tell the reader of the error more than an index
        /// only.
        names: Vec<String>,
    },

    /// The writer could not serialize a row.
    #[error("serializing a row for output table {table}: {source}")]
    #[non_exhaustive]
    Serialize {
        /// The index of the output table that the row was for.
        table: usize,
        /// The serialization error that was the cause.
        #[source]
        source: YsonError,
    },

    /// The job has more custom statistics than a job can report.
    ///
    /// The limit is on the number of different names, not on the number of
    /// writes. A write to a name that the job has is always permitted.
    #[error(
        "this job already reports {limit} custom statistics, which is the limit; \
         {name:?} would be one too many"
    )]
    #[non_exhaustive]
    TooManyStatistics {
        /// The limit of the cluster.
        limit: usize,
        /// The name that the limit did not permit.
        name: String,
    },

    /// The job could not send custom statistics.
    ///
    /// This variant is different from [`JobError::Write`] because descriptor 5
    /// is not an output table. A report of "output table 5" sends the reader
    /// to a table that the job does not have.
    #[error("sending custom job statistics: {reason}")]
    #[non_exhaustive]
    Statistics {
        /// The cause of the error.
        reason: String,
    },

    /// The caller wrote a row after [`crate::JobWriter::finish`].
    ///
    /// `finish` is the end of the writer. A row that the writer accepts after
    /// `finish` stays in the buffer and goes away when the job exits. The
    /// result is a short table with exit code zero, which is the result that
    /// `finish` prevents. The writer does not accept the row, and thus the
    /// caller sees the defect and the table is not short.
    #[error(
        "row for output table {table} written after finish(); \
         finish() must be the last thing a job does with its writer"
    )]
    #[non_exhaustive]
    WriteAfterFinish {
        /// The index of the output table that the late row was for.
        table: usize,
    },
}

impl JobError {
    /// A short, stable name for the error.
    ///
    /// The display format of a `JobError` allocates memory, and its message
    /// can change between versions. A job that moves incorrect rows to
    /// quarantine wants a low-cost, stable value for a `reason` column. With
    /// that column, you can group and count the rows of the rejects table.
    ///
    /// ```
    /// # use ytsaurus_job::JobError;
    /// # fn demo(e: &JobError) {
    /// // Cheap and stable — safe to write into an output table.
    /// let reason: &'static str = e.kind();
    /// # }
    /// ```
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            JobError::Read(_) => "read_failed",
            JobError::Write { .. } => "write_failed",
            JobError::Yson { .. } => "invalid_yson",
            JobError::TruncatedRecord { .. } => "truncated_record",
            JobError::RecordTooLarge { .. } => "record_too_large",
            JobError::BadControlRecord { .. } => "bad_control_record",
            JobError::Skiff(_) => "invalid_skiff",
            JobError::BadSkiffSchema { .. } => "bad_skiff_schema",
            JobError::BadSkiffControl { .. } => "bad_skiff_control",
            JobError::SkiffOutputSchemaCount { .. } => "skiff_output_schema_count",
            JobError::SkiffWrite { .. } => "skiff_write_failed",
            JobError::UnsupportedDataFormat => "unsupported_data_format",
            JobError::WorkerRowFormatMismatch { .. } => "worker_row_format_mismatch",
            JobError::UnknownTable { .. } => "unknown_table",
            JobError::Serialize { .. } => "serialize_failed",
            JobError::TooManyStatistics { .. } => "too_many_statistics",
            JobError::Statistics { .. } => "statistics_failed",
            JobError::WriteAfterFinish { .. } => "write_after_finish",
        }
    }

    /// Returns `true` if this error is about one incorrect row and not about
    /// the stream.
    ///
    /// A job that moves incorrect rows to quarantine must continue for these
    /// errors and stop for all the others. After a truncated stream or a
    /// failed write, each subsequent row is possibly incorrect. If the job
    /// continues, it makes a short output table and gives no error.
    ///
    /// ```
    /// # use ytsaurus_job::JobError;
    /// # fn demo(e: JobError) -> Result<(), JobError> {
    /// if e.is_row_local() {
    ///     // quarantine the row and continue
    /// } else {
    ///     return Err(e);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn is_row_local(&self) -> bool {
        match self {
            JobError::Yson { .. } | JobError::Serialize { .. } => true,
            JobError::Read(_)
            | JobError::Write { .. }
            | JobError::TruncatedRecord { .. }
            | JobError::RecordTooLarge { .. }
            | JobError::BadControlRecord { .. }
            | JobError::Skiff(_)
            | JobError::BadSkiffSchema { .. }
            | JobError::BadSkiffControl { .. }
            | JobError::SkiffOutputSchemaCount { .. }
            | JobError::SkiffWrite { .. }
            | JobError::UnsupportedDataFormat
            | JobError::WorkerRowFormatMismatch { .. }
            | JobError::UnknownTable { .. }
            // These two are not about a row. The first tells that the job
            // asked for more statistics than it can have. The second tells
            // that the job could not report them. A row in quarantine does
            // not help the first or the second.
            | JobError::TooManyStatistics { .. }
            | JobError::Statistics { .. }
            // A defect in the sequence of the program, not a data problem:
            // the writer also refuses each subsequent row.
            | JobError::WriteAfterFinish { .. } => false,
        }
    }
}

/// Renders the declared table names for [`JobError::UnknownTable`].
fn known_tables(names: &[String]) -> String {
    if names.is_empty() {
        String::new()
    } else {
        format!(": {}", names.join(", "))
    }
}
