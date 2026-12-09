//! One worker API, which [`ytsaurus_format::DataFormat`] selects.
//!
//! [`WorkerReader`] and [`WorkerWriter`] select YSON or Skiff at the process
//! boundary. They keep the row representation of each format, and this is by
//! design. A YSON row has the same bytes as the input, and a job can send it
//! to the output and not decode it. A Skiff row is a validated dynamic
//! [`ytsaurus_skiff::Value`]. One row type for the two formats removes the
//! primary advantage of each format.

use std::io::{Read, Write};

use ytsaurus_format::DataFormat;
use ytsaurus_skiff::Value;

use crate::{
    Event, JobError, JobReader, JobWriter, Result, SkiffJobReader, SkiffJobWriter, SkiffRow,
    TableId,
};

/// A reader that the input [`DataFormat`] of the operation selects.
///
/// A `match` on it must have a `_` arm, because each new [`DataFormat`] adds a
/// variant.
#[derive(Debug)]
#[non_exhaustive]
pub enum WorkerReader<R> {
    /// A YSON job stream.
    Yson(JobReader<R>),
    /// A Skiff job stream with a schema.
    Skiff(SkiffJobReader<R>),
}

/// An input event that [`WorkerReader::next_event`] returns.
///
/// A `match` on it must have a `_` arm, because each new [`DataFormat`] adds a
/// variant.
#[derive(Debug)]
#[non_exhaustive]
pub enum WorkerEvent<'input> {
    /// A YSON data row or control event.
    Yson(Event<'input>),
    /// A Skiff data row, with its current control values.
    Skiff(SkiffRow),
}

impl WorkerReader<std::io::BufReader<std::io::Stdin>> {
    /// Reads stdin with the input format that the operation selected.
    ///
    /// The input is buffered, because this constructor can select Skiff, which
    /// reads one field at a time (refer to `skiff::STDIN_BUFFER_BYTES`). The
    /// YSON reader asks for a full buffer at a time and gets the bytes of the
    /// descriptor without a second copy.
    ///
    /// # Errors
    ///
    /// Returns an error if this runtime does not know the format or a Skiff
    /// schema is not correct for job input.
    pub fn from_stdin(format: DataFormat) -> Result<Self> {
        Self::new(
            std::io::BufReader::with_capacity(crate::skiff::STDIN_BUFFER_BYTES, std::io::stdin()),
            format,
        )
    }
}

impl<R: Read> WorkerReader<R> {
    /// Makes the worker input reader that `format` selects.
    ///
    /// # Errors
    ///
    /// Returns an error if this runtime does not know the format or a Skiff
    /// schema is not correct for job input.
    pub fn new(input: R, format: DataFormat) -> Result<Self> {
        match format {
            DataFormat::Yson(format) => Ok(Self::Yson(JobReader::with_format(input, format))),
            DataFormat::Skiff(format) => Ok(Self::Skiff(SkiffJobReader::new(input, format)?)),
            _ => Err(JobError::UnsupportedDataFormat),
        }
    }

    /// Returns the next row or control event, or `None` at a clean end of the
    /// input.
    ///
    /// A returned YSON event borrows the buffer of the reader. The caller must
    /// process it before the next call of this method. Skiff rows are owned.
    ///
    /// # Errors
    ///
    /// The errors are those of [`JobReader::next_event`] for YSON and of
    /// [`SkiffJobReader::next_row`] for Skiff.
    pub fn next_event(&mut self) -> Result<Option<WorkerEvent<'_>>> {
        match self {
            Self::Yson(reader) => reader
                .next_event()
                .map(|event| event.map(WorkerEvent::Yson)),
            Self::Skiff(reader) => reader.next_row().map(|row| row.map(WorkerEvent::Skiff)),
        }
    }
}

/// A row that [`WorkerWriter::write`] accepts.
///
/// A `match` on it must have a `_` arm, because each new [`DataFormat`] adds a
/// variant.
#[derive(Debug)]
#[non_exhaustive]
pub enum WorkerRow<'row> {
    /// One complete, encoded YSON value. The writer adds its `;` record
    /// separator, as [`JobWriter::write_raw`] does.
    YsonRaw(&'row [u8]),
    /// One value that agrees with the selected Skiff table schema.
    Skiff(&'row Value),
}

/// A writer that the output [`DataFormat`] of the operation selects.
///
/// The [`JobWriter`] and [`SkiffJobWriter`] APIs stay available for callers
/// that want YSON output through serde or direct access to one format.
///
/// A `match` on it must have a `_` arm, because each new [`DataFormat`] adds a
/// variant.
#[non_exhaustive]
pub enum WorkerWriter {
    /// A YSON output stream.
    Yson(JobWriter),
    /// Skiff output streams with a schema.
    Skiff(SkiffJobWriter),
}

impl std::fmt::Debug for WorkerWriter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Yson(writer) => formatter
                .debug_tuple("WorkerWriter::Yson")
                .field(writer)
                .finish(),
            Self::Skiff(writer) => formatter
                .debug_tuple("WorkerWriter::Skiff")
                .field(writer)
                .finish(),
        }
    }
}

impl WorkerWriter {
    /// Opens YTsaurus output descriptors for `format`.
    ///
    /// For Skiff, `table_count` must be equal to the number of table schemas
    /// in the format. The method opens one physical descriptor for each output
    /// table.
    ///
    /// # Errors
    ///
    /// Returns an error if the format is unknown or if its Skiff schemas are
    /// not correct schemas for job output. Also returns an error if its number
    /// of schemas is different from `table_count`.
    #[cfg(unix)]
    pub fn descriptors(format: DataFormat, table_count: usize) -> Result<Self> {
        match format {
            DataFormat::Yson(format) => {
                JobWriter::descriptors_with_format(table_count, format).map(Self::Yson)
            }
            DataFormat::Skiff(format) => {
                let schemas = format.table_schemas().len();
                if schemas != table_count {
                    return Err(JobError::SkiffOutputSchemaCount {
                        sinks: table_count,
                        schemas,
                    });
                }
                SkiffJobWriter::descriptors(format).map(Self::Skiff)
            }
            _ => Err(JobError::UnsupportedDataFormat),
        }
    }

    /// Makes a writer on sinks that the caller gives, primarily for offline
    /// tests.
    ///
    /// For Skiff, the number of supplied sinks must be equal to the number of
    /// table schemas in the format. For YSON, the number of sinks sets the
    /// number of output tables.
    ///
    /// # Errors
    ///
    /// Returns an error if the format is unknown or its Skiff output schemas
    /// are not correct for job output.
    pub fn from_writers(tables: Vec<Box<dyn Write>>, format: DataFormat) -> Result<Self> {
        match format {
            DataFormat::Yson(format) => Ok(Self::Yson(JobWriter::from_writers(tables, format))),
            DataFormat::Skiff(format) => {
                SkiffJobWriter::from_writers(tables, format).map(Self::Skiff)
            }
            _ => Err(JobError::UnsupportedDataFormat),
        }
    }

    /// The number of output tables that this writer can write to.
    #[must_use]
    pub fn table_count(&self) -> usize {
        match self {
            Self::Yson(writer) => writer.table_count(),
            Self::Skiff(writer) => writer.table_count(),
        }
    }

    /// Writes one row to an output table.
    ///
    /// `WorkerRow` must use the representation that the [`DataFormat`] of this
    /// writer selects.
    ///
    /// # Errors
    ///
    /// Returns an error for a format mismatch, an incorrect row, an unknown
    /// table or a failed output write.
    pub fn write(&mut self, table: impl Into<TableId>, row: WorkerRow<'_>) -> Result<()> {
        match (self, row) {
            (Self::Yson(writer), WorkerRow::YsonRaw(row)) => writer.write_raw(table, row),
            (Self::Skiff(writer), WorkerRow::Skiff(row)) => writer.write(table, row),
            (Self::Yson(_), WorkerRow::Skiff(_)) => Err(JobError::WorkerRowFormatMismatch {
                writer: "YSON",
                row: "Skiff",
            }),
            (Self::Skiff(_), WorkerRow::YsonRaw(_)) => Err(JobError::WorkerRowFormatMismatch {
                writer: "Skiff",
                row: "YSON",
            }),
        }
    }

    /// Flushes each output table.
    ///
    /// # Errors
    ///
    /// The errors are those of [`JobWriter::flush`] for YSON and of
    /// [`SkiffJobWriter::flush`] for Skiff.
    pub fn flush(&mut self) -> Result<()> {
        match self {
            Self::Yson(writer) => writer.flush(),
            Self::Skiff(writer) => writer.flush(),
        }
    }

    /// Flushes each output table and marks the writer as complete.
    ///
    /// # Errors
    ///
    /// The errors are those of [`JobWriter::finish`] for YSON and of
    /// [`SkiffJobWriter::finish`] for Skiff.
    pub fn finish(&mut self) -> Result<()> {
        match self {
            Self::Yson(writer) => writer.finish(),
            Self::Skiff(writer) => writer.finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use ytsaurus_format::SkiffFormat;
    use ytsaurus_skiff::{Encoder, Schema, SchemaRef, Value, WireType};

    use super::*;

    fn skiff_format() -> SkiffFormat {
        SkiffFormat::new(vec![SchemaRef::Inline(Schema::tuple([Schema::named(
            "value",
            WireType::String32,
        )]))])
        .unwrap()
    }

    #[test]
    fn reader_selects_yson_and_skiff_from_the_same_enum() {
        let mut yson =
            WorkerReader::new(Cursor::new(b"{value=one};"), DataFormat::text_yson()).unwrap();
        assert!(matches!(
            yson.next_event().unwrap(),
            Some(WorkerEvent::Yson(_))
        ));

        let schema = skiff_format().table_schema(0).unwrap().clone();
        let mut encoder = Encoder::new(Vec::new(), schema).unwrap();
        encoder
            .write(&Value::Tuple(vec![Value::Bytes(b"one".to_vec())]))
            .unwrap();
        let stream = encoder.into_inner().unwrap();
        let mut skiff =
            WorkerReader::new(Cursor::new(stream), DataFormat::skiff(skiff_format())).unwrap();
        assert!(matches!(
            skiff.next_event().unwrap(),
            Some(WorkerEvent::Skiff(_))
        ));
    }

    #[test]
    fn writer_rejects_a_row_from_the_other_format() {
        let mut writer =
            WorkerWriter::from_writers(vec![Box::new(Vec::new())], DataFormat::binary_yson())
                .unwrap();
        let error = writer
            .write(0, WorkerRow::Skiff(&Value::Tuple(Vec::new())))
            .unwrap_err();
        assert_eq!(error.kind(), "worker_row_format_mismatch");
    }
}
