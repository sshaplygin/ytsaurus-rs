//! The writer of the output tables of a job.
//!
//! YTsaurus gives a job one file descriptor for each output table, with the
//! number `3k + 1`. Table 0 is file descriptor 1 (stdout), table 1 is file
//! descriptor 4, table 2 is file descriptor 7, and so on. A job can also write
//! all the rows to one descriptor and change the destination table with
//! `<table_index=N>#` records. [`JobWriter`] can do the two methods.

use std::io::Write;

use serde::Serialize;
use ytsaurus_yson::{YsonFormat, ser::Serializer};

use crate::error::{JobError, Result};

/// The size of the output buffer of each table. 256 KiB keeps the number of
/// write syscalls low, and a job with many tables does not cost much.
pub(crate) const TABLE_BUFFER_BYTES: usize = 256 * 1024;

/// The file descriptor of output table `index`, from the `3k + 1` rule.
#[must_use]
pub fn table_descriptor(index: usize) -> i32 {
    (3 * index + 1) as i32
}

/// A handle to one of the output tables of a job.
///
/// [`JobWriter::named`] gives one handle for each declared table, and thus a
/// handle is always in range. The handle puts a name at the call:
/// `writer.write(rejects, &row)` tells what it does. `writer.write(1, &row)`
/// must have a comment, and it compiles when a person exchanges it with
/// `write(0, …)`. That job then runs with no error and fills each table with
/// the rows of the other table.
///
/// A `usize` also converts to a handle, and thus code that uses an index
/// continues to operate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableId(usize);

impl TableId {
    /// The index of the table.
    #[must_use]
    pub fn index(self) -> usize {
        self.0
    }
}

impl From<usize> for TableId {
    fn from(index: usize) -> Self {
        TableId(index)
    }
}

impl std::fmt::Display for TableId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The method by which rows get to their destination table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Routing {
    /// One descriptor for each table.
    Descriptors,
    /// All the rows on one descriptor, with `<table_index=N>#` table switches.
    TableSwitches { current: i64 },
}

/// Writes rows to the output tables of a job.
///
/// The output is buffered. The job must call [`JobWriter::finish`].
/// [`crate::run`] does not call it. The drop of the writer cannot report a
/// failed flush, and a truncated output table with no error is the worst
/// possible result.
///
/// # Example
///
/// ```no_run
/// use serde::Serialize;
/// use ytsaurus_job::JobWriter;
///
/// #[derive(Serialize)]
/// struct Row<'a> { key: &'a str, count: u64 }
///
/// let mut writer = JobWriter::descriptors(1)?;
/// writer.write(0, &Row { key: "a", count: 1 })?;
/// writer.finish()?;
/// # Ok::<(), ytsaurus_job::JobError>(())
/// ```
pub struct JobWriter {
    /// The physical sinks. With table switches there is only one sink, for all
    /// numbers of logical tables that the job writes to.
    tables: Vec<Box<dyn Write>>,
    /// The number of output tables that the job has. `write` validates the
    /// table index against this number.
    logical_tables: usize,
    format: YsonFormat,
    routing: Routing,
    /// A buffer that all the rows use again. As a result, serialization does
    /// not allocate for each row.
    scratch: Vec<u8>,
    finished: bool,
    /// The declared table names, when [`JobWriter::named`] made the writer. If
    /// not, the list is empty. A write that is out of range gives the names in
    /// its error.
    names: Vec<String>,
}

impl std::fmt::Debug for JobWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobWriter")
            .field("tables", &self.tables.len())
            .field("format", &self.format)
            .field("routing", &self.routing)
            .finish_non_exhaustive()
    }
}

impl JobWriter {
    /// Writes binary YSON to one descriptor for each output table (file
    /// descriptors 1, 4, 7, …).
    ///
    /// This is the usual arrangement, and YTsaurus uses it unless the job
    /// tells a different one.
    ///
    /// # Errors
    ///
    /// At this time this function returns no error. It returns `Result`, and
    /// thus a subsequent version can report an error from the open of the
    /// descriptors and not break callers.
    #[cfg(unix)]
    pub fn descriptors(table_count: usize) -> Result<Self> {
        Self::descriptors_with_format(table_count, YsonFormat::Binary)
    }

    /// Writes YSON in `format` to one descriptor for each output table (file
    /// descriptors 1, 4, 7, …).
    ///
    /// [`JobWriter::descriptors`] is correct for most workers: its default,
    /// binary YSON, is the format of YTsaurus jobs. This constructor is for
    /// [`crate::WorkerWriter`], which gives the shared
    /// [`ytsaurus_format::DataFormat`] selection and does not change the
    /// requested YSON encoding.
    ///
    /// # Errors
    ///
    /// At this time this function returns no error. It returns `Result`, and
    /// thus a subsequent version can report an error from the open of the
    /// descriptors and not break callers.
    #[cfg(unix)]
    pub fn descriptors_with_format(table_count: usize, format: YsonFormat) -> Result<Self> {
        let tables = (0..table_count)
            .map(|i| -> Box<dyn Write> {
                Box::new(std::io::BufWriter::with_capacity(
                    TABLE_BUFFER_BYTES,
                    output_descriptor(table_descriptor(i)),
                ))
            })
            .collect();

        Ok(Self::from_writers(tables, format))
    }

    /// Declares output tables by name and returns a handle for each table.
    ///
    /// The names are for the reader, not for the cluster: YTsaurus knows tables
    /// by position. The handles are in the declared sequence, and thus table 0
    /// is the first name. A call shows which table it writes to:
    ///
    /// ```no_run
    /// # use serde::Serialize;
    /// # use ytsaurus_job::JobWriter;
    /// # #[derive(Serialize)] struct Row { a: i64 }
    /// # let row = Row { a: 1 };
    /// let (mut writer, [events, rejects]) = JobWriter::named(["events", "rejects"])?;
    ///
    /// writer.write(events, &row)?;
    /// writer.write(rejects, &row)?;
    /// writer.finish()?;
    /// # Ok::<(), ytsaurus_job::JobError>(())
    /// ```
    ///
    /// A handle is always in range for the writer that gave it. A [`TableId`]
    /// from a `usize`, or a handle for a different writer, can be out of range.
    ///
    /// # Errors
    ///
    /// The errors are those of [`JobWriter::descriptors`].
    #[cfg(unix)]
    pub fn named<const N: usize>(names: [&str; N]) -> Result<(Self, [TableId; N])> {
        let mut writer = Self::descriptors(N)?;
        writer.names = names.iter().map(|n| (*n).to_owned()).collect();
        Ok((writer, Self::ids()))
    }

    /// Does the same as [`JobWriter::named`], on sinks that the caller gives,
    /// for tests.
    #[must_use]
    pub fn named_writers<const N: usize>(
        names: [&str; N],
        tables: Vec<Box<dyn Write>>,
        format: YsonFormat,
    ) -> (Self, [TableId; N]) {
        let mut writer = Self::from_writers(tables, format);
        writer.names = names.iter().map(|n| (*n).to_owned()).collect();
        (writer, Self::ids())
    }

    /// The handles `0..N`, in the sequence of the declaration.
    fn ids<const N: usize>() -> [TableId; N] {
        let mut ids = [TableId(0); N];
        for (i, id) in ids.iter_mut().enumerate() {
            *id = TableId(i);
        }
        ids
    }

    /// The declared name of `table`, if [`JobWriter::named`] made the writer.
    #[must_use]
    pub fn table_name(&self, table: impl Into<TableId>) -> Option<&str> {
        self.names.get(table.into().index()).map(String::as_str)
    }

    /// Writes all the tables to file descriptor 1, with `<table_index=N>#`
    /// records as table switches.
    ///
    /// This method helps when a job interleaves rows for many tables, because
    /// the job does not keep a buffer for each descriptor. YTsaurus sets no
    /// sequence for rows that get to one table through two descriptors. Thus a
    /// job must not use this method together with [`JobWriter::descriptors`].
    ///
    /// # Errors
    ///
    /// The errors are those of [`JobWriter::descriptors`].
    #[cfg(unix)]
    pub fn table_switches(table_count: usize) -> Result<Self> {
        let single: Box<dyn Write> = Box::new(std::io::BufWriter::with_capacity(
            TABLE_BUFFER_BYTES,
            output_descriptor(table_descriptor(0)),
        ));

        Ok(Self::from_writer_with_switches(
            single,
            table_count,
            YsonFormat::Binary,
        ))
    }

    /// Makes a writer with table switches on a sink that the caller gives.
    ///
    /// It is the equivalent of [`JobWriter::from_writers`] for table switches.
    /// With it, a test can run the table switch logic on a buffer in memory.
    #[must_use]
    pub fn from_writer_with_switches(
        sink: Box<dyn Write>,
        table_count: usize,
        format: YsonFormat,
    ) -> Self {
        let mut writer = Self::from_writers(vec![sink], format);
        // One physical descriptor, `table_count` logical tables.
        writer.routing = Routing::TableSwitches { current: 0 };
        writer.logical_tables = table_count;
        writer
    }

    /// Makes a writer on sinks that the caller gives, one for each output
    /// table.
    ///
    /// With it, a test of a job can use buffers in memory and not real file
    /// descriptors.
    #[must_use]
    pub fn from_writers(tables: Vec<Box<dyn Write>>, format: YsonFormat) -> Self {
        let logical_tables = tables.len();
        Self {
            tables,
            format,
            routing: Routing::Descriptors,
            scratch: Vec::with_capacity(8192),
            finished: false,
            logical_tables,
            names: Vec::new(),
        }
    }

    /// The number of output tables that this writer can write to.
    #[must_use]
    pub fn table_count(&self) -> usize {
        self.logical_tables
    }

    /// Serializes `row` and writes it to the end of output table `table`.
    ///
    /// # Errors
    ///
    /// Returns one of these errors:
    ///
    /// - [`JobError::UnknownTable`] if `table` is out of range.
    /// - [`JobError::UnsupportedDataFormat`] for a format that this version
    ///   cannot write.
    /// - [`JobError::Serialize`] if the writer cannot encode the row.
    /// - [`JobError::Write`] if the descriptor does not accept the write.
    pub fn write<T: Serialize + ?Sized>(
        &mut self,
        table: impl Into<TableId>,
        row: &T,
    ) -> Result<()> {
        let table = table.into().index();
        self.check_table(table)?;
        let binary = is_binary(self.format)?;

        // This code moves the scratch buffer out of `self`, and thus
        // `write_bytes` can borrow `self` mutably. Then the code puts the
        // allocation back, for each result.
        let mut scratch = std::mem::take(&mut self.scratch);
        scratch.clear();

        let mut ser = Serializer::with_buffer(scratch, binary);
        let outcome = row.serialize(&mut ser);
        let encoded = ser.into_output();

        let result = match outcome {
            Ok(()) => self.write_bytes(table, &encoded),
            Err(source) => Err(JobError::Serialize { table, source }),
        };

        self.scratch = encoded;
        result
    }

    /// Writes an encoded row to the end of output table `table`.
    ///
    /// The bytes must be one complete YSON value in the format of this writer.
    /// This method adds the record separator. With [`crate::Row::raw`] as
    /// `row`, the job sends an input row to the output with no change.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::UnknownTable`] or [`JobError::Write`]. Returns
    /// [`JobError::UnsupportedDataFormat`] when a table switch is necessary in
    /// a format that this version cannot encode.
    pub fn write_raw(&mut self, table: impl Into<TableId>, row: &[u8]) -> Result<()> {
        let table = table.into().index();
        self.check_table(table)?;
        self.write_bytes(table, row)
    }

    fn check_table(&self, table: usize) -> Result<()> {
        // A row that the writer accepts after finish() stays in the buffer and
        // goes away at exit. The result is a short table with exit code zero,
        // which finish() prevents.
        if self.finished {
            return Err(JobError::WriteAfterFinish { table });
        }
        if table >= self.logical_tables {
            return Err(JobError::UnknownTable {
                index: table,
                count: self.logical_tables,
                names: self.names.clone(),
            });
        }
        Ok(())
    }

    fn write_bytes(&mut self, table: usize, encoded: &[u8]) -> Result<()> {
        // This code encodes the switch record before it writes bytes or
        // changes the current table. Thus for a format that it cannot encode,
        // the output and the current table stay as they were.
        let (sink_index, switch) = match &self.routing {
            Routing::Descriptors => (table, None),
            Routing::TableSwitches { current } => {
                let needed = i64::try_from(table).unwrap_or(i64::MAX);
                let switch = if *current == needed {
                    None
                } else {
                    Some((needed, encode_table_switch(needed, self.format)?))
                };
                (0, switch)
            }
        };

        let sink = &mut self.tables[sink_index];

        if let Some((index, record)) = switch {
            sink.write_all(&record)
                .map_err(|source| JobError::Write { table, source })?;
            if let Routing::TableSwitches { current } = &mut self.routing {
                *current = index;
            }
        }

        sink.write_all(encoded)
            .and_then(|()| sink.write_all(b";"))
            .map_err(|source| JobError::Write { table, source })
    }

    /// Flushes each output table.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::Write`] if the writer cannot flush a table.
    pub fn flush(&mut self) -> Result<()> {
        for (table, sink) in self.tables.iter_mut().enumerate() {
            sink.flush()
                .map_err(|source| JobError::Write { table, source })?;
        }
        Ok(())
    }

    /// Flushes and marks the writer as complete.
    ///
    /// The job must call this method before it exits. A buffered row that does
    /// not get to the descriptor is not in the output table. A job that exits
    /// with zero and a short table is much worse than a job that fails with a
    /// clear error.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::Write`] if the writer cannot flush a table.
    pub fn finish(&mut self) -> Result<()> {
        self.flush()?;
        self.finished = true;
        Ok(())
    }
}

impl Drop for JobWriter {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        // The last try to flush. With it, a job that did not call `finish()`
        // also gives its output. `drop` cannot return the error, and thus
        // this code prints the error on stderr. The exit code of the job does
        // not change. That is the cause for `finish()`. A job can return the
        // error of `finish()` to `run()`, which then exits with a non-zero
        // status.
        if let Err(e) = self.flush() {
            eprintln!("ytsaurus-job: output was not flushed cleanly: {e}");
        }
    }
}

/// Returns `true` if the writer writes rows as binary YSON. For an unknown
/// format, it returns an error and does not write text.
fn is_binary(format: YsonFormat) -> Result<bool> {
    match format {
        YsonFormat::Binary => Ok(true),
        YsonFormat::Text => Ok(false),
        _ => Err(JobError::UnsupportedDataFormat),
    }
}

/// `<table_index=N>#;`
fn encode_table_switch(index: i64, format: YsonFormat) -> Result<Vec<u8>> {
    match format {
        YsonFormat::Text => Ok(format!("<table_index={index}>#;").into_bytes()),
        YsonFormat::Binary => {
            let mut out = vec![b'<', 0x01];
            write_zigzag(b"table_index".len() as i64, &mut out);
            out.extend_from_slice(b"table_index");
            out.push(b'=');
            out.push(0x02);
            write_zigzag(index, &mut out);
            out.push(b'>');
            out.push(b'#');
            out.push(b';');
            Ok(out)
        }
        _ => Err(JobError::UnsupportedDataFormat),
    }
}

fn write_zigzag(value: i64, out: &mut Vec<u8>) {
    let mut v = ((value << 1) ^ (value >> 63)) as u64;
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// Wraps an inherited descriptor and does not get ownership of it.
#[cfg(unix)]
pub(crate) fn output_descriptor(fd: i32) -> OutputDescriptor {
    use std::os::fd::FromRawFd;

    // SAFETY: YTsaurus opened `fd` for this job before the job started, and
    // `fd` stays open for the lifetime of the job. The code after this line
    // wraps the `File` in `ManuallyDrop`, and thus this function does not get
    // ownership of the descriptor.
    let file = unsafe { std::fs::File::from_raw_fd(fd) };
    OutputDescriptor {
        file: std::mem::ManuallyDrop::new(file),
    }
}

/// An output file descriptor that the job inherited.
///
/// **This type does not close the descriptor**, and this is by design.
/// `File::from_raw_fd` gets ownership and closes the descriptor on drop. For
/// table 0 the descriptor is file descriptor 1, which `std::io::stdout()` also
/// refers to. After a close, each subsequent `println!` writes to a closed
/// descriptor or, which is worse, to a recycled descriptor. The exit of the
/// process closes these descriptors, and that is the correct time.
#[cfg(unix)]
#[derive(Debug)]
pub struct OutputDescriptor {
    file: std::mem::ManuallyDrop<std::fs::File>,
}

#[cfg(unix)]
impl Write for OutputDescriptor {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.file.write(buf)
    }

    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        self.file.write_all(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}
