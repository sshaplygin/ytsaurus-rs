//! The writer of Skiff output tables with a schema.
//!
//! As with [`crate::JobWriter`], each table has its own descriptor: table zero
//! is file descriptor 1, table one is file descriptor 4, and so on. Each
//! descriptor is a different Skiff stream. Thus each row starts with the
//! `Variant16` tag zero of a stream with one table. The job runtime does not
//! multiplex Skiff output streams.

use std::io::Write;

use ytsaurus_skiff::{Encoder, Format, Value};

use crate::writer::{TABLE_BUFFER_BYTES, output_descriptor};
use crate::{JobError, Result, TableId, table_descriptor};

/// Writes Skiff rows to the output descriptors of a job.
///
/// The output format supplies one table schema for each descriptor. System
/// fields, for example `$key_switch`, are controls for input only. This writer
/// does not accept them until a cluster shows their output semantics.
pub struct SkiffJobWriter {
    tables: Vec<Encoder<Box<dyn Write>>>,
    finished: bool,
}

impl std::fmt::Debug for SkiffJobWriter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SkiffJobWriter")
            .field("tables", &self.tables.len())
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

impl SkiffJobWriter {
    /// Opens one Skiff output stream for each YTsaurus output descriptor.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::BadSkiffSchema`] if a table schema has a
    /// `$key_switch`, `$row_index` or `$range_index` field.
    #[cfg(unix)]
    pub fn descriptors(format: Format) -> Result<Self> {
        let tables = (0..format.table_schemas().len())
            .map(|index| -> Box<dyn Write> {
                Box::new(std::io::BufWriter::with_capacity(
                    TABLE_BUFFER_BYTES,
                    output_descriptor(table_descriptor(index)),
                ))
            })
            .collect();
        Self::from_writers(tables, format)
    }

    /// Makes a writer on sinks that the caller gives, primarily for offline
    /// tests.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::SkiffOutputSchemaCount`] if the number of sinks is
    /// different from the number of table schemas in the format. Returns
    /// [`JobError::BadSkiffSchema`] if a table schema has a `$key_switch`,
    /// `$row_index` or `$range_index` field.
    pub fn from_writers(tables: Vec<Box<dyn Write>>, format: Format) -> Result<Self> {
        let schemas = format.table_schemas().len();
        if tables.len() != schemas {
            return Err(JobError::SkiffOutputSchemaCount {
                sinks: tables.len(),
                schemas,
            });
        }

        let mut encoders = Vec::with_capacity(schemas);
        for (index, table) in tables.into_iter().enumerate() {
            let schema = format
                .table_schema(index)
                .expect("Format validates every table-schema reference");
            if let Some(name) = schema
                .children
                .iter()
                .filter_map(|child| child.name.as_deref())
                .find(|name| matches!(*name, "$key_switch" | "$row_index" | "$range_index"))
            {
                return Err(JobError::BadSkiffSchema {
                    table: index,
                    reason: format!("{name} is an input-only system field"),
                });
            }
            encoders.push(Encoder::new(table, schema.clone()).map_err(|source| {
                JobError::SkiffWrite {
                    table: index,
                    source,
                }
            })?);
        }

        Ok(Self {
            tables: encoders,
            finished: false,
        })
    }

    /// The number of output tables that this writer can write to.
    #[must_use]
    pub fn table_count(&self) -> usize {
        self.tables.len()
    }

    /// Writes one dynamic Skiff row to an output table.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::WriteAfterFinish`] after [`Self::finish`] ran, and
    /// [`JobError::UnknownTable`] for a table that this writer does not have.
    /// Returns [`JobError::SkiffWrite`] if the row does not agree with the
    /// table schema or the descriptor does not accept the bytes.
    pub fn write(&mut self, table: impl Into<TableId>, row: &Value) -> Result<()> {
        let table = table.into().index();
        // A row that the writer accepts after finish() stays in the 256 KiB
        // descriptor buffer and goes away in Drop. Drop returns early after
        // finish(). The result is a short table with exit code zero, which is
        // the result that finish() prevents.
        if self.finished {
            return Err(JobError::WriteAfterFinish { table });
        }
        let count = self.tables.len();
        let encoder = self
            .tables
            .get_mut(table)
            .ok_or_else(|| JobError::UnknownTable {
                index: table,
                count,
                names: Vec::new(),
            })?;
        encoder
            .write(row)
            .map_err(|source| JobError::SkiffWrite { table, source })
    }

    /// Flushes each output table.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::SkiffWrite`] if the writer cannot flush a table.
    pub fn flush(&mut self) -> Result<()> {
        for (table, encoder) in self.tables.iter_mut().enumerate() {
            encoder
                .flush()
                .map_err(|source| JobError::SkiffWrite { table, source })?;
        }
        Ok(())
    }

    /// Flushes each output and marks this writer as complete.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::SkiffWrite`] if the writer cannot flush a table.
    pub fn finish(&mut self) -> Result<()> {
        self.flush()?;
        self.finished = true;
        Ok(())
    }
}

impl Drop for SkiffJobWriter {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Err(error) = self.flush() {
            eprintln!("ytsaurus-job: Skiff output was not flushed cleanly: {error}");
        }
    }
}
