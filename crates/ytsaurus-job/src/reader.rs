//! Incremental reading of the input stream of a job.
//!
//! YTsaurus gives a job a list fragment (`record; record; record;`) on file
//! descriptor 0. The list fragment can be much larger than the memory limit of
//! the job. [`JobReader`] reads it one buffer at a time. It keeps no more than
//! one record and the read buffer in memory, and it gives rows that borrow
//! directly from that buffer.

use std::io::{ErrorKind, Read};

use serde::Deserialize;
use ytsaurus_yson::{Scan, YsonFormat, YsonNode, YsonValue, from_slice, scan::scan_value};

use crate::error::{JobError, Result};

/// The default size of the read buffer. A reader uses this quantity of memory
/// in its steady state.
const DEFAULT_BUFFER_BYTES: usize = 1024 * 1024;

/// The default limit on one record. It sets a limit on the damage from corrupt
/// input.
const DEFAULT_MAX_RECORD_BYTES: usize = 256 * 1024 * 1024;

/// One item from the input stream.
///
/// A `match` on it must have a `_` arm, because YTsaurus can add control
/// records.
#[derive(Debug)]
#[non_exhaustive]
pub enum Event<'a> {
    /// A data row.
    Row(Row<'a>),
    /// A boundary between reduce keys: the row before it and the row after it
    /// have different keys.
    ///
    /// The reader gives this event only when the operation sets
    /// `control_attributes.enable_key_switch`. [`JobReader::groups`] changes
    /// these events into one iterator for each key.
    KeySwitch,
}

/// One input row, which borrows from the buffer of the reader.
///
/// The reader does not decode the row until you ask for it. Thus a job that
/// only sends rows to the output does not parse them (refer to [`Row::raw`]).
#[derive(Debug, Clone, Copy)]
pub struct Row<'a> {
    /// The index of the input table that this row came from.
    ///
    /// The index stays `0` unless the operation enables
    /// `control_attributes.enable_table_index`.
    pub table_index: i64,
    /// The index of this row in its input table, if `enable_row_index` is set.
    pub row_index: Option<i64>,
    /// The index of the requested range that this row came from, if
    /// `enable_range_index` is set.
    pub range_index: Option<i64>,

    bytes: &'a [u8],
    format: YsonFormat,
    offset: u64,
}

impl<'a> Row<'a> {
    /// The raw YSON bytes of the row, as they came.
    ///
    /// When a job writes these bytes directly to an output table, the output
    /// row has the same bytes as the input row. A decode and then an encode do
    /// not always give that result, because they sort the map keys. An
    /// identity job must use this method.
    #[must_use]
    pub fn raw(&self) -> &'a [u8] {
        self.bytes
    }

    /// The offset of this row from the start of the input stream, for
    /// diagnostics.
    #[must_use]
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Decodes the row into `T`.
    ///
    /// `T` can borrow from the row (`&str`, `&[u8]`), and then no copy of the
    /// string columns occurs. A `T` that borrows cannot outlive this row.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::Yson`] if the row does not agree with the structure
    /// of `T`.
    pub fn parse<T: Deserialize<'a>>(&self) -> Result<T> {
        from_slice(self.bytes, self.format).map_err(|source| JobError::Yson {
            offset: self.offset,
            source,
        })
    }

    /// Decodes the row into the dynamic [`YsonValue`] representation.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::Yson`] if the row is not correct YSON.
    pub fn value(&self) -> Result<YsonValue> {
        self.parse()
    }
}

/// The record that the reader has ready and did not give to the caller.
///
/// It holds only lengths and no borrow. Thus it can stay in the reader between
/// calls and does not keep the buffer borrowed.
#[derive(Debug, Clone, Copy)]
enum Pending {
    Row { len: usize },
    KeySwitch { len: usize },
}

/// Reads the input stream of a YTsaurus job incrementally.
///
/// # Example
///
/// ```no_run
/// use ytsaurus_job::{Event, JobReader};
///
/// let mut reader = JobReader::from_stdin();
/// while let Some(event) = reader.next_event()? {
///     match event {
///         Event::Row(row) => {
///             let _bytes = row.raw();
///         }
///         Event::KeySwitch => {}
///         other => panic!("an event this job does not handle: {other:?}"),
///     }
/// }
/// # Ok::<(), ytsaurus_job::JobError>(())
/// ```
#[derive(Debug)]
pub struct JobReader<R> {
    input: R,
    format: YsonFormat,

    buf: Vec<u8>,
    /// The start of the part of `buf` that the reader did not consume.
    pos: usize,
    /// The end of the data that `buf` holds.
    filled: usize,
    /// The stream offset of `buf[0]`.
    base_offset: u64,
    /// The input reader gave the signal for the end of the file.
    input_done: bool,

    pending: Option<Pending>,
    max_record_bytes: usize,

    table_index: i64,
    row_index: Option<i64>,
    range_index: Option<i64>,
}

impl JobReader<std::io::Stdin> {
    /// Reads binary YSON from file descriptor 0, where YTsaurus puts the input
    /// of a job.
    ///
    /// [`JobReader::text`] is the alternative for an operation that is
    /// configured with `<format=text>yson`.
    #[must_use]
    pub fn from_stdin() -> Self {
        Self::binary(std::io::stdin())
    }
}

impl<R: Read> JobReader<R> {
    /// Reads binary YSON, which is the format that jobs usually use.
    #[must_use]
    pub fn binary(input: R) -> Self {
        Self::with_format(input, YsonFormat::Binary)
    }

    /// Reads text YSON, which helps with fixtures and when you debug.
    #[must_use]
    pub fn text(input: R) -> Self {
        Self::with_format(input, YsonFormat::Text)
    }

    /// Reads YSON in the format that the caller gives.
    #[must_use]
    pub fn with_format(input: R, format: YsonFormat) -> Self {
        Self {
            input,
            format,
            buf: vec![0; DEFAULT_BUFFER_BYTES],
            pos: 0,
            filled: 0,
            base_offset: 0,
            input_done: false,
            pending: None,
            max_record_bytes: DEFAULT_MAX_RECORD_BYTES,
            table_index: 0,
            row_index: None,
            range_index: None,
        }
    }

    /// Sets the size of the read buffer. For a record larger than this size,
    /// the reader increases the buffer.
    #[must_use]
    pub fn with_buffer_size(mut self, bytes: usize) -> Self {
        self.buf = vec![0; bytes.max(64)];
        self
    }

    /// Sets the limit on one record.
    ///
    /// The reader increases the buffer when necessary, to a maximum of this
    /// limit. For a larger record, the job fails with
    /// [`JobError::RecordTooLarge`]. The reader does not try to allocate the
    /// number of bytes that a corrupt length prefix asks for.
    #[must_use]
    pub fn with_max_record_bytes(mut self, bytes: usize) -> Self {
        self.max_record_bytes = bytes;
        self
    }

    /// Returns the next event, or `None` at the end of the stream.
    ///
    /// The returned [`Event`] borrows the buffer of the reader. Thus the caller
    /// must drop it before the next call, and the compiler makes sure of this.
    ///
    /// # Errors
    ///
    /// Returns [`JobError`] if the reader cannot read the stream or the stream
    /// does not parse.
    pub fn next_event(&mut self) -> Result<Option<Event<'_>>> {
        let Some(pending) = self.ensure_pending()? else {
            return Ok(None);
        };

        match pending {
            Pending::KeySwitch { len } => {
                self.consume(len);
                Ok(Some(Event::KeySwitch))
            }
            Pending::Row { len } => {
                let start = self.pos;
                let offset = self.base_offset + start as u64;
                let row_index = self.row_index;
                self.consume(len);
                Ok(Some(Event::Row(Row {
                    table_index: self.table_index,
                    row_index,
                    range_index: self.range_index,
                    bytes: &self.buf[start..start + len],
                    format: self.format,
                    offset,
                })))
            }
        }
    }

    /// Divides the stream into reduce groups at the `key_switch` boundaries.
    ///
    /// The operation must set `control_attributes.enable_key_switch`. Without
    /// it, all the input is one group.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use ytsaurus_job::JobReader;
    /// let mut reader = JobReader::from_stdin();
    /// let mut groups = reader.groups();
    /// while let Some(mut group) = groups.next_group()? {
    ///     while let Some(row) = group.next_row()? {
    ///         let _ = row.raw();
    ///     }
    /// }
    /// # Ok::<(), ytsaurus_job::JobError>(())
    /// ```
    pub fn groups(&mut self) -> Groups<'_, R> {
        Groups {
            reader: self,
            in_group: false,
            key_columns: Vec::new(),
        }
    }

    /// Does the same as [`JobReader::groups`], and also decodes the reduce key
    /// of each group.
    ///
    /// `columns` must be the columns that the operation has as `reduce_by`.
    /// Each [`Group`] then gives [`Group::key`], and the caller does not parse
    /// the first row to copy the key.
    ///
    /// YTsaurus does not send the key: `key_switch` has no payload, and the key
    /// is in the rows. Thus this method reads the key from the first row of the
    /// group, one time and in one place. A job without it does the same work.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use ytsaurus_job::JobReader;
    /// let mut reader = JobReader::from_stdin();
    /// let mut groups = reader.groups_by(["user_id"]);
    /// while let Some(mut group) = groups.next_group()? {
    ///     let user = group.key().bytes("user_id").unwrap_or_default().to_vec();
    ///     while let Some(row) = group.next_row()? {
    ///         let _ = (&user, row.raw());
    ///     }
    /// }
    /// # Ok::<(), ytsaurus_job::JobError>(())
    /// ```
    pub fn groups_by<I>(&mut self, columns: I) -> Groups<'_, R>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        Groups {
            reader: self,
            in_group: false,
            key_columns: columns
                .into_iter()
                .map(|c| c.as_ref().as_bytes().to_vec())
                .collect(),
        }
    }

    /// Decodes the requested key columns from the pending row.
    ///
    /// The caller calls it while there is a pending row. Thus `pos..pos + len`
    /// is that row, and the buffer cannot move while the row is in use.
    fn decode_key(&mut self, len: usize, columns: &[Vec<u8>]) -> Result<GroupKey> {
        let start = self.pos;
        let offset = self.base_offset + start as u64;
        let record = &self.buf[start..start + len];

        let value: YsonValue =
            from_slice(record, self.format).map_err(|source| JobError::Yson { offset, source })?;

        let YsonNode::Map(fields) = &value.node else {
            return Err(JobError::Yson {
                offset,
                source: ytsaurus_yson::YsonError::Custom(
                    "a reduce key can only be read from a row that is a map".to_owned(),
                ),
            });
        };

        // The reader does not use a column that is not in the row, and gives
        // no error. A reduce key column can correctly be absent from a row. A
        // failed job for that cause is a worse default than a report of the
        // key that the reader could read.
        let mut decoded = Vec::with_capacity(columns.len());
        for name in columns {
            if let Some(v) = fields.get(name) {
                decoded.push((name.clone(), v.clone()));
            }
        }

        Ok(GroupKey { columns: decoded })
    }

    /// Moves `pos` after a record that the reader gave to the caller.
    fn consume(&mut self, len: usize) {
        self.pos += len;
        // YTsaurus sends `<row_index=N>#` only at a discontinuity, which is
        // the start of a range or of a chunk. Each row after it increases the
        // index by one, with no control record. Thus this code counts the row
        // that it consumed, also when the reader discarded that row.
        if matches!(self.pending, Some(Pending::Row { .. }))
            && let Some(index) = self.row_index.as_mut()
        {
            *index += 1;
        }
        self.pending = None;
    }

    /// Discards the pending record and does not give it to the caller.
    fn discard_pending(&mut self) {
        if let Some(Pending::Row { len } | Pending::KeySwitch { len }) = self.pending {
            self.consume(len);
        }
    }

    /// Makes sure that a row or a key switch is in the buffer and ready at
    /// `self.pos`.
    ///
    /// This method consumes and applies the control records other than
    /// `key_switch`, and thus the callers get only data. The method is
    /// idempotent: while there is a pending record, it does not fill the
    /// buffer again. As a result, it is safe to look at a record before the
    /// decision to consume it.
    fn ensure_pending(&mut self) -> Result<Option<Pending>> {
        if let Some(pending) = self.pending {
            return Ok(Some(pending));
        }

        loop {
            let Some(len) = self.next_record_len()? else {
                return Ok(None);
            };

            let offset = self.base_offset + self.pos as u64;
            let record = &self.buf[self.pos..self.pos + len];

            // A control record is an entity with attributes, and a data row is
            // a map. Only a record that starts with `<` can be a control
            // record. Thus this code does not decode a row, and it finds the
            // type of a row at no cost.
            let classified = if first_significant_byte(record, self.format)? == Some(b'<') {
                classify_attributed(record, self.format, offset)?
            } else {
                Classified::Row
            };

            match classified {
                Classified::Row => {
                    let pending = Pending::Row { len };
                    self.pending = Some(pending);
                    return Ok(Some(pending));
                }
                Classified::KeySwitch => {
                    let pending = Pending::KeySwitch { len };
                    self.pending = Some(pending);
                    return Ok(Some(pending));
                }
                Classified::TableIndex(i) => {
                    self.table_index = i;
                    // A new table starts the row numbers and the range numbers
                    // again. This code removes the stale values and does not
                    // report them from the table before.
                    self.row_index = None;
                    self.range_index = None;
                    self.pos += len;
                }
                Classified::RowIndex(i) => {
                    self.row_index = Some(i);
                    self.pos += len;
                }
                Classified::RangeIndex(i) => {
                    self.range_index = Some(i);
                    self.pos += len;
                }
                Classified::Skip => self.pos += len,
            }
        }
    }

    /// The length of the next complete record. The method fills the buffer
    /// again when necessary.
    ///
    /// After the call, `self.pos` is at the first byte of that record.
    fn next_record_len(&mut self) -> Result<Option<usize>> {
        loop {
            self.skip_separators();

            if self.pos < self.filled {
                match scan_value(&self.buf[self.pos..self.filled], self.format) {
                    Ok(Scan::Complete { len }) => return Ok(Some(len)),
                    Ok(Scan::Incomplete) => {}
                    Err(source) => {
                        return Err(JobError::Yson {
                            offset: self.base_offset + self.pos as u64,
                            source,
                        });
                    }
                }
            }

            if self.input_done {
                return if self.pos == self.filled {
                    Ok(None)
                } else {
                    Err(JobError::TruncatedRecord {
                        offset: self.base_offset + self.pos as u64,
                        buffered: self.filled - self.pos,
                    })
                };
            }

            self.fill()?;
        }
    }

    /// Moves `pos` after the record separators and the whitespace between
    /// records. The whitespace is that of the lexer (`\v` included).
    fn skip_separators(&mut self) {
        while self.pos < self.filled {
            match self.buf[self.pos] {
                b';' => self.pos += 1,
                b if ytsaurus_yson::is_space(b) => self.pos += 1,
                _ => break,
            }
        }
    }

    /// Compacts the buffer, increases it if one record does not fit, and reads
    /// one time from the input.
    fn fill(&mut self) -> Result<()> {
        if self.pos > 0 {
            self.buf.copy_within(self.pos..self.filled, 0);
            self.filled -= self.pos;
            self.base_offset += self.pos as u64;
            self.pos = 0;
        }

        if self.filled == self.buf.len() {
            // The current record does not fit. This code makes the buffer two
            // times as large, but it does not let an incorrect, very large
            // length prefix cause an OOM abort.
            let new_len = self.buf.len().saturating_mul(2);
            if self.buf.len() >= self.max_record_bytes {
                return Err(JobError::RecordTooLarge {
                    offset: self.base_offset,
                    limit: self.max_record_bytes,
                });
            }
            self.buf.resize(new_len.min(self.max_record_bytes), 0);
        }

        loop {
            match self.input.read(&mut self.buf[self.filled..]) {
                Ok(0) => {
                    self.input_done = true;
                    return Ok(());
                }
                Ok(n) => {
                    self.filled += n;
                    return Ok(());
                }
                // A signal interrupted the read. The read consumed nothing,
                // and thus the loop tries again.
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(JobError::Read(e)),
            }
        }
    }
}

/// The result of the classification of a record.
enum Classified {
    /// A data row, which the reader gives to the job.
    Row,
    /// A control record that has nothing that this reader uses. The reader
    /// consumes it and reports nothing.
    Skip,
    TableIndex(i64),
    RowIndex(i64),
    RangeIndex(i64),
    KeySwitch,
}

/// The first byte that is not insignificant whitespace.
fn first_significant_byte(record: &[u8], format: YsonFormat) -> Result<Option<u8>> {
    match format {
        YsonFormat::Binary => Ok(record.first().copied()),
        YsonFormat::Text => Ok(record
            .iter()
            .find(|&&b| !ytsaurus_yson::is_space(b))
            .copied()),
        _ => Err(JobError::UnsupportedDataFormat),
    }
}

/// Decides what a record with attributes (`<...>...`) is.
///
/// The YTsaurus documentation tells that a control record is an entity with
/// attributes, and a data record is a map. Thus an entity with attributes is
/// always a control record, also when this version does not know the
/// attribute. The reader must discard a record of that type and not give it
/// to the job as a row.
fn classify_attributed(record: &[u8], format: YsonFormat, offset: u64) -> Result<Classified> {
    let value: YsonValue =
        from_slice(record, format).map_err(|source| JobError::Yson { offset, source })?;

    // Attributes on a value that is not an entity: this is a data row that has
    // attributes.
    if !matches!(value.node, YsonNode::Entity) {
        return Ok(Classified::Row);
    }
    let Some(attributes) = value.attributes.as_ref() else {
        // A `#` with no attributes. It is not a row and not a control record.
        // There is nothing to give to the job, and thus the reader discards
        // it.
        return Ok(Classified::Skip);
    };

    let as_i64 = |name: &str, v: &YsonValue| -> Result<i64> {
        v.as_i64().ok_or_else(|| JobError::BadControlRecord {
            offset,
            reason: format!("{name} must be an int64, got {:?}", v.node),
        })
    };

    for (key, v) in attributes {
        match key.as_slice() {
            b"key_switch" => {
                return match v.node {
                    YsonNode::Boolean(true) => Ok(Classified::KeySwitch),
                    // `<key_switch=%false>#` is a control record, but it is
                    // not a group boundary.
                    YsonNode::Boolean(false) => Ok(Classified::Skip),
                    ref other => Err(JobError::BadControlRecord {
                        offset,
                        reason: format!("key_switch must be a boolean, got {other:?}"),
                    }),
                };
            }
            b"table_index" => return Ok(Classified::TableIndex(as_i64("table_index", v)?)),
            b"row_index" => return Ok(Classified::RowIndex(as_i64("row_index", v)?)),
            b"range_index" => return Ok(Classified::RangeIndex(as_i64("range_index", v)?)),
            _ => {}
        }
    }

    // An entity that has only attributes that this version does not know. It
    // is a control record, and thus the reader discards it and gives no error.
    // YTsaurus can add control attributes in a subsequent version, and a job
    // that is built at this time must continue when it gets one. A row made
    // from it makes the output corrupt, and no error shows that.
    Ok(Classified::Skip)
}

/// The reduce key of a group, decoded from its first row.
///
/// The key is empty for a group that did not come from
/// [`JobReader::groups_by`]. It is also empty for a group with no rows, and
/// for a first row that has none of the requested columns.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GroupKey {
    columns: Vec<(Vec<u8>, YsonValue)>,
}

impl GroupKey {
    /// The key column `name`, if the group has one.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&YsonValue> {
        self.columns
            .iter()
            .find(|(k, _)| k == name.as_bytes())
            .map(|(_, v)| v)
    }

    /// The key column `name` as raw bytes, if it is a string.
    ///
    /// Reduce keys are frequently byte strings and not text. Thus this method
    /// does not use `str`.
    #[must_use]
    pub fn bytes(&self, name: &str) -> Option<&[u8]> {
        match &self.get(name)?.node {
            YsonNode::String(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// The key column `name` as UTF-8, if it is a string and correct UTF-8.
    #[must_use]
    pub fn str(&self, name: &str) -> Option<&str> {
        std::str::from_utf8(self.bytes(name)?).ok()
    }

    /// The key column `name` as an integer, if it is one.
    #[must_use]
    pub fn i64(&self, name: &str) -> Option<i64> {
        self.get(name)?.as_i64()
    }

    /// All the key columns, in the sequence of the request.
    #[must_use]
    pub fn columns(&self) -> &[(Vec<u8>, YsonValue)] {
        &self.columns
    }

    /// Returns `true` if the reader decoded no key column.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }
}

/// An iterator through reduce groups. [`JobReader::groups`] or
/// [`JobReader::groups_by`] makes it.
#[derive(Debug)]
pub struct Groups<'r, R> {
    reader: &'r mut JobReader<R>,
    in_group: bool,
    /// The columns that make the reduce key. The list is empty for
    /// [`JobReader::groups`].
    key_columns: Vec<Vec<u8>>,
}

impl<R: Read> Groups<'_, R> {
    /// Moves to the next group.
    ///
    /// The reader discards the rows that the caller did not read in the
    /// current group. Thus it is not necessary for a caller that uses only the
    /// first row of each group to drain the other rows.
    ///
    /// # Errors
    ///
    /// Returns [`JobError`] if the reader cannot read the stream or the stream
    /// does not parse.
    pub fn next_group(&mut self) -> Result<Option<Group<'_, R>>> {
        if self.in_group {
            // This loop drains the rows that stay in the current group and
            // stops at the boundary of the group.
            loop {
                match self.reader.ensure_pending()? {
                    None => {
                        self.in_group = false;
                        return Ok(None);
                    }
                    Some(Pending::KeySwitch { .. }) => {
                        self.reader.discard_pending();
                        break;
                    }
                    Some(Pending::Row { .. }) => self.reader.discard_pending(),
                }
            }
        }

        // There is a group only if a minimum of one more record comes.
        match self.reader.ensure_pending()? {
            None => {
                self.in_group = false;
                Ok(None)
            }
            Some(Pending::KeySwitch { .. }) => {
                // Two switches with no row between them: an empty group.
                // YTsaurus does not send these, but a report of the empty
                // group is more accurate than no report.
                //
                // The group starts as `done`, and `in_group` stays false. Its
                // boundary was the switch that the reader consumed, and thus
                // there is nothing to drain before the next group. A group
                // that is not `done` gives the rows of the next group with the
                // (empty) key of this group. The caller then does not get
                // that next group.
                self.reader.discard_pending();
                self.in_group = false;
                Ok(Some(Group {
                    reader: self.reader,
                    done: true,
                    key: GroupKey::default(),
                }))
            }
            Some(Pending::Row { len }) => {
                // This code decodes the key at this point, while the first row
                // is the pending record and the buffer cannot move. Because
                // the decode is here and not in `Group::key`, that accessor
                // uses only `&self`.
                let key = if self.key_columns.is_empty() {
                    GroupKey::default()
                } else {
                    self.reader.decode_key(len, &self.key_columns)?
                };

                self.in_group = true;
                Ok(Some(Group {
                    reader: self.reader,
                    done: false,
                    key,
                }))
            }
        }
    }
}

/// The rows of one reduce group. [`Groups::next_group`] makes it.
#[derive(Debug)]
pub struct Group<'g, R> {
    reader: &'g mut JobReader<R>,
    done: bool,
    key: GroupKey,
}

impl<R: Read> Group<'_, R> {
    /// The reduce key of the group.
    ///
    /// Only a group from [`JobReader::groups_by`] has a key. For other groups,
    /// [`GroupKey::is_empty`] is true. It is also true for a group with no
    /// rows, and for a first row that has none of the requested columns.
    #[must_use]
    pub fn key(&self) -> &GroupKey {
        &self.key
    }

    /// Returns the next row of this group, or `None` at the group boundary.
    ///
    /// # Errors
    ///
    /// Returns [`JobError`] if the reader cannot read the stream or the stream
    /// does not parse.
    pub fn next_row(&mut self) -> Result<Option<Row<'_>>> {
        if self.done {
            return Ok(None);
        }

        match self.reader.ensure_pending()? {
            None | Some(Pending::KeySwitch { .. }) => {
                // The switch stays pending. `next_group` consumes it.
                self.done = true;
                Ok(None)
            }
            Some(Pending::Row { len }) => {
                let start = self.reader.pos;
                let offset = self.reader.base_offset + start as u64;
                let row_index = self.reader.row_index;
                self.reader.consume(len);
                Ok(Some(Row {
                    table_index: self.reader.table_index,
                    row_index,
                    range_index: self.reader.range_index,
                    bytes: &self.reader.buf[start..start + len],
                    format: self.reader.format,
                    offset,
                }))
            }
        }
    }
}
