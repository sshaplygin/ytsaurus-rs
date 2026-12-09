//! Table and file I/O that does not keep all the data in memory. The
//! streaming forms move the same bytes as
//! [`Client::read_table`](crate::Client::read_table),
//! [`Client::write_table`](crate::Client::write_table) and
//! [`Client::read_file`](crate::Client::read_file), and they hold one buffer.
//! A table stream is a YSON list fragment. `ytsaurus_job::JobReader` decodes
//! the fragment as it does in a job.

use std::io::Read;

/// The rows of a table as the client reads them. The rows are a YSON list
/// fragment in the format of the read request. The default is binary, which
/// `ytsaurus_job::JobReader::binary` uses.
///
/// [`Client::read_table`](crate::Client::read_table) makes sure that the
/// fragment is complete, and this type does not. A proxy gives an error in
/// the middle of a stream in a trailer, and `ureq` does not show trailers.
/// A fragment that stops early has a record that does not parse, and
/// `JobReader` gives an error for that record (refer to
/// [Streaming table I/O](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#streaming-table-io)).
pub type TableReader = ResponseReader;

/// The bytes of a file as the client reads them, from
/// [`Client::read_file_streaming`](crate::Client::read_file_streaming).
///
/// A proxy gives an error in the middle of a stream in a trailer, and `ureq`
/// does not show trailers. A file has no framing, so a body that stops early
/// looks complete. The caller must compare [`bytes_read`] with the expected
/// size. The buffered [`Client::read_file`](crate::Client::read_file) does
/// this with the `@uncompressed_data_size` of the node.
///
/// [`bytes_read`]: ResponseReader::bytes_read
pub type FileReader = ResponseReader;

/// A response body as the client reads it. It is [`TableReader`],
/// [`FileReader`], and the value that
/// [`Client::raw_command_streaming`](crate::Client::raw_command_streaming)
/// returns for a command that answers with data (for example,
/// `read_blob_table`). It has no size limit, and the buffered path has one.
/// A proxy gives an error in the middle of a stream in a trailer, and `ureq`
/// does not show trailers. Thus a body that stops early ends with no error,
/// and the code that reads the body must find that.
pub struct ResponseReader {
    inner: ureq::BodyReader<'static>,
    read: u64,
}

impl ResponseReader {
    pub(crate) fn new(body: ureq::Body) -> Self {
        Self {
            // No size limit: the buffered path has its own limit
            // (`http::CapReader`), and the size of a stream is not known.
            inner: body.into_reader(),
            read: 0,
        }
    }

    /// The number of bytes that the reader gave until this time.
    #[must_use]
    pub fn bytes_read(&self) -> u64 {
        self.read
    }
}

impl Read for ResponseReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.read += n as u64;
        Ok(n)
    }
}

impl std::fmt::Debug for ResponseReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResponseReader")
            .field("bytes_read", &self.read)
            .finish()
    }
}

/// Changes rows into the body of a table write. It encodes one full buffer
/// each time that the transport asks, so a million rows use one buffer. It is
/// the body of [`Client::write_table_rows`](crate::Client::write_table_rows).
pub(crate) struct RowStream<I> {
    rows: I,
    buffer: Vec<u8>,
    position: usize,
    /// The number of encoded rows, so that an error can name the row.
    written: u64,
    /// The first row that did not serialize. `Read` can only give an
    /// `io::Error`, so this field holds the real cause.
    pub(crate) failed: Option<String>,
    /// Set when the rows end, and stays set. A caller can call `read` again
    /// after `Ok(0)`. An iterator that is not fused can then give a row into
    /// a completed body.
    exhausted: bool,
}

/// The number of bytes to encode before the stream gives bytes to the
/// transport.
const ROW_CHUNK: usize = 64 * 1024;

impl<T, I> RowStream<I>
where
    T: serde::Serialize,
    I: Iterator<Item = T>,
{
    pub(crate) fn new(rows: I) -> Self {
        Self {
            rows,
            buffer: Vec::with_capacity(ROW_CHUNK + 4096),
            position: 0,
            written: 0,
            failed: None,
            exhausted: false,
        }
    }

    /// Encodes rows until the buffer is full or the rows end.
    fn fill(&mut self) {
        self.buffer.clear();
        self.position = 0;

        if self.exhausted {
            return;
        }

        while self.buffer.len() < ROW_CHUNK {
            let Some(row) = self.rows.next() else {
                self.exhausted = true;
                break;
            };

            // Directly into the send buffer: `to_vec` allocates for each row.
            let mut serializer =
                ytsaurus_yson::ser::Serializer::with_buffer(std::mem::take(&mut self.buffer), true);
            let outcome = serde::Serialize::serialize(&row, &mut serializer);
            self.buffer = serializer.into_output();

            if let Err(e) = outcome {
                self.failed = Some(format!("row {}: {e}", self.written));
                return;
            }
            self.buffer.push(b';');
            self.written += 1;
        }
    }
}

impl<T, I> Read for RowStream<I>
where
    T: serde::Serialize,
    I: Iterator<Item = T>,
{
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.position == self.buffer.len() {
            if self.failed.is_some() {
                // If the stream ends early, the client uploads a truncated
                // table with no error.
                return Err(std::io::Error::other("a row could not be encoded"));
            }
            self.fill();
            if let Some(reason) = &self.failed {
                return Err(std::io::Error::other(reason.clone()));
            }
            if self.buffer.is_empty() {
                return Ok(0);
            }
        }

        let n = out.len().min(self.buffer.len() - self.position);
        out[..n].copy_from_slice(&self.buffer[self.position..self.position + n]);
        self.position += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reader_of(bytes: &[u8]) -> TableReader {
        TableReader::new(ureq::Body::builder().data(bytes.to_vec()))
    }

    fn encoded<T: serde::Serialize>(rows: Vec<T>) -> Vec<u8> {
        let mut stream = RowStream::new(rows.into_iter());
        let mut out = Vec::new();
        stream.read_to_end(&mut out).expect("encodes");
        out
    }

    #[test]
    fn rows_become_a_yson_list_fragment() {
        #[derive(serde::Serialize)]
        struct Row {
            n: i64,
        }

        let bytes = encoded(vec![Row { n: 1 }, Row { n: 2 }]);

        // Two records, each with a terminator. `write_table` and the output
        // of a job use this form.
        assert_eq!(bytes.iter().filter(|b| **b == b';').count(), 2);
        assert!(bytes.ends_with(b";"));

        let decoded: Vec<std::collections::BTreeMap<String, i64>> =
            crate::decode_rows(&bytes, "test").expect("round-trips");
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0]["n"], 1);
        assert_eq!(decoded[1]["n"], 2);
    }

    #[test]
    fn an_exhausted_iterator_is_not_polled_again() {
        /// Gives a row, then `None`, then rows again. This is unspecified
        /// behavior for an iterator, and `write_table_rows` cannot prevent
        /// it: `write_table_rows` accepts each `IntoIterator`.
        struct Resumes(u32);

        impl Iterator for Resumes {
            type Item = i64;

            fn next(&mut self) -> Option<i64> {
                self.0 += 1;
                match self.0 {
                    1 => Some(1),
                    2 => None,
                    _ => Some(2),
                }
            }
        }

        let mut stream = RowStream::new(Resumes(0));
        let mut out = Vec::new();
        stream.read_to_end(&mut out).expect("encodes");
        assert_eq!(out.iter().filter(|b| **b == b';').count(), 1);

        // A call of `Read::read` after `Ok(0)` is permitted, and must return
        // `Ok(0)` again. Without the `exhausted` flag, the call gives a
        // second row after the transport sent all of the body.
        let mut more = [0_u8; 64];
        assert_eq!(stream.read(&mut more).expect("reads"), 0);
    }

    #[test]
    fn no_rows_is_an_empty_body_rather_than_an_error() {
        // An empty table is a correct result. A write that does not send an
        // empty table makes each caller add a special case.
        let bytes = encoded(Vec::<i64>::new());
        assert!(bytes.is_empty());
    }

    #[test]
    fn a_row_that_cannot_be_encoded_fails_the_write() {
        // The codec refuses almost nothing. It writes all that the visitor
        // gives it, map keys that are byte strings included, which is the
        // function of the fork. Thus the error that occurs in practice comes
        // from the `Serialize` of a caller, which refuses a value. This type
        // is a model of that error.
        struct Unwritable(u32);

        impl serde::Serialize for Unwritable {
            fn serialize<S: serde::Serializer>(
                &self,
                s: S,
            ) -> std::result::Result<S::Ok, S::Error> {
                if self.0 == 2 {
                    return Err(serde::ser::Error::custom("this row refuses to be written"));
                }
                s.serialize_u32(self.0)
            }
        }

        let mut stream = RowStream::new((0..5).map(Unwritable));
        let mut out = Vec::new();

        // If the stream sends the rows that it encoded before the error, the
        // cluster gets a short table and the write shows success. The stream
        // must prevent that result.
        assert!(stream.read_to_end(&mut out).is_err());
        let reason = stream.failed.expect("the reason must survive the error");
        assert!(reason.contains("row 2"), "{reason}");
        assert!(reason.contains("refuses to be written"), "{reason}");
    }

    #[test]
    fn a_million_rows_do_not_become_a_million_rows_of_memory() {
        #[derive(serde::Serialize)]
        struct Row {
            n: i64,
            payload: &'static str,
        }

        let rows = (0..1_000_000).map(|n| Row {
            n,
            payload: "0123456789abcdef0123456789abcdef",
        });
        let mut stream = RowStream::new(rows);

        let mut total = 0_u64;
        let mut scratch = [0_u8; 8192];
        loop {
            let n = stream.read(&mut scratch).expect("encodes");
            if n == 0 {
                break;
            }
            total += n as u64;
        }

        // Much more than the buffer, which this test must show.
        assert!(total > 40_000_000, "{total} bytes");
        assert!(
            stream.buffer.capacity() < 4 * ROW_CHUNK,
            "the buffer grew with the table: {} bytes",
            stream.buffer.capacity()
        );
    }

    #[test]
    fn it_hands_back_what_came_in_and_counts_it() {
        let mut reader = reader_of(b"{\x01\x02a=\x02\x02};");
        let mut out = Vec::new();
        reader.read_to_end(&mut out).expect("reads");

        assert_eq!(out, b"{\x01\x02a=\x02\x02};");
        assert_eq!(reader.bytes_read(), out.len() as u64);
    }

    #[test]
    fn the_count_follows_the_reading_rather_than_the_response() {
        // A caller that stops early read only those bytes. The count is not
        // the size of the table. That statement is the difference between a
        // progress number and an incorrect number.
        let mut reader = reader_of(&[b'x'; 100]);
        let mut first = [0_u8; 10];
        reader.read_exact(&mut first).expect("reads");

        assert_eq!(reader.bytes_read(), 10);
    }

    #[test]
    fn a_table_past_the_buffered_paths_cap_streams_whole() {
        // Two times the default limit of `read_to_vec`. A limit on this path
        // shows as a short table and not as an error, which is the worst
        // method to find a limit.
        let big = vec![b'y'; 20 * 1024 * 1024];
        let mut reader = reader_of(&big);

        let mut out = Vec::new();
        reader.read_to_end(&mut out).expect("reads");
        assert_eq!(out.len(), big.len());
    }
}
