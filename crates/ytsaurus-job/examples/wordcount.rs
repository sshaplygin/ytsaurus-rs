//! `wordcount` — the standard MapReduce job, with a map phase and a reduce
//! phase.
//!
//! One binary has two modes, thus there is only one file to upload:
//!
//! ```sh
//! scripts/build-worker.sh wordcount
//!
//! yt map-reduce \
//!     --mapper './wordcount map' --reducer './wordcount reduce' \
//!     --reduce-by word \
//!     --src //tmp/lines --dst //tmp/counts \
//!     --format '<format=binary>yson' \
//!     --map-local-file target/x86_64-unknown-linux-musl/release-worker/wordcount \
//!     --reduce-local-file target/x86_64-unknown-linux-musl/release-worker/wordcount \
//!     --spec '{reduce_job_io={control_attributes={enable_key_switch=%true}}}'
//! ```
//!
//! `enable_key_switch` is necessary for the reduce phase.
//! [`JobReader::groups`](ytsaurus_job::JobReader::groups) divides the input at
//! each key switch. Without `enable_key_switch`, all the input comes as one
//! group and the job adds the counts of all words together.
//!
//! The job reads the `text` column as bytes and not as a `String`. A YTsaurus
//! string column can contain all bytes. With `String`, one row with bytes
//! that are not UTF-8 fails the full job.
//!
//! ## `map` and `map-combine`
//!
//! There are two mappers, and the difference between them is more important
//! than the code. `map` adds the counts in one row. `map-combine` adds the
//! counts in the full job, and that is a combiner.
//!
//! `cargo run --release -p ytsaurus-client --example format_compare` runs the
//! two mappers against the same calculation in YQL. The measured results and
//! their conditions are in `docs/format-comparison.md`, *The `wordcount` task*.
//!
//! The signature of `map` shows why `map` does not combine. Its keys are
//! `&[u8]` borrowed from the buffer of the reader, and a borrow cannot live
//! longer than the row that it points into. That is the zero-copy design in
//! correct operation. It is also why a mapper cannot add counts across rows
//! unless it owns its keys. `map-combine` allocates one time for each
//! different word, and not one time for each occurrence. It also puts a limit
//! on the map, thus an input with high cardinality cannot use all the memory
//! of the job.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use ytsaurus_job::{Event, JobError, JobReader, JobWriter};

/// A row of the input table.
#[derive(Deserialize)]
struct Line<'a> {
    /// Free text. It is bytes and not a `String` (refer to the module
    /// documentation).
    #[serde(with = "serde_bytes", borrow)]
    text: &'a [u8],
}

/// The row that the mapper writes and the reducer reads.
#[derive(Serialize, Deserialize)]
struct WordCount<'a> {
    #[serde(with = "serde_bytes", borrow)]
    word: &'a [u8],
    count: i64,
}

/// The output of the reducer. It is owned, because the reducer makes it after
/// the input row is not available.
#[derive(Serialize)]
struct Total {
    #[serde(with = "serde_bytes")]
    word: Vec<u8>,
    count: i64,
}

fn main() {
    let mode = std::env::args().nth(1).unwrap_or_default();

    match mode.as_str() {
        "map" => ytsaurus_job::run(map),
        "map-combine" => ytsaurus_job::run(map_combine),
        "reduce" => ytsaurus_job::run(reduce),
        other => {
            eprintln!("usage: wordcount <map|map-combine|reduce>   (got {other:?})");
            std::process::exit(2);
        }
    }
}

/// Divides each line into words and writes `{word=...; count=1}`.
///
/// The mapper adds the counts for each row. For short lines the effect is
/// almost zero, because a word does not frequently occur two times in one
/// line. The measured decrease is in `docs/format-comparison.md`, *The
/// `wordcount` task*. That is the cause for [`map_combine`].
fn map() -> Result<(), JobError> {
    let mut reader = JobReader::from_stdin();
    let mut writer = JobWriter::descriptors(1)?;

    while let Some(event) = reader.next_event()? {
        let Event::Row(row) = event else { continue };
        let line: Line = row.parse()?;

        // The map is in the loop by design. Its keys borrow from `row`, which
        // borrows the buffer of the reader. If the map is before the loop, the
        // reader stays borrowed across iterations and the code does not
        // compile. That is the zero-copy design in correct operation: a borrow
        // cannot live longer than the row that it points into.
        let mut counts: HashMap<&[u8], i64> = HashMap::new();
        for word in split_words(line.text) {
            *counts.entry(word).or_insert(0) += 1;
        }

        for (word, count) in &counts {
            writer.write(
                0,
                &WordCount {
                    word,
                    count: *count,
                },
            )?;
        }
    }

    writer.finish()
}

/// The number of different words that one job keeps before it flushes.
///
/// A combiner must have a limit, because the number of different keys is a
/// property of the data and not of the job. Without a limit, an input of
/// unique words increases this map until the cluster stops the job because it
/// used more than its memory limit. An early flush has one cost only: a key
/// with a partial sum, which the reducer adds again. For that cause, it is
/// safe to interrupt a combiner.
const COMBINE_LIMIT: usize = 1 << 20;

/// Divides each line into words and adds them in the full job.
///
/// The difference from [`map`] is one `HashMap` that lives longer than the
/// row, and thus owns its keys. The shuffle has one row for each different
/// word for each map job. It has more if a job gets to [`COMBINE_LIMIT`] and
/// flushes early. The measured numbers are in `docs/format-comparison.md`,
/// *The `wordcount` task*.
///
/// The corpus of `format_compare` is the best case for a combiner. Its
/// vocabulary is so small that each job gets each word, and the vocabulary
/// does not increase with the input. On an actual corpus, new words continue
/// to come. There the decrease is smaller and the flush in this function
/// becomes important.
fn map_combine() -> Result<(), JobError> {
    let mut reader = JobReader::from_stdin();
    let mut writer = JobWriter::descriptors(1)?;
    let mut counts: HashMap<Vec<u8>, i64> = HashMap::new();

    while let Some(event) = reader.next_event()? {
        let Event::Row(row) = event else { continue };
        let line: Line = row.parse()?;

        for word in split_words(line.text) {
            // A lookup with the borrowed key. The code allocates only when
            // the word is new: one allocation for each different word, and not
            // for each occurrence.
            match counts.get_mut(word) {
                Some(count) => *count += 1,
                None => {
                    counts.insert(word.to_vec(), 1);
                }
            }
        }

        if counts.len() >= COMBINE_LIMIT {
            flush(&mut writer, &mut counts)?;
        }
    }

    flush(&mut writer, &mut counts)?;
    writer.finish()
}

/// Writes the current sums and makes the map empty.
fn flush(writer: &mut JobWriter, counts: &mut HashMap<Vec<u8>, i64>) -> Result<(), JobError> {
    for (word, count) in counts.drain() {
        writer.write(0, &WordCount { word: &word, count })?;
    }
    Ok(())
}

/// Adds the counts in each `reduce_by` group.
fn reduce() -> Result<(), JobError> {
    let mut reader = JobReader::from_stdin();
    let mut writer = JobWriter::descriptors(1)?;

    let mut groups = reader.groups();
    while let Some(mut group) = groups.next_group()? {
        let mut word: Option<Vec<u8>> = None;
        let mut total: i64 = 0;

        while let Some(row) = group.next_row()? {
            let entry: WordCount = row.parse()?;
            if word.is_none() {
                // All rows in a group have the same reduce key, thus the first
                // row gives the word.
                word = Some(entry.word.to_vec());
            }
            total += entry.count;
        }

        // A group always has a minimum of one row. `None` here is an empty
        // group, and it is better to ignore it than to write a row with no
        // word.
        if let Some(word) = word {
            writer.write(0, &Total { word, count: total })?;
        }
    }

    writer.finish()
}

/// Divides at each byte that is not an ASCII letter, digit or apostrophe.
///
/// It operates on bytes by design: the input is not necessarily UTF-8, and
/// `str::split_whitespace` must have a lossy conversion first.
fn split_words(text: &[u8]) -> impl Iterator<Item = &[u8]> {
    text.split(|b| !(b.is_ascii_alphanumeric() || *b == b'\''))
        .filter(|w| !w.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_on_punctuation_and_whitespace() {
        let words: Vec<&[u8]> = split_words(b"the quick, brown  fox!").collect();
        assert_eq!(
            words,
            vec![
                b"the".as_slice(),
                b"quick".as_slice(),
                b"brown".as_slice(),
                b"fox".as_slice()
            ]
        );
    }

    #[test]
    fn keeps_apostrophes_and_digits() {
        let words: Vec<&[u8]> = split_words(b"it's 42 o'clock").collect();
        assert_eq!(
            words,
            vec![b"it's".as_slice(), b"42".as_slice(), b"o'clock".as_slice()]
        );
    }

    #[test]
    fn handles_empty_and_non_utf8_input() {
        assert_eq!(split_words(b"").count(), 0);
        assert_eq!(split_words(b"   ,,, ").count(), 0);

        // The function must not discard bytes that are not UTF-8, and must
        // not panic.
        let words: Vec<&[u8]> = split_words(&[b'a', 0xFF, b'b']).collect();
        assert_eq!(words, vec![b"a".as_slice(), b"b".as_slice()]);
    }
}
