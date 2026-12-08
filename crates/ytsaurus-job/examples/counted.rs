//! `counted` — an identity map that tells what it read.
//!
//! The cluster measures only what is external to the work of a job: CPU,
//! memory, input rows and output rows. It gets no data about the work. This job
//! counts the rows that it read and the rows that it rejected. It sends the
//! two numbers as custom statistics, and the operation aggregates them from
//! all its jobs.
//!
//! A row is "rejected" if it has no `key` column. The job discards a rejected
//! row and does not fail. In this condition a statistic is most useful,
//! because nothing else tells you that the job discarded rows.
//!
//! ```sh
//! scripts/build-worker.sh counted
//! cargo run -p ytsaurus-client --example statistics
//! ```

use ytsaurus_job::{Event, JobReader, JobStatistics, JobWriter};

fn main() {
    ytsaurus_job::run(|| {
        let mut reader = JobReader::from_stdin();
        let mut writer = JobWriter::descriptors(1)?;
        let mut stats = JobStatistics::new();

        while let Some(event) = reader.next_event()? {
            let Event::Row(row) = event else { continue };
            let raw = row.raw();

            stats.add("rows/read", 1)?;
            stats.add("bytes/read", raw.len() as i64)?;

            if !has_key(raw) {
                stats.add("rows/rejected", 1)?;
                continue;
            }

            writer.write_raw(0, raw)?;
        }

        // The two calls are explicit. If the job does not flush buffered
        // output, rows are missing. If the job does not send statistics, the
        // job tells nothing.
        writer.finish()?;
        stats.finish()
    })
}

/// Tells if the row has a `key` column, and does not decode the row.
///
/// The check is on bytes by design: it runs for each row, and the function of
/// the job is to count at a small cost.
fn has_key(raw: &[u8]) -> bool {
    // A row is a binary YSON map: `{` name `=` value `;` … `}`. A name is a
    // string, `\x01<zigzag length>bytes`, thus `\x01\x06` comes before a name
    // of three bytes. A string value has the same encoding. The position
    // shows which of the two it is: a name comes after `{` or `;`, and `=`
    // comes after the name. A search for the bytes alone counts `{name="key"}`
    // as a row with the column. Then the statistic that is the function of
    // this job is too small by the number of rows that contain that word.
    raw.windows(7)
        .any(|w| matches!(w[0], b'{' | b';') && &w[1..6] == b"\x01\x06key" && w[6] == b'=')
}

#[cfg(test)]
mod tests {
    use super::*;
    use ytsaurus_yson::{YsonFormat, to_vec};

    #[derive(serde::Serialize)]
    struct WithKey<'a> {
        key: &'a str,
        count: i64,
    }

    #[derive(serde::Serialize)]
    struct WithoutKey {
        count: i64,
    }

    #[test]
    fn a_row_with_a_key_is_recognised() {
        let row = to_vec(&WithKey { key: "a", count: 1 }, YsonFormat::Binary).unwrap();
        assert!(has_key(&row));
    }

    #[test]
    fn a_row_without_one_is_not() {
        let row = to_vec(&WithoutKey { count: 1 }, YsonFormat::Binary).unwrap();
        assert!(!has_key(&row));
    }

    #[test]
    fn a_column_merely_ending_in_key_does_not_count() {
        #[derive(serde::Serialize)]
        struct Other<'a> {
            monkey: &'a str,
        }

        let row = to_vec(&Other { monkey: "x" }, YsonFormat::Binary).unwrap();
        assert!(
            !has_key(&row),
            "the length prefix is what separates `key` from `monkey`"
        );
    }

    #[test]
    fn a_row_whose_value_is_the_word_key_does_not_count() {
        #[derive(serde::Serialize)]
        struct Named<'a> {
            name: &'a str,
            count: i64,
        }

        // The encoding of the value in `name="key"` is the same as the
        // encoding of the column name `key`. Only the position shows which of
        // the two it is.
        let row = to_vec(
            &Named {
                name: "key",
                count: 1,
            },
            YsonFormat::Binary,
        )
        .unwrap();
        assert!(
            !has_key(&row),
            "a value that reads `key` is not a `key` column"
        );
    }

    #[test]
    fn the_scan_matches_what_the_reader_hands_over() {
        // `has_key` looks for `{` and `;`. That is correct only if the raw
        // bytes of a row are the full map and not only its contents. They are
        // the full map. But that is the contract of the reader, and not of
        // this job. Thus this test asserts it through the reader that the job
        // uses.
        let mut fragment = Vec::new();
        for row in [
            to_vec(&WithKey { key: "a", count: 1 }, YsonFormat::Binary).unwrap(),
            to_vec(&WithoutKey { count: 1 }, YsonFormat::Binary).unwrap(),
        ] {
            fragment.extend_from_slice(&row);
            fragment.push(b';');
        }

        let mut reader = JobReader::binary(std::io::Cursor::new(fragment));
        let mut seen = Vec::new();
        while let Some(event) = reader.next_event().expect("reads") {
            if let Event::Row(row) = event {
                seen.push(has_key(row.raw()));
            }
        }

        assert_eq!(seen, vec![true, false]);
    }

    #[test]
    fn the_key_column_is_found_wherever_it_sits() {
        // The column is not always first. serde writes fields in the sequence
        // of the declaration. A `key` that is second in a row comes after a
        // `;`, and not after the first `{`.
        #[derive(serde::Serialize)]
        struct CountFirst<'a> {
            count: i64,
            key: &'a str,
        }

        let row = to_vec(&CountFirst { count: 1, key: "a" }, YsonFormat::Binary).unwrap();
        assert!(has_key(&row));
    }
}
