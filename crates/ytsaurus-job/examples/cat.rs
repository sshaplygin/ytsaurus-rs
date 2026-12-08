//! `cat` — an identity map.
//!
//! It copies each input row to an output table and does not decode the row.
//! Thus the output table must be the same as the input, byte for byte. As a
//! result, it is the most accurate end-to-end check that is available. Each
//! difference is a defect in the protocol code, and not in the logic of the
//! job.
//!
//! The input table index of a row sets its output table. Thus, with more than
//! one input table and output table, it also does a test of table switches.
//! `--tables N` declares N output tables. Rows from input table `i` go to
//! output table `min(i, N-1)`.
//!
//! ```sh
//! scripts/build-worker.sh cat
//! yt map './cat' --src //tmp/in --dst //tmp/out \
//!     --format '<format=binary>yson' \
//!     --spec '{job_io={control_attributes={enable_table_index=%true}}}'
//! ```

use ytsaurus_job::{Event, JobReader, JobWriter};

fn main() {
    let tables = output_table_count();

    ytsaurus_job::run(move || {
        let mut reader = JobReader::from_stdin();
        let mut writer = JobWriter::descriptors(tables)?;

        while let Some(event) = reader.next_event()? {
            let Event::Row(row) = event else {
                // A key switch has no data, thus an identity map discards it.
                continue;
            };

            // The input table sets the output table. The index has a maximum
            // of `tables - 1`. Thus a job with fewer output tables than input
            // tables continues and does not fail.
            let table = usize::try_from(row.table_index.max(0))
                .unwrap_or(0)
                .min(tables - 1);

            // `raw()` sends the initial bytes. A decode and a subsequent
            // encode change the sequence of the map keys, and then the bytes
            // are not the same.
            writer.write_raw(table, row.raw())?;
        }

        writer.finish()
    })
}

/// Reads `--tables N` from the command line. The default is one table.
fn output_table_count() -> usize {
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--tables" {
            return args
                .next()
                .and_then(|n| n.parse().ok())
                .filter(|n| *n > 0)
                .unwrap_or(1);
        }
    }
    1
}
