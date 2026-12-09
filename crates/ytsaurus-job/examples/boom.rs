//! `boom` — a worker that fails by design.
//!
//! It is for the failure path. A failed operation must give the user the text
//! that the job printed, and not only the word `failed`. To let a test examine
//! that text, the worker first prints an ordinary line. Thus the stderr that
//! the launcher gives has more than the panic. The panic message has a marker
//! string that a test can find.
//!
//! ```sh
//! scripts/build-worker.sh boom
//! cargo run -p ytsaurus-client --example diagnose
//! ```

use ytsaurus_job::{Event, JobReader, JobWriter};

/// The text that the panic prints. A test asserts that the stderr has this
/// string with no change. Thus the test examines the stderr of this job, and
/// not a different diagnostic that also tells about a failure.
const MARKER: &str = "boom: this job fails on purpose";

fn main() {
    ytsaurus_job::run(|| {
        let mut reader = JobReader::from_stdin();
        let mut writer = JobWriter::descriptors(1)?;

        eprintln!("boom: started, reading input");

        let mut rows = 0_u64;
        while let Some(event) = reader.next_event()? {
            let Event::Row(row) = event else { continue };

            // The job fails on a row, and not before it reads input. A job
            // that stops at startup does a test of the exec path. This job
            // does a test of the path that an actual defect uses.
            rows += 1;
            if rows == 1 {
                panic!("{MARKER} (row {rows}, {} bytes)", row.raw().len());
            }
        }

        writer.finish()
    })
}
