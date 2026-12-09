//! This crate lets you write [YTsaurus](https://ytsaurus.tech) MapReduce jobs
//! in Rust.
//!
//! A YTsaurus job is a usual executable file. The cluster starts the job one
//! time for each chunk of input. The cluster sends rows to the job on file
//! descriptor 0. File descriptors 1, 4, 7… give the output tables to the
//! cluster.
//!
//! The wire format is [YSON](https://ytsaurus.tech/docs/en/user-guide/storage/yson),
//! usually binary YSON. This crate does the work of that protocol. As a
//! result, you can write a job as a loop through the rows.
//!
//! # A complete mapper
//!
//! ```no_run
//! use serde::{Deserialize, Serialize};
//! use ytsaurus_job::{Event, JobReader, JobWriter};
//!
//! #[derive(Deserialize)]
//! struct Input<'a> {
//!     #[serde(borrow)]
//!     url: &'a str,
//!     size: i64,
//! }
//!
//! #[derive(Serialize)]
//! struct Output<'a> {
//!     host: &'a str,
//!     size: i64,
//! }
//!
//! fn main() {
//!     ytsaurus_job::run(|| {
//!         let mut reader = JobReader::from_stdin();
//!         let mut writer = JobWriter::descriptors(1)?;
//!
//!         while let Some(event) = reader.next_event()? {
//!             let Event::Row(row) = event else { continue };
//!             let input: Input = row.parse()?;
//!             let host = input.url.split('/').next().unwrap_or("");
//!             writer.write(0, &Output { host, size: input.size })?;
//!         }
//!
//!         writer.finish()
//!     })
//! }
//! ```
//!
//! `scripts/build-worker.sh` builds the job for the cluster, and the `yt` CLI
//! starts it (refer to `docs/writing-a-job.md`).
//!
//! # Memory
//!
//! The input stream is usually much larger than the memory limit of the job.
//! [`JobReader`] does not keep the input stream in memory. It has one buffer
//! (1 MiB by default) and gives rows that borrow from that buffer. A copy of
//! a row occurs only if you decode the row into an owned type.
//!
//! # Control records
//!
//! When the operation enables control records, YTsaurus interleaves them with
//! the data: `<table_index=N>#`, `<row_index=N>#`, `<range_index=N>#` and
//! `<key_switch=%true>#`. [`JobReader`] reads the first three and shows their
//! values on each [`Row`]. `key_switch` becomes [`Event::KeySwitch`], or
//! [`JobReader::groups`] changes it into one iterator for each key.

#![warn(missing_docs)]

/// Errors that a job can fail with.
pub mod error;
#[cfg(doctest)]
mod non_exhaustive_variants;
/// The reader of the input stream.
pub mod reader;
/// The reader of Skiff input streams.
pub mod skiff;
/// The writer of Skiff output streams.
pub mod skiff_writer;
/// Custom job statistics.
pub mod statistics;
/// The reader and the writer of a worker, with one shared format.
pub mod worker;
/// The writer of output tables.
pub mod writer;

pub use crate::error::{JobError, Result};
pub use crate::reader::{Event, Group, GroupKey, Groups, JobReader, Row};
pub use crate::skiff::{SkiffJobReader, SkiffRow};
pub use crate::skiff_writer::SkiffJobWriter;
pub use crate::statistics::JobStatistics;
pub use crate::worker::{WorkerEvent, WorkerReader, WorkerRow, WorkerWriter};
pub use crate::writer::{JobWriter, TableId, table_descriptor};
pub use ytsaurus_format::DataFormat;

pub use ytsaurus_yson as yson;

/// Installs a panic hook that reports a panic in a form that a person can use.
///
/// The operation UI shows the stderr of a job, and thus a failed job gives its
/// cause there. The default hook prints the message and the location. This
/// hook adds a label, which shows in the UI that the job is the cause and the
/// infrastructure is not. The hook also tells the reader that
/// `RUST_BACKTRACE` is necessary for a backtrace. On a cluster, you cannot
/// set that variable after the panic.
///
/// [`run`] calls this function for you.
pub fn install_panic_hook() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        eprintln!("─────────────────────────────────────────────");
        eprintln!("ytsaurus-job: the job panicked and will fail.");
        if std::env::var_os("RUST_BACKTRACE").is_none() {
            eprintln!("Set RUST_BACKTRACE=1 in the operation spec's environment for a backtrace.");
        }
        eprintln!("─────────────────────────────────────────────");
        default_hook(info);
    }));
}

/// Runs the body of a job and reports its errors in the form that YTsaurus
/// uses.
///
/// `run` installs [`install_panic_hook`] and runs `job`. On an error, `run`
/// prints the `Display` text of the error to stderr and exits with a non-zero
/// status.
/// YTsaurus uses the exit code to find if a job failed, and shows stderr in
/// the operation UI. As a result, the UI shows the cause of a failed job,
/// and not only "exit code 1".
///
/// `job` must call [`JobWriter::finish`]. Buffered output that the writer does
/// not flush does not go to the output table.
pub fn run<F, E>(job: F) -> !
where
    F: FnOnce() -> std::result::Result<(), E>,
    E: std::fmt::Display,
{
    install_panic_hook();

    match job() {
        Ok(()) => std::process::exit(0),
        Err(e) => {
            eprintln!("ytsaurus-job: the job failed: {e}");
            std::process::exit(1);
        }
    }
}

/// The variable that YTsaurus sets in the environment of each job.
///
/// Observed on a cluster: a job printed its environment, and this variable
/// was there. `mapreduce.InsideJob` of the Go SDK reads the same variable.
const JOB_ID_ENV: &str = "YT_JOB_ID";

/// Returns `true` if this process is a job on a cluster.
///
/// This function lets one binary be the launcher and also the job. The cluster
/// starts the same executable file with `YT_JOB_ID` set, and thus the program
/// can find which role it has.
///
/// ```no_run
/// fn main() {
///     // Inside a job this never returns.
///     ytsaurus_job::run_if_inside_job(my_mapper);
///
///     // Only reached on your machine: upload this binary and start the
///     // operation that will run it.
/// }
/// # fn my_mapper() -> ytsaurus_job::Result<()> { Ok(()) }
/// ```
#[must_use]
pub fn is_inside_job() -> bool {
    inside_job(std::env::var_os(JOB_ID_ENV))
}

/// The ID of the job, when this process is a job.
///
/// We recommend that you put the ID in a log line. The ID connects a message
/// on stderr to a job in the operation UI.
#[must_use]
pub fn job_id() -> Option<String> {
    std::env::var(JOB_ID_ENV).ok().filter(|id| !id.is_empty())
}

/// The job cookie: the number of this job in its task. The first job has zero.
///
/// A job of a map operation does not usually use the job cookie, because its
/// part of the work comes on file descriptor 0. A job of a vanilla operation
/// has no input, and thus the job cookie tells it which part of the work is
/// its own:
///
/// ```no_run
/// let shard = ytsaurus_job::job_cookie().unwrap_or(0);
/// // ... process the shard'th slice of whatever this operation is doing
/// ```
///
/// The job cookie stays the same when a job starts again: a job that fails
/// and gets a retry has the same job cookie. Thus you can use the job cookie
/// as a shard number.
#[must_use]
pub fn job_cookie() -> Option<u64> {
    std::env::var("YT_JOB_COOKIE").ok()?.parse().ok()
}

/// Runs `job` if this process is a job, and returns if it is not.
///
/// In a job, this function does the same as [`run`] and does not return. The
/// process exits with the status of the job. The full pattern for one binary:
///
/// ```no_run
/// use ytsaurus_job::{Event, JobReader, JobWriter};
///
/// fn main() {
///     ytsaurus_job::run_if_inside_job(mapper);
///     launch();   // only your machine gets here
/// }
///
/// fn mapper() -> ytsaurus_job::Result<()> {
///     let mut reader = JobReader::from_stdin();
///     let mut writer = JobWriter::descriptors(1)?;
///     while let Some(event) = reader.next_event()? {
///         let Event::Row(row) = event else { continue };
///         writer.write_raw(0, row.raw())?;
///     }
///     writer.finish()
/// }
/// # fn launch() {}
/// ```
pub fn run_if_inside_job<F, E>(job: F)
where
    F: FnOnce() -> std::result::Result<(), E>,
    E: std::fmt::Display,
{
    if is_inside_job() {
        run(job);
    }
}

/// The decision, as a function of its own. A test can call it and not change
/// the environment of the process. That environment is global, and in edition
/// 2024 a write to it is unsafe.
fn inside_job(job_id: Option<std::ffi::OsString>) -> bool {
    job_id.is_some_and(|id| !id.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_job_id_means_we_are_inside_a_job() {
        assert!(inside_job(Some("55aff293-7ef14284-3fe0384-3e07".into())));
    }

    #[test]
    fn no_job_id_means_we_are_not() {
        assert!(!inside_job(None));
    }

    #[test]
    fn an_empty_job_id_does_not_count() {
        // `YT_JOB_ID=` in a shell is not a job. If an empty ID is a job, the
        // job body starts on the machine of a developer. The job body then
        // reads the terminal of that developer as an input stream.
        assert!(!inside_job(Some(std::ffi::OsString::new())));
    }
}
