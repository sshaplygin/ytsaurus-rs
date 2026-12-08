//! Shows that the reader does a streaming read and does not keep the input.
//!
//! The input of a job is frequently much larger than its memory limit. Thus
//! the reader must hold a bounded quantity for all quantities of data. This
//! test sends 2 GB through the reader and makes sure that the peak resident
//! set of the process stays small.
//!
//! The test makes the input during the run, thus no 2 GB fixture on disk is
//! necessary.

mod common;

use std::io::{self, Read};

use ytsaurus_job::{Event, JobReader};

/// The total number of bytes to send through the reader.
const TOTAL_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// The limit on the peak RSS of the process, which must be less than 256 MiB.
/// The steady state of the reader is one 1 MiB buffer, thus a value near this
/// limit shows that the reader accumulates input.
const RSS_LIMIT_BYTES: u64 = 256 * 1024 * 1024;

/// The permitted increase of the process while it reads the full 2 GB.
///
/// The steady state of the reader is one 1 MiB buffer. Thus an increase of
/// more than a small number of multiples of 1 MiB shows that the reader keeps
/// input. This limit finds a leak that [`RSS_LIMIT_BYTES`] alone does not
/// find.
const RSS_GROWTH_LIMIT_BYTES: u64 = 32 * 1024 * 1024;

/// Makes a list fragment of `{key=...;value=...}` rows, and holds a maximum of
/// one row in memory.
struct SyntheticInput {
    produced: u64,
    target: u64,
    record: Vec<u8>,
    offset: usize,
    counter: u64,
}

impl SyntheticInput {
    fn new(target: u64) -> Self {
        Self {
            produced: 0,
            target,
            record: Vec::new(),
            offset: 0,
            counter: 0,
        }
    }

    fn refill(&mut self) {
        use common::{bin_i64, bin_string};

        self.record.clear();
        self.record.push(b'{');
        bin_string(b"key", &mut self.record);
        self.record.push(b'=');
        bin_string(
            format!("user_{:012}", self.counter).as_bytes(),
            &mut self.record,
        );
        self.record.push(b';');
        bin_string(b"value", &mut self.record);
        self.record.push(b'=');
        bin_i64(self.counter as i64, &mut self.record);
        self.record.push(b';');
        bin_string(b"payload", &mut self.record);
        self.record.push(b'=');
        bin_string(&[b'x'; 200], &mut self.record);
        self.record.push(b'}');
        self.record.push(b';');

        self.offset = 0;
        self.counter += 1;
    }
}

impl Read for SyntheticInput {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.produced >= self.target {
            return Ok(0);
        }
        if self.offset >= self.record.len() {
            self.refill();
        }

        let n = (self.record.len() - self.offset).min(buf.len());
        buf[..n].copy_from_slice(&self.record[self.offset..self.offset + n]);
        self.offset += n;
        self.produced += n as u64;
        Ok(n)
    }
}

/// The peak resident set size of this process, in bytes.
///
/// `getrusage(RUSAGE_SELF).ru_maxrss` is a high-water mark, thus it also
/// records a short peak. Linux gives kilobytes, and macOS gives bytes.
#[cfg(unix)]
fn peak_rss_bytes() -> Option<u64> {
    #[repr(C)]
    #[derive(Default)]
    struct Timeval {
        tv_sec: i64,
        tv_usec: i64,
    }

    #[repr(C)]
    #[derive(Default)]
    struct Rusage {
        ru_utime: Timeval,
        ru_stime: Timeval,
        ru_maxrss: i64,
        ru_ixrss: i64,
        ru_idrss: i64,
        ru_isrss: i64,
        ru_minflt: i64,
        ru_majflt: i64,
        ru_nswap: i64,
        ru_inblock: i64,
        ru_oublock: i64,
        ru_msgsnd: i64,
        ru_msgrcv: i64,
        ru_nsignals: i64,
        ru_nvcsw: i64,
        ru_nivcsw: i64,
    }

    unsafe extern "C" {
        fn getrusage(who: i32, usage: *mut Rusage) -> i32;
    }

    let mut usage = Rusage::default();
    // SAFETY: `getrusage` fills the struct that the caller supplies. The
    // layout in this function agrees with the platform definition for the
    // fields that we read.
    let rc = unsafe {
        getrusage(0 /* RUSAGE_SELF */, &raw mut usage)
    };
    if rc != 0 {
        return None;
    }

    let raw = u64::try_from(usage.ru_maxrss).ok()?;
    Some(if cfg!(target_os = "linux") {
        raw * 1024
    } else {
        raw
    })
}

#[cfg(not(unix))]
fn peak_rss_bytes() -> Option<u64> {
    None
}

/// The primary requirement: 2 GB of input, with bounded memory during the full
/// run.
///
/// It has `#[ignore]`, thus it is not in the default run, and `--all-targets`
/// also does not run it. As a result, CI has a dedicated step for it: the
/// "2 GB streaming memory test" step in `.github/workflows/ci.yml`. Without
/// that step, nothing makes sure that the reader does a streaming read.
///
/// The command for a local run:
///
/// ```sh
/// cargo test -p ytsaurus-job --test memory_tests -- --ignored --nocapture
/// ```
#[test]
#[ignore = "moves 2 GB; run explicitly"]
fn two_gigabytes_of_input_stay_within_the_memory_budget() {
    let before = peak_rss_bytes();

    let mut reader = JobReader::binary(SyntheticInput::new(TOTAL_BYTES));

    let mut rows: u64 = 0;
    let mut bytes: u64 = 0;
    while let Some(event) = reader.next_event().expect("stream reads cleanly") {
        if let Event::Row(row) = event {
            rows += 1;
            // Read the row so that the compiler cannot remove the work. This
            // also does a test of the borrowed-decode path that an actual job
            // uses.
            bytes += row.raw().len() as u64;
        }
    }

    let after = peak_rss_bytes();

    assert!(rows > 0, "no rows were read");
    assert!(
        bytes > TOTAL_BYTES / 2,
        "expected to see most of the input, saw {bytes} bytes across {rows} rows"
    );

    println!("read {rows} rows / {bytes} bytes");

    match (before, after) {
        (Some(before), Some(after)) => {
            let growth = after.saturating_sub(before);
            println!(
                "peak RSS: {:.1} MiB -> {:.1} MiB (grew {:.1} MiB)",
                before as f64 / 1048576.0,
                after as f64 / 1048576.0,
                growth as f64 / 1048576.0,
            );

            // The footprint of the test binary is the largest part of the
            // absolute value, and it changes with the platform. It is
            // approximately 47 MiB on Linux and approximately 2 MiB on macOS.
            // Thus the budget alone is a loose check.
            assert!(
                after < RSS_LIMIT_BYTES,
                "peak RSS {after} bytes reached or exceeded the {RSS_LIMIT_BYTES} byte budget; \
                 the reader is accumulating input instead of streaming it"
            );

            // The actual invariant: the process must not become larger while
            // it reads 2 GB. This check is much more accurate than the budget
            // check before it, which does not find a 100 MB leak.
            assert!(
                growth < RSS_GROWTH_LIMIT_BYTES,
                "peak RSS grew by {growth} bytes while streaming {TOTAL_BYTES} bytes; \
                 the reader should hold a bounded buffer regardless of input size"
            );
        }
        _ => println!("peak RSS unavailable on this platform; skipped the memory assertion"),
    }
}

/// A fast version of the same test. With it, the default test run also
/// examines the streaming read.
#[test]
fn a_hundred_megabytes_stay_within_the_memory_budget() {
    const HUNDRED_MB: u64 = 100 * 1024 * 1024;

    let mut reader = JobReader::binary(SyntheticInput::new(HUNDRED_MB));

    let mut rows = 0u64;
    while let Some(event) = reader.next_event().expect("stream reads cleanly") {
        if matches!(event, Event::Row(_)) {
            rows += 1;
        }
    }

    assert!(rows > 100_000, "expected many rows, got {rows}");

    if let Some(peak) = peak_rss_bytes() {
        assert!(
            peak < RSS_LIMIT_BYTES,
            "peak RSS {peak} bytes reached or exceeded the budget after only 100 MB of input"
        );
    }
}
