//! End-to-end test of the statistics of the `counted` worker, without the
//! cluster.
//!
//! This test runs the actual compiled worker with the descriptor layout that
//! YTsaurus gives a job. Input is on fd 0, output table 0 on fd 1, and
//! statistics on fd 5. The test examines the data on each descriptor. The
//! statistics channel is the important part. It is an actual descriptor into
//! which the job writes YSON, and no other test finds a change of the format.
//!
//! The test sets `YT_JOB_ID` because the writer does not use descriptor 5 if
//! it is not in a job. In a launcher, fd 5 is possibly an open socket and
//! possibly nothing.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde::Serialize;
use ytsaurus_yson::{YsonFormat, to_vec};

mod common;

/// A temporary directory. `Drop` deletes it.
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "ytsaurus-rs-counted-{}-{tag}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Serialize)]
struct Kept<'a> {
    key: &'a str,
    count: i64,
}

#[derive(Serialize)]
struct Rejected {
    count: i64,
}

/// Three rows with a `key`, and two rows without a `key`.
fn input() -> Vec<u8> {
    let mut out = Vec::new();
    for (i, key) in ["a", "b", "c"].iter().enumerate() {
        out.extend_from_slice(
            &to_vec(
                &Kept {
                    key,
                    count: i as i64,
                },
                YsonFormat::Binary,
            )
            .unwrap(),
        );
        out.push(b';');
    }
    for count in [7, 8] {
        out.extend_from_slice(&to_vec(&Rejected { count }, YsonFormat::Binary).unwrap());
        out.push(b';');
    }
    out
}

/// Runs the worker as the cluster does, with descriptor 5.
fn run(dir: &TempDir, input_path: &Path) -> (Vec<u8>, String) {
    let output = dir.join("table0.bin");
    let statistics = dir.join("statistics.yson");

    let script = format!(
        "{:?} <{:?} 1>{:?} 5>{:?}",
        common::example("counted").display(),
        input_path.display().to_string(),
        output.display().to_string(),
        statistics.display().to_string(),
    );

    let result = Command::new("bash")
        .arg("-c")
        .arg(&script)
        // The worker writes statistics only when it finds that it is a job.
        .env("YT_JOB_ID", "0-0-0-1")
        .output()
        .unwrap_or_else(|e| panic!("failed to run: {script}\n{e}"));

    assert!(
        result.status.success(),
        "worker failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );

    (
        std::fs::read(&output).expect("read output table"),
        std::fs::read_to_string(&statistics).expect("read statistics"),
    )
}

/// Counts the records in a binary YSON list fragment.
///
/// It uses `scan_value` and does not count `;` bytes. A `;` in an encoded
/// value is data, and a count of those bytes gives an incorrect number.
fn count_rows(mut data: &[u8]) -> usize {
    use ytsaurus_yson::{Scan, scan::scan_value};

    let mut rows = 0;
    loop {
        while data.first() == Some(&b';') {
            data = &data[1..];
        }
        if data.is_empty() {
            return rows;
        }
        match scan_value(data, YsonFormat::Binary) {
            Ok(Scan::Complete { len }) => {
                rows += 1;
                data = &data[len..];
            }
            other => panic!("the output table is not a complete list fragment: {other:?}"),
        }
    }
}

#[test]
fn statistics_reach_descriptor_five() {
    let dir = TempDir::new("stats");
    let input_path = dir.join("input.bin");
    std::fs::write(&input_path, input()).expect("write input");

    let (table, statistics) = run(&dir, &input_path);

    // A YSON list fragment with one map, which is the format that the
    // reference implementation sends. The test calculates the byte count and
    // does not write it as a constant. The count is all rows of the fixture
    // minus the five `;` separators, which are part of the fragment and not
    // of a row.
    let row_bytes = input().len() - 5;
    assert_eq!(
        statistics.trim_end(),
        format!(r#"{{"bytes/read"={row_bytes};"rows/read"=5;"rows/rejected"=2}};"#),
        "statistics on fd 5"
    );

    // The job also did its actual work: it discarded two rows and kept three.
    assert_eq!(count_rows(&table), 3, "only rows with a key are written");
}

#[test]
fn a_job_with_nothing_to_report_writes_nothing() {
    let dir = TempDir::new("empty");
    let input_path = dir.join("input.bin");
    std::fs::write(&input_path, b"").expect("write input");

    let (table, statistics) = run(&dir, &input_path);

    assert!(table.is_empty());
    assert!(
        statistics.is_empty(),
        "an empty statistics set must not write an empty map: {statistics:?}"
    );
}
