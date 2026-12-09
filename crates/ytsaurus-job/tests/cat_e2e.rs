//! End-to-end test of the `cat` worker, without the cluster.
//!
//! This test runs the actual compiled worker binary as YTsaurus runs it. Job
//! input is on fd 0, output table 0 on fd 1, and output table 1 on fd 4.
//!
//! `tests/cluster-e2e/capture_fixtures.sh` captured the fixtures from an
//! actual YTsaurus cluster. `cat_input.bin` is the byte stream that a job got
//! on fd 0, and the expected outputs are what the cluster returns for those
//! tables. Thus this is not a test of our interpretation of the specification
//! against itself: the bytes came from YTsaurus.
//!
//! This test cannot examine the operation infrastructure: scheduling, retries,
//! and how the cluster reports a failed job. `tests/cluster-e2e/run_e2e.sh`
//! examines them against an actual cluster.

use std::path::{Path, PathBuf};
use std::process::Command;

mod common;

const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/cluster-e2e/fixtures"
);

const INPUT: &[u8] = include_bytes!("../../../tests/cluster-e2e/fixtures/cat_input.bin");
const EXPECTED_TABLE_0: &[u8] =
    include_bytes!("../../../tests/cluster-e2e/fixtures/cat_expected_table_0.bin");
const EXPECTED_TABLE_1: &[u8] =
    include_bytes!("../../../tests/cluster-e2e/fixtures/cat_expected_table_1.bin");
const EXPECTED_SINGLE: &[u8] =
    include_bytes!("../../../tests/cluster-e2e/fixtures/cat_expected_single.bin");

/// A temporary directory. `Drop` deletes it.
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "ytsaurus-rs-e2e-{}-{tag}-{:?}",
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

/// Runs the worker with the descriptor layout of a job.
///
/// `bash` connects the descriptors, because the cluster does the same for an
/// actual job. It also keeps the test correct about fd numbers: table 1 must
/// come on fd 4.
fn run_cat(input: &Path, outputs: &[PathBuf], extra_args: &str) -> std::process::Output {
    let mut redirects = String::new();
    for (i, out) in outputs.iter().enumerate() {
        let fd = 3 * i + 1;
        redirects.push_str(&format!(" {fd}>{:?}", out.display().to_string()));
    }

    let script = format!(
        "{:?} {extra_args} <{:?}{redirects}",
        common::example("cat").display(),
        input.display().to_string()
    );

    Command::new("bash")
        .arg("-c")
        .arg(&script)
        .output()
        .unwrap_or_else(|e| panic!("failed to run: {script}\n{e}"))
}

fn write_input(dir: &TempDir) -> PathBuf {
    let path = dir.join("input.bin");
    std::fs::write(&path, INPUT).expect("write input");
    path
}

fn read(path: &Path) -> Vec<u8> {
    std::fs::read(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

/// Gives the first byte that is different. That is much more useful than an
/// assertion dump of 300 KB.
fn assert_bytes_eq(actual: &[u8], expected: &[u8], what: &str) {
    if actual == expected {
        return;
    }
    let at = actual
        .iter()
        .zip(expected)
        .position(|(a, b)| a != b)
        .unwrap_or(actual.len().min(expected.len()));
    let from = at.saturating_sub(24);
    panic!(
        "{what} differs\n  first difference at byte {at}\n  \
         actual len {} expected len {}\n  actual   ..{:02x?}\n  expected ..{:02x?}",
        actual.len(),
        expected.len(),
        &actual[from..(at + 24).min(actual.len())],
        &expected[from..(at + 24).min(expected.len())],
    );
}

/// The primary check: with two output tables, each row must come back byte
/// for byte, in the table that its input table index sets.
#[test]
fn cat_reproduces_its_input_across_two_tables() {
    let dir = TempDir::new("two-tables");
    let input = write_input(&dir);
    let outputs = vec![dir.join("table0.bin"), dir.join("table1.bin")];

    let output = run_cat(&input, &outputs, "--tables 2");
    assert!(
        output.status.success(),
        "cat failed: {:?}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    assert_bytes_eq(
        &read(&outputs[0]),
        EXPECTED_TABLE_0,
        "output table 0 (fd 1)",
    );
    assert_bytes_eq(
        &read(&outputs[1]),
        EXPECTED_TABLE_1,
        "output table 1 (fd 4)",
    );
}

/// With one output table, all rows go to table 0 in the sequence of the
/// stream.
#[test]
fn cat_reproduces_its_input_on_one_table() {
    let dir = TempDir::new("one-table");
    let input = write_input(&dir);
    let outputs = vec![dir.join("table0.bin")];

    let output = run_cat(&input, &outputs, "");
    assert!(
        output.status.success(),
        "cat failed: {:?}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    assert_bytes_eq(&read(&outputs[0]), EXPECTED_SINGLE, "output table 0");
}

/// Empty input is a usual case, because YTsaurus starts jobs for empty chunks.
/// The result must be an empty table and not an error.
#[test]
fn cat_handles_empty_input() {
    let dir = TempDir::new("empty");
    let input = dir.join("empty.bin");
    std::fs::write(&input, b"").expect("write");
    let outputs = vec![dir.join("table0.bin")];

    let output = run_cat(&input, &outputs, "");
    assert!(
        output.status.success(),
        "cat failed on empty input: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(read(&outputs[0]).is_empty(), "empty input produced output");
}

/// A truncated stream must fail the job with a clear error. YTsaurus uses the
/// exit code to decide the result of a job. Thus a job that exits with
/// success after a short read publishes a table with missing rows.
#[test]
fn cat_fails_on_truncated_input() {
    let dir = TempDir::new("truncated");
    let input = dir.join("truncated.bin");
    std::fs::write(&input, &INPUT[..INPUT.len() - 32]).expect("write");
    let outputs = vec![dir.join("table0.bin"), dir.join("table1.bin")];

    let output = run_cat(&input, &outputs, "--tables 2");

    assert!(
        !output.status.success(),
        "truncated input must fail the job, but it exited successfully"
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("the job failed"),
        "stderr should explain the failure so it is visible in the operation UI, got: {stderr}"
    );
}

/// The uploaded table payloads must stay the same as the output of the
/// generator. Thus they cannot become different from the script that documents
/// them.
///
/// This test examines `table_rows_*.bin` only. `cat_input.bin` is a capture
/// from an actual cluster and has no generator for a comparison.
/// `capture_fixtures.sh` makes it again, and the consistency check after this
/// test replaces a diff.
#[test]
fn table_payloads_are_reproducible() {
    let script = Path::new(FIXTURES)
        .parent()
        .unwrap()
        .join("generate_fixtures.py");
    if !script.exists() {
        return;
    }

    let Ok(python) = which_python() else {
        eprintln!("python3 not available; skipping fixture reproducibility check");
        return;
    };

    let before: Vec<Vec<u8>> = (0..2)
        .map(|i| read(&Path::new(FIXTURES).join(format!("table_rows_{i}.bin"))))
        .collect();

    let output = Command::new(python)
        .arg(&script)
        .output()
        .expect("run generator");
    assert!(
        output.status.success(),
        "generator failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    for (i, expected) in before.iter().enumerate() {
        assert_bytes_eq(
            &read(&Path::new(FIXTURES).join(format!("table_rows_{i}.bin"))),
            expected,
            &format!("regenerated table_rows_{i}.bin"),
        );
    }
}

/// The captured job input and the captured table contents must agree. Each row
/// that the cluster returns for a table must be in the job input with no
/// change. If not, the fixtures came from different data and the tests before
/// this one examine incorrect data.
#[test]
fn captured_fixtures_are_mutually_consistent() {
    for (i, expected) in [EXPECTED_TABLE_0, EXPECTED_TABLE_1].into_iter().enumerate() {
        assert!(
            INPUT
                .windows(expected.len())
                .any(|window| window == expected),
            "table {i} rows do not appear verbatim in the captured job input"
        );
    }

    // The expected data for one table is the two tables in the sequence of
    // the stream.
    let mut both = EXPECTED_TABLE_0.to_vec();
    both.extend_from_slice(EXPECTED_TABLE_1);
    assert_bytes_eq(EXPECTED_SINGLE, &both, "cat_expected_single.bin");
}

/// The capture must contain the control records that the job runtime can
/// read. If not, the offline test shows nothing about them.
#[test]
fn captured_input_contains_real_control_records() {
    // `<table_index=...;>#` as YTsaurus writes it: the string marker 0x01, the
    // zigzag length 22 for a name of 11 bytes, and a `;` in the attribute
    // block. A simple interpretation of the grammar omits that `;`.
    let mut marker = vec![b'<', 0x01, 0x16];
    marker.extend_from_slice(b"table_index");
    assert!(
        INPUT.windows(marker.len()).any(|w| w == marker),
        "captured input has no table_index control record"
    );

    let mut marker = vec![b'<', 0x01, 0x12];
    marker.extend_from_slice(b"row_index");
    assert!(
        INPUT.windows(marker.len()).any(|w| w == marker),
        "captured input has no row_index control record"
    );

    let mut marker = vec![b'<', 0x01, 0x16];
    marker.extend_from_slice(b"range_index");
    assert!(
        INPUT.windows(marker.len()).any(|w| w == marker),
        "captured input has no range_index control record"
    );

    // The synthetic fixture did not have the `;` at the end of the attribute
    // block. This assertion makes sure that a subsequent capture keeps it.
    let mut framed = vec![b'<', 0x01, 0x16];
    framed.extend_from_slice(b"table_index");
    framed.extend_from_slice(&[b'=', 0x02, 0x00, b';', b'>', b'#']);
    assert!(
        INPUT.windows(framed.len()).any(|w| w == framed),
        "expected `<table_index=0;>#` with the trailing semicolon YTsaurus emits"
    );
}

fn which_python() -> Result<String, ()> {
    for candidate in ["python3", "python"] {
        if Command::new(candidate)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
        {
            return Ok(candidate.to_string());
        }
    }
    Err(())
}
