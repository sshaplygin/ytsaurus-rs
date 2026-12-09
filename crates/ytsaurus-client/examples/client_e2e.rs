//! `client_e2e`: the checks of `tests/cluster-e2e/run_e2e.sh`, through
//! [`Client`] and not the Python `yt` CLI.
//!
//! Each command that the script sends has a method here:
//!
//! - `remove --recursive --force` is `remove_tree`.
//! - `create --recursive` is `create`.
//! - `write-table --format '<format=binary>yson'` is `write_table`.
//! - The specification builders set the two `--spec` fragments:
//!   `enable_input_table_index`, and `enable_key_switch` in `reduce_job_io`
//!   and not in `job_io`.
//!
//! There are three checks, in the sequence in which the script runs them:
//!
//! 1. Identity: `cat` as a map, with a byte-for-byte comparison of the output
//!    and the input.
//! 2. Table switch: two input tables and two output tables, with a comparison
//!    of each pair.
//! 3. Wordcount: a MapReduce operation, compared with a reference that a
//!    person calculated.
//!
//! The first two checks upload `tests/cluster-e2e/fixtures/table_rows_*.bin`
//! as bytes. `generate_fixtures.py` makes those files from the binary YSON
//! specification, not with the encoder of this project. Thus the code that
//! is the subject of the test does not make its own input. The wordcount
//! input goes through [`Client::write_table_rows`], because that check
//! asserts word counts, not bytes.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! scripts/build-worker.sh cat wordcount
//! cargo run -p ytsaurus-client --example client_e2e
//! ```
//!
//! Run the example from the repository root. This binary is a launcher for
//! the host. The workers that it uploads are the static musl builds. The
//! tables stay in `//tmp/ytsaurus_rs_e2e`.

use std::collections::BTreeMap;
use std::process::ExitCode;

use ytsaurus_client::{Client, ClientError, MapReduceSpec, MapSpec};

/// The location where the run keeps its tables. The shell script uses the
/// same path.
const BASE: &str = "//tmp/ytsaurus_rs_e2e";

/// The workers, where `scripts/build-worker.sh cat wordcount` puts them.
const WORKER_DIR: &str = "target/x86_64-unknown-linux-musl/release-worker";

/// Rows made from the YSON specification and not by the codec of this
/// project.
const FIXTURES: &str = "tests/cluster-e2e/fixtures";

/// The sentences that the MapReduce operation counts. The data is small, thus
/// a person can do the check.
const LINES: [&str; 4] = [
    "the quick brown fox",
    "jumps over the lazy dog",
    "the fox and the dog",
    "quick quick fox",
];

/// The counts that the sentences of `LINES` must give. A total from the code
/// that is the subject of the test agrees with itself.
const EXPECTED: [(&str, i64); 9] = [
    ("and", 1),
    ("brown", 1),
    ("dog", 2),
    ("fox", 3),
    ("jumps", 1),
    ("lazy", 1),
    ("over", 1),
    ("quick", 3),
    ("the", 4),
];

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\ne2e failed: {e}");
            // The error text of the cluster is in the chain of causes, not
            // in the first error.
            let mut source = std::error::Error::source(&e);
            while let Some(cause) = source {
                eprintln!("  caused by: {cause}");
                source = cause.source();
            }
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), ClientError> {
    let client = Client::from_env()?;

    step("Preflight");
    for worker in ["cat", "wordcount"] {
        let path = format!("{WORKER_DIR}/{worker}");
        if !std::path::Path::new(&path).exists() {
            return Err(ClientError::Config(format!(
                "{path} is missing; build it with: scripts/build-worker.sh cat wordcount"
            )));
        }
    }
    // There is no ELF check here: `upload_worker` does not accept a host
    // binary.
    let rows0 = fixture("table_rows_0.bin")?;
    let rows1 = fixture("table_rows_1.bin")?;
    done(&format!(
        "workers built, fixtures read ({} and {} bytes)",
        rows0.len(),
        rows1.len()
    ));

    step("Preparing Cypress");
    client.remove_tree(BASE)?;
    client.create("map_node", BASE)?;
    client.upload_worker(format!("{WORKER_DIR}/cat"), &format!("{BASE}/cat"))?;
    client.upload_worker(
        format!("{WORKER_DIR}/wordcount"),
        &format!("{BASE}/wordcount"),
    )?;
    done(&format!("{BASE}, with both workers uploaded"));

    identity(&client, &rows0)?;
    table_switching(&client, &rows0, &rows1)?;
    wordcount(&client)?;

    println!("\nAll end-to-end checks passed, and nothing Python ran.");
    println!("Cypress tree left at {BASE}; remove it with Client::remove_tree.");
    Ok(())
}

/// `cat` as a map: the output must be the same as the input.
fn identity(client: &Client, rows: &[u8]) -> Result<(), ClientError> {
    step("Running cat as a map operation");

    client.create("table", &format!("{BASE}/input"))?;
    client.write_table(format!("{BASE}/input"), rows)?;
    // The output table must be there first. `yt map --dst` makes it. This
    // crate does not, thus an incorrect destination is an error and not an
    // unwanted table.
    client.create("table", &format!("{BASE}/output"))?;

    let spec = MapSpec::new(
        "./cat",
        [format!("{BASE}/input")],
        [format!("{BASE}/output")],
    )
    .with_local_file(format!("{BASE}/cat"))
    .with_memory_limit(512 * 1024 * 1024);

    let id = client.start_map(&spec)?;
    client.wait_for_operation(&id)?;
    done(&format!("operation {id} finished"));

    step("Comparing input and output byte-for-byte");
    // The code reads the two sides back through the same path. The cluster
    // encodes rows again when it gets them (309 676 bytes came back as
    // 309 688), thus the uploaded file is not the reference.
    let before = client.read_table(format!("{BASE}/input"))?;
    let after = client.read_table(format!("{BASE}/output"))?;

    check(
        &format!("identical ({} bytes)", before.len()),
        before == after,
    )
}

/// Two inputs and two outputs. The table that a row came from sets the
/// output of the row.
fn table_switching(client: &Client, rows0: &[u8], rows1: &[u8]) -> Result<(), ClientError> {
    step("Two input tables, two output tables, with table switching");

    for (table, rows) in [("in0", rows0), ("in1", rows1)] {
        client.create("table", &format!("{BASE}/{table}"))?;
        client.write_table(format!("{BASE}/{table}"), rows)?;
    }
    for table in ["out0", "out1"] {
        client.create("table", &format!("{BASE}/{table}"))?;
    }

    // `with_input_table_index` is `enable_input_table_index=%true` on the
    // mapper. Without it, each row comes as table 0, and `cat --tables 2`
    // sends all the input to one output.
    let spec = MapSpec::new(
        "./cat --tables 2",
        [format!("{BASE}/in0"), format!("{BASE}/in1")],
        [format!("{BASE}/out0"), format!("{BASE}/out1")],
    )
    .with_local_file(format!("{BASE}/cat"))
    .with_memory_limit(512 * 1024 * 1024)
    .with_input_table_index();

    let id = client.start_map(&spec)?;
    client.wait_for_operation(&id)?;

    for i in 0..2 {
        let input = client.read_table(format!("{BASE}/in{i}"))?;
        let output = client.read_table(format!("{BASE}/out{i}"))?;
        check(
            &format!("table {i} identical ({} bytes)", input.len()),
            input == output,
        )?;
    }

    Ok(())
}

/// The standard MapReduce example, compared with counts that a person
/// calculated.
fn wordcount(client: &Client) -> Result<(), ClientError> {
    step("Wordcount map-reduce");

    client.create("table", &format!("{BASE}/lines"))?;
    client.write_table_rows(
        format!("{BASE}/lines"),
        LINES.iter().map(|text| Line { text }),
    )?;
    client.create("table", &format!("{BASE}/counts"))?;

    // The builder sends `enable_key_switch`, in `reduce_job_io`. A MapReduce
    // operation gives each job type its own I/O section. The cluster accepts
    // `job_io` and does not use it, with no message. Then the reducer gets
    // all the input as one group.
    let spec = MapReduceSpec::new(
        "./wordcount reduce",
        [format!("{BASE}/lines")],
        [format!("{BASE}/counts")],
        ["word"],
    )
    .with_mapper("./wordcount map")
    .with_local_file(format!("{BASE}/wordcount"))
    .with_memory_limit(512 * 1024 * 1024);

    let id = client.start_map_reduce(&spec)?;
    client.wait_for_operation(&id)?;
    done(&format!("operation {id} finished"));

    // The code reads typed rows, where the shell script uses `--format json`.
    // `word` as `String` is safe for the ASCII sentences above. A YTsaurus
    // string column can contain all byte values, thus the worker reads it as
    // `&[u8]`.
    let counted: BTreeMap<String, i64> = client
        .read_table_rows::<Total>(format!("{BASE}/counts"))?
        .into_iter()
        .map(|row| (row.word, row.count))
        .collect();

    let expected: BTreeMap<String, i64> = EXPECTED
        .iter()
        .map(|(word, count)| ((*word).to_owned(), *count))
        .collect();

    if counted != expected {
        eprintln!("     got      {counted:?}");
        eprintln!("     expected {expected:?}");
    }
    check(
        &format!("wordcount matches the reference ({} words)", counted.len()),
        counted == expected,
    )
}

/// A row of the input table that the MapReduce operation reads.
#[derive(serde::Serialize)]
struct Line<'a> {
    text: &'a str,
}

/// A row that the reducer wrote, as the example reads it back.
#[derive(serde::Deserialize)]
struct Total {
    word: String,
    count: i64,
}

/// Reads one of the fixtures that the shell script sends to
/// `yt write-table`.
fn fixture(name: &str) -> Result<Vec<u8>, ClientError> {
    let path = format!("{FIXTURES}/{name}");
    std::fs::read(&path).map_err(|e| {
        ClientError::Config(format!(
            "cannot read {path}: {e}. Run from the repository root; the \
             fixtures are committed, and `tests/cluster-e2e/generate_fixtures.py` \
             rebuilds them."
        ))
    })
}

fn step(what: &str) {
    println!("\n== {what}");
}

fn done(what: &str) {
    println!("   ok {what}");
}

fn check(what: &str, passed: bool) -> Result<(), ClientError> {
    if passed {
        done(what);
        return Ok(());
    }
    eprintln!("   FAIL {what}");
    Err(ClientError::Config(format!("check failed: {what}")))
}
