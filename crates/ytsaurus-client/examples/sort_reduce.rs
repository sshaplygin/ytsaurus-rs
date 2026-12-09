//! `sort_reduce`: sorts a table, then reduces it.
//!
//! After a sort, a reduce operation runs on the table directly, with no
//! shuffle, and more reduce operations can use the sorted table. The example
//! makes sure that the sort records its key and that the reduce gives the
//! correct sum for each word.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! scripts/build-worker.sh wordcount
//! cargo run -p ytsaurus-client --example sort_reduce
//! ```
//!
//! The example uses the reduce phase of the `wordcount` worker, which adds
//! `count` in each `word` group.

use std::collections::BTreeMap;
use std::process::ExitCode;

use serde::{Deserialize, Serialize};
use ytsaurus_client::{Client, ClientError, ReduceSpec, SortSpec, yson_build};
use ytsaurus_yson::{YsonFormat, YsonValue};

/// The location where the example keeps its tables.
const BASE: &str = "//tmp/ytsaurus_rs_sort_reduce";

/// The worker that this example starts, as
/// `scripts/build-worker.sh wordcount` makes it.
const WORKER: &str = "target/x86_64-unknown-linux-musl/release-worker/wordcount";

/// By design, the rows are not in sequence, and each word is in more than
/// one row.
const INPUT: &[(&str, i64)] = &[
    ("delta", 1),
    ("alpha", 2),
    ("beta", 5),
    ("alpha", 3),
    ("beta", 1),
    ("gamma", 7),
    ("alpha", 1),
];

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\nsort_reduce failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), ClientError> {
    let client = Client::from_env()?;

    if !std::path::Path::new(WORKER).exists() {
        eprintln!("worker not found at {WORKER}");
        eprintln!("build it first:  scripts/build-worker.sh wordcount");
        return Err(ClientError::Config(
            "the worker binary has not been built".to_owned(),
        ));
    }

    step("Preparing Cypress");
    client.remove_tree(BASE)?;
    client.create("map_node", BASE)?;
    for table in ["input", "sorted", "counts"] {
        client.create("table", &format!("{BASE}/{table}"))?;
    }
    client.upload_worker(WORKER, &format!("{BASE}/wordcount"))?;
    client.write_table_rows(format!("{BASE}/input"), input_rows())?;
    done(&format!("{} unsorted rows", INPUT.len()));

    step("Sorting it");
    let sort = SortSpec::new(
        [format!("{BASE}/input")],
        format!("{BASE}/sorted"),
        ["word"],
    );
    let id = client.start_sort(&sort)?;
    client.wait_for_operation(&id)?;

    // The cluster records the sort key of a table. Without it, a reduce does
    // not start.
    let sorted_by = client.get(&format!("{BASE}/sorted/@sorted_by"))?;
    check(
        &format!("the table is now sorted by {}", render(&sorted_by)),
        render(&sorted_by) == "[word]",
    )?;

    step("Reducing over the sorted table");
    let reduce = ReduceSpec::new(
        "./wordcount reduce",
        [format!("{BASE}/sorted")],
        [format!("{BASE}/counts")],
        ["word"],
    )
    .with_local_file(format!("{BASE}/wordcount"))
    .with_memory_limit(512 * 1024 * 1024)
    .with_raw("max_failed_job_count", yson_build::int(1));

    let id = client.start_reduce(&reduce)?;
    client.wait_for_operation(&id)?;
    done(&format!(
        "{} rows",
        client.row_count(&format!("{BASE}/counts"))?
    ));

    step("Checking the totals");
    // A map with the word as the key: the check is on the total of each
    // group, not on the sequence.
    let counts: BTreeMap<String, i64> = client
        .read_table_rows::<Total>(format!("{BASE}/counts"))?
        .into_iter()
        .map(|row| (row.word, row.count))
        .collect();
    let expected = expected_totals();

    for (word, count) in &expected {
        check(
            &format!("{word} = {count}"),
            counts.get(word) == Some(count),
        )?;
    }
    check("no extra groups", counts.len() == expected.len())?;

    println!("\nA sorted table reduces without a shuffle. Tables left at {BASE}");
    Ok(())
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

fn render(value: &YsonValue) -> String {
    ytsaurus_yson::to_string(value, YsonFormat::Text).unwrap_or_default()
}

/// The result that the reduce must give: the sum of the input for each word.
fn expected_totals() -> BTreeMap<String, i64> {
    let mut expected = BTreeMap::new();
    for (word, count) in INPUT {
        *expected.entry((*word).to_owned()).or_insert(0) += count;
    }
    expected
}

/// The input rows, in the shape that `wordcount reduce` reads.
fn input_rows() -> impl Iterator<Item = Row> {
    INPUT.iter().map(|(word, count)| Row {
        word: word.as_bytes(),
        count: *count,
    })
}

/// A row of the input table: a word, and a part of its total.
///
/// `word` is bytes, as the worker reads it: a string column can contain all
/// byte values.
#[derive(Serialize)]
struct Row {
    #[serde(with = "serde_bytes")]
    word: &'static [u8],
    count: i64,
}

/// A row of the output of the reduce: a word, and its total.
///
/// `word` is a `String`, because these words came from `INPUT` and the code
/// compares them by name.
#[derive(Deserialize)]
struct Total {
    word: String,
    count: i64,
}
