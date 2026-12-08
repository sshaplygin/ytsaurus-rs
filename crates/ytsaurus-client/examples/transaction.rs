//! `transaction`: more than one command, and one result: all or nothing.
//!
//! The creation of a table, the upload of a worker and the run of an
//! operation can each fail before the end. After such a failure, incomplete
//! results stay. This example does that sequence in a transaction. It makes
//! sure that nothing is available to other clients before the commit, and
//! that nothing stays after an abort. This includes the abort that a dropped
//! handle sends.
//!
//! The example also makes sure that a command in an aborted transaction
//! gives an error. The last check is that the pings of the handle keep a
//! short transaction alive.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! scripts/build-worker.sh cat
//! cargo run -p ytsaurus-client --example transaction
//! ```

use std::process::ExitCode;
use std::time::{Duration, Instant};

use serde::Serialize;
use ytsaurus_client::{Client, ClientError, MapSpec};

/// The location where the example keeps its tables.
const BASE: &str = "//tmp/ytsaurus_rs_transaction";

/// The worker that this example starts, as `scripts/build-worker.sh cat`
/// makes it.
const WORKER: &str = "target/x86_64-unknown-linux-musl/release-worker/cat";

/// A transaction with a timeout so short that only the ping thread keeps it
/// alive.
const SHORT: Duration = Duration::from_secs(2);

/// The time to hold that transaction. It is three times `SHORT`.
const HELD: Duration = Duration::from_secs(6);

/// The rows that the map reads.
const SAMPLE: [Row; 3] = [
    Row {
        key: "alpha",
        count: 1,
    },
    Row {
        key: "beta",
        count: 2,
    },
    Row {
        key: "gamma",
        count: 3,
    },
];

/// The contents of the output table before this run publishes data.
const PREVIOUS: [Row; 1] = [Row {
    key: "last week",
    count: 0,
}];

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\ntransaction failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), ClientError> {
    let client = Client::from_env()?;

    if !std::path::Path::new(WORKER).exists() {
        eprintln!("worker not found at {WORKER}");
        eprintln!("build it first:  scripts/build-worker.sh cat");
        return Err(ClientError::Config(
            "the worker binary has not been built".to_owned(),
        ));
    }

    let input = format!("{BASE}/input");
    let output = format!("{BASE}/output");
    let staging = format!("{BASE}/staging");

    step("Preparing Cypress");
    client.remove_tree(BASE)?;
    client.create("map_node", BASE)?;
    client.create("table", &input)?;
    client.write_table_rows(&input, SAMPLE)?;
    client.create("table", &output)?;
    // These rows are the result before this run. Readers continue to get them
    // until the example publishes the new result.
    client.write_table_rows(&output, PREVIOUS)?;
    done(&format!("{} rows in, an old result in place", SAMPLE.len()));

    step("A table that exists only inside a transaction");
    let tx = client.start_transaction()?;
    println!("   transaction {}", tx.id());
    tx.create("table", &staging)?;
    check("the transaction sees it", tx.exists(&staging)?)?;
    check("and nothing outside does", !client.exists(&staging)?)?;

    step("Aborting it");
    tx.abort()?;
    check("nothing was left behind", !client.exists(&staging)?)?;

    step("A launcher that fails halfway");
    let half = format!("{BASE}/half_written");
    let failure = publish_and_fail(&client, &half).expect_err("this one fails on purpose");
    println!("   the launcher failed: {failure}");
    // That function has no abort: the `?` returned, and the drop of the
    // handle aborted the transaction.
    check(
        "the half-written table is gone with it",
        !client.exists(&half)?,
    )?;

    step("Publishing an operation's output atomically");
    let previous = client.read_table(&output)?;
    let tx = client.start_transaction()?;
    let worker = format!("{BASE}/cat");

    tx.upload_worker(WORKER, &worker)?;
    let spec = MapSpec::new("./cat", [input.clone()], [output.clone()])
        .with_local_file(&worker)
        .with_memory_limit(512 * 1024 * 1024);
    let id = tx.start_map(&spec)?;
    tx.wait_for_operation(&id)?;
    done(&format!("operation {id} completed"));

    // The operation ran and wrote its rows. Not one part of it, the upload
    // also, is available out of the transaction at this time.
    check(
        "outside the transaction the old result is still the result",
        client.read_table(&output)? == previous,
    )?;
    check(
        "and the worker is not in Cypress at all",
        !client.exists(&worker)?,
    )?;

    step("Committing");
    tx.commit()?;
    check(
        "the output is the operation's, all at once",
        client.read_table(&output)? == client.read_table(&input)?,
    )?;
    check("and the upload came with it", client.exists(&worker)?)?;

    step("What a transaction that is gone looks like");
    let orphan = {
        let tx = client.start_transaction()?;
        tx.id().to_owned()
    }; // the drop aborts it here
    let rejoined = client.clone().with_transaction(&orphan);
    match rejoined.create("table", &format!("{BASE}/never")) {
        Ok(()) => return Err(ClientError::Config(
            "a command in an aborted transaction succeeded, which means the abort did not happen"
                .to_owned(),
        )),
        Err(e) => done(&format!("as expected: {e}")),
    }

    step(&format!(
        "Holding a {}s transaction for {}s",
        SHORT.as_secs(),
        HELD.as_secs()
    ));
    let slow = format!("{BASE}/slow");
    let started = Instant::now();
    let tx = client.start_transaction_with(SHORT)?;
    tx.create("table", &slow)?;
    std::thread::sleep(HELD);
    // Nothing here sends a ping. If the thread of the handle sends no pings,
    // the cluster aborts this transaction after `SHORT`, and the commit gives
    // the error `No such transaction`.
    tx.commit()?;
    check(
        &format!("committed {:.0}s in", started.elapsed().as_secs_f64()),
        client.exists(&slow)?,
    )?;

    println!("\nEverything published in one step, or not at all.");
    println!("Tables left at {BASE}");
    Ok(())
}

/// A launcher that does half of its work and then fails, as a real launcher
/// does.
///
/// There is no abort and no cleanup: `tx` drops when the function returns.
/// The table that it made does not become available to the other clients of
/// the cluster.
fn publish_and_fail(client: &Client, path: &str) -> Result<(), ClientError> {
    let tx = client.start_transaction()?;

    tx.create("table", path)?;
    tx.write_table_rows(path, SAMPLE)?;

    Err(ClientError::Config(
        "the step after the write did not work out".to_owned(),
    ))
}

/// A row of the tables that this example publishes. `write_table_rows`
/// serializes it. The example compares the tables as raw bytes, to show
/// "not changed" without decoding.
#[derive(Serialize)]
struct Row {
    key: &'static str,
    count: i64,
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
