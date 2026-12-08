//! `detach`: gives a live transaction to a different client.
//!
//! One client starts a transaction, makes a table that is available only to
//! this client, and detaches. After that the handle is not there, but the
//! transaction is. A second client, which has the function of a different
//! process, attaches by ID. It keeps the transaction alive for longer than
//! the timeout of the transaction, and commits it. Only then is the table
//! available to other clients.
//!
//! The example also does a check of the other part of the contract. When the
//! code drops an attached handle during the work, the transaction continues.
//! When the code drops a started handle during the work, the handle aborts
//! the transaction.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! cargo run -p ytsaurus-client --example detach
//! ```

use std::process::ExitCode;
use std::time::{Duration, Instant};

use ytsaurus_client::{Client, ClientError};

/// The location where the example keeps its tables.
const BASE: &str = "//tmp/ytsaurus_rs_detach";

/// A transaction with a short timeout, thus its owner must really send pings.
const SHORT: Duration = Duration::from_secs(3);

/// The time for which the second client holds the transaction. It is more
/// than two times `SHORT`. Thus, if the commit succeeds, the pings of the
/// attached handle kept the transaction alive.
const HELD: Duration = Duration::from_secs(7);

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\ndetach failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), ClientError> {
    let first = Client::from_env()?;
    let second = Client::from_env()?; // its own connections, as a different process has

    step("Preparing Cypress");
    first.remove_tree(BASE)?;
    first.create("map_node", BASE)?;
    let staging = format!("{BASE}/staging");
    done("clean slate");

    step(&format!(
        "Starting a {}s transaction and detaching",
        SHORT.as_secs()
    ));
    let started = Instant::now();
    let tx = first.start_transaction_with(SHORT)?;
    tx.create("table", &staging)?;
    check("the transaction sees its table", tx.exists(&staging)?)?;
    let id = tx.detach(); // the handle ends here, but the transaction does not
    println!("   detached {id}");
    check(
        "the first client no longer sees the table",
        !first.exists(&staging)?,
    )?;

    step("Attaching from the second client");
    let attached = second.attach_transaction(&id)?;
    check(
        "the attached handle sees the table",
        attached.exists(&staging)?,
    )?;

    step(&format!(
        "Holding it for {}s — past its own timeout",
        HELD.as_secs()
    ));
    std::thread::sleep(HELD);
    // Nothing here sends a ping. If the thread of the attached handle sends
    // no pings, the transaction expires, and the commit below gives the error
    // `No such transaction`.
    attached.commit()?;
    check(
        &format!(
            "committed by the second client, {:.0}s after the start",
            started.elapsed().as_secs_f64()
        ),
        first.exists(&staging)?,
    )?;

    step("An attached handle dropped mid-work leaves the transaction alive");
    let orphan = {
        let tx = first.start_transaction()?;
        tx.detach()
    };
    {
        let attached = second.attach_transaction(&orphan)?;
        attached.ping()?;
    } // dropped here: an attached handle detaches and does not abort
    second.ping_transaction(&orphan)?;
    done("still answers a ping after the attached handle dropped");

    step("A bare id is enough to finish it");
    second.abort_transaction(&orphan)?;
    match second.ping_transaction(&orphan) {
        Ok(()) => {
            return Err(ClientError::Config(
                "a ping succeeded after the abort, which means the abort did not happen".to_owned(),
            ));
        }
        Err(e) => done(&format!("aborted by id; as expected: {e}")),
    }

    step("A started handle dropped mid-work still aborts — unchanged");
    let watched = {
        let tx = first.start_transaction()?;
        tx.id().to_owned()
    }; // dropped here: a started handle aborts
    match second.ping_transaction(&watched) {
        Ok(()) => {
            return Err(ClientError::Config(
                "a started handle's drop no longer aborts its transaction".to_owned(),
            ));
        }
        Err(e) => done(&format!("as expected: {e}")),
    }

    println!("\nA transaction outlived its handle and finished in other hands.");
    println!("Tables left at {BASE}");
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
