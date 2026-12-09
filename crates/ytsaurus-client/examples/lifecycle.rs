//! `lifecycle`: what a supervisor does to an operation that runs, with a
//! check against a cluster.
//!
//! The example starts a long vanilla operation with an alias. Then it does
//! these steps:
//!
//! - It attaches to the operation again by ID.
//! - It finds the operation by alias.
//! - It suspends and resumes the operation.
//! - It changes the pool weight of the operation.
//! - It lists the operation and one of its jobs.
//! - It reads the event log of the operation.
//! - It completes the operation before the end of the work. Thus the
//!   operation ends as `completed` and keeps its output.
//!
//! The example does a check of each answer, and does not only print it.
//!
//! The second part runs a sorted `merge` and an `erase` in
//! `//tmp/ytsaurus_rs_lifecycle`. A second cluster is necessary for
//! `remote_copy`, and the example does not use it. `join_reduce` has no
//! specification builder, for the cause that
//! [`OperationType::JoinReduce`](ytsaurus_client::OperationType) gives.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! cargo run -p ytsaurus-client --example lifecycle
//! ```

use std::process::ExitCode;
use std::time::{Duration, Instant};

use ytsaurus_client::{
    Client, ClientError, EraseSpec, JobInfo, MergeMode, MergeSpec, OperationFilter,
    OperationParameters, TableRow, VanillaSpec, VanillaTask, yson_build,
};
use ytsaurus_yson::{YsonNode, YsonValue};

/// The location of the tables of the second part.
const BASE: &str = "//tmp/ytsaurus_rs_lifecycle";

/// The time that the operation sleeps if nothing stops it.
const SLEEP_SECONDS: u32 = 900;

/// The maximum time that the example waits for a state. After this time, the
/// example gives an error.
const PATIENCE: Duration = Duration::from_secs(120);

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\nlifecycle failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), ClientError> {
    let client = Client::from_env()?;

    // Different for each run: an alias is for a maximum of one operation that
    // the scheduler holds. Thus two runs at the same time cannot use one
    // fixed alias.
    let alias = format!("*rs-lifecycle-{}", std::process::id());

    step(&format!("Starting something long, as {alias}"));
    let mut sleeper = Sleeper::start(&client, &alias)?;
    let id = sleeper.id.clone();
    println!("   operation {id}");
    wait_for_state(&client, &id, "running", PATIENCE)?;
    done("it is running");

    step("Attaching to it, the way a restarted supervisor would");
    // The client sends nothing: a handle is an ID and a client, as
    // `AttachOperation` of C++ and `Track(id)` of Go. The ID is the item to
    // keep in storage.
    let op = client.attach_operation(&id);
    check("the handle carries the id it was given", op.id() == id)?;
    check(
        "and answers about the operation the id names",
        op.state()? == "running",
    )?;

    step("Finding it by the alias its spec gave it");
    // `get_operation` has the parameter `operation_alias`, and does not
    // accept it without `include_runtime`.
    let found = client.get_operation_by_alias(&alias, &["id", "state"])?;
    check(
        "the alias resolves to this operation",
        field(&found, "id").and_then(YsonValue::as_str) == Some(id.as_str()),
    )?;

    step("Pausing it");
    let paused = Instant::now();
    op.suspend(false)?;
    done(&format!(
        "the scheduler took the request in {:.0} ms",
        paused.elapsed().as_secs_f64() * 1000.0
    ));
    // Suspension is not a state: a suspended operation continues to say
    // `running`. `status` returns the two in one request, and
    // `wait_for_operation` uses it.
    let paused_status = op.status()?;
    check("and reports it suspended", paused_status.suspended)?;
    check(
        "while its state is still `running` — suspension is not a state",
        paused_status.state == "running",
    )?;

    step("Pausing it again");
    // Suspend accepts a second request, and abort and complete do not. Thus
    // it is the only mutating command here that the client tries again.
    op.suspend(false)?;
    check("is accepted: suspend is idempotent", op.suspended()?)?;

    step("Letting it run again");
    op.resume()?;
    check("it is no longer suspended", !op.suspended()?)?;

    step("Resuming one that is not suspended");
    // Resume is not idempotent, thus the client sends it one time and does
    // not try again.
    match op.resume() {
        Ok(()) => return fail("an operation that was not suspended accepted a resume"),
        Err(e) => {
            check(
                "is refused, because there is nothing to resume",
                e.to_string().contains("running"),
            )?;
            println!("   {}", first_line(&e.to_string()));
        }
    }

    step("Giving it more of the pool while it runs");
    // The weight goes into the pool tree in which the operation runs, thus
    // the code reads it back from there.
    op.update_parameters(&OperationParameters::new().with_weight(2.5))?;
    check(
        "the cluster recorded the new weight",
        weight_in_first_tree(&op.get(&["runtime_parameters"])?) == Some(2.5),
    )?;

    // An assignment, not an increment, thus it is safe to send the update
    // again.
    op.update_parameters(&OperationParameters::new().with_weight(2.5))?;
    check(
        "and says the same thing when told twice",
        weight_in_first_tree(&op.get(&["runtime_parameters"])?) == Some(2.5),
    )?;

    step("Asking it to change nothing");
    // The cluster answers such a request with 200 and does nothing, thus the
    // client does not send it.
    match op.update_parameters(&OperationParameters::new()) {
        Ok(()) => return fail("an empty update was sent to the cluster"),
        Err(e) => {
            check(
                "is refused before a request is sent",
                matches!(e, ClientError::Config(_)),
            )?;
            println!("   {}", first_line(&e.to_string()));
        }
    }

    step("Looking it up among the cluster's operations");
    let running = client.list_operations(
        &OperationFilter::new()
            .with_state("running")
            .with_kind(ytsaurus_client::OperationType::Vanilla)
            .with_limit(50),
    )?;
    check(
        &format!(
            "it is one of the {} running vanilla operations listed",
            running.operations.len()
        ),
        running.operations.iter().any(|o| o.id == id),
    )?;
    let listed = running
        .operations
        .iter()
        .find(|o| o.id == id)
        .expect("just checked");
    check(
        &format!(
            "and the row says what it is: {} {} started {}",
            listed.kind,
            listed.state,
            listed.start_time.as_deref().unwrap_or("?")
        ),
        listed.kind == "vanilla" && listed.finish_time.is_none(),
    )?;

    step("Reading one of its jobs by id");
    // The code polls: an operation reports `running` before it has a job,
    // thus an empty list means "not at this time".
    let first = wait_for_running_job(&op, PATIENCE)?;
    let job = op.job(&first.id)?;
    check(
        &format!(
            "get_job answers about {} on {}",
            job.id,
            job.address.as_deref().unwrap_or("?")
        ),
        job.id == first.id,
    )?;

    step("Reading its event log");
    // The log is empty on a cluster with no operations archive, for example a
    // local cluster. Thus the example reports the count and does not do a
    // check of it.
    let events = op.events()?;
    done(&format!(
        "list_operation_events answered with {} event(s){}",
        events.len(),
        if events.is_empty() {
            " — this cluster has no operations archive to keep them in"
        } else {
            ""
        }
    ));

    step("Finishing it early, and keeping what it made");
    // An abort discards output and ends as `aborted`. This command ends as
    // `completed`, and a launcher that waits for the operation gets the
    // answer that the work succeeded.
    op.complete()?;
    sleeper.finished();
    // `wait_for_state` is the check: it returns an error on each other
    // terminal state.
    let stopped = wait_for_state(&client, &id, "completed", PATIENCE)?;
    done(&format!(
        "it ends as `completed`, not `aborted` — {:.1}s",
        stopped.as_secs_f64()
    ));
    op.wait()?;
    done("and a wait on it returns Ok");

    step("Completing it again");
    match op.complete() {
        Ok(()) => return fail("a finished operation accepted a second completion"),
        Err(e) => {
            check(
                "is refused: the scheduler has let go of it",
                e.to_string().contains("No such operation"),
            )?;
            println!("   {}", first_line(&e.to_string()));
        }
    }

    merge_and_erase(&client)?;

    println!("\nAn operation is no longer a string and a wait: it can be paused,");
    println!("repriced, finished early, found by name, and picked up again by a");
    println!("process that did not start it.");
    Ok(())
}

/// The second part: a sorted merge and an erase.
fn merge_and_erase(client: &Client) -> Result<(), ClientError> {
    step("Two sorted tables, and a merge of them");
    client.remove_tree(BASE)?;
    let monday = format!("{BASE}/monday");
    let tuesday = format!("{BASE}/tuesday");
    let week = format!("{BASE}/week");

    client.create_table(&monday, &Visit::table_schema())?;
    client.create_table(&tuesday, &Visit::table_schema())?;
    // In key sequence: `host` is the sort key of the table, and the cluster
    // makes sure of the sort order.
    client.write_table_rows(&monday, visits(&["alpha", "delta"]))?;
    client.write_table_rows(&tuesday, visits(&["beta", "gamma"]))?;
    // No schema: a merge gets the schema of the output from its inputs.
    client.create("table", &week)?;
    done("4 rows across two tables sorted by host");

    let spec = MergeSpec::new([&monday, &tuesday], &week)
        .with_mode(MergeMode::Sorted)
        .with_merge_by(["host"])
        .with_combine_chunks(true);
    let id = client.start_merge(&spec)?;
    client.wait_for_operation(&id)?;

    let merged: Vec<Visit> = client.read_table_rows(&week)?;
    check(
        &format!("the merge wrote {} rows into one table", merged.len()),
        merged.len() == 4,
    )?;
    let hosts: Vec<&str> = merged.iter().map(|v| v.host.as_str()).collect();
    check(
        &format!("in sorted order across both inputs: {hosts:?}"),
        hosts == ["alpha", "beta", "delta", "gamma"],
    )?;

    step("A sorted merge that does not say what to merge by");
    // `merge_by` is optional: the cluster gets the key from the sort columns
    // that the inputs have.
    let inferred = format!("{BASE}/inferred");
    client.create("table", &inferred)?;
    let id = client.start_merge(
        &MergeSpec::new([&monday, &tuesday], &inferred).with_mode(MergeMode::Sorted),
    )?;
    client.wait_for_operation(&id)?;

    let merged: Vec<Visit> = client.read_table_rows(&inferred)?;
    let hosts: Vec<&str> = merged.iter().map(|v| v.host.as_str()).collect();
    check(
        &format!("the cluster accepts it and infers the key: {hosts:?}"),
        hosts == ["alpha", "beta", "delta", "gamma"],
    )?;

    step("Erasing the first two rows");
    // The range is part of the path. A path with no range erases all rows,
    // and the table stays.
    let id =
        client.start_erase(&EraseSpec::new(format!("{week}[#0:#2]")).with_combine_chunks(true))?;
    client.wait_for_operation(&id)?;

    let left: Vec<Visit> = client.read_table_rows(&week)?;
    let hosts: Vec<&str> = left.iter().map(|v| v.host.as_str()).collect();
    check(
        &format!("two rows are gone and the rest are untouched: {hosts:?}"),
        hosts == ["delta", "gamma"],
    )?;

    client.remove_tree(BASE)?;
    Ok(())
}

/// A row of the tables that the second part merges.
#[derive(ytsaurus_helpers::TableRow, serde::Serialize, serde::Deserialize)]
struct Visit {
    /// A key column, thus the tables are sorted and a sorted merge is
    /// permitted.
    #[yt(key)]
    host: String,
    size: i64,
}

fn visits(hosts: &[&str]) -> Vec<Visit> {
    hosts
        .iter()
        .enumerate()
        .map(|(index, host)| Visit {
            host: (*host).to_owned(),
            size: index as i64 + 1,
        })
        .collect()
}

/// An operation that sleeps. `Drop` aborts it unless the code called
/// [`Sleeper::finished`], thus the operation does not continue to run after
/// a failed check.
struct Sleeper<'a> {
    client: &'a Client,
    id: String,
    finished: bool,
}

impl<'a> Sleeper<'a> {
    fn start(client: &'a Client, alias: &str) -> Result<Self, ClientError> {
        let spec = VanillaSpec::new(
            VanillaTask::new("sleeper", format!("sleep {SLEEP_SECONDS}"), 1)
                .with_memory_limit(256 * 1024 * 1024),
        )
        // The alias is a specification field, and the `*` at its start is a
        // rule of the cluster.
        .with_raw("alias", yson_build::string(alias))
        .with_raw("max_failed_job_count", yson_build::int(1));

        Ok(Self {
            id: client.start_vanilla(&spec)?,
            client,
            finished: false,
        })
    }

    /// Tells `Drop` that an abort of the operation is not necessary.
    fn finished(&mut self) {
        self.finished = true;
    }
}

impl Drop for Sleeper<'_> {
    fn drop(&mut self) {
        if !self.finished {
            // One try, with no report: the caller gets a different error.
            let _ = self
                .client
                .abort_operation(&self.id, Some("the lifecycle example gave up"));
        }
    }
}

/// Waits until an operation gets to `wanted`, and returns the time of the
/// wait.
fn wait_for_state(
    client: &Client,
    id: &str,
    wanted: &str,
    patience: Duration,
) -> Result<Duration, ClientError> {
    let started = Instant::now();

    while started.elapsed() < patience {
        let state = client.operation_state(id)?;
        if state == wanted {
            return Ok(started.elapsed());
        }
        if matches!(state.as_str(), "completed" | "failed" | "aborted") && state != wanted {
            return Err(ClientError::Config(format!(
                "operation {id} reached {state}, and was waiting for {wanted}"
            )));
        }
        std::thread::sleep(Duration::from_millis(250));
    }

    Err(ClientError::Config(format!(
        "operation {id} did not reach {wanted} within {:.0}s",
        patience.as_secs_f64()
    )))
}

/// Waits until the operation has a job that runs, and returns the first one.
/// An operation is `running` before its jobs are.
fn wait_for_running_job(
    op: &ytsaurus_client::Operation,
    patience: Duration,
) -> Result<JobInfo, ClientError> {
    let started = Instant::now();

    while started.elapsed() < patience {
        if let Some(job) = op.jobs(Some("running"), 5)?.into_iter().next() {
            return Ok(job);
        }
        std::thread::sleep(Duration::from_millis(250));
    }

    Err(ClientError::Config(format!(
        "operation {} had no running job within {:.0}s",
        op.id(),
        patience.as_secs_f64()
    )))
}

/// One field of a YSON dict, or `None` if the value is not a dict or does not
/// have the key.
fn field<'a>(document: &'a YsonValue, key: &str) -> Option<&'a YsonValue> {
    match &document.node {
        YsonNode::Map(m) => m.get(key.as_bytes()),
        _ => None,
    }
}

/// The weight that the scheduler recorded, from the pool tree that it went
/// into. A top-level weight applies to each tree in which the operation runs.
/// A local cluster has one tree, `default`.
fn weight_in_first_tree(document: &YsonValue) -> Option<f64> {
    let trees = field(
        field(document, "runtime_parameters")?,
        "scheduling_options_per_pool_tree",
    )?;
    let YsonNode::Map(trees) = &trees.node else {
        return None;
    };

    match field(trees.values().next()?, "weight")?.node {
        YsonNode::Double(w) => Some(w),
        _ => None,
    }
}

fn first_line(text: &str) -> String {
    text.lines().next().unwrap_or_default().to_owned()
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

fn fail(what: &str) -> Result<(), ClientError> {
    eprintln!("   FAIL {what}");
    Err(ClientError::Config(what.to_owned()))
}
