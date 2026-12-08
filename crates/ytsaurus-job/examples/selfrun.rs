//! `selfrun` — one Rust source, two roles.
//!
//! To start a job, the cluster runs an uploaded binary with `YT_JOB_ID` in its
//! environment. Thus a program can find which role it has, and have the two
//! roles:
//!
//! ```text
//! your machine                          a cluster node
//! ────────────                          ──────────────
//! selfrun                               ./selfrun
//!   is_inside_job() -> false              is_inside_job() -> true
//!   uploads the worker ─────────────────► maps rows
//!   starts the operation                  writes the output table
//!   waits, reads the result back
//! ```
//!
//! A static Linux x86-64 build can be the launcher and also the job. When
//! `cargo run` is the launcher, it builds a host executable as an alternative
//! (usually a dynamically linked debug binary). Build the static worker in a
//! different step. Then tell the launcher to upload it. The two artifacts
//! come from this one source.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! scripts/build-worker.sh selfrun     # the binary the cluster will run
//! YT_WORKER_BINARY=target/x86_64-unknown-linux-musl/release-worker/selfrun \\
//!     cargo run -p ytsaurus-job --example selfrun
//! ```
//!
//! ## Direct run of the static build
//!
//! `upload_current_exe` also operates when the launcher is itself the static
//! Linux x86-64 binary that `scripts/build-worker.sh` makes. That is possible
//! on a Linux x86-64 host. macOS cannot run the Linux binary, and a usual
//! Linux `cargo run` build is dynamically linked. In each of the two cases,
//! the client examines the ELF header before the upload. Thus the job does not
//! fail at a subsequent time.
//!
//! The mapper counts hosts: `{url, size}` is the input and `{host, size}` is
//! the output.

use serde::{Deserialize, Serialize};
use ytsaurus_client::{Client, ClientError, MapSpec, yson_build};
use ytsaurus_job::{Event, JobReader, JobWriter};
use ytsaurus_yson::{YsonFormat, to_vec};

/// The location of the tables and of the worker of the example.
const BASE: &str = "//tmp/ytsaurus_rs_selfrun";

/// Gives the static worker built from this source, when the launcher is not
/// itself a static Linux x86-64 binary.
const WORKER_OVERRIDE: &str = "YT_WORKER_BINARY";

#[derive(Deserialize)]
struct Input<'a> {
    #[serde(borrow)]
    url: &'a str,
    size: i64,
}

#[derive(Serialize)]
struct Output<'a> {
    host: &'a str,
    size: i64,
}

fn main() -> std::process::ExitCode {
    // In a job this call does not return: it runs the mapper and exits with
    // the status that YTsaurus reads. On your machine, the call returns and
    // `main` continues.
    ytsaurus_job::run_if_inside_job(mapper);

    match launch() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\nselfrun: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

/// The job. It runs on a node, one time for each chunk of input.
fn mapper() -> ytsaurus_job::Result<()> {
    let mut reader = JobReader::from_stdin();
    let mut writer = JobWriter::descriptors(1)?;

    while let Some(event) = reader.next_event()? {
        let Event::Row(row) = event else { continue };
        let input: Input = row.parse()?;
        let host = input.url.split('/').next().unwrap_or("");

        writer.write(
            0,
            &Output {
                host,
                size: input.size,
            },
        )?;
    }

    writer.finish()
}

/// The launcher. It runs on your machine.
fn launch() -> Result<(), ClientError> {
    let client = Client::from_env()?;

    step("Preparing Cypress");
    client.remove_tree(BASE)?;
    client.create("map_node", BASE)?;
    client.create("table", &format!("{BASE}/input"))?;
    client.create("table", &format!("{BASE}/output"))?;
    client.write_table(format!("{BASE}/input"), &sample_rows())?;
    done(&format!(
        "{BASE}, {} rows",
        client.row_count(&format!("{BASE}/input"))?
    ));

    step("Uploading the worker");
    let remote = format!("{BASE}/selfrun");
    match std::env::var(WORKER_OVERRIDE) {
        // A static build of this same source, for a launcher that a cluster
        // node cannot run (a usual `cargo run` build on Linux is one of them).
        Ok(path) if !path.trim().is_empty() => {
            client.upload_worker(&path, &remote)?;
            done(&format!("{path} -> {remote}"));
        }
        _ => {
            client.upload_current_exe(&remote)?;
            done(&format!("{} -> {remote}", exe_name()));
        }
    }

    step("Starting the map operation");
    let spec = MapSpec::new(
        "./selfrun",
        [format!("{BASE}/input")],
        [format!("{BASE}/output")],
    )
    .with_local_file(&remote)
    .with_memory_limit(512 * 1024 * 1024)
    .with_raw("max_failed_job_count", yson_build::int(1));

    let id = client.start_map(&spec)?;
    done(&format!("operation {id}"));

    step("Waiting for it");
    client.wait_for_operation(&id)?;
    done("completed");

    step("Reading the result back");
    let rows = client.row_count(&format!("{BASE}/output"))?;
    let output = client.read_table(format!("{BASE}/output"))?;
    done(&format!("{rows} rows, {} bytes", output.len()));

    println!("\nOne source, two roles. Output at {BASE}/output");
    Ok(())
}

fn step(what: &str) {
    println!("\n== {what}");
}

fn done(what: &str) {
    println!("   ok {what}");
}

fn exe_name() -> String {
    std::env::current_exe()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "this binary".to_owned())
}

/// Input rows that the codec makes. They are not hand-written.
fn sample_rows() -> Vec<u8> {
    #[derive(Serialize)]
    struct Row<'a> {
        url: &'a str,
        size: i64,
    }

    let rows = [
        Row {
            url: "example.com/a",
            size: 10,
        },
        Row {
            url: "example.com/b",
            size: 32,
        },
        Row {
            url: "ytsaurus.tech/docs",
            size: 7,
        },
    ];

    let mut out = Vec::new();
    for row in &rows {
        out.extend_from_slice(&to_vec(row, YsonFormat::Binary).expect("encodes"));
        out.push(b';');
    }
    out
}
