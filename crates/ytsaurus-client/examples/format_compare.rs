//! `format_compare`: YSON, Skiff and a YQL query on one task. The example
//! makes sure that they agree, and then measures their time.
//!
//! These are phases 1 and 2 of `docs/format-comparison.md`, which gives the
//! method in full. The results are in `docs/benchmarking.md`, *5. The same
//! map, in three formats and a query*. `YT_COMPARE_TASK` selects the task:
//!
//! - `project`, the task that the comparison is for: eight legs on one table
//!   of nine columns. Three legs are the `sessionize` map at three depths on
//!   binary YSON through a typed serde struct. Two legs are two of those
//!   depths through `YsonValue`, and two legs are on Skiff. The last leg is
//!   the same computation as a YQL query. There is no shuffle and one output
//!   table, thus the plan shape cannot change the numbers.
//! - `wordcount`, the default: the `wordcount` worker on binary YSON two
//!   times, and the query. The worker adds counts in a row (`map`) and in the
//!   job (`map-combine`). The task has a shuffle, thus its numbers are about
//!   plan shape and job startup. The format is the same in all three legs.
//!
//! A difference between a worker and the query has three parts: the runtime,
//! the plan and the format. The measurements of the `wordcount` task, and
//! their conditions, are in `docs/format-comparison.md`,
//! *The `wordcount` task*.
//!
//! ```sh
//! tests/cluster-e2e/run_local_cluster.sh
//! export YT_PROXY=http://localhost:8000
//!
//! scripts/build-worker.sh wordcount
//! cargo run --release -p ytsaurus-client --example format_compare
//!
//! scripts/build-worker.sh sessionize
//! YT_COMPARE_TASK=project YT_COMPARE_MIB=48 YT_COMPARE_ROUNDS=9 \
//!     cargo run --release -p ytsaurus-client --example format_compare
//! ```
//!
//! `YT_COMPARE_MIB` sets the input size (default 16). `YT_COMPARE_ROUNDS`
//! sets the number of timed rounds (default 5), after one warm-up round that
//! the example discards. The client reads the other configuration through
//! `Client::from_env`.
//!
//! - Correctness before measurement: each leg that makes rows runs one
//!   time, and the example compares it with the first of them. A disagreement
//!   stops the run. `wordcount` compares the map of words to counts. `project`
//!   compares the rows as a multiset of canonical binary YSON encodings. Thus
//!   a leg can change the row sequence, but cannot hide a missing row, an
//!   extra row or a duplicate row.
//! - Interleaved rounds: the example interleaves the legs in each round. The
//!   absolute columns report the fastest round of each leg. The ratios come
//!   from `paired_ratios`, which makes pairs of legs in a round. It calls a
//!   pair inseparable when the sign changes between rounds. Read that block,
//!   not the `vs first` columns.
//! - Wall time, not CPU: a local cluster reports nothing in `user_job/cpu`.
//!   Thus the metric is `time/exec`, which includes the process start and the
//!   pipe. The example also asks for CPU, and prints it where the cluster
//!   reports it. Fixed costs are the largest part of a local run
//!   (`docs/benchmarking.md`, *3. The pilot, on a cluster* and *4. The same
//!   pilot, on a production cluster*), thus its result is a direction, not a
//!   throughput claim.
//! - Fairness: there is one input table, and each leg reads each column. The
//!   example does not run a query without an `INSERT` (Query Tracker limits a
//!   `SELECT` alone to its result rows). It also does not run a query with
//!   the query cache on (a query sent again starts no operations). The
//!   example prints the two memory limits: 640 MB for the query (576 MB fails
//!   on this cluster) and 512 MB for the worker. On `project`,
//!   `data_weight_per_job` is pinned, thus each leg runs the same number of
//!   jobs.
//! - Not enforced, on `wordcount`: the worker uses the default job count of
//!   the controller agent, and the specification of YQL asks for 1 GiB for
//!   each job (three map jobs and one). The corpus has 3 750 different words
//!   for each input size (the 5000 values of a draw, `VOCABULARY`, give 3 750
//!   different indexes), which helps a combiner. The query makes tokens with
//!   `Re2`.
//!   This corpus has spaces between words, thus `String::SplitToList` is
//!   possible and costs less.
//! - Not enforced, on `project`: the Skiff legs are a dynamic API and the
//!   YSON legs are a typed API, because Skiff has no typed rows. Thus no
//!   ratio between them is a format ratio.

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::thread::sleep;
use std::time::{Duration, Instant};

use ytsaurus_client::{
    Client, ClientError, Column, ColumnType, DataFormat, MapReduceSpec, MapSpec, Method,
    OperationFilter, Repeatable, SkiffFormat, SkiffSchema, SkiffSchemaRef, SkiffWireType,
    TableSchema, error_summary, yson_build,
};
use ytsaurus_yson::{YsonFormat, YsonNode, YsonValue, from_slice, to_vec};

/// The location where the comparison keeps its tables.
const BASE: &str = "//tmp/ytsaurus_rs_compare";

/// The location where `scripts/build-worker.sh` puts the workers.
const WORKER_DIR: &str = "target/x86_64-unknown-linux-musl/release-worker";

/// Pinned, thus each `project` leg runs the same number of jobs. `time/exec`
/// is a sum of jobs, and a job start costs ~640 ms on a local cluster. 1 GiB
/// is the value that the specification of YQL asks for. It puts a 16 MiB task
/// in one job.
const DATA_WEIGHT_PER_JOB: i64 = 1024 * 1024 * 1024;

/// The memory limit of each worker job. The query has a different limit, the
/// 640M that `PRAGMAS` sets.
const WORKER_MEMORY: i64 = 512 * 1024 * 1024;

/// The two pragmas are necessary. `yql_smoke.rs` shows the cause.
const PRAGMAS: &str = "PRAGMA yt.QueryCacheMode = \"disable\";\n\
                       PRAGMA yt.DefaultMemoryLimit = \"640M\";\n";

/// The states that a query does not go out of.
const TERMINAL: [&str; 3] = ["completed", "failed", "aborted"];

/// The maximum time to wait for one query.
const QUERY_TIMEOUT: Duration = Duration::from_secs(900);

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\nformat_compare failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), ClientError> {
    let client = Client::from_env()?;

    let mib = number("YT_COMPARE_MIB", 16);
    let rounds = number("YT_COMPARE_ROUNDS", 5).max(1);
    let task = std::env::var("YT_COMPARE_TASK").unwrap_or_else(|_| "wordcount".to_owned());

    client.remove_tree(BASE)?;
    client.create("map_node", BASE)?;

    let (input, mut legs) = match task.as_str() {
        "project" => prepare_project(&client, mib)?,
        "wordcount" => prepare_wordcount(&client, mib)?,
        other => {
            return Err(ClientError::Config(format!(
                "YT_COMPARE_TASK is \"wordcount\" or \"project\", not {other:?}"
            )));
        }
    };

    step("Correctness — the same computation, or nothing to time");
    for leg in &legs {
        let measure = run_leg(&client, &input, leg)?;
        println!("   {:<18} {}", leg.label, measure.describe());
    }

    // The example compares only the legs that calculate a result, with the
    // first of them.
    let results: Vec<&Leg> = legs.iter().filter(|leg| leg.produces_rows()).collect();
    match results.as_slice() {
        [] => println!("   no leg produces rows; nothing to compare"),
        [only] => {
            let rows = client.row_count(&only.output)?;
            if rows == 0 {
                return Err(ClientError::Config(format!(
                    "{} wrote no rows, so there is nothing to time",
                    only.label
                )));
            }
            println!("   {} wrote {rows} rows", only.label);
        }
        [first, rest @ ..] => {
            // The answer of wordcount is a map of words to counts. The
            // answer of project is the rows of the input.
            let rows = task == "project";
            let reference = answer(&client, &first.output, rows)?;
            for leg in rest {
                let other = answer(&client, &leg.output, rows)?;
                if let Some(reason) = reference.disagreement(&other) {
                    return Err(ClientError::Config(format!(
                        "{} disagrees with {}, so there is nothing to time: {reason}",
                        leg.label, first.label
                    )));
                }
            }
            println!(
                "   all {} computing legs agree, {}",
                results.len(),
                reference.describe()
            );
        }
    }

    step(&format!(
        "Timing — one warm-up, then {rounds} rounds, fastest counts"
    ));
    println!("   worker memory limit {WORKER_MEMORY} B, query pragma 640M");

    let mut lost = 0;
    for round in 0..=rounds {
        // Interleaved, thus each leg of a round gets the same cluster
        // conditions. A round that fails, for example when Query Tracker
        // does not keep its records, increments `lost` and does not end the
        // run.
        let measured = legs
            .iter()
            .map(|leg| run_leg(&client, &input, leg))
            .collect::<Result<Vec<_>, _>>();

        let measures = match measured {
            Ok(measures) => measures,
            Err(e) => {
                lost += 1;
                println!("   round {round} lost: {e}");
                continue;
            }
        };

        if round == 0 {
            println!("   warm-up discarded");
            continue;
        }
        for (leg, measure) in legs.iter_mut().zip(measures) {
            println!("   round {round}: {:<18} {}", leg.label, measure.describe());
            leg.runs.push(measure);
        }
    }

    if legs.iter().any(|leg| leg.runs.is_empty()) {
        return Err(ClientError::Config(
            "every round was lost; nothing to report".to_owned(),
        ));
    }

    step("Result");
    if lost > 0 {
        println!(
            "   {lost} round(s) lost to cluster failures; {} counted\n",
            legs[0].runs.len()
        );
    }
    report(&legs);
    println!("\n   Left at {BASE}; remove with: yt remove {BASE} --recursive");
    Ok(())
}

/// Uploads a worker. Returns an error before the upload if the worker binary
/// is not there.
fn upload(client: &Client, name: &str) -> Result<(), ClientError> {
    let local = format!("{WORKER_DIR}/{name}");
    if !std::path::Path::new(&local).exists() {
        return Err(ClientError::Config(format!(
            "{local} is missing; build it with: scripts/build-worker.sh {name}"
        )));
    }
    client.upload_worker(&local, &format!("{BASE}/{name}"))
}

/// `wordcount`: two worker mappers and the query, which all add counts for
/// the same words.
fn prepare_wordcount(client: &Client, mib: usize) -> Result<(String, Vec<Leg>), ClientError> {
    let input = format!("{BASE}/lines");

    step(&format!("Writing about {mib} MiB of text"));
    client.create_table(
        &input,
        &TableSchema::new([Column::new("text", ColumnType::String).required()]),
    )?;
    let lines = corpus(mib);
    let words: usize = lines.iter().map(|line| line.text.split(' ').count()).sum();
    client.write_table_rows(&input, lines.iter())?;
    println!(
        "   {} rows, {words} words, {} distinct",
        client.row_count(&input)?,
        distinct_words(&lines)
    );
    upload(client, "wordcount")?;

    Ok((
        input,
        vec![
            Leg::new(
                "worker, per row",
                Kind::WordCount("map"),
                format!("{BASE}/counts_rust"),
            ),
            Leg::new(
                "worker, combining",
                Kind::WordCount("map-combine"),
                format!("{BASE}/counts_combine"),
            ),
            Leg::new(
                "YQL",
                Kind::Query(wordcount_query),
                format!("{BASE}/counts_yql"),
            ),
        ],
    ))
}

/// `project`: the map of the pilot at three depths on one table. The stops
/// are different only in the depth to which they go into each row. Thus
/// their differences are the costs of framing, decoding and the work, by the
/// subtraction that `profile.rs` uses.
fn prepare_project(client: &Client, mib: usize) -> Result<(String, Vec<Leg>), ClientError> {
    let input = format!("{BASE}/events");

    step(&format!("Writing about {mib} MiB of access-log events"));
    client.create_table(&input, &events_schema())?;
    let events = events(mib);
    client.write_table_rows(&input, events.iter())?;
    println!(
        "   {} rows, {} MiB on the cluster",
        client.row_count(&input)?,
        client
            .get(&format!("{input}/@data_weight"))?
            .as_i64()
            .unwrap_or(0) as f64
            / (1024.0 * 1024.0)
    );
    upload(client, "sessionize")?;

    Ok((
        input,
        vec![
            Leg::new(
                "typed: frames",
                Kind::Depth("map-frames"),
                format!("{BASE}/project_frames"),
            ),
            Leg::new(
                "typed: decoded",
                Kind::Depth("map-parse"),
                format!("{BASE}/project_parse"),
            ),
            Leg::new(
                "typed: full",
                Kind::Depth("map-one"),
                format!("{BASE}/project_full"),
            ),
            Leg::new(
                "dynamic: decoded",
                Kind::Depth("map-parse-dynamic"),
                format!("{BASE}/project_parse_dyn"),
            ),
            Leg::new(
                "dynamic: full",
                Kind::Depth("map-one-dynamic"),
                format!("{BASE}/project_full_dyn"),
            ),
            Leg::new(
                "skiff: decoded",
                Kind::Skiff("map-parse-skiff"),
                format!("{BASE}/project_parse_skiff"),
            ),
            Leg::new(
                "skiff: full",
                Kind::Skiff("map-one-skiff"),
                format!("{BASE}/project_full_skiff"),
            ),
            Leg::new(
                "YQL",
                Kind::Query(project_query),
                format!("{BASE}/project_yql"),
            ),
        ],
    ))
}

/// The nine columns of `RawEvent` of `sessionize`. Byte columns are `String`,
/// not `Utf8`: the cluster does a check of `Utf8` values, and a user agent is
/// possibly not UTF-8.
fn events_schema() -> TableSchema {
    TableSchema::new([
        Column::new("user_id", ColumnType::String).required(),
        Column::new("timestamp", ColumnType::Int64).required(),
        Column::new("url", ColumnType::String).required(),
        Column::new("referer", ColumnType::String),
        Column::new("user_agent", ColumnType::String).required(),
        Column::new("status", ColumnType::Int64).required(),
        Column::new("bytes_sent", ColumnType::Uint64).required(),
        Column::new("is_mobile", ColumnType::Boolean).required(),
        Column::new("latency_ms", ColumnType::Double).required(),
    ])
}

/// One access-log event. By design, it is wide and its columns have different
/// types.
#[derive(serde::Serialize)]
struct EventRow {
    #[serde(with = "serde_bytes")]
    user_id: Vec<u8>,
    timestamp: i64,
    url: &'static str,
    referer: Option<&'static str>,
    #[serde(with = "serde_bytes")]
    user_agent: &'static [u8],
    status: i64,
    bytes_sent: u64,
    is_mobile: bool,
    latency_ms: f64,
}

/// Deterministic events, in the shape on which `profile.rs` measures the
/// pilot. The size is a measured ~122 bytes for each row. The code reads back
/// the actual weight and prints it.
fn events(mib: usize) -> Vec<EventRow> {
    /// Not UTF-8, as real user agents frequently are not.
    const AGENT: &[u8] = b"Mozilla/5.0 (\xff\xfe compatible) Gecko/20100101";
    const URLS: [&str; 4] = [
        "/index.html",
        "/search?q=ytsaurus&page=2",
        "/api/v1/items/48291",
        "/static/app.4f2c1d.js",
    ];

    let count = (mib * 1024 * 1024 / 122) as u64;
    (0..count)
        .map(|n| EventRow {
            user_id: format!("user-{:06}", n % 5_000).into_bytes(),
            timestamp: 1_767_225_600_000_000 + (n as i64) * 1_000_000,
            url: URLS[(n % 4) as usize],
            referer: if n % 3 == 0 {
                None
            } else {
                Some("https://example.com/from")
            },
            user_agent: AGENT,
            status: if n % 17 == 0 { 500 } else { 200 },
            bytes_sent: 1_024 + n % 100_000,
            is_mobile: n % 2 == 0,
            latency_ms: 12.5 + (n % 400) as f64 / 10.0,
        })
        .collect()
}

/// The cost of one side of one round.
struct Measure {
    /// Wall time as the launcher gets it, with the wait for the scheduler.
    wall: Duration,
    /// The `time/exec` of the cluster for all operations that this side ran.
    /// It is the wall time of each job with startup (~640 ms for each job
    /// locally), as a sum of the jobs.
    exec_ms: Option<i64>,
    /// `time/prepare`, which `time/exec` does not include.
    prepare_ms: Option<i64>,
    /// `time/total`: the value here that is nearest to the real cost of a
    /// job.
    total_ms: Option<i64>,
    /// `user_job/cpu/user`, where the cluster reports it. A local cluster
    /// does not.
    cpu_ms: Option<i64>,
    /// The number of cluster operations that this side used.
    operations: usize,
    input_bytes: Option<i64>,
    output_bytes: Option<i64>,
    /// Bytes through the input pipes of the job: the encoded stream itself.
    pipe_in_bytes: Option<i64>,
    /// Bytes through the output pipes of the job.
    pipe_out_bytes: Option<i64>,
    /// The same numbers for each job type. They show the stage that a total
    /// came from, for example rows that went through a shuffle.
    stages: Vec<Stage>,
}

/// What a leg does with the input.
enum Kind {
    /// `wordcount` as a MapReduce operation, with this mapper mode.
    WordCount(&'static str),
    /// `sessionize` as a map, with this command: one stop of the depth
    /// series.
    Depth(&'static str),
    /// The same, with the job I/O of the operation set to Skiff in the two
    /// directions.
    Skiff(&'static str),
    /// The same computation as a query, which this function makes.
    Query(fn(&str, &str) -> String),
}

/// One method to calculate the answer, and its cost in each round.
struct Leg {
    label: &'static str,
    kind: Kind,
    /// The table that this leg writes, thus the example can compare the
    /// outputs that are there.
    output: String,
    runs: Vec<Measure>,
}

impl Leg {
    fn new(label: &'static str, kind: Kind, output: String) -> Self {
        Self {
            label,
            kind,
            output,
            runs: Vec::new(),
        }
    }

    /// Returns `true` if the output table of this leg is a result to compare.
    /// The stops of the depth series with less depth write nothing.
    fn produces_rows(&self) -> bool {
        match self.kind {
            Kind::Depth(command) => command == "map-one" || command == "map-one-dynamic",
            Kind::Skiff(command) => command == "map-one-skiff",
            _ => true,
        }
    }
}

fn run_leg(client: &Client, input: &str, leg: &Leg) -> Result<Measure, ClientError> {
    match leg.kind {
        Kind::WordCount(mapper) => run_worker(client, input, &leg.output, mapper),
        Kind::Depth(command) => run_map(client, input, &leg.output, command, false),
        Kind::Skiff(command) => run_map(client, input, &leg.output, command, true),
        Kind::Query(build) => run_query(client, &build(input, &leg.output)),
    }
}

/// The nine columns of the input table as Skiff, written here a second time.
///
/// `crates/ytsaurus-job/examples/sessionize.rs` declares the format
/// independently. The two declarations must agree. The format is positional:
/// if two columns of one width change places, the job reads one as the other
/// without an error.
fn skiff_input() -> DataFormat {
    DataFormat::skiff(
        SkiffFormat::new(vec![SkiffSchemaRef::Inline(SkiffSchema::tuple([
            SkiffSchema::named("user_id", SkiffWireType::String32),
            SkiffSchema::named("timestamp", SkiffWireType::Int64),
            SkiffSchema::named("url", SkiffWireType::String32),
            SkiffSchema::named("referer", SkiffWireType::String32).optional(),
            SkiffSchema::named("user_agent", SkiffWireType::String32),
            SkiffSchema::named("status", SkiffWireType::Int64),
            SkiffSchema::named("bytes_sent", SkiffWireType::Uint64),
            SkiffSchema::named("is_mobile", SkiffWireType::Boolean),
            SkiffSchema::named("latency_ms", SkiffWireType::Double),
        ]))])
        .expect("the input schema is a valid Skiff format"),
    )
}

/// The columns that the mapper writes: the nine of the input without
/// `referer`, and `is_external`.
fn skiff_output() -> DataFormat {
    DataFormat::skiff(
        SkiffFormat::new(vec![SkiffSchemaRef::Inline(SkiffSchema::tuple([
            SkiffSchema::named("user_id", SkiffWireType::String32),
            SkiffSchema::named("timestamp", SkiffWireType::Int64),
            SkiffSchema::named("url", SkiffWireType::String32),
            SkiffSchema::named("user_agent", SkiffWireType::String32),
            SkiffSchema::named("status", SkiffWireType::Int64),
            SkiffSchema::named("bytes_sent", SkiffWireType::Uint64),
            SkiffSchema::named("is_mobile", SkiffWireType::Boolean),
            SkiffSchema::named("latency_ms", SkiffWireType::Double),
            SkiffSchema::named("is_external", SkiffWireType::Boolean),
        ]))])
        .expect("the output schema is a valid Skiff format"),
    )
}

/// One stop of the depth series: `sessionize` as a map operation, with
/// `data_weight_per_job` pinned to [`DATA_WEIGHT_PER_JOB`].
fn run_map(
    client: &Client,
    input: &str,
    output: &str,
    command: &str,
    skiff: bool,
) -> Result<Measure, ClientError> {
    client.remove_tree(output)?;
    client.create("table", output)?;

    let mut spec = MapSpec::new(format!("./sessionize {command}"), [input], [output])
        .with_local_file(format!("{BASE}/sessionize"))
        .with_memory_limit(WORKER_MEMORY)
        .with_raw("data_weight_per_job", yson_build::int(DATA_WEIGHT_PER_JOB));

    if skiff {
        spec = spec.with_formats(skiff_input(), skiff_output());
    }

    let started = Instant::now();
    let id = client.start_map(&spec)?;
    client.wait_for_operation(&id)?;
    let wall = started.elapsed();

    Ok(measure(client, wall, &[id]))
}

/// The part of one side that one job type has.
struct Stage {
    job_type: String,
    jobs: i64,
    exec_ms: i64,
    input_rows: i64,
    input_bytes: i64,
}

impl Measure {
    fn describe(&self) -> String {
        let exec = self
            .exec_ms
            .map_or_else(|| "no time/exec".to_owned(), |ms| format!("{ms} ms exec"));
        let cpu = self
            .cpu_ms
            .map_or_else(String::new, |ms| format!(", {ms} ms cpu"));
        format!(
            "{:.1}s wall, {exec}{cpu}, {} operation(s)",
            self.wall.as_secs_f64(),
            self.operations
        )
    }
}

/// The two worker legs of `wordcount`: the `wordcount` worker, with binary
/// YSON as input and output.
/// `mapper` is `map` (adds in a row) or `map-combine` (adds in the job). They
/// are different only in the quantity of data that goes through the shuffle.
fn run_worker(
    client: &Client,
    input: &str,
    output: &str,
    mapper: &str,
) -> Result<Measure, ClientError> {
    client.remove_tree(output)?;
    client.create("table", output)?;

    let spec = MapReduceSpec::new("./wordcount reduce", [input], [output], ["word"])
        .with_mapper(format!("./wordcount {mapper}"))
        .with_local_file(format!("{BASE}/wordcount"))
        .with_memory_limit(WORKER_MEMORY);

    let started = Instant::now();
    let id = client.start_map_reduce(&spec)?;
    client.wait_for_operation(&id)?;
    let wall = started.elapsed();

    Ok(measure(client, wall, &[id]))
}

/// The `YQL` leg of `wordcount`, the last of three: the same computation as
/// a query.
///
/// The worker splits on each byte that is not an ASCII letter, a digit or an
/// apostrophe. `Re2::FindAndConsume` finds the runs of that class. `COUNT(*)`
/// is a `Uint64` and the column of the worker is an `int64`, thus the `CAST`
/// is necessary.
///
/// **The capture group is necessary.** `FindAndConsume` returns the capture
/// groups. Without the parentheses, each row gives an empty list and the
/// query writes nothing.
fn wordcount_query(input: &str, output: &str) -> String {
    format!(
        "{PRAGMAS}\
         $tokens = Re2::FindAndConsume(\"([A-Za-z0-9']+)\");\n\
         INSERT INTO `{output}` WITH TRUNCATE\n\
         SELECT word, CAST(COUNT(*) AS Int64) AS count\n\
         FROM (SELECT $tokens(text) AS words FROM `{input}`)\n\
         FLATTEN LIST BY words AS word\n\
         GROUP BY word;"
    )
}

/// The `YQL` leg of `project`, the last of eight: the same map, as a query.
///
/// There are no groups, thus the query runs as one map operation, as each
/// worker leg does. Two operations are necessary for the wordcount query, and
/// 42 % of its time went to the second. The five rules are `validate` of
/// `sessionize`, and `is_external` is its referer test. This input has no
/// rejected rows.
fn project_query(input: &str, output: &str) -> String {
    format!(
        "{PRAGMAS}INSERT INTO `{output}` WITH TRUNCATE\n\
         SELECT user_id, `timestamp`, url, user_agent, status, bytes_sent,\n\
         \x20      is_mobile, latency_ms,\n\
         \x20      IF(referer IS NULL, false,\n\
         \x20         referer != \"\" AND NOT StartsWith(referer, \"/\")) AS is_external\n\
         FROM `{input}`\n\
         WHERE user_id != \"\" AND `timestamp` > 0\n\
         \x20 AND status >= 100 AND status <= 599\n\
         \x20 AND latency_ms >= 0.0 AND url != \"\";"
    )
}

/// The cause of a query that did not complete, in one line: the category and
/// the innermost cause, from `error_summary`. An error with code 0,
/// `{code=0;message=""}`, gives the summary `Some("")`. The function reports
/// it as no message, as the operation code of the crate does.
fn query_failure(state: &str, answer: &YsonValue) -> String {
    let cause = field_ref(answer, "error")
        .filter(|error| field_ref(error, "code").and_then(YsonValue::as_i64) != Some(0))
        .and_then(error_summary)
        .unwrap_or_else(|| "no message".to_owned());
    format!("the query {state}: {cause}")
}

fn run_query(client: &Client, query: &str) -> Result<Measure, ClientError> {
    assert!(
        query.contains("INSERT INTO"),
        "a query without an INSERT would be capped at Query Tracker's result \
         rows and would under-measure the output cost"
    );
    assert!(
        query.contains("QueryCacheMode = \"disable\""),
        "without the cache disabled a repeated query spawns no operations at \
         all, and the timing would be of a cache hit"
    );

    let params = yson_build::map([
        ("engine", yson_build::string("yql")),
        ("query", yson_build::string(query)),
    ]);

    let started = Instant::now();
    let body = client.raw_command(Method::Post, "start_query", &params, None)?;
    let id = field(&decode(&body, "start_query")?, "query_id")
        .as_ref()
        .and_then(text_of)
        .ok_or_else(|| ClientError::decode("start_query", "no query_id in the answer"))?;

    let deadline = Instant::now() + QUERY_TIMEOUT;
    loop {
        let body = client.raw_command_with(
            Method::Get,
            "get_query",
            &yson_build::map([("query_id", yson_build::string(&id))]),
            None,
            Repeatable::Freely,
            None,
        )?;
        let answer = decode(&body, "get_query")?;
        let state = field(&answer, "state")
            .as_ref()
            .and_then(text_of)
            .unwrap_or_default();

        if TERMINAL.contains(&state.as_str()) {
            let wall = started.elapsed();
            if state != "completed" {
                return Err(ClientError::Config(query_failure(&state, &answer)));
            }
            // YQL gives its operations the title
            // `YQL operation (<query id> by <user>)`, which the filter of
            // the cluster finds. One query is more than one operation. The
            // code adds their statistics.
            let operations = client.list_operations(&OperationFilter::new().with_substring(&id))?;
            let ids: Vec<String> = operations.operations.into_iter().map(|o| o.id).collect();
            return Ok(measure(client, wall, &ids));
        }

        if Instant::now() >= deadline {
            // The code aborts the query before it returns the error, thus a
            // query that runs does not load the next round. One try: the
            // code prints a failed abort, and the abort does not replace the
            // timeout error.
            let params = yson_build::map([("query_id", yson_build::string(&id))]);
            if let Err(e) = client.raw_command(Method::Post, "abort_query", &params, None) {
                println!("   could not abort the timed-out query {id}: {e}");
            }
            return Err(ClientError::Config(format!(
                "the query was still {state} after {}s",
                QUERY_TIMEOUT.as_secs()
            )));
        }
        sleep(Duration::from_millis(250));
    }
}

/// All the statistics that the scheduler gives for the operations of a side,
/// as sums.
fn measure(client: &Client, wall: Duration, ids: &[String]) -> Measure {
    // `None` when the statistics of one or more operations are not readable.
    // A sum without one operation is too small and looks correct.
    let total = |path: &str| {
        let mut sum = None;
        for id in ids {
            match client.job_statistic_sum(id, path) {
                Ok(Some(value)) => sum = Some(sum.unwrap_or(0) + value),
                Ok(None) => {}
                Err(_) => return None,
            }
        }
        sum
    };

    // The output volume has an index for each output table:
    // `data/output/0/data_weight`, not `data/output/data_weight`.
    let per_table = |path: &str, leaf: &str| {
        let mut sum = None;
        for id in ids {
            let Ok(statistics) = client.job_statistics(id) else {
                return None;
            };
            // The code goes down one component at a time: `field_ref` gets
            // one key, and it reads "data/output" as a key that contains a
            // slash.
            let mut subtree = &statistics;
            let mut found = true;
            for component in path.split('/') {
                match field_ref(subtree, component) {
                    Some(next) => subtree = next,
                    None => {
                        found = false;
                        break;
                    }
                }
            }
            if !found {
                continue;
            }
            let YsonNode::Map(indices) = &subtree.node else {
                continue;
            };
            for (name, index) in indices {
                // `user_job/pipes/output` has the `total` of the cluster
                // adjacent to its numeric descriptors. If the code adds
                // `total` also, the answer is two times the correct value.
                if name.as_slice() == b"total" {
                    continue;
                }
                for (_, (value, _)) in by_job_type_of(index, leaf) {
                    sum = Some(sum.unwrap_or(0) + value);
                }
            }
        }
        sum
    };

    let documents: Vec<YsonValue> = ids
        .iter()
        .filter_map(|id| client.job_statistics(id).ok())
        .collect();

    Measure {
        wall,
        exec_ms: total("time/exec"),
        // Not in `time/exec`. 656–752 ms for each job on a local cluster,
        // the same order as the exec time of a full stage.
        prepare_ms: total("time/prepare"),
        total_ms: total("time/total"),
        cpu_ms: total("user_job/cpu/user"),
        operations: ids.len(),
        input_bytes: total("data/input/data_weight"),
        output_bytes: per_table("data/output", "data_weight"),
        // The encoded stream through the pipes of the job: the one number
        // here that the wire format sets.
        pipe_in_bytes: total("user_job/pipes/input/bytes"),
        pipe_out_bytes: per_table("user_job/pipes/output", "bytes"),
        stages: fold_stages(&documents),
    }
}

/// The operations of a leg, as one row for each job type. The function has
/// no `Client`, thus the tests give it fixtures. The function adds `jobs` for
/// all operations from `time/exec` only. Each of the three statistics has the
/// same job count, thus a sum of all three is three times the count.
fn fold_stages(documents: &[YsonValue]) -> Vec<Stage> {
    let mut stages: BTreeMap<String, Stage> = BTreeMap::new();

    for statistics in documents {
        for (path, values) in [
            ("time/exec", by_job_type(statistics, "time/exec")),
            (
                "data/input/row_count",
                by_job_type(statistics, "data/input/row_count"),
            ),
            (
                "data/input/data_weight",
                by_job_type(statistics, "data/input/data_weight"),
            ),
        ] {
            for (job_type, (sum, count)) in values {
                let stage = stages.entry(job_type.clone()).or_insert_with(|| Stage {
                    job_type,
                    jobs: 0,
                    exec_ms: 0,
                    input_rows: 0,
                    input_bytes: 0,
                });
                match path {
                    "time/exec" => {
                        stage.exec_ms += sum;
                        stage.jobs += count;
                    }
                    "data/input/row_count" => stage.input_rows += sum,
                    _ => stage.input_bytes += sum,
                }
            }
        }
    }

    stages.into_values().collect()
}

/// One built-in statistic for each job type: `(sum, job count)` for each.
///
/// `Client::job_statistic_sum` adds the job types together. This function
/// keeps them apart. The tree has one level for each path component. Below
/// that, the keys to the aggregate are `$$` (built-in) or `$` (custom), a
/// state, and the job type.
fn by_job_type(statistics: &YsonValue, path: &str) -> BTreeMap<String, (i64, i64)> {
    let mut node = statistics;
    for component in path.split('/') {
        match field_ref(node, component) {
            Some(next) => node = next,
            None => return BTreeMap::new(),
        }
    }
    by_job_type_of(node, "")
}

/// As [`by_job_type`], from a subtree that the caller found. `leaf` is one
/// more component to go down first, or `""`. It is for
/// `data/output/<index>/data_weight`.
fn by_job_type_of(node: &YsonValue, leaf: &str) -> BTreeMap<String, (i64, i64)> {
    let node = if leaf.is_empty() {
        node
    } else {
        match field_ref(node, leaf) {
            Some(next) => next,
            None => return BTreeMap::new(),
        }
    };

    let Some(separated) = field_ref(node, "$$").or_else(|| field_ref(node, "$")) else {
        return BTreeMap::new();
    };
    let Some(completed) = field_ref(separated, "completed") else {
        return BTreeMap::new();
    };
    let YsonNode::Map(job_types) = &completed.node else {
        return BTreeMap::new();
    };

    job_types
        .iter()
        .filter_map(|(job_type, aggregate)| {
            let sum = field_ref(aggregate, "sum").and_then(YsonValue::as_i64)?;
            let count = field_ref(aggregate, "count")
                .and_then(YsonValue::as_i64)
                .unwrap_or(0);
            Some((String::from_utf8_lossy(job_type).into_owned(), (sum, count)))
        })
        .collect()
}

fn report(legs: &[Leg]) {
    row("", legs.iter().map(|leg| leg.label.to_owned()));

    let wall = |m: &Measure| Some(m.wall.as_millis() as i64);
    row(
        "wall, fastest",
        legs.iter().map(|leg| ms(fastest(&leg.runs, wall))),
    );
    row("wall, vs first", ratios(legs, wall));
    row(
        "wall, spread",
        legs.iter().map(|leg| spread(&leg.runs, wall)),
    );

    let exec = |m: &Measure| m.exec_ms;
    row(
        "time/exec, fastest",
        legs.iter().map(|leg| ms(fastest(&leg.runs, exec))),
    );
    row("time/exec, vs first", ratios(legs, exec));
    row(
        "time/exec, spread",
        legs.iter().map(|leg| spread(&leg.runs, exec)),
    );

    let cpu = |m: &Measure| m.cpu_ms;
    if legs.iter().any(|leg| fastest(&leg.runs, cpu).is_some()) {
        row(
            "job cpu, fastest",
            legs.iter().map(|leg| ms(fastest(&leg.runs, cpu))),
        );
        row("job cpu, vs first", ratios(legs, cpu));
    } else {
        println!("   job cpu               this cluster reports nothing under user_job/cpu");
    }

    row(
        "operations",
        legs.iter()
            .map(|leg| leg.runs.first().map_or(0, |m| m.operations).to_string()),
    );
    row(
        "bytes read",
        legs.iter()
            .map(|leg| bytes(leg.runs.first().and_then(|m| m.input_bytes))),
    );
    row(
        "bytes written",
        legs.iter()
            .map(|leg| bytes(leg.runs.first().and_then(|m| m.output_bytes))),
    );
    row(
        "pipe bytes in",
        legs.iter()
            .map(|leg| bytes(leg.runs.first().and_then(|m| m.pipe_in_bytes))),
    );
    row(
        "pipe bytes out",
        legs.iter()
            .map(|leg| bytes(leg.runs.first().and_then(|m| m.pipe_out_bytes))),
    );

    let total_time = |m: &Measure| m.total_ms;
    row(
        "time/total, fastest",
        legs.iter().map(|leg| ms(fastest(&leg.runs, total_time))),
    );
    row("time/total, vs first", ratios(legs, total_time));
    // Not in `time/exec`, and of the same order of magnitude.
    row(
        "time/prepare, extra",
        legs.iter()
            .map(|leg| ms(fastest(&leg.runs, |m| m.prepare_ms))),
    );

    // The time for each job type.
    for leg in legs {
        stage_table(leg.label, &leg.runs);
    }

    paired_ratios(legs);
    subtraction(legs);

    // The guard runs for each metric: the rounds have scatter, and a
    // difference smaller than the scatter is not a difference.
    guard(legs, "wall", wall);
    guard(legs, "time/exec", exec);
}

/// The cost of each layer of the depth series, by subtraction in pairs for
/// each round, as in `profile.rs`. The function drops a round with stops that
/// are not in sequence. If no round stays, the function reports no share.
fn subtraction(legs: &[Leg]) {
    let [frames, parse, full, ..] = legs else {
        return;
    };
    if frames.label != "typed: frames" {
        return;
    }

    let rounds = frames.runs.len().min(parse.runs.len()).min(full.runs.len());
    let mut decode = Vec::new();
    let mut work = Vec::new();
    let mut whole = Vec::new();
    let mut handed = Vec::new();
    for i in 0..rounds {
        let (Some(f), Some(p), Some(w)) = (
            frames.runs[i].exec_ms,
            parse.runs[i].exec_ms,
            full.runs[i].exec_ms,
        ) else {
            continue;
        };
        if f > p || p > w {
            println!(
                "\n   Round {} came out {f}, {p}, {w} ms — out of order, so it is dropped.",
                i + 1
            );
            continue;
        }
        handed.push(f);
        decode.push(p - f);
        work.push(w - p);
        whole.push(w);
    }

    if decode.is_empty() {
        println!(
            "\n   No round separated the stops. No decode share is reported — that is the\n   \
             refusal working, not a missing number."
        );
        return;
    }

    let mean = |values: &[i64]| values.iter().sum::<i64>() / values.len() as i64;
    let range = |values: &[i64]| {
        let (min, max) = (
            values.iter().min().copied().unwrap_or(0),
            values.iter().max().copied().unwrap_or(0),
        );
        format!("{min}–{max}")
    };
    let total = mean(&whole);
    let share = |part: i64| format!("{:.0} %", 100.0 * part as f64 / total as f64);

    println!(
        "\n   By subtraction, paired by round ({} of {} rounds usable):",
        decode.len(),
        rounds
    );
    for (name, values) in [
        ("being handed the rows", &handed),
        ("decoding them", &decode),
        ("validating and writing", &work),
        ("typed: full", &whole),
    ] {
        println!(
            "     {name:<24} {:>6} ms   {:>5}   (rounds {} ms)",
            mean(values),
            share(mean(values)),
            range(values)
        );
    }

    println!(
        "\n   Read the first bucket before the second: it is not framing, it is framing\n   \
         plus process start plus waiting for the first batch, and on this cluster that\n   \
         fixed part is several hundred milliseconds of any job. The decode share is a\n   \
         share of a denominator that large, measured in per-job wall time — the 30 %\n   \
         threshold in docs/benchmarking.md is stated over job CPU, which this cluster\n   \
         does not report at all."
    );
}

/// Each pair of legs, as the ratio that each round gave and not the ratio of
/// the minimums. Two legs of one round got the same cluster conditions, thus
/// their ratio is stable when the absolute numbers have scatter. A pair with
/// a sign that changes is not separable.
fn paired_ratios(legs: &[Leg]) {
    println!("\n   Paired by round, on time/exec — the ratio each round gave:");

    let mut unstable = 0usize;
    for (index, left) in legs.iter().enumerate() {
        for right in &legs[index + 1..] {
            let rounds = left.runs.len().min(right.runs.len());
            let mut ratios: Vec<f64> = Vec::new();
            for round in 0..rounds {
                if let (Some(l), Some(r)) = (left.runs[round].exec_ms, right.runs[round].exec_ms)
                    && l > 0
                {
                    ratios.push(r as f64 / l as f64);
                }
            }
            if ratios.is_empty() {
                continue;
            }

            let faster_left = ratios.iter().all(|ratio| *ratio > 1.0);
            let faster_right = ratios.iter().all(|ratio| *ratio < 1.0);
            if !faster_left && !faster_right {
                unstable += 1;
                continue;
            }

            // The report is "how much slower": the ratios are right divided
            // by left. Thus when the right leg is faster, the code inverts
            // each ratio.
            let mut sorted = ratios.clone();
            sorted.sort_by(|a, b| a.partial_cmp(b).expect("no NaN ratios"));
            if faster_right {
                sorted = sorted.iter().rev().map(|ratio| 1.0 / ratio).collect();
            }

            let (quicker, slower) = if faster_left {
                (left.label, right.label)
            } else {
                (right.label, left.label)
            };
            println!(
                "     {slower:<17} is {:.2}× {quicker:<17} ({:.2}–{:.2}, all {} rounds)",
                sorted[sorted.len() / 2],
                sorted[0],
                sorted[sorted.len() - 1],
                sorted.len()
            );
        }
    }

    if unstable > 0 {
        println!("     {unstable} pair(s) changed sign between rounds and are not separable.");
    }
}

fn row(label: &str, cells: impl IntoIterator<Item = String>) {
    let mut line = format!("   {label:<20}");
    for cell in cells {
        line.push_str(&format!("{cell:>17}"));
    }
    println!("{line}");
}

/// Each leg compared with the first, from the minimums.
///
/// On `project` the first leg is `typed: frames`, a stop that writes nothing.
/// Thus the column is relative to the framing floor. For a comparison of
/// two legs, `paired_ratios` is the source.
fn ratios(legs: &[Leg], of: impl Fn(&Measure) -> Option<i64> + Copy) -> Vec<String> {
    let base = fastest(&legs[0].runs, of);
    legs.iter()
        .map(|leg| match (base, fastest(&leg.runs, of)) {
            (Some(base), Some(value)) if base > 0 && value > 0 => {
                format!("{:.2}x", value as f64 / base as f64)
            }
            _ => String::new(),
        })
        .collect()
}

/// Prints a message when a difference between two legs is smaller than the
/// noise of its measurement.
fn guard(legs: &[Leg], metric: &str, of: impl Fn(&Measure) -> Option<i64> + Copy) {
    let noise = legs
        .iter()
        .map(|leg| scatter(&leg.runs, of))
        .max()
        .unwrap_or(0);

    let mut muddy = Vec::new();
    let mut pairs = 0usize;
    for (index, left) in legs.iter().enumerate() {
        for right in &legs[index + 1..] {
            let (Some(l), Some(r)) = (fastest(&left.runs, of), fastest(&right.runs, of)) else {
                continue;
            };
            pairs += 1;
            if (l - r).abs() < noise {
                muddy.push((left.label, right.label, (l - r).abs()));
            }
        }
    }

    if muddy.is_empty() {
        return;
    }

    // When a metric separates no pair, the function says so one time and not
    // for each pair. The wall time does this here: the poll loop of the
    // launcher quantizes it.
    if muddy.len() == pairs {
        println!(
            "\n   {metric}: no pair of legs differs by more than the scatter within one leg\n   \
             ({noise} ms). This metric separates nothing here; read another."
        );
        return;
    }

    for (left, right, gap) in muddy {
        println!(
            "\n   {metric}: {left} against {right} differ by {gap} ms, which is less than\n   \
             the scatter within one leg ({noise} ms). No measurable difference, not a winner."
        );
    }
}

fn fastest(runs: &[Measure], of: impl Fn(&Measure) -> Option<i64>) -> Option<i64> {
    runs.iter().filter_map(of).min()
}

/// The time and the rows of one leg for each stage, from its fastest round. A
/// stage that reads many more rows than the input has reads a shuffle.
fn stage_table(label: &str, runs: &[Measure]) {
    let Some(best) = runs
        .iter()
        .filter(|m| m.exec_ms.is_some())
        .min_by_key(|m| m.exec_ms.unwrap_or(i64::MAX))
    else {
        return;
    };
    if best.stages.is_empty() {
        return;
    }

    println!("\n   {label}, fastest round, by job type:");
    for stage in &best.stages {
        println!(
            "     {:<20} {:>7} ms  {:>12} rows  {:>9.1} MiB  ({} job(s))",
            stage.job_type,
            stage.exec_ms,
            stage.input_rows,
            stage.input_bytes as f64 / (1024.0 * 1024.0),
            stage.jobs
        );
    }
}

fn scatter(runs: &[Measure], of: impl Fn(&Measure) -> Option<i64> + Copy) -> i64 {
    let values: Vec<i64> = runs.iter().filter_map(of).collect();
    match (values.iter().min(), values.iter().max()) {
        (Some(min), Some(max)) => max - min,
        _ => 0,
    }
}

fn spread(runs: &[Measure], of: impl Fn(&Measure) -> Option<i64> + Copy) -> String {
    let values: Vec<i64> = runs.iter().filter_map(of).collect();
    match (values.iter().min(), values.iter().max()) {
        (Some(min), Some(max)) => format!("{min}-{max} ms"),
        _ => "-".to_owned(),
    }
}

fn ms(value: Option<i64>) -> String {
    value.map_or_else(|| "-".to_owned(), |ms| format!("{ms} ms"))
}

fn bytes(value: Option<i64>) -> String {
    value.map_or_else(
        || "-".to_owned(),
        |b| format!("{:.1} MiB", b as f64 / (1024.0 * 1024.0)),
    )
}

#[derive(serde::Serialize)]
struct Line {
    text: String,
}

#[derive(serde::Deserialize)]
struct Total {
    word: String,
    count: i64,
}

/// Deterministic ASCII text, with a skew, thus the word counts are not
/// uniform. The text is ASCII, thus the encoding cannot cause a difference
/// between the tokenizers of the worker and of the query.
fn corpus(mib: usize) -> Vec<Line> {
    const VOCABULARY: usize = 5000;
    let target = mib * 1024 * 1024;
    let mut lines = Vec::new();
    let mut written = 0usize;
    let mut seed = 0x5eed_1234_u64;
    let mut next = move || {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) as usize
    };

    while written < target {
        let mut text = String::with_capacity(96);
        for word in 0..12 {
            if word > 0 {
                text.push(' ');
            }
            // The square of the draw gives the skew: a small number of words
            // are common, and most are rare.
            let draw = next() % VOCABULARY;
            let index = (draw * draw) / VOCABULARY;
            text.push('w');
            text.push_str(&index.to_string());
        }
        written += text.len() + 1;
        lines.push(Line { text });
    }
    lines
}

fn distinct_words(lines: &[Line]) -> usize {
    let mut seen = std::collections::BTreeSet::new();
    for line in lines {
        for word in line.text.split(' ') {
            seen.insert(word);
        }
    }
    seen.len()
}

/// The result that a leg calculated, in the shape of the answer of the task.
enum Answer {
    /// wordcount: a map of words to counts, where the row sequence has no
    /// meaning.
    Counts(BTreeMap<String, i64>),
    /// The depth series: canonical row encodings. They are sorted, thus the
    /// table sequence has no meaning, and duplicate rows continue to count.
    Rows(Vec<Vec<u8>>),
}

impl Answer {
    fn describe(&self) -> String {
        match self {
            Self::Counts(counts) => format!("{} distinct words", counts.len()),
            Self::Rows(rows) => format!("{} rows", rows.len()),
        }
    }

    /// The first difference between two answers, or `None` if there is no
    /// difference.
    fn disagreement(&self, other: &Self) -> Option<String> {
        match (self, other) {
            (Self::Counts(left), Self::Counts(right)) => disagreement(left, right),
            (Self::Rows(left), Self::Rows(right)) => {
                if left.len() != right.len() {
                    return Some(format!("{} rows against {}", left.len(), right.len()));
                }
                left.iter()
                    .zip(right)
                    .position(|(a, b)| a != b)
                    .map(|index| format!("normalized row {index} differs"))
            }
            _ => Some("the two answers are not even the same shape".to_owned()),
        }
    }
}

fn answer(client: &Client, path: &str, rows: bool) -> Result<Answer, ClientError> {
    if rows {
        Ok(Answer::Rows(canonical_rows(
            client.read_table_rows::<YsonValue>(path)?,
        )?))
    } else {
        Ok(Answer::Counts(counts(client, path)?))
    }
}

/// Changes rows into a comparison key that does not change with the table
/// sequence. `YsonValue` keeps map keys in a `BTreeMap`, thus binary YSON
/// gives each row a canonical encoding. After a sort, the encodings compare
/// the outputs as multisets.
fn canonical_rows(rows: Vec<YsonValue>) -> Result<Vec<Vec<u8>>, ClientError> {
    let mut canonical = rows
        .into_iter()
        .map(|row| {
            to_vec(&row, YsonFormat::Binary).map_err(|e| {
                ClientError::decode(
                    "read_table",
                    format!("could not canonicalize a comparison row: {e}"),
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    canonical.sort_unstable();
    Ok(canonical)
}

fn counts(client: &Client, path: &str) -> Result<BTreeMap<String, i64>, ClientError> {
    Ok(client
        .read_table_rows::<Total>(path)?
        .into_iter()
        .map(|row| (row.word, row.count))
        .collect())
}

/// The first difference between the two tables, or `None` if there is no
/// difference.
fn disagreement(left: &BTreeMap<String, i64>, right: &BTreeMap<String, i64>) -> Option<String> {
    if left.len() != right.len() {
        return Some(format!(
            "{} distinct words against {}",
            left.len(),
            right.len()
        ));
    }
    for (word, count) in left {
        match right.get(word) {
            None => return Some(format!("{word:?} is missing from the query's output")),
            Some(other) if other != count => {
                return Some(format!("{word:?}: worker {count}, query {other}"));
            }
            Some(_) => {}
        }
    }
    None
}

fn decode(body: &[u8], command: &str) -> Result<YsonValue, ClientError> {
    from_slice(body, YsonFormat::Text).map_err(|e| {
        ClientError::decode(
            command,
            format!("{e}; body was {}", String::from_utf8_lossy(body)),
        )
    })
}

fn field(value: &YsonValue, key: &str) -> Option<YsonValue> {
    field_ref(value, key).cloned()
}

fn field_ref<'value>(value: &'value YsonValue, key: &str) -> Option<&'value YsonValue> {
    match &value.node {
        YsonNode::Map(entries) => entries.get(key.as_bytes()),
        _ => None,
    }
}

fn text_of(value: &YsonValue) -> Option<String> {
    match &value.node {
        YsonNode::String(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
        _ => None,
    }
}

fn number(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn step(what: &str) {
    println!("\n== {what}");
}

#[cfg(test)]
mod tests {
    use super::{Answer, canonical_rows, corpus, disagreement, fold_stages, query_failure};
    use std::collections::BTreeMap;
    use ytsaurus_yson::{YsonFormat, YsonNode, YsonValue, from_slice};

    fn parse(text: &str) -> YsonValue {
        from_slice(text.as_bytes(), YsonFormat::Text).expect("the fixture parses")
    }

    /// The statistics of one operation, in the shape of the scheduler answer.
    /// The levels are: the path, then `$$` for a built-in, then the job
    /// state, then the job type, then the aggregate.
    fn statistics(job_type: &str, jobs: i64, exec_ms: i64, rows: i64, bytes: i64) -> YsonValue {
        let leaf = |sum: i64| {
            format!("{{\"$$\"={{completed={{{job_type}={{sum={sum};count={jobs}}}}}}}}}")
        };
        parse(&format!(
            "{{time={{exec={}}};data={{input={{row_count={};data_weight={}}}}}}}",
            leaf(exec_ms),
            leaf(rows),
            leaf(bytes)
        ))
    }

    /// The job count of a leg is the sum for all operations, not the count of
    /// the last one. The counts are different, thus an assignment cannot pass
    /// accidentally. With one operation, as on `project`, an assignment and a
    /// sum agree.
    #[test]
    fn a_legs_job_count_is_every_operations() {
        let stages = fold_stages(&[
            statistics("map", 3, 900, 300_000, 30_000_000),
            statistics("map", 2, 500, 100_000, 10_000_000),
        ]);

        assert_eq!(stages.len(), 1);
        assert_eq!(stages[0].exec_ms, 1_400);
        assert_eq!(stages[0].input_rows, 400_000);
        assert_eq!(
            stages[0].jobs, 5,
            "five jobs ran; a leg's job count must not be one operation's"
        );
    }

    /// `jobs` comes from one statistic, not from all three: each has the same
    /// count for one operation.
    #[test]
    fn one_operations_three_statistics_vote_once_between_them() {
        let stages = fold_stages(&[statistics("map", 3, 900, 300_000, 30_000_000)]);
        assert_eq!(stages[0].jobs, 3, "one operation of three jobs is 3, not 9");
    }

    /// Operations with different job types stay in different rows.
    #[test]
    fn distinct_job_types_are_not_merged() {
        let stages = fold_stages(&[
            statistics("partition_map", 1, 2_100, 10, 20),
            statistics("sorted_reduce", 2, 3_396, 30, 40),
        ]);

        let names: Vec<&str> = stages.iter().map(|s| s.job_type.as_str()).collect();
        assert_eq!(names, ["partition_map", "sorted_reduce"]);
        assert_eq!((stages[0].jobs, stages[1].jobs), (1, 2));
    }

    /// The report of a failed query has its category and its cause, not only
    /// the innermost `Memory limit exceeded`.
    #[test]
    fn a_failed_query_is_reported_with_its_category_and_its_cause() {
        let answer = parse(
            r#"{state="failed";error={code=1;message="Failed to run query";
                attributes={host=localhost;pid=693};
                inner_errors=[{code=1;message="Execution";
                    inner_errors=[{code=1205;message="Memory limit exceeded"}]}]}}"#,
        );

        assert_eq!(
            query_failure("failed", &answer),
            "the query failed: Failed to run query: Memory limit exceeded"
        );
    }

    /// A document for a completed query is not a message.
    /// `{code=0;message=""}` gives the summary `Some("")`, which without the
    /// guard reads `the query aborted: `.
    #[test]
    fn a_zero_code_error_document_is_not_reported_as_a_cause() {
        let answer = parse(r#"{state="aborted";error={code=0;message="";attributes={}}}"#);
        assert_eq!(
            query_failure("aborted", &answer),
            "the query aborted: no message"
        );
    }

    #[test]
    fn a_failure_with_no_error_document_says_so() {
        assert_eq!(
            query_failure("aborted", &parse(r#"{state="aborted"}"#)),
            "the query aborted: no message"
        );
    }

    #[test]
    fn corpus_is_deterministic_and_roughly_the_size_asked_for() {
        let first = corpus(1);
        let second = corpus(1);
        let bytes: usize = first.iter().map(|line| line.text.len() + 1).sum();

        assert_eq!(first.len(), second.len());
        assert_eq!(first[0].text, second[0].text);
        assert!(
            (1024 * 1024..1024 * 1024 + 200).contains(&bytes),
            "generated {bytes} bytes for 1 MiB"
        );
    }

    #[test]
    fn disagreement_names_the_first_difference() {
        let left = BTreeMap::from([("a".to_owned(), 2), ("b".to_owned(), 1)]);
        let same = left.clone();
        let fewer = BTreeMap::from([("a".to_owned(), 2)]);
        let wrong = BTreeMap::from([("a".to_owned(), 2), ("b".to_owned(), 9)]);

        assert!(disagreement(&left, &same).is_none());
        assert_eq!(
            disagreement(&left, &fewer).as_deref(),
            Some("2 distinct words against 1")
        );
        assert_eq!(
            disagreement(&left, &wrong).as_deref(),
            Some("\"b\": worker 1, query 9")
        );
    }

    #[test]
    fn row_answers_ignore_table_order_but_preserve_duplicate_counts() {
        let row = |value| YsonValue {
            attributes: None,
            node: YsonNode::Int64(value),
        };
        let answer = |rows| Answer::Rows(canonical_rows(rows).expect("rows serialize"));

        let expected = answer(vec![row(1), row(2), row(2)]);
        let reordered = answer(vec![row(2), row(1), row(2)]);
        let different_multiplicity = answer(vec![row(1), row(1), row(2)]);

        assert!(expected.disagreement(&reordered).is_none());
        assert_eq!(
            expected.disagreement(&different_multiplicity).as_deref(),
            Some("normalized row 1 differs")
        );
    }
}
