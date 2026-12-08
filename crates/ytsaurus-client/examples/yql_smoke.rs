//! `yql_smoke`: phase 0 of `docs/format-comparison.md`. It runs YQL through
//! Query Tracker with `Client::raw_command`.
//!
//! It answers four questions about a cluster. It prints the response bodies,
//! and also the result that it got from them:
//!
//! 1. Does this installation run YQL?
//! 2. Which UDF modules does the agent load (`Re2`, `String`, `Unicode`)?
//!    This question comes before each step for which a table is necessary.
//!    Thus a table failure cannot remove the answer.
//! 3. How does a query refer to a table: a path alone, `USE <cluster>`, or a
//!    cluster-qualified path?
//! 4. Does an `INSERT` from table to table run, and where are the IDs of the
//!    operations that it starts?
//!
//! The exit code is not zero when a step of the gate fails. The answers
//! observed on `ghcr.io/ytsaurus/local:stable`, and the two pragmas in
//! `PRAGMAS`, are in `docs/format-comparison.md`, *Driving YQL* and
//! *Phase 0*.
//!
//! ```sh
//! tests/cluster-e2e/run_local_cluster.sh
//! export YT_PROXY=http://localhost:8000
//! cargo run -p ytsaurus-client --example yql_smoke
//!
//! # one query, whole answer printed
//! YT_YQL_QUERY='SELECT 1;' cargo run -p ytsaurus-client --example yql_smoke
//! ```
//!
//! With `YT_YQL_QUERY`, the example runs that one query and not the gate. The
//! tables stay in `//tmp/ytsaurus_rs_yql`. A conclusion, for example "the
//! answer has no operation ID", is correct only for a query that started
//! operations. `SELECT 1` runs in the agent, and the query cache answers a
//! query that the client sends again.

use std::process::ExitCode;
use std::thread::sleep;
use std::time::{Duration, Instant};

use ytsaurus_client::{
    Client, ClientError, Column, ColumnType, Method, OperationFilter, Repeatable, TableSchema,
    error_summary, yson_build,
};
use ytsaurus_yson::{YsonFormat, YsonNode, YsonValue, from_slice, to_string};

/// The location where this example works. The example does not remove it,
/// thus a person can examine it.
const BASE: &str = "//tmp/ytsaurus_rs_yql";

/// The text that goes before each query that uses a table.
///
/// Without the first pragma, the cache answers a query that the client sends
/// again, and the query starts no operations. Without the second pragma, the
/// `map_reduce` stage fails on its memory limit. 640M is the measured limit
/// (576M fails). It is near the default of YQL. Thus a worker in a comparison
/// with YQL keeps the 512 MB that the other examples use.
const PRAGMAS: &str = "PRAGMA yt.QueryCacheMode = \"disable\";\n\
                       PRAGMA yt.DefaultMemoryLimit = \"640M\";\n";

/// The maximum time to wait for one query. After this time, the example
/// aborts the query.
const QUERY_TIMEOUT: Duration = Duration::from_secs(300);

/// The states that a query does not go out of. Observed before these states:
/// `pending`, `running`, `completing`, `failing`. The example waits on an
/// unknown state.
const TERMINAL: [&str; 3] = ["completed", "failed", "aborted"];

fn main() -> ExitCode {
    match run() {
        Ok(true) => ExitCode::SUCCESS,
        // A gate that does not pass is an answer. The exit code reports it.
        Ok(false) => {
            eprintln!("\nthe YQL gate did not pass; see above for which step failed");
            ExitCode::FAILURE
        }
        Err(e) => {
            eprintln!("\nyql_smoke could not finish: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<bool, ClientError> {
    let client = Client::from_env()?;

    // One query, printed in full, without the gate.
    if let Ok(query) = std::env::var("YT_YQL_QUERY") {
        step("One query, verbatim");
        // The query goes through the same wait as the gate. Thus the example
        // does not report a cluster that starts as defective.
        wait_for_agent(&client)?;
        let outcome = run_query(&client, &query, true)?;
        return Ok(outcome.completed());
    }

    let mut answers: Vec<(&str, String)> = Vec::new();

    step("The cluster");
    let cluster = match client.get("//sys/@cluster_name") {
        Ok(value) => text_of(&value).unwrap_or_default(),
        Err(e) => {
            println!("   //sys/@cluster_name is unreadable: {e}");
            String::new()
        }
    };
    println!("   cluster_name = {cluster:?}");

    step("1. SELECT 1 — does this installation run YQL?");
    let trivial = match wait_for_agent(&client) {
        Ok(outcome) => outcome,
        Err(e) => {
            println!("   start_query itself failed: {e}");
            println!("\n   The gate stops here: no query engine to measure.");
            return Ok(false);
        }
    };
    if !trivial.completed() {
        println!("\n   The gate stops here: the cluster accepts queries but does not run them.");
        return Ok(false);
    }
    answers.push(("YQL runs", "yes".to_owned()));

    // This step comes before each step for which a table is necessary, thus
    // a table failure cannot remove the answer.
    step("2. Which UDF modules the agent loads");
    let mut loaded = Vec::new();
    for (module, query) in [
        (
            "Re2::FindAndConsume",
            "$m = Re2::FindAndConsume(\"[A-Za-z0-9']+\"); SELECT $m(\"a b-c\");",
        ),
        (
            "String::SplitToList",
            "SELECT String::SplitToList(\"a b c\", \" \");",
        ),
        (
            "Unicode::SplitToList",
            "SELECT Unicode::SplitToList(\"a b c\", \" \");",
        ),
    ] {
        match run_query(&client, query, false) {
            Ok(outcome) if outcome.completed() => {
                println!("   {module}: loaded");
                loaded.push(module);
            }
            Ok(outcome) => println!("   {module}: {}", outcome.summary()),
            Err(e) => println!("   {module}: {e}"),
        }
    }
    answers.push((
        "UDF modules loaded",
        if loaded.is_empty() {
            "none".to_owned()
        } else {
            loaded.join(", ")
        },
    ));

    step("3. How a table is referred to");
    let input = format!("{BASE}/lines");
    let output = format!("{BASE}/counts");
    if let Err(e) = prepare_input(&client, &input) {
        // Not `?`: the example also reports the answers that it has.
        println!("   could not prepare {input}: {e}");
        report(&answers);
        return Ok(false);
    }

    let qualified = format!("`{}.{input}`", cluster_or_guess(&cluster));
    let spellings: [(&str, String, &str); 3] = [
        ("bare path", String::new(), input.as_str()),
        (
            "USE <cluster>",
            format!("USE {};\n", cluster_or_guess(&cluster)),
            input.as_str(),
        ),
        ("cluster-qualified path", String::new(), qualified.as_str()),
    ];

    // The code keeps the two parts: `USE` is a prefix, and a qualified name
    // is the table expression itself.
    let mut working: Option<(String, String)> = None;
    for (name, prefix, table) in &spellings {
        let reference = if table.starts_with('`') {
            (*table).to_owned()
        } else {
            format!("`{table}`")
        };
        let query = format!("{PRAGMAS}{prefix}SELECT COUNT(*) AS n FROM {reference};");
        match run_query(&client, &query, false) {
            Ok(outcome) if outcome.completed() => {
                println!("   {name}: works");
                if working.is_none() {
                    working = Some((prefix.clone(), reference));
                }
            }
            Ok(outcome) => println!("   {name}: {}", outcome.summary()),
            Err(e) => println!("   {name}: {e}"),
        }
    }

    let Some((prefix, reference)) = working else {
        println!("\n   The gate stops here: no spelling of a table reference worked.");
        report(&answers);
        return Ok(false);
    };
    answers.push((
        "table reference",
        if prefix.is_empty() {
            format!("{reference}, no USE")
        } else {
            format!("{reference} after {}", prefix.trim_end())
        },
    ));

    step("4. INSERT INTO … SELECT …, and the operations it spawns");
    let insert = format!(
        "{PRAGMAS}{prefix}INSERT INTO `{output}` WITH TRUNCATE\n\
         SELECT text, CAST(COUNT(*) AS Int64) AS count\n\
         FROM {reference}\n\
         GROUP BY text;"
    );
    println!("{}", indent(&insert, "     "));

    let outcome = match run_query(&client, &insert, false) {
        Ok(outcome) => outcome,
        Err(e) => {
            println!("   start_query failed: {e}");
            report(&answers);
            return Ok(false);
        }
    };

    // The code reads the operations for a completed query and for a failed
    // query: a failed query can also start operations. The value stays a
    // `Result`, thus the example does not report a failed lookup as "the
    // query started no operations".
    let spawned = operations_of(&client, &outcome.id);
    match &spawned {
        Ok(found) if found.is_empty() => {
            println!("   list_operations found no operation for this query");
        }
        Ok(_) => {}
        Err(e) => println!("   list_operations failed: {e}"),
    }
    let answer = match &spawned {
        Ok(found) => format!(
            "{} — see the paths above for where the ids appear",
            found.len()
        ),
        Err(e) => format!("unknown — list_operations failed: {e}"),
    };
    let spawned = spawned.unwrap_or_default();
    for operation in &spawned {
        println!("   spawned {} {} {}", operation.0, operation.1, operation.2);
        // The search is by the value of the ID, not by a key name.
        let mentions = paths_mentioning(&outcome.answer, &operation.0);
        if mentions.is_empty() {
            println!("     not mentioned anywhere in the get_query answer");
        }
        for (path, value) in &mentions {
            println!("     get_query {path} = {}", clip(value, 120));
        }
    }
    answers.push(("operations per query", answer));

    if !outcome.completed() {
        println!("\n   The gate stops here: a table-to-table query does not run.");
        report(&answers);
        return Ok(false);
    }

    match client.row_count(&output) {
        Ok(rows) => println!("   {output} holds {rows} rows"),
        Err(e) => println!("   {output} is unreadable: {e}"),
    }

    step("Gate passed — the answers phase 1 needs");
    report(&answers);
    println!("\n   Left at {BASE}; remove with: yt remove {BASE} --recursive");
    Ok(true)
}

fn report(answers: &[(&str, String)]) {
    for (question, answer) in answers {
        println!("   {question}: {answer}");
    }
}

fn cluster_or_guess(cluster: &str) -> &str {
    if cluster.is_empty() {
        "primary"
    } else {
        cluster
    }
}

/// The result of one query.
struct Outcome {
    id: String,
    state: String,
    /// `true` if the wait ended before a terminal state. It is not a part of
    /// `state`, thus comparisons with `completed` stay accurate.
    timed_out: bool,
    answer: YsonValue,
    error: Option<Vec<String>>,
    /// The error document itself, for `error_summary`.
    error_tree: Option<YsonValue>,
}

impl Outcome {
    fn completed(&self) -> bool {
        self.state == "completed"
    }

    /// One line: the state, and the category and the innermost cause from
    /// [`ytsaurus_client::error_summary`]. `run_query` prints the full chain.
    fn summary(&self) -> String {
        let mut line = if self.timed_out {
            format!(
                "{} (gave up after {}s)",
                self.state,
                QUERY_TIMEOUT.as_secs()
            )
        } else {
            self.state.clone()
        };
        if let Some(cause) = self.error_tree.as_ref().and_then(error_summary) {
            line.push_str(" — ");
            line.push_str(&clip_str(&cause, 300));
        }
        line
    }
}

/// Starts a query and polls it until a terminal state.
///
/// The rule of the HTTP proxy reference: *"If the command has an input data
/// stream, then PUT. If the command is mutating, then POST. Otherwise GET."*
/// Thus `start_query` is a POST with `Repeatable::Never`, because a retry can
/// start a second query. `get_query` is a GET with `Repeatable::Freely`.
///
/// `verbose` prints the full last answer.
fn run_query(client: &Client, query: &str, verbose: bool) -> Result<Outcome, ClientError> {
    let params = yson_build::map([
        ("engine", yson_build::string("yql")),
        ("query", yson_build::string(query)),
    ]);
    let body = client.raw_command(Method::Post, "start_query", &params, None)?;
    let started = decode(&body, "start_query")?;
    if verbose {
        println!("   start_query answered {}", clip(&started, 400));
    }
    // Observed: the envelope is `{query_id=…}`. A body that is only a string
    // is an error.
    let id = field(&started, "query_id")
        .as_ref()
        .and_then(text_of)
        .ok_or_else(|| {
            ClientError::decode(
                "start_query",
                format!("no query_id in {}", clip(&started, 400)),
            )
        })?;
    println!("   query_id = {id}");

    let deadline = Instant::now() + QUERY_TIMEOUT;
    let mut last_state = String::new();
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
            .unwrap_or_else(|| "<no state>".to_owned());

        if state != last_state {
            println!("   state: {state}");
            last_state = state.clone();
        }

        // A terminal state is more important than the deadline.
        let terminal = TERMINAL.contains(&state.as_str());
        let timed_out = !terminal && Instant::now() >= deadline;
        if terminal || timed_out {
            let error_tree = field(&answer, "error");
            let error = error_tree
                .as_ref()
                .map(error_messages)
                .filter(|messages| !messages.is_empty());
            if state != "completed" {
                for message in error.iter().flatten() {
                    println!("   error: {}", clip_str(message, 500));
                }
            }
            if timed_out {
                println!(
                    "   giving up after {}s in state {state}",
                    QUERY_TIMEOUT.as_secs()
                );
                abort_query(client, &id);
            }
            if verbose {
                println!(
                    "   get_query answered:\n{}",
                    indent(&render(&answer), "     ")
                );
            }
            return Ok(Outcome {
                id,
                state,
                timed_out,
                answer,
                error,
                error_tree,
            });
        }

        sleep(Duration::from_millis(500));
    }
}

/// `SELECT 1`, with retries while the YQL agent starts.
///
/// A cluster that started or resumed a short time before answers `ping` in
/// seconds. It publishes `//sys/@cluster_name` after that, and registers its
/// YQL agent after that. In this interval, Query Tracker accepts a query and
/// fails it with
/// `YQL agent stage "production" is not found in cluster directory`. The
/// function waits only on that error, for twelve attempts with ten seconds
/// between them. Each other result is the answer.
fn wait_for_agent(client: &Client) -> Result<Outcome, ClientError> {
    const ATTEMPTS: usize = 12;
    const GAP: Duration = Duration::from_secs(10);

    for attempt in 1..=ATTEMPTS {
        let outcome = run_query(client, "SELECT 1;", attempt == ATTEMPTS)?;
        let still_starting = outcome
            .error
            .iter()
            .flatten()
            .any(|message| message.contains("is not found in cluster directory"));

        if !still_starting {
            return Ok(outcome);
        }
        println!("   the YQL agent has not registered yet; waiting ({attempt}/{ATTEMPTS})");
        sleep(GAP);
    }

    run_query(client, "SELECT 1;", true)
}

/// Stops a query that this program does not wait for. One try: the function
/// prints a failure and does not return it. POST and `Repeatable::Never`, as
/// for `start_query`.
fn abort_query(client: &Client, id: &str) {
    let params = yson_build::map([("query_id", yson_build::string(id))]);
    match client.raw_command(Method::Post, "abort_query", &params, None) {
        Ok(_) => println!("   aborted {id}"),
        Err(e) => println!("   could not abort {id}: {e}"),
    }
}

/// The operations that a query started: `(id, type, state)` for each.
///
/// YQL gives each operation that it starts the title
/// `YQL operation (<query id> by <user>)`. The `filter` of the cluster
/// searches the title, thus `Client::list_operations` finds the operations.
/// The code must read them immediately: a local cluster has no operations
/// archive.
fn operations_of(
    client: &Client,
    query_id: &str,
) -> Result<Vec<(String, String, String)>, ClientError> {
    let list = client.list_operations(&OperationFilter::new().with_substring(query_id))?;
    if list.incomplete {
        println!("   list_operations answered incomplete: there may be more");
    }
    Ok(list
        .operations
        .into_iter()
        .map(|operation| (operation.id, operation.kind, operation.state))
        .collect())
}

/// One small schematized table. A schema is necessary for YQL, and also for
/// the Skiff leg.
fn prepare_input(client: &Client, path: &str) -> Result<(), ClientError> {
    #[derive(serde::Serialize)]
    struct Line {
        text: String,
    }

    client.remove_tree(BASE)?;
    client.create("map_node", BASE)?;
    client.create_table(
        path,
        &TableSchema::new([Column::new("text", ColumnType::String).required()]),
    )?;
    client.write_table_rows(
        path,
        [
            Line {
                text: "the quick brown fox".to_owned(),
            },
            Line {
                text: "the quick brown fox".to_owned(),
            },
            Line {
                text: "jumps over the lazy dog".to_owned(),
            },
        ],
    )?;
    println!("   {path}: 3 rows, strict schema");
    Ok(())
}

/// The messages in a cluster error tree, with the outermost first. The
/// function does not read `attributes` (pids, thread names, trace ids).
fn error_messages(error: &YsonValue) -> Vec<String> {
    let mut found = Vec::new();
    collect_messages(error, &mut found);
    found
}

fn collect_messages(value: &YsonValue, found: &mut Vec<String>) {
    match &value.node {
        YsonNode::Map(entries) => {
            if let Some(message) = entries.get(b"message".as_slice()).and_then(text_of)
                && !message.is_empty()
            {
                found.push(message);
            }
            for (key, child) in entries {
                // `attributes` has no messages, only diagnostic data that
                // is not useful here.
                if key.as_slice() != b"attributes" {
                    collect_messages(child, found);
                }
            }
        }
        YsonNode::List(items) => {
            for child in items {
                collect_messages(child, found);
            }
        }
        _ => {}
    }
}

/// Each location in `value` with a string that contains `needle`, with its
/// path.
///
/// The search is by value and not by key name. The IDs are in `remoteId` and
/// `_id`, which a search for the word "operation" cannot find.
fn paths_mentioning(value: &YsonValue, needle: &str) -> Vec<(String, YsonValue)> {
    let mut found = Vec::new();
    walk(value, String::new(), needle, &mut found);
    found
}

fn walk(value: &YsonValue, path: String, needle: &str, found: &mut Vec<(String, YsonValue)>) {
    match &value.node {
        YsonNode::Map(entries) => {
            for (key, child) in entries {
                let key = String::from_utf8_lossy(key);
                let child_path = if path.is_empty() {
                    key.to_string()
                } else {
                    format!("{path}/{key}")
                };
                walk(child, child_path, needle, found);
            }
        }
        YsonNode::List(items) => {
            for (index, child) in items.iter().enumerate() {
                walk(child, format!("{path}[{index}]"), needle, found);
            }
        }
        YsonNode::String(bytes) => {
            if String::from_utf8_lossy(bytes).contains(needle) {
                found.push((path, value.clone()));
            }
        }
        _ => {}
    }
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
    match &value.node {
        YsonNode::Map(entries) => entries.get(key.as_bytes()).cloned(),
        _ => None,
    }
}

fn text_of(value: &YsonValue) -> Option<String> {
    match &value.node {
        YsonNode::String(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
        _ => None,
    }
}

fn render(value: &YsonValue) -> String {
    to_string(value, YsonFormat::Text).unwrap_or_else(|e| format!("<unrenderable: {e}>"))
}

fn clip(value: &YsonValue, limit: usize) -> String {
    clip_str(&render(value), limit)
}

fn clip_str(text: &str, limit: usize) -> String {
    if text.chars().count() > limit {
        format!("{}…", text.chars().take(limit).collect::<String>())
    } else {
        text.to_owned()
    }
}

fn indent(text: &str, prefix: &str) -> String {
    text.lines()
        .map(|line| format!("{prefix}{line}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn step(what: &str) {
    println!("\n== {what}");
}

#[cfg(test)]
mod tests {
    use super::{clip_str, error_messages, paths_mentioning};
    use ytsaurus_yson::{YsonFormat, from_slice};

    fn parse(text: &str) -> ytsaurus_yson::YsonValue {
        from_slice(text.as_bytes(), YsonFormat::Text).expect("the fixture parses")
    }

    /// The shape of the answer of a failed query: the categories are the
    /// outer errors and the cause is the innermost error. The attributes have
    /// a `host`, which is not a message although it looks almost the same as
    /// one.
    #[test]
    fn error_messages_keeps_the_cause_last() {
        let error = parse(
            "{code=1;message=\"Failed to run query\";\
             attributes={message=\"not a real message\";host=localhost};\
             inner_errors=[{code=1;message=\"Execution\";\
             inner_errors=[{code=1205;message=\"User job failed: Memory limit exceeded\"}]}]}",
        );

        assert_eq!(
            error_messages(&error),
            [
                "Failed to run query",
                "Execution",
                "User job failed: Memory limit exceeded",
            ]
        );
    }

    #[test]
    fn error_messages_skips_empty_ones() {
        // A completed query answers with `error={code=0;message=""}`, which
        // must not read as an error with an empty message.
        assert!(error_messages(&parse("{code=0;message=\"\";attributes={}}")).is_empty());
    }

    /// The IDs are in `remoteId` and `_id`. A search for the word
    /// "operation" does not find these keys.
    #[test]
    fn paths_mentioning_finds_an_id_under_any_key() {
        let answer = parse(
            "{progress={yql_progress={\"11\"={remoteId=\"localhost:80/op-7\"};\
             \"1\"={remoteId=\"\"}};\
             yql_statistics={yt={\"11\"={_id=\"op-7\"}}}}}",
        );

        let paths: Vec<String> = paths_mentioning(&answer, "op-7")
            .into_iter()
            .map(|(path, _)| path)
            .collect();

        assert_eq!(
            paths,
            [
                "progress/yql_progress/11/remoteId",
                "progress/yql_statistics/yt/11/_id",
            ]
        );
    }

    #[test]
    fn paths_mentioning_answers_nothing_when_the_id_is_absent() {
        assert!(paths_mentioning(&parse("{progress={yql_plan={}}}"), "op-7").is_empty());
    }

    #[test]
    fn clip_str_counts_characters_not_bytes() {
        // A clip that counts bytes splits the multi-byte character and
        // causes a panic.
        assert_eq!(clip_str("ошибка", 3), "оши…");
        assert_eq!(clip_str("short", 10), "short");
    }
}
