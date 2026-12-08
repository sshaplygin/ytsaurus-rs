//! Diagnostics at the job level. A failed operation gives only a category,
//! and the cause is in the text that its jobs wrote. `list_jobs` names the
//! failed jobs and `get_job_stderr` returns their stderr
//! ([command reference](https://ytsaurus.tech/docs/en/api/commands)).

use ytsaurus_yson::{YsonNode, YsonValue};

/// One job of an operation, as `list_jobs` gives it. It has sufficient data
/// to name the job and to tell why the job failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct JobInfo {
    /// Job ID, in the form that
    /// [`Client::get_job_stderr`](crate::Client::get_job_stderr) uses.
    pub id: String,
    /// Job state: `failed`, `completed`, `running`, `aborted`, …
    pub state: String,
    /// The exec node that ran the job, as `host:port`.
    pub address: Option<String>,
    /// The error that stopped the job, as one line.
    pub error: Option<String>,
    /// The quantity of stderr that the cluster says it saved. It is a hint,
    /// not a length: a local cluster gave `1` for some hundred bytes. `None`
    /// if the answer does not have the field.
    pub stderr_size: Option<u64>,
}

/// A failed job and the text that it wrote, which
/// [`ClientError::OperationFailed`](crate::ClientError::OperationFailed)
/// contains.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct JobFailure {
    /// Job ID, for `get_job_stderr` or the web UI.
    pub id: String,
    /// The exec node that ran the job, as `host:port`.
    pub address: Option<String>,
    /// The error that stopped the job, as one line.
    pub error: Option<String>,
    /// The end of the stderr of the job, with a limit on its length and a
    /// lossy decoding.
    pub stderr: Option<String>,
}

/// Reads the `jobs` list of a `list_jobs` response. Does not include a job
/// with no ID.
pub(crate) fn parse_jobs(jobs: &YsonValue) -> Vec<JobInfo> {
    let YsonNode::List(items) = &jobs.node else {
        return Vec::new();
    };
    items.iter().filter_map(parse_job).collect()
}

/// Reads one job from `list_jobs` or from `get_job`. `get_job` answers with
/// no wrapper and gives the ID the name `job_id`.
pub(crate) fn parse_job(job: &YsonValue) -> Option<JobInfo> {
    let id = text(field(job, "id").or_else(|| field(job, "job_id"))?)?;

    Some(JobInfo {
        id,
        state: field(job, "state").and_then(text).unwrap_or_default(),
        address: field(job, "address").and_then(text),
        error: field(job, "error").and_then(error_summary),
        stderr_size: field(job, "stderr_size").and_then(count),
    })
}

/// Changes a YTsaurus error document to one line. The line has the outer
/// message, which is a category, and the innermost message of
/// `inner_errors`, which is the cause. This function is for an answer of
/// [`Client::raw_command`](crate::Client::raw_command). The client makes
/// [`JobInfo::error`] and the operation errors with the same procedure.
///
/// Returns `None` when the document has no `message`.
/// `{code=0;message=""}` gives `Some("")`.
///
/// # Examples
///
/// ```
/// use ytsaurus_client::error_summary;
/// use ytsaurus_yson::{YsonFormat, from_slice};
/// let answer = br#"{code=1;message="Failed to run query";
///     attributes={host=localhost;pid=693};
///     inner_errors=[{code=1;message="Execution";
///         inner_errors=[{code=1205;message="Memory limit exceeded"}]}]}"#;
/// let error = from_slice(answer, YsonFormat::Text).expect("the fixture parses");
///
/// assert_eq!(
///     error_summary(&error).as_deref(),
///     Some("Failed to run query: Memory limit exceeded"),
/// );
/// ```
pub fn error_summary(error: &YsonValue) -> Option<String> {
    let top = text(field(error, "message")?)?;
    match innermost_message(error) {
        Some(inner) if inner != top => Some(format!("{top}: {inner}")),
        _ => Some(top),
    }
}

fn innermost_message(error: &YsonValue) -> Option<String> {
    let YsonNode::List(inner) = &field(error, "inner_errors")?.node else {
        return None;
    };
    let first = inner.first()?;
    innermost_message(first).or_else(|| field(first, "message").and_then(text))
}

/// An entry of a YSON map, without the panic that the `Index` of `YsonValue`
/// gives.
pub(crate) fn field<'a>(value: &'a YsonValue, key: &str) -> Option<&'a YsonValue> {
    match &value.node {
        YsonNode::Map(m) => m.get(key.as_bytes()),
        _ => None,
    }
}

/// A string field. YSON strings are byte strings, so the decoding is lossy.
/// The function does not refuse a name that the cluster accepts.
pub(crate) fn text(value: &YsonValue) -> Option<String> {
    match &value.node {
        YsonNode::String(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
        _ => None,
    }
}

/// A byte count. It is unsigned on the wire, and this function also accepts
/// a signed value.
fn count(value: &YsonValue) -> Option<u64> {
    match value.node {
        YsonNode::Int64(v) => u64::try_from(v).ok(),
        YsonNode::Uint64(v) => Some(v),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ytsaurus_yson::{YsonFormat, from_slice};

    fn parse(text: &str) -> YsonValue {
        from_slice(text.as_bytes(), YsonFormat::Text).expect("valid YSON")
    }

    /// The structure of the response from the command reference, with only
    /// the fields that this client reads.
    const LIST_JOBS_RESPONSE: &str = r#"{
        "jobs" = [
            {
                "id" = "55aff293-7ef14284-3fe0384-3e07";
                "type" = "map";
                "state" = "failed";
                "address" = "hostname.net:9012";
                "fail_context_size" = 973230u;
                "stderr_size" = 1024u;
                "error" = {
                    "code" = 1205;
                    "message" = "User job failed";
                    "inner_errors" = [
                        {
                            "code" = 10000;
                            "message" = "Process exited with code 101";
                        };
                    ];
                };
            };
            {
                "id" = "69ae20a7-887b25ab-3fe0384-3cff";
                "type" = "map";
                "state" = "running";
                "address" = "hostname.net:9012";
            };
        ];
        "state_counts" = {"running" = 1; "failed" = 1};
    }"#;

    #[test]
    fn reads_the_documented_list_jobs_response() {
        let response = parse(LIST_JOBS_RESPONSE);
        let jobs = parse_jobs(field(&response, "jobs").expect("has jobs"));

        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[0].id, "55aff293-7ef14284-3fe0384-3e07");
        assert_eq!(jobs[0].state, "failed");
        assert_eq!(jobs[0].address.as_deref(), Some("hostname.net:9012"));
        assert_eq!(jobs[0].stderr_size, Some(1024));
        assert_eq!(
            jobs[0].error.as_deref(),
            Some("User job failed: Process exited with code 101")
        );

        // A job in the `running` state has no error and no saved stderr.
        // The difference between `None` and "the cluster saved nothing"
        // must stay clear to the caller.
        assert_eq!(jobs[1].state, "running");
        assert_eq!(jobs[1].error, None);
        assert_eq!(jobs[1].stderr_size, None);
    }

    /// A `list_jobs` response from the local cluster, recorded after a run
    /// of `cargo run -p ytsaurus-client --example diagnose`. The structure
    /// before this constant is from the reference. This constant is the
    /// response that a cluster sends, which is different. It has
    /// `attributes` maps with many `u64` values, a `cypress_job_count` that
    /// is an entity, and a `brief_statistics` that has YSON attributes.
    const CAPTURED: &str = include_str!("../tests/fixtures/list_jobs_failed.yson");

    #[test]
    fn reads_a_response_captured_from_a_cluster() {
        let response = parse(CAPTURED);
        let jobs = parse_jobs(field(&response, "jobs").expect("has jobs"));

        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].id, "3dc650de-c17d51d2-10384-1000001");
        assert_eq!(jobs[0].state, "failed");
        assert_eq!(jobs[0].address.as_deref(), Some("localhost:24403"));
        assert_eq!(
            jobs[0].error.as_deref(),
            Some("User job failed: Process terminated by signal 6"),
            "the signal is the whole point — signal 6 is a Rust panic under \
             panic=abort, and only the inner error names it"
        );

        // The cluster gave one byte, and the stderr of the job had some
        // hundred bytes. For that cause the client always asks for stderr.
        assert_eq!(jobs[0].stderr_size, Some(1));
    }

    /// A `get_job` answer from the local cluster. It has two important
    /// differences from a `list_jobs` entry: it has no `{jobs=[…]}` around
    /// it, and the ID has the name `job_id`.
    const GET_JOB: &str = include_str!("../tests/fixtures/get_job.yson");

    #[test]
    fn reads_a_single_job_captured_from_a_cluster() {
        let job = parse_job(&parse(GET_JOB)).expect("the answer names a job");

        assert_eq!(job.id, "c1b61a6-156b50eb-10384-1000001");
        assert_eq!(job.state, "running");
        assert_eq!(job.address.as_deref(), Some("localhost:24403"));
        assert_eq!(
            job.error, None,
            "a job that has not failed has no error to report"
        );
    }

    #[test]
    fn an_answer_that_names_no_job_is_not_a_job() {
        assert!(parse_job(&parse(r#"{"state"="running"}"#)).is_none());
    }

    #[test]
    fn a_job_without_an_id_is_dropped() {
        let response = parse(r#"{"jobs" = [{"state" = "failed"}; {"id" = "a-b-c-d"}]}"#);
        let jobs = parse_jobs(field(&response, "jobs").expect("has jobs"));

        assert_eq!(jobs.len(), 1, "the entry with no id must not be reported");
        assert_eq!(jobs[0].id, "a-b-c-d");
    }

    #[test]
    fn a_response_without_a_job_list_yields_nothing() {
        assert!(parse_jobs(&parse(r#"{"jobs" = #}"#)["jobs"]).is_empty());
        assert!(parse_jobs(&parse(r#""not a list""#)).is_empty());
    }

    #[test]
    fn the_summary_reaches_the_innermost_message() {
        let error = parse(
            r#"{
                "message" = "Operation failed";
                "inner_errors" = [
                    {
                        "message" = "User job failed";
                        "inner_errors" = [{"message" = "Process exited with code 1"}];
                    };
                ];
            }"#,
        );
        assert_eq!(
            error_summary(&error).as_deref(),
            Some("Operation failed: Process exited with code 1")
        );
    }

    #[test]
    fn a_flat_error_is_not_repeated() {
        let error = parse(r#"{"message" = "User job failed"; "inner_errors" = []}"#);
        assert_eq!(error_summary(&error).as_deref(), Some("User job failed"));
    }

    #[test]
    fn an_error_without_a_message_has_no_summary() {
        assert_eq!(error_summary(&parse(r#"{"code" = 1}"#)), None);
    }

    #[test]
    fn a_non_utf8_field_is_kept_lossily() {
        // The cluster accepts this job address, but Rust does not accept it
        // as a `&str`. If the client removes the job because of the address,
        // the caller does not get the failed job.
        let job = YsonValue {
            attributes: None,
            node: YsonNode::Map(
                [
                    (b"id".to_vec(), string_value(b"a-b-c-d")),
                    (b"address".to_vec(), string_value(&[0xFF, 0xFE])),
                ]
                .into_iter()
                .collect(),
            ),
        };

        let parsed = parse_job(&job).expect("an id is all it takes");
        assert_eq!(parsed.address.as_deref(), Some("\u{FFFD}\u{FFFD}"));
    }

    fn string_value(bytes: &[u8]) -> YsonValue {
        YsonValue {
            attributes: None,
            node: YsonNode::String(bytes.to_vec()),
        }
    }

    #[test]
    fn a_signed_byte_count_is_accepted_and_a_negative_one_is_not() {
        assert_eq!(count(&parse("1024")), Some(1024));
        assert_eq!(count(&parse("1024u")), Some(1024));
        assert_eq!(count(&parse("-1")), None);
        assert_eq!(count(&parse(r#""1024""#)), None);
    }
}
