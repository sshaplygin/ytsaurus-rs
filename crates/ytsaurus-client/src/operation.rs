//! [`Operation`] is a client and an ID that has the lifecycle commands of
//! [`Client`]. This module also has the filters and parameters of those
//! commands. This example attaches to an operation from a different process:
//!
//! ```no_run
//! # use ytsaurus_client::{Client, VanillaSpec, VanillaTask};
//! # let client = Client::from_env()?;
//! # let spec = VanillaSpec::new(VanillaTask::new("t", "sleep 60", 1));
//! let id = client.start_vanilla(&spec)?;
//! std::fs::write("run.id", &id)?; // survive a restart
//! // …later, in a process that did not start it:
//! let op = client.attach_operation(std::fs::read_to_string("run.id")?);
//! op.suspend(false)?;
//! op.resume()?;
//! op.wait()?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! Suspend is idempotent, and resume and complete are not. After the
//! scheduler releases an operation, each lifecycle command answers
//! `No such operation` (refer to
//! [The operation lifecycle](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#the-operation-lifecycle)).

use ytsaurus_yson::{YsonNode, YsonValue};

use crate::error::{ClientError, Result};
use crate::jobs::{JobInfo, field, text};
use crate::stream::ResponseReader;
use crate::{Client, yson_build};

/// An operation and its client, from [`Client::attach_operation`]. Each
/// method is the [`Client`] method of the same name with the ID supplied. A
/// drop of the handle does nothing, because an operation can continue after
/// the process that started it stops.
#[derive(Debug, Clone)]
pub struct Operation {
    client: Client,
    id: String,
}

impl Operation {
    pub(crate) fn new(client: Client, id: String) -> Self {
        Self { client, id }
    }

    /// The ID of the operation. The web UI shows it, and
    /// [`Client::attach_operation`] gets it.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The client through which this handle sends its commands.
    #[must_use]
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// The full operation document (refer to [`Client::get_operation`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn get(&self, attributes: &[&str]) -> Result<YsonValue> {
        self.client.get_operation(&self.id, attributes)
    }

    /// The current state, for example `running` or `completed`. A suspended
    /// operation also gives `running` (refer to [`Operation::suspended`] or
    /// [`Operation::status`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn state(&self) -> Result<String> {
        self.client.operation_state(&self.id)
    }

    /// Tells if the operation is suspended (refer to
    /// [`Client::operation_suspended`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn suspended(&self) -> Result<bool> {
        self.client.operation_suspended(&self.id)
    }

    /// The state and the suspension, in one request (refer to
    /// [`Client::operation_status`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn status(&self) -> Result<OperationStatus> {
        self.client.operation_status(&self.id)
    }

    /// Polls until the operation ends (refer to
    /// [`Client::wait_for_operation`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::OperationFailed`] if the last state is not
    /// `completed`.
    pub fn wait(&self) -> Result<()> {
        self.client.wait_for_operation(&self.id)
    }

    /// Stops the operation (refer to [`Client::abort_operation`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn abort(&self, reason: Option<&str>) -> Result<()> {
        self.client.abort_operation(&self.id, reason)
    }

    /// Suspends the operation (refer to [`Client::suspend_operation`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn suspend(&self, abort_running_jobs: bool) -> Result<()> {
        self.client.suspend_operation(&self.id, abort_running_jobs)
    }

    /// Lets a suspended operation run again (refer to
    /// [`Client::resume_operation`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Cluster`] with code 201 (`Operation is in "running"
    /// state`) if the operation was not suspended, or [`ClientError`] if the
    /// request gives an error.
    pub fn resume(&self) -> Result<()> {
        self.client.resume_operation(&self.id)
    }

    /// Ends the operation as `completed` (refer to
    /// [`Client::complete_operation`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Cluster`] (`No such operation`) on a second
    /// complete, or [`ClientError`] if the request gives an error.
    pub fn complete(&self) -> Result<()> {
        self.client.complete_operation(&self.id)
    }

    /// Changes scheduling parameters (refer to
    /// [`Client::update_operation_parameters`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error, and
    /// [`ClientError::Config`] if `parameters` is empty.
    pub fn update_parameters(&self, parameters: &OperationParameters) -> Result<()> {
        self.client
            .update_operation_parameters(&self.id, parameters)
    }

    /// The cause of the last state of the operation (refer to
    /// [`Client::operation_result_error`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn error(&self) -> Result<Option<String>> {
        self.client.operation_result_error(&self.id)
    }

    /// The jobs of the operation (refer to [`Client::list_jobs`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn jobs(&self, state: Option<&str>, limit: u32) -> Result<Vec<JobInfo>> {
        self.client.list_jobs(&self.id, state, limit)
    }

    /// One job of the operation (refer to [`Client::get_job`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn job(&self, job_id: &str) -> Result<JobInfo> {
        self.client.get_job(&self.id, job_id)
    }

    /// The input that a job read (refer to [`Client::get_job_input`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn job_input(&self, job_id: &str) -> Result<ResponseReader> {
        self.client.get_job_input(&self.id, job_id)
    }

    /// The text that a job wrote to stderr (refer to
    /// [`Client::get_job_stderr`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn job_stderr(&self, job_id: &str) -> Result<Vec<u8>> {
        self.client.get_job_stderr(&self.id, job_id)
    }

    /// The event log of the operation (refer to
    /// [`Client::list_operation_events`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn events(&self) -> Result<Vec<OperationEvent>> {
        self.client.list_operation_events(&self.id)
    }

    /// All that the scheduler recorded about the jobs (refer to
    /// [`Client::job_statistics`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn statistics(&self) -> Result<YsonValue> {
        self.client.job_statistics(&self.id)
    }

    /// The statistics that the jobs reported (refer to
    /// [`Client::custom_statistics`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn custom_statistics(&self) -> Result<YsonValue> {
        self.client.custom_statistics(&self.id)
    }

    /// The total of one custom statistic (refer to
    /// [`Client::statistic_sum`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn statistic_sum(&self, name: &str) -> Result<Option<i64>> {
        self.client.statistic_sum(&self.id, name)
    }

    /// The total of one built-in statistic (refer to
    /// [`Client::job_statistic_sum`]).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the request gives an error.
    pub fn job_statistic_sum(&self, path: &str) -> Result<Option<i64>> {
        self.client.job_statistic_sum(&self.id, path)
    }
}

/// One operation from [`Client::list_operations`]. [`Client::get_operation`]
/// reads the other data.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OperationInfo {
    /// Operation ID, in the form that each other command here uses.
    pub id: String,
    /// The operation type (`map`, `vanilla`, `sort`, …): the `type` of the
    /// cluster.
    pub kind: String,
    /// `running`, `completed`, `failed`, `aborted`, `pending`, …
    pub state: String,
    /// The user that started the operation.
    pub user: Option<String>,
    /// The start time, in the ISO 8601 form of the cluster.
    pub start_time: Option<String>,
    /// The end time. `None` before the operation ends.
    pub finish_time: Option<String>,
    /// Tells if the operation is suspended. `state` says `running` then.
    pub suspended: bool,
}

/// The state and the suspension, which [`Client::operation_status`] reads in
/// one request.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OperationStatus {
    /// `running`, `completed`, `failed`, `aborted`, `pending`, …
    pub state: String,
    /// Tells if the operation is suspended.
    pub suspended: bool,
}

/// The answer to [`Client::list_operations`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OperationList {
    /// The operations that agree with the filter.
    pub operations: Vec<OperationInfo>,
    /// Tells if more operations agreed with the filter than the limit
    /// permitted. A caller gets the next page with a different time window.
    pub incomplete: bool,
}

/// An event-log entry from `list_operation_events`. There are none without
/// an operations archive.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OperationEvent {
    /// The event, for example `started_running` or `incarnation_started`.
    pub event_type: String,
    /// The time of the event, in the ISO 8601 form of the cluster.
    pub timestamp: Option<String>,
    /// The incarnation, for an operation that the controller agent started
    /// again.
    pub incarnation: Option<String>,
}

/// The operations that [`Client::list_operations`] returns. The cluster
/// applies all the filters together. With no filter, the cluster answers with
/// its most recent operations, to a maximum of its limit.
///
/// ```
/// use ytsaurus_client::OperationFilter;
/// let mine = OperationFilter::new()
///     .with_user("robot-loader")
///     .with_state("running")
///     .with_limit(20);
/// ```
#[derive(Debug, Clone)]
pub struct OperationFilter {
    params: YsonValue,
}

impl Default for OperationFilter {
    fn default() -> Self {
        Self::new()
    }
}

impl OperationFilter {
    /// No filter.
    #[must_use]
    pub fn new() -> Self {
        Self {
            params: yson_build::empty_map(),
        }
    }

    fn set(mut self, key: &str, value: YsonValue) -> Self {
        yson_build::insert(&mut self.params, key, value);
        self
    }

    /// Only operations that this user started.
    #[must_use]
    pub fn with_user(self, user: impl AsRef<str>) -> Self {
        self.set("user", yson_build::string(user.as_ref()))
    }

    /// Only operations in this state: `running`, `completed`, `failed`, …
    #[must_use]
    pub fn with_state(self, state: impl AsRef<str>) -> Self {
        self.set("state", yson_build::string(state.as_ref()))
    }

    /// Only operations of this type.
    #[must_use]
    pub fn with_kind(self, kind: crate::OperationType) -> Self {
        self.set("type", yson_build::string(kind.as_str()))
    }

    /// Only operations in this pool.
    #[must_use]
    pub fn with_pool(self, pool: impl AsRef<str>) -> Self {
        self.set("pool", yson_build::string(pool.as_ref()))
    }

    /// Only operations in this pool tree.
    #[must_use]
    pub fn with_pool_tree(self, tree: impl AsRef<str>) -> Self {
        self.set("pool_tree", yson_build::string(tree.as_ref()))
    }

    /// Only operations with this text in the ID, alias, user or
    /// specification (`filter`).
    #[must_use]
    pub fn with_substring(self, text: impl AsRef<str>) -> Self {
        self.set("filter", yson_build::string(text.as_ref()))
    }

    /// Only operations that started at this time or after it. The time is
    /// ISO 8601 text, as in [`OperationInfo::start_time`]:
    /// `2026-08-06T09:21:23.534387Z`.
    #[must_use]
    pub fn with_from_time(self, time: impl AsRef<str>) -> Self {
        self.set("from_time", yson_build::string(time.as_ref()))
    }

    /// Only operations that started at this time or before it (refer to
    /// [`OperationFilter::with_from_time`]).
    #[must_use]
    pub fn with_to_time(self, time: impl AsRef<str>) -> Self {
        self.set("to_time", yson_build::string(time.as_ref()))
    }

    /// Only operations with failed jobs.
    #[must_use]
    pub fn with_failed_jobs(self, with_failed_jobs: bool) -> Self {
        self.set("with_failed_jobs", yson_build::boolean(with_failed_jobs))
    }

    /// Also searches the operations archive. The cluster finds there an
    /// operation that ended some time before. A local cluster has no archive.
    #[must_use]
    pub fn with_archive(self, include: bool) -> Self {
        self.set("include_archive", yson_build::boolean(include))
    }

    /// A maximum of this number of operations.
    #[must_use]
    pub fn with_limit(self, limit: u32) -> Self {
        self.set("limit", yson_build::int(i64::from(limit)))
    }

    /// Sets a filter that this builder does not have, for example
    /// `cursor_time`, `cursor_direction`, `include_counters`.
    #[must_use]
    pub fn with_raw(self, key: impl AsRef<str>, value: YsonValue) -> Self {
        self.set(key.as_ref(), value)
    }

    /// The filter in the form that `list_operations` uses.
    #[must_use]
    pub fn to_yson(&self) -> YsonValue {
        self.params.clone()
    }
}

/// The items that [`Client::update_operation_parameters`] changes on an
/// operation that runs: its pool and its share of the pool. All other items
/// are set at the start.
///
/// ```
/// use ytsaurus_client::OperationParameters;
/// // Move an operation into the pool served first, with twice the share.
/// let urgent = OperationParameters::new().with_pool("interactive").with_weight(2.0);
/// ```
#[derive(Debug, Clone)]
pub struct OperationParameters {
    params: YsonValue,
}

impl Default for OperationParameters {
    fn default() -> Self {
        Self::new()
    }
}

impl OperationParameters {
    /// Changes nothing until a method adds a change.
    #[must_use]
    pub fn new() -> Self {
        Self {
            params: yson_build::empty_map(),
        }
    }

    fn set(mut self, key: &str, value: YsonValue) -> Self {
        yson_build::insert(&mut self.params, key, value);
        self
    }

    /// Moves the operation into a different pool in each pool tree that it
    /// runs in. The key goes below
    /// `runtime_parameters/scheduling_options_per_pool_tree/<tree>` one time
    /// for each tree. [`OperationParameters::with_pool_in_tree`] names one
    /// tree.
    #[must_use]
    pub fn with_pool(self, pool: impl AsRef<str>) -> Self {
        self.set("pool", yson_build::string(pool.as_ref()))
    }

    /// Changes the share that the operation has of its pool: `1.0` is the
    /// default, and `2.0` is two times the default.
    #[must_use]
    pub fn with_weight(self, weight: f64) -> Self {
        self.set("weight", yson_build::double(weight))
    }

    /// Moves the operation into a different pool of one tree, and does not
    /// move it in the other trees. It adds to the entry of that tree and
    /// does not replace the entry. The update assigns, so the cluster resets
    /// a `weight` that is not in the entry.
    #[must_use]
    pub fn with_pool_in_tree(mut self, tree: impl AsRef<str>, pool: impl AsRef<str>) -> Self {
        let mut trees = map_or_empty(tree_options(&self.params));
        let mut options = map_or_empty(field(&trees, tree.as_ref()));

        yson_build::insert(&mut options, "pool", yson_build::string(pool.as_ref()));
        yson_build::insert(&mut trees, tree.as_ref(), options);
        yson_build::insert(&mut self.params, "scheduling_options_per_pool_tree", trees);
        self
    }

    /// Sets a parameter that this builder does not have, for example `acl`,
    /// `annotations`, `scheduling_tag_filter`.
    #[must_use]
    pub fn with_raw(self, key: impl AsRef<str>, value: YsonValue) -> Self {
        self.set(key.as_ref(), value)
    }

    /// Tells if this changes nothing. [`Client::update_operation_parameters`]
    /// refuses that, because the cluster answers 200 and does nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        match &self.params.node {
            YsonNode::Map(m) => m.is_empty(),
            _ => true,
        }
    }

    /// The parameters in the form that `update_operation_parameters` uses.
    #[must_use]
    pub fn to_yson(&self) -> YsonValue {
        self.params.clone()
    }
}

/// The `scheduling_options_per_pool_tree` that is in a parameters document.
fn tree_options(params: &YsonValue) -> Option<&YsonValue> {
    field(params, "scheduling_options_per_pool_tree")
}

/// The value if it is a YSON map, and an empty YSON map if it is not.
/// [`yson_build::insert`] panics on a value that is not a YSON map, and
/// `with_raw` can put each value below each key.
fn map_or_empty(value: Option<&YsonValue>) -> YsonValue {
    match value {
        Some(existing) if matches!(existing.node, YsonNode::Map(_)) => existing.clone(),
        _ => yson_build::empty_map(),
    }
}

/// Reads a `list_operations` response. Does not include an operation with no
/// ID. A response with no `operations` list is an error, not "no operations".
pub(crate) fn parse_operations(response: &YsonValue) -> Result<OperationList> {
    let Some(YsonNode::List(items)) = field(response, "operations").map(|ops| &ops.node) else {
        return Err(ClientError::Decode {
            command: "list_operations".to_owned(),
            reason: format!(
                "the answer carries no `operations` list: {}",
                // Truncated: a list of operations is large, with a correct
                // or an incorrect structure.
                crate::error::truncate(&format!("{:?}", response.node), 300)
            ),
        });
    };

    Ok(OperationList {
        operations: items.iter().filter_map(parse_operation).collect(),
        incomplete: flag(field(response, "incomplete")).unwrap_or(false),
    })
}

fn parse_operation(operation: &YsonValue) -> Option<OperationInfo> {
    let id = text(field(operation, "id")?)?;

    Some(OperationInfo {
        id,
        // `type`, and if not, `operation_type`, which API v4 also answers
        // with.
        kind: field(operation, "type")
            .and_then(text)
            // Also when `type` is there but does not decode.
            .or_else(|| field(operation, "operation_type").and_then(text))
            .unwrap_or_default(),
        state: field(operation, "state").and_then(text).unwrap_or_default(),
        user: field(operation, "authenticated_user").and_then(text),
        start_time: field(operation, "start_time").and_then(text),
        finish_time: field(operation, "finish_time").and_then(text),
        suspended: flag(field(operation, "suspended")).unwrap_or(false),
    })
}

/// Reads a `list_operation_events` response. It is a bare list as observed,
/// or `{events=[…]}`, because only the empty list was observed. All other
/// structures are an error, so an unknown structure cannot read as "no
/// events".
pub(crate) fn parse_events(response: &YsonValue) -> Result<Vec<OperationEvent>> {
    let items = match &response.node {
        YsonNode::List(items) => items,
        _ => match field(response, "events").map(|events| &events.node) {
            Some(YsonNode::List(items)) => items,
            _ => {
                return Err(ClientError::Decode {
                    command: "list_operation_events".to_owned(),
                    reason: format!(
                        "expected a list of events, or a dict holding one under \
                         `events`: {}",
                        crate::error::truncate(&format!("{:?}", response.node), 300)
                    ),
                });
            }
        },
    };
    Ok(items.iter().filter_map(parse_event).collect())
}

fn parse_event(event: &YsonValue) -> Option<OperationEvent> {
    Some(OperationEvent {
        event_type: text(field(event, "event_type")?)?,
        timestamp: field(event, "timestamp").and_then(text),
        incarnation: field(event, "incarnation").and_then(text),
    })
}

/// A boolean field. `None` if the field is absent or is not a boolean.
pub(crate) fn flag(value: Option<&YsonValue>) -> Option<bool> {
    match value?.node {
        YsonNode::Boolean(b) => Some(b),
        _ => None,
    }
}

// Readers of `get_operation`, as functions for the fixture test in `lib.rs`.

/// The `state` of a `get_operation` answer.
pub(crate) fn state_of(document: &YsonValue) -> Result<String> {
    match field(document, "state").map(|state| &state.node) {
        Some(YsonNode::String(bytes)) => Ok(String::from_utf8_lossy(bytes).into_owned()),
        other => Err(ClientError::Decode {
            command: "get_operation".to_owned(),
            reason: format!("state is missing or not a string: {other:?}"),
        }),
    }
}

/// Tells if a `get_operation` answer says that the operation is suspended.
/// An absent field is `false`, as in [`parse_operation`], because an archived
/// operation possibly does not have it. A field that is there and is not a
/// boolean is an error.
pub(crate) fn suspended_of(document: &YsonValue) -> Result<bool> {
    match field(document, "suspended") {
        None => Ok(false),
        Some(value) => flag(Some(value)).ok_or_else(|| ClientError::Decode {
            command: "get_operation".to_owned(),
            reason: format!("suspended is not a boolean: {:?}", value.node),
        }),
    }
}

/// The cause that an operation ended, from its `result`. `None` if the
/// operation completed with no error or if it runs.
pub(crate) fn result_error_of(document: &YsonValue) -> Option<String> {
    let error = field(document, "result").and_then(|result| field(result, "error"))?;

    // A success also has an error document, with code 0. The result for it
    // is not `Some("")`.
    if field(error, "code").and_then(YsonValue::as_i64) == Some(0) {
        return None;
    }

    crate::jobs::error_summary(error)
}

/// `progress/job_statistics`. It is an empty YSON map before the operation
/// runs a job.
pub(crate) fn statistics_of(document: &YsonValue) -> YsonValue {
    field(document, "progress")
        .and_then(|progress| field(progress, "job_statistics"))
        .cloned()
        .unwrap_or_else(yson_build::empty_map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ytsaurus_yson::{YsonFormat, from_slice, to_string};

    fn parse(text: &str) -> YsonValue {
        from_slice(text.as_bytes(), YsonFormat::Text).expect("valid YSON")
    }

    fn rendered(value: &YsonValue) -> String {
        to_string(value, YsonFormat::Text).expect("encodes")
    }

    /// A `list_operations` response from the local cluster, recorded with one
    /// operation in the `running` state and one completed operation.
    const LIST_OPERATIONS: &str = include_str!("../tests/fixtures/list_operations.yson");

    fn operations(text: &str) -> OperationList {
        parse_operations(&parse(text)).expect("a well-formed listing")
    }

    #[test]
    fn reads_a_list_captured_from_a_cluster() {
        let list = operations(LIST_OPERATIONS);

        assert_eq!(list.operations.len(), 2);
        assert!(!list.incomplete);

        let running = &list.operations[0];
        assert_eq!(running.id, "4f5a087b-aac92287-103e8-a74d2331");
        assert_eq!(running.kind, "vanilla");
        assert_eq!(running.state, "running");
        assert_eq!(running.user.as_deref(), Some("root"));
        assert!(running.start_time.is_some());
        assert_eq!(
            running.finish_time, None,
            "an operation that has not finished has no finish time, and that \
             must stay distinguishable from a time of zero"
        );

        let finished = &list.operations[1];
        assert_eq!(finished.state, "completed");
        assert!(finished.finish_time.is_some());
    }

    /// The cluster gives the suspension adjacent to the state, not in it. A
    /// suspended operation says `running`.
    #[test]
    fn suspension_is_read_from_its_own_field() {
        let list =
            operations(r#"{"operations"=[{"id"="a-b-c-d";"state"="running";"suspended"=%true}]}"#);
        assert_eq!(list.operations[0].state, "running");
        assert!(list.operations[0].suspended);
    }

    #[test]
    fn an_operation_without_an_id_is_dropped() {
        let list = operations(
            r#"{"operations"=[{"state"="running"};{"id"="a-b-c-d"}];"incomplete"=%true}"#,
        );
        assert_eq!(list.operations.len(), 1);
        assert_eq!(list.operations[0].id, "a-b-c-d");
        assert!(list.incomplete, "a truncated listing must say so");
    }

    /// The list that a supervisor reads to find if its own operation is
    /// alive. When this function cannot read an answer, it must say that. If
    /// the answer comes back as "the cluster is idle", the supervisor starts
    /// a duplicate.
    #[test]
    fn a_response_without_an_operation_list_is_an_error() {
        assert!(parse_operations(&parse(r#"{"operations"=#}"#)).is_err());
        assert!(parse_operations(&parse(r#""not a dict""#)).is_err());
        assert!(
            parse_operations(&parse(r#"{"operations"=[]}"#)).is_ok(),
            "an empty list is a cluster with nothing running, and stays Ok"
        );
    }

    #[test]
    fn the_type_falls_back_when_it_is_present_but_unreadable() {
        // `or_else` on the field stops when the field is there and does not
        // get to the fallback. `kind` is then empty for an operation that
        // the cluster named correctly with its other key.
        let list =
            operations(r#"{"operations"=[{"id"="a-b-c-d";"type"=#;"operation_type"="map"}]}"#);
        assert_eq!(list.operations[0].kind, "map");
    }

    /// The documented `TOperationEvent`: a timestamp, an event type, and the
    /// incarnation fields of an operation that its controller agent started
    /// again.
    #[test]
    fn reads_the_documented_event_list() {
        let events = parse_events(&parse(
            r#"[
                {"timestamp"="2026-08-06T09:21:23.534387Z";"event_type"="started_running"};
                {"timestamp"="2026-08-06T09:22:00.000000Z";"event_type"="incarnation_started";
                 "incarnation"="8fd0b4a1-…"};
            ]"#,
        ))
        .expect("a bare list is the shape the cluster sent");

        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event_type, "started_running");
        assert_eq!(events[0].incarnation, None);
        assert_eq!(events[1].incarnation.as_deref(), Some("8fd0b4a1-…"));
    }

    /// The local cluster answers with the bare list, and no other structure
    /// was observed here. The local cluster has no operations archive, so
    /// the list is always empty. An installation that has an archive
    /// possibly puts a wrapper around the list, so the client reads the two
    /// structures.
    #[test]
    fn an_enveloped_event_list_is_read_rather_than_dropped() {
        let events = parse_events(&parse(r#"{"events"=[{"event_type"="started_running"}]}"#))
            .expect("the enveloped shape is accepted too");
        assert_eq!(events.len(), 1, "an envelope must not read as no events");
    }

    /// A cluster with no operations archive answers with an empty list and
    /// not with an error. The local cluster does this.
    #[test]
    fn an_empty_event_list_is_not_a_failure() {
        assert!(
            parse_events(&parse("[]"))
                .expect("empty is fine")
                .is_empty()
        );
    }

    /// For this one command here, the structure of an answer that is not
    /// empty has no check against a cluster. An answer that has not one of
    /// the two structures must be an error. "No events" is the usual answer.
    /// Thus the caller cannot tell an incorrect structure that reads as "no
    /// events" from the usual answer.
    #[test]
    fn an_event_answer_of_neither_shape_is_an_error() {
        assert!(parse_events(&parse(r#"{"event_list"=[]}"#)).is_err());
        assert!(parse_events(&parse(r#""not a list""#)).is_err());
    }

    /// The comparison is with the full text, not with `contains`. These
    /// values are literals, so their text form is stable. The text writer
    /// removes the quotation marks from a string that looks like an
    /// identifier, and a `contains` check does not find that.
    #[test]
    fn a_filter_renders_the_keys_the_command_expects() {
        let filter = OperationFilter::new()
            .with_user("robot")
            .with_state("running")
            .with_kind(crate::OperationType::Merge)
            .with_limit(7);

        assert_eq!(
            rendered(&filter.to_yson()),
            "{limit=7;state=running;type=merge;user=robot}"
        );
    }

    #[test]
    fn setting_a_filter_twice_replaces_it() {
        let out = rendered(&OperationFilter::new().with_limit(1).with_limit(2).to_yson());
        assert_eq!(out, "{limit=2}");
    }

    #[test]
    fn parameters_render_pool_and_weight() {
        let out = rendered(
            &OperationParameters::new()
                .with_pool("fast")
                .with_weight(2.5)
                .to_yson(),
        );
        assert_eq!(
            out, "{pool=fast;weight=2.5}",
            "a weight is a double, and 2.5 must not arrive as an int: {out}"
        );
    }

    #[test]
    fn a_pool_can_be_set_for_one_tree_at_a_time() {
        let out = rendered(
            &OperationParameters::new()
                .with_pool_in_tree("default", "fast")
                .with_pool_in_tree("gpu", "research")
                .to_yson(),
        );
        assert_eq!(
            out, "{scheduling_options_per_pool_tree={default={pool=fast};gpu={pool=research}}}",
            "the second tree must not replace the first: {out}"
        );
    }

    /// `update_operation_parameters` assigns and does not merge. Thus an
    /// entry without a field here is without that field on the cluster too,
    /// and the answer is 200. The builder must add to the options of the
    /// tree and not replace them, for each source of the options.
    #[test]
    fn a_pool_is_added_to_what_the_tree_already_carries() {
        let out = rendered(
            &OperationParameters::new()
                .with_raw(
                    "scheduling_options_per_pool_tree",
                    yson_build::map([(
                        "default",
                        yson_build::map([("weight", yson_build::double(3.0))]),
                    )]),
                )
                .with_pool_in_tree("default", "fast")
                .to_yson(),
        );
        assert_eq!(
            out, "{scheduling_options_per_pool_tree={default={pool=fast;weight=3.0}}}",
            "the weight the caller set must survive: {out}"
        );
    }

    /// `with_raw` is the documented method for other parameters and accepts
    /// each value. Thus the builder cannot be sure of the structure of the
    /// value below a key. A value that is not a YSON map must not cause a
    /// panic in `yson_build::insert`.
    #[test]
    fn a_tree_option_that_is_not_a_dict_is_replaced_rather_than_panicked_on() {
        let out = rendered(
            &OperationParameters::new()
                .with_raw(
                    "scheduling_options_per_pool_tree",
                    yson_build::string("oops"),
                )
                .with_pool_in_tree("default", "fast")
                .to_yson(),
        );
        assert_eq!(
            out,
            "{scheduling_options_per_pool_tree={default={pool=fast}}}"
        );
    }

    #[test]
    fn an_empty_update_is_recognisable() {
        assert!(OperationParameters::new().is_empty());
        assert!(!OperationParameters::new().with_weight(1.0).is_empty());
    }
}
