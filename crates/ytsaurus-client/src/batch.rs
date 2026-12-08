//! More than one command in one round trip: the command
//! [`execute_batch`](https://ytsaurus.tech/docs/en/api/commands#execute_batch)
//! of the cluster. The two official clients also have it.
//!
//! [`BatchRequest`] makes a batch. [`Client::execute_batch`] sends it and
//! answers with a `Result` for each part.
//!
//! [`Client::execute_batch`]: crate::Client::execute_batch

use ytsaurus_yson::{YsonFormat, YsonNode, YsonValue, to_string};

use crate::error::{ClientError, Result};
use crate::retry::Repeatable;
use crate::schema::TableSchema;
use crate::yson_build;

/// The `concurrency` that the cluster uses when the client sends none:
/// `Default(50)` in `TExecuteBatchCommand::Register`
/// ([`etc_commands.cpp`](https://github.com/ytsaurus/ytsaurus/blob/main/yt/yt/client/driver/etc_commands.cpp)),
/// and the fallback of the C++ SDK. The default part size comes from it.
const DEFAULT_CONCURRENCY: i64 = 50;

/// The number of parts for each HTTP request for each unit of concurrency,
/// when the caller gives none: `Concurrency * 5` of the C++ SDK
/// (`TExecuteBatchOptions` in
/// `yt/cpp/mapreduce/interface/client_method_options.h`).
const PARTS_PER_CONCURRENCY: usize = 5;

/// Commands that the cluster refuses as a batch part. One such part stops
/// the full request with an error before a part answers, and the other parts
/// run.
///
/// The rule is the registered data types, not `isHeavy`: output `tabular` or
/// `binary`, or input `binary`. This list is from the `GET /api/v4` registry
/// of one cluster, so a cluster of a different version can refuse names that
/// are not in it. A part that must have input and has none, and an unknown
/// name, also stop the full batch. They change with the call, so they are
/// not here (refer to
/// [Batched commands](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#batched-commands)).
const NOT_A_BATCH_PART: &[&str] = &[
    "alter_query",
    "get_job_fail_context",
    "get_job_input",
    "get_job_stderr",
    "get_job_trace",
    "lookup_rows",
    "pull_consumer",
    "pull_queue",
    "pull_queue_consumer",
    "pull_rows",
    "read_blob_table",
    "read_file",
    "read_journal",
    "read_query_result",
    "read_shuffle_data",
    "read_table",
    "read_table_partition",
    "run_job_shell_command",
    "select_rows",
    "write_file",
    "write_file_fragment",
];

/// How the client can send one part again. The batch is one HTTP request, so
/// its retry class is that of its strictest part (refer to
/// [`BatchRequest::repeatable`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartKind {
    /// `exists`, `get`, `list`: a second run is safe.
    Read,
    /// `create`, `remove`, `set`: the mutation cache of the master includes
    /// them. The driver gives each volatile part an ID that comes from the
    /// ID of the batch. Thus the cluster answers a marked replay with the
    /// first response.
    MasterMutation,
    /// Not classified: the command possibly mutates where no mutation cache
    /// includes it. Thus the client sends the batch one time, as it sends
    /// [`Client::raw_command`](crate::Client::raw_command). A
    /// [`BatchRequest::raw`] part has this class unless
    /// [`BatchRequest::raw_with`] names the retry class of the command.
    Raw,
}

/// The key of the success of a part. [`part_result`] makes sure that the
/// answer has that key.
///
/// The output-type bit of the registry cannot do this: on API v4 `set` and
/// `remove` are `structured`, as `create` is, and answer `{output={}}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Output {
    /// The success has this key: `node_id` for `create`, `value` for
    /// `exists`, `get` and `list`. The client refuses an answer without it.
    Keyed(&'static str),
    /// The client accepts each answer. This is for `set` and `remove`, which
    /// have an empty `output` as their v4 success. It is also for a
    /// [`BatchRequest::raw`] part: only its caller knows its structure.
    Unchecked,
}

/// One command in a batch: `{command=…; parameters={…}}` with an optional
/// `input=…`, as `TExecuteBatchCommandRequest::Register` in
/// [`etc_commands.cpp`](https://github.com/ytsaurus/ytsaurus/blob/main/yt/yt/client/driver/etc_commands.cpp)
/// registers it. `input` has the value of a command with structured input,
/// for example the value of `set`. The driver encodes it and sets the
/// `input_format` of the part.
#[derive(Debug, Clone)]
pub(crate) struct BatchPart {
    pub(crate) command: String,
    parameters: YsonValue,
    input: Option<YsonValue>,
    kind: PartKind,
    output: Output,
}

/// Commands that go in one round trip, with one `Result` for each part.
///
/// Each typed method sends the same parameters as the [`Client`](crate::Client)
/// method of the same name. Parts run in parallel, so a part and a part that
/// uses its result must be in two batches
/// ([Batched commands](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#batched-commands)).
/// A second execution of a batch runs each part again with new mutation IDs. A
/// replay is [`Client::execute_batch_with`](crate::Client::execute_batch_with)
/// with the ID that the caller kept.
///
/// ```no_run
/// use ytsaurus_client::{BatchRequest, Client};
/// # let client = Client::from_env()?;
/// let names = ["clicks", "visits", "errors"];
/// let mut batch = BatchRequest::new();
/// for name in names {
///     batch.create("table", &format!("//tmp/pipeline/{name}"));
/// }
/// for (name, made) in names.iter().zip(client.execute_batch(&batch)?) {
///     if let Err(error) = made {
///         eprintln!("{name}: {error}");
///     }
/// }
/// # Ok::<(), ytsaurus_client::ClientError>(())
/// ```
#[derive(Debug, Clone, Default)]
pub struct BatchRequest {
    parts: Vec<BatchPart>,
    concurrency: Option<i64>,
    max_part_size: Option<usize>,
}

impl BatchRequest {
    /// An empty batch. The typed methods add parts, and
    /// [`Client::execute_batch`](crate::Client::execute_batch) sends the
    /// batch.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets a limit on the number of parts that the cluster runs at the same
    /// time: the
    /// [`concurrency`](https://ytsaurus.tech/docs/en/api/commands#execute_batch)
    /// of the command. A smaller value prevents the use of all of a request
    /// rate limit. When it is not set, the client sends nothing and the
    /// cluster default of 50 applies. Zero becomes one, because the cluster
    /// refuses `concurrency=0`.
    ///
    /// The option setters get `self` and chain from the constructor. The
    /// methods that add parts get `&mut self`, for use in a loop:
    ///
    /// ```
    /// # use ytsaurus_client::BatchRequest;
    /// let mut batch = BatchRequest::new().with_concurrency(8).with_max_part_size(64);
    /// for index in 0..3 {
    ///     batch.create("table", &format!("//tmp/pipeline/t{index}"));
    /// }
    /// assert_eq!(batch.len(), 3);
    /// ```
    #[must_use]
    pub fn with_concurrency(mut self, concurrency: u32) -> Self {
        self.concurrency = Some(i64::from(concurrency.max(1)));
        self
    }

    /// Sets a limit on the number of parts in one HTTP request. The client
    /// splits a larger batch into requests that it sends one after the
    /// other, and puts the results together in sequence.
    ///
    /// When it is not set, the limit is `concurrency × 5`, which is 250 at
    /// the default concurrency: the `BatchPartMaxSize` of the C++ client. If
    /// a request gives an error for all its parts,
    /// [`Client::execute_batch`](crate::Client::execute_batch) gives an
    /// error, and the requests before it ran. Zero becomes one.
    #[must_use]
    pub fn with_max_part_size(mut self, parts: usize) -> Self {
        self.max_part_size = Some(parts.max(1));
        self
    }

    /// Adds a `create`, as [`Client::create`](crate::Client::create) sends
    /// it: the cluster makes the parents and accepts a node that is there.
    ///
    /// The part answers `{node_id=…}`. Because the part sends
    /// `ignore_existing`, a node that is there answers with its own ID. A
    /// schema must use [`BatchRequest::create_table`].
    pub fn create(&mut self, node_type: &str, path: &str) -> &mut Self {
        self.push(
            "create",
            yson_build::map([
                ("path", yson_build::string(path)),
                ("type", yson_build::string(node_type)),
                ("recursive", yson_build::boolean(true)),
                ("ignore_existing", yson_build::boolean(true)),
            ]),
            None,
            PartKind::MasterMutation,
            Output::Keyed("node_id"),
        )
    }

    /// Adds a `create` of a table with a schema, as
    /// [`Client::create_table`](crate::Client::create_table) sends it. The
    /// schema is in `attributes`, and there is no `ignore_existing`. Thus the
    /// part gives an error on a path that is there, and does not keep the
    /// schema of that path with an `Ok`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] for a schema that the cluster does not
    /// accept. The client does the check when the method makes the part, not
    /// after a round trip.
    pub fn create_table(&mut self, path: &str, schema: &TableSchema) -> Result<&mut Self> {
        schema
            .validate()
            .map_err(|reason| ClientError::Config(format!("{path}: {reason}")))?;

        Ok(self.push(
            "create",
            yson_build::map([
                ("path", yson_build::string(path)),
                ("type", yson_build::string("table")),
                ("recursive", yson_build::boolean(true)),
                (
                    "attributes",
                    yson_build::map([("schema", schema.to_yson())]),
                ),
            ]),
            None,
            PartKind::MasterMutation,
            Output::Keyed("node_id"),
        ))
    }

    /// Adds an `exists`, as [`Client::exists`](crate::Client::exists). The
    /// part answers `{value=%true}` or `{value=%false}`.
    pub fn exists(&mut self, path: &str) -> &mut Self {
        self.push(
            "exists",
            yson_build::map([("path", yson_build::string(path))]),
            None,
            PartKind::Read,
            Output::Keyed("value"),
        )
    }

    /// Adds a `get`, as [`Client::get`](crate::Client::get). The answer of
    /// the part is `{value=…}`.
    pub fn get(&mut self, path: &str) -> &mut Self {
        self.push(
            "get",
            yson_build::map([("path", yson_build::string(path))]),
            None,
            PartKind::Read,
            Output::Keyed("value"),
        )
    }

    /// Adds a `list`, as [`Client::list`](crate::Client::list). The part
    /// answers `{value=[…]}`. The list is not sorted, and the client does no
    /// check for the `incomplete` marker that
    /// [`Client::list`](crate::Client::list) refuses.
    pub fn list(&mut self, path: &str) -> &mut Self {
        self.push(
            "list",
            yson_build::map([("path", yson_build::string(path))]),
            None,
            PartKind::Read,
            Output::Keyed("value"),
        )
    }

    /// Adds a `remove`, as [`Client::remove`](crate::Client::remove): the
    /// node must be there, and a map node must be empty.
    pub fn remove(&mut self, path: &str) -> &mut Self {
        self.push(
            "remove",
            yson_build::map([
                ("path", yson_build::string(path)),
                ("recursive", yson_build::boolean(false)),
                ("force", yson_build::boolean(false)),
            ]),
            None,
            PartKind::MasterMutation,
            Output::Unchecked,
        )
    }

    /// Adds a `remove` of a full subtree, also when the subtree is absent, as
    /// [`Client::remove_tree`](crate::Client::remove_tree).
    pub fn remove_tree(&mut self, path: &str) -> &mut Self {
        self.push(
            "remove",
            yson_build::map([
                ("path", yson_build::string(path)),
                ("recursive", yson_build::boolean(true)),
                ("force", yson_build::boolean(true)),
            ]),
            None,
            PartKind::MasterMutation,
            Output::Unchecked,
        )
    }

    /// Adds a `set` of one attribute, as
    /// [`Client::set_attribute`](crate::Client::set_attribute) does. The
    /// value goes as the `input` of the part, and the part answers
    /// `{output={}}`.
    pub fn set_attribute(&mut self, path: &str, name: &str, value: YsonValue) -> &mut Self {
        self.push(
            "set",
            yson_build::map([("path", yson_build::string(format!("{path}/@{name}")))]),
            Some(value),
            PartKind::MasterMutation,
            Output::Unchecked,
        )
    }

    /// Adds a command that this crate has no typed method for, as
    /// [`Client::raw_command`](crate::Client::raw_command) sends one that is
    /// not in a batch.
    ///
    /// The client sends a batch with a raw part one time, for each retry
    /// policy: the command possibly mutates where no mutation cache includes
    /// it. [`BatchRequest::raw_with`] can give a different class. `input` is
    /// the value of a command with structured input, as in
    /// [`BatchRequest::set_attribute`]. Other commands pass `None`.
    ///
    /// A name that the cluster does not know stops the full batch with HTTP
    /// 400 and no results for the parts. The other parts run. A batch
    /// that the cluster refuses while it parses the parameters runs nothing
    /// (refer to
    /// [Batched commands](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#batched-commands)).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Config`] if `command` is not a bare command
    /// name or if `params` is not a YSON map. Also returns it if the cluster
    /// does not accept `command` as a part (the rule is in
    /// [`BatchRequest::raw_with`]).
    pub fn raw(
        &mut self,
        command: &str,
        params: YsonValue,
        input: Option<YsonValue>,
    ) -> Result<&mut Self> {
        self.raw_with(command, params, input, Repeatable::Never)
    }

    /// As [`BatchRequest::raw`], with the retry class of the part.
    ///
    /// The retry class of the batch is that of its strictest part. Thus one
    /// `raw` part ([`Repeatable::Never`]) makes the client send the full
    /// batch one time. A raw read, for example `check_permission`, is
    /// [`Repeatable::Freely`]. [`Repeatable::WithMutationId`] is only for a
    /// command that the mutation cache of the master includes, and a
    /// scheduler command is not one. [`Repeatable::Never`] is the safe class
    /// when the class is not known.
    ///
    /// # Errors
    ///
    /// As [`BatchRequest::raw`], and [`ClientError::Config`] when:
    ///
    /// - `repeatable` is [`Repeatable::Heavy`]. It asks for a heavy proxy
    ///   and a batch does not go to one.
    /// - The cluster refuses `command` as a part. Its registered output type
    ///   is `tabular` or `binary`, or its input type is `binary`, as for
    ///   `select_rows` and `lookup_rows`. The list is the registry of one
    ///   cluster, so the cluster can refuse a name that is not in the list.
    /// - `command` moves bulk data, for example `write_table` or
    ///   `insert_rows`. The cluster accepts it, but its input goes inline in
    ///   the batch body to a control proxy.
    pub fn raw_with(
        &mut self,
        command: &str,
        params: YsonValue,
        input: Option<YsonValue>,
        repeatable: Repeatable,
    ) -> Result<&mut Self> {
        crate::check_command_name(command)?;
        crate::refuse_non_dict_parameters(command, &params)?;

        if NOT_A_BATCH_PART.contains(&command) {
            return Err(ClientError::Config(format!(
                "the cluster refuses {command} as a batch part: its registered \
                 input or output type is a data stream, and the driver throws \
                 \"cannot be part of a batch since it has inappropriate output \
                 type\" before any part runs — so the whole request fails and \
                 every other part loses its answer, while the parts that were \
                 going to apply still apply. Send it with \
                 Client::raw_command_streaming or Client::raw_command_upload, \
                 outside the batch."
            )));
        }
        if crate::http::is_heavy(command) {
            return Err(ClientError::Config(format!(
                "{command} moves bulk data, and a batch part carries its input \
                 inline in the batch body to a light proxy — which is not where \
                 this crate sends table, file or row data. The refusal is this \
                 crate's, not the cluster's, which accepts such a part. Send it with \
                 Client::raw_command_streaming or Client::raw_command_upload, \
                 outside the batch."
            )));
        }
        if repeatable == Repeatable::Heavy {
            return Err(ClientError::Config(format!(
                "{command} was declared Repeatable::Heavy, which is not a class \
                 a batch part can have: a heavy command is refused as a part, \
                 and Repeatable::Heavy also asks for a heavy proxy, which is \
                 not where a batch goes. Send it outside the batch."
            )));
        }

        let kind = match repeatable {
            Repeatable::Freely => PartKind::Read,
            Repeatable::WithMutationId => PartKind::MasterMutation,
            // `Never`, and each class that a subsequent release adds: the
            // client sends the batch one time, which is safe for all of them.
            _ => PartKind::Raw,
        };
        Ok(self.push(command, params, input, kind, Output::Unchecked))
    }

    /// The number of parts in the batch.
    #[must_use]
    pub fn len(&self) -> usize {
        self.parts.len()
    }

    /// Tells if the batch has no parts.
    /// [`Client::execute_batch`](crate::Client::execute_batch) refuses an
    /// empty batch and does not send it.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    fn push(
        &mut self,
        command: &str,
        parameters: YsonValue,
        input: Option<YsonValue>,
        kind: PartKind,
        output: Output,
    ) -> &mut Self {
        self.parts.push(BatchPart {
            command: command.to_owned(),
            parameters,
            input,
            kind,
            output,
        });
        self
    }

    /// The parts, which
    /// [`Client::execute_batch`](crate::Client::execute_batch) divides into
    /// groups and sends.
    pub(crate) fn parts(&self) -> &[BatchPart] {
        &self.parts
    }

    /// The `concurrency` to send, when the caller set one.
    pub(crate) fn concurrency(&self) -> Option<i64> {
        self.concurrency
    }

    /// The maximum number of parts in one HTTP request. It is the limit of
    /// the caller, or the `concurrency × 5` of the C++ client when there is
    /// no limit.
    pub(crate) fn max_part_size(&self) -> usize {
        self.max_part_size.unwrap_or_else(|| {
            usize::try_from(self.concurrency.unwrap_or(DEFAULT_CONCURRENCY))
                .unwrap_or(usize::MAX)
                .saturating_mul(PARTS_PER_CONCURRENCY)
                .max(1)
        })
    }

    /// How the client can send the full batch again: as its strictest part.
    /// Reads have no limit. A mutation with a typed method goes again with a
    /// mutation ID, from which the driver makes the IDs of the parts. The
    /// client sends a raw part one time.
    pub(crate) fn repeatable(&self) -> Repeatable {
        if self.parts.iter().any(|part| part.kind == PartKind::Raw) {
            return Repeatable::Never;
        }
        if self
            .parts
            .iter()
            .any(|part| part.kind == PartKind::MasterMutation)
        {
            return Repeatable::WithMutationId;
        }
        Repeatable::Freely
    }
}

/// Gives one group of parts as the parameters of `execute_batch`.
///
/// The function puts the bound `transaction` into each part, because the
/// cluster drops a `transaction_id` of the envelope and gives no error
/// (`TExecuteBatchOptions` has no transactional half). The function does not
/// change a part that names its own transaction, or a command on the
/// no-transaction list.
pub(crate) fn render_chunk(
    parts: &[BatchPart],
    concurrency: Option<i64>,
    transaction: Option<&str>,
) -> Result<Vec<u8>> {
    let requests = parts.iter().map(|part| {
        let mut parameters = part.parameters.clone();
        if let Some(id) = transaction
            && !crate::http::takes_no_transaction(&part.command)
            && !names_transaction(&parameters)
        {
            yson_build::insert(&mut parameters, "transaction_id", yson_build::string(id));
        }

        let mut request = yson_build::map([
            ("command", yson_build::string(&part.command)),
            ("parameters", parameters),
        ]);
        if let Some(input) = &part.input {
            yson_build::insert(&mut request, "input", input.clone());
        }
        request
    });

    let mut rendered = yson_build::map([("requests", yson_build::list(requests))]);
    if let Some(concurrency) = concurrency {
        yson_build::insert(&mut rendered, "concurrency", yson_build::int(concurrency));
    }

    to_string(&rendered, YsonFormat::Text)
        .map(String::into_bytes)
        .map_err(|e| ClientError::Decode {
            command: "execute_batch".to_owned(),
            reason: format!("could not encode the batch: {e}"),
        })
}

/// Tells if the parameters of a part name a transaction of their own.
fn names_transaction(parameters: &YsonValue) -> bool {
    matches!(
        &parameters.node,
        YsonNode::Map(m) if m.contains_key(b"transaction_id".as_slice())
    )
}

/// Reads the `{results=[…]}` of one group into a `Result` for each part: one
/// item for each part, in the send sequence (`TRequestExecutor::OnResponse`
/// in the driver).
///
/// - `{error={…}}`: the part gave an error, with a YTsaurus error document.
/// - `{output={…}}`: the v4 answer of the part, `{}` for `set` and `remove`.
/// - `{}`: success with no `output`, which no command with a typed method
///   sends on v4. The function accepts it only for an [`Output::Unchecked`]
///   part.
///
/// The function refuses each other structure, and a count that is different
/// from the number of sent parts, as [`ClientError::Decode`]. If answers go
/// with incorrect parts, callers get the results of other callers.
pub(crate) fn parse_results(body: &[u8], parts: &[BatchPart]) -> Result<Vec<Result<YsonValue>>> {
    let envelope: YsonValue =
        ytsaurus_yson::from_slice(body, YsonFormat::Text).map_err(|e| ClientError::Decode {
            command: "execute_batch".to_owned(),
            reason: format!(
                "{e}; body was {}",
                crate::error::truncate(&String::from_utf8_lossy(body), 200)
            ),
        })?;

    let results = match &envelope.node {
        YsonNode::Map(m) => m.get(b"results".as_slice()).ok_or_else(|| {
            refused(format!(
                "the answer has no \"results\"; keys were {:?}",
                m.keys()
                    .map(|k| String::from_utf8_lossy(k).into_owned())
                    .collect::<Vec<_>>()
            ))
        }),
        other => Err(refused(format!("expected a dict, got {other:?}"))),
    }?;

    let YsonNode::List(items) = &results.node else {
        return Err(refused(format!(
            "\"results\" is not a list: {:?}",
            results.node
        )));
    };

    if items.len() != parts.len() {
        return Err(refused(format!(
            "{} parts were sent and {} results came back; pairing them up \
             would hand callers each other's answers",
            parts.len(),
            items.len()
        )));
    }

    items.iter().zip(parts).map(part_result).collect()
}

/// One item of `results`. For a [`Output::Keyed`] success, the function makes
/// sure of the key in each wrapper that the success comes in. A `create`
/// without `node_id` makes the `answer["node_id"]` that the documentation of
/// this crate shows panic in the caller.
fn part_result((item, part): (&YsonValue, &BatchPart)) -> Result<Result<YsonValue>> {
    let command = &part.command;

    let YsonNode::Map(fields) = &item.node else {
        return Err(refused(format!(
            "{command}: a part's result is not a dict: {:?}",
            item.node
        )));
    };

    let error = fields.get(b"error".as_slice());
    let output = fields.get(b"output".as_slice());

    match (error, output, fields.len()) {
        (Some(error), None, 1) => Ok(Err(part_error(command, error))),
        (None, Some(output), 1) => match part.output {
            Output::Keyed(key) if field(output, key.as_bytes()).is_none() => Err(refused(format!(
                "{command}: a part succeeded with {}, which has no \"{key}\" \
                     in it — and a {command} answers under \"{key}\". Handing \
                     that back would panic one frame away, where this crate \
                     teaches answer[\"{key}\"].",
                to_string(output, YsonFormat::Text).unwrap_or_else(|_| "?".to_owned())
            ))),
            _ => Ok(Ok(output.clone())),
        },
        // Success with no `output` key. No command with a typed method
        // answers so on v4. The command of a raw part is possibly registered
        // with null output.
        (None, None, 0) if part.output == Output::Unchecked => Ok(Ok(yson_build::empty_map())),
        (None, None, 0) => Err(refused(format!(
            "{command}: a part answered with an empty result, which means \"no \
             output\" — but a {command} answers with a value in it, so this is \
             a shape from nowhere. Reading it as an empty success would hand \
             back a map with no node_id or value in it, and indexing that panics."
        ))),
        _ => Err(refused(format!(
            "{command}: a part's result carries keys this client does not \
             recognise: {:?}",
            fields
                .keys()
                .map(|k| String::from_utf8_lossy(k).into_owned())
                .collect::<Vec<_>>()
        ))),
    }
}

/// A response structure that this parser does not try to interpret.
fn refused(reason: String) -> ClientError {
    ClientError::Decode {
        command: "execute_batch".to_owned(),
        reason,
    }
}

/// Makes the error of a part from its YSON error document, with the outer
/// message and the innermost message. [`ClientError::from_yt_error`] does the
/// same for the JSON header. `raw` keeps the full document as YSON text.
fn part_error(command: &str, document: &YsonValue) -> ClientError {
    let code = field(document, b"code")
        .and_then(YsonValue::as_i64)
        .unwrap_or(-1);
    let outer = field(document, b"message")
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_else(|| "(no message)".to_owned());

    let message = match innermost_message(document) {
        Some(inner) if inner != outer => format!("{outer}: {inner}"),
        _ => outer,
    };

    ClientError::Cluster {
        command: command.to_owned(),
        code,
        message,
        raw: to_string(document, YsonFormat::Text).unwrap_or_default(),
    }
}

/// One field of a YSON map, or nothing when the value is not a YSON map.
fn field<'a>(value: &'a YsonValue, key: &[u8]) -> Option<&'a YsonValue> {
    match &value.node {
        YsonNode::Map(m) => m.get(key),
        _ => None,
    }
}

/// Goes through `inner_errors` to the deepest message. It is the YSON
/// equivalent of the JSON function in `error.rs`, and the two must stay the
/// same.
fn innermost_message(document: &YsonValue) -> Option<String> {
    let inner = field(document, b"inner_errors")?;
    let YsonNode::List(errors) = &inner.node else {
        return None;
    };
    let first = errors.first()?;
    innermost_message(first).or_else(|| {
        field(first, b"message").and_then(|message| message.as_str().map(str::to_owned))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{Column, ColumnType};

    /// Recorded from a local cluster: one batch with four parts, and two of
    /// them gave an error. The parts are a `create` on a node that is there,
    /// a `set` with input, a `get`, and a `remove` of an absent node.
    const ONE_FAILS_REST_SUCCEED: &[u8] = br#"{"results"=[{"error"={"code"=501;"message"="Node //tmp/impl-batch-a already exists";"attributes"={"host"="localhost";};};};{"output"={};};{"output"={"value"="table";};};{"error"={"code"=500;"message"="Node //tmp has no child with key \"impl-batch-nothing-here\"";"attributes"={"host"="localhost";};};};];}"#;

    fn four_parts() -> BatchRequest {
        let mut batch = BatchRequest::new();
        batch
            .create("table", "//tmp/impl-batch-a")
            .set_attribute("//tmp/impl-batch-b", "note", yson_build::string("hello"))
            .get("//tmp/impl-batch-b/@type")
            .remove("//tmp/impl-batch-nothing-here");
        batch
    }

    #[test]
    fn per_part_results_keep_their_order_and_their_sides() {
        let results = parse_results(ONE_FAILS_REST_SUCCEED, four_parts().parts()).expect("parses");

        assert_eq!(results.len(), 4);
        assert!(results[0].is_err() && results[3].is_err());
        assert!(results[1].is_ok() && results[2].is_ok());

        // The success has the envelope of the part, with the key that the
        // command returns.
        assert_eq!(
            results[2].as_ref().expect("a get succeeded")["value"].as_str(),
            Some("table")
        );
        // The success of a `set` has an empty envelope, not an absent
        // envelope.
        assert_eq!(
            results[1].as_ref().expect("a set succeeded"),
            &yson_build::empty_map()
        );
    }

    #[test]
    fn a_part_error_flattens_like_every_other_cluster_error() {
        // Recorded from a local cluster: a `get` on an absent path. The outer
        // message is a category and the cause is one level down.
        let document = ytsaurus_yson::from_slice(
            br#"{"code"=500;"message"="Error resolving path //tmp/impl-batch-nothing/@x";"inner_errors"=[{"code"=500;"message"="Node //tmp has no child with key \"impl-batch-nothing\"";};];}"#,
            YsonFormat::Text,
        )
        .expect("valid YSON");

        let error = part_error("get", &document);
        let ClientError::Cluster {
            command,
            code,
            message,
            raw,
        } = &error
        else {
            panic!("a part failure is a cluster error: {error:?}");
        };

        assert_eq!(command, "get");
        assert_eq!(*code, 500);
        assert_eq!(
            message,
            "Error resolving path //tmp/impl-batch-nothing/@x: \
             Node //tmp has no child with key \"impl-batch-nothing\""
        );
        // The full document stays, in the structure in which it came.
        assert!(raw.contains("inner_errors"), "{raw}");
    }

    #[test]
    fn a_result_shape_from_nowhere_is_refused_rather_than_guessed() {
        let mut one_get = BatchRequest::new();
        one_get.get("//tmp/t");

        for (body, why) in [
            (br#"{"results"=[]}"#.to_vec(), "a missing answer"),
            (br#"[]"#.to_vec(), "no envelope at all"),
            (br#"{"value"=[{}]}"#.to_vec(), "the wrong envelope key"),
            (br#"{"results"={}}"#.to_vec(), "results that are not a list"),
            (
                br#"{"results"=[{"outcome"={}}]}"#.to_vec(),
                "a key this client has never seen",
            ),
            (
                br#"{"results"=[{"output"={};"error"={}}]}"#.to_vec(),
                "both sides at once",
            ),
            (
                br#"{"results"=["ok"]}"#.to_vec(),
                "an item that is not a dict",
            ),
            (
                br#"{"results"=[{};{}]}"#.to_vec(),
                "more answers than parts",
            ),
        ] {
            let error = parse_results(&body, one_get.parts())
                .expect_err(&format!("{why} must not pass as a result"));
            assert!(
                matches!(error, ClientError::Decode { .. }),
                "{why}: {error:?}"
            );
        }
    }

    #[test]
    fn an_empty_item_is_a_success_with_nothing_to_say() {
        // The documented structure for a part with null output: the example
        // of the reference answers a `set` with `{ }`. No command with a
        // typed method answers so on v4 (`set` and `remove` each answer
        // `{output={}}`). Thus the arm is for a raw part with a command that
        // is possibly registered with null output on some version. It is
        // also for `set` and `remove`, which have no key to make sure of.
        let mut batch = BatchRequest::new();
        batch.set_attribute("//tmp/t", "note", yson_build::string("x"));

        let results = parse_results(br#"{"results"=[{}]}"#, batch.parts()).expect("parses");
        assert_eq!(
            results[0].as_ref().expect("a success"),
            &yson_build::empty_map()
        );
    }

    #[test]
    fn a_keyed_part_is_held_to_its_key_however_the_answer_is_wrapped() {
        // The case that the check is for, in the structure that a v4 cluster
        // can give. `{output={}}` is a correct success for `set` and
        // `remove` on v4 (measured). Thus a guard that refuses only a bare
        // `{}` accepts this answer, and a panic occurs one frame away at
        // `answer["node_id"]`.
        for (build, key) in [
            (
                (|batch: &mut BatchRequest| {
                    batch.create("table", "//tmp/t");
                }) as fn(&mut BatchRequest),
                "node_id",
            ),
            (
                |batch| {
                    batch.exists("//tmp/t");
                },
                "value",
            ),
            (
                |batch| {
                    batch.get("//tmp/t");
                },
                "value",
            ),
            (
                |batch| {
                    batch.list("//tmp/t");
                },
                "value",
            ),
        ] {
            let mut batch = BatchRequest::new();
            build(&mut batch);
            let command = batch.parts()[0].command.clone();

            for body in [
                br#"{"results"=[{"output"={}}]}"#.to_vec(),
                br#"{"results"=[{"output"={"something_else"=1}}]}"#.to_vec(),
                br#"{"results"=[{"output"="a string"}]}"#.to_vec(),
            ] {
                let error = parse_results(&body, batch.parts()).expect_err(&format!(
                    "{command} must not succeed without its {key}: {}",
                    String::from_utf8_lossy(&body)
                ));
                assert!(matches!(error, ClientError::Decode { .. }), "{error:?}");
                assert!(error.to_string().contains(key), "{error}");
            }

            // And the real answer passes.
            let good = format!(r#"{{"results"=[{{"output"={{"{key}"="x"}}}}]}}"#);
            let results = parse_results(good.as_bytes(), batch.parts()).expect("parses");
            assert!(results[0].is_ok(), "{results:?}");
        }

        // `set` and `remove` have no key to make sure of. Their v4 success
        // is an empty `output`, so the function accepts each answer.
        let mut nulls = BatchRequest::new();
        nulls
            .set_attribute("//tmp/t", "note", yson_build::string("x"))
            .remove("//tmp/t");
        let results = parse_results(
            br#"{"results"=[{"output"={}};{"output"={}}]}"#,
            nulls.parts(),
        )
        .expect("both parse");
        assert!(results.iter().all(Result::is_ok), "{results:?}");
    }

    #[test]
    fn an_empty_result_is_refused_for_a_part_whose_success_has_a_value() {
        // `{}` means that the driver wrote no `output` key, which it does
        // only for a command with the output type Null. A `create` that
        // answers so has a structure with no source. If the function reads
        // it as an empty success, the caller gets a map with no `node_id`.
        // Then `answer["node_id"]`, which the documentation of this crate
        // shows, panics.
        for build in [
            (|batch: &mut BatchRequest| {
                batch.create("table", "//tmp/t");
            }) as fn(&mut BatchRequest),
            |batch| {
                batch.exists("//tmp/t");
            },
            |batch| {
                batch.get("//tmp/t");
            },
            |batch| {
                batch.list("//tmp/t");
            },
        ] {
            let mut batch = BatchRequest::new();
            build(&mut batch);
            let command = batch.parts()[0].command.clone();

            let error = parse_results(br#"{"results"=[{}]}"#, batch.parts())
                .expect_err(&format!("{command} does not succeed with nothing to say"));
            assert!(matches!(error, ClientError::Decode { .. }), "{error:?}");
            assert!(error.to_string().contains("shape from nowhere"), "{error}");
        }

        // The parts with no key to make sure of can answer bare. One group
        // is `set` and `remove`, for which the measured v4 success is an
        // empty `output`. The other is a raw part, of which only its caller
        // knows the structure.
        let mut nulls = BatchRequest::new();
        nulls
            .set_attribute("//tmp/t", "note", yson_build::string("x"))
            .remove("//tmp/t");
        nulls
            .raw(
                "parse_ypath",
                yson_build::map([("path", yson_build::string("//tmp"))]),
                None,
            )
            .expect("a fine command name");

        let results =
            parse_results(br#"{"results"=[{};{};{}]}"#, nulls.parts()).expect("all three parse");
        assert!(results.iter().all(Result::is_ok), "{results:?}");
    }

    #[test]
    fn a_heavy_command_cannot_be_a_part_however_it_is_classified() {
        // The cluster stops the full batch with an error for a command with
        // data types that it does not accept as a part. Thus the other parts
        // do not get their answers, because of an error that this list can
        // find before the socket. The rule is the data types and not
        // `isHeavy`. A caller possibly tries to put `select_rows` and
        // `lookup_rows` in a batch. Measured: the cluster refused the two
        // with `inappropriate output type "tabular"`, and a `create` in the
        // same batch applied.
        for refused in [
            "write_table",
            "read_table",
            "write_file",
            "get_job_input",
            "select_rows",
            "lookup_rows",
            "get_job_trace",
            "pull_queue",
            "alter_query",
            "read_journal",
            "write_file_fragment",
            "insert_rows",
            "delete_rows",
        ] {
            let mut batch = BatchRequest::new();
            let error = batch
                .raw(refused, yson_build::empty_map(), None)
                .expect_err(&format!("{refused} cannot be a part"));
            assert!(
                matches!(error, ClientError::Config(_)),
                "{refused}: {error}"
            );
            assert!(batch.is_empty(), "a refused part must not be half-added");

            // And a declared class does not make it acceptable.
            assert!(
                batch
                    .raw_with(refused, yson_build::empty_map(), None, Repeatable::Freely)
                    .is_err(),
                "{refused} was accepted once it claimed to be a read"
            );
        }

        // The client does not refuse a command that the cluster accepts as a
        // part because the command is registered heavy. `get_job_spec` is
        // `is_heavy: true`. Measured: it came back as a usual error of one
        // part, not as an error of the full batch.
        let mut fine = BatchRequest::new();
        fine.raw(
            "get_job_spec",
            yson_build::map([("job_id", yson_build::string("1-2-3-4"))]),
            None,
        )
        .expect("a heavy command the cluster takes as a part");
        assert_eq!(fine.len(), 1);

        // `Heavy` is not a class that a part can have, for each command.
        let mut batch = BatchRequest::new();
        let error = batch
            .raw_with(
                "check_permission",
                yson_build::empty_map(),
                None,
                Repeatable::Heavy,
            )
            .expect_err("a part is never heavy");
        assert!(matches!(error, ClientError::Config(_)), "{error}");
        assert!(batch.is_empty());
    }

    #[test]
    fn the_retry_class_is_the_most_cautious_part() {
        let mut reads = BatchRequest::new();
        reads.exists("//tmp/a").get("//tmp/b").list("//tmp/c");
        assert_eq!(reads.repeatable(), Repeatable::Freely);

        let mut mutating = BatchRequest::new();
        mutating.exists("//tmp/a").create("table", "//tmp/b");
        assert_eq!(mutating.repeatable(), Repeatable::WithMutationId);

        let mut raw = BatchRequest::new();
        raw.create("table", "//tmp/b");
        raw.raw(
            "parse_ypath",
            yson_build::map([("path", yson_build::string("//tmp"))]),
            None,
        )
        .expect("a fine command name");
        assert_eq!(raw.repeatable(), Repeatable::Never);

        // A caller that knows the registry bits of the command says so. Then
        // one raw read does not remove the retry of a batch of reads.
        let mut vouched = BatchRequest::new();
        vouched.exists("//tmp/a");
        vouched
            .raw_with(
                "check_permission",
                yson_build::map([("path", yson_build::string("//tmp"))]),
                None,
                Repeatable::Freely,
            )
            .expect("a fine command name");
        assert_eq!(vouched.repeatable(), Repeatable::Freely);

        // And a raw light mutation that the cache of the master includes
        // keeps the batch replayable. The batch does not become send-once.
        vouched
            .raw_with(
                "concatenate",
                yson_build::map([("destination_path", yson_build::string("//tmp/c"))]),
                None,
                Repeatable::WithMutationId,
            )
            .expect("a fine command name");
        assert_eq!(vouched.repeatable(), Repeatable::WithMutationId);
    }

    #[test]
    fn a_raw_part_is_checked_like_a_raw_command() {
        let mut batch = BatchRequest::new();

        for bad in ["", "get?x=1", "get value", "get/../hosts"] {
            let error = batch
                .raw(bad, yson_build::empty_map(), None)
                .expect_err(&format!("{bad:?} was accepted as a command name"));
            assert!(matches!(error, ClientError::Config(_)), "{bad:?}: {error}");
        }

        let error = batch
            .raw("get", yson_build::string("//tmp"), None)
            .expect_err("parameters must be a dict");
        assert!(matches!(error, ClientError::Config(_)), "{error}");
        assert!(batch.is_empty(), "a refused part must not be half-added");
    }

    #[test]
    fn a_batch_schema_is_validated_where_the_client_validates_one() {
        let mut batch = BatchRequest::new();
        let unsound = TableSchema::new([Column::new("", ColumnType::Int64)]);

        let error = batch
            .create_table("//tmp/t", &unsound)
            .expect_err("an empty column name never reaches the cluster");
        assert!(matches!(error, ClientError::Config(_)), "{error}");
        assert!(batch.is_empty());
    }

    #[test]
    fn the_part_size_default_is_the_cpp_clients_rule() {
        let batch = BatchRequest::new();
        assert_eq!(batch.max_part_size(), 250, "concurrency 50 × 5");

        assert_eq!(
            BatchRequest::new().with_concurrency(8).max_part_size(),
            40,
            "the default part size follows the concurrency"
        );
        assert_eq!(
            BatchRequest::new()
                .with_concurrency(8)
                .with_max_part_size(3)
                .max_part_size(),
            3,
            "an explicit part size wins"
        );
        // Zero causes a loop with no end. The value becomes one, as in
        // RetryPolicy.
        assert_eq!(BatchRequest::new().with_max_part_size(0).max_part_size(), 1);
        assert_eq!(
            BatchRequest::new().with_concurrency(0).concurrency(),
            Some(1)
        );
    }

    #[test]
    fn a_bound_transaction_reaches_the_parts_that_can_take_one() {
        let mut batch = BatchRequest::new();
        batch.create("table", "//tmp/a");
        batch
            .raw(
                "get_operation",
                yson_build::map([("operation_id", yson_build::string("1-2-3-4"))]),
                None,
            )
            .expect("a fine command name");
        batch
            .raw(
                "create",
                yson_build::map([
                    ("path", yson_build::string("//tmp/b")),
                    ("type", yson_build::string("table")),
                    ("transaction_id", yson_build::string("3-aaa-bbb-ccc")),
                ]),
                None,
            )
            .expect("a fine command name");

        let body = render_chunk(batch.parts(), None, Some("3-5d231-10001-db88")).expect("renders");
        let rendered: YsonValue =
            ytsaurus_yson::from_slice(&body, YsonFormat::Text).expect("valid YSON");
        let YsonNode::List(requests) = &rendered["requests"].node else {
            panic!("requests is a list");
        };

        // The `create` gets the transaction of the client.
        assert_eq!(
            requests[0]["parameters"]["transaction_id"].as_str(),
            Some("3-5d231-10001-db88")
        );
        // A command that cannot be in a transaction does not change.
        assert!(
            field(&requests[1]["parameters"], b"transaction_id").is_none(),
            "get_operation takes no transaction"
        );
        // A part that names its own transaction keeps it.
        assert_eq!(
            requests[2]["parameters"]["transaction_id"].as_str(),
            Some("3-aaa-bbb-ccc")
        );
    }
}
