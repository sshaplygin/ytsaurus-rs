//! Operation specifications: builders for the fields that the start of a
//! `ytsaurus-job` worker uses. [`MapSpec::with_raw`] and the equivalent
//! methods of the other builders set each other
//! [option](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/operations-options).

use ytsaurus_format::DataFormat;
use ytsaurus_skiff::Format as SkiffFormat;
use ytsaurus_yson::YsonValue;

use crate::yson_build::{boolean, insert, int, list, map, string, with_attributes};

/// A `file_paths` entry that arrives in the sandbox with the name `name`.
fn named_file(path: impl Into<String>, name: impl AsRef<str>) -> YsonValue {
    with_attributes(string(path.into()), [("file_name", string(name.as_ref()))])
}

/// Returns a message about a Skiff format with a schema count that is
/// different from `tables`, the number of its tables. Returns `None` for YSON
/// or for an equal count. Skiff is positional: schema `k` is for table `k`.
fn skiff_table_mismatch(
    what: &str,
    format: &DataFormat,
    tables: usize,
    kind: &str,
) -> Option<String> {
    let schemas = format.as_skiff()?.table_schemas().len();
    if schemas == tables {
        return None;
    }
    Some(format!(
        "{what} declares {}, but this operation has {}",
        plural(schemas, "Skiff table schema"),
        plural(tables, kind)
    ))
}

fn plural(count: usize, noun: &str) -> String {
    if count == 1 {
        format!("{count} {noun}")
    } else {
        format!("{count} {noun}s")
    }
}

/// The type of operation to start: all nine types that the cluster registers.
/// Each type has a specification builder, but not
/// [`OperationType::JoinReduce`].
///
/// A `match` on it must have a `_` arm, because the scheduler can register
/// more types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OperationType {
    /// A map operation.
    Map,
    /// A MapReduce operation.
    MapReduce,
    /// A reduce operation on sorted input.
    Reduce,
    /// A sort operation.
    Sort,
    /// An operation with no input tables.
    Vanilla,
    /// A merge of tables into one table (refer to [`MergeSpec`]).
    Merge,
    /// Deletion of rows from one table (refer to [`EraseSpec`]).
    Erase,
    /// A copy of a table from a different cluster (refer to
    /// [`RemoteCopySpec`]).
    RemoteCopy,
    /// A reduce that joins foreign tables. The documentation listed this
    /// name before, and does not list it at this time. It is for
    /// [`Client::start_operation`](crate::Client::start_operation) only. A
    /// [reduce with foreign tables](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/reduce)
    /// is a `reduce` with `join_by` and `enable_key_guarantee=%false`:
    ///
    /// ```
    /// use ytsaurus_client::{ReduceSpec, yson_build};
    /// let spec = ReduceSpec::new("./j", ["//tmp/primary"], ["//tmp/out"], ["host"])
    ///     .with_raw("join_by", yson_build::list([yson_build::string("host")]))
    ///     .with_raw("enable_key_guarantee", yson_build::boolean(false));
    /// ```
    JoinReduce,
}

impl OperationType {
    /// The wire name, in the form that `start_operation` accepts.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            OperationType::Map => "map",
            OperationType::MapReduce => "map_reduce",
            OperationType::Reduce => "reduce",
            OperationType::Sort => "sort",
            OperationType::Vanilla => "vanilla",
            OperationType::Merge => "merge",
            OperationType::Erase => "erase",
            OperationType::RemoteCopy => "remote_copy",
            OperationType::JoinReduce => "join_reduce",
        }
    }
}

/// The parts of a user job specification that mappers and reducers have.
#[derive(Debug, Clone)]
struct UserJob {
    command: String,
    /// The rendered `file_paths` entries. They are values, because a path can
    /// have a `file_name` attribute (`<file_name="cat">//tmp/…`).
    files: Vec<YsonValue>,
    memory_limit: Option<i64>,
    environment: Vec<(String, String)>,
    input_format: DataFormat,
    output_format: DataFormat,
}

impl UserJob {
    fn new(command: impl Into<String>) -> Self {
        Self {
            command: command.into(),
            files: Vec::new(),
            memory_limit: None,
            environment: Vec::new(),
            input_format: DataFormat::binary_yson(),
            output_format: DataFormat::binary_yson(),
        }
    }

    fn with_formats(&mut self, input: DataFormat, output: DataFormat) {
        self.input_format = input;
        self.output_format = output;
    }

    fn to_yson(&self) -> YsonValue {
        let mut job = map([
            ("command", string(&self.command)),
            // Binary YSON in the two directions, unless `with_formats`
            // replaces the two.
            ("input_format", self.input_format.to_yson()),
            ("output_format", self.output_format.to_yson()),
        ]);

        if !self.files.is_empty() {
            insert(&mut job, "file_paths", list(self.files.iter().cloned()));
        }
        if let Some(limit) = self.memory_limit {
            insert(&mut job, "memory_limit", int(limit));
        }
        if !self.environment.is_empty() {
            insert(
                &mut job,
                "environment",
                map(self
                    .environment
                    .iter()
                    .map(|(k, v)| (k.as_str(), string(v)))),
            );
        }
        job
    }
}

/// A map operation.
///
/// ```
/// use ytsaurus_client::MapSpec;
/// let spec = MapSpec::new("./cat", ["//tmp/in"], ["//tmp/out"])
///     .with_local_file("//tmp/cat")
///     .with_memory_limit(512 * 1024 * 1024);
/// ```
#[derive(Debug, Clone)]
pub struct MapSpec {
    mapper: UserJob,
    inputs: Vec<String>,
    outputs: Vec<String>,
    job_count: Option<i64>,
    input_table_index: bool,
    extra: Vec<(String, YsonValue)>,
}

impl MapSpec {
    /// A map that runs `command` on `inputs` and writes `outputs`.
    #[must_use]
    pub fn new<I, O>(command: impl Into<String>, inputs: I, outputs: O) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
        O: IntoIterator,
        O::Item: Into<String>,
    {
        Self {
            mapper: UserJob::new(command),
            inputs: inputs.into_iter().map(Into::into).collect(),
            outputs: outputs.into_iter().map(Into::into).collect(),
            job_count: None,
            input_table_index: false,
            extra: Vec::new(),
        }
    }

    /// Adds a Cypress file that the job uses, usually the worker binary.
    #[must_use]
    pub fn with_local_file(mut self, path: impl Into<String>) -> Self {
        self.mapper.files.push(string(path.into()));
        self
    }

    /// Adds a Cypress file with a different name in the sandbox of the job.
    /// A file in the file cache has its MD5 hash as its name. It arrives as
    /// `4c8f…`, where `./my_job` does not find it.
    #[must_use]
    pub fn with_local_file_named(mut self, path: impl Into<String>, name: impl AsRef<str>) -> Self {
        self.mapper.files.push(named_file(path, name));
        self
    }

    /// Sets the memory limit of the mapper, in bytes.
    #[must_use]
    pub fn with_memory_limit(mut self, bytes: i64) -> Self {
        self.mapper.memory_limit = Some(bytes);
        self
    }

    /// Selects the input and output data formats of the mapper. The default
    /// is binary YSON. A YSON selection applies to each table. A Skiff
    /// selection must have one table schema for each table, in sequence.
    #[must_use]
    pub fn with_formats(mut self, input: DataFormat, output: DataFormat) -> Self {
        self.mapper.with_formats(input, output);
        self
    }

    /// Uses validated Skiff formats for the mapper, through [`Self::with_formats`].
    #[must_use]
    pub fn with_skiff_formats(self, input: SkiffFormat, output: SkiffFormat) -> Self {
        self.with_formats(DataFormat::skiff(input), DataFormat::skiff(output))
    }

    /// Sets an environment variable for the job, for example `RUST_BACKTRACE`.
    #[must_use]
    pub fn with_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.mapper.environment.push((key.into(), value.into()));
        self
    }

    /// Sends the input table index with each row. Without it,
    /// `Row::table_index` is always 0.
    #[must_use]
    pub fn with_input_table_index(mut self) -> Self {
        self.input_table_index = true;
        self
    }

    /// Asks for a specified job count.
    #[must_use]
    pub fn with_job_count(mut self, count: i64) -> Self {
        self.job_count = Some(count);
        self
    }

    /// Returns a message about a Skiff format with a schema count that is
    /// different from the table count of this specification, or `None`.
    /// Without this check, the client sends the specification. The cluster
    /// can then refuse it, or a job can fail in the middle of the stream
    /// after it writes output. [`Client::start_map`](crate::Client::start_map)
    /// does this check. A caller that renders with [`MapSpec::to_yson`] calls
    /// this method itself.
    #[must_use]
    pub fn skiff_table_mismatch(&self) -> Option<String> {
        skiff_table_mismatch(
            "the mapper's input_format",
            &self.mapper.input_format,
            self.inputs.len(),
            "input table",
        )
        .or_else(|| {
            skiff_table_mismatch(
                "the mapper's output_format",
                &self.mapper.output_format,
                self.outputs.len(),
                "output table",
            )
        })
    }

    /// Sets a specification field that this builder does not model.
    #[must_use]
    pub fn with_raw(mut self, key: impl Into<String>, value: YsonValue) -> Self {
        self.extra.push((key.into(), value));
        self
    }

    /// Renders the specification.
    #[must_use]
    pub fn to_yson(&self) -> YsonValue {
        let mut mapper = self.mapper.to_yson();
        if self.input_table_index {
            insert(&mut mapper, "enable_input_table_index", boolean(true));
        }

        let mut spec = map([
            ("mapper", mapper),
            ("input_table_paths", list(self.inputs.iter().map(string))),
            ("output_table_paths", list(self.outputs.iter().map(string))),
        ]);

        if let Some(count) = self.job_count {
            insert(&mut spec, "job_count", int(count));
        }
        for (key, value) in &self.extra {
            insert(&mut spec, key, value.clone());
        }
        spec
    }
}

/// A MapReduce operation. Without a mapper, the input goes directly to the
/// reducer.
#[derive(Debug, Clone)]
pub struct MapReduceSpec {
    mapper: Option<UserJob>,
    /// Applied at render time, and thus a caller can set it before
    /// `with_mapper`.
    mapper_formats: Option<(DataFormat, DataFormat)>,
    reducer: UserJob,
    /// With `memory_limit`, applied to the two phases at render time.
    files: Vec<YsonValue>,
    memory_limit: Option<i64>,
    inputs: Vec<String>,
    outputs: Vec<String>,
    reduce_by: Vec<String>,
    sort_by: Vec<String>,
    key_switch: bool,
    extra: Vec<(String, YsonValue)>,
}

impl MapReduceSpec {
    /// A MapReduce operation that runs `reducer` on `inputs`, grouped by
    /// `reduce_by`.
    #[must_use]
    pub fn new<I, O, K>(reducer: impl Into<String>, inputs: I, outputs: O, reduce_by: K) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
        O: IntoIterator,
        O::Item: Into<String>,
        K: IntoIterator,
        K::Item: Into<String>,
    {
        Self {
            mapper: None,
            mapper_formats: None,
            reducer: UserJob::new(reducer),
            files: Vec::new(),
            memory_limit: None,
            inputs: inputs.into_iter().map(Into::into).collect(),
            outputs: outputs.into_iter().map(Into::into).collect(),
            reduce_by: reduce_by.into_iter().map(Into::into).collect(),
            sort_by: Vec::new(),
            // On: without it, a `JobReader::groups` reducer gets one group.
            key_switch: true,
            extra: Vec::new(),
        }
    }

    /// Adds a mapper phase.
    #[must_use]
    pub fn with_mapper(mut self, command: impl Into<String>) -> Self {
        self.mapper = Some(UserJob::new(command));
        self
    }

    /// Selects the input and output data formats of the mapper phase, before
    /// or after [`Self::with_mapper`]. A Skiff format must have one schema for
    /// each table.
    #[must_use]
    pub fn with_mapper_formats(mut self, input: DataFormat, output: DataFormat) -> Self {
        self.mapper_formats = Some((input, output));
        self
    }

    /// Uses validated Skiff formats for the mapper, through
    /// [`Self::with_mapper_formats`].
    #[must_use]
    pub fn with_mapper_skiff_formats(self, input: SkiffFormat, output: SkiffFormat) -> Self {
        self.with_mapper_formats(DataFormat::skiff(input), DataFormat::skiff(output))
    }

    /// Selects the input and output data formats of the reducer phase. A
    /// Skiff format must have one schema for each table, in the sequence that
    /// YTsaurus uses for that phase.
    #[must_use]
    pub fn with_reducer_formats(mut self, input: DataFormat, output: DataFormat) -> Self {
        self.reducer.with_formats(input, output);
        self
    }

    /// Uses validated Skiff formats for the reducer, through
    /// [`Self::with_reducer_formats`].
    #[must_use]
    pub fn with_reducer_skiff_formats(self, input: SkiffFormat, output: SkiffFormat) -> Self {
        self.with_reducer_formats(DataFormat::skiff(input), DataFormat::skiff(output))
    }

    /// Adds a Cypress file to the two phases, because one binary usually
    /// serves the two and selects the phase from `argv[1]`. The sequence of
    /// this call and [`MapReduceSpec::with_mapper`] has no effect.
    #[must_use]
    pub fn with_local_file(self, path: impl Into<String>) -> Self {
        self.attach(string(path.into()))
    }

    /// Adds a Cypress file to the two phases with a different sandbox name
    /// (refer to [`MapSpec::with_local_file_named`]).
    #[must_use]
    pub fn with_local_file_named(self, path: impl Into<String>, name: impl AsRef<str>) -> Self {
        self.attach(named_file(path, name))
    }

    fn attach(mut self, file: YsonValue) -> Self {
        self.files.push(file);
        self
    }

    /// Sets the memory limit of the two phases, in bytes. The sequence of
    /// this call and [`MapReduceSpec::with_mapper`] has no effect.
    #[must_use]
    pub fn with_memory_limit(mut self, bytes: i64) -> Self {
        self.memory_limit = Some(bytes);
        self
    }

    /// The job specification of a phase, with the settings of the operation
    /// specification applied.
    fn phase(&self, job: &UserJob, formats: Option<&(DataFormat, DataFormat)>) -> YsonValue {
        let mut job = job.clone();
        if let Some((input, output)) = formats {
            job.with_formats(input.clone(), output.clone());
        }
        job.files.extend(self.files.iter().cloned());
        if job.memory_limit.is_none() {
            job.memory_limit = self.memory_limit;
        }
        job.to_yson()
    }

    /// Sets the sort columns, when they are different from the reduce columns.
    #[must_use]
    pub fn with_sort_by<K>(mut self, columns: K) -> Self
    where
        K: IntoIterator,
        K::Item: Into<String>,
    {
        self.sort_by = columns.into_iter().map(Into::into).collect();
        self
    }

    /// Stops the `key_switch` records for the reducer. `JobReader::groups`
    /// then gets the full input as one group.
    #[must_use]
    pub fn without_key_switch(mut self) -> Self {
        self.key_switch = false;
        self
    }

    /// The same as [`MapSpec::skiff_table_mismatch`], for the input of the
    /// mapper and the output of the reducer only. The shuffle streams have no
    /// table count here. With `mapper_output_table_count` set through
    /// [`Self::with_raw`], this method does not examine the output side, and
    /// the cluster does, as with the Go SDK.
    /// [`Client::start_map_reduce`](crate::Client::start_map_reduce) does this
    /// check.
    #[must_use]
    pub fn skiff_table_mismatch(&self) -> Option<String> {
        let split_outputs = self
            .extra
            .iter()
            .any(|(key, _)| key == "mapper_output_table_count");

        self.mapper
            .as_ref()
            .and(self.mapper_formats.as_ref())
            .and_then(|(input, _)| {
                skiff_table_mismatch(
                    "the mapper's input_format",
                    input,
                    self.inputs.len(),
                    "input table",
                )
            })
            .or_else(|| {
                if split_outputs {
                    return None;
                }
                skiff_table_mismatch(
                    "the reducer's output_format",
                    &self.reducer.output_format,
                    self.outputs.len(),
                    "output table",
                )
            })
    }

    /// Sets a specification field that this builder does not model.
    #[must_use]
    pub fn with_raw(mut self, key: impl Into<String>, value: YsonValue) -> Self {
        self.extra.push((key.into(), value));
        self
    }

    /// Renders the specification.
    #[must_use]
    pub fn to_yson(&self) -> YsonValue {
        let mut spec = map([
            ("reducer", self.phase(&self.reducer, None)),
            ("input_table_paths", list(self.inputs.iter().map(string))),
            ("output_table_paths", list(self.outputs.iter().map(string))),
            ("reduce_by", list(self.reduce_by.iter().map(string))),
        ]);

        if let Some(mapper) = &self.mapper {
            insert(
                &mut spec,
                "mapper",
                self.phase(mapper, self.mapper_formats.as_ref()),
            );
        }

        let sort_by = if self.sort_by.is_empty() {
            &self.reduce_by
        } else {
            &self.sort_by
        };
        insert(&mut spec, "sort_by", list(sort_by.iter().map(string)));

        if self.key_switch {
            // `reduce_job_io`, not `job_io`: each job type has its own I/O
            // section. The cluster ignores `job_io` here, and then there are
            // no key switches.
            insert(
                &mut spec,
                "reduce_job_io",
                map([(
                    "control_attributes",
                    map([("enable_key_switch", boolean(true))]),
                )]),
            );
        }

        for (key, value) in &self.extra {
            insert(&mut spec, key, value.clone());
        }
        spec
    }
}

/// A reduce operation on sorted input. The sort columns of the input start
/// with `reduce_by` ([`SortSpec`] sorts a table). It has no shuffle, which a
/// MapReduce operation on the same data must do.
///
/// ```
/// use ytsaurus_client::ReduceSpec;
/// let spec = ReduceSpec::new("./wordcount reduce", ["//tmp/sorted"], ["//tmp/counts"], ["word"])
///     .with_local_file("//tmp/wordcount");
/// ```
#[derive(Debug, Clone)]
pub struct ReduceSpec {
    reducer: UserJob,
    inputs: Vec<String>,
    outputs: Vec<String>,
    reduce_by: Vec<String>,
    sort_by: Vec<String>,
    job_count: Option<i64>,
    key_switch: bool,
    input_table_index: bool,
    extra: Vec<(String, YsonValue)>,
}

impl ReduceSpec {
    /// A reduce that runs `command` on `inputs`, grouped by `reduce_by`.
    #[must_use]
    pub fn new<I, O, K>(command: impl Into<String>, inputs: I, outputs: O, reduce_by: K) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
        O: IntoIterator,
        O::Item: Into<String>,
        K: IntoIterator,
        K::Item: Into<String>,
    {
        Self {
            reducer: UserJob::new(command),
            inputs: inputs.into_iter().map(Into::into).collect(),
            outputs: outputs.into_iter().map(Into::into).collect(),
            reduce_by: reduce_by.into_iter().map(Into::into).collect(),
            sort_by: Vec::new(),
            job_count: None,
            // On by default, as for a MapReduce operation.
            key_switch: true,
            input_table_index: false,
            extra: Vec::new(),
        }
    }

    /// Adds a Cypress file that the job uses, usually the worker binary.
    #[must_use]
    pub fn with_local_file(mut self, path: impl Into<String>) -> Self {
        self.reducer.files.push(string(path.into()));
        self
    }

    /// Adds a Cypress file with a different sandbox name (refer to
    /// [`MapSpec::with_local_file_named`]).
    #[must_use]
    pub fn with_local_file_named(mut self, path: impl Into<String>, name: impl AsRef<str>) -> Self {
        self.reducer.files.push(named_file(path, name));
        self
    }

    /// Sets the memory limit of the reducer, in bytes.
    #[must_use]
    pub fn with_memory_limit(mut self, bytes: i64) -> Self {
        self.reducer.memory_limit = Some(bytes);
        self
    }

    /// Selects the input and output data formats of the reducer. The default
    /// is binary YSON. A YSON selection applies to each table. A Skiff
    /// selection must have one table schema for each table, in sequence.
    ///
    /// A Skiff reducer gets key switches as a `$key_switch` boolean column.
    /// The input schema must declare that column. If not, the
    /// `SkiffJobReader` of `ytsaurus-job` does not report key switches, and a
    /// reducer that groups rows gets one group.
    #[must_use]
    pub fn with_formats(mut self, input: DataFormat, output: DataFormat) -> Self {
        self.reducer.with_formats(input, output);
        self
    }

    /// Uses validated Skiff formats for the reducer, through [`Self::with_formats`].
    #[must_use]
    pub fn with_skiff_formats(self, input: SkiffFormat, output: SkiffFormat) -> Self {
        self.with_formats(DataFormat::skiff(input), DataFormat::skiff(output))
    }

    /// Sets an environment variable for the job, for example `RUST_BACKTRACE`.
    #[must_use]
    pub fn with_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.reducer.environment.push((key.into(), value.into()));
        self
    }

    /// Sets the columns by which the input is sorted. `reduce_by` must be a
    /// prefix of them. The cluster then does a check of the sort order of the
    /// input, and the rows in a group arrive in that sort order.
    #[must_use]
    pub fn with_sort_by<K>(mut self, columns: K) -> Self
    where
        K: IntoIterator,
        K::Item: Into<String>,
    {
        self.sort_by = columns.into_iter().map(Into::into).collect();
        self
    }

    /// Asks for a specified job count.
    #[must_use]
    pub fn with_job_count(mut self, count: i64) -> Self {
        self.job_count = Some(count);
        self
    }

    /// Sends the input table index with each row. A reduce on more than one
    /// table uses it to find the table of a row.
    #[must_use]
    pub fn with_input_table_index(mut self) -> Self {
        self.input_table_index = true;
        self
    }

    /// Stops the `key_switch` records for the reducer.
    #[must_use]
    pub fn without_key_switch(mut self) -> Self {
        self.key_switch = false;
        self
    }

    /// The same as [`MapSpec::skiff_table_mismatch`]. The input format must
    /// have a schema for each input table, as in `setupSkiffInputFormat` of
    /// the Go SDK. [`Client::start_reduce`](crate::Client::start_reduce) does
    /// this check.
    #[must_use]
    pub fn skiff_table_mismatch(&self) -> Option<String> {
        skiff_table_mismatch(
            "the reducer's input_format",
            &self.reducer.input_format,
            self.inputs.len(),
            "input table",
        )
        .or_else(|| {
            skiff_table_mismatch(
                "the reducer's output_format",
                &self.reducer.output_format,
                self.outputs.len(),
                "output table",
            )
        })
    }

    /// Sets a specification field that this builder does not model.
    #[must_use]
    pub fn with_raw(mut self, key: impl Into<String>, value: YsonValue) -> Self {
        self.extra.push((key.into(), value));
        self
    }

    /// Renders the specification.
    #[must_use]
    pub fn to_yson(&self) -> YsonValue {
        let mut reducer = self.reducer.to_yson();
        if self.input_table_index {
            insert(&mut reducer, "enable_input_table_index", boolean(true));
        }

        let mut spec = map([
            ("reducer", reducer),
            ("input_table_paths", list(self.inputs.iter().map(string))),
            ("output_table_paths", list(self.outputs.iter().map(string))),
            ("reduce_by", list(self.reduce_by.iter().map(string))),
        ]);

        if !self.sort_by.is_empty() {
            insert(&mut spec, "sort_by", list(self.sort_by.iter().map(string)));
        }
        if let Some(count) = self.job_count {
            insert(&mut spec, "job_count", int(count));
        }

        if self.key_switch {
            // `job_io`, not `reduce_job_io`: a reduce has one job type. The
            // cluster ignores the incorrect section, and the reducer gets one
            // group.
            insert(
                &mut spec,
                "job_io",
                map([(
                    "control_attributes",
                    map([("enable_key_switch", boolean(true))]),
                )]),
            );
        }

        for (key, value) in &self.extra {
            insert(&mut spec, key, value.clone());
        }
        spec
    }
}

/// A sort operation, which the cluster does with no user job. Its result is
/// the sorted table that [`ReduceSpec`] must have.
///
/// ```
/// use ytsaurus_client::SortSpec;
/// let spec = SortSpec::new(["//tmp/unsorted"], "//tmp/sorted", ["word"]);
/// ```
#[derive(Debug, Clone)]
pub struct SortSpec {
    inputs: Vec<String>,
    output: String,
    sort_by: Vec<String>,
    extra: Vec<(String, YsonValue)>,
}

impl SortSpec {
    /// Sorts `inputs` into the one table `output`, in the sort order of
    /// `sort_by`.
    #[must_use]
    pub fn new<I, K>(inputs: I, output: impl Into<String>, sort_by: K) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
        K: IntoIterator,
        K::Item: Into<String>,
    {
        Self {
            inputs: inputs.into_iter().map(Into::into).collect(),
            output: output.into(),
            sort_by: sort_by.into_iter().map(Into::into).collect(),
            extra: Vec::new(),
        }
    }

    /// Sets a specification field that this builder does not model, for
    /// example `partition_count`, `data_size_per_partition_job` and the other
    /// sort parameters.
    #[must_use]
    pub fn with_raw(mut self, key: impl Into<String>, value: YsonValue) -> Self {
        self.extra.push((key.into(), value));
        self
    }

    /// Renders the specification.
    #[must_use]
    pub fn to_yson(&self) -> YsonValue {
        let mut spec = map([
            ("input_table_paths", list(self.inputs.iter().map(string))),
            // Singular, and a string: the cluster rejects `output_table_paths`.
            ("output_table_path", string(&self.output)),
            ("sort_by", list(self.sort_by.iter().map(string))),
        ]);

        for (key, value) in &self.extra {
            insert(&mut spec, key, value.clone());
        }
        spec
    }
}

/// How a merge combines its inputs
/// ([reference](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/merge)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeMode {
    /// Rows in no specified sequence. This is the default of the cluster, and
    /// it has the smallest cost.
    Unordered,
    /// Rows in the sequence of the input tables. The sequence in each table
    /// stays.
    Ordered,
    /// A sorted merge of sorted inputs, which gives a sorted table. Without
    /// [`MergeSpec::with_merge_by`], the cluster merges by the sort columns
    /// of the inputs.
    Sorted,
}

impl MergeMode {
    /// The wire name, in the form that `mode` of the specification accepts.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            MergeMode::Unordered => "unordered",
            MergeMode::Ordered => "ordered",
            MergeMode::Sorted => "sorted",
        }
    }
}

/// A merge operation: tables into one table, with no user job.
/// [`MergeMode::Sorted`] combines sorted tables and does not sort them again.
///
/// ```
/// use ytsaurus_client::{MergeMode, MergeSpec};
/// let spec = MergeSpec::new(["//tmp/monday", "//tmp/tuesday"], "//tmp/week")
///     .with_mode(MergeMode::Sorted)
///     .with_merge_by(["host"]);
/// ```
#[derive(Debug, Clone)]
pub struct MergeSpec {
    inputs: Vec<String>,
    output: String,
    mode: MergeMode,
    merge_by: Vec<String>,
    combine_chunks: Option<bool>,
    force_transform: Option<bool>,
    job_count: Option<i64>,
    extra: Vec<(String, YsonValue)>,
}

impl MergeSpec {
    /// Merges `inputs` into `output`, unordered.
    #[must_use]
    pub fn new<I>(inputs: I, output: impl Into<String>) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        Self {
            inputs: inputs.into_iter().map(Into::into).collect(),
            output: output.into(),
            mode: MergeMode::Unordered,
            merge_by: Vec::new(),
            combine_chunks: None,
            force_transform: None,
            job_count: None,
            extra: Vec::new(),
        }
    }

    /// Selects how the merge combines the inputs.
    #[must_use]
    pub fn with_mode(mut self, mode: MergeMode) -> Self {
        self.mode = mode;
        self
    }

    /// The columns by which a [`MergeMode::Sorted`] merge merges, and the
    /// sort columns of the output. Optional. When unset, the cluster uses the
    /// sort columns of the inputs. When set, it can name a prefix of them.
    #[must_use]
    pub fn with_merge_by<K>(mut self, columns: K) -> Self
    where
        K: IntoIterator,
        K::Item: Into<String>,
    {
        self.merge_by = columns.into_iter().map(Into::into).collect();
        self
    }

    /// Asks the cluster to combine small chunks while it merges. A read of a
    /// table that has many small parts is then faster.
    #[must_use]
    pub fn with_combine_chunks(mut self, combine: bool) -> Self {
        self.combine_chunks = Some(combine);
        self
    }

    /// Runs jobs also where a new link to the chunks is sufficient. This is
    /// necessary to write the data again, for example to change the
    /// compression codec or the erasure coding.
    #[must_use]
    pub fn with_force_transform(mut self, force: bool) -> Self {
        self.force_transform = Some(force);
        self
    }

    /// Asks for a job count, which overrides `data_size_per_job`.
    #[must_use]
    pub fn with_job_count(mut self, count: i64) -> Self {
        self.job_count = Some(count);
        self
    }

    /// Sets a specification field that this builder does not model, for
    /// example `data_size_per_job` and `schema_inference_mode`.
    #[must_use]
    pub fn with_raw(mut self, key: impl Into<String>, value: YsonValue) -> Self {
        self.extra.push((key.into(), value));
        self
    }

    /// Renders the specification.
    #[must_use]
    pub fn to_yson(&self) -> YsonValue {
        let mut spec = map([
            ("input_table_paths", list(self.inputs.iter().map(string))),
            // Singular, as in a sort: a merge writes one table.
            ("output_table_path", string(&self.output)),
            ("mode", string(self.mode.as_str())),
        ]);

        if !self.merge_by.is_empty() {
            insert(
                &mut spec,
                "merge_by",
                list(self.merge_by.iter().map(string)),
            );
        }
        if let Some(combine) = self.combine_chunks {
            insert(&mut spec, "combine_chunks", boolean(combine));
        }
        if let Some(force) = self.force_transform {
            insert(&mut spec, "force_transform", boolean(force));
        }
        if let Some(count) = self.job_count {
            insert(&mut spec, "job_count", int(count));
        }

        for (key, value) in &self.extra {
            insert(&mut spec, key, value.clone());
        }
        spec
    }
}

/// An erase operation: deletes in place the rows that the row range of the
/// path names, as in `//tmp/log[#10:#100]`. Without a range it erases all rows
/// and keeps the table and its schema.
///
/// ```
/// use ytsaurus_client::EraseSpec;
/// let all = EraseSpec::new("//tmp/log");
/// let first_ten = EraseSpec::new("//tmp/log[#0:#10]");
/// ```
#[derive(Debug, Clone)]
pub struct EraseSpec {
    table: String,
    combine_chunks: Option<bool>,
    extra: Vec<(String, YsonValue)>,
}

impl EraseSpec {
    /// Erases the rows that `table` names. The range is in the path as text.
    /// This constructor does not accept a [`TablePath`](crate::TablePath).
    #[must_use]
    pub fn new(table: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            combine_chunks: None,
            extra: Vec::new(),
        }
    }

    /// Asks the cluster to combine the data that stays into larger chunks.
    #[must_use]
    pub fn with_combine_chunks(mut self, combine: bool) -> Self {
        self.combine_chunks = Some(combine);
        self
    }

    /// Sets a specification field that this builder does not model.
    #[must_use]
    pub fn with_raw(mut self, key: impl Into<String>, value: YsonValue) -> Self {
        self.extra.push((key.into(), value));
        self
    }

    /// Renders the specification.
    #[must_use]
    pub fn to_yson(&self) -> YsonValue {
        // `table_path`: an erase reads and writes one table, and names it one
        // time.
        let mut spec = map([("table_path", string(&self.table))]);

        if let Some(combine) = self.combine_chunks {
            insert(&mut spec, "combine_chunks", boolean(combine));
        }
        for (key, value) in &self.extra {
            insert(&mut spec, key, value.clone());
        }
        spec
    }
}

/// A remote-copy operation: a table from a different cluster to this cluster.
/// `cluster_name` is the source, with the name that the configuration of this
/// cluster gives it. The operation runs on this cluster and writes to this
/// cluster.
///
/// ```
/// use ytsaurus_client::RemoteCopySpec;
/// let spec = RemoteCopySpec::new("hahn", ["//tmp/theirs"], "//tmp/ours")
///     .with_copy_attributes(true);
/// ```
#[derive(Debug, Clone)]
pub struct RemoteCopySpec {
    cluster_name: String,
    inputs: Vec<String>,
    output: String,
    network_name: Option<String>,
    copy_attributes: Option<bool>,
    attribute_keys: Vec<String>,
    extra: Vec<(String, YsonValue)>,
}

impl RemoteCopySpec {
    /// Copies `inputs` from the cluster `cluster_name` into `output` on this
    /// cluster.
    #[must_use]
    pub fn new<I>(cluster_name: impl Into<String>, inputs: I, output: impl Into<String>) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        Self {
            cluster_name: cluster_name.into(),
            inputs: inputs.into_iter().map(Into::into).collect(),
            output: output.into(),
            network_name: None,
            copy_attributes: None,
            attribute_keys: Vec::new(),
            extra: Vec::new(),
        }
    }

    /// Uses a named network to connect to the source cluster, for
    /// installations that have more than one network.
    #[must_use]
    pub fn with_network_name(mut self, network: impl Into<String>) -> Self {
        self.network_name = Some(network.into());
        self
    }

    /// Copies the attributes of the source table with its rows. By default,
    /// the cluster does not copy them.
    #[must_use]
    pub fn with_copy_attributes(mut self, copy: bool) -> Self {
        self.copy_attributes = Some(copy);
        self
    }

    /// Copies only these attributes. This has an effect only with
    /// [`RemoteCopySpec::with_copy_attributes`].
    #[must_use]
    pub fn with_attribute_keys<K>(mut self, keys: K) -> Self
    where
        K: IntoIterator,
        K::Item: Into<String>,
    {
        self.attribute_keys = keys.into_iter().map(Into::into).collect();
        self
    }

    /// Sets a specification field that this builder does not model, for
    /// example `cluster_connection`, `schema_inference_mode` and
    /// `allow_unfrozen_input_tables`.
    #[must_use]
    pub fn with_raw(mut self, key: impl Into<String>, value: YsonValue) -> Self {
        self.extra.push((key.into(), value));
        self
    }

    /// Renders the specification.
    #[must_use]
    pub fn to_yson(&self) -> YsonValue {
        let mut spec = map([
            ("cluster_name", string(&self.cluster_name)),
            ("input_table_paths", list(self.inputs.iter().map(string))),
            ("output_table_path", string(&self.output)),
        ]);

        if let Some(network) = &self.network_name {
            insert(&mut spec, "network_name", string(network));
        }
        if let Some(copy) = self.copy_attributes {
            insert(&mut spec, "copy_attributes", boolean(copy));
        }
        if !self.attribute_keys.is_empty() {
            insert(
                &mut spec,
                "attribute_keys",
                list(self.attribute_keys.iter().map(string)),
            );
        }

        for (key, value) in &self.extra {
            insert(&mut spec, key, value.clone());
        }
        spec
    }
}

/// One task of a vanilla operation: a named group of jobs that are the same.
/// The scheduler makes sure that `job_count` of them run.
#[derive(Debug, Clone)]
pub struct VanillaTask {
    name: String,
    job: UserJob,
    job_count: i64,
    outputs: Vec<String>,
    extra: Vec<(String, YsonValue)>,
}

impl VanillaTask {
    /// `job_count` jobs that run `command`, with the name `name`. The web
    /// interface and the progress of the operation show that name.
    #[must_use]
    pub fn new(name: impl Into<String>, command: impl Into<String>, job_count: i64) -> Self {
        Self {
            name: name.into(),
            job: UserJob::new(command),
            job_count,
            outputs: Vec::new(),
            extra: Vec::new(),
        }
    }

    /// Adds a Cypress file that the jobs use, usually the worker binary.
    #[must_use]
    pub fn with_local_file(mut self, path: impl Into<String>) -> Self {
        self.job.files.push(string(path.into()));
        self
    }

    /// Adds a Cypress file with a different sandbox name (refer to
    /// [`MapSpec::with_local_file_named`]).
    #[must_use]
    pub fn with_local_file_named(mut self, path: impl Into<String>, name: impl AsRef<str>) -> Self {
        self.job.files.push(named_file(path, name));
        self
    }

    /// Sets the tables that these jobs write: table `k` on descriptor
    /// `3k + 1`, as in each other operation.
    #[must_use]
    pub fn with_outputs<O>(mut self, paths: O) -> Self
    where
        O: IntoIterator,
        O::Item: Into<String>,
    {
        self.outputs = paths.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the memory limit of these jobs, in bytes.
    #[must_use]
    pub fn with_memory_limit(mut self, bytes: i64) -> Self {
        self.job.memory_limit = Some(bytes);
        self
    }

    /// Selects the data format that these jobs write. The input format stays
    /// binary YSON, because a vanilla task has no input. A Skiff selection
    /// must have one schema for each table that [`Self::with_outputs`] set,
    /// in sequence.
    #[must_use]
    pub fn with_output_format(mut self, output: DataFormat) -> Self {
        self.job.output_format = output;
        self
    }

    /// Uses a validated Skiff format for the output of these jobs, through
    /// [`Self::with_output_format`].
    #[must_use]
    pub fn with_skiff_output_format(self, output: SkiffFormat) -> Self {
        self.with_output_format(DataFormat::skiff(output))
    }

    /// Sets an environment variable for these jobs.
    #[must_use]
    pub fn with_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.job.environment.push((key.into(), value.into()));
        self
    }

    /// Sets a task field that this builder does not model, for example
    /// `gang_options` for a coordinated distributed process.
    #[must_use]
    pub fn with_raw(mut self, key: impl Into<String>, value: YsonValue) -> Self {
        self.extra.push((key.into(), value));
        self
    }

    fn to_yson(&self) -> YsonValue {
        let mut task = self.job.to_yson();
        insert(&mut task, "job_count", int(self.job_count));
        // Always sent: an empty list tells the cluster that a task has no
        // outputs.
        insert(
            &mut task,
            "output_table_paths",
            list(self.outputs.iter().map(string)),
        );

        for (key, value) in &self.extra {
            insert(&mut task, key, value.clone());
        }
        task
    }
}

/// A vanilla operation: jobs with no input tables, for work that is not a
/// transformation of a table. The cluster makes sure that the `job_count`
/// jobs of each task run. The coordination of the jobs is the work of the
/// user.
///
/// ```
/// use ytsaurus_client::{VanillaSpec, VanillaTask};
/// let spec = VanillaSpec::new(
///     VanillaTask::new("worker", "./my_job", 4)
///         .with_local_file("//tmp/my_job")
///         .with_outputs(["//tmp/results"]),
/// );
/// ```
#[derive(Debug, Clone)]
pub struct VanillaSpec {
    tasks: Vec<VanillaTask>,
    extra: Vec<(String, YsonValue)>,
}

impl VanillaSpec {
    /// An operation with one task.
    #[must_use]
    pub fn new(task: VanillaTask) -> Self {
        Self {
            tasks: vec![task],
            extra: Vec::new(),
        }
    }

    /// Adds one more task, which must have its own name (refer to
    /// [`VanillaSpec::duplicate_task`]).
    #[must_use]
    pub fn with_task(mut self, task: VanillaTask) -> Self {
        self.tasks.push(task);
        self
    }

    /// The name that two tasks have, if there is one. The key of a task is
    /// its name. Thus the second task replaces the first, and the operation
    /// completes after it ran only a part of the work.
    /// [`Client::start_vanilla`](crate::Client::start_vanilla) does this
    /// check. A caller that renders with [`VanillaSpec::to_yson`] calls this
    /// method itself.
    #[must_use]
    pub fn duplicate_task(&self) -> Option<&str> {
        let mut seen = std::collections::HashSet::new();
        self.tasks
            .iter()
            .find(|task| !seen.insert(task.name.as_str()))
            .map(|task| task.name.as_str())
    }

    /// The same as [`MapSpec::skiff_table_mismatch`], for the output format
    /// of each task. [`Client::start_vanilla`](crate::Client::start_vanilla)
    /// does this check.
    #[must_use]
    pub fn skiff_table_mismatch(&self) -> Option<String> {
        self.tasks.iter().find_map(|task| {
            skiff_table_mismatch(
                &format!("task {:?}'s output_format", task.name),
                &task.job.output_format,
                task.outputs.len(),
                "output table",
            )
        })
    }

    /// Sets a specification field that this builder does not model.
    #[must_use]
    pub fn with_raw(mut self, key: impl Into<String>, value: YsonValue) -> Self {
        self.extra.push((key.into(), value));
        self
    }

    /// Renders the specification.
    #[must_use]
    pub fn to_yson(&self) -> YsonValue {
        let mut spec = map([(
            "tasks",
            map(self
                .tasks
                .iter()
                .map(|task| (task.name.as_str(), task.to_yson()))),
        )]);

        for (key, value) in &self.extra {
            insert(&mut spec, key, value.clone());
        }
        spec
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ytsaurus_skiff::{Schema, SchemaRef, WireType};
    use ytsaurus_yson::{YsonFormat, to_string};

    fn render(v: &YsonValue) -> String {
        to_string(v, YsonFormat::Text).expect("encodes")
    }

    fn skiff_format(column: &str) -> SkiffFormat {
        SkiffFormat::new(vec![SchemaRef::Inline(Schema::tuple([Schema::named(
            column,
            WireType::Uint64,
        )]))])
        .expect("a named tuple is a table schema")
    }

    fn skiff_tables(columns: &[&str]) -> SkiffFormat {
        SkiffFormat::new(
            columns
                .iter()
                .map(|column| {
                    SchemaRef::Inline(Schema::tuple([Schema::named(*column, WireType::Uint64)]))
                })
                .collect(),
        )
        .expect("named tuples are table schemas")
    }

    #[test]
    fn a_map_skiff_format_needs_one_schema_per_table() {
        let two_in_one_out = MapSpec::new("./w", ["//a", "//b"], ["//out"]);

        let short_input = two_in_one_out
            .clone()
            .with_skiff_formats(skiff_tables(&["source"]), skiff_tables(&["result"]));
        let reason = short_input
            .skiff_table_mismatch()
            .expect("one schema cannot describe two input tables");
        assert!(reason.contains("input_format"), "{reason}");
        assert!(reason.contains("1 Skiff table schema,"), "{reason}");
        assert!(reason.contains("2 input tables"), "{reason}");

        let long_output = two_in_one_out
            .clone()
            .with_skiff_formats(skiff_tables(&["a", "b"]), skiff_tables(&["x", "y"]));
        let reason = long_output
            .skiff_table_mismatch()
            .expect("two schemas cannot describe one output table");
        assert!(reason.contains("output_format"), "{reason}");

        assert!(
            two_in_one_out
                .clone()
                .with_skiff_formats(skiff_tables(&["a", "b"]), skiff_tables(&["x"]))
                .skiff_table_mismatch()
                .is_none()
        );
        // A YSON selection applies to each table, and thus has no count.
        assert!(two_in_one_out.skiff_table_mismatch().is_none());
    }

    #[test]
    fn a_reduce_skiff_format_needs_one_schema_per_table() {
        let spec = ReduceSpec::new("./w", ["//a", "//b"], ["//out"], ["key"]);

        let reason = spec
            .clone()
            .with_skiff_formats(skiff_tables(&["source"]), skiff_tables(&["result"]))
            .skiff_table_mismatch()
            .expect("a reduce input format describes every input table");
        assert!(reason.contains("input_format"), "{reason}");

        assert!(
            spec.with_skiff_formats(skiff_tables(&["a", "b"]), skiff_tables(&["x"]))
                .skiff_table_mismatch()
                .is_none()
        );
    }

    #[test]
    fn map_reduce_checks_the_counts_it_knows_and_leaves_the_shuffle_alone() {
        let spec = MapReduceSpec::new("./r", ["//a", "//b"], ["//out"], ["key"])
            .with_mapper("./m")
            .with_mapper_skiff_formats(skiff_tables(&["one"]), skiff_tables(&["shuffle"]));
        let reason = spec
            .skiff_table_mismatch()
            .expect("the mapper still reads the operation's input tables");
        assert!(reason.contains("input_format"), "{reason}");

        // The format has two schemas, and this builder renders one shuffle
        // stream. The method does not guess that count.
        let shuffle = MapReduceSpec::new("./r", ["//a"], ["//out"], ["key"])
            .with_mapper("./m")
            .with_mapper_skiff_formats(skiff_tables(&["one"]), skiff_tables(&["x", "y"]))
            .with_reducer_skiff_formats(skiff_tables(&["x", "y"]), skiff_tables(&["out"]));
        assert!(shuffle.skiff_table_mismatch().is_none());
    }

    #[test]
    fn a_vanilla_task_skiff_output_needs_one_schema_per_output() {
        let spec = VanillaSpec::new(
            VanillaTask::new("worker", "./w", 1)
                .with_outputs(["//one"])
                .with_skiff_output_format(skiff_tables(&["a", "b"])),
        );
        let reason = spec
            .skiff_table_mismatch()
            .expect("two schemas cannot describe one output table");
        assert!(reason.contains(r#"task "worker""#), "{reason}");

        assert!(
            VanillaSpec::new(
                VanillaTask::new("worker", "./w", 1)
                    .with_outputs(["//one"])
                    .with_skiff_output_format(skiff_tables(&["a"])),
            )
            .skiff_table_mismatch()
            .is_none()
        );
    }

    #[test]
    fn a_map_spec_carries_what_the_operation_needs() {
        let spec = MapSpec::new("./cat", ["//tmp/in"], ["//tmp/out"])
            .with_local_file("//tmp/cat")
            .with_memory_limit(1024);
        let out = render(&spec.to_yson());

        assert!(out.contains(r#"command="./cat""#), "{out}");
        assert!(out.contains(r#"file_paths=["//tmp/cat"]"#), "{out}");
        assert!(out.contains("memory_limit=1024"), "{out}");
        assert!(out.contains(r#"input_table_paths=["//tmp/in"]"#), "{out}");
        assert!(out.contains(r#"output_table_paths=["//tmp/out"]"#), "{out}");
        assert!(out.contains("input_format=<format=binary>yson"), "{out}");
    }

    #[test]
    fn multiple_outputs_are_preserved_in_order() {
        let spec = MapSpec::new("./cat", ["//tmp/a", "//tmp/b"], ["//tmp/x", "//tmp/y"]);
        let out = render(&spec.to_yson());
        assert!(
            out.contains(r#"input_table_paths=["//tmp/a";"//tmp/b"]"#),
            "{out}"
        );
        assert!(
            out.contains(r#"output_table_paths=["//tmp/x";"//tmp/y"]"#),
            "{out}"
        );
    }

    #[test]
    fn map_can_select_schema_checked_skiff_for_both_directions() {
        let out = render(
            &MapSpec::new("./worker", ["//in"], ["//out"])
                .with_skiff_formats(skiff_format("source"), skiff_format("result"))
                .to_yson(),
        );

        assert!(out.contains("input_format=<table_skiff_schemas="), "{out}");
        assert!(out.contains("output_format=<table_skiff_schemas="), "{out}");
        assert!(out.contains("name=source"), "{out}");
        assert!(out.contains("name=result"), "{out}");
        assert!(!out.contains("format=binary"), "{out}");
    }

    #[test]
    fn map_can_select_yson_and_skiff_through_the_shared_format_enum() {
        let out = render(
            &MapSpec::new("./worker", ["//in"], ["//out"])
                .with_formats(
                    DataFormat::text_yson(),
                    DataFormat::skiff(skiff_format("result")),
                )
                .to_yson(),
        );

        assert!(out.contains("input_format=<format=text>yson"), "{out}");
        assert!(out.contains("output_format=<table_skiff_schemas="), "{out}");
        assert!(out.contains("name=result"), "{out}");
    }

    #[test]
    fn table_index_is_off_unless_asked_for() {
        let plain = render(&MapSpec::new("./c", ["//i"], ["//o"]).to_yson());
        assert!(!plain.contains("enable_input_table_index"), "{plain}");

        let asked = render(
            &MapSpec::new("./c", ["//i"], ["//o"])
                .with_input_table_index()
                .to_yson(),
        );
        assert!(asked.contains("enable_input_table_index=%true"), "{asked}");
    }

    /// The error that this test prevents: in a MapReduce operation the
    /// section of the reducer is `reduce_job_io`, and the cluster ignores
    /// `job_io` with no message.
    #[test]
    fn map_reduce_puts_key_switch_under_reduce_job_io() {
        let spec = MapReduceSpec::new("./wc reduce", ["//in"], ["//out"], ["word"])
            .with_mapper("./wc map");
        let out = render(&spec.to_yson());

        assert!(
            out.contains("reduce_job_io={control_attributes={enable_key_switch=%true}}"),
            "{out}"
        );
        // `reduce_job_io` ends with `job_io`, and thus a plain substring
        // check always passes. The check uses the start of the key.
        assert!(
            !out.contains(";job_io=") && !out.contains("{job_io="),
            "must not use the plain job_io section: {out}"
        );
    }

    #[test]
    fn map_reduce_can_select_skiff_per_job_phase() {
        let out = render(
            &MapReduceSpec::new("./worker reduce", ["//in"], ["//out"], ["key"])
                .with_mapper("./worker map")
                .with_mapper_skiff_formats(skiff_format("map_input"), skiff_format("map_output"))
                .with_reducer_skiff_formats(
                    skiff_format("reduce_input"),
                    skiff_format("reduce_output"),
                )
                .to_yson(),
        );

        for column in ["map_input", "map_output", "reduce_input", "reduce_output"] {
            assert!(out.contains(&format!("name={column}")), "{out}");
        }
        assert_eq!(
            out.matches("input_format=<table_skiff_schemas=").count(),
            2,
            "{out}"
        );
        assert_eq!(
            out.matches("output_format=<table_skiff_schemas=").count(),
            2,
            "{out}"
        );
    }

    /// A caller can select formats for a phase that is not there at that
    /// time. Thus the two call sequences must render the same specification.
    #[test]
    fn a_mapper_added_last_still_gets_its_formats() {
        let before = render(
            &MapReduceSpec::new("./r", ["//in"], ["//out"], ["k"])
                .with_mapper_skiff_formats(skiff_format("map_input"), skiff_format("map_output"))
                .with_mapper("./m")
                .to_yson(),
        );
        let after = render(
            &MapReduceSpec::new("./r", ["//in"], ["//out"], ["k"])
                .with_mapper("./m")
                .with_mapper_skiff_formats(skiff_format("map_input"), skiff_format("map_output"))
                .to_yson(),
        );

        assert_eq!(before, after);
        assert!(before.contains("name=map_input"), "{before}");
        assert!(before.contains("name=map_output"), "{before}");
    }

    #[test]
    fn key_switch_can_be_turned_off() {
        let out = render(
            &MapReduceSpec::new("./r", ["//in"], ["//out"], ["k"])
                .without_key_switch()
                .to_yson(),
        );
        assert!(!out.contains("enable_key_switch"), "{out}");
    }

    #[test]
    fn sort_by_defaults_to_reduce_by() {
        let out = render(&MapReduceSpec::new("./r", ["//in"], ["//out"], ["k"]).to_yson());
        assert!(out.contains("sort_by=[k]"), "{out}");

        let out = render(
            &MapReduceSpec::new("./r", ["//in"], ["//out"], ["k"])
                .with_sort_by(["k", "ts"])
                .to_yson(),
        );
        assert!(out.contains("sort_by=[k;ts]"), "{out}");
    }

    #[test]
    fn one_file_reaches_both_phases() {
        let out = render(
            &MapReduceSpec::new("./w reduce", ["//in"], ["//out"], ["k"])
                .with_mapper("./w map")
                .with_local_file("//tmp/w")
                .to_yson(),
        );
        assert_eq!(
            out.matches(r#"file_paths=["//tmp/w"]"#).count(),
            2,
            "the binary must be attached to both phases: {out}"
        );
    }

    /// The sequence of the builder calls must not change the program: a file
    /// or a memory limit added before `with_mapper` also gets to the mapper.
    #[test]
    fn a_mapper_added_last_still_gets_the_files_and_the_limit() {
        let out = render(
            &MapReduceSpec::new("./w reduce", ["//in"], ["//out"], ["k"])
                .with_local_file("//tmp/w")
                .with_memory_limit(512 * 1024 * 1024)
                .with_mapper("./w map")
                .to_yson(),
        );
        assert_eq!(
            out.matches(r#"file_paths=["//tmp/w"]"#).count(),
            2,
            "the binary must reach both phases whatever the call order: {out}"
        );
        assert_eq!(
            out.matches("memory_limit=536870912").count(),
            2,
            "the limit must reach both phases whatever the call order: {out}"
        );
    }

    /// A file in the file cache has its hash as its name. Thus the sandbox
    /// name must come from an attribute, or the command of the job finds no
    /// file to run.
    #[test]
    fn a_named_file_carries_its_sandbox_name() {
        let cached = "//tmp/yt_wrapper/file_storage/new_cache/da/2c76e46b90e8b9d5ec25397e14c043da";
        let out = render(
            &MapSpec::new("./cat", ["//i"], ["//o"])
                .with_local_file_named(cached, "cat")
                .to_yson(),
        );

        assert!(out.contains("file_name=cat"), "{out}");
        assert!(out.contains(cached), "{out}");
    }

    #[test]
    fn a_named_file_reaches_both_map_reduce_phases() {
        let out = render(
            &MapReduceSpec::new("./w reduce", ["//in"], ["//out"], ["k"])
                .with_mapper("./w map")
                .with_local_file_named("//tmp/cache/ab/cd", "w")
                .to_yson(),
        );
        assert_eq!(
            out.matches("file_name=w").count(),
            2,
            "the binary must be attached to both phases: {out}"
        );
    }

    #[test]
    fn a_plain_file_gets_no_attributes() {
        let out = render(
            &MapSpec::new("./cat", ["//i"], ["//o"])
                .with_local_file("//tmp/cat")
                .to_yson(),
        );
        assert!(out.contains(r#"file_paths=["//tmp/cat"]"#), "{out}");
    }

    #[test]
    fn raw_fields_land_in_the_spec() {
        let out = render(
            &MapSpec::new("./c", ["//i"], ["//o"])
                .with_raw("max_failed_job_count", int(3))
                .to_yson(),
        );
        assert!(out.contains("max_failed_job_count=3"), "{out}");
    }

    /// All nine types that the cluster registers. Without a name in this
    /// enum, a caller cannot start the last four types. A hand-built
    /// specification does not help, because the type is a parameter of the
    /// command and not a part of the specification.
    #[test]
    fn operation_type_wire_names() {
        assert_eq!(OperationType::Map.as_str(), "map");
        assert_eq!(OperationType::MapReduce.as_str(), "map_reduce");
        assert_eq!(OperationType::Reduce.as_str(), "reduce");
        assert_eq!(OperationType::Sort.as_str(), "sort");
        assert_eq!(OperationType::Vanilla.as_str(), "vanilla");
        assert_eq!(OperationType::Merge.as_str(), "merge");
        assert_eq!(OperationType::Erase.as_str(), "erase");
        assert_eq!(OperationType::RemoteCopy.as_str(), "remote_copy");
        assert_eq!(OperationType::JoinReduce.as_str(), "join_reduce");
    }

    #[test]
    fn merge_mode_wire_names() {
        assert_eq!(MergeMode::Unordered.as_str(), "unordered");
        assert_eq!(MergeMode::Ordered.as_str(), "ordered");
        assert_eq!(MergeMode::Sorted.as_str(), "sorted");
    }

    /// A merge writes one table and names it `output_table_path`, the
    /// singular name that a sort uses. The cluster rejects the plural.
    #[test]
    fn a_merge_spec_names_one_output() {
        let out = render(&MergeSpec::new(["//tmp/a", "//tmp/b"], "//tmp/all").to_yson());

        assert!(
            out.contains(r#"input_table_paths=["//tmp/a";"//tmp/b"]"#),
            "{out}"
        );
        assert!(out.contains(r#"output_table_path="//tmp/all""#), "{out}");
        assert!(
            out.contains("mode=unordered"),
            "the cheapest mode is the default, and it is sent rather than \
             assumed: {out}"
        );
        assert!(!out.contains("merge_by"), "{out}");
    }

    #[test]
    fn a_sorted_merge_carries_its_key() {
        let spec = MergeSpec::new(["//tmp/a"], "//tmp/all")
            .with_mode(MergeMode::Sorted)
            .with_merge_by(["host", "day"])
            .with_combine_chunks(true)
            .with_job_count(4);
        let out = render(&spec.to_yson());

        assert!(out.contains("mode=sorted"), "{out}");
        // Unquoted: the text writer removes the quotation marks from a string
        // that looks like an identifier, and YSON accepts the two forms.
        assert!(out.contains("merge_by=[host;day]"), "{out}");
        assert!(out.contains("combine_chunks=%true"), "{out}");
        assert!(out.contains("job_count=4"), "{out}");
        let _ = spec;
    }

    /// Measured on a cluster: the cluster accepts this, and gets the key from
    /// the sort columns that the inputs have. It returns the output sorted by
    /// them. Thus the specification must render without `merge_by`, and the
    /// builder must not invent one.
    #[test]
    fn a_sorted_merge_may_leave_its_key_to_the_cluster() {
        let out = render(
            &MergeSpec::new(["//tmp/a"], "//tmp/all")
                .with_mode(MergeMode::Sorted)
                .to_yson(),
        );

        assert!(out.contains("mode=sorted"), "{out}");
        assert!(
            !out.contains("merge_by"),
            "an absent key is the request to infer one: {out}"
        );
    }

    /// `with_raw` is the method for fields that the builder does not model. A
    /// key set through it must get to the cluster as each other key does.
    #[test]
    fn a_key_set_through_the_escape_hatch_is_rendered() {
        let out = render(
            &MergeSpec::new(["//tmp/a"], "//tmp/all")
                .with_mode(MergeMode::Sorted)
                .with_raw("merge_by", list([string("host")]))
                .to_yson(),
        );
        assert!(out.contains("merge_by=[host]"), "{out}");
    }

    /// An erase names one table with `table_path`, because it reads and
    /// writes the same table. The rows to delete are a range on the path.
    #[test]
    fn an_erase_spec_names_the_table_once() {
        let out = render(&EraseSpec::new("//tmp/log[#0:#10]").to_yson());

        assert_eq!(out, r#"{table_path="//tmp/log[#0:#10]"}"#);
    }

    #[test]
    fn an_erase_spec_can_ask_for_compaction() {
        let out = render(
            &EraseSpec::new("//tmp/log")
                .with_combine_chunks(true)
                .to_yson(),
        );
        assert!(out.contains("combine_chunks=%true"), "{out}");
    }

    #[test]
    fn a_remote_copy_spec_names_the_source_cluster() {
        let spec = RemoteCopySpec::new("hahn", ["//tmp/theirs"], "//tmp/ours")
            .with_network_name("fastbone")
            .with_copy_attributes(true)
            .with_attribute_keys(["expiration_time"]);
        let out = render(&spec.to_yson());

        assert!(out.contains("cluster_name=hahn"), "{out}");
        assert!(
            out.contains(r#"input_table_paths=["//tmp/theirs"]"#),
            "{out}"
        );
        assert!(out.contains(r#"output_table_path="//tmp/ours""#), "{out}");
        assert!(out.contains("network_name=fastbone"), "{out}");
        assert!(out.contains("copy_attributes=%true"), "{out}");
        assert!(out.contains("attribute_keys=[expiration_time]"), "{out}");
    }

    #[test]
    fn the_new_specs_take_raw_fields_too() {
        let merge = render(
            &MergeSpec::new(["//i"], "//o")
                .with_raw("schema_inference_mode", string("from_output"))
                .to_yson(),
        );
        assert!(
            merge.contains("schema_inference_mode=from_output"),
            "{merge}"
        );

        let erase = render(
            &EraseSpec::new("//t")
                .with_raw("schema_inference_mode", string("auto"))
                .to_yson(),
        );
        assert!(erase.contains("schema_inference_mode=auto"), "{erase}");

        let copy = render(
            &RemoteCopySpec::new("c", ["//i"], "//o")
                .with_raw("allow_unfrozen_input_tables", boolean(true))
                .to_yson(),
        );
        assert!(copy.contains("allow_unfrozen_input_tables=%true"), "{copy}");
    }

    /// The opposite of the MapReduce case: a reduce has one job type, and
    /// thus its section is the plain `job_io`.
    #[test]
    fn reduce_puts_key_switch_under_job_io() {
        let out =
            render(&ReduceSpec::new("./wc reduce", ["//sorted"], ["//out"], ["word"]).to_yson());

        assert!(
            out.contains("job_io={control_attributes={enable_key_switch=%true}}"),
            "{out}"
        );
        assert!(
            !out.contains("reduce_job_io"),
            "reduce_job_io belongs to map-reduce, not to reduce: {out}"
        );
    }

    #[test]
    fn a_reduce_spec_carries_what_the_operation_needs() {
        let spec = ReduceSpec::new("./wc reduce", ["//tmp/sorted"], ["//tmp/counts"], ["word"])
            .with_local_file("//tmp/wc")
            .with_memory_limit(1024)
            .with_job_count(2);
        let out = render(&spec.to_yson());

        assert!(out.contains(r#"command="./wc reduce""#), "{out}");
        assert!(out.contains(r#"file_paths=["//tmp/wc"]"#), "{out}");
        assert!(out.contains("memory_limit=1024"), "{out}");
        assert!(out.contains("reduce_by=[word]"), "{out}");
        assert!(out.contains("job_count=2"), "{out}");
        assert!(out.contains("input_format=<format=binary>yson"), "{out}");
    }

    /// Different from a MapReduce operation: the specification omits
    /// `sort_by` when the caller did not set it. The default of the cluster
    /// is `reduce_by`, and an explicit `sort_by` starts a check of the sort
    /// order that the caller did not ask for.
    #[test]
    fn reduce_sort_by_is_only_sent_when_set() {
        let plain = render(&ReduceSpec::new("./r", ["//in"], ["//out"], ["k"]).to_yson());
        assert!(!plain.contains("sort_by"), "{plain}");

        let asked = render(
            &ReduceSpec::new("./r", ["//in"], ["//out"], ["k"])
                .with_sort_by(["k", "ts"])
                .to_yson(),
        );
        assert!(asked.contains("sort_by=[k;ts]"), "{asked}");
    }

    #[test]
    fn reduce_table_index_is_off_unless_asked_for() {
        let plain = render(&ReduceSpec::new("./r", ["//a", "//b"], ["//o"], ["k"]).to_yson());
        assert!(!plain.contains("enable_input_table_index"), "{plain}");

        let asked = render(
            &ReduceSpec::new("./r", ["//a", "//b"], ["//o"], ["k"])
                .with_input_table_index()
                .to_yson(),
        );
        assert!(asked.contains("enable_input_table_index=%true"), "{asked}");
    }

    /// The output of a sort is one table and the field is singular. The
    /// plural name of each other operation is the easy error.
    #[test]
    fn sort_writes_one_table_through_a_singular_field() {
        let out = render(&SortSpec::new(["//a", "//b"], "//sorted", ["key", "sub"]).to_yson());

        assert!(out.contains(r#"output_table_path="//sorted""#), "{out}");
        assert!(!out.contains("output_table_paths"), "{out}");
        assert!(out.contains(r#"input_table_paths=["//a";"//b"]"#), "{out}");
        assert!(out.contains("sort_by=[key;sub]"), "{out}");
    }

    #[test]
    fn a_sort_spec_has_no_user_job() {
        let out = render(&SortSpec::new(["//a"], "//sorted", ["key"]).to_yson());
        assert!(
            !out.contains("command"),
            "the cluster sorts, not a job: {out}"
        );
        assert!(!out.contains("input_format"), "{out}");
    }

    #[test]
    fn a_vanilla_spec_describes_its_tasks() {
        let out = render(
            &VanillaSpec::new(
                VanillaTask::new("worker", "./my_job", 4)
                    .with_local_file("//tmp/my_job")
                    .with_outputs(["//tmp/results"])
                    .with_memory_limit(1024),
            )
            .with_task(VanillaTask::new("master", "./my_job master", 1))
            .with_raw("max_failed_job_count", int(1))
            .to_yson(),
        );

        assert!(out.contains("tasks={"), "{out}");
        assert!(out.contains("worker={"), "{out}");
        assert!(out.contains("master={"), "{out}");
        assert!(out.contains("job_count=4"), "{out}");
        assert!(out.contains("job_count=1"), "{out}");
        assert!(
            out.contains(r#"output_table_paths=["//tmp/results"]"#),
            "{out}"
        );
        assert!(out.contains("max_failed_job_count=1"), "{out}");
        // No input: that makes it a vanilla operation.
        assert!(!out.contains("input_table_paths"), "{out}");
    }

    #[test]
    fn reduce_can_select_skiff_for_both_directions() {
        let out = render(
            &ReduceSpec::new("./worker", ["//in"], ["//out"], ["key"])
                .with_skiff_formats(skiff_format("reduce_input"), skiff_format("reduce_output"))
                .to_yson(),
        );

        assert!(out.contains("input_format=<table_skiff_schemas="), "{out}");
        assert!(out.contains("output_format=<table_skiff_schemas="), "{out}");
        assert!(out.contains("name=reduce_input"), "{out}");
        assert!(out.contains("name=reduce_output"), "{out}");
        assert!(!out.contains("format=binary"), "{out}");
        // The control attribute is the request, and the format is the
        // delivery. A Skiff reduce specification must have the two, as in the
        // Go SDK.
        assert!(
            out.contains("control_attributes={enable_key_switch=%true}"),
            "{out}"
        );
    }

    #[test]
    fn a_vanilla_task_can_select_skiff_output_only() {
        let out = render(
            &VanillaSpec::new(
                VanillaTask::new("worker", "./my_job", 1)
                    .with_outputs(["//tmp/results"])
                    .with_skiff_output_format(skiff_format("result")),
            )
            .to_yson(),
        );

        assert!(out.contains("output_format=<table_skiff_schemas="), "{out}");
        assert!(out.contains("name=result"), "{out}");
        // No input table, and thus the input format stays at the value that
        // each vanilla operation here has.
        assert!(out.contains("input_format=<format=binary>yson"), "{out}");
    }

    #[test]
    fn two_tasks_with_one_name_are_caught_before_the_cluster_sees_them() {
        // When rendered, the two become one `worker={…}`: four jobs and not
        // eight, the first command does not run, and the operation completes.
        // `Client::start_vanilla` refuses this and does not send it.
        let spec = VanillaSpec::new(VanillaTask::new("worker", "./j shard-a", 4))
            .with_task(VanillaTask::new("worker", "./j shard-b", 4));

        assert_eq!(spec.duplicate_task(), Some("worker"));

        let out = render(&spec.to_yson());
        assert!(!out.contains("shard-a"), "the first task is gone: {out}");
    }

    #[test]
    fn tasks_with_distinct_names_are_fine() {
        let spec = VanillaSpec::new(VanillaTask::new("worker", "./j", 4))
            .with_task(VanillaTask::new("master", "./j master", 1));
        assert_eq!(spec.duplicate_task(), None);
    }

    /// A task with no output tables also sends the field. An absent field is
    /// a different statement from "there are none".
    #[test]
    fn a_task_without_outputs_says_so() {
        let out = render(&VanillaSpec::new(VanillaTask::new("t", "./j", 1)).to_yson());
        assert!(out.contains("output_table_paths=[]"), "{out}");
    }

    #[test]
    fn gang_options_go_through_raw() {
        let out = render(
            &VanillaSpec::new(
                VanillaTask::new("worker", "./j", 3).with_raw("gang_options", map::<&str>([])),
            )
            .to_yson(),
        );
        assert!(out.contains("gang_options={}"), "{out}");
    }

    #[test]
    fn sort_tuning_goes_through_raw() {
        let out = render(
            &SortSpec::new(["//a"], "//sorted", ["key"])
                .with_raw("partition_count", int(4))
                .to_yson(),
        );
        assert!(out.contains("partition_count=4"), "{out}");
    }
}
