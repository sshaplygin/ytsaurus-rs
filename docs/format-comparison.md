# Comparing formats on a cluster: YSON, Skiff and YQL

*The plan has the date 13 August 2026. Its source is the v1.0 YQL brief, written
the day before, and the repository state was `8861036` / 0.2.6. The runs were
on 13–14 August 2026. Phase 0 is `yql_smoke`, and phases 1 and 2 are
`format_compare`. The cluster tables are in
[benchmarking.md §5](benchmarking.md#5-the-same-map-in-three-formats-and-a-query).
The verdict on the Skiff default is in
[The verdict](benchmarking.md#the-verdict) of `benchmarking.md`.*

## Results

The comparison has one task: the map of the pilot with one output table, on
412 554 rows / 48 MiB. It has eight legs and three runs of nine rounds each,
with one job for each leg. The cluster was a single-node local Docker cluster
that ran x86-64 images with arm64 emulation. Each ratio is the ratio of a pair
of legs in one round. Its quantity is `time/exec`, the wall time of each job.

Then three independent reviews read the code. The reviews also ran each leg
again off the cluster, with a global allocator that counts. This comparison did
not decide if Skiff must be the default.

- Skiff compared with typed YSON, for the full map: 1.10×, 1.16×, 1.20×. The
  sign was the same in each round and off the cluster. When the two legs
  discard the output bytes, their in-process times are different by only
  1.01–1.13×. Thus most of the difference on the cluster agrees with the
  38.5 MiB of output that Skiff does not push through the pipe.
- Skiff compared with dynamic YSON (`YsonValue`), for the full map: 1.85×,
  1.88×, 1.93×. On the cluster, 79–88 % of that difference is between the two
  YSON legs (88 %, 82 %, 79 % for the three runs). Off the cluster, 98 % of
  that difference is between the two YSON legs. The two YSON legs have the same
  format, bytes, reader and serializer. Thus the difference is mostly a
  difference of representation: a map with keys compared with a positional
  tuple. It is not correct to give this ratio as a format ratio.
- The wire volume is the reliable result. Skiff moves 54.6 MiB in and 47.2
  out, and binary YSON moves 91.1 and 85.7. These values are the same in all
  three runs. Off the cluster, the values are 54.6/47.2 and 90.7/85.7. The
  0.4 MiB of difference on the YSON input is control records, not row bytes.
  For this row, the column names are 71 bytes of a payload of ~122 bytes. This
  proportion is not a general result
  ([benchmarking.md](benchmarking.md#what-the-wire-carries)).
- The comparison that can decide the default is typed YSON compared with typed
  Skiff. It is not possible to run this comparison, because Skiff has no typed
  rows (refer to [§ Skiff in a job](#skiff-in-a-job-today)).
- The decoding share in the unit of the threshold, job CPU, has no
  measurement, because the local cluster reports nothing in `user_job/cpu`.
  It is necessary to do the production run more than one time, and this work
  is not done. Required test 5 (cluster fixtures) of
  [`skiff-compatibility.md`](skiff-compatibility.md) is also not done.
- The prediction from before the runs has four parts. The runs showed that two
  parts were incorrect, one part was incorrect in part, and one part was
  correct.

### The prediction and the outcome

The prediction is arithmetic on the results that were available before. Its
record has the date 13 August, before the first run.

| Predicted | Measured |
| --- | --- |
| Dynamic Skiff decodes 3.19× faster than dynamic YSON, and `YsonValue` has approximately 1.8× the cost of a typed struct. Thus, compared with leg 1, the decoding advantage of Skiff is near 1.7×. | No run measured this quantity as the prediction gives it. The checks that are possible show that the prediction is incorrect. Off the cluster, the pair nearest to decoding is 270 ms compared with 205 ms, 1.32×. The full map is 1.10× / 1.16× / 1.20×. The two input factors are measurements between representations. Thus their quotient does not isolate a format. |
| The decoding share is 10.6 % locally and 36.2 % on production. Thus a decoding gain of 1.7× removes approximately 4 % of the local job time and 15 % of the production job time. | The premise was correct: the local decoding share was 13 % / 13 % / 10 %. The conclusion was incorrect. The 1.10–1.20× of Skiff compared with the typed leg removes 9–17 % of the job time, not 4 %. This result agrees with the output pipe as the cause, not with decoding. These values are wall time. The 30 % threshold is a threshold for job CPU. |
| The local rounds have a spread of 2×, thus a local run cannot show 4 %. The local cluster can give the YQL comparison, but it cannot show the Skiff difference. Only a measurement on a production cluster can show the Skiff difference. | Incorrect in part. Locally, the pairs of legs in each round had the same sign in all nine rounds of all three runs. But a local run cannot change that sign into a number for the format. |
| The write side: the recorded encoding comparison is dynamic to dynamic, but leg 1 writes through serde. The pilot uses 43.6 % locally for validate-and-write. Thus the output path is where a local run can possibly show a difference. | Correct. Skiff pushes 38.5 MiB less output through the pipe (47.2 MiB compared with 85.7). Off the cluster, when the two legs discard the output, they are different by only 1.01–1.13×. |

### Off-cluster reproduction

The work for each row, for the same 412 554 rows:

| for each row | typed YSON | Skiff | dynamic YSON |
| --- | ---: | ---: | ---: |
| allocations | 0.00 | 11.67 | 26.67 |
| clones | 0 | 8 | 8 |
| byte-slice key comparisons | ~9–18 | 0 | ~87 |

The values in the Skiff column are from before the change *stop the Skiff leg
handicapping itself*, which removed the eight `Value` clones. After that
change, the values are 8.67 allocations and 0 clones.

The dynamic write path also does 12 `str::from_utf8` scans for each row, and
all 12 scans have no effect on the output. `ByteString::serialize` validates
each key and each byte-string value, so that text output can use the
unquoted-identifier form. In binary output, the two branches write the same
bytes. Nine of the twelve scans are for the column names. Eleven scans find
correct UTF-8. One scan, for `user_agent`, which is intentionally not UTF-8,
goes to the bytes branch.

The table gives medians of nine, in ms. These values are in-process elapsed
times on the development machine (native arm64, input from memory, no pipe, no
process start, no scheduler). `benchmarking.md` calls this type of measurement
an approximation, and an optimistic one. No value is CPU.

| | ms |
| --- | ---: |
| `typed: frames` | 96 |
| `typed: decoded` | 270 |
| `typed: full` | 328 |
| `skiff: decoded` | 205 |
| `skiff: full` | 315 |
| `dynamic: decoded` | 524 |
| `dynamic: full` | 989 |

- By subtraction, the decoding share of typed YSON is 174 of 328 ms, 53 %. This
  value is in-process time on a native machine, not the job CPU of the
  threshold. `benchmarking.md` §1 and §2 give this condition as the worst case
  for YSON.
- Dynamic YSON compared with Skiff is 3.14× from end to end and 2.56× for
  decoding only. 98 % of the difference, (989 − 328) / (989 − 315), is between
  the two YSON legs.
- A change gave the Skiff leg the representation of the dynamic YSON leg: a
  `BTreeMap<Vec<u8>, Value>` that has the same column names as keys. The
  format, the codec and the wire bytes did not change. The Skiff leg went from
  315 ms to 594 ms, +89 %, and the ratio went from 3.14× to 1.66×. 1.66×
  continues to be an upper limit of the share of the format, because the
  named-Skiff leg does less work than the dynamic YSON leg.
- The 3.19× Criterion measurement of `benchmarking.md` §2 has no new run with
  that change. Thus the change gives a limit for the 3.19× value and does not
  replace it.

### The `wordcount` task

The `wordcount` task is the default task of `format_compare`. It is not a part
of the eight-leg comparison above. The task runs the
[`wordcount`](../crates/ytsaurus-job/examples/wordcount.rs) worker on binary
YSON two times: `map` (sums in a row) and `map-combine` (sums in the job). It
compares them with the [phase 1 query](#phase-1-the-queries-and-the-modes). The
format is the same in all three legs, and the task has a shuffle. Thus these
values show the plan shape and the job startup, and they are no evidence about
wire formats.

These are the conditions of the measurement. The measurement was on 13 August
2026 on the local cluster of phase 0 (`ghcr.io/ytsaurus/local:stable`, single
node, x86-64 images with arm64 emulation). The harness does not print the
image tag. The input was 16 MiB of generated text. The vocabulary of the text
has a limit of 3 750 different words and does not become larger with the
input.

The harness was the version from before the pairs in each round. That version
is a part of the squashed commit `6fca203`. Its estimator was the fastest timed
round of each leg after one discarded warm-up, not the pairs of
[The estimator](#the-estimator-and-three-rules). There is no record of the
number of rounds. The harness compared the outputs of the three legs word by
word before all time measurements.

Each ms value is the sum of `time/exec` for the jobs of a leg, with the process
start. For the query, the sum is for each operation that the query started.
The query had 640 MB, and the worker had 512 MB. The worker used the default
job count of the controller agent. The specification of the query asks for
1 GiB for each job. The query makes tokens with `Re2`, although
`String::SplitToList` is sufficient on this space-separated corpus.

| | `map` | `map-combine` | query |
| --- | ---: | ---: | ---: |
| map jobs | 3 | 3 | 1 |
| rows into the shuffle | 3 114 964 | 11 250 | 3 750 |
| sum of `time/exec`, ms | 8432 | 2787 | 4650 |

- At 16 MiB, the sum of `time/exec` of the query was approximately 1.8× less
  than that of `map`. In wall time, the measurement showed no difference
  between the two. At 1 MiB, `map` was 2.5× faster than the query. Thus the
  input size sets the direction, and the two implementations do not.
- The largest cause is the plan shape. The planner of YQL combines in its map
  stage. Thus 3 750 rows went through its shuffle, compared with 3 114 964
  rows for `map`.
- The pre-aggregation for each row in `map` removes 0.4 %: 3 126 408 words
  became 3 114 964 shuffle rows. The cause is that a word does not frequently
  occur two times in one line.
- `map-combine` decreased the shuffle 277×, to 11 250 rows: 3 map jobs × 3 750
  different words. Each job flushes the full vocabulary. The query got to
  3 750 because its map ran as one job. Thus the factor of 3 that stays is the
  job count, not the combiner.
- `map-combine` moves the worker from 8432 to 2787 ms. Of the difference of
  5645 ms, 1294 ms is because the mapper does not encode 3.1 M output rows.
  4351 ms is because the reducer does not read 39.7 MiB of those rows.
- Most of each value is job startup: approximately 640 ms for each job,
  compared with 150–500 ms of the wordcount work itself. The two sides also ran
  different numbers of jobs.
- The 4650 ms of the query compared with the 2787 of `map-combine` gives
  1.67×. If the calculation gives the query only the reduce cost of the
  worker, the 4650 ms of the query becomes 3396, which gives 1.22×. On the
  stage that processes each row, the difference between the two is only a small
  number of percent for each byte.
- A job-level combiner gives approximately 3× on this workload. The remainder
  is plan shape and job startup. This corpus is good for a combiner: each job
  gets each word, and the vocabulary does not become larger with the input.

## Method

### The four legs

| # | Leg | Reads | Writes | Isolates |
| --- | --- | --- | --- | --- |
| 1 | worker, YSON typed | borrowed serde struct | serde struct | what a job author writes at this time, and what §3/§4 of `benchmarking.md` measured |
| 2 | worker, YSON dynamic | `YsonValue` | `YsonValue` | the same format as leg 1, the same API level as leg 3 in name, but not the same representation |
| 3 | worker, Skiff dynamic | `ytsaurus_skiff::Value` | `Value` | the format that the decision is about, at the only API that it has |
| 4 | YQL | the projection of the query | `INSERT INTO` | a C++ runtime with an optimizer |

Leg 1 compared with leg 3 is the selection that a job author has at this time.
Legs 1 and 3 compared with leg 4 are the external opinion. The function of
leg 2 was to be the equal-API control, because `SkiffJobReader` gives an owned
`Value` and YSON rows are borrowed. Leg 2 removes that confound and adds a
larger confound: a `YsonValue` map has column names as keys, and a Skiff
`Value` is positional.

The two dynamic legs have the cost of the values that they own. Leg 2 also has
the cost of its keys: ~87 key comparisons and 12 UTF-8 scans without effect for
each row. The correct description of legs 2 and 3 is "two row representations,
one of which also changes format", and not "the format delta at equal API".
Leg 2 measures the cost of a `YsonValue` job, not the cost of YSON. Thus it is
possible to understand the Skiff numbers only when you compare them with leg 1.

YQL is a third implementation, but Criterion and the pilot compare this crate
with itself. The YQL agent divides a query into usual YT operations. The jobs
of these operations run the C++ computation runtime of YQL. This runtime is a
mature C++ baseline that is available with no work. That is not true for
`yt/cpp/mapreduce` when it is not built in Arcadia.

YQL has an optimizer (column projection, stage fusion) and a vectorized
runtime. Thus it is not a C++ SDK job, and it does not replace a benchmark of
SDK compared with SDK on an actual cluster.

The comparison uses no custom UDFs. `String::`, `Unicode::` and `Re2::` are UDF
modules that the YQL agent loads without a change, and the comparison can use
them. A C++ UDF uses a plug-in ABI and is a different project. If a task is
not possible with the modules that the agent loads, the task changes and the
rule stays.

### What the plan builds on

Each premise, with the result of a check in the repository tree:

| Premise | Result | Where |
| --- | --- | --- |
| Query Tracker and a YQL agent run in the local cluster by default | observed on 13 August 2026: `SELECT 1` and a table-to-table `INSERT` ran on `ghcr.io/ytsaurus/local:stable` | [`examples/yql_smoke.rs`](../crates/ytsaurus-client/examples/yql_smoke.rs) |
| `start_query` / `get_query` make no new client API necessary | correct | `Client::raw_command`, `raw_command_with` |
| Workers are available as the model for the queries | correct, moved in `16915ab` | `crates/ytsaurus-job/examples/{wordcount,sessionize}.rs` |
| A job can read and write Skiff | correct, dynamic only | `WorkerReader` / `WorkerWriter` / `WorkerRow` in [`crates/ytsaurus-job/src/worker.rs`](../crates/ytsaurus-job/src/worker.rs), as [`skiff_cat.rs`](../crates/ytsaurus-job/examples/skiff_cat.rs) shows |
| The caller can tell an operation to use Skiff | correct | `MapSpec::with_formats(DataFormat::skiff(…), …)`, refer to [`skiff_launch.rs`](../crates/ytsaurus-client/examples/skiff_launch.rs) |
| The `columns` of a rich YPath for projection fairness | correct | `TablePath::columns` |
| `job_statistics` / `statistic_sum` for metrics | correct as API, unsatisfactory as metric (refer to [The metric](#the-metric)) | `Client::job_statistics`, `job_statistic_sum` |
| A filter can find operations | correct, but an archive is necessary for `OperationFilter::with_archive`, and a local cluster has no archive | `OperationFilter` |

### Skiff in a job today

The contract, from [`docs/skiff-compatibility.md`](skiff-compatibility.md):

| | |
| --- | --- |
| dynamic rows, reader and writer | implemented |
| typed rows, schema inference, typed `Scan`/`Write` | planned. Thus leg 3 is a positional `Value::Tuple` with a hand-written schema, and there is no "Skiff typed" leg. |
| indexes and key switch, decoding | implemented offline |
| on an actual cluster | one input table, one output descriptor, a map: the shape that `skiff_launch` showed to be correct on 2026-08-09 |
| table indexes, row/range indexes, key switches, more than one output descriptor on a cluster | open, as required test 5 (cluster fixtures) |

Thus the task has one input table, one output table and no key switch. A Skiff
leg that is not in that shape runs in the open area. In that area, it is not
possible to know an error from a slow result. The method with the smallest
cost to close required test 5 (cluster fixtures) is to extend the single-table
task to two inputs and two outputs. That work is not a part of this plan.

### The task: the pilot's map, one output

The task is the map phase of the pilot (nine mixed-type columns, five
validation rules, one derived column), with only one output table. §3 and §4
of `benchmarking.md` measured that same job, thus the new numbers continue a
series.

The task does not have the rejects table, because standard YQL cannot make it.
A rejects row contains the raw bytes of the input row that is incorrect, and a
query cannot read those bytes. The task counts the bad rows and does not keep
them.

| Part | Legs 1–3 | Leg 4 (YQL) | Compared? |
| --- | --- | --- | --- |
| projection of 9 columns | through `TablePath::columns` / the schema of the format | the `SELECT` list | yes |
| 5 validation rules | `validate()` | the same 5 as a `WHERE` | yes, on the rows that stay and their count |
| derived `is_external` | referer test | the same expression | yes |
| quarantine with raw bytes | is in the worker, not in this task | not possible | no: a difference of capability |

`wordcount` and the full `sessionize` stay as YSON compared with YQL only. The
cause is that MapReduce and a reduce with key switches are not in the Skiff
shape above. Phase 1 uses them to show semantic agreement at a small cost. The
`wordcount` times are in [The `wordcount` task](#the-wordcount-task).

### The metric

v1.0 collected "total job CPU time". A local cluster does not report the CPU
of a job (refer to
[`docs/protocol-reference.md`](protocol-reference.md#custom-job-statistics)).

Locally, the results are wall time with emulation, and not CPU. The harness
collects `user_job/cpu/user` where the cluster gives it (the production
installation of `benchmarking.md` §4). The harness prints which metric it got.
The numbers of rows and bytes are accurate on all clusters.

| Collected | From | Note |
| --- | --- | --- |
| operation wall time | `time/total`, `time/exec` | the metric that is available locally |
| job CPU | `user_job/cpu/user`, `user_job/cpu/system` | `None` locally. The harness prints which metric it got. |
| rows and bytes in/out | `data/input/*`, `data/output/*` | where projection and format size show |
| started operations | a count of them | one or two for a worker, not known for YQL |

For YQL, each value is the sum for all operations that the query started.

### The estimator, and three rules

v1.0 asked for medians of 5. Then the plan used the fastest of 5 from
`profile.rs`, and the spread. `profile.rs` has a guard that does not report
rounds in a sequence that is not possible. The runs replaced the two
estimators with pairs. Each published ratio is the ratio of a pair in its
round, and the fastest-of-N stays only in the absolute columns.

The harness interleaves the rounds, so that round *i* of each leg gets the
same cluster. The module documentation of `format_compare` tells the reader to
quote the paired block, not the `vs first` columns. The harness discards one
warm-up for each leg.

- Compare the legs in the same round. Do not compare a minimum with a minimum.
  The fastest rounds of two legs can be minutes apart and get different load.
  The two legs of one round cannot. In one run, the minima gave "no pair is
  separable", but the paired ratios had the same sign in all nine rounds.
- Set the job count to a fixed value. `time/exec` is a sum for all jobs, and a
  job start has a cost of some hundred milliseconds here. Thus, for a leg that
  stays on the default of the controller agent, the comparison measures how
  the cluster scheduled the leg.
- Read the statistics tree before you calculate a sum from it.
  `user_job/pipes/output` has a `total` adjacent to its numeric descriptors.
  For two runs, the sum of the two made each pipe value that the harness
  printed two times too large.

### Correctness before timing

Before all time measurements, each leg runs on the same input. The harness
makes a diff of each output with the output of leg 1. Legs 2 and 3 must agree
with leg 1 accurately. They are the same computation in a different
representation, thus a difference is a defect in this crate.

The diff encodes each row again as canonical binary YSON and compares the
sorted multiset. It ignores the sequence of the rows, but it finds presence,
absence and multiplicity. The three runs used the check from before, which is
sensitive to the sequence. The legs passed the two checks. It is not
necessary for a leg to keep the sequence.

YQL makes three more items necessary in the harness:

- A strict schema is necessary for input tables. The e2e fixtures go to
  schemaless tables, where `WeakField` or a pragma is necessary for YQL. A
  schema is necessary for Skiff in all cases.
  `Client::create_table(path, &TableSchema)` gives all four legs one typed
  input table. Its schema comes from the row struct, as
  [`examples/schema.rs`](../crates/ytsaurus-client/examples/schema.rs) shows.
- `COUNT(*)` is `Uint64`, and the workers write `Int64`. A cast in the query is
  necessary. Without the cast, the diff finds a difference of type, not of
  value.
- Float sums are not bit-identical. The worker adds `latency_ms` in the
  sequence of the stream, and YQL adds it in the sequence that YQL selects. A
  relative tolerance (`1e-9`) on float columns is necessary for a task that
  calculates the sum of a float. That tolerance is not built. `canonical_rows`
  compares the byte-exact encoding of each column, and the `project` task does
  not change `latency_ms`. Thus the comparison of all four legs was accurate,
  and the legs agreed.

### Fairness

- All four legs have one input table, one schema and one sorted state.
- Each leg reads the same columns. If not, YQL has the better result because
  of projection only. The query gives the names of all nine columns, and
  `TablePath::columns` does not make the columns of the workers fewer. This is
  a property of the query text, and the harness does not do a check of it.
- The harness does not accept query text without an `INSERT`. A `SELECT`
  without an `INSERT` stops at the result rows of Query Tracker, and its
  measured output cost is too small.
- The harness does not accept query text without
  `PRAGMA yt.QueryCacheMode = "disable"`. In phase 0, a query that ran a second
  time got to the `completed` state with zero operations.
- The memory limits are comparable, and the harness prints the two limits. On
  this cluster, `PRAGMA yt.DefaultMemoryLimit = "640M"` is necessary for YQL.
  That value is a small quantity more than the 545 MB default of YQL. The
  worker legs get 512 MB. The harness does not increase one or the other to a
  round number.
- Not built: a check that the schema of a Skiff leg agrees with the schema of
  the input table. The schema is hand-written in two places that must agree. A
  difference shows as a decode error, not as a slow result.
- Not built: output of the image tag, the crate versions and a hash of the
  query texts. The harness prints only the memory limits. Thus the text
  identifies the three runs, and their output does not.

## Driving YQL

Four commands control YQL through `raw_command`.
[`examples/yql_smoke.rs`](../crates/ytsaurus-client/examples/yql_smoke.rs)
observed them on 13 August 2026 against `ghcr.io/ytsaurus/local:stable`, and it
prints the bodies:

| | Command | Verb | `Repeatable` | Parameters | Answer |
| --- | --- | --- | --- | --- | --- |
| 1 | `start_query` | POST | `Never` | `{engine=yql; query=<text>; settings={…}}` | the query ID |
| 2 | `get_query` | GET | `Freely` | `{query_id=…}`, and optional `attributes` | state, progress, error |
| 3 | `abort_query` | POST | `Never` | `{query_id=…}` | — |
| 4 | `list_queries` | GET | `Freely` | filters | only if step 2 does not give the operation IDs |

The verbs and `Repeatable` are as in
[`examples/raw.rs`](../crates/ytsaurus-client/examples/raw.rs). Select the verb
from the rule of the proxy. Set `Repeatable` intentionally. Decode the body
with `from_slice(body, YsonFormat::Text)`. Poll step 2 as
`Client::wait_for_operation` polls an operation.

The observed states are `pending → running → completing → completed`, and
`running → failing → failed` when the query is unsatisfactory. Only
`completed`, `failed` and `aborted` are terminal states.

To print the error of a query in the `failed` state without a change, collect
its `message` fields. The messages are at the bottom of a tree of PIDs and
trace IDs. The difference is `Column reference '_'` compared with forty lines
of attributes.

The IDs of the started operations are in the `get_query` answer in two
locations. The first location is in
`progress/yql_progress/<node>/remoteId`, in the form
`<proxy>/<operation id>`. The second location is in
`progress/yql_statistics/ExecutionStatistics/yt/<node>/_id`. The IDs are empty
for plan nodes that are not YT operations, and each node of `SELECT 1` is such
a node. The `Operations` in `yql_plan` (`YtMap!`, `YtMapReduce!`,
`YtPublish!`) are plan nodes, not operations.

From the other side, YQL gives each operation the title
`YQL operation (<query id> by <user>)`. The `filter` of `list_operations`
agrees with that title. Thus the modeled `Client::list_operations` with
`OperationFilter::with_substring(query_id)` finds the operations. Read the
operations immediately, because a local cluster has no operations archive. A
first draft said that the two locations did not contain the IDs. That draft
examined only queries that started no operations (`SELECT 1`, and a second run
of a query that the query cache served).

Two pragmas are necessary:

```sql
PRAGMA yt.QueryCacheMode = "disable";   -- or a repeat is free and spawns nothing
PRAGMA yt.DefaultMemoryLimit = "640M";  -- or the map_reduce stage dies
```

**Without the first pragma, a benchmark reports a cache hit as a fast
runtime.** When the same `INSERT` runs two times, the second run gets to the
`completed` state and starts no operations. For the second pragma, the default
of YQL is `reducer.memory_limit = 545523360` (512 MB plus overhead). The stage
stops with an error at a limit that is a small quantity more than that
default: 576M is unsatisfactory, and 640M is satisfactory. Thus the 512 MB that
the other examples give a worker is comparable. 2G, the value in a draft before
this one, gives YQL 3.2× the memory that is necessary.

The harness does not use `get_query_result` and `read_query_result`. The
results go to a table through `INSERT INTO`. A read of the results through
Query Tracker measures the display path and stops at the result-row limit of
Query Tracker. `abort_query` is there so that a harness that stops during a
run does not let a query continue on the cluster.

Query Tracker is a non-goal of this client (AGENTS.md). The harness gets to
Query Tracker through `raw_command`, as
[`docs/sdk-comparison.md`](sdk-comparison.md#query-tracker-through-raw_command)
shows. For scale, GitHub reports the lines that three pull requests added. The
pull requests for `read_file`, transaction detach and batch requests added
1824 lines (in 15 files), 1864 and 3371.

A minimal query API has `start_query`, `get_query`, `wait_for_query`,
`abort_query`, a `QueryState` enum and a parsed `QueryInfo`. An estimate for
that API is approximately 1.5–2 k lines with wire-shape tests, a cluster
example and the CHANGELOG. `list_queries` with a filter builder and the
`get_query_result` / `read_query_result` path makes that number approximately
two times as large. The raw helpers of the harness are less than 150 lines.

Phase 0 proved the `get_query` wire shape, as `examples/raw.rs` did for
`Client::read_file` and `read_file_streaming`. A modeled API does not have a
second caller at this time. `OperationInfo` has no `brief_spec`, and
`brief_spec` is not necessary here.

## Phases

### Phase 0: smoke and plumbing, passed 13 August 2026

[`examples/yql_smoke.rs`](../crates/ytsaurus-client/examples/yql_smoke.rs) ran
phase 0 against `ghcr.io/ytsaurus/local:stable` on Docker/arm64 with
emulation. `skiff_launch` ran the Skiff half:

| Question | Answer |
| --- | --- |
| Does this installation run YQL? | yes: `SELECT 1` and a table-to-table `INSERT` get to the `completed` state |
| What name does YQL use for the cluster? | `locasaurus`, and no `USE` is necessary: YQL resolves a backtick-quoted absolute path without it. `USE locasaurus;` also operates. `` `locasaurus.//tmp/…` `` does not operate. |
| Which UDF modules load? | `Re2`, `String` and `Unicode`. Thus the `Re2::FindAndConsume` tokenization of phase 1 stays. |
| Where are the IDs of the started operations? | in `get_query`, in `progress/yql_progress/<node>/remoteId` and `…/yql_statistics/…/_id`, and through `Client::list_operations` with `with_substring(query_id)`. Each `INSERT` has two operations: a `map` and a `map_reduce`. |
| Does the dynamic Skiff map path operate here? | yes: `skiff_launch` is green, with 2 rows through an actual map |

The query cache and the job memory limit ([Driving YQL](#driving-yql)) are
findings of phase 0. The gate below is for a run on a different installation.
Nothing in phases 1–3 continues until the gate passes:

1. Call `raw_command(Method::Post, "start_query", …)` with `engine=yql` and
   `SELECT 1`. Poll `get_query` until the query is in a terminal state.
2. Record three items adjacent to the observed body. The first item is the
   `USE <cluster>;` name (`primary` is a guess). The second item is the
   location of the operation IDs. To find it, do a test of `remoteId` and
   `OperationFilter::with_substring(query_id)` on a query that starts
   operations. The third item is the UDF modules that load. To find them, use
   a one-line `SELECT` of `Re2::FindAndConsume` and `String::SplitToList`.
3. Run `INSERT INTO … WITH TRUNCATE SELECT … FROM …` on a schematized table
   that the harness made.
4. Run `skiff_cat` through `cargo run -p ytsaurus-client --example skiff_launch`
   on the same cluster. This is the only Skiff path that has a check on a
   cluster.

Phase 0 is complete when one command prints four items. The items are the
query ID, the IDs and states of the operations that the query started, the
answers above, and a green `skiff_launch`.

### Phase 1: the queries and the modes

`sessionize` got single-output map modes together with its `map-frames` /
`map-parse` stops:

| mode | leg |
| --- | --- |
| `map-one` | 1: typed serde, one output |
| `map-one-dynamic` | 2: `YsonValue` in and out |
| `map-one-skiff` | 3: `WorkerReader`/`WorkerWriter` on a hand-written Skiff schema |

The Skiff schema is hand-written (there is no inference). It must agree with
the schema of the input table, column for column. The types are `string32`
for the two byte columns, `int64`, `uint64`, `double`, `boolean`, and a
`Variant8` optional for `referer`.

Each query writes its full result with `INSERT INTO … WITH TRUNCATE`. Thus YQL
has the same output cost, and no result stops at the display limit of Query
Tracker.

*project-and-filter* is the equivalent of the modes above. The `SELECT` list is
the nine columns, the `WHERE` is the five rules, and `is_external` is the
referer expression.

*wordcount* is the equivalent of
[`wordcount.rs`](../crates/ytsaurus-job/examples/wordcount.rs). The tokens of
`wordcount.rs` are byte-oriented sequences of ASCII alphanumerics and
apostrophes. The query finds the sequences and does not divide the text. The
cause is that the worker divides on a character class and
`String::SplitToList` gets a literal separator. This sketch is for validation
against phase 0 step 2:

```sql
INSERT INTO `…/counts_yql` WITH TRUNCATE
SELECT word, CAST(COUNT(*) AS Int64) AS count
FROM (SELECT Re2::FindAndConsume(_, "[A-Za-z0-9']+")(text) AS words
      FROM `…/lines`)
FLATTEN LIST BY words AS word
GROUP BY word;
```

Without `Re2`, the alternative is `Unicode::SplitToList`, and then a corpus on
which a single-separator split is equivalent. The last alternative makes the
comparison weaker, and the report must say so.

*sessionize* is the equivalent of the reduce on the `events` table. The
semantics below are from the worker, and a check of each is necessary:

| Worker | YQL |
| --- | --- |
| new session when `timestamp - ended_at > 30 min` (µs) | `SessionWindow(timestamp, 1800000000)`: make sure that the boundary is `>`, not `>=` |
| `session_index`, 0-based, for each user | `ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY session_start) - 1` |
| `started_at` / `ended_at` = min / max | `MIN` / `MAX` |
| `entry_url` = the row that opened the session | `MIN_BY(url, timestamp)`: do a check of the tie-break. The worker uses the stream sequence. |
| `errors` = count of `status >= 400` | `SUM(IF(status >= 400, 1, 0))` |
| `is_mobile` = OR for the session | `BOOL_OR(is_mobile)` |
| `mean_latency_ms` = `sum / hits` | `SUM(latency_ms) / COUNT(*)`, for which the float tolerance is necessary. There is no float tolerance at this time. |
| `users` table | a second `INSERT` from the sessions relation |

The e2e corpus (four lines of text, 60 synthetic users) is for the diff, not
for time measurement. Phase 1 is complete when all four legs agree on the e2e
fixtures and there is a written record of each disagreement.

### Phase 2: the harness

The harness is one Rust example. For each task, it makes the schematized input
one time and runs each leg on that input, as [Method](#method) gives. Phase 2
is complete when one command gives one table of numbers. Two runs, one
immediately after the other, must give the same table, in the spread that the
table reports.

### Phase 3: where the results went

- [`docs/benchmarking.md`](benchmarking.md) §5, after "The same pilot, on a
  production cluster", with its own tables. `benchmarking.md` had no comparison
  table for a new column.
- Decision criterion 1: the plan expected legs 2 and 3 to show the gain from a
  change of format. Legs 2 and 3 did not show this gain, because the criterion
  is for job CPU, and a local cluster does not report job CPU. The criterion
  stays as §3 and §4 gave it.
- Decision criterion 2 (the Rust job is better than the C++ baseline): leg 4
  is its first evidence. The record has this evidence if the result is good
  and also if the result is bad.
- "What has *not* been measured": what YQL supplies and what YQL does not
  supply.
- The Skiff entry in *Status* in [`AGENTS.md`](../AGENTS.md#status): this
  plan adds no third single number to that entry.
- [`skiff-compatibility.md`](skiff-compatibility.md) required test 5
  (cluster fixtures): the task has one input, one output and no key switch,
  thus the test stays open.

It is necessary to divide each YQL advantage into projection, runtime and
stage structure. A query that reads 3 of 9 columns and has the better result
does not give a runtime result. A single-node Docker cluster with emulation
measures fixed costs, with some computation added.

## Limits

- Skiff on a cluster has a check for one shape only. For a different shape, a
  benchmark becomes debugging work.
- Version drift: the YQL agent comes with `ghcr.io/ytsaurus/local:stable`, and
  the Go SDK reference for Skiff has the fixed version v0.0.33. The harness
  does not print the image tag.
- Semantic drift between implementations (session boundaries, tie-breaks,
  float accumulation): only the diff of phase 1 finds it. That diff runs
  before all time measurements.

## Deliverables

| | |
| --- | --- |
| [`crates/ytsaurus-client/examples/yql_smoke.rs`](../crates/ytsaurus-client/examples/yql_smoke.rs) | done: the gate of phase 0 and its answers, and `YT_YQL_QUERY` to run one query without a change |
| [`crates/ytsaurus-client/examples/format_compare.rs`](../crates/ytsaurus-client/examples/format_compare.rs) | done, all four legs, on two tasks: `wordcount` (which has a shuffle, and its numbers show plan shape) and `project` (the map of the pilot at three depths, the dynamic-YSON leg, Skiff and the query). It has the diff of phase 1 and the time measurements of phase 2. |
| [`crates/ytsaurus-job/examples/sessionize.rs`](../crates/ytsaurus-job/examples/sessionize.rs) | done: `map-one`, `map-one-dynamic`, `map-parse-dynamic`, `map-one-skiff`, `map-parse-skiff` together with `map-frames` / `map-parse` |
| the query texts | not built as files. v1.0 asked for `tests/cluster-e2e/yql/*.sql`. The query texts are `format!` strings in `format_compare.rs`, adjacent to the leg that does a check of them, and only Rust code can get them. |
| [`tests/cluster-e2e/README.md`](../tests/cluster-e2e/README.md) | done: a `yql_smoke` section and a `format_compare` section |
| [`docs/benchmarking.md`](benchmarking.md) | §5 and the changes that phase 3 lists |

## Changes from v1.0

| | |
| --- | --- |
| Scope | Rust compared with YQL → four legs on one task, thus the YQL numbers go into the Skiff decision |
| Added | legs 2 and 3 and their worker modes. Leg 2 added a larger confound than the confound that it removed. |
| Added | the pre-registered prediction ([outcome](#the-prediction-and-the-outcome)) |
| Task | wordcount + full sessionize → *project-and-filter* (the map of the pilot, one output) for the four-way comparison. The other two stay as YSON compared with YQL, in phase 1. |
| Constraint | one input, one output, no key switch: the only Skiff shape that has a check on a cluster |
| Metric | job CPU → `time/exec` locally, `user_job/cpu/*` only where the cluster reports it |
| Estimator | median of 5 → fastest of 5 and the spread → pairs in each round. Fastest-of-N is only in the absolute columns. |
| Sessionize scope | full pilot → clean path. The rejects table is not possible in standard YQL. |
| Correctness bar | "byte-comparable" → accurate agreement between legs 1–3, and a float tolerance compared with leg 4 where the task calculates the sum of a float |
| Report target | "a third column" → `benchmarking.md` §5 and the phase 3 changes |
| Layout | `tests/yql-comparison/` → queries in `tests/cluster-e2e/yql/`, harness as a `ytsaurus-client` example. The result is the example, with the queries in it. |
| Worker paths | repository root → `crates/ytsaurus-job/examples/`, after `16915ab` |
| UDF rule | "no UDFs" → no *custom* UDFs. The modules that load are a question for phase 0. |
| Phase 0 | added the YQL name of the cluster, the loaded UDF modules, a `skiff_launch` run, and polls for operation IDs during the run |

## Sources

[Query Tracker](https://ytsaurus.tech/docs/ru/user-guide/query-tracker/about) ·
[YQL](https://ytsaurus.tech/docs/ru/yql/) ·
[YQL execution stages](https://ytsaurus.tech/docs/ru/yql/misc/exec_steps) ·
[Skiff](https://ytsaurus.tech/docs/en/user-guide/storage/skiff) ·
[run_local_cluster.sh](https://github.com/ytsaurus/ytsaurus/blob/main/yt/docker/local/run_local_cluster.sh)
· in-tree: [`benchmarking.md`](benchmarking.md),
[`skiff-compatibility.md`](skiff-compatibility.md), [`tests/cluster-e2e/`](../tests/cluster-e2e/),
[`examples/profile.rs`](../crates/ytsaurus-client/examples/profile.rs),
[`examples/raw.rs`](../crates/ytsaurus-client/examples/raw.rs),
[`examples/skiff_launch.rs`](../crates/ytsaurus-client/examples/skiff_launch.rs)
