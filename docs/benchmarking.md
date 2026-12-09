# Benchmarking and the Skiff decision

This document contains the measurements for one question:

> Does a job use so much of its CPU (> ~30 %) to parse YSON that Skiff,
> through `ytsaurus-skiff`, is the correct default job format?

A person makes this decision.

## The verdict

Binary YSON stays the default job format. A person made this decision. Skiff
stays pre-release, and a job uses it only when `DataFormat` selects it. This
decision changes only if new production measurements agree with the
[decision criteria](#decision-criteria).

The readings do not decide the question. For the pilot job, decoding is
10.6 % of the `time/exec` of the job on the local Docker cluster (§3). On a
production cluster, it is 36.2 % (§4). The threshold is ~30 %.

Each of the two readings changes by approximately 2× between rounds. The
number of runs of each reading is not sufficient to give a spread, only one
number. A spread from more production runs is necessary. Do not quote the
10 % alone.

The format comparison (§5) did not decide the question. To decide it, it is
necessary to compare typed YSON with typed Skiff, and that is not possible at
this time ([§5](#skiff-against-typed-yson)). One Skiff gate is also
[open](#what-5-does-not-close). The conditions are in
[Decision criteria](#decision-criteria).

## Pull-request comparison

For each pull request that changes Rust code, CI runs the four Criterion
suites at two commits. The two commits are the current base commit on `main`
and the head of the pull request. The suites run in parallel. Each pair of
`main` and pull request runs in sequence on one VM that GitHub hosts, with the
pinned Rust toolchain of the pull request.

[Benchmark Report](https://github.com/sshaplygin/benchmark-report) compares
the results and uses
[.github/benchmark-report.json](../.github/benchmark-report.json). CI keeps
the raw logs and the complete report bundle as artifacts for 14 days.

One sticky comment on a pull request from the same repository shows, for each
benchmark, the middle time estimate and the relative change. The comment
groups the benchmarks by suite. A pull request from a fork or from Dependabot
gets the report in the job summary and in the artifacts. A different job
publishes the report. That job reads the report data and does not run the code
of the pull request.

A smaller time is better. The report marks a change of 20% or more as an
improvement or a regression. The mark is not an error for the pull request,
because shared runners have noise. Before you use a result that is near the
threshold, run the suites again. The report puts the rows that are less
than the threshold in one block after the tables, and the reader can expand
that block.

To compare the results again on your computer, download the
`criterion-main-vs-pr-report` artifact. Then run the `benchreport` version
that agrees with the artifact:

```sh
benchreport replay --reproduction bundle/reproduction.json --output-dir replay
```

The replay uses the inputs in the archive. A GitHub token is not necessary,
and the replay does not compile Rust code. The header of the comment is
`benchmark-report-criterion`. The comments of the previous formatter stay. To
get the previous workflow back, revert the migration commit. The scripts of
the previous formatter and publisher stay in the repository.

## What has been measured

The benchmarks of §1 and §2 run in the benchmark process on an Apple M1 Max,
with rustc 1.94.0, `lto = "fat"` and `codegen-units = 1`. The measurements of
§3 to §5 run on a cluster.

### 1. Codec microbenchmarks

`cargo bench -p ytsaurus-yson` parses one full slice and does no streaming
read. The baseline is in
[`crates/ytsaurus-yson/BENCHMARKS.md`](../crates/ytsaurus-yson/BENCHMARKS.md).
The benchmark deserializes binary YSON at 263 MiB/s.

`cargo bench -p ytsaurus-skiff --bench codec_throughput` measures the
seven-column rows of the job benchmark in three cases: `encode_dynamic`,
`decode_dynamic` and `validate_and_skip`. The `validate_and_skip` case
validates the framing and the schema and does not make a `Value` tree. It is a
baseline for the codec, not a job API. Do not compare the dynamic result of
Skiff with the borrowed-Serde result of YSON. Skiff has no typed rows and no
borrowed rows at this time.

### 2. Job-path benchmark

`cargo bench -p ytsaurus-job` measures streaming reads, record framing and the
decoding of each row. The YSON cases show which part uses the time. The Skiff
case reads the equivalent schema through `SkiffJobReader`.

| Case | What it does |
| --- | --- |
| `pass_through` | Finds the record boundaries and does not decode. This is the minimum for an identity job. |
| `parse_borrowed` | Decodes into `&str` / `&[u8]` fields. |
| `parse_owned` | Decodes into `String` fields and copies each string column. |
| `parse_dynamic` | Decodes into `YsonValue`, a DOM for each row. |
| `skiff_dynamic` | Decodes the equivalent schema into the dynamic `Value` tree of Skiff. |
| `YSON vs Skiff dynamic job API/{yson,skiff}_dynamic` | Compares those dynamic APIs directly. The unit is rows/sec. |
| `YSON vs Skiff dynamic encoding/{yson,skiff}_dynamic` | Compares how each dynamic API makes and encodes rows. The unit is rows/sec. |

The groups that compare directly use the same 100 000 logical rows in each
format. They report rows/sec, because the streams have different numbers of
bytes by design. They compare the dynamic APIs as they are at this time:
positional Skiff values and keyed YSON values. They do not compare a typed
Skiff, which is not available at this time.

The decode group reads `duration` through each dynamic value. The encode group
includes the construction of the rows. It measures the time of one complete
table stream, with the record separator or the table tag.

#### Direct dynamic comparisons

The Criterion run has 20 samples and 100 000 identical rows for each
iteration. The encode rows of the table include the construction of the rows:

| Path | Time | Throughput |
| --- | ---: | ---: |
| decode: binary YSON → `YsonValue` + keyed `duration` lookup | 97.94 ms | 1.021 M rows/s |
| decode: Skiff → `Value` + positional `duration` lookup | 30.67 ms | 3.261 M rows/s |
| encode: binary YSON `YsonValue` map → table stream | 79.16 ms | 1.263 M rows/s |
| encode: Skiff `Value` tuple → table stream | 29.19 ms | 3.426 M rows/s |

Skiff was 3.19× faster in decoding and 2.71× faster in encoding. These results
are for the Rust implementations as they are at this time and for their
dynamic values, with their different row representations. They are not a
statement about the full protocol. They are also not a prediction for a job
that uses typed YSON rows.

The row representation causes most of the difference in decoding. For the full
map, off the cluster, the same pair of APIs gives 3.14×. When the Skiff side
gets a map with the same column names as keys, the ratio becomes 1.66×
([format-comparison.md](format-comparison.md#off-cluster-reproduction)). The
format, the codec and the wire bytes do not change. No run measured the 3.19×
again with that change. Thus the 1.66× gives a limit for the 3.19× and does
not replace it.

**Quote this pair as "keyed DOM against positional tuple", not "YSON against Skiff".**

#### Binary YSON, by decoding depth

The input is 100 000 rows (~17.7 MiB) with a realistic seven-column schema:

| Case | Time | Throughput |
| --- | ---: | ---: |
| `pass_through` (framing only) | 17.43 ms | 1014 MiB/s |
| `parse_borrowed` (`&str` / `&[u8]`) | 51.96 ms | 340 MiB/s |
| `parse_owned` (`String`) | 59.89 ms | 295 MiB/s |
| `parse_dynamic` (`YsonValue`) | 92.18 ms | 192 MiB/s |

The difference between `pass_through` and `parse_borrowed` is the part of the
job CPU that Skiff can remove. Skiff does not remove the framing, because a
fixed-layout format must also find the record boundaries. Skiff also does not
remove the user logic.

### Reading these numbers

For a job that only decodes, the decoding of the fields is
`51.96 − 17.43 = 34.5 ms`, which is 66 % of the job CPU. That is the worst case
for YSON, because it has no user logic. The pilot does work on its rows. For
decoding, the pilot uses 10.6 % of its `time/exec` on the local cluster (§3)
and 36.2 % on the production cluster (§4). These two numbers are parts of wall
time, not of CPU.

For one workload, the decoding part is between 10 % and 66 %. The machine
changes the part as much as the job does.

Two results apply with Skiff and without Skiff:

- Borrowed decoding is 15 % faster than owned decoding, and the change is one
  line in the row struct. [The guide](writing-a-job.md) gives this first.
- `YsonValue` has 1.8× the cost of a typed struct. Do not use `YsonValue` on
  hot paths.

### 3. The pilot, on a cluster

The pilot is the sessionization of an access log, with wide mixed-type rows
and two output tables.

```sh
export YT_PROXY=http://localhost:8000
scripts/build-worker.sh sessionize
cargo run --release -p ytsaurus-client --example profile
```

The method is subtraction: one mapper reads one table and stops at three
depths. `map-frames` finds the record boundaries and decodes nothing.
`map-parse` decodes each row into the struct of the mapper. `map` is the
pilot. The cost of each mode is the `time/exec` that the scheduler reports for
it.

Each operation has one job, and each mode has three rounds (three was the
default at that time, and the default is five at this time: refer to §4). The
result is the fastest round.

The input is 48 MiB of generated events, 245 521 rows, on the local Docker
cluster:

| | | |
| --- | ---: | ---: |
| `being handed the rows` | 2225 ms | 45.8 % |
| `decoding them` | 514 ms | 10.6 % |
| `validating and writing` | 2120 ms | 43.6 % |
| the pilot's map | 4859 ms | 100 % |

At 16 MiB, the decoding part was 6.6 %. The part increases with the input.
The cause is the process start in the first bucket: its time does not increase
with the input. The `validating and writing`
bucket is mostly the encoding of the output, because the validation is a small
number of comparisons. Thus, from these numbers, the write path is the larger
target.

Limits:

- `time/exec` is wall time, not CPU. It includes the process start and the
  pipe.
- The cluster runs x86-64 images with arm64 emulation. The absolute numbers
  have no meaning, and the ratios are only an indication.
- The noise is larger than the quantity. The rounds of one mode were between
  2225 and 3509 ms, and the decode bucket is 514 ms. Thus the result is a
  direction, not a measurement. The result is the fastest of three rounds,
  because interference can make a round slow but cannot make a round fast. Two
  runs of one round each, of the identical 16 MiB job and some minutes apart,
  continued for 1776 ms and 897 ms. Three rounds is the minimum.

On this cluster, decoding is not 30 % of this job and is not near 30 %. A very
different workload can change that. A much faster cluster with smaller fixed
costs can also change that, and §4 is this second case.

### 4. The same pilot, on a production cluster

This run was on 2026-08-09 on a managed multi-node installation. The
installation is a shared production cluster with different proxy roles, and
this document does not give its name.

With three rounds, the example gave no answer. A mode with less depth was
slower than a mode with more depth (1507, 1107, 2752 ms), thus the noise was
larger than the quantity. Because of this, the default is five rounds. With
`YT_PROFILE_ROUNDS=7` and the same 48 MiB:

| | | |
| --- | ---: | ---: |
| `being handed the rows` | 474 ms | 34.0 % |
| `decoding them` | 505 ms | 36.2 % |
| `validating and writing` | 415 ms | 29.8 % |
| the pilot's map | 1394 ms | 100 % |

The job is the same and the machine is different, and the result is on the
other side of the 30 % threshold. The fixed costs (the process start, the pipe
and the time to get the rows) are a fifth of those of the emulated local
cluster. They are 474 ms compared with 2225 ms. The decoding time did not
decrease with the fixed costs.

The rounds continue to have a large spread. Round 6 continued for 3331 ms and
round 7 for 1395 ms. The estimator uses the minimum for each mode. A shared
production cluster has more noise than a quiet local cluster.

The two readings are different by 3.4×. The 10.6 % is from an emulated x86-64
cluster, which is not the environment that this work is for. These two numbers
give no conclusion about Skiff. [skiff-compatibility.md](skiff-compatibility.md)
gives the items of the format that are open. That question is different from
the question of the benefit of Skiff.

### 5. The same map, in three formats and a query

This section compares three formats and a query on one task. The plan, the
method and the reproduction off the cluster are in
[format-comparison.md](format-comparison.md).

```sh
export YT_PROXY=http://localhost:8000
scripts/build-worker.sh sessionize
YT_COMPARE_TASK=project YT_COMPARE_MIB=48 YT_COMPARE_ROUNDS=9 \
    cargo run --release -p ytsaurus-client --example format_compare
```

The task is the pilot's map without the rejects table. It has nine mixed-type
columns, five validation rules, one derived column, one output table and no
shuffle. The input is 412 554 rows / 48 MiB.

`data_weight_per_job` keeps each leg in one job. The harness interleaves the
rounds, thus the legs of each round get the same cluster conditions. Before a
run reads a clock, it compares the rows of each leg with the rows of the first
leg. The rows of all four legs that calculate are the same, row for row
([method](format-comparison.md#method)).

| leg | reads | stops at |
| --- | --- | --- |
| `typed: frames` | binary YSON | the record boundaries, and decodes nothing |
| `typed: decoded` | binary YSON | a borrowed serde struct, and writes nothing |
| `typed: full` | binary YSON | the full map, one output table |
| `dynamic: decoded` | binary YSON | a `YsonValue` DOM, and writes nothing |
| `dynamic: full` | binary YSON | the full map, `YsonValue` in and out |
| `skiff: decoded` | Skiff | a positional `Value` tuple, and writes nothing |
| `skiff: full` | Skiff | the full map, `Value` in and out |
| `YQL` | the query's projection | `INSERT INTO`, the same computation |

Skiff has no frames-only stop. Skiff has no self-describing record boundaries,
thus the reader must decode a row to find its end.

All legs ran on a single-node local Docker cluster, with x86-64 images in
arm64 emulation and one job for each leg. This environment is the one that is
most different from production.

#### Results

There are three runs of nine rounds each. Each ratio compares two legs of the
same round:

| paired by round | run 1 | run 2 | run 3 |
| --- | ---: | ---: | ---: |
| Skiff compared with the dynamic YSON leg, full map | 1.85× | 1.88× | 1.93× |
| Skiff compared with the dynamic leg, read only | 1.65× | 1.61× | — |
| Skiff compared with the typed YSON leg, full map | 1.10× | 1.16× | 1.20× |
| Skiff compared with the query | 1.44× | 1.47× | 1.49× |
| typed YSON compared with the dynamic leg | 1.61× | 1.62× | — |
| decoding, by subtraction | 322 ms, 13 % | 281 ms, 13 % | 308 ms, 10 % |

- Each ratio is a ratio of `time/exec`, which is the wall time of each job,
  added for all jobs. This cluster gives no other time measurement.
  `time/exec` does not include `time/prepare`, which is 650–800 ms more for
  each job of each leg. As a result, each ratio is larger than the ratio for
  the full job. With `time/prepare` included, 1.20× becomes approximately
  1.15× and 1.93× approximately 1.7×. This calculation uses medians and is not
  a measured pair.
- Run 3 is not a third sample for the Skiff rows. Before run 3, the change
  *stop the Skiff leg handicapping itself* removed eight `Value` clones for
  each row. The Skiff mapper made those clones, although
  `SkiffRow::into_value` is available and the row owns the values (three
  allocations for each row, 12 % of the leg). Thus 1.93×, 1.20× and 1.49× come
  in part from that correction. The change between the runs is not a spread,
  and the Skiff numbers of run 1 and run 2 are a lower limit. Only one ratio
  row measures a program that did not change: typed YSON compared with the
  dynamic leg. That row has only two runs.
- The `—` cells are blanks in the output of the harness, and no record gives
  their type. `paired_ratios` prints nothing for a pair if its sign changes
  between rounds. In that case, a blank is a result. But the output of the run
  is not available. The statements about the sign in the subsequent sections
  apply to the full-map rows. In those rows, the sign was the same in all nine
  rounds of all three runs.
- The rounds of the first row are between 1.68× and 2.18×. The decode row is a
  mean of only the rounds in which the times were in the sequence of the
  depths. In the run with the most noise, the decode bucket of those rounds
  was between 100 and 731 ms. The decode row is an upper estimate. The harness
  discards each round in which a stop with less depth was slower than a stop
  with more depth. That can only remove rounds in which noise made the
  difference small or negative.

#### What the wire carries

| | in | out |
| --- | ---: | ---: |
| Skiff | 54.6 MiB | 47.2 MiB |
| binary YSON | 91.1 MiB | 85.7 MiB |
| YQL | 55.0 MiB | 47.6 MiB |

These numbers are identical in all three runs, and they are the reliable
result. Off the cluster, the generator and the two encodings give the same
numbers, byte for byte. The numbers are Skiff 54.6 in and 47.2 out, YSON 85.7
out and YSON 90.7 in. The cluster gives 91.1 for the YSON input, and the
0.4 MiB of difference is control records. The input row streams are 90.7 MiB
and 54.6 MiB for 412 554 rows. The net difference is approximately 92 bytes
for each row:

- YSON adds the nine column names, 71 bytes, in each row.
- YSON adds approximately 38 bytes of map syntax. These bytes are a type
  marker and a length for each of the nine keys, nine `=` and the eight `;`
  between pairs. They are also two braces and the record separator.
- YSON gets approximately 17 bytes back. Its varint integers and one-byte
  length prefixes are smaller than the fixed-width `int64`/`uint64` and the
  four-byte `string32` prefixes of Skiff. For example, `status` uses 3 bytes
  in YSON and 8 in Skiff, and `bytes_sent` approximately 4 and 8. Skiff also
  has a two-byte table tag in each row.

71 + 38 − 17 ≈ 92, and the measured number is 91.8. The payload of the row is
~122 bytes. That is the data weight that the cluster reports for this table,
and a manual sum of the nine values gives the same number. Thus a YSON row is
~231 bytes on the wire and a Skiff row is ~139.

This difference changes with the row. The names are 71 bytes compared with 122
bytes of payload because the nine columns are short. A row of five wide blobs
shows almost none of the difference. The 17-byte credit increases for a table
of small integers, and the direction of the difference is not sure. "Skiff is
40 % smaller" is a statement about this schema, not about the format.

The job I/O of YQL is Skiff, as the operation specification shows. The YQL
schema has `$row_index` as `variant8<nothing;int64>`. It writes `is_external`
as an optional boolean, and the worker writes a plain boolean. These two items
are the full difference between the 55.0/47.6 of YQL and the 54.6/47.2 of the
hand-written schema. A positional schema, written independently, agrees with
the schema of the engine but for the system columns. At this time, that is the
strongest evidence that the Skiff leg is correct.

#### Skiff against the dynamic YSON leg

The 1.85–1.93× is mostly a difference of representation. On the cluster,
79–88 % of the difference is between the two YSON legs (88 %, 82 % and 79 % in
the three runs, which changes with the correction of the Skiff leg). Off the
cluster, 98 % of the difference is between the two YSON legs. Those two legs
move identical streams through the same reader and serializer, and they are
different by 1.61× and 1.62×.

With an equal representation, the format causes a maximum of 1.66×, and this
evidence shows less
([format-comparison.md](format-comparison.md#off-cluster-reproduction)). The
read-only row moves different bytes, 54.6 MiB compared with 91.1 in. Thus the
read-only row also does not compare only the representations.

#### Skiff against typed YSON

The typed leg is a borrowed serde struct that allocates nothing for each row.
It is the code that a job author writes at this time. Skiff is faster by
1.10×, 1.16× and 1.20×, in all nine rounds of each run and off the cluster.
This result is not a measurement of the format:

- The Skiff decoder calls `Box::new()` for the `referer` variant in each row,
  also in the rows in which `referer` is absent.
- The Skiff path reads through a `BufReader` and calls `read_exact`
  approximately 14 times for each row. The YSON legs parse in place.
- When the legs discard the output bytes, the in-process times of the two legs
  are different by 1.01× to 1.13×. This difference is smaller than the
  difference on the cluster and has the same direction.

The advantage on the cluster is possibly mostly the 38.5 MiB of output that
Skiff does not push through the pipe. The measurements agree with that cause.
In that case, the advantage is wire volume that shows as time, not a faster
codec. A job with a small output does not get this advantage.

The run that can decide the question is not possible, because
[`skiff-compatibility.md`](skiff-compatibility.md) lists typed rows, schema
inference and typed `Scan`/`Write` as planned. The 1.10–1.20× is dynamic Skiff
compared with typed YSON. That is the representation difference of the section
before this one, with the opposite sign.

#### Against the query

Skiff compared with the query gives 1.44×, 1.47× and 1.49×. Each run printed
the ratio of the typed worker and the query, but no record of it is available.
The quotients of the recorded pairs, 1.44/1.10, 1.47/1.16 and 1.49/1.20, give
1.24× to 1.31× for the worker. This is a calculation from medians of different
pairs, and no round gave this ratio. Before a decision uses this number, a new
run must replace it with the measured pair.

YQL had 640 MB and the worker had 512 MB. The harness prints this difference
by design, and the difference helps the query. YQL is not a C++ SDK job,
because it has an optimizer and a vectorized runtime. The usual projection
advantage of YQL does not apply, because each leg reads the same nine columns.

#### What §5 does not close

The Skiff leg used nine columns, mixed types and an optional variant. That is
more shape than `skiff_launch` used on 2026-08-09. But the leg had one input
table, one output table and no key switch. Required test 5 (cluster fixtures)
of [`skiff-compatibility.md`](skiff-compatibility.md) stays open.

## What has *not* been measured

- A ≥ 10 GB table with a realistic schema.
- The same job in C++ (`yt/cpp/mapreduce`) and Python. The YQL leg of §5 runs
  the C++ runtime of YQL, which is not the C++ SDK job. No measurement of
  Python is available.
- The job CPU time, the wall time of the operation and the RSS, as YTsaurus
  reports them. The job CPU is not available for the format comparison,
  because that cluster reports nothing in `user_job/cpu`.
- A typed Skiff leg ([§5](#skiff-against-typed-yson)). Each recorded Skiff
  number is from the dynamic API.

The local benchmark is an approximation, and it is optimistic. It reads from
memory, not from a pipe that a node fills. It runs on a full core, and a job
usually gets only a fraction of a core.

## Running the cluster comparison

If a cluster is available, run these commands:

```sh
# 1. A realistic table. Substitute a real one if you have it.
yt --proxy "$YT_PROXY" create table //tmp/bench_input --force

# 2. The Rust job.
scripts/build-worker.sh cat
yt --proxy "$YT_PROXY" map './cat' \
    --src //tmp/bench_input --dst //tmp/bench_rust \
    --format '<format=binary>yson' \
    --local-file target/x86_64-unknown-linux-musl/release-worker/cat

# 3. Read the statistics the scheduler recorded.
yt --proxy "$YT_PROXY" get //sys/operations/<op-id>/@progress/job_statistics
```

Record these fields for each job and as a sum:

| Statistic | Meaning |
| --- | --- |
| `user_job/cpu/user` | The CPU that the job itself used |
| `user_job/cpu/system` | The syscall time, mostly to read the pipe |
| `user_job/max_memory` | peak RSS |
| `time/total` | wall clock |
| `data/input/data_weight` | The input bytes, for normalization |

Do the same steps with an equivalent C++ job (`yt/cpp/mapreduce`) and an
equivalent Python job (`ytsaurus-client`) on the same table. Compare
`user_job/cpu/user` for each row, not for each byte (criterion 2 of
[Decision criteria](#decision-criteria) gives the cause). Record
`data/input/data_weight` as the size difference of the format, not as a
denominator.

## Decision criteria

Make Skiff the default if these two criteria apply:

1. Parsing is the bottleneck: `parse_borrowed - pass_through`, or the
   equivalent measurement on the cluster, is more than ~30 % of the job CPU.
   If it is less, Skiff makes a part faster that is not the problem.

   No measurement of this criterion in its unit is available. Thus the result
   is not "met" and is not "not met". The ~10 % (§3) and the 36 % (§4) of the
   pilot are wall time. The local cluster reports nothing in `user_job/cpu`.
   Approximately half of its wall-time denominator is the process start and
   the time before the first batch.

   On that cluster, a job start is ~640 ms, and
   `latency/input/time_to_first_read_batch` is ~504 ms more, of a ~2000 ms
   job. `time/prepare` is 650–800 ms more, and `time/exec` does not include
   it.

   The decode bucket of §5 (13 %, 13 %, 10 % of the full map) is near the
   result of §3 on the same class of machine. But the denominator is not the
   same: the job of §3 wrote two output tables, and §3 subtracted minimums and
   did not pair rounds. The decode bucket of §5 tells nothing about the 36.2 %
   of §4. Only a cluster that reports CPU can change the status of this
   criterion.
2. The Rust job is not sufficiently fast at this time. If the Rust job is
   faster than the C++ baseline on the same logical work, some improvement
   stays possible. That improvement is probably not a sufficient cause for a
   second wire format. A second wire format also has its schema negotiation
   and continuous compatibility work.

   The unit was CPU for each byte. At this time, the unit is the same logical
   rows through the same pipeline. The cause is that the unit for each byte
   puts the formats in the incorrect sequence when a baseline reads a
   different format. The job I/O of YQL is Skiff: 55.0/47.6 MiB compared with
   the 91.1/85.7 of the worker. With Skiff at `T`, typed YSON is 1.20× slower
   and is better for each input byte: 1.20/91.1 = 0.0132·T compared with
   1/54.6 = 0.0183·T.

   Compared with YQL, the sequence stays correct. The worker is faster
   (1.24–1.31×) and has a smaller cost for each byte (1/91.1 = 0.0110·T
   compared with 1.24/55.0 = 0.0226·T). Thus the unit for each byte is not
   safe, but it is not always incorrect. Use CPU for each row where the
   cluster reports CPU. If the cluster does not report CPU, use the wall time
   of each job, paired by round, with interleaved legs.

   §5 is the first evidence for this criterion, and the evidence is against
   the use of the format budget. On this task, typed YSON is faster than YQL
   by 1.24× to 1.31×. This number is for the wall time of each job on one
   local cluster, and it comes from medians. The 640 MB of YQL compared with
   512 MB helps the query.

   The margin of Skiff compared with typed YSON is 1.10–1.20×. A large part
   of the margin, of unknown size, is the pipe and not the codec. No run of a
   C++ SDK job is available. YQL, with its optimizer and its Skiff job I/O, is
   not a YSON baseline.

These points are against Skiff:

- For Skiff, the operation specification must contain a schema. This is an
  increase of the API surface that a job author must understand. For YSON, a
  schema is not necessary.
- Skiff is positional. A new column changes the wire layout, thus it is
  necessary to upgrade the job and the table schema together. YSON accepts
  schema drift.
- The reference implementation is the `skiff` package in the
  [Go SDK](https://pkg.go.dev/go.ytsaurus.tech/yt/go). It is a good model, but
  Skiff is a full format that the project must keep correct.

If the answer is no, do the changes with a smaller cost first:

- Decode into borrowed types in all places (this change has the largest
  effect: compare `parse_owned` with `parse_borrowed`).
- Do not use `YsonValue` on hot paths (`parse_dynamic` shows its cost).
- Increase the read buffer for wide rows.

## A different question: what the client costs

This section is about the launcher, not about Skiff. The question is: how much
of the row transfer time of a launcher does this crate use?

```sh
cargo bench -p ytsaurus-client --bench rows
```

A loopback socket answers the requests and discards the body. Thus the
measured time is the time to serialize, HTTP framing and one round trip. The
machine is an Apple M1 Max, with `--release`, and the Docker cluster is on the
same machine.

Write. `write_table_rows` encodes in the request body, one full buffer at a
time. The alternative encodes the full table into a `Vec` and then sends the
`Vec`:

| rows | `write_table_rows` | encode, then `write_table` | |
| ---: | ---: | ---: | --- |
| 1 000 | 275 µs | 338 µs | 1.23× |
| 10 000 | 1.96 ms | 2.29 ms | 1.17× |
| 100 000 | 18.5 ms | 22.8 ms | 1.24× |

The streaming encoder is approximately 20 % faster, and its memory has a
limit. It does not make a `Vec` for each row or a copy of the full table.

Read. A read into a type has approximately 2–2.6× the cost of a read of the
bytes:

| rows | `read_table_rows` | `read_table` | |
| ---: | ---: | ---: | --- |
| 1 000 | 606 µs | 317 µs | 1.9× |
| 10 000 | 4.65 ms | 1.81 ms | 2.6× |
| 100 000 | 46.6 ms | 19.2 ms | 2.4× |

For a large input, `read_table_streaming` does not have that cost.

Connections. A write must read its response body, or `ureq` cannot use the
connection again ([protocol-reference.md](protocol-reference.md#connections)).
Without that read, some seconds of writes left 11 623 sockets in `TIME_WAIT`.
With that read, the full suite left 46 sockets, and `write_table_rows` used
23 % less time at a thousand rows.

Append. `examples/append.rs` writes the same rows in the same number of
pieces with the two methods. The run has 60 000 rows in 12 pieces on the local
cluster:

```text
appending     0.60s       60000 rows sent
rewriting     1.03s      390000 rows sent   (6.5× the data)
```

The data ratio is arithmetic: the method that writes `k` pieces again sends
`(k+1)/2` times the rows. The clock shows that the cluster uses more time for
the larger data. But the increase is less than in proportion, because a write
is more than bytes on the wire.

Abort. In `examples/abort.rs`, the scheduler accepted the abort command in
321–405 ms, and the operation was `aborted` at that time. There is an
`aborting` state between the two, but the HTTP call continues for longer than
that state. Thus no caller of `abort_operation` can find the operation in the
`aborting` state.

## Reproducing the local numbers

```sh
cargo bench -p ytsaurus-yson     # codec
cargo bench -p ytsaurus-skiff --bench codec_throughput  # Skiff codec
cargo bench -p ytsaurus-job      # job path
cargo bench -p ytsaurus-client   # the launcher's own cost, over loopback

# Streaming memory behaviour: 2 GB through the reader.
cargo test -p ytsaurus-job --release --test memory_tests -- --ignored --nocapture

# Against a cluster:
export YT_PROXY=http://localhost:8000
cargo run --release -p ytsaurus-client --example append   # append against rewrite
cargo run -p ytsaurus-client --example abort              # how long stopping takes
```
