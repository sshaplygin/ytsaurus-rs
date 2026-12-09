# Writing a YTsaurus job in Rust

This guide starts with an empty file and ends with an operation that runs. You
must have access to a cluster. For the local cluster in
[`tests/cluster-e2e/README.md`](../tests/cluster-e2e/README.md), run
`export YT_PROXY=http://localhost:8000`.

The goal is one static binary that is the launcher and also the job. The
binary uploads itself and starts the operation, and the cluster runs the same
binary. A launcher that `cargo run` starts uploads a static worker from a
different build. The `yt` CLI can also start the operation (§5).

## 0. What a job actually is

A YTsaurus job is an ordinary executable. The cluster copies the executable to
a node and runs it. The cluster also does these things:

- It sends the input rows to fd 0.
- It gets output table `k` from fd `3k + 1`. Table 0 is fd 1 (stdout),
  table 1 is fd 4, and table 2 is fd 7.
- It decides from the exit code if the job is completed or failed.
- It shows the stderr of the job in the operation UI.

The rows are binary
[YSON](https://ytsaurus.tech/docs/en/user-guide/storage/yson), as a list
fragment with `;` between the rows. `ytsaurus-job` does all of that work.

These facts have two results:

- **CAUTION:** Do not print to stdout, because stdout is a part of the
  protocol. One `println!` that is not a row corrupts output table 0. Print
  diagnostics with `eprintln!`.
- **CAUTION:** Do not write to external state, because YTsaurus can start a
  job again. YTsaurus runs failed jobs and speculative jobs again, so a job
  must be a pure function of its input.

## 1. Set up

Add a binary to `examples/` (or to your own crate), with these dependencies:

```toml
[dependencies]
ytsaurus-job = "0.4"
serde = { version = "1", features = ["derive"] }
serde_bytes = "0.11"

# Only if the same binary should also launch the operation; see §3.
ytsaurus-client = { version = "0.4", default-features = false }
```

`default-features = false` removes TLS. A C toolchain is necessary to
cross-compile the TLS stack to musl, and a local cluster uses HTTP without
TLS. For an `https://` cluster, set the `tls` feature on again. Then build the
worker on Linux or with a musl cross-compiler.

`ytsaurus-job` re-exports the codec as `ytsaurus_job::yson`. Thus a direct
dependency on `ytsaurus-yson` is necessary only if you do not use the job
runtime.

## 2. Write a mapper

```rust
use serde::{Deserialize, Serialize};
use ytsaurus_job::{Event, JobReader, JobWriter};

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

fn mapper() -> ytsaurus_job::Result<()> {
    let mut reader = JobReader::from_stdin();
    let mut writer = JobWriter::descriptors(1)?;

    while let Some(event) = reader.next_event()? {
        let Event::Row(row) = event else { continue };
        let input: Input = row.parse()?;
        let host = input.url.split('/').next().unwrap_or("");
        writer.write(0, &Output { host, size: input.size })?;
    }

    // Buffered rows that are never flushed are rows missing from the output
    // table. `finish` is not optional.
    writer.finish()
}

fn main() {
    ytsaurus_job::run(mapper)
}
```

`run` installs a panic hook. For each error, `run` exits with a non-zero code
and writes the message to stderr, where the UI shows it. §3 replaces that
`main` with a `main` that also starts the operation.

### Choosing column types

| Column | Use | Why |
| --- | --- | --- |
| string that you know is text | `&str` / `String` | `&str` borrows from the read buffer. |
| string of arbitrary bytes | `#[serde(with = "serde_bytes")] &'a [u8]` | YTsaurus strings are byte strings. With a `String` field, one row that is not UTF-8 makes the full job fail. |
| int64 / uint64 | `i64` / `u64` | |
| double | `f64` | |
| boolean | `bool` | |
| a nullable column | `Option<T>` | no value, or the value `#` |
| all types | `ytsaurus_yson::YsonValue` | dynamic access |

Use borrowed types (`&'a str`, `&'a [u8]`) if possible. Borrowed types read
directly from the buffer of the reader, so the decoding of a borrowed field
has no cost. Owned types copy each row. A borrowed field cannot live longer
than the row. Thus, copy the data that you keep from one row to the next row.
If you do not, the compiler shows the location.

### Output rows can borrow too

The writer serializes a row before the borrow ends. Thus an output struct can
contain references to the input:

```rust
use serde::Serialize;

#[derive(Serialize)]
struct Reject<'a> {
    #[serde(with = "serde_bytes")]
    raw: &'a [u8],          // borrows the input row: no copy
    reason: &'a str,
}

// writer.write(rejects, &Reject { raw: row.raw(), reason })?;
```

`raw: Vec<u8>` with `row.raw().to_vec()` is also correct, but it copies each
rejected row.

### Reporting why a row was rejected

A row can cause a decoding error (`JobError`), or it can break your own rule.
Give the two causes as one `&'static str`, which has a low cost:

```rust
let outcome: Result<Clean, &'static str> = match row.parse::<Raw>() {
    // Not this row's fault: a truncated stream or a failed write means every
    // later row is suspect, so stop rather than quarantine.
    Err(e) if !e.is_row_local() => return Err(e),
    // A bad row: `kind()` is allocation-free and stable enough to group by.
    Err(e) => Err(e.kind()),
    Ok(raw) => validate(&raw).map(|()| Clean::from(raw)),
};
```

For example, `JobError::kind()` returns `invalid_yson` and `truncated_record`.
If you format the error, each incorrect row causes an allocation. The message
can also change between versions.

## 3. One binary, two roles

To start a job, the cluster does an exec of the uploaded binary with
`YT_JOB_ID` in the environment. Thus a program can find which role it has:

```rust
fn main() {
    // In a job this call does not return: it runs the mapper and exits with
    // the status that YTsaurus reads.
    ytsaurus_job::run_if_inside_job(mapper);

    // Only your machine gets here.
    if let Err(e) = launch() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

fn launch() -> Result<(), ytsaurus_client::ClientError> {
    let client = ytsaurus_client::Client::from_env()?;

    // Uploads this static binary, so what runs on the cluster is what you just
    // built.
    client.upload_current_exe("//tmp/my_job")?;

    let spec = ytsaurus_client::MapSpec::new("./my_job", ["//tmp/input"], ["//tmp/output"])
        .with_local_file("//tmp/my_job")
        .with_memory_limit(512 * 1024 * 1024);

    let id = client.start_map(&spec)?;
    client.wait_for_operation(&id)
}
```

For a static launcher, that is the full pattern. There is no second artifact
that you must remember to build again. `upload_current_exe` first examines the
ELF header of the executable (Linux, x86-64, statically linked). Without that
check, the error for a different binary comes from the node after some
minutes, and it gives no cause:

```text
/…/target/debug/selfrun cannot run on a cluster node: it is not an ELF binary,
so a Linux node cannot exec it. Build the worker with scripts/build-worker.sh …
```

A launcher that `cargo run` builds cannot be the uploaded file. It is Mach-O
on macOS, and it is dynamically linked on a usual Linux host. Build the static
musl worker from the same source. Then give the path of the worker to the
launcher on the host:

```sh
scripts/build-worker.sh my_job
# Rebuild this worker whenever its source changes.
YT_WORKER_BINARY=target/x86_64-unknown-linux-musl/release-worker/my_job \
    cargo run -p my-workers --bin my_job
```

The launcher selects the file:

```rust
match std::env::var("YT_WORKER_BINARY") {
    Ok(path) if !path.trim().is_empty() => client.upload_worker(&path, remote)?,
    _ => client.upload_current_exe(remote)?,
}
```

On Linux x86-64, you can run the musl build itself as an alternative. Then
`upload_current_exe` can upload that binary directly. [`crates/ytsaurus-job/examples/selfrun.rs`](../crates/ytsaurus-job/examples/selfrun.rs)
is the version of the two forms that you can run.

### Uploading it only when it changed

A worker has tens of megabytes. The key of the file cache of the cluster is
the MD5 hash. Thus the client finds a binary that did not change and does not
upload it again:

```rust
let worker = client.upload_worker_cached("target/…/my_job")?;
let spec = MapSpec::new("./my_job", ["//tmp/in"], ["//tmp/out"])
    .with_local_file_named(&worker.path, &worker.name);
```

Give the name to the specification. The name of a cached node comes from its
hash, so without the name `./my_job` finds no file to run. `worker.uploaded`
tells you if this call was a cache miss.

`worker.cached` is different. On some clusters,
`//tmp/yt_wrapper/file_storage` is read-only for an ordinary user. There, the
cluster answers the upload into that directory with `Access denied`. The
client gives a warning, uploads the worker in `//tmp`, and continues. In
that condition, `cached` is false. `cached` is true for a cache hit and also
for an upload that the cache accepted.

**CAUTION:** Before you remove the node, examine `cached`, not `uploaded`. On
an ordinary cluster, that node is the shared cache entry. If you delete it,
the binary goes out of the cache for all users.

`Client::with_file_cache` sets the cache to a location where you can write.

### What the cluster puts in a job's environment

A job on a local cluster gave these values:

| Variable | Example | |
| --- | --- | --- |
| `YT_JOB_ID` | `f5627254-f0da1b44-10384-1000001` | `is_inside_job` examines this variable, and `job_id()` returns it. |
| `YT_OPERATION_ID` | `94709bab-331f4beb-103e8-609dd076` | the operation of this job |
| `YT_JOB_COOKIE` | `0` | The value stays the same when the same job starts again. Vanilla jobs use it to identify themselves. |
| `YT_JOB_INDEX`, `YT_TASK_JOB_INDEX` | `0` | the position in the operation and in its task |
| `YT_START_ROW_INDEX` | `0` | the index of the first input row that this job got |
| `YT_FIRST_OUTPUT_TABLE_FD` | `1` | the `3k + 1` rule for descriptors, as the cluster gives it |
| `YT_NODE_HOST`, `YT_POOL_TREE` | `localhost`, `default` | where the job ran |

The argv of the job is the command of the specification with no change
(`["./selfrun"]`). Thus a binary can also get its role from an argument. For
example, `wordcount map` and `wordcount reduce` do the two phases of a
MapReduce operation with one binary. `YT_JOB_ID` is the better signal to tell
the launcher from the job, because no code must pass it.

## 4. Build it for the cluster

Jobs run on Linux x86_64 nodes that possibly do not have your libc. Build a
fully static musl binary:

```sh
scripts/build-worker.sh my_job
file target/x86_64-unknown-linux-musl/release-worker/my_job
# ELF 64-bit LSB pie executable, x86-64, ..., static-pie linked, stripped
```

The script operates on Linux and on macOS. On macOS, it links with the
`rust-lld` that comes with the toolchain, and no cross-toolchain is necessary.
The correct result is `static-pie linked` with no interpreter. For a dynamic
binary, the node gives an error about a missing loader, and that error is not
clear.

## 5. Run it

With the `main` from §3, run only the binary:

```sh
export YT_PROXY=http://localhost:8000
cargo run -p my-workers --bin my_job
```

### Typed output tables

With a schema, the cluster examines each row. The schema is the struct that
the job serializes:

```rust
use ytsaurus_client::TableRow;

#[derive(TableRow)]
struct Output<'a> {
    #[yt(key)]
    host: &'a str,               // utf8, required, and the table comes out sorted
    size: i64,                   // int64, required
    referrer: Option<&'a str>,   // optional, because the Rust type says so
}

client.create_table("//tmp/output", &Output::table_schema())?;
```

`ytsaurus-client` with `features = ["derive"]` is necessary. Then, when a row
has no value for a required column, the cluster refuses the row with
`Required column "size" cannot have "null" value`. The row does not go into
the table.

`String` becomes `utf8` and `Vec<u8>` becomes `string`. That is the same
difference between text and bytes as in §2. If the derive cannot map a Rust
type, the result is a compile error, not a guess. For a column type that no
Rust type implies, give the type yourself with
`#[yt(column_type = "timestamp")]`.

When you add a field to the struct,
`client.alter_table(path, &Output::table_schema())?` changes the table to
agree. A table that contains rows accepts only changes that make the
schema less strict for those rows. A new optional column is permitted. If you
remove a column or add a required column, the cluster refuses the change and
gives the name of the column. An empty table accepts all changes, so a
migration on an empty table proves nothing about the actual table.

### Publishing the result all at once

When a launch stops with an error before its end, some of its work stays. The
output table is there, the worker is uploaded, and half of the rows are
replaced. A transaction makes the launch one event:

```rust
let tx = client.start_transaction()?;

tx.upload_worker(WORKER, "//tmp/my_job")?;
let id = tx.start_map(&spec)?;
tx.wait_for_operation(&id)?;

tx.commit()?;                     // until this line, none of it exists
```

Until the commit, only the transaction shows the work, and that includes the
upload. When the program drops the handle, the transaction
aborts. Thus each `?` in the example keeps the cluster as it was, and no
cleanup code is necessary. The handle pings the transaction while the handle
lives, so the transaction can contain an operation that continues for an hour.
Without pings, the cluster aborts the transaction after 30 seconds.

### Or with the `yt` CLI

Two packages are necessary for the CLI. With only `ytsaurus-client`, the CLI
gives the error `YSON bindings required` for binary YSON:

```sh
uv pip install --system ytsaurus-client ytsaurus-yson
```

```sh
yt map './my_job' \
    --src //tmp/input --dst //tmp/output \
    --format '<format=binary>yson' \
    --local-file target/x86_64-unknown-linux-musl/release-worker/my_job
```

`--local-file` uploads the binary. `'./my_job'` is the command that the node
runs. `--format '<format=binary>yson'` sets the input format and the output
format. `JobReader::from_stdin` and `JobWriter::descriptors` read and write
that format.

Two facts about the CLI:

- `--spec` is YSON, not JSON: `{mapper={memory_limit=536870912}}`. YSON has
  `=` between a key and its value, `;` between entries, and `%true`/`%false`
  for booleans. A JSON specification causes the error `Unexpected token ":"`.
- `map-reduce` uses `--map-local-file` and `--reduce-local-file`, not
  `--local-file`.

## 6. Multiple output tables

Declare the tables by name, and use a handle to write to each table:

```rust
let (mut writer, [good, bad]) = JobWriter::named(["good", "bad"])?;
writer.write(good, &kept)?;
writer.write(bad, &rejected)?;
```

`JobWriter::descriptors(2)` and `writer.write(0, …)` continue to operate. But
if you exchange `0` and `1`, the job runs with no error and fills each table
with the rows of the other table.

```sh
yt map './my_job' --src //tmp/in --dst //tmp/good --dst //tmp/bad ...
```

Table `k` goes to fd `3k + 1`. To send all tables through one descriptor, use
`JobWriter::table_switches(n)`, which writes `<table_index=N>#` records. Do
not use the two methods together. YTsaurus sets no sequence for the rows that
go to one table through two descriptors.

## 7. Knowing which input table a row came from

Enable the input table index in the specification. Then read `row.table_index`:

```sh
--spec '{mapper={enable_input_table_index=%true}}'
```

`row_index` and `range_index` are the same, through
`job_io.control_attributes.enable_row_index` and `enable_range_index`. Without
these options, the fields keep their defaults: `table_index` is `0` and the
other fields are `None`.

## 8. Reduce

The cluster groups the input of a reducer by the `--reduce-by` columns, with a
`<key_switch=%true>#` record between groups. Enable the key switch. If you do
not enable it, all the input comes as one group. Then the reducer adds all the
keys into one row with no error:

```sh
# `reduce` operation: one job type, so the section is `job_io`
--spec '{job_io={control_attributes={enable_key_switch=%true}}}'

# `map-reduce` operation: several job types, each with its own section
--spec '{reduce_job_io={control_attributes={enable_key_switch=%true}}}'
```

**CAUTION:** On a MapReduce operation, the cluster ignores `job_io` and gives
no error. Then the reducer gets no key switches and adds all the keys into one
row.

`ReduceSpec` and `MapReduceSpec` each put the option in the correct section,
and the option is on by default:

```rust
use ytsaurus_client::{ReduceSpec, SortSpec};

// A reduce needs sorted input, so sort first, once. The sorted table can then
// be reduced as often as you like, without paying for a shuffle each time.
let sort = SortSpec::new(["//tmp/lines"], "//tmp/sorted", ["word"]);
client.wait_for_operation(&client.start_sort(&sort)?)?;

let reduce = ReduceSpec::new("./wordcount reduce", ["//tmp/sorted"], ["//tmp/counts"], ["word"])
    .with_local_file("//tmp/wordcount");
client.wait_for_operation(&client.start_reduce(&reduce)?)?;
```

Use a MapReduce operation for unsorted data in one pass. When the data is
sorted, or when more than one reduce operation reads it, use a sort and a
reduce. The cluster refuses a reduce operation if its input has no sort on a
set of columns that starts with `reduce_by`.

```rust
// Pass the same columns the operation was given as `reduce_by`.
let mut groups = reader.groups_by(["word"]);

while let Some(mut group) = groups.next_group()? {
    let word = group.key().bytes("word").unwrap_or_default().to_vec();

    let mut total = 0i64;
    while let Some(row) = group.next_row()? {
        total += row.parse::<Entry>()?.count;
    }

    writer.write(totals, &Total { word, count: total })?;
}
```

YTsaurus does not send the key (`key_switch` has no payload), so `groups_by`
reads the key from the first row of the group. `groups()` without columns
continues to operate, and `group.key()` is then empty.

This command runs a full MapReduce operation, and one binary does the two
phases:

```sh
yt map-reduce \
    --mapper './wordcount map' --reducer './wordcount reduce' \
    --reduce-by word \
    --src //tmp/lines --dst //tmp/counts \
    --format '<format=binary>yson' \
    --map-local-file target/x86_64-unknown-linux-musl/release-worker/wordcount \
    --reduce-local-file target/x86_64-unknown-linux-musl/release-worker/wordcount \
    --spec '{reduce_job_io={control_attributes={enable_key_switch=%true}}}'
```

Refer to [`crates/ytsaurus-job/examples/wordcount.rs`](../crates/ytsaurus-job/examples/wordcount.rs).

## 9. Jobs with no input

A vanilla operation runs jobs that get no data on fd 0. Examples are a
distributed process, a side-car computation, and a job that gets its own
input.

```rust
use ytsaurus_client::{VanillaSpec, VanillaTask};

let spec = VanillaSpec::new(
    VanillaTask::new("shards", "./my_job 3", 3)     // three jobs
        .with_local_file_named(&worker.path, &worker.name)
        .with_outputs(["//tmp/results"]),
);
client.wait_for_operation(&client.start_vanilla(&spec)?)?;
```

The job side is the same runtime without the reader:

```rust
fn main() {
    ytsaurus_job::run(|| {
        let mut writer = JobWriter::descriptors(1)?;      // output still works
        let shard = ytsaurus_job::job_cookie().unwrap_or(0);
        // ... do this shard's work
        writer.finish()
    })
}
```

The cluster keeps `job_count` jobs in operation, and your code must divide the
work. Divide the work by `job_cookie()`. The cookie counts from zero and stays
the same when a job starts again. Thus a job that runs again does its own part
of the work again.

The cluster tells a job its cookie, but not the number of jobs in the task.
Thus, give that number in the command (`"./my_job 3"` in the example). A task
can declare output tables or no output tables. `gang_options` and the other
options go through `VanillaTask::with_raw`.

Refer to [`crates/ytsaurus-job/examples/shards.rs`](../crates/ytsaurus-job/examples/shards.rs) and
`cargo run -p ytsaurus-client --example vanilla`.

## 10. Reporting your own numbers

The cluster measures CPU, memory, and the input rows and output rows. It does
not measure rows that the validation rejected, the load time of a dictionary, or
lookup misses. Report those values as custom statistics. A job that drops rows
must report them. If it does not, the operation completes with no error and
the output table is only shorter.

```rust
use ytsaurus_job::JobStatistics;

let mut stats = JobStatistics::new();

while let Some(event) = reader.next_event()? {
    let Event::Row(row) = event else { continue };
    stats.add("rows/read", 1)?;

    if !valid(&row) {
        stats.add("rows/rejected", 1)?;
        continue;
    }
    // ...
}

writer.finish()?;
stats.finish()?;      // nothing is sent until this
```

The statistics go to fd 5, which YTsaurus reserves for them. A job can report
a maximum of 128 different names. You can always add to a name that the job
reported before. The runtime refuses name number 129 locally, so that the
cluster does not reject all the statistics.

When the code does not run in a job, the runtime writes nothing. Then fd 5
belongs to the code
that opened it. With the one-binary pattern of §3, that can be the connection
from the launcher to the cluster.

Read the statistics back with the client:

```rust
let rejected = client.statistic_sum(&operation_id, "rows/rejected")?;   // Some(3)
```

The name keeps its slash (the cluster stores `rows/rejected` as one key). The
total is for `completed` jobs, because a replacement job does the work of an
aborted job again. `Client::custom_statistics` returns the full tree, with the
values for each job type.

Refer to [`crates/ytsaurus-job/examples/counted.rs`](../crates/ytsaurus-job/examples/counted.rs) and
`cargo run -p ytsaurus-client --example statistics`.

## 11. Test without a cluster

A job is a program that reads a pipe. Thus you can run a job as that type of
program:

```sh
./my_job < input.bin > table0.bin 4> table1.bin
```

[`crates/ytsaurus-job/tests/cat_e2e.rs`](../crates/ytsaurus-job/tests/cat_e2e.rs)
uses this method and finds most protocol errors. For the reduce path, [`crates/ytsaurus-job/tests/wordcount_e2e.rs`](../crates/ytsaurus-job/tests/wordcount_e2e.rs)
simulates the shuffle: it sorts the mapper output and adds key switches.

For a run on an actual cluster, refer to [`tests/cluster-e2e/README.md`](../tests/cluster-e2e/README.md).

## 12. When something goes wrong

| Symptom | Probable cause |
| --- | --- |
| `exec format error` on the node | The binary is not Linux x86_64. Examine it with `file`. |
| The output table has garbage rows. | Some code wrote to stdout. Use `eprintln!`. |
| The output table is short. | The job did not call `writer.finish()`. |
| The reducer adds all the reduce keys together. | The specification did not set `enable_key_switch`. On `map-reduce`, the option goes in `reduce_job_io`, not in `job_io`. |
| The job fails on some rows only. | A `String` column contains bytes that are not UTF-8. Use `serde_bytes`. |
| `table_index` is always 0. | The specification did not set `enable_input_table_index`. |
| The cluster kills the job because of memory. | Your code accumulates rows. The reader itself holds approximately 1 MiB. |
| `YSON bindings required` from the CLI | `uv pip install --system ytsaurus-yson` |
| `Unexpected token ":"` from `--spec` | The specification is JSON. It must be YSON. |
| `Table values cannot have top-level attributes` on write | A column value has `<...>` attributes. Tables cannot store those attributes. |
| The output is different from the input in an identity job. | Your code decoded the rows and encoded them again, and the map keys come back sorted. Use `Row::raw()`. |
| `cannot run on a cluster node` from `upload_current_exe` | The launcher is not a static Linux x86-64 binary. Build the worker as a different step and set `YT_WORKER_BINARY` to its path (§3). |
| The job runs the launcher again on the node. | `run_if_inside_job` is not the first call in `main`, or the uploaded binary is a different build. |
| Rows go out of the data and the operation completes with no error. | A mapper drops the rows. Count them with a custom statistic (§10). |
| `not running as a job, so N statistic(s) were not sent` | Your code called `JobStatistics::finish` when it did not run in a job. Then fd 5 does not belong to the cluster. |

The stderr of a job shows in the operation UI. To get backtraces from a job
that panics, set `RUST_BACKTRACE` through the specification:

```sh
--spec '{mapper={environment={RUST_BACKTRACE="1"}}}'
```

### Reading the failure without the UI

With [`ytsaurus-client`](../crates/ytsaurus-client/), when an operation
fails, `wait_for_operation` asks the cluster which jobs failed and what they
printed. `wait_for_operation` puts that information in the error.

```text
operation 1ba94195-3142e068-103e8-ffe93efc finished as failed: Failed jobs limit exceeded: Process terminated by signal 6
  job 24c164af-a273b7fd-10384-1000001 on localhost:24403: User job failed: Process terminated by signal 6
  stderr:
    boom: started, reading input
    ytsaurus-job: the job panicked and will fail.
    thread 'main' panicked at crates/ytsaurus-job/examples/boom.rs:37:17:
    boom: this job fails on purpose (row 1, 23 bytes)
```

`Process terminated by signal 6` is how the cluster sees a Rust panic. The
build of a worker binary uses `panic = "abort"`, so the panic aborts the
process and does not unwind. The message of the panic is in the stderr above
it.

The error contains only the end of the stderr of each job, to a maximum of
some kilobytes. For the full stderr, or for a job that completed, use
`Client::get_job_stderr`. For each failed operation, the report costs one
`list_jobs` call and some `get_job_stderr` calls.
`Client::with_job_diagnostics(false)` sets the report off on installations
where `list_jobs` is not welcome.

`cargo run -p ytsaurus-client --example diagnose` shows the full path on a
local cluster with the `boom` worker.

## Reference

- [YSON](https://ytsaurus.tech/docs/en/user-guide/storage/yson)
- [Input/output settings](https://ytsaurus.tech/docs/en/user-guide/storage/io-configuration): control attributes
- [Table switching](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/table-switch): the numbers of the descriptors
- [Operation options](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/operations-options)
