# ytsaurus-client

[![crates.io](https://img.shields.io/crates/v/ytsaurus-client.svg)](https://crates.io/crates/ytsaurus-client)
[![docs.rs](https://img.shields.io/docsrs/ytsaurus-client)](https://docs.rs/ytsaurus-client)
[![CI](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/ci.yml)
[![licence](https://img.shields.io/badge/licence-Apache--2.0-blue.svg)](LICENSE)

`ytsaurus-client` is a client for the HTTP API v4 of
[YTsaurus](https://ytsaurus.tech). It reads and writes static tables, and it
gives dynamic tables through `TableClient` of `ytsaurus-api`. It also operates
on Cypress, transactions, files and batched commands. It starts operations
without Python.

```toml
[dependencies]
ytsaurus-client = "0.4"
```

```rust
use ytsaurus_client::{Client, MapSpec};

fn main() -> Result<(), ytsaurus_client::ClientError> {
    let client = Client::from_env()?;                  // YT_PROXY, and the CLI's token

    client.upload_worker("target/…/my_job", "//tmp/my_job")?;

    let spec = MapSpec::new("./my_job", ["//tmp/in"], ["//tmp/out"])
        .with_local_file("//tmp/my_job")
        .with_memory_limit(512 * 1024 * 1024);

    let id = client.start_map(&spec)?;
    client.wait_for_operation(&id)?;
    Ok(())
}
```

[`examples/launch.rs`](examples/launch.rs) is a version that you can run. It
makes tables, uploads a worker, writes rows, runs a map operation, waits for
the operation and makes sure that the result is correct:

```sh
export YT_PROXY=http://localhost:8000
cargo run -p ytsaurus-client --example launch
```

The cluster behavior that this crate uses is in the
[protocol reference](../../docs/protocol-reference.md).

## What it covers

| | |
| --- | --- |
| Cypress | `create`, `create_table`, `alter_table`, `remove`, `exists`, `get`, `list`, `row_count`, `table_schema` |
| Copy, move and link | `copy`, `move_node`, `link`. Each has a second method with the suffix `_replacing`, which overwrites |
| Locks | `lock`, `lock_waiting` |
| Data | `upload_worker`, `upload_worker_cached`, `upload_current_exe`, `write_file`, `read_file`, `write_table`, `read_table`, `set_attribute` |
| Formats | `write_table_with_format`, `read_table_with_format`, `write_skiff_table`, `read_skiff_table` |
| Typed | `write_table_rows`, `read_table_rows`, `get_as` |
| Streaming | `read_table_streaming`, `write_table_streaming`, `read_file_streaming` |
| File cache | `file_from_cache`, `put_file_to_cache` |
| Operations | `start_map`, `start_reduce`, `start_sort`, `start_map_reduce`, `start_vanilla`, `start_merge`, `start_erase`, `start_remote_copy`, `start_operation`, `operation_state`, `wait_for_operation`, `operation_result_error` |
| Lifecycle | `abort_operation`, `suspend_operation`, `resume_operation`, `complete_operation`, `update_operation_parameters`, `operation_suspended`, `operation_status`, `attach_operation` → `Operation` |
| Search for operations | `list_operations`, `get_operation`, `get_operation_by_alias`, `list_operation_events` |
| Jobs | `list_jobs`, `get_job`, `get_job_stderr`, `get_job_input`, `custom_statistics`, `statistic_sum`, `job_statistics`, `job_statistic_sum` |
| Transactions | `start_transaction`, `with_transaction`, `Transaction::{commit, abort, ping}` |
| Other commands | `raw_command`, `raw_command_with`, `raw_command_streaming`, `raw_command_upload` |

[`MapSpec`], [`ReduceSpec`], [`SortSpec`], [`MapReduceSpec`], [`VanillaSpec`],
[`MergeSpec`], [`EraseSpec`] and [`RemoteCopySpec`] contain the specification
options that a `ytsaurus-job` worker uses. `with_raw` sets each other option.
`OperationType` has a name for each of the nine operation types that the
cluster registers. `join_reduce` has no builder, because the current
documentation gives the same work as a reduce operation with `join_by` and
`enable_key_guarantee=%false`.

`DataFormat` is binary YSON, text YSON or validated dynamic Skiff.
`MapSpec::with_formats`, the equivalent methods for MapReduce, and the table
methods with the suffix `_with_format` accept a `DataFormat`. For Skiff table
I/O, the client gets the column projection from the format, as the Go SDK
does. The `*_skiff_*` methods are wrappers. At this time, Skiff has no typed
rows and no schema inference
([compatibility contract](../../docs/skiff-compatibility.md)).
[`skiff_launch.rs`](examples/skiff_launch.rs) runs a Skiff map operation on
non-UTF-8 `string32` data with the `skiff_cat` worker:

```sh
./scripts/build-worker.sh skiff_cat
export YT_PROXY=http://localhost:8000
cargo run -p ytsaurus-client --example skiff_launch
```

These defaults prevent mistakes for which the cluster gives an unclear error
or no error:

- The input format and the output format of a job are binary YSON, which is
  the format that `JobReader` and `JobWriter` use.
- `key_switch` is on for the two operations that group rows. For MapReduce,
  it is in `reduce_job_io` (MapReduce has a section for each job type). For
  reduce, it is in `job_io`. The cluster accepts the incorrect section and
  ignores it, and then the reducer gets all keys as one group.
- `upload_worker` sets the `executable` attribute. Without this attribute,
  the cluster refuses to run the binary, and its error does not name the
  attribute.

`SortSpec` sorts the input for a reduce operation. Its `output_table_path` is
singular, because a sort operation writes one table
([`examples/sort_reduce.rs`](examples/sort_reduce.rs)).

## Configuration

`Client::from_env` reads these variables:

| Variable | What it does |
| --- | --- |
| `YT_PROXY` | The cluster address. A host name with no scheme gets `https://`. Necessary. |
| `YT_TOKEN`, `YT_TOKEN_PATH` | The token. The client finds it as the `yt` CLI finds it: `YT_TOKEN`, then the file that `YT_TOKEN_PATH` names, then `~/.yt/token`. The client trims a token that it reads from a file. |
| `YT_CA_BUNDLE` | A PEM file of roots that the client trusts as an alternative to the compiled-in Mozilla bundle. The transport reads it one time for each process. Thus, `Client::new` also uses it (refer to [TLS](#tls)). |
| `YT_PROXY_SUFFIX` | Completes a short cluster name: `YT_PROXY=hume` with `YT_PROXY_SUFFIX=.yt.example.net` gives the address `hume.yt.example.net`. The client adds the suffix only to a name that has no dot, no colon and no `localhost`. The Go SDK has the same condition. The compiled code contains no suffix. |
| `YT_HEAVY_PROXY_DOMAINS` | `Client::with_heavy_proxies_under`. Commas or spaces divide the domains. |
| `YT_HEAVY_PROXIES_ANYWHERE` | `1`, `true` or `yes` for `Client::with_heavy_proxies_anywhere`. The client applies this variable after the domains. Thus, the wider rule applies. |
| `YT_FILE_CACHE` | `Client::with_file_cache`, for an installation where the shared worker cache is read-only for you. |

Each of the last four variables has no effect when it is not set. A machine
that sets none of them gets the same client that `Client::new` gives. A
variable that is set to an empty string is not set (`export YT_FILE_CACHE=`
disables that variable). This also applies to `YT_PROXY`.

The client decompresses each gzip response when the response arrives. This
includes streaming reads. The client does not compress uploads, because a
compression dependency is necessary for that, in a crate that cross-compiles
to musl
([measurements](../../docs/protocol-reference.md#authentication-and-compression)).

### TLS

TLS is `rustls` with the compiled-in Mozilla roots. Thus, a cluster with a
certificate chain that ends in a private CA gives the error
`invalid peer certificate: UnknownIssuer`. This error occurs also where `curl`
connects correctly. The error names the two solutions: `YT_CA_BUNDLE`, or the
`platform-verifier` feature, which trusts the certificate store of the
operating system. When the two are set, the client uses the bundle.

```sh
export YT_PROXY=cluster.example.net
export YT_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt
```

Each certificate in the bundle is a root, and the client ignores other PEM
sections. The client refuses a bundle that gives no certificates, that it
cannot read, that is not a regular file, or that is larger than 16 MB. The
error names the file.
**If one `BEGIN CERTIFICATE` block is not X.509, the client refuses the full
file.** The error names the file and gives the number of incorrect blocks. The
usual cause is a PKCS#7 `.p7b` file with that label, and
`openssl pkcs7 -print_certs` converts such a file.

The client reports two errors immediately and does not try again: an unknown
issuer, and a certificate that does not apply to the requested host. These
errors do not change between attempts.

The client tries again after other TLS errors. One such error is an expired
certificate, because a fleet in the middle of a rotation can answer with a
renewed certificate. A second such error is `Other(…)` from a platform
verifier. `rustls-platform-verifier` uses `Other(…)` to report a revocation
lookup that gave an error, or a trust store that is not available for a short
time. The client also tries again after a reset connection.

## Features

| Feature | Default | |
| --- | --- | --- |
| `tls` | on | `rustls` and `https://` proxies. Without this feature, the client uses plain HTTP, and a C toolchain is not necessary. Thus, a binary that is launcher and job cross-compiles to musl. Without this feature, a request to an `https://` proxy gives an error that names the feature. |
| `platform-verifier` | off | The client trusts the certificate store of the operating system, not the Mozilla bundle. The default is off for two causes. The feature adds the dependency `rustls-platform-verifier`. The compiled-in bundle is safer for a client that runs out of the network that it connects to. |
| `rpc` | off | The RPC proxy as a second transport: `create_rpc_client` and `create_client` each return [`ytsaurus_api::TableClient`](https://docs.rs/ytsaurus-api). The feature is for latency and throughput with concurrent requests (one connection multiplexes many requests). HTTP v4 can also send the commands for dynamic tables. |
| `tracing` | off | A span for each attempt (refer to [Seeing what it did](#seeing-what-it-did)). The feature adds `tracing`, `pin-project-lite`, `tracing-core` and `once_cell` (which a default build has without this feature). The crate does not use `#[instrument]`, thus it does not add `attributes`. |
| `derive` | off | `#[derive(TableRow)]`, which makes a table schema from the row struct. |

**`rpc` and `tracing` must stay off for worker builds.** The examples of
`ytsaurus-job` are the static musl workers, and they use this crate with
`default-features = false`. `rpc` adds `tokio` and `prost` to the dependency
graph. CI makes sure that `tokio` and `prost` are not in the worker graph.

## Rows are Rust values

```rust
client.write_table_rows("//tmp/contacts", (0..100).map(contact))?;

let back: Vec<Contact> = client.read_table_rows("//tmp/contacts")?;
let root: ClusterInfo = client.get_as("//@")?;
```

`write_table_rows` encodes an iterator into the request body. Thus, a million
rows use one buffer. `read_table_rows` returns the full table as owned rows. A
struct that names three of twenty columns is a projection.
[`read_table_streaming`](#tables-bigger-than-memory) is for larger tables.

## Typed tables

```rust
use ytsaurus_client::TableRow;

#[derive(TableRow)]
struct Visit<'a> {
    #[yt(key)]
    host: &'a str,               // utf8, required, and the table comes out sorted
    size: i64,                   // int64, required
    referrer: Option<&'a str>,   // optional, because the Rust type says so
}

client.create_table("//tmp/visits", &Visit::table_schema())?;
```

`features = ["derive"]` is necessary for this example (the macro is from
[`ytsaurus-helpers`](../ytsaurus-helpers/)). With this schema, the cluster
refuses a row that does not have a required column:
`Required column "size" cannot have "null" value`. `TableSchema::validate`
finds on your machine the errors that the cluster answers with error 314.
These errors are: key columns that are not a prefix, duplicate names, a
required `any`, and `unique_keys` with no key. `create_table` returns an error if there is a node
at the path, because the cluster ignores the new schema in that condition.

On a table that has rows, `alter_table` can add an optional column, change a
required column to optional, or remove `strict`. The cluster refuses four
changes, and its error names the column. These changes are the removal of a
column, the addition of a required column, a change of type, and a sort of the
table
([full list](../../docs/protocol-reference.md#changing-a-schema)).

**An empty table accepts each change.** Thus, a migration that you try first
on an empty table shows nothing.
**You cannot add a named column to a schema that is not strict.** Thus, you
cannot go back after you remove `strict`.

## All at once, or not at all

A launcher that stops with an error between steps gives an incomplete result.
The cluster then has an empty table, an out-of-date binary, or an output table
without the previous result and without the new result. A transaction makes the sequence one event:

```rust
fn publish(client: &Client) -> Result<(), ClientError> {
    let tx = client.start_transaction()?;

    tx.upload_worker(WORKER, "//tmp/my_job")?;
    let id = tx.start_map(&spec)?;
    tx.wait_for_operation(&id)?;

    tx.commit()                       // and only now does any of it exist
}
```

`Transaction` dereferences to a `Client` that is bound to the transaction.
When the program drops the `Transaction`, the client aborts the transaction.
Thus, an early `?` does not change the cluster.

A transaction expires 30 seconds after its last ping. While the handle lives,
it pings from a thread three times in each timeout. Thus, a transaction can
continue through an operation of one hour. The work of the transaction is not
available out of the transaction, and a second writer blocks on the locks of the
transaction ([`examples/transaction.rs`](examples/transaction.rs)).

## Naming what you produced

```rust
client.move_replacing(&staging, &format!("//tmp/runs/{today}"))?;
client.link_replacing(&format!("//tmp/runs/{today}"), "//tmp/runs/latest")?;
```

A reader of `latest` does not get a table that is only partially written. The
result of `list` is not sorted, and `list` refuses a truncated result
(`<incomplete=%true>[…]`). A link resolves to its target, and this includes
the attributes: `latest/@type` is `table`, and `latest&/@type` is `link`.

A transaction is necessary for `lock`. Without a transaction, `lock` returns
an error before it sends a request:

```rust
let tx = client.start_transaction()?;
tx.lock("//tmp/runs/latest", LockMode::Exclusive)?;   // or wait: lock_waiting
```

**The answer to a waitable lock is `pending`: the transaction does not hold
the lock.** `lock_waiting` returns when the cluster reports `acquired`.
`lock_waiting` has a deadline, because a waitable request can stay in the
queue with no time limit ([`examples/cypress.rs`](examples/cypress.rs)).

## One static binary, two roles

When the current executable is a static Linux x86-64 binary,
`upload_current_exe` uploads it. Thus, one program starts the operation and is
also the job of the operation:

```rust
fn main() {
    ytsaurus_job::run_if_inside_job(mapper);   // never returns inside a job
    launch().unwrap();                         // only your machine gets here
}
```

For each other executable, `upload_current_exe` returns
`ClientError::NotAWorker` before the upload. A launcher from `cargo run` is
Mach-O on macOS, and on Linux it is usually dynamically linked. For such a
launcher, build the worker with `scripts/build-worker.sh`. Then upload the
worker with `upload_worker`. The example is
[`crates/ytsaurus-job/examples/selfrun.rs`](../../crates/ytsaurus-job/examples/selfrun.rs).

## Seeing what it did

A `traceparent` header puts the span of the proxy for a request into the trace
of the caller. No dependency is necessary for this:

```rust
// A service passing on the trace it was called in.
let client = Client::from_env()?
    .with_trace_context(&TraceContext::parse(incoming_traceparent)?);
```

`TraceContext::new()` starts a trace. `yt_trace_id()` gives the ID of the
trace in the form that the proxy log, the `X-YT-Trace-Id` header and the UI
use: `8e9bcc43-5c2be9b4-56f18c4e-117ea314`. `parse` refuses a header with an
incorrect format. The proxy discards such a header and gives no message.
`with_tracestate()` sends a `tracestate` for the backend of the caller, and
the proxy ignores it.

The `tracing` feature adds a span for each attempt (command, attempt, elapsed
time), and the retry message becomes a `WARN` event. The client reports
retries with the feature and without the feature. In a job, the client does
not report retries, because stderr there is the diagnostic buffer of the
cluster, which has a limit. `RetryPolicy::loud()` enables the report in a job.
When no subscriber is installed, the client continues to print the line on
stderr, because a different crate in the graph can enable the feature.

## When an operation fails

`wait_for_operation` puts the stderr of the failed jobs into the error:

```text
operation 1ba94195-… finished as failed: Failed jobs limit exceeded: Process terminated by signal 6
  job 24c164af-… on localhost:24403: User job failed: Process terminated by signal 6
  stderr:
    thread 'main' panicked at crates/ytsaurus-job/examples/boom.rs:37:17:
    boom: this job fails on purpose (row 1, 23 bytes)
```

This report uses one `list_jobs` call and a small number of `get_job_stderr`
calls, and only for a failed operation. The YTsaurus documentation tells users
not to use `list_jobs` without the approval of an administrator.
`Client::with_job_diagnostics(false)` disables the report. If the client
cannot get the report, the caller continues to get the initial error of the
operation ([`examples/diagnose.rs`](examples/diagnose.rs)).

## Adding rows instead of replacing them

`<append=%true>` is an attribute on the path, which is a YSON value:

```rust
client.write_table_rows(TablePath::new("//tmp/log").append(), entries)?;
```

Without this attribute, each write replaces the table. For a write with
`append`, there must be a table at the path. A sorted table stays sorted: the
cluster refuses a key that is smaller than the last key, with
`Sort order violation: [0#9] > [0#1]`.

A write with `append` gets a shared lock. Thus, the cluster writes the rows of
all concurrent writes with `append`.
**A write of no rows with `append` changes nothing. A write of no rows without
`append` truncates the table.** A program that writes a table again for each
of twelve pieces sends 6.5× the rows, and
[`examples/append.rs`](examples/append.rs) measures this.

## Reading part of a table

`columns` and `ranges` are also attributes on the path. Thus, the cluster
sends only the selection:

```rust
let head = client.read_table_rows::<Visit>(
    TablePath::new("//tmp/log").columns(["host", "status"]).range(0..100),
)?;
```

Row ranges are Rust ranges (`0..100`, `100..`, `..`). A range includes its
lower limit and does not include its upper limit, as `row_index` limits do.
Key ranges have the same form:
`RowRange::keys(Key::from("a")..Key::from("b"))`. `RowRange::exact_key` is the
`exact` selector. [`examples/rich_path.rs`](examples/rich_path.rs) does a
check of these statements. The answers of the cluster are in the
[protocol reference](../../docs/protocol-reference.md#selecting-columns-and-rows-on-a-path):

- **The client refuses a write to a path that has a selection**, with
  `ClientError::Config`. For such a write, the cluster replaces the full table
  and answers 200. This applies to
  `write_table_rows("//tmp/t[#0:#2]", rows)` and also to a typed `ranges`
  attribute.
- **On a key prefix, `<=` includes a full group and `>` removes a full
  group.** The difference between `keys(a..b)` and `keys(a..=b)` is all the
  rows of `b`. The cause is that `key_bound` compares only a part of the key
  of the row, and that part has the length of the bound.
- An unknown column is not an error. The key is not in the row. Thus, a read
  into a struct gives an error, and a read into a map gives no error.
- A path string that has a selection (`//tmp/t[#0:#2]`, `//tmp/t{a}`) can get
  a selection of the other type.
  `TablePath::new("//tmp/t[#0:#2]").columns(["n"])` reads two rows of one
  column, and `read_skiff_table("//tmp/t[#0:#2]", fmt)` gets its columns from
  the format. The client refuses two selections of the same type, because the
  cluster discards the selection of the string and answers 200. Thus, the
  client refuses a Skiff read of `//tmp/t{a}`. The client also refuses a
  string that starts with `<…>`, which the client does not parse.

## Stopping an operation

```rust
client.abort_operation(&id, Some("the input turned out to be yesterday's"))?;
```

`operation_result_error` reads the cause that the call gave. When the call
returns, after approximately 350 ms, the operation is in the `aborted` state.
**`abort_operation` is not idempotent**, and `Transaction::abort` is
idempotent: to a second `abort_operation`, the scheduler answers
`No such operation`. The client sends the command one time and does not try
again, because the mutation cache does not apply to scheduler commands.

## Pausing one, repricing it, and picking it up again

```rust
let op = client.attach_operation(id);   // an id from anywhere: a file, a log, another process

op.suspend(false)?;                     // stop scheduling; let running jobs finish
op.resume()?;
op.update_parameters(&OperationParameters::new().with_pool("interactive").with_weight(2.0))?;
op.complete()?;                         // finish early and keep the output
```

`attach_operation` is the equivalent of `AttachOperation` in C++ and of
`Track(id)` in Go. It sends no request. Thus, the caller must save the ID.
When the program drops the handle, nothing occurs. Each method of the handle
is also a method of `Client`.

**Suspension is not a state**: a suspended operation reports `running`.
`operation_suspended` and `operation_status` read the flag, and
`wait_for_operation` reports `running, suspended`. The suspend command is
idempotent, and the client tries it again after an error. A resume command
for an operation that is not suspended gives an error (code 201). The complete
command is not idempotent. It stops the operation with the state `completed`
and publishes the output of the operation.

The client refuses an update that changes nothing, because the cluster accepts
such an update and does nothing. Without `merge_by`, a sorted merge gets its
key from the sort columns of the inputs.

`get_operation_by_alias("*nightly-load", &["state"])` finds an operation by an
alias from its specification. `list_operations` accepts an `OperationFilter`
([`examples/lifecycle.rs`](examples/lifecycle.rs)).

## Tables bigger than memory

The two streaming methods hold a buffer, not the table:

```rust
let mut reader = JobReader::binary(client.read_table_streaming("//tmp/big")?);
while let Some(event) = reader.next_event()? { /* … */ }

client.write_table_streaming("//tmp/big", File::open("rows.yson")?)?;
```

The stream is the same as the stream that a job reads on fd 0. Thus, one
decoder is sufficient for the two. On a local cluster,
[`examples/streaming.rs`](examples/streaming.rs) read a 67.7 MiB table as a
stream with 1.0 MiB of peak RSS. A read of that table into memory used
70.9 MiB ([results](../../tests/cluster-e2e/README.md)).

A stream has no check that it is complete. As an alternative, the decoder
returns an error for a record that is not complete. The client does not try a
streaming write again, because it cannot read the same reader a second time.

## Upload the worker once

The key of the file cache is the MD5 of the file. Thus, the client does not
send again a worker that did not change:

```rust
let worker = client.upload_worker_cached("target/…/my_job")?;   // uploaded, or found

let spec = MapSpec::new("./my_job", ["//tmp/in"], ["//tmp/out"])
    .with_local_file_named(&worker.path, &worker.name);
```

The name of the cached node is the hash. Thus, the caller must give
`worker.name` to the specification. The default cache is the path of the
Python wrapper, which all users of the installation share.
`Client::with_file_cache` changes the path.

If the cluster answers the upload with `Access denied`, the client puts the worker in `//tmp`. A warning (a
`WARN` event with `tracing`) then names `with_file_cache`, because each run of
the launcher sends the binary again in this condition. Each other error stays
an error.

**Before you delete a node, read `worker.cached`, not `worker.uploaded`.**
`uploaded` is true on the two paths. If you delete a node because `uploaded`
is true, you remove the shared cache entry for all users. When `cached` is
false, the node belongs only to this run of the launcher, and nothing else
removes it.

## Retries

By default, a light command gets five attempts. The delay starts at one
second and becomes two times longer after each attempt, to a maximum of ten
seconds. `Client::with_retries(RetryPolicy::none())` disables the retries. A
command that changes data has a `mutation_id`, and the cluster uses the
`mutation_id` to remove duplicates.

A request that the client sends again must have the `retry` flag. The cluster
refuses a known ID without the `retry` flag, with
`Duplicate request is not marked as "retry"`. Thus, a process that starts
again sends a saved ID with `MutationId::as_retry()` through
`Client::start_operation_with`. The cluster keeps IDs for five to ten minutes.

**The client does not try heavy commands again**: the documentation says that
this is not possible. [A transaction](#all-at-once-or-not-at-all) makes an
upload atomic.

## Where a heavy command goes

The commands for table, file and row data are heavy commands (`write_table`,
`read_table`, `write_file`, `read_file`, `upload_worker`, their streaming
forms, and the four `*_rows_dynamic` methods). A large installation has
different proxies for heavy commands.

The first heavy command asks `/hosts`, and the answer becomes the pool of
heavy proxies. Each heavy command selects a member of the pool at random, as
the two official SDKs do. The client refreshes the pool only when a heavy
command finds that the age of the pool is more than
`Client::with_host_list_refresh_interval` (one minute by default). If a
refresh gives an error, the client keeps the pool that it has. Light commands
use the configured address.

When a host causes an error, the client removes the host from the pool until a
refresh names the host again. Only when the pool is empty, the client uses the
configured address for heavy commands, for ten seconds
(`Client::with_hosts_retry_after`). The configured address is usually a
control proxy.

When a cluster names no heavy proxy, the client sends heavy commands to the
configured address and asks again after one refresh interval. The client does
not ask a cluster at `localhost`, because a port mapping gives no access to a
published address. `Client::with_proxy_discovery` overrides these two rules,
and [`Client::heavy_proxy`] shows the selection. The lookup gets one attempt
and 800 ms, not the five attempts and two minutes of the client.
`Client::with_hosts_timeout` changes this limit.

**A discovered host must be in the domain of the configured address.** A
client for `https://cluster.example.net` uses `n0132-sas.example.net` and does
not use `n0132-sas.somewhere-else.net`. With a short `YT_PROXY=hume`, the
client looks for `hume` as a label, thus the client uses
`n0008-sas.hume.yt.example.net`. The scheme and the port come from the
configured address. The client refuses a name with `://`, `/`, `@` or
whitespace. The client reports one time, with the cause, an answer that it
refuses.

This rule prevents the effects of a mistake in an address. It does not prevent
the theft of a token. A person who controls the answer of `/hosts` can also read the token.
Without a public-suffix list, `yt-1234.us-east-1.elb.amazonaws.com` is in the
same domain as each load balancer in its region.

| | Hosts that the client accepts | From the environment |
| --- | --- | --- |
| default | the domain rule in this section | |
| `Client::with_heavy_proxies_under([…])` | that domain and the domains that you name, for heavy proxies in a zone of their own | `YT_HEAVY_PROXY_DOMAINS` |
| `Client::with_heavy_proxies_in([…])` | only these names. This is the only boundary, and you can set it only in Rust | |
| `Client::with_heavy_proxies_anywhere(true)` | each host that `/hosts` names, as the official Go SDK does | `YT_HEAVY_PROXIES_ANYWHERE=1` |

One of these options is necessary when you get
`cluster error 1: Control proxy may not serve heavy requests with input data`
and `heavy_proxy()` names a proxy that the client refused. The error names all three options. A domain name stays correct after
a proxy rotation, and a list of seventy-nine names does not. The statuses and
the load balancer case are in the
[protocol reference](../../docs/protocol-reference.md#where-a-heavy-command-goes).
The C++ and Go clients are in
[docs/sdk-comparison.md](../../docs/sdk-comparison.md).

## Limits

**The client does not read trailers**: `ureq` 3.3 gives no access to the
`X-YT-Error` trailer, which reports an error in the middle of a stream.
`read_table` makes sure that the response is a complete YSON list fragment.
This check finds a truncated response, but it does not find an error after
which the output is correctly formed. `read_file` compares the number of bytes
with the `@uncompressed_data_size` of the node, with one light `get` after the
read. `read_file_streaming` cannot do this. Thus, compare its `bytes_read()`
with that attribute in your code.

**A buffered response has a limit of 512 MiB of decoded bytes** (`read_table`,
`write_table`, their `_with_format` and `_skiff_table` forms, `read_file`).
A larger response gives `ClientError::ResponseTooLarge`, which names the
streaming method. The limit is not a memory limit for the process. The buffer
becomes two times larger each time that it grows, thus the peak resident
memory can be approximately 1.5× the limit.

The same limit applies to each non-2xx body and to the `/hosts` lookup. The
client cuts a non-2xx body of a streaming read or of `/hosts` at the limit and
adds a note to the error. A `/hosts` answer that is larger than the limit
gives `ResponseTooLarge`. The measurements are in the
[protocol reference](../../docs/protocol-reference.md#response-size-limits).

## A command this crate does not model

The table in [What it covers](#what-it-covers) has approximately a quarter of
API v4. You can send the other commands without a fork of the crate:

```rust
use ytsaurus_client::{Client, Method, yson_build};

let client = Client::from_env()?;

// Not modelled here, and needs no parameters: what this cluster's build can do.
let body = client.raw_command(
    Method::Get,
    "get_supported_features",
    &yson_build::empty_map(),
    None,
)?;
```

`raw_command_streaming` gives the answer as a stream (`read_blob_table`), and
`raw_command_upload` sends the request as a stream. For a raw command, the
client continues to supply the token, the timeout, TLS, the header encoding,
the `X-YT-Error` check and the transaction. The client sends a raw command one
time, with each retry policy. `raw_command_with` accepts a `Repeatable`. The
client refuses a command name with `/` or `?`, because the name goes into
`/api/v4/{command}`.

The documentation of `Method` gives the verb rule of the proxy.
`cargo run -p ytsaurus-client --example raw` uses all four entry points.

## Why not JSON

[`ytsaurus-yson`](../ytsaurus-yson/) of this project encodes the parameters
and the specifications. As a result, the dependency list is shorter, and each
request is a test of the codec on a cluster.

## License

The license is Apache-2.0 (refer to [LICENSE](LICENSE) and
[NOTICE](../../NOTICE)).

[`MapSpec`]: https://docs.rs/ytsaurus-client/latest/ytsaurus_client/struct.MapSpec.html
[`MapReduceSpec`]: https://docs.rs/ytsaurus-client/latest/ytsaurus_client/struct.MapReduceSpec.html
[`ReduceSpec`]: https://docs.rs/ytsaurus-client/latest/ytsaurus_client/struct.ReduceSpec.html
[`SortSpec`]: https://docs.rs/ytsaurus-client/latest/ytsaurus_client/struct.SortSpec.html
[`VanillaSpec`]: https://docs.rs/ytsaurus-client/latest/ytsaurus_client/struct.VanillaSpec.html
[`MergeSpec`]: https://docs.rs/ytsaurus-client/latest/ytsaurus_client/struct.MergeSpec.html
[`EraseSpec`]: https://docs.rs/ytsaurus-client/latest/ytsaurus_client/struct.EraseSpec.html
[`RemoteCopySpec`]: https://docs.rs/ytsaurus-client/latest/ytsaurus_client/struct.RemoteCopySpec.html
[`Client::heavy_proxy`]: https://docs.rs/ytsaurus-client/latest/ytsaurus_client/struct.Client.html#method.heavy_proxy
