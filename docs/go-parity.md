# Parity with the Go SDK's examples

YTsaurus has no official Rust SDK, but it has an official
[Go SDK](https://pkg.go.dev/go.ytsaurus.tech/yt/go). The `yt/go/examples`
directory of the Go SDK has twelve programs. Together, these programs show
what an SDK for this cluster must do. This document gives the equivalent of
each program in this workspace. It tells which programs have an equivalent,
which programs deliberately have none, and what the project added as a result.

## The map

| Go example | Here | What it is about |
| --- | --- | --- |
| `compute-email-example` | [`crates/ytsaurus-job/examples/selfrun.rs`](../crates/ytsaurus-job/examples/selfrun.rs) | one binary that is launcher and job |
| `count-names-example` | [`sort_reduce.rs`](../crates/ytsaurus-client/examples/sort_reduce.rs) | sort a table, then do a reduce operation on its key groups |
| `cypress-example` | [`cluster_info.rs`](../crates/ytsaurus-client/examples/cluster_info.rs) | connect, and read a node into a Rust type |
| `schema` | [`schema.rs`](../crates/ytsaurus-client/examples/schema.rs) | infer a schema from a struct, make, read back, alter |
| `table-usage` | [`table_usage.rs`](../crates/ytsaurus-client/examples/table_usage.rs) | typed rows in, typed rows out |
| `vanilla-example` | [`vanilla.rs`](../crates/ytsaurus-client/examples/vanilla.rs) | jobs with no input table, and how to read their stderr |
| `admin` | none | cluster maintenance requests |
| `discovery-client` | none | discovery service, through the bus protocol |
| `dynamic-table` | none | dynamic tables |
| `ordered-dynamic-table` | none | dynamic tables, without keys |
| `query-tracker` | none | Query Tracker, through a dynamic table |
| `tracing` | none | OpenTelemetry spans around client calls |

Six examples have an equivalent. Each of the other six is a decision, and the
decisions are in [What is deliberately absent](#what-is-deliberately-absent).

`schema.rs` does more than its Go equivalent. It makes all 26 column types
that the crate can name. It also makes sure that the cluster refuses what the
cluster must refuse. The Go example has twenty lines and discards each error.
`cypress.rs`, which shows `list`/`copy`/`move`/`link`/`lock`, has no Go
equivalent.

## What the Go examples asked for

Three of the twelve examples used a function that this client did not have.
The three functions are built.

Typed table rows (`table-usage`). Go writes structs to a table
(`writer.Write(v)`) and reads structs back (`reader.Scan(&c)`). This client
had only `write_table(&[u8])` and `read_table() -> Vec<u8>`. As a result,
eleven of the twelve examples of this repository had their own copy of the
same YSON encode loop. Thus the loop is in the library:

```rust
client.write_table_rows("//tmp/contacts", contacts.iter())?;
let back: Vec<Contact> = client.read_table_rows("//tmp/contacts")?;
```

`write_table_rows` has an iterator as its argument because the encoder is in
the request body. The encoder serializes one buffer of rows at a time as the
connection asks for bytes. Thus a million rows use one buffer.

Nine examples removed their encode loop. Three examples keep a loop.
`schema.rs` must have a row that the derive cannot make (a row with no value for a
`required` column), to show that the cluster refuses the row. `streaming.rs` and
`profile.rs` make raw bytes because they measure the byte stream.

Typed nodes (`cypress-example`). Go reads `//@` into a struct that has the
three attributes that the example uses. `Client::get` returns a `YsonValue`,
and `Client::get_as::<T>` returns the struct.

Job stderr of a completed operation (`vanilla-example`). Go lists the jobs of
an operation after the operation is completed, and prints what each job wrote.
This client had `list_jobs` and `get_job_stderr`, but only the error report in
`wait_for_operation` called them. The examples call the two methods. A cluster
showed these facts:

- The cluster keeps the stderr of completed jobs, and no specification option
  is necessary. The cluster returned the stderr of a completed job with no
  change.
- `list_jobs` gives an empty list after the controller agent discards the
  jobs of an operation that finished. A cluster with no job archive (a local
  cluster) has no other record
  ([Jobs, listed and read](protocol-reference.md#jobs-listed-and-read)). It is
  necessary to get the stderr immediately after `wait_for_operation`, as the
  two examples do.

## What is deliberately absent

The decisions are in [AGENTS.md](../AGENTS.md).

Dynamic tables (`dynamic-table`, `ordered-dynamic-table`, and the data path of
`query-tracker`). `ytsaurus_api::TableClient` implements lookup, select,
insert and delete, and they are pre-release. `TableClient` operates through
HTTP (`create_client`) and through the RPC proxy (`create_rpc_client`,
`ytsaurus-rpc`). [rpc-compatibility.md](rpc-compatibility.md) is the contract,
and `both_transports.rs` runs the same code through the two transports. This
client does not model `mount_table`, but `mount_table` is available through
`Client::raw_command`, without types. The two Go examples have no Rust
equivalent.

The table compares the options of the `TabletClient` calls of Go
(`yt/go/yt/interface.go` at `b335ac71193e69d9e943a4d8d7dc971121331e8c`) with
the options of `ytsaurus_api`:

| Go | Here |
| --- | --- |
| `LookupRowsOptions.Columns`, `Timestamp` | `LookupOptions::columns`, `timestamp`. The client always keeps missing rows |
| `SelectRowsOptions.OutputRowLimit`, `FailOnIncompleteResult`, `Timestamp` | `SelectOptions::output_row_limit`, `fail_on_incomplete_result`, `timestamp`. `InputRowLimit` is not modeled |
| `InsertRowsOptions.Update`, `Atomicity` | `InsertOptions::update`, `atomicity` |
| `InsertRowsOptions.Aggregate`, `RequireSyncReplica` | not modeled |
| `DeleteRowsOptions.RequireSyncReplica` | not modeled. `DeleteOptions::atomicity` has no Go equivalent |
| `StartTabletTxOptions.Atomicity`, `Timeout` | `StartTransactionOptions::atomicity`, `timeout` |

The discovery service (`discovery-client`). The service uses the bus protocol
with protobuf bodies, not HTTP. `ytsaurus-rpc` uses that protocol and wraps
`DiscoverProxies`. The standalone discovery-client surface is a different
service from the service of the proxy, and this workspace does not have it.

Tracing (`tracing`). Built. `TraceContext` and `Client::with_trace_context`
send the same `traceparent` that the `ytotel.TraceFn` of the Go example makes,
with no dependency. They also send the `tracestate` that the standard puts
together with `traceparent`, which the Go example does not send. The `tracing`
feature makes a span each time that this client tries a request. The feature
is off by default, and the musl worker builds do not have it.

There is no cluster example for tracing. Such an example must read a span from
the trace store of the cluster. This client cannot read that store, and the
local Docker cluster has no collector for it. The check is a wire test,
`tests/request_shape.rs`, which reads the bytes from a socket and does a check
of the header. The test also does a check of the header on the `/hosts`
lookup, which builds its own request. The user selects the exporter for the
spans of this process.

Cluster maintenance (`admin`). A non-goal, and AGENTS.md lists it. It is the
only part of the set in which an error on a shared cluster can cause damage.

Query Tracker (`query-tracker`). A non-goal, and AGENTS.md lists it. The data
path of the Go example is a dynamic table. Query Tracker itself uses plain
HTTP API v4, and it is available through `Client::raw_command`, without types
(`yql_smoke.rs`, refer to
[sdk-comparison.md](sdk-comparison.md#query-tracker-through-raw_command)).

## What the Go examples showed missing

A check of the twelve programs against the API found these items. Not one of
them prevented an example.

1. Abort: built. `Client::abort_operation(id, reason)` stops an operation and
   puts the `reason` in the error document of the operation.
   `Client::operation_result_error` reads the `reason` from that document.
   Suspend, resume, `complete_operation` and `list_operations` are also built
   ([sdk-comparison.md](sdk-comparison.md#operations-and-the-job-model)).
2. Append: built. `TablePath::new(p).append()` has the `<append=%true>`
   attribute. The three write methods accept `impl Into<TablePath>`, so a
   `&str` continues to operate. The `ypath.Rich` of Go also has `Columns` and
   `Ranges`. This client models them as `TablePath::columns` / `::range`, and
   the read methods accept `impl Into<TablePath>`. The client refuses a
   *write* with a read selection locally, because the cluster ignores the
   selection and replaces the table with a 200. `examples/rich_path.rs` does a
   check of all of this on a cluster. The check includes a fact that no wire
   test can show: `key` and `key_bound` compare a short key by opposite rules.
   Thus the difference between `keys(a..b)` and `keys(a..=b)` is a full prefix
   group, not one row.
3. Escape hatch: built. `Client::raw_command(method, command, params,
   payload)` sends a command that this crate does not model.
   `raw_command_streaming` and `raw_command_upload` are for the two heavy
   shapes. `Method` and `Repeatable` are public, so a caller can classify an
   unknown command. `raw_command` extends the raw specification of
   `Client::start_operation` to all commands. It keeps the token, the
   timeout, TLS, the `X-YT-Error` check and the transaction of the client. The
   only parts that it does not model are the parameters and the answer. The example is
   `cargo run -p ytsaurus-client --example raw`.
4. Web UI links: not built. Three Go examples print
   `yt.WebUIOperationURL(...)`. The URL is
   `https://<host>/<cluster>/operations/<id>`, and the client cannot get the
   cluster name from a proxy address. Thus the client must ask the caller for
   the name, or print a link that is possibly incorrect.

The work on the first three items found three facts that the Go examples do
not give:

- Abort is not idempotent. For an operation that the scheduler finished, the
  answer to an abort is `No such operation`. `abort_transaction` accepts the
  equivalent call.
- The cluster does a check of an append to a sorted table. It refuses a key
  that is out of sequence with `Sort order violation`.
- `whoami` is not an API v4 command. The Go SDK sends it as an authentication
  call to a different endpoint, so `raw_command` cannot send it. The examples
  use `get_supported_features` as an alternative.

## Running the Rust side

Each example does a check of itself, and its exit code is not zero when a
check finds an error:

```sh
export YT_PROXY=http://localhost:8000
tests/cluster-e2e/run_local_cluster.sh
scripts/build-worker.sh

cargo run -p ytsaurus-client --example cluster_info
cargo run -p ytsaurus-client --example raw
cargo run -p ytsaurus-client --example table_usage
cargo run -p ytsaurus-client --example schema
cargo run -p ytsaurus-client --example sort_reduce
cargo run -p ytsaurus-client --example vanilla
# `cargo run` is the host launcher; upload the static worker built above.
YT_WORKER_BINARY=target/x86_64-unknown-linux-musl/release-worker/selfrun \
    cargo run -p ytsaurus-job --example selfrun
```

[`tests/cluster-e2e/README.md`](../tests/cluster-e2e/README.md) has the
results of each run that the project made.

## Interop below the examples

[`crates/ytsaurus-yson/tests/interop_tests.rs`](../crates/ytsaurus-yson/tests/interop_tests.rs)
runs with fixtures that `go.ytsaurus.tech/yt/go/yson` wrote, in the two
directions and the two formats. The parity of the examples shows that the two
SDKs can do the same things. Those fixtures show that the two SDKs agree on
the bytes.
