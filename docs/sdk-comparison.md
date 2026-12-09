# The three clients: C++, Go, and this one

YTsaurus has two official clients. The first is the C++ MapReduce wrapper
(`yt/cpp/mapreduce`). It is the client that programmers usually wrote jobs
with. The second is the Go SDK (`yt/go`), which is newer. It is the only
client that has a published reference interface.

The mark *native* shows a function that only the native C++ client has. The
native C++ client is `yt/yt/client/api`, the RPC client that the cluster uses
internally.

This document compares the two official clients with `ytsaurus-client`. For
dynamic tables, it also compares them with `ytsaurus-api` and `ytsaurus-rpc`.
The result tells what "production-ready" means for this project.

[`go-parity.md`](go-parity.md) is about the twelve *examples* of the Go SDK.
This document is about the API surface behind those examples. Each statement
in this document comes from the source code or from a cited cluster result.
A statement says so when a check of it was not possible.

## How C++ and Go differ

The two official clients can do almost the same things, but a programmer
writes a job very differently in each. Each of the two has nine operation
types, dynamic tables, tablet transactions and administration.

- Row formats: C++ has five families (`TNode`, protobuf, YaMR, Skiff, and raw
  for each `TFormat`). Go has YSON and Skiff. In C++, a program gets a schema
  from a type only through protobuf (`CreateTableSchema<T>()` reads the
  descriptor). Go uses reflection on the `yson` struct tags at run time.
- Job code: the two clients serialize the job object. C++ uses
  `Y_SAVELOAD_JOB`. Go registers the struct with `gob` and encrypts the struct
  into the `SecureVault` of the operation. As a result, a job gets its state
  from the launcher. The Rust client sends a plain executable with argv and
  environment. This is its largest difference from the two official clients.
- The operation: C++ returns an `IOperationPtr` that has the lifecycle
  (`Watch`, `GetBriefState`, `GetFailedJobInfo`, `Suspend`, `UpdateParameters`,
  `GetWebInterfaceUrl`). The `mapreduce.Operation` of Go has only `ID()` and
  `Wait()`. The other methods are on `yt.Client`.

C++ has `TrimRows`, `GetTabletInfos`, `ExplainQuery`, blob-table readers and a
multi-threaded parallel reader (`library/parallel_io`). Go does not have them.
Not one of the two official clients is a superset of the other.

## Transport and configuration

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Protocol | HTTP and RPC | HTTP and RPC | HTTP API v4. The RPC proxy for dynamic-table rows only (`create_rpc_client`, `rpc` feature, pre-release) |
| Token lookup | `Token`, `TokenPath`, `~/.yt/token` | `YT_TOKEN`. A file only with `ReadTokenFromFile` | `YT_TOKEN`, `YT_TOKEN_PATH`, `~/.yt/token` |
| Other credentials | TVM, service tickets, impersonation | 5 implementations, and the caller can change the implementation for each call | OAuth only |
| TLS | `UseTLS` | `UseTLS` + caller CA bundle | `tls` feature: Mozilla roots, `YT_CA_BUNDLE`, or the OS store with `platform-verifier` |
| Heavy-proxy routing | automatic (`THostManager`) | automatic, and a 5-minute ban on a proxy that does not operate correctly | automatic, random for each command, with a refresh each minute and a domain limit (refer to [Heavy proxies and in-job use](#heavy-proxies-and-in-job-use)) |
| Compression | configurable, off by default | zstd in the two directions | gzip, inbound only |
| Timeouts | connect and socket separately | 5 min light, none for heavy | one, 120 s by default, `Client::with_timeout` |
| Response size limit | none. The client does not read a non-2xx body, and it reads `/hosts` fully | none. The client reads `/hosts` and a non-2xx body fully | 512 MiB of decoded data for each response that the client keeps in memory, 2xx or not. The limit includes `/hosts` and the non-2xx body of a streaming read (refer to [response size limits](protocol-reference.md#response-size-limits)) |
| More than one command in a batch | `CreateBatchRequest` → futures | `NewBatchRequest` → `BatchResponse[T]` | `BatchRequest` → `Vec<Result<…>>`. No retry for each part (C++ puts a retriable part in the queue again). A split batch that stops reports the prefix that got answers (C++ throws and does not keep the prefix) |
| Retries | three policies by request class | interceptor chain | one policy × `Repeatable` |
| Client logging | global `ILogger` | `Config.Logger`, structured | optional `tracing` feature, off by default |
| Distributed tracing | `EnableClientTracing` | `TraceFn` + Jaeger and OTel adapters | `TraceContext` → `traceparent`, no dependency |

The three clients send the same W3C `traceparent`, and the cluster records the
span. The `ytjaeger` and `ytotel` adapters of Go read the trace context from an
ambient `context.Context`. Rust has no ambient context, so the caller gives
the trace context to the client. An OpenTelemetry application formats its
current span as a `traceparent`.

The two official clients have no limit on the size of a response. Thus the
limit of this client, which includes `/hosts` and a non-2xx body, is a
deliberate difference from the two. The statements that follow come from the
source at `ytsaurus/ytsaurus@b335ac7`. Go reads `/hosts` with
[`io.ReadAll`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/go/yt/internal/httpclient/client.go#L127)
and reads a non-2xx body with the same function in
[`unexpectedStatusCode`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/go/yt/internal/httpclient/client.go#L311).
C++ makes the error for each status code that is not 200 or 202 in the
[`THttpResponse` constructor](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/cpp/mapreduce/http/http.cpp#L793)
and examines the error before each read. `/hosts` goes through
[`GetResponse`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/cpp/mapreduce/http/http.cpp#L1116),
which is a `ReadAll`, in
[`host_manager.cpp`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/cpp/mapreduce/http/host_manager.cpp#L128).

### Heavy proxies and in-job use

The two official clients select a heavy proxy at random for each command
(`THostManager` with `RandomNumber`, `ProxySet.PickRandom` in Go). C++
refreshes `/hosts` lazily. Go refreshes `/hosts` in the background and puts a
five-minute ban on a proxy that does not operate correctly.

This client also selects at random. It uses the ID source of the crate
(*unique, not unpredictable*), so no new dependency is necessary. The
observations and the causes for the items in the list are in
[protocol-reference.md](protocol-reference.md#where-a-heavy-command-goes).
Each item gives one difference and the setting that changes it:

- The refresh is lazy, as in C++, and has no background thread, which is
  different from Go. The refresh occurs on the first heavy command that comes
  one refresh interval or more after the client last got the list (one minute
  by default). A refresh can give an error, an empty list, or a list that the
  client fully refuses. Then the client keeps its pool and waits for one more
  interval: `Client::with_host_list_refresh_interval`.
- The client removes a host from the pool when the host is the cause of an
  error, which includes a rejected certificate. The host comes back at the
  first correct refresh that has the host in its list. Thus the host is out
  for a maximum of one interval and the wait for the subsequent heavy command.
  This maximum applies while the cluster continues to list the host and the
  refreshes are correct. Go puts a ban of five minutes on a host. A host that
  stays defective causes an error in one command for each interval:
  `Client::with_host_list_refresh_interval`.
- When the pool is empty, the client uses the configured address for ten
  seconds before it asks `/hosts` again: `Client::with_hosts_retry_after`.
- The client uses a discovered name only if the name is in the domain of the
  configured address. It uses the scheme and port of that address. The
  two official clients do not filter the names:
  `Client::with_heavy_proxies_anywhere(true)` (no filter),
  `Client::with_heavy_proxies_under([…])` (add domains),
  `Client::with_heavy_proxies_in([…])` (only the names in the list).

In a job:

- Requests are permitted. Go refuses requests unless the caller sets
  `AllowRequestsFromJob`. This prevents requests from a hundred thousand jobs
  to the master at the same time. The pattern of one binary that is launcher
  and worker must send requests. There is no setting.
- The retry logging stops itself (`YT_JOB_ID`). There is no setting.

This client logs less than the official clients: one span each time that it
tries a request, and one event for each retry. The official clients log
request bodies, proxy selections and connection lifecycles.

## Cypress and paths

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Core verbs | 11 | 11 | 9 |
| `SetNode` on all nodes | yes | yes | attributes only (`set_attribute`) |
| `MultisetAttributes` | yes | yes | no |
| `CreateObject` (accounts, users) | yes | yes | no |
| Path: `append` | yes | yes | yes: `TablePath::new(p).append()` |
| Path: columns, ranges, key bounds | `TRichYPath` | `ypath.Rich` | yes: `TablePath::columns` / `::range`, `RowRange`, `Key`. The client refuses a *write* with a read selection locally, because the cluster ignores the selection in a write and gives no error |
| Dynamic value | `TNode` | `yson.RawValue` | `YsonValue` |
| Read a node into a native type | protobuf/`TNode` | `GetNode(&out)` | `get_as::<T>()` |

## Tables, formats and schemas

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Row formats | 5: TNode, protobuf, Skiff, YaMR, raw | 2: YSON, Skiff | binary YSON by default. Text YSON and dynamic Skiff (pre-release) through `DataFormat` |
| Schema from a native type | protobuf descriptors | reflection at run time | `#[derive(TableRow)]`, at compile time |
| Validation of the schema before the request | no | no | `TableSchema::validate()` |
| Full table as typed rows in one call | no, a loop on a reader | no, a loop on a reader | `read_table_rows` / `write_table_rows` |
| Streaming row cursor | `TTableReader<T>` | `TableReader.Next/Scan` | `read_table_streaming`, read with the reader of `ytsaurus-job` |
| Read a file back | `CreateFileReader` | `ReadFile` | `read_file`, and `read_file_streaming` for a file that does not fit |
| Partitioned reads | `GetTablePartitions` | `PartitionTables` | no |
| Parallel reader | `library/parallel_io` | no | no |
| Blob tables | `CreateBlobTableReader` | no | no |
| Retries in a table write | yes, resumable upload | yes, own transaction and 512 MB batches | no: the client sends one time |
| Table made from the first row | `InferSchema` option | the default | no: `create_table` first |

Binary YSON stays the default format (refer to
[`benchmarking.md`](benchmarking.md#the-verdict)). This project does not
implement protobuf rows.

When the client reads an entity with attributes, `<a=1>#`, into an
`Option<T>`, the result is `None` for each `T`. C++ reads the entity into
`std::optional<T>` with the same result
([tree](https://github.com/ytsaurus/ytsaurus/blob/fc29a9591b9325a0c86035a43ecbb17dfe5ad414/yt/yt/core/ytree/serialize-inl.h#L633-L643),
[pull parser](https://github.com/ytsaurus/ytsaurus/blob/fc29a9591b9325a0c86035a43ecbb17dfe5ad414/yt/yt/core/yson/pull_parser_deserialize-inl.h#L197-L203)).
Go makes a `*T` nil only for a bare `#`. Thus a struct with `,attr` fields
reads `<A=12>#` as a value in which `A` is set
([`decodeReflectPtr`](https://github.com/ytsaurus/ytsaurus/blob/fc29a9591b9325a0c86035a43ecbb17dfe5ad414/yt/go/yson/reflect.go#L329-L344),
[`TestUnmarshalEntity`](https://github.com/ytsaurus/ytsaurus/blob/fc29a9591b9325a0c86035a43ecbb17dfe5ad414/yt/go/yson/unmarshal_test.go#L115-L131)).
This client does the same as C++, and a plain `YsonValue` reads the attributes
of an entity. The client writes and reads a newtype struct as its inner value,
as C++ does for `TStrongTypedef` and Go does for named types.

## Operations and the job model

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Operation types | 9 | 9 | 9, specification builders for 8 |
| What the caller gets | `IOperationPtr`, 12+ methods | small `Operation`: `ID`, `Wait` | a `String` ID, and an `Operation` handle for it |
| Suspend / resume / complete | yes | yes | yes, with measured idempotency for each command |
| Update of parameters during the operation | yes | yes | yes |
| List of operations, lookup by alias | yes | yes | yes |
| Attach again to the operation of a different process | `AttachOperation` | `Track(id)` | `attach_operation(id)` |
| Abort | yes | yes | yes, and the documentation says that it is not idempotent |
| One job by ID, and its input | yes | yes | yes: `get_job`, `get_job_input` |
| How job code gets to the node | `Y_SAVELOAD_JOB` | `gob` + `SecureVault` | argv and environment |
| Binary upload | automatic | automatic, with an md5 cache | manual, with an md5 cache |
| Operation error shows the cause with stderr | yes | only when the message agrees with a string | always, a maximum of 3 jobs |
| Custom job statistics | yes | no | yes |

`OperationType` has a name for each of the nine types. Eight types have
builders, and `MergeSpec`, `EraseSpec` and `RemoteCopySpec` are three of the
builders. `join_reduce` has no builder. The current documentation does not
list `join_reduce` in `start_operation`. It gives the work as a reduce
operation with `join_by` and `enable_key_guarantee=%false`, and
`ReduceSpec::with_raw` builds that specification.

A measurement on a cluster showed which of these commands the client can send
again. The cluster accepts a second suspend, so the client tries suspend
again. The cluster refuses a second resume with code 201. The cluster answers
a second complete or abort with `No such operation`. Thus the client sends
resume, complete and abort one time only.

## Transactions and locks

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Timeout / ping period | 120 s / 5 s | 15 s / 3 s | 30 s / timeout ÷ 3 |
| Handle is also a client | `ITransaction : IClientBase` | `Tx` embeds the interfaces | `Deref<Target = Client>` |
| Attach to a transaction that started in a different place | yes, fully | yes | yes: `attach_transaction`, with pings |
| `Detach`: stop the pings, keep the transaction alive | yes | partial | yes. The drop of an *attached* handle also detaches |
| Find without a command that the transaction is not alive | no | `Tx.Finished()` channel | `is_lost()`, with a poll, or `ping()` |
| Prerequisite transaction IDs | yes | yes | no |
| Wait for a waitable lock | `GetAcquiredFuture()` | no helper | yes, with a mandatory deadline |
| Unlock | yes | yes | no |
| Child-key / attribute locks | yes | yes | no: full node only |
| Dynamic-table rows on the handle | no: `IClient` only | no: `TabletTx` only | through HTTP, the client refuses the request before it sends the request |

`Transaction::detach` stops the keep-alive pings, and the transaction
continues. In a different place, `attach_transaction` makes a handle that
pings from the ID, and it reads the interval from `#<id>/@timeout`.
`ping_transaction`, `commit_transaction` and `abort_transaction` operate with
only the ID.

`Drop` does the same as the C++ destructor. A handle that this process
*started* aborts the transaction, and thus `?` is safe in a transaction. An
*attached* handle detaches. `AttachTx(id, {AutoPingable: false})` of Go is
equivalent to `with_transaction` and the commands that use the ID.

- `attach_transaction` always pings, and it pings one time before it returns.
  The two official clients do not do this. There is no setting
  ([cause](protocol-reference.md#handing-a-transaction-to-another-process)).
- `start_transaction` counts the time to its first ping from the time when
  the client sent the start. It pings before it returns when the start
  continued for one ping interval or more, which can occur when the client
  tries the start again. The two official clients do not do this. C++ pings
  at a random point in its 5 s interval, with a 120 s timeout. Go pings one
  3 s period after `BeginTx`, with a 15 s timeout. This client pings at
  intervals of one third of the timeout. Thus a start that the client tries
  again uses a larger part of the timeout. There is no setting
  ([cause](protocol-reference.md#transactions)).
- Go pushes the event through `Tx.Finished()`. The caller polls
  `Transaction::is_lost`. There is no setting.
- The two official clients do not have lookup, select, insert or delete of
  rows on a master transaction. C++ declares these commands on
  [`IClient`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/cpp/mapreduce/interface/client.h#L280),
  not on `ITransaction`, and the
  [`Tx`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/go/yt/interface.go#L1344)
  of Go has no `TabletClient`. A `Transaction` dereferences to `Client`, so
  the HTTP client refuses these commands at run time. The proxy answers 11000
  to a command of this type
  ([cause](protocol-reference.md#dynamic-tables-over-http)).

## Dynamic tables, administration, the rest

The scope of the dynamic-table rows is small, and they are pre-release
([rpc-compatibility.md](rpc-compatibility.md)). This client does not have the
other items. The non-goals are in [AGENTS.md](../AGENTS.md#non-goals).

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Lookup, select, insert, delete | yes | yes | yes, pre-release: `ytsaurus_api::TableClient` through HTTP (`create_client`) or RPC (`create_rpc_client`) |
| Mount, unmount | yes | yes | no. They are available through `raw_command`, without types |
| Tablet transactions | native | yes, first class | RPC only. Through HTTP, `Error::Unsupported` |
| An `any` column read back | two libraries. `yt/cpp/mapreduce` reads rows through HTTP only, as `TNode` scalars (its RPC client throws "not supported yet via RPC client", `rpc_client/raw_client.cpp:1228-1258`). `yt/yt/client` through RPC returns the stored `EValueType::Any` | `yson.Unmarshal` on the stored bytes (`yt/go/wire/decode.go:275-276`). The C++ and Go citations are at `b335ac71193e69d9e943a4d8d7dc971121331e8c` | one mapping for the two transports, `Value::from_yson`. A stored scalar reads as the scalar. A list or a map reads as binary YSON with sorted keys ([cause](protocol-reference.md#any-columns)) |
| A scalar written to an `any` column | `yt/yt/client` through RPC sends rows as the caller built them (`api/rpc_proxy/transaction_impl.cpp:414-538`). The caller selects `Any` (`MakeUnversionedAnyValue`), and a typed scalar gets 307. The driver wraps the scalar ([how](protocol-reference.md#any-columns)). The driver is behind the HTTP proxy or on an RPC connection (its mount cache asks `GetTableMountInfo`, `api/rpc_proxy/table_mount_cache.cpp:47`) | the Go type decides. A field of type `any`, a map, a struct or a slice that is not `[]byte` goes as `Any`. A `string`, `[]byte` or `int64` field, and each scalar in a map row, goes typed and gets 307 (`yt/go/wire/encode.go:323-325, 339-398`). `GetTableMountInfo` only builds the lock mask of `LockRows` (`yt/go/yt/internal/rpcclient/encoder.go:751-762`). All these citations are at `b335ac71193e69d9e943a4d8d7dc971121331e8c` | as the C++ and Go RPC clients do: typed through RPC. Thus the caller sends a scalar for an `any` column as `Value::Any(value.to_yson()?)`. Through HTTP, the proxy wraps the scalar ([`any` columns](protocol-reference.md#any-columns)) |
| Write options without a transaction | the wrapper sends `update`, `aggregate`, `atomicity`, `durability`, `require_sync_replica` and `lock_type` for `insert_rows`. It sends `atomicity`, `durability` and `require_sync_replica` for `delete_rows`. It sends each option only when the caller sets the option (`yt/cpp/mapreduce/http_client/rpc_parameters_serialization.cpp:701-743`). Through RPC, the wrapper throws "not supported yet via RPC client" | `InsertRowsOptions` has `Atomicity`, `Update`, `Aggregate`, `RequireSyncReplica`. `DeleteRowsOptions` has only `RequireSyncReplica`. The RPC client starts the implicit transaction with no options and does not send `Update` or `Atomicity` (`yt/go/yt/internal/rpcclient/client.go:717, 755`, `encoder.go:1122-1131`) | `InsertOptions` (`update`, `atomicity`) and `DeleteOptions` (`atomicity`) on the two transports. HTTP sends them when the caller sets them. RPC starts its implicit transaction with the atomicity |
| Atomicity of a tablet transaction | `TTransactionStartOptions::Atomicity` | `StartTabletTxOptions.Atomicity` | `StartTransactionOptions::with_atomicity` |
| `select_rows` output limit | `OutputRowLimit`. `FailOnIncompleteResult`, default `true` (`yt/cpp/mapreduce/interface/client_method_options.h:1190-1202`) | `OutputRowLimit`. `FailOnIncompleteResult`, which the client sends only when the caller sets it | `SelectOptions::output_row_limit`. `fail_on_incomplete_result`, which the client sends only when the caller sets it. The client does not return the `incomplete_input` and `incomplete_output` statistics, which report an incomplete result. The effect of each setting is in the [observations](protocol-reference.md#partial-rows-atomicity-and-the-select-limit) |
| Wait for a tablet state | no | `migrate.MountAndWait` | no |
| Queues and consumers | native | yes | non-goal |
| Query Tracker | native | yes | non-goal. Available through `raw_command` (refer to [Query Tracker through `raw_command`](#query-tracker-through-raw_command)) |
| `WhoAmI`, `CheckPermission` | yes | yes | no |
| Maintenance, users, tokens | native | yes | non-goal |
| Test fixture | `TTestFixture` | `yttest`, dockertest | a shell script and examples that do their own checks |
| Code generation | protobuf row classes | `yt-gen-client` writes ~8 000 lines | `#[derive(TableRow)]` |

Two write rules are only in this client, and they are a deviation from the two
references:

- The client refuses `atomicity` on a write in a `TableTransaction` with
  `Error::Local`. The driver ignores `atomicity` when the request has a
  `transaction_id`
  ([protocol reference](protocol-reference.md#partial-rows-atomicity-and-the-select-limit)),
  and the Go RPC client ignores it in all conditions. Such a value has no
  effect, or it is the same as the value of the transaction. Thus the client
  refuses the value and does not ignore it.
- Through RPC, the client refuses `update = Some(false)` with
  `Error::Unsupported`. The native `TModifyRowsOptions` does not have this
  option (`yt/yt/client/api/dynamic_table_transaction.h:79-117`), and the RPC
  client of Go discards `Update`. Thus the two send a partial row as the
  caller gave it. The columns that are not in the row keep their stored
  values ([divergences](rpc-compatibility.md#deliberate-divergences)).

The sources in this section are at `b335ac71193e69d9e943a4d8d7dc971121331e8c`.

### Query Tracker through `raw_command`

Query Tracker is a non-goal, and this client has no method that models it. But
`crates/ytsaurus-client/examples/yql_smoke.rs` uses Query Tracker from start
to end through `Client::raw_command` on a local cluster. The example sends
`start_query` (POST, `Repeatable::Never`), `get_query` (GET, `Freely`), and
`abort_query` on a timeout. YQL gives each operation the title
`YQL operation (<query id> by <user>)`. Thus `Client::list_operations` with
`OperationFilter::with_substring` finds the operations that a query started.

A caller of `raw_command` supplies a predicate for the terminal state, a poll
interval and a timeout. The predicate is different from "the wait ran out". If
the caller does not keep the two apart, the caller reports a completed query
as an error. The caller uses `error_summary` from the crate root to report the
cause at the bottom of the error tree. The Go example reads the state of Query
Tracker from dynamic tables. This path uses usual HTTP commands.

## Where this client sits

This client has approximately one quarter of the ~101 methods of `yt.Client`.
This quarter is not the quarter that the C++ library or the Go library gives
priority to. These items are better than in the two official clients:

- The schema comes from the type at compile time.
- The client validates the schema before it sends the request. Cluster error
  314 becomes one sentence that names the column.
- An operation that stops with an error always shows the cause with the
  stderr of its jobs. Go does this only when the error message agrees with a
  string.
- One call does typed I/O for a full table. The two official clients do not
  have this.

Six items were necessary for a production deployment, and this client did not
have them. The six items are built:

- Logging and tracing (a `traceparent`, and the optional `tracing` feature).
- The operation object and its lifecycle.
- `TablePath::columns` / `::range` for reads.
- `read_file` and its streaming form.
- Batch requests (`BatchRequest`, `Client::execute_batch`, a `Result` for
  each part, the `Concurrency` and `BatchPartMaxSize` options of the C++
  client).
- `Detach` for a transaction, with attach and the commands that use the ID.

`Client::raw_command` sends each command that this crate does not model.
`raw_command_streaming` and `raw_command_upload` do the same for heavy shapes.
Thus each item that stays absent is a problem of ergonomics, not of
capability. `Client::raw_command` sends a command one time unless the caller
classifies the command, and it refuses a command name that changes the request
URL. `cargo run -p ytsaurus-client --example raw` reads a file through
`Client::raw_command`. This document did not examine if one of the two
official clients has an equivalent method.

## What was not verified

- This document reports two results from a cluster. The first is the
  measurement of a second suspend, resume, complete and abort
  ([Operations and the job model](#operations-and-the-job-model)). The second
  is the example `yql_smoke.rs`, which operates on a local cluster. For the
  other statements, no test ran on a cluster. The Rust column comes from the
  source and its doc comments. Some of the doc comments cite errors that a
  cluster gave.
- The C++ facts come from `interface/{client,operation,io,cypress,config}.h`
  and `yt/yt/client/api/client_common.h`. These files are headers, not
  implementations. Where the text cites a different file, the statement comes
  from the lines of that citation.
- The Go facts come from `yt/go/yt/interface.go`, `config.go`, the retry
  interceptors and `mapreduce/registry.go`, and from the lines that the text
  cites. In the RPC client of Go, this document examined only the cited lines
  of `yt/go/yt/internal/rpcclient/client.go` and `encoder.go`. Thus a
  capability that is available only through RPC, and that `interface.go` does
  not declare, is not in this document.
- The method counts for C++ include overloads. Thus it is not correct to
  compare them as numbers with the verb count of Go.
