# The three clients: C++, Go, and this one

YTsaurus ships two official clients: the C++ MapReduce wrapper
(`yt/cpp/mapreduce`), which jobs have historically been written against, and
the newer Go SDK (`yt/go`), the only one with a published reference interface.
A feature only the native C++ client (`yt/yt/client/api`, the RPC one used
inside the cluster) has is marked *native*.

This compares both against `ytsaurus-client` (and, for dynamic tables,
`ytsaurus-api` and `ytsaurus-rpc`), to say what "production-ready" would mean
here. [`go-parity.md`](go-parity.md) covers the Go SDK's twelve *examples*;
this covers the API surface behind them. Everything below was read from
source; where a claim could not be checked it says so.

## How C++ and Go differ

Little in what they can do, a lot in how a job is written. Both cover nine
operation types, dynamic tables, tablet transactions and administration.

- Row formats: C++ has five families (`TNode`, protobuf, YaMR, Skiff, and raw
  at any `TFormat`); Go has YSON and Skiff. Protobuf is the only way a C++
  program gets a schema from a type (`CreateTableSchema<T>()` reads the
  descriptor); Go reflects over `yson` struct tags at run time.
- Job code: both serialise the job object, C++ through `Y_SAVELOAD_JOB`, Go by
  registering the struct with `gob` and encrypting it into the operation's
  `SecureVault`, so a job carries its state from the launcher. The Rust client
  ships a plain executable with argv and environment: its largest difference
  from both.
- The operation: C++ returns an `IOperationPtr` that owns the lifecycle
  (`Watch`, `GetBriefState`, `GetFailedJobInfo`, `Suspend`, `UpdateParameters`,
  `GetWebInterfaceUrl`). Go's `mapreduce.Operation` is `ID()` and `Wait()`;
  the rest is on `yt.Client`.

`TrimRows`, `GetTabletInfos`, `ExplainQuery`, blob-table readers and a
multi-threaded parallel reader (`library/parallel_io`) exist in C++ and not in
Go. Neither is a superset.

## Transport and configuration

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Protocol | HTTP and RPC | HTTP and RPC | HTTP API v4; the RPC proxy for dynamic-table rows only (`create_rpc_client`, `rpc` feature, pre-release) |
| Token lookup | `Token`, `TokenPath`, `~/.yt/token` | `YT_TOKEN`; a file only with `ReadTokenFromFile` | `YT_TOKEN`, `YT_TOKEN_PATH`, `~/.yt/token` |
| Other credentials | TVM, service tickets, impersonation | 5 implementations, swappable per call | OAuth only |
| TLS | `UseTLS` | `UseTLS` + caller CA bundle | `tls` feature: Mozilla roots, `YT_CA_BUNDLE`, or the OS store with `platform-verifier` |
| Heavy-proxy routing | automatic (`THostManager`) | automatic, plus a 5-minute ban on failure | automatic, random per command, refreshed every minute, constrained by domain; see below |
| Compression | configurable, off by default | zstd both ways | gzip inbound only |
| Timeouts | connect and socket separately | 5 min light, none for heavy | one, 120 s by default, `Client::with_timeout` |
| Response size cap | none; a non-2xx body is not read, `/hosts` is read whole | none; `/hosts` and a non-2xx body are read whole | 512 MiB decoded per response held in memory, 2xx or not, `/hosts` and the non-2xx body of a streaming read included; see [response size limits](protocol-reference.md#response-size-limits) |
| Batching several commands | `CreateBatchRequest` → futures | `NewBatchRequest` → `BatchResponse[T]` | `BatchRequest` → `Vec<Result<…>>`; no per-part retry (C++ re-queues a retriable part); a split batch that stops reports the prefix it was answered for (C++ throws and loses it) |
| Retries | three policies by request class | interceptor chain | one policy × `Repeatable` |
| Client logging | global `ILogger` | `Config.Logger`, structured | optional `tracing` feature, off by default |
| Distributed tracing | `EnableClientTracing` | `TraceFn` + Jaeger and OTel adapters | `TraceContext` → `traceparent`, no dependency |

All three send the same W3C `traceparent`, and the cluster records the span.
Go's `ytjaeger` and `ytotel` adapters read it from an ambient
`context.Context`; Rust has none, so it is passed to the client, and an
OpenTelemetry application formats its current span into a `traceparent`.

Neither official client caps a response, so capping one at all, `/hosts` and a
non-2xx body included, is a deliberate departure from both. Read at
`ytsaurus/ytsaurus@b335ac7`: Go reads `/hosts` with
[`io.ReadAll`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/go/yt/internal/httpclient/client.go#L127)
and a non-2xx body the same way in
[`unexpectedStatusCode`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/go/yt/internal/httpclient/client.go#L311).
C++ builds the error for anything but 200 and 202 in the
[`THttpResponse` constructor](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/cpp/mapreduce/http/http.cpp#L793)
and checks it before any read; `/hosts` goes through
[`GetResponse`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/cpp/mapreduce/http/http.cpp#L1116),
a `ReadAll`, in
[`host_manager.cpp`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/cpp/mapreduce/http/host_manager.cpp#L128).

### Heavy proxies and in-job use

Both official clients pick a heavy proxy at random per command (`THostManager`
with `RandomNumber`, Go's `ProxySet.PickRandom`); C++ refreshes `/hosts`
lazily, Go in the background with a five-minute ban on a failing proxy. This
client also picks at random, from the crate's id source (*unique, not
unpredictable*), so with no new dependency. One line per difference, with the
setting that changes it; the observations and reasons behind these heavy-proxy
lines are in
[protocol-reference.md](protocol-reference.md#where-a-heavy-command-goes):

- Refresh is lazy, as in C++, with no background thread, unlike Go: it runs on
  the first heavy command that finds the list at least one refresh interval (a
  minute by default) past its last fetch. A failed, empty or fully refused
  refresh keeps the pool in hand and waits another interval:
  `Client::with_host_list_refresh_interval`.
- A host whose failure is attributable to it, a rejected certificate included,
  is dropped from the pool and returns at the first successful refresh that
  lists it. While the cluster keeps listing it and refreshes succeed, it is
  out for at most one interval plus the wait for the next heavy command,
  where Go bans for five minutes; a persistently bad host costs one failed
  command per interval: `Client::with_host_list_refresh_interval`.
- An empty pool falls back to the configured address for ten seconds before
  `/hosts` is asked again: `Client::with_hosts_retry_after`.
- A discovered name is used only within the configured address's domain, with
  its scheme and port; neither official client filters:
  `Client::with_heavy_proxies_anywhere(true)` (no filter),
  `Client::with_heavy_proxies_under([…])` (add domains),
  `Client::with_heavy_proxies_in([…])` (only the names listed).

Inside a job:

- Requests are allowed. Go refuses them unless `AllowRequestsFromJob` is set,
  to keep a hundred thousand jobs from reaching the master at once; the
  one-binary launcher-and-worker pattern needs them: no setting.
- Retry logging mutes itself (`YT_JOB_ID`): no setting.

Logging is thinner: a span per attempt and an event per retry, where the
official clients log request bodies, proxy choices and connection lifecycles.

## Cypress and paths

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Core verbs | 11 | 11 | 9 |
| `SetNode` on any node | yes | yes | attributes only (`set_attribute`) |
| `MultisetAttributes` | yes | yes | no |
| `CreateObject` (accounts, users) | yes | yes | no |
| Path: `append` | yes | yes | yes: `TablePath::new(p).append()` |
| Path: columns, ranges, key bounds | `TRichYPath` | `ypath.Rich` | yes: `TablePath::columns` / `::range`, `RowRange`, `Key`; a *write* with a read selection is refused locally, because the cluster silently ignores it there |
| Dynamic value | `TNode` | `yson.RawValue` | `YsonValue` |
| Read a node into a native type | protobuf/`TNode` | `GetNode(&out)` | `get_as::<T>()` |

## Tables, formats and schemas

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Row formats | 5: TNode, protobuf, Skiff, YaMR, raw | 2: YSON, Skiff | binary YSON by default; text YSON and dynamic Skiff (pre-release) through `DataFormat` |
| Schema from a native type | protobuf descriptors | reflection at run time | `#[derive(TableRow)]`, at compile time |
| Schema validated before sending | no | no | `TableSchema::validate()` |
| Whole table as typed rows in one call | no, loop a reader | no, loop a reader | `read_table_rows` / `write_table_rows` |
| Streaming row cursor | `TTableReader<T>` | `TableReader.Next/Scan` | `read_table_streaming`, read with `ytsaurus-job`'s reader |
| Read a file back | `CreateFileReader` | `ReadFile` | `read_file`, and `read_file_streaming` for one that does not fit |
| Partitioned reads | `GetTablePartitions` | `PartitionTables` | no |
| Parallel reader | `library/parallel_io` | no | no |
| Blob tables | `CreateBlobTableReader` | no | no |
| Retries inside a table write | yes, resumable upload | yes, own transaction and 512 MB batches | no: one attempt |
| Table created from the first row | `InferSchema` option | the default | no: `create_table` first |

Whether Skiff becomes the default format is undecided; see
[`benchmarking.md`](benchmarking.md). Protobuf rows are not implemented.

An entity with attributes, `<a=1>#`, read into an `Option<T>` is `None` for
every `T`, as C++ reads it into `std::optional<T>`
([tree](https://github.com/ytsaurus/ytsaurus/blob/fc29a9591b9325a0c86035a43ecbb17dfe5ad414/yt/yt/core/ytree/serialize-inl.h#L633-L643),
[pull parser](https://github.com/ytsaurus/ytsaurus/blob/fc29a9591b9325a0c86035a43ecbb17dfe5ad414/yt/yt/core/yson/pull_parser_deserialize-inl.h#L197-L203)).
Go makes a `*T` nil only for a bare `#`, so a struct with `,attr` fields reads
`<A=12>#` as a value with `A` set
([`decodeReflectPtr`](https://github.com/ytsaurus/ytsaurus/blob/fc29a9591b9325a0c86035a43ecbb17dfe5ad414/yt/go/yson/reflect.go#L329-L344),
[`TestUnmarshalEntity`](https://github.com/ytsaurus/ytsaurus/blob/fc29a9591b9325a0c86035a43ecbb17dfe5ad414/yt/go/yson/unmarshal_test.go#L115-L131)).
This client follows C++; an entity's attributes are read through a plain
`YsonValue`. A newtype struct is written and read as its inner value, as
C++'s `TStrongTypedef` and Go's named types are.

## Operations and the job model

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Operation types | 9 | 9 | 9, spec builders for 8 |
| What you get back | `IOperationPtr`, 12+ methods | thin `Operation`: `ID`, `Wait` | a `String` id, and an `Operation` handle over it |
| Suspend / resume / complete | yes | yes | yes, with idempotency measured per command |
| Update parameters while running | yes | yes | yes |
| List operations, look up by alias | yes | yes | yes |
| Reattach to another process's operation | `AttachOperation` | `Track(id)` | `attach_operation(id)` |
| Abort | yes | yes | yes, documented as not idempotent |
| One job by id, and its input | yes | yes | yes: `get_job`, `get_job_input` |
| How job code reaches the node | `Y_SAVELOAD_JOB` | `gob` + `SecureVault` | argv and environment |
| Binary upload | automatic | automatic, md5-cached | manual, md5-cached |
| Failure explains itself with stderr | yes | only when the message matches | always, up to 3 jobs |
| Custom job statistics | yes | no | yes |

`OperationType` names all nine; eight have builders, including `MergeSpec`,
`EraseSpec` and `RemoteCopySpec`. `join_reduce` has none: the current
documentation no longer lists it under `start_operation` and describes the work
as a reduce with `join_by` and `enable_key_guarantee=%false`, which
`ReduceSpec::with_raw` builds.

Which of these may be repeated was measured on a cluster: a second suspend is
accepted, so suspend is retried; a second resume is refused with code 201, and
a second complete or abort is answered `No such operation`, so those are sent
once.

## Transactions and locks

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Timeout / ping period | 120 s / 5 s | 15 s / 3 s | 30 s / timeout ÷ 3 |
| Handle doubles as a client | `ITransaction : IClientBase` | `Tx` embeds the interfaces | `Deref<Target = Client>` |
| Attach to one started elsewhere | yes, fully | yes | yes: `attach_transaction`, pinging included |
| `Detach`: stop pinging, leave it alive | yes | partial | yes; dropping an *attached* handle detaches too |
| Learn it was lost without a command | no | `Tx.Finished()` channel | `is_lost()`, polled, or `ping()` |
| Prerequisite transaction ids | yes | yes | no |
| Wait for a waitable lock | `GetAcquiredFuture()` | no helper | yes, with a mandatory deadline |
| Unlock | yes | yes | no |
| Child-key / attribute locks | yes | yes | no: whole-node only |
| Dynamic-table rows on the handle | no: `IClient` only | no: `TabletTx` only | refused before sending, over HTTP |

`Transaction::detach` stops the keep-alive and leaves the transaction running;
`attach_transaction` turns the id into a pinging handle elsewhere, reading the
interval from `#<id>/@timeout`; `ping_transaction`, `commit_transaction` and
`abort_transaction` work from the id alone. `Drop` follows the C++ destructor:
a handle this process *started* aborts, which makes `?` safe inside a
transaction; an *attached* one detaches. Go's
`AttachTx(id, {AutoPingable: false})` maps onto `with_transaction` plus the
by-id commands.

- `attach_transaction` always pings, and pings once before returning, which
  neither official client does: no setting
  ([why](protocol-reference.md#handing-a-transaction-to-another-process)).
- `start_transaction` counts its first ping from when the start was sent, and
  pings before returning when the start took a ping interval or more, as a
  retried start can. Neither official client does: C++ pings at a random point
  within its 5 s interval against a 120 s timeout, Go one 3 s period after
  `BeginTx` against 15 s. Ours pings every third of the timeout, so a retried
  start eats a larger share of it: no setting
  ([why](protocol-reference.md#transactions)).
- Go's `Tx.Finished()` is pushed; `Transaction::is_lost` is polled: no setting.
- Neither official client has lookup, select, insert or delete rows on a master
  transaction: C++ declares them on
  [`IClient`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/cpp/mapreduce/interface/client.h#L280),
  not on `ITransaction`, and Go's
  [`Tx`](https://github.com/ytsaurus/ytsaurus/blob/b335ac71193e69d9e943a4d8d7dc971121331e8c/yt/go/yt/interface.go#L1344)
  has no `TabletClient`. A `Transaction` derefs to `Client`, so the HTTP client
  refuses them at run time instead; the proxy would answer 11000
  ([why](protocol-reference.md#dynamic-tables-over-http)).

## Dynamic tables, administration, the rest

Dynamic-table rows are narrow and pre-release
([rpc-compatibility.md](rpc-compatibility.md)); the rest is absent. Non-goals:
[AGENTS.md](../AGENTS.md#non-goals).

| | C++ | Go | Rust |
| --- | --- | --- | --- |
| Lookup, select, insert, delete | yes | yes | yes, pre-release: `ytsaurus_api::TableClient` over HTTP (`create_client`) or RPC (`create_rpc_client`) |
| Mount, unmount | yes | yes | no; `raw_command` reaches them untyped |
| Tablet transactions | native | yes, first class | RPC only; over HTTP, `Error::Unsupported` |
| An `any` column read back | two libraries: `yt/cpp/mapreduce` reads rows over HTTP only, as `TNode` scalars (its RPC client throws "not supported yet via RPC client", `rpc_client/raw_client.cpp:1228-1258`); `yt/yt/client` over RPC returns the stored `EValueType::Any` | `yson.Unmarshal` on the stored bytes (`yt/go/wire/decode.go:275-276`; both cited at `b335ac71193e69d9e943a4d8d7dc971121331e8c`) | one mapping for both transports, `Value::from_yson`: a stored scalar reads as the scalar, a list or a map as binary YSON with sorted keys ([why](protocol-reference.md#any-columns)) |
| A scalar written to an `any` column | `yt/yt/client` over RPC sends rows as built (`api/rpc_proxy/transaction_impl.cpp:414-538`): the caller picks `Any` (`MakeUnversionedAnyValue`), and a typed scalar gets 307. The driver, behind the HTTP proxy or over an RPC connection (its mount cache asks `GetTableMountInfo`, `api/rpc_proxy/table_mount_cache.cpp:47`), wraps the scalar ([how](protocol-reference.md#any-columns)) | the Go type decides: a field of type `any`, a map, a struct or a slice other than `[]byte` goes as `Any`; a `string`, `[]byte` or `int64` field, and every scalar in a map row, goes typed and gets 307 (`yt/go/wire/encode.go:323-325, 339-398`). `GetTableMountInfo` only builds the lock mask of `LockRows` (`yt/go/yt/internal/rpcclient/encoder.go:751-762`; all cited at `b335ac71193e69d9e943a4d8d7dc971121331e8c`) | as the C++ and Go RPC clients: typed over RPC, so a scalar bound for an `any` column goes as `Value::Any(value.to_yson()?)`; over HTTP the proxy wraps it ([`any` columns](protocol-reference.md#any-columns)) |
| Write options outside a transaction | the wrapper sends `update`, `aggregate`, `atomicity`, `durability`, `require_sync_replica` and `lock_type` for `insert_rows`, and `atomicity`, `durability` and `require_sync_replica` for `delete_rows`, each only when set (`yt/cpp/mapreduce/http_client/rpc_parameters_serialization.cpp:701-743`); over RPC the wrapper throws "not supported yet via RPC client" | `InsertRowsOptions` has `Atomicity`, `Update`, `Aggregate`, `RequireSyncReplica`; `DeleteRowsOptions` only `RequireSyncReplica`. The RPC client starts the implicit transaction with no options and sends neither `Update` nor `Atomicity` (`yt/go/yt/internal/rpcclient/client.go:717, 755`, `encoder.go:1122-1131`) | `InsertOptions` (`update`, `atomicity`) and `DeleteOptions` (`atomicity`) on both transports: HTTP sends them when set, RPC starts its implicit transaction with the atomicity |
| Atomicity of a tablet transaction | `TTransactionStartOptions::Atomicity` | `StartTabletTxOptions.Atomicity` | `StartTransactionOptions::with_atomicity` |
| `select_rows` output limit | `OutputRowLimit`; `FailOnIncompleteResult`, default `true` (`yt/cpp/mapreduce/interface/client_method_options.h:1190-1202`) | `OutputRowLimit`; `FailOnIncompleteResult`, sent only when set | `SelectOptions::output_row_limit`; `fail_on_incomplete_result`, sent only when set. The `incomplete_input` and `incomplete_output` statistics that report a cut are not returned. What each setting does is [observed](protocol-reference.md#partial-rows-atomicity-and-the-select-limit) |
| Wait for a tablet state | no | `migrate.MountAndWait` | no |
| Queues and consumers | native | yes | non-goal |
| Query Tracker | native | yes | non-goal; reachable through `raw_command`, see below |
| `WhoAmI`, `CheckPermission` | yes | yes | no |
| Maintenance, users, tokens | native | yes | no; outside the client's charter, no decision recorded |
| Test fixture | `TTestFixture` | `yttest`, dockertest | a shell script and self-checking examples |
| Code generation | protobuf row classes | `yt-gen-client` emits ~8 000 lines | `#[derive(TableRow)]` |

Two write rules are this client's own, a deviation from both references:

- `atomicity` on a write inside a `TableTransaction` is refused with
  `Error::Local`. The driver ignores it under a `transaction_id`
  ([protocol reference](protocol-reference.md#partial-rows-atomicity-and-the-select-limit)),
  and the Go RPC client ignores it everywhere; a value that is either ignored
  or a repeat of the transaction's own is refused rather than passed over.
- `update = Some(false)` is refused over RPC with `Error::Unsupported`. The
  native `TModifyRowsOptions` has no such option
  (`yt/yt/client/api/dynamic_table_transaction.h:79-117`) and Go's RPC client
  drops `Update`, so both send a partial row as given and the stored values of
  the left-out columns stay
  ([divergences](rpc-compatibility.md#deliberate-divergences)).

Sources in this section are at `b335ac71193e69d9e943a4d8d7dc971121331e8c`.

### Query Tracker through `raw_command`

Query Tracker is a non-goal and no method models it, but
`crates/ytsaurus-client/examples/yql_smoke.rs` drives it end to end through
`Client::raw_command` on a local cluster: `start_query` (POST,
`Repeatable::Never`), `get_query` (GET, `Freely`), `abort_query` on a timeout.
YQL titles each operation `YQL operation (<query id> by <user>)`, so
`Client::list_operations` with `OperationFilter::with_substring` finds what a
query spawned. A raw caller supplies a terminal-state predicate separate from
"the wait ran out" (conflating them reports a completed query as a failure),
a poll interval and a timeout, and uses `error_summary` from the crate root to
report the cause at the bottom of the error tree. The Go example reads Query
Tracker's state from dynamic tables; this path uses ordinary HTTP commands.

## Where this client sits

Roughly a quarter of `yt.Client`'s ~101 methods, not the quarter either
library would pick. Better than both:

- the schema comes off the type at compile time;
- the schema is validated before the request is sent, turning cluster error 314
  into one sentence naming the column;
- a failed operation always explains itself with its jobs' stderr, where Go
  does it only when the error message happens to match a string;
- typed whole-table I/O in one call, which neither has.

The six gaps a production deployment needed are built: logging and tracing (a
`traceparent`, and the optional `tracing` feature); the operation object and
lifecycle; read-side `TablePath::columns` / `::range`; `read_file` and its
streaming half; batch requests (`BatchRequest`, `Client::execute_batch`,
per-part `Result`s, the C++ client's `Concurrency` and `BatchPartMaxSize`
options); and transaction `Detach` with attach and the by-id commands.

`Client::raw_command`, with `raw_command_streaming` and `raw_command_upload`
for heavy shapes, sends any command this crate does not model, so each
remaining gap is ergonomics, not capability. It sends once unless the caller
classifies the command, and refuses a command name that would change the
request URL; `cargo run -p ytsaurus-client --example raw` reads a file through
it. Whether either official client has such a door was not checked.

## What was not verified

- Nothing was run against a cluster for this document; the Rust column is source
  plus its own doc comments, several of which cite cluster-observed errors.
- C++ was read from `interface/{client,operation,io,cypress,config}.h` and
  `yt/yt/client/api/client_common.h`: headers, not implementations.
- Go was read from `yt/go/yt/interface.go`, `config.go`, the retry interceptors
  and `mapreduce/registry.go`. Its RPC client was not examined, so a capability
  reachable only over RPC and not declared in `interface.go` is outside this.
- Method counts for C++ include overloads and are not comparable to Go's verb
  count as a number.
