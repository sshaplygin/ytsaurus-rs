# Changelog

## Unreleased

### Breaking changes

- Through `TableClient`, the `message` of `ytsaurus_api::Error` does not start
  with the operation name for `Cluster`, `Transport` and `Local`. For example,
  the `Display` text is `select_rows: transport error: ...`, not
  `select_rows: select_rows: ...`. The `ClientError` is the `source`, as before.

### Other changes

- `create_client`, `create_client_with_token`, `create_rpc_client` and
  `create_rpc_client_with_token` have `# Errors` sections. The example of
  `create_rpc_client` shows only the connection.

## 0.4.0 - 2026-12-07

### Breaking changes

- `OperationType` is `#[non_exhaustive]`, and a `match` on it must have a `_`
  arm.
- The struct variants of `ClientError` are `#[non_exhaustive]`, and a pattern on
  one must have `..`. A struct expression in a different crate does not make
  one, as it did in 0.3.1. The new `ClientError::decode` and `io` make `Decode`
  and `Io`.
- `insert_rows_dynamic` and `delete_rows_dynamic` have one more parameter,
  `&InsertOptions` or `&DeleteOptions`. They send `update` and `atomicity` when
  you set them. `Error::Cluster` from `TableClient` has all the codes of the
  nested error.
- `ColumnType`, `OperationInfo`, `OperationStatus`, `OperationList`,
  `OperationEvent`, `JobInfo`, `JobFailure`, `Lock` and `CachedFile` are
  `#[non_exhaustive]`. You can read their fields. A `match` on `ColumnType` must
  have a `_` arm, and a pattern on one of the structs must have `..`.
- Rows from `lookup_rows_dynamic` and `select_rows_dynamic`, and thus from
  `TableClient` with HTTP, keep the server column order, as with RPC (of the
  schema, the select list or `LookupOptions::columns`). Before, the order was by
  name. A column that occurs again keeps its first position and its last value.
- `BatchRequest::raw` does not accept an `insert_rows` or a `delete_rows` part.
  As before, it does not accept a `write_table` part.
- A client that is bound to a transaction does not send a dynamic-table or queue
  command from the `*_rows_dynamic` methods or `raw_command`. It gives the new
  `ClientError::BoundTransaction` (`Error::Unsupported` through `TableClient`).
  Before, the HTTP proxy answered 11000 to each of these commands.
- Through `TableClient`, an error is retryable only if this client tries again
  after it. `Decode` is `Error::Conversion`, and a timeout is `Error::Timeout`.
  `Config`, `Redirected`, `ResponseTooLarge` and a certificate error are
  `Error::Local`. Before, all these errors were `Error::Transport`.
- A value that the client does not send (a `Value::Any` that is not one YSON
  value, an attribute that does not encode, an incomplete Skiff stream) gives
  the new `ClientError::Encode`. Its message has "refused before sending" and
  the command. Before, it was `Decode`, about a response that did not decode.
- Lookups and selects read a row with an `any` value in text YSON, the form that
  RPC clients store. Before, this row gave the error "Invalid binary marker".
  Values use the YSON mapping of [`ytsaurus-api`](../ytsaurus-api/CHANGELOG.md),
  and the client does not send a value that the mapping does not accept.
- `get_as` and `read_table_rows` read a newtype struct and an `Option` with the
  new rules of [`ytsaurus-yson`](../ytsaurus-yson/CHANGELOG.md).
- Lookups and selects read an `any` map key `@x` or `$value` as a key, as
  [`ytsaurus-yson`](../ytsaurus-yson/CHANGELOG.md) does. Before, `{"@type"=x}`
  was `#` with an attribute. Between rows, `\v` is whitespace, as for the lexer
  of `ytsaurus-yson`.
- `get`, `get_as`, `execute_batch`, `read_table_rows`, and the lock, operation
  and job readers read a map key `@x` or `$value` into a `YsonValue` as a key.
  The change is the same as for lookups and selects. Before, `$value` with a
  different key gave `Decode`.

### Other changes

- If you set `SelectOptions::fail_on_incomplete_result`, `select_rows_dynamic`
  sends it as the `fail_on_incomplete_result` parameter.
- `insert_rows_dynamic` and `delete_rows_dynamic` go to a heavy proxy, as the
  lookup and select methods do. A control proxy gives 503 for them. If the
  client does not accept a redirect for one of the four methods, its error tells
  you to use a heavy proxy.
- `start_transaction` counts the time to the first ping from the start request.
  If a slow start or a retry of the start uses that time, `start_transaction`
  pings before it returns. If the transaction expires during the retries, the
  result is an error, not a handle to a transaction that expired.
- The documentation of the four `*_rows_dynamic` methods gives their errors and
  how `TableClient` reports each error.
- Non-2xx bodies of a streaming read or of `/hosts`, and `/hosts` answers, have
  a limit of 512 MiB after decompression. Before, the limit was 10 MiB before
  decompression. The client cuts a larger error body and adds a note. A larger
  `/hosts` answer gives `ResponseTooLarge`, also through `Client::heavy_proxy`.
- If the network connection stops during a non-2xx `/hosts` answer, the error is
  `Http` with the data that the client got. Before, the error was a retryable
  `Transport`. A `/hosts` answer that is not UTF-8 gives `Decode`, as for JSON
  that is not correct.
- For a body that is not UTF-8, an `Http` error gives the length in bytes.
  Before, it gave the length of the text after the client changed the incorrect
  bytes to U+FFFD.
- A `Decode` error from `select_rows_dynamic` names `select_rows`. Before, it
  named `lookup_rows`.

## 0.3.1 - 2026-08-16

This crate has no changes of its own. Its version is the version of the
workspace. The packages of `ytsaurus-skiff` and `ytsaurus-job` each had a test
file that did not compile from the package. This crate had no such file.

## 0.3.0 - 2026-08-16

- The new `lookup_rows_dynamic`, `select_rows_dynamic`, `insert_rows_dynamic`
  and `delete_rows_dynamic` are typed commands for dynamic tables. Before, these
  commands were available only through `Client::raw_command`.
- `insert_rows_dynamic` and `delete_rows_dynamic` send a tabular input stream.
  `select_rows_dynamic` returns a tabular stream, and `lookup_rows_dynamic` does
  the two. The four commands are heavy commands.
- The new `create_client` and `create_rpc_client` return the same
  `ytsaurus_api::TableClient`. Thus one line of code selects the transport.
- The new `rpc` feature is **off by default, and it must stay off**. It adds
  tokio and prost, and this crate is a dev-dependency of `ytsaurus-job`, which
  has the static musl workers as its examples. CI makes sure that the worker
  graph has no tokio and no prost.
- Tablet transactions are not available with HTTP. The client returns
  `Error::Unsupported` and does not wait for the error of the second call. A
  tablet transaction is available only on the proxy that made it, and HTTP sends
  each request independently. The message of the cluster recommends the RPC API.
- The end-to-end example has the name `client_e2e`. Before, its name was `e2e`.
  The two packages each built `target/.../examples/e2e`, and one file replaced
  the other. The equivalent example of `ytsaurus-rpc` is `rpc_e2e`.
- `error_summary(&YsonValue) -> Option<String>` is public. Before, it was
  `pub(crate)`. `JobInfo::error` and the operation errors come from it. You can
  use it on the error documents that `Client::raw_command` returns.
- `error_summary` keeps the outer message and the cause at the deepest level
  (`Failed to run query: Memory limit exceeded`). It does not keep the
  attributes between them.

## 0.2.6

We did not publish this version. The workspace had this version number, but we
did not make the tag. The changes of this version are on crates.io from 0.3.0.
This crate had no changes of its own.

## 0.2.5 - 2026-08-10

### Breaking changes

- `ClientError` is `#[non_exhaustive]`, and a `match` on it must have a `_` arm.
  You name a variant, make one and write a pattern on one as before.
- `Repeatable` has a new variant, `Heavy`, and is `#[non_exhaustive]`. A `match`
  that has an arm for each variant must have a `_` arm.
- `OperationType` has the new variants `Merge`, `Erase`, `RemoteCopy` and
  `JoinReduce`, and is not `#[non_exhaustive]`. A `match` that has an arm for
  each variant must have arms for the new variants or a `_` arm.
- `Client::remove` sends the defaults of the cluster: the path must have a node,
  and a map node must be empty. Before, it sent `recursive=%true; force=%true`.
  `Client::remove_tree` deletes a subtree and accepts a path that has no node.
- `CachedFile` has a new `cached` field. A pattern that has all the fields must
  have `..`. A pattern that has only the name, and code that reads fields, do
  not change.
- `ClientError::OperationFailed` has a new `jobs` field. A pattern that has all
  the fields must have `..`. A pattern that has only the name of the variant
  does not change.
- The client does not send a write to a path that has a read selection. It gives
  `ClientError::Config` before it sends data. For such a write, the cluster
  replaces the full table and answers 200. This applies to `TablePath::columns`
  and `TablePath::range`.
- The client also does not send a write if the path string has selection syntax.
  That syntax is a `<…>` block at the start, or a `[` or `{` with no escape. As
  before, you can write to a node name that has an escaped `\[`.
- `write_table("<append=%true>//tmp/t", rows)` gives that error because of its
  `<…>` block. Before, it added the rows to the table. Use
  `TablePath::append()`, or `Client::raw_command` for a different write
  attribute.
- `TablePath` derives `PartialEq` and not `Eq`, because a key bound can hold a
  double. Before, it derived `Eq` also. `TablePath` and `RowRange` do not derive
  `Default`.
- `read_skiff_table` does not accept a path that selects columns, with
  `TablePath::columns` or with `{…}` in the path string. The Skiff format adds a
  `columns` attribute itself, and such a path selects the columns two times. A
  row range, typed or in the string, is permitted.
- The client does not send a row range that has its end before its start
  (`rows(5..3)`, `keys(b..a)`) or a negative row index (`rows(-5..2)`). The
  cluster answers the first with no rows and changes the negative index to 0.
  The client does send an empty range (`rows(5..5)`, `keys(a..a)`).

### Configuration from the environment

- The new `Client::with_heavy_proxies_under(domains)` lets heavy proxies be in
  the domain of the configured address or in a given domain. It is for an
  installation with heavy proxies in a different zone. As the default rule, it
  only stops an error in a name. The boundary is `with_heavy_proxies_in`.
- `with_heavy_proxies_under` removes from each entry whitespace, a dot at the
  start or at the end, a `*` at the start, a scheme and a port. It discards an
  entry that has no dot, because such an entry accepts all of a top-level
  domain.
- `Client::from_env` adds the new `YT_PROXY_SUFFIX` to a short cluster name:
  `YT_PROXY=hume` with `YT_PROXY_SUFFIX=.yt.example.net` gives
  `hume.yt.example.net`. The name must have no colon and no dot and not be
  `localhost`, as in the Go SDK. The crate contains no default suffix.
- `Client::from_env` reads the new `YT_HEAVY_PROXY_DOMAINS`, a list with commas
  or spaces between its items, and gives it to `with_heavy_proxies_under`.
- `Client::from_env` reads the new `YT_HEAVY_PROXIES_ANYWHERE`. `1`, `true` or
  `yes` calls `with_heavy_proxies_anywhere`. The client applies it after the
  domains, and thus the wider of the two rules applies.
- `Client::from_env` reads the new `YT_FILE_CACHE` and gives it to
  `with_file_cache`. It is for an installation that has a read-only shared
  cache.
- The four new variables have no effect when they are not set. The environment
  can make the heavy-proxy rule wider and cannot make it narrower: you can set
  `with_heavy_proxies_in` only in Rust.
- `Client::from_env` removes the whitespace around each variable that it reads,
  `YT_PROXY` also. A variable with an empty value is the same as a variable that
  is not set. Before, `YT_PROXY=" http://localhost:8000 "` gave the error of an
  incorrect URL, and `YT_PROXY=` gave the address `https://`.
- The `UnknownIssuer` error has more text. `ClientError::Transport` names
  `YT_CA_BUNDLE` and the `platform-verifier` feature when the root store did not
  accept the certificate.
- `NotValidForName` does not get that text. A temporary error of the platform
  verifier, for example `Other(OtherError("UnknownIssuer lookup failed"))`, also
  does not get it, and the client tries again after it as before.
- The two messages about a `/hosts` answer that the client did not accept give
  `with_heavy_proxies_under`, `with_heavy_proxies_in` and
  `with_heavy_proxies_anywhere`. They are the one-time message, and the sentence
  that the client adds when the cluster does not accept a heavy command.
- The two messages also give the environment variables, and they name a domain
  that the client discarded because it has no dot.
- The `cached_upload` example has its own file cache, because a managed shared
  cache answers the `remove` that clears it with code 901. You can set a shared
  cache with `YT_FILE_CACHE`. The example then stops and tells you the cause.
- The `profile` example makes the caption of its result from the run
  (`//sys/@cluster_name`, rounds, size). `YT_PROFILE_ROUNDS` has a default of 5.
  Before, the default was 3.

### Handing a transaction to another process (#13)

- The new `Transaction::detach` is `ITransaction::Detach()` of C++. It stops the
  keep-alive thread and returns the ID. The transaction continues until its
  timeout (30 s by default) after the last ping, unless the receiver pings it.
- `detach` waits for a maximum of five seconds for the thread to stop. A maximum
  of one ping is not complete at that time, and the thread stops after it. If
  the timeout is 30 s or less, the thread always stops before the wait ends.
- **If the timeout is more than 30 s, a slow ping can continue after that
  wait.** The ping can get to the master after `detach` returns and start the
  timeout again.
- The new `Client::attach_transaction(id)` gives a full `Transaction` (bound
  client, ping thread, `commit`, `abort`, `ping`) for an ID from a different
  source. It always pings. The Go `AttachTx(id, {AutoPingable: false})` is
  `with_transaction` and the commands with an ID parameter.
- `attach_transaction` reads `#<id>/@timeout` to get the ping interval, and it
  pings one time before it returns. Thus, for a transaction that the cluster
  does not have, `attach_transaction` gives an error that names the ID.
- **When you drop an attached handle, it detaches the transaction and does not
  abort it.** Two attached handles for one ID each ping, and the first handle
  that completes the transaction decides its result.
- The new `Transaction::is_lost` is true after the answer to a ping was "no such
  transaction" and the keep-alive thread stopped. It is also false when the
  thread did not start or panicked. Thus false does not show that the thread
  pings.
- `is_lost` has a `&self` parameter. After `detach`, you can do the check with
  `Client::ping_transaction`.
- The new `Client::ping_transaction`, `Client::commit_transaction` and
  `Client::abort_transaction` have an ID as their parameter. The commit has a
  mutation ID, the client tries the abort again freely, and a ping also shows if
  the cluster has the transaction.
- No change: when you drop a transaction that this process started, the client
  aborts it as before.
- The `detach` example is new.
- The documentation gives the effect of `mem::forget` on a `Transaction`. Its
  keep-alive thread does not stop, and it keeps the transaction and its locks
  for the life of the process. `detach` is the method that gives a transaction
  to a different process.

### Reading a file

- The new `Client::read_file` and `Client::read_file_streaming` (#10) are a
  buffered read and a streaming read, as for tables. As the table reads do, they
  go to a heavy proxy.
- After the read, `read_file` gets `@uncompressed_data_size` of the node with
  one light `get` and compares the body with it. If the sizes are different or
  the answer is not an integer, it gives an error that names the two numbers.
- The streaming read cannot do this check. You can compare
  `FileReader::bytes_read` with the same attribute.
- The new `FileReader` is the type of the streaming read. It is `ResponseReader`
  with a name for files, as `TableReader` is for tables.

### The 512 MiB cap on a buffered response

- The limit counts the bytes after decompression. Before, it counted the bytes
  on the wire, and because responses are gzip, it had almost no effect. If the
  decoded size of a buffered response is more than 512 MiB, the client returns
  an error. The client accepts a body of 512 MiB.
- The limit does not apply to `read_table_streaming`, `read_file_streaming` and
  `write_table`. It also does not apply to the non-2xx branch of a streaming
  open and to the `/hosts` lookup. These two keep the default of `ureq`, which
  counts only the bytes on the wire.
- The limit is on the bytes that the client holds, not on the maximum memory. A
  `Vec` that increases has a maximum near 1.5×.
- A buffered response larger than the limit gives the new
  `ClientError::ResponseTooLarge { command, limit }`. Before, it gave
  `Transport`. The client does not try again and keeps the heavy proxy in the
  pool. A retry of the caller on `Transport` does not apply.
- `ResponseTooLarge` can come from `read_table`, `read_table_with_format`,
  `read_skiff_table`, `read_table_rows`, a buffered `raw_command` and each light
  command that gets an answer of that size. Its message names the limit and the
  streaming form of the command.

### Selecting columns and rows on a read

- The client sends the new `TablePath::columns(…)` and `TablePath::range(…)`,
  with `RowRange` and `Key`, as the `columns` and `ranges` attributes of the
  path ([rich YPath](https://ytsaurus.tech/docs/en/user-guide/storage/ypath)).
- Row ranges are Rust ranges: `path.range(0..100)`, `range(100..)`, `range(..)`.
  `RowRange::exact_key` is the `exact` selector.
- Key ranges are `RowRange::keys(Key::from("a")..Key::from("b"))`. The client
  sends an included lower bound and an excluded upper bound as `key`. It sends
  `..=` and a lower `Bound::Excluded` as `key_bound`.
- The difference between `keys(a..b)` and `keys(a..=b)` is each row that has a
  key that starts with `b`. A lower `Excluded(a)` does not give the rows that
  start with `a` ([protocol
  reference](../../docs/protocol-reference.md#selecting-columns-and-rows-on-a-path)).
- The new `yson_build::uint` is for `uint64` keys that are more than `i64::MAX`.
- `read_table`, `read_table_with_format`, `read_skiff_table`, `read_table_rows`
  and `read_table_streaming` have an `impl Into<TablePath>` parameter.
- `&str`, `String`, `&String`, `&&str` and `Cow<str>` arguments compile without
  a change. For a call that uses type inference (`path.as_ref()`), it is
  possibly necessary to write `&str` one time.
- A read sends a path string as it is. But it does not accept a typed selection
  with a string that has a selection of the same type. For such a path, the
  cluster discards the selection of the string and gives no error. A read also
  does not accept a typed selection with a string that starts with `<…>`.
- The client combines and sends rows and columns that you select from different
  sources.
- The client sends `columns([])`. The answer has one empty map for each row.
  Thus you can count the rows of a range, and no column bytes go on the wire.

### Heavy proxies: a refreshed pool (#40)

- The routing of heavy commands is the same as in the C++ and Go SDKs. The full
  `/hosts` answer is a pool, and each heavy command selects a member at random.
  There is no background thread and no new dependency.
- The first heavy command after the refresh interval of the answer asks again.
  After an error of that request, the client keeps the previous answer for one
  more interval. Thus a subsequent heavy command can include one `/hosts` round
  trip (limit: `with_hosts_timeout`), a maximum of one time in each interval.
- The answer "the cluster named no heavy proxy" expires after one interval.
  Before, the client kept it for all its life.
- `with_proxy_discovery(false)`, `heavy_proxy()` (the first selection of the
  cluster) and `with_hosts_retry_after` do not change.
- A heavy command removes its host after each error that the host can cause.
  These are a refused connection, a 503, a role error and a certificate that the
  client did not accept. The host stays out until a refresh names it again.
  Before, only an error that makes the client ask `/hosts` again did this.
- When the pool is empty, the client uses the configured address for
  `with_hosts_retry_after`, and then asks the cluster again.
- The new `Client::with_host_list_refresh_interval(Duration)` has a default of
  one minute. With `Duration::ZERO`, the client asks before each heavy command.
- With `Duration::MAX`, there is no refresh. As before, the client removes a
  host after an error, and when the pool is empty, it uses the configured
  address and asks again.

### Batches (#11)

- The new `BatchRequest` and `Client::execute_batch` are the `execute_batch`
  command of the cluster (`CreateBatchRequest` in C++, `NewBatchRequest` in Go).
- The answer is a `Vec` with one result for each part, in the sequence of the
  parts. `Ok` holds the envelope of the part (`{node_id=…}` for `create`,
  `{value=…}` for `exists`). `Err` holds a `ClientError::Cluster` that has the
  name of the command of the part.
- `BatchRequest` makes parts with `create`, `create_table`, `exists`, `get`,
  `list`, `remove`, `remove_tree`, `set_attribute` and `raw`. Each of them but
  `raw` sends what the `Client` method of the same name sends.
- The client does not send a `raw` part with a command that the cluster does not
  accept in a batch (output type `tabular` or `binary`, or input type `binary`).
  There are 21 such names, for example `select_rows` and `lookup_rows`. The list
  is the registry of one cluster and is possibly incomplete.
- The new `with_concurrency` sets the server limit (the cluster default is 50),
  and `with_max_part_size` is `BatchPartMaxSize` of C++. The client divides a
  larger batch into sequential requests of `concurrency × 5` parts by default.
  The results are in the sequence of the parts.
- There is no rollback of a divided batch across requests. The C++ client
  puts a part that it can try again back into the queue, and this client does
  not ([sdk-comparison](../../docs/sdk-comparison.md)).
- The new `ClientError::BatchInterrupted { answered, parts, cause }` is for a
  divided batch that stops before its end. `answered` holds the results for the
  parts of each request that completed. A batch of one request returns its error
  as before.
- `answered` holds the results that the client got, not the parts that the
  cluster applied. If a request returns an error during execution, it is
  possible that the cluster applied all of its parts.
- The new `Client::execute_batch_with` has a `MutationId` of the caller as a
  parameter. When you send a batch again after a crash with `id.as_retry()`, the
  cluster applies each part only one time. An ID for a batch that the client
  must divide gives `ClientError::Config`.
- The new `BatchRequest::raw_with` has a `Repeatable` parameter. Thus a raw read
  does not make the client send the full batch only one time. It does not accept
  `Repeatable::Heavy`.
- The client tries a batch with a mutating command again with one mutation ID,
  and the cluster makes an ID for each part from it. A batch of reads has no ID.
  The client sends a batch with a `raw` part one time.
- A client that is bound to a transaction puts the transaction in each part and
  not in the envelope. The cluster discards the `transaction_id` of the
  envelope. A part that names its own transaction keeps it, and a command that
  has no transaction does not get one.
- A batch sends its parameters in the POST body (the proxy merges them with
  `X-YT-Parameters`, `TContext::CaptureParameters`). Because of the body, a
  cross-origin redirect gives `RedirectRefusal::Payload`, also without a token.
  The same commands sent one at a time go through that redirect.
- The parts run at the same time. Thus a part and a part that uses its result
  must be in two batches. A part that names an unknown command makes the full
  request give HTTP 400 after the other parts ran.
- The parser does not accept a `results` count that is different from the number
  of parts. It also does not accept an item that is not `{output=…}`,
  `{error=…}` or, for `set`, `remove` or a `raw` part, `{}`.
- A correct answer for a part must have its key: `node_id` for `create`, `value`
  for `exists`, `get` and `list`. Before, the client accepted `{}` for a
  `create`, and the caller panicked at `answer["node_id"]`.
- The `batch` example is new. `tests/batch.rs` has the tests for the one request
  and for its form on the wire.

### A file cache that refuses writes (#32)

- `Client::upload_worker_cached` operates on an installation that manages
  `//tmp/yt_wrapper/file_storage` itself. Before, it gave an error. If a write
  of the cache (the cache directory, the staging node, `put_file_to_cache`) gets
  code 901, the client uploads the worker into `//tmp` and continues.
- A 901 for the bytes of the file, or a different error, is an error as before.
  The client finds the code at each level of the error document. We did no test
  on a cluster that gives no access. `tests/file_cache.rs` supplies the 901
  answers.
- `CachedFile::cached` is true for a cache hit and for an upload that the cache
  accepted. It is false only for the fallback. Use `cached` for a decision, not
  `uploaded`. `uploaded` is true for the upload and the fallback, and a cleanup
  then deletes the entry of the shared cache.
- When the client uses the fallback, it gives a warning on stderr, or a `WARN`
  event with the `tracing` feature. The warning has the path that the cluster
  did not accept, the message of the cluster, and `Client::with_file_cache`.
- The documentation gives the fallback node: a usual `//tmp` node with the ACL
  of `//tmp` and no expiration time. Its name is unique, but it is possible to
  predict it. Thus a different user of the cluster can change the node before
  the job runs. Set `with_file_cache` to your own directory.

### Redirects

- Before, a request with credentials went through a redirect and arrived without
  its token (`cluster error 111: Client is missing credentials`). `ureq` accepts
  no redirect (`max_redirects(0)`). The client decides, as the subsequent
  entries tell.
- The client accepts a same-origin redirect and sends the token. It resolves
  `Location` against the address of the request ([RFC 3986
  §4.2](https://www.rfc-editor.org/rfc/rfc3986#section-4.2)).
- The client does not accept a redirect to a different origin for a request with
  credentials. It gives `ClientError::Redirected`, which names the status and
  the target and does not tell that the target is safe for the token. It gives
  `Client::heavy_proxy` only for a command that can use a heavy proxy.
- The client does not accept a redirect to a different origin for a request with
  a non-empty body, with or without a token: `RedirectRefusal::Payload`.
- The client accepts no redirect for a body that it cannot send two times
  (`write_table_rows`, `raw_command_upload`): `RedirectRefusal::Body`. Before,
  `write_table` returned `Ok(())` after a redirect and wrote no rows.
- The client does not accept a chain of more than ten redirects and reports it
  as a loop.
- When the client accepts a redirect, it sends the same method and body again
  for each status. Thus a `POST` with no body goes through a `301` of a
  balancer.
- A redirect chain has one deadline for each attempt, also in
  `Client::heavy_proxy`. A retry gets a new deadline. Before, the request
  timeout started again on each redirect.
- `Location: ?path=//other` resolves against the request path ([RFC 3986
  §5.3](https://www.rfc-editor.org/rfc/rfc3986#section-5.3)):
  `/api/v4/exists?path=//other`. Before, it used the directory:
  `/api/v4/?path=//other`. A `#fragment` alone also keeps the query.
- The new `RedirectRefusal` (`Credentials`, `Body`, `Payload` and `TooMany`,
  non-exhaustive) is a field of `ClientError::Redirected`.
- `get_job_stderr` is in the list of heavy commands. Before, it was not, and a
  redirected request for stderr got no advice. `read_file` and `read_blob_table`
  stay in the list.

### A cluster behind a private CA (#29)

- The new `YT_CA_BUNDLE` is a PEM file of roots that replaces the built-in
  Mozilla bundle. The new `platform-verifier` feature uses the certificate store
  of the OS. The two are off by default. If you set the two, the bundle applies.
- The two are available only with `tls`. There is no new direct dependency, and
  the musl worker graph does not change (CI also makes sure that it has no
  `rustls-platform-verifier`).
- The client reads the bundle one time in each process. The bundle must be a
  regular file of 16 MB or less. A cluster with HTTP and no TLS does not change.
- The client does not accept a bundle that it cannot read or that has no
  certificate, or a `BEGIN CERTIFICATE` block that is not X.509 (a PKCS#7 `.p7b`
  with new PEM armor). The first request that uses the bundle gives the error,
  which names the file and the number of incorrect blocks.
- The client reports `UnknownIssuer` and `NotValidForName` immediately. Before,
  it tried five times, for approximately 15 seconds. As before, it tries again
  after other TLS errors, a reset or refused connection, and a timeout.

### Heavy commands go to a heavy proxy (#30)

- Routing is automatic. Before, heavy commands (`write_table`, `write_file`,
  `read_table`, `upload_worker`, `write_table_rows` and the streaming forms)
  went to `YT_PROXY`. On an installation with different proxy roles, `YT_PROXY`
  is a control proxy that does not accept them.
- The first heavy command asks `/hosts`, and all the clones of the client share
  the answer. The pool entries above give the refresh. The client does not send
  a heavy command again after an error.
- A heavy command that gives an error removes the host that it used, and a
  different host of the pool replaces it. The same occurs for a proxy that does
  not accept heavy commands because of its role, or that the client cannot
  connect to.
- Only after all the names gave errors, the client uses the configured address
  for `with_hosts_retry_after`, and then asks again.
- When a `/hosts` lookup gives an error that is possibly temporary (a timeout, a
  503), the client sends heavy commands to the configured address. It does this
  for `with_hosts_retry_after`, ten seconds by default, and then asks the
  cluster again.
- The new `Client::with_heavy_proxies_in` is an explicit list of proxies. The
  client compares the names without case, and compares the port only where the
  two sides give one.
- The new `Client::with_hosts_timeout` is the time limit of the lookup: one
  attempt, 800 ms by default, independent of `with_timeout`. The lookup does not
  use the retry policy of the client while it holds the lock that other heavy
  commands wait for. Before, it did.
- The new `Client::with_hosts_retry_after` has a default of ten seconds. It is
  the time for which heavy commands use the configured address before the client
  asks the cluster again. It applies after a temporary error of the lookup, or
  after all the hosts of the answer gave errors.
- When the client accepts no name of a `/hosts` answer, it tells you one time,
  on stderr or as a `WARN` event with `tracing`. It is silent in a job. If the
  configured address then does not accept a heavy command, the error tells this
  and names the builder call that changes it.
- The client uses a name from `/hosts` only in the domain of the configured
  address (or as the configured host itself), with the scheme and port of that
  address. A port in the name must be numeric. The name must have no `://`, `/`,
  `@` or whitespace, and brackets only around an IPv6 literal.
- A configured name with no dot must be a label after the first label of the
  name: `hume` accepts `n0008-sas.hume.yt.example.net` and not `hume.evil.com`.
  The client does not use a name that it does not accept. The domain rule stops
  an error in a name and is not a boundary for the token.
- The new `Client::with_heavy_proxies_anywhere` removes only the domain rule.
- The client uses the configured address for a cluster that names no heavy
  proxy. It does the same if `/hosts` answers 404 or data that is not host
  names, or if the client accepts no name. It keeps that answer until the
  subsequent `with_host_list_refresh_interval`.
- The client does not ask a cluster on loopback. The new
  `Client::with_proxy_discovery` sets discovery to on or off.
- The error of a routed command names its host:
  `write_table at n0132-sas.example.net:9013: …`.
- The documentation of the control-proxy answer is correct: a heavy write gets
  503 with `Retry-After: 60`, and a heavy read gets a 307. Before, the
  documentation said HTTP 200. `heavy_proxy` stays, and it reads the selected
  address.
- The new `Repeatable::Heavy` was a part of `Repeatable::Never`: the client
  sends the command one time and to a heavy proxy. `raw_command_streaming` and
  `raw_command_upload` are always heavy, for each value that the caller gives.
  Thus they also go to a heavy proxy.

### The operation lifecycle

- The new methods are `suspend_operation`, `resume_operation`,
  `complete_operation`, `update_operation_parameters`, `list_operations`,
  `list_operation_events`, `get_operation`, `get_operation_by_alias`,
  `operation_suspended`, `operation_status`, `get_job` and `get_job_input`.
- The new `Operation` is a handle that has a client and an ID, with the same
  commands. `Client::attach_operation(id)` makes one from an ID. Nothing occurs
  when you drop an `Operation`. `start_map` and the other start methods return a
  `String` as before.
- `operation_status` reads the state together with the suspended flag, and
  `wait_for_operation` polls it. Thus a wait on a suspended operation reports
  `running, suspended`.
- The client tries `suspend_operation` and `update_operation_parameters` again.
  It does not try `resume_operation` and `complete_operation` again. It does not
  send an update that changes nothing.
- `operation_state`, `job_statistics` and `operation_result_error` read through
  `get_operation`.
- The new `OperationType::Merge`, `Erase`, `RemoteCopy` and `JoinReduce` come
  with `MergeSpec`, `EraseSpec`, `RemoteCopySpec`, `start_merge`, `start_erase`
  and `start_remote_copy`. The client sends a sorted merge without `merge_by`.
- `JoinReduce` has no builder. You can use `ReduceSpec::with_raw` with `join_by`
  and `enable_key_guarantee=%false`.
- The `lifecycle` example is new.

### Tracing

- With the new `TraceContext` and `Client::with_trace_context`, each request
  (`/hosts` also) has a W3C `traceparent`, with no new dependency. The client
  sends the span ID of the caller without a change.
- `TraceContext::parse` continues a trace and does not accept an incorrect
  header. The header can have no version field, and `parse` does not read the
  extra fields of a subsequent version. `TraceContext::new` starts a trace.
- The client sends the new `TraceContext::with_tracestate` without a change. The
  new `TraceContext::yt_trace_id` is the ID in the form that the cluster uses
  (`8e9bcc43-5c2be9b4-56f18c4e-117ea314`).
- The new `tracing` feature is off by default. It gives a span for each attempt
  (command, attempt, time), and retry messages as `WARN` events. It adds
  `tracing`, `tracing-core`, `pin-project-lite`, and `once_cell` where TLS is
  off.
- **When there is no installed subscriber, the client prints the stderr line as
  before.** In the event and in the span, `attempt` is the attempt that gave the
  error, and `of` is the permitted number.
- No change: there is no retry report in a job, in the two forms.
  `RetryPolicy::loud` sets it to on.

### Raw commands and smaller changes

- The new `e2e` example (its name is `client_e2e` from 0.3.0) does the three
  checks of `tests/cluster-e2e/run_e2e.sh` through this crate, with no Python.
  It makes its destination tables, because the operations of this crate do not
  make them.
- The new methods are `Client::raw_command(method, command, params, payload)`
  and `raw_command_with(…, repeatable, mutation_id)`. The client sends
  `raw_command` one time, for each retry policy.
- The new `raw_command_streaming(method, command, params)` returns the response
  before the client reads it. The new
  `raw_command_upload(method, command, params, body)` sends the body as a
  stream.
- A raw command gets the transaction of the client. The scheduler and job
  commands (for example `get_operation` and `list_jobs`) get no transaction.
- The client does not accept a raw command name that has `/`, `?`, `#` or
  whitespace, or a payload with `Method::Get`.
- The public API has the new `Method` and `Repeatable`, `ResponseReader` (the
  type that `TableReader` names), and `yson_build::empty_map`.
- A transaction ping is one attempt with a limit of half the ping interval.
  Before, it used the full retry sequence. The ping thread stops when the answer
  is that the cluster does not have the transaction. It does not stop for
  temporary errors.
- `Drop` of a `Transaction` without a commit is one abort attempt with a limit
  of five seconds. Before, it blocked for minutes. An explicit `abort()` keeps
  all the retries.
- If a connection stops in the body, the error is `Transport`, and a
  `Repeatable::Freely` command tries again. Before, the error was `Decode`,
  after which the client does not try again.
- `MapReduceSpec::with_local_file`, `with_local_file_named` and
  `with_memory_limit` apply to the mapper. Before, they applied only if the call
  of `with_mapper` was before them.
- The 120-second request timeout does not stop `read_table_streaming`,
  `write_table_rows` and `write_table_streaming`. Before, it did. For streaming,
  the timeout applies to name resolution, the connection, the request and the
  response headers, not to the data.
- Buffered commands keep the timeout from start to end. The new
  `Client::with_timeout` sets it (the default is two minutes).

### Aborting an operation, appending to a table

- The client sends the new `Client::abort_operation(id, reason)` one time
  (`Repeatable::Never`). The new `Client::operation_result_error` reads the
  error document that contains the `reason`.
- `TablePath` is new. `write_table`, `write_table_rows` and
  `write_table_streaming` have an `impl Into<TablePath>` parameter, and thus
  calls with `&str` do not change. `TablePath::new(p).append()` adds the rows to
  the table and does not replace it.
- The `cargo bench -p ytsaurus-client` benchmark is new
  ([benchmarking](../../docs/benchmarking.md)).
- `write_table_rows` and `write_table_streaming` read the response, and thus the
  connection goes back to the pool. Before, each call opened a new connection.

### Typed rows and table I/O

- The new `Client::write_table_rows` writes from an iterator of serializable
  values. It encodes one buffer at a time while it sends the body. A row that
  does not serialize stops the write with an error that names the row.
- The new `Client::read_table_rows` reads into each deserializable type. A
  struct that names some of the columns reads only those columns.
- The new `Client::get_as` reads a node or an attribute into a Rust type.
- The new `Client::read_table_streaming` returns `TableReader`, and
  `Client::write_table_streaming` is also new. They use the same binary YSON
  list fragment as the buffered methods, and thus
  `ytsaurus_job::JobReader::binary` decodes it.
- The streaming read has no check that the data is complete (the decoder gives
  an error for a truncated fragment). The client does not try a streaming write
  again.
- The new `Client::job_statistics` and `Client::job_statistic_sum` are for the
  built-in statistics. They read the `$` and the `$$` separators.
- `Client::from_env` finds a token as the `yt` CLI does: `YT_TOKEN`, then the
  file in `YT_TOKEN_PATH`, then `~/.yt/token`, without the whitespace around it.
  If it cannot read the file, there is no token.

### Schemas, Cypress and transactions

- The `schema` module is new (`TableSchema`, `Column`, `ColumnType`,
  `SortOrder`, the `TableRow` trait). The new `Client::create_table` sends the
  schema in `attributes` and gives an error if the path has a node.
  `Client::table_schema` is also new.
- `TableSchema::validate` does not accept key columns that are not a prefix,
  duplicate names and names that start with `@`. It also does not accept
  `unique_keys` without a key and an `any` column that is `required`. Its error
  names the column.
- The documentation of `SortOrder::Descending` tells that a cluster probably
  does not accept it. `//sys/@config/enable_descending_sort_order` controls it.
- The new `derive` feature is off by default. It re-exports
  `#[derive(TableRow)]` from [`ytsaurus-helpers`](../ytsaurus-helpers/).
- The new `Client::alter_table` sends `schema` as a top-level parameter and does
  no local check. Error 316 of the cluster names the column.
- The new `Client::list` does not accept an answer that has the mark
  `<incomplete=%true>`. Also new are `copy` / `copy_replacing`, `move_node` /
  `move_replacing` (`move` is a keyword) and `link` / `link_replacing`. The
  `_replacing` form replaces the destination.
- The new `lock` / `lock_waiting` come with `LockMode` and `Lock`. The client
  does not send `lock` without a transaction. `lock_waiting` polls until
  `acquired`, with a deadline.
- The new items are `Transaction`, `Client::start_transaction`,
  `Client::start_transaction_with` and `Client::with_transaction`. Only `commit`
  publishes, with a mutation ID. When you drop a handle without a commit, it
  aborts. A thread pings three times in each timeout.
- A `Transaction` dereferences to a `Client` that is bound to it
  (`tx.write_table(…)`, `tx.start_map(…)`). Each command that it sends has the
  ID, unless the command names a transaction itself.
- `Client::exists` reads the key `value`. Before, it read the key `exists`, and
  each call gave an error.

### Operations

- The new items are `VanillaSpec`, `VanillaTask` and `Client::start_vanilla`.
  The client always sends `output_table_paths`, also when it is empty. Other
  keys, for example `gang_options` or `stderr_table_path`, go through
  `with_raw`.
- `Client::custom_statistics` and `Client::statistic_sum` are new.
  `statistic_sum` adds the values of the `completed` jobs for all the job types.
- The new methods are `Client::upload_worker_cached`, `Client::file_from_cache`,
  `Client::put_file_to_cache` and `Client::with_file_cache`. The client finds a
  worker that did not change in the file cache of the cluster and does not send
  it again. The keys of the cache are MD5 hashes.
- The default cache is `//tmp/yt_wrapper/file_storage/new_cache`, the cache of
  the Python wrapper. The crate has a new dependency on `md5` 0.8.
- The three specification builders have the new `with_local_file_named`, because
  the name of a cached file is its hash. The entries of `file_paths` are YSON
  values.
- `RetryPolicy` and `Client::with_retries` are new. The client tries light
  commands again: five attempts by default, with a delay that increases by a
  factor of two from one second to ten. `RetryPolicy::none()` sets the retries
  to off. The client sends heavy commands one time.
- As the Python client does, the client tries again after transport errors and
  HTTP 429/500/502/503/504. It also tries again after the YTsaurus codes 3, 100,
  105, 108, 904 and 2100 at each level of the error document. The outer error is
  frequently a `Request retries failed` wrapper.
- The client does not try again after the codes 500 (resolve) and 501
  (`already exists`).
- `MutationId` and `Client::start_operation_with` are new. Each mutating command
  has a `mutation_id`, and `MutationId::as_retry()` marks a command that you
  send again with a saved ID.
- The new items are `ReduceSpec` / `Client::start_reduce` and `SortSpec` /
  `Client::start_sort`. The `key_switch` of a reduce operation is in `job_io`.
- The client sends `sort_by` only when you set it. The default of the cluster is
  `reduce_by`. `SortSpec` sends one `output_table_path`.
- With the new `Client::upload_current_exe` and `ytsaurus_job::is_inside_job`,
  one binary starts the operation and runs as its job.
- The new `ClientError::NotAWorker` is the error of `upload_current_exe` for an
  executable that is not a Linux x86-64 ELF without an interpreter. It tells you
  what to build. As before, `upload_worker` accepts each file, a shell script
  also.
- The new `tls` feature is on by default. Without it, an `https://` proxy gives
  an error that names the feature. Also without it, a binary that is launcher
  and job builds for musl with only the Rust toolchain.

### Failed operations explain themselves

- When an operation ends as `failed` or `aborted`, `wait_for_operation` tries to
  put the jobs with an error and their stderr into the error. It gets stderr for
  each value of `stderr_size`.
- The new items are `Client::list_jobs`, `Client::get_job_stderr`, `JobInfo` and
  `JobFailure`.
- The new `Client::with_job_diagnostics` sets the report to off. The
  documentation asks that you use `list_jobs` only with the approval of an
  administrator.
- The operation error is the one-line message
  (`Failed jobs limit exceeded: Process terminated by signal 6`). If there is
  none, it is the raw document.

### Examples

- The new cluster examples are `diagnose` (with the `boom` worker),
  `idempotent`, `sort_reduce`, `cached_upload`, `statistics`, `vanilla`,
  `schema`, `transaction`, `cypress`, `streaming`, `profile` and `rich_path`.
  Each does a check of its own result.

## 0.2.0

This is the first release of this crate. Its version is the version of the
workspace.

The crate is a thin client for HTTP API v4. It is sufficient to run a Rust
worker with no Python installation. It has Cypress commands (`create`, `remove`,
`exists`, `get`, `row_count`), data commands (`upload_worker`, `write_file`,
`write_table`, `read_table`, `set_attribute`) and operation commands
(`start_map`, `start_map_reduce`, `start_operation`, `operation_state`,
`wait_for_operation`), with the `MapSpec` and `MapReduceSpec` builders. We did
the test on a local cluster with no Python program on `PATH`.

Limits: the client does not send heavy commands through `/hosts`. `ureq` 3.3
gives no trailers, and thus the client cannot find an error that the proxy
reports in the middle of a stream. As an alternative, `read_table` does not
accept a response that is not a complete YSON list fragment.
