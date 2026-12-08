# Protocol reference

This document gives the behavior of the YTsaurus protocol and of a cluster, for the parts that this repository uses.
Each fact gives its evidence. "Observed" means that a local Docker cluster showed the fact. "A real installation" means a cluster with more than one node.

## Binary YSON markers

| Marker | Type | Payload |
| --- | --- | --- |
| `0x01` | string | zigzag varint length (`sint32`), then that many raw bytes |
| `0x02` | int64 | zigzag varint (`sint64`) |
| `0x03` | double | 8 bytes little-endian |
| `0x04` / `0x05` | boolean | false / true |
| `0x06` | uint64 | unsigned varint |
| `0x23` `#` | entity | none |
| `< >` `[ ]` `{ }` `=` `;` | attributes, list, map, key/value separator, item separator | literal ASCII |

## Descriptors

Output table `k` has the file descriptor `3k + 1`: tables 0, 1 and 2 have the file descriptors 1, 4 and 7. The environment of a job has `YT_FIRST_OUTPUT_TABLE_FD=1`.

## The job environment

Observed in a job: `YT_JOB_ID`, `YT_OPERATION_ID`, `YT_JOB_COOKIE`, `YT_JOB_INDEX`, `YT_TASK_JOB_INDEX`, `YT_START_ROW_INDEX`, `YT_FIRST_OUTPUT_TABLE_FD`, `YT_NODE_HOST`, `YT_POOL_TREE`, `YT_COLLECTIVE_ID`/`YT_COLLECTIVE_MEMBER_RANK`, `YT_JOB_PROXY_{GRPC,HTTP}_SOCKET_PATH`.

- `is_inside_job()` does a check of `YT_JOB_ID`, as `mapreduce.InsideJob` of the Go SDK does.
- The argv of a job is the command of the specification, `["./selfrun"]`. A worker can select its role from argv (`wordcount map`) if the call site supplies the role.

## Custom job statistics

- A job writes custom statistics to file descriptor 5 as a YSON list fragment that contains one map, `{"rows/read"=7};`. `write_statistics` of the Python wrapper does the same. A job can have a maximum of 128 names.
- The cluster keeps custom statistics at `progress/job_statistics/custom`. Observed:

  ```text
  {"rows/rejected"={"$"={completed={map={count=1;max=3;min=3;sum=3}}}}}
  ```

  The name is one key, and the slash is a part of the key. The levels below the name are `$`, the job state, the job type and the aggregate.
- `Client::statistic_sum` adds the values of the `completed` state for all job types. The job that replaces an aborted job does the work of the aborted job again.
- `JobStatistics` writes to file descriptor 5 only when `is_inside_job()` is true. In a launcher, file descriptor 5 can be a socket.
- The cluster keeps built-in statistics in a different structure, and `Client::job_statistic_sum` reads that structure. Each path component of the name is one level (`time` → `exec`), and the state separator is `$$`. A local cluster reports `time/exec`, but it reports nothing below `user_job/cpu`. Thus it is not possible to compare the CPU of jobs on a local cluster.

## Table schemas

A table schema is a YSON list of column maps. `strict` and `unique_keys` are attributes of the list:

```text
<strict=%true;unique_keys=%false>[{name=host;required=%true;sort_order=ascending;type=utf8};…]
```

All observed:

- For `create`, the schema is in `attributes`. **For a top-level `schema`, the answer is 200 and a node ID, and the cluster ignores the schema.** The table then has an empty weak schema. The cluster refuses `set //table/@schema`.
- `create` with `ignore_existing` also ignores the attributes. Thus `create_table` returns an error when the path has a node.
- `boolean` and `any` are the names in `type`, and `bool` and `yson` are the names of the same types in `type_v3`. Only these names are different. The cluster refuses a name of one field in the other field: `Error parsing ESimpleLogicalValueType value "bool"`.
- A column of the type `any`, `null` or `void` cannot have `required=%true`. The default of `required` is `%false`.
- A schema that the client reads back has `required`, `type` and `type_v3` on each column, and the keys are in alphabetical sequence. The cluster removes unknown keys and gives no error.
- The key columns must be a contiguous prefix of the schema. `unique_keys=%true` is permitted only with a key column. A column name must not be empty, must have a maximum of 256 bytes, must be unique and must not start with `@`.
- This build refuses `sort_order=descending`: `Descending sort order is not available in this context yet`. `//sys/@config/enable_descending_sort_order` controls this refusal.

`TableSchema::validate` does these checks in the client and gives the name of the column. These checks replace error 314 from a `create`.

### Changing a schema

`alter_table` has `schema` as a top-level parameter. On a table with rows, a change that sets a stricter condition for the stored rows gets error 316, `Table schemas are incompatible`. The inner error gives the name of the column, and thus the client has no rules of its own. Observed on a table with rows:

- Permitted changes: a new optional column in each position, `required` → optional, strict → non-strict.
- A new `required` column: `Cannot insert a new required column "must" into a non-empty table`.
- A column that the change removes, or to which the change gives a new name: `Cannot remove column "size" from a strict schema`.
- A change of a type: `Type of "" field is modified in non backward compatible manner`.
- Unsorted → sorted: `Cannot change schema from unsorted to sorted`.
- Non-strict → strict: `Changing "strict" from "false" to "true" is not allowed`.

An empty table accepts all these changes.

- It is not possible to add a named column to a non-strict schema: `Cannot insert a new column "note" into non-strict schema`. The change strict → non-strict is permanent.
- After a `write_table` that returned an error, its upload transaction holds an exclusive lock for a short time. Until the cluster releases the lock, the next command on that path gets the error of a concurrent transaction.

## Transactions

The commands are `start_transaction`, `commit_transaction`, `abort_transaction` and `ping_transaction`. The cluster does not register `start_tx` and the other names of that form. The answer to `start_transaction` is `{transaction_id="3-5bc70-10001-387a"}`. The other three commands have a `transaction_id` parameter, and the answer is `{}` or a commit timestamp. Other commands go into a transaction through a `transaction_id` parameter, which `Transport::in_transaction` adds.

Observed:

- A transaction expires 30 000 ms after its last ping. This time is the default `@timeout`, and `Transaction` reads `@timeout` to select its ping interval. A transaction with a timeout of 2 s that got no ping for 4 s gave `Transaction … has expired or was aborted`.
- A commit is not idempotent. A second commit gets `No such transaction`, and that error looks the same as an error of the first commit. Thus each commit has a mutation ID.
- When the client sends `start_transaction` again as a retry, it gets the transaction of the initial request. The TTL of that transaction started with the initial request. The documentation ([commands#retry](https://ytsaurus.tech/docs/en/api/commands#retry)) says that the answer to a retry is the same as the answer to the initial request. It also says that `timeout` is the "TTL since the last extension".

  The client sent a start with `timeout=2000` and a fixed `mutation_id`, and sent it again 8 s after that with `retry=%true`. The second answer had the same ID (`1-1c18-10001-d248`), and a ping of that transaction got code 11000, `has expired or was aborted`. Thus, a start can get no answer before the 120 s request timeout. The answer to its retry is then a 30 s transaction that is expired.

  `Transaction::start` calculates the time of the first ping from the time when it sent the start. If that ping is due, `Transaction::start` sends the ping before it returns. If the transaction is gone, `Transaction::start` returns an error.
- When the client aborts a committed transaction, or a transaction that the cluster does not have, the answer is `{}`. Thus it is safe to abort a transaction from `Drop`.
- `get_operation`, `list_jobs`, `get_job_stderr` and the commands of the file cache accept `transaction_id` and ignore it. The client does not send `transaction_id` for the scheduler commands and the job commands in `NO_TRANSACTION` (`http.rs`), which have no `TTransactionalOptions`. This prevents an error if a version refuses the parameter: `Transaction` dereferences to `Client`, and thus `wait_for_operation` runs in a transaction. `start_operation` is not in the list, because the output of an operation in a transaction stays hidden until the commit. A command that gives a transaction of its own keeps that transaction.
- `start_transaction` in a transaction makes a nested transaction.
- The use of an aborted or expired transaction gives `No such transaction`, which is nested in `Error resolving path …`.
- The cluster accepts `ping_ancestor_transactions=%true`, but the parameter is not necessary, because each handle pings its own transaction.

### Handing a transaction to another process

The functions are `detach` and `attach_transaction`. Observed:

- `@timeout` is in milliseconds and has the type `Int64`. For a 30 s transaction, the answer to `get #<id>/@timeout` is `{"value"=30000;}` in text YSON. `Transaction::attach` also accepts `Uint64`.
- The attribute is the configured timeout, not the time until the transaction expires. `attach` sends a ping before it returns. Without that ping, after a transfer that continues for more than `timeout × 2/3`, the first ping of the handle arrives after the transaction expires.
- A transaction can be absent in three conditions, and each condition has its own error. `transaction_is_gone` looks for the two "gone" messages in the full error document:
  - An ID with no meaning (`1-2-3-4`): `cluster error 1: Unknown cell tag 0`, which `attach_failed` changes.
  - An expired or aborted ID, read as an object: `Error resolving path #<id>/@timeout`, which wraps `No such object <id>`.
  - The same ID in a ping: `No such transaction`, code 11000.

- The only difference between a detached transaction and a held transaction is that the pings stop. `crates/ytsaurus-client/tests/transaction_lifecycle.rs` does a check of that difference with an in-process stub, and it measures the time of the join in `detach`.
- `detach` waits until a ping in progress completes only for a transaction timeout of 30 s or less. The join in `detach` has a limit of five seconds. The time limit of a ping is `clamp(interval / 2, 1 s, 120 s)`, where `interval` = `max(timeout / 3, 1 s)`. The master keeps the requested timeout with no change. `#<id>/@timeout` read back `3600000`, `30000` and `20000`, and the related time limits were 120 s, 5 s and 3.3 s.

  Thus, with a timeout of more than the default, a ping that does not complete can continue after `detach` returns. That ping can start the clock of the cluster again.

  The unit tests in `transaction.rs` do a check of the two directions. The test which asserts that the wait ends is the only test that does not pass with a `drop(alive)` in the ping thread.

## Commands and verbs

- The documentation of the proxy gives the verb rule: *"If the command has an input data stream, then PUT. If the command is mutating, then POST. Otherwise GET."* `yt/yt/client/driver/driver.cpp` declares the two properties for each command, `REGISTER_ALL(command, name, inDataType, outDataType, isVolatile, isHeavy)`. Thus `write_table` (`Tabular` input, volatile) is PUT, `create` (volatile) is POST, and `get` and `read_table` are GET.
- `isVolatile` and `isHeavy` are the two bits that `Repeatable` encodes. The default of `Client::raw_command` is `Repeatable::Never`.
- `whoami` is not a command of API v4: `WhoAmI` of the Go SDK uses `newAuthCall`, not `/api/v4/`. The doctest and the `raw` example use `get_supported_features` (`Null` input, `Structured` output, non-volatile, non-heavy).
- The cluster registers `check_permission` and `get_supported_features`, but the client has no model of them.
- The answer to `get_supported_features` is `{features=…}`. Observed keys: `compression_codecs` (71 codecs), `erasure_codecs`, `node_flavors`, `operation_statistics_descriptions`, `primitive_types`, `query_memory_limit_in_tablet_nodes`, `require_password_in_authentication_commands`, `structured_web_json`, `user_tokens_metadata`.

### Reading and writing files

- `read_file` sends a stream, and `write_file` accepts a chunked body. During a 4 MB round trip through `Client::raw_command_streaming` and `raw_command_upload`, the client did not hold the file in the write direction or in the read direction.
- The buffered `read_file` compares the body with `@uncompressed_data_size`. The cause is that a truncated body looks the same as a shorter file. The result from the proxy is in a trailer that `ureq` cannot read. The nodes had 1 000 000 bytes and `compression_codec=zlib_6`. `@compressed_data_size` was 4 214 for bytes of the cycle `i % 256`, 999 for zeros and 1 000 324 for `os.urandom`. The read passes the check for all three. There is no `@file_size` (`Attribute "file_size" is not found`).
- A rich YPath has no effect on the read of a file. On a 1000-byte file, `<lower_limit={offset=0};upper_limit={offset=10}>//tmp/f` reads all 1000 bytes. `//tmp/f[#0:#10]` also returns 1000 bytes, and then the size check gives an error, because the cluster cannot parse `//tmp/f[#0:#10]/@uncompressed_data_size` (`Error reading parameter /path: Unexpected token "/" of type "slash"`). The `offset` and `length` parameters select a part of a file.

### Response size limits

- `limit()` of `ureq` sets a limit for the transferred bytes, not for memory, because `BodyWithConfig::do_build` puts the gzip decoder on top of a `LimitReader`. Measured: a `read_file` of 600 MiB of zeros arrived in 611 522 wire bytes, and `.limit(536870912)` returned all 629 145 600 bytes. The memory cap, `http::CapReader`, is above the decoder.
- A wire limit is necessary below the decoder. A chunked stream of empty deflate stored blocks (`00 00 00 ff ff`) decodes to nothing, and `flate2` stays in a loop in one `read`.
- The wire limit cannot be equal to the memory cap: gzip makes 4 119 bytes from 4 096 incompressible bytes. `http::wire_budget` is `deflateBound` of zlib plus the gzip wrapper.
- The memory cap is not a memory budget for the process. `read_to_end` makes a `Vec` two times as large and copies the data, and thus the two buffers are resident during a copy (approximately 1.5× the cap where the allocator cannot extend in place). Measured (release build, local listener): a read of 536 870 911 bytes had a peak of 544 178 176 resident bytes. A 600 MiB read that the 512 MiB cap refused had a peak of 611 385 344 resident bytes. The cap gives the quantity of data that the client holds, not the memory that a container must have.
- The same cap applies to a non-2xx body and to the `/hosts` answer, and the client counts the bytes by the same method. A non-2xx body of a streaming read or of `/hosts` can be larger than the cap. The client then truncates the body and puts a note in the error. If a `/hosts` answer is larger than the cap, the result is `ResponseTooLarge`.

## Authentication and compression

- The client finds the token in the same sequence as the `yt` CLI: `YT_TOKEN`, then `YT_TOKEN_PATH`, then `~/.yt/token`. The client trims the token, because `echo token > ~/.yt/token` adds a newline, and a token with a newline does not authenticate.
- The `gzip` feature of `ureq` is on, and thus each request sends `Accept-Encoding: gzip`. A table read of 67.7 MiB came back as 400 KiB on the wire. `tests/request_shape.rs` does a check of the header.
- The proxy accepts a request body in gzip (`Content-Encoding: gzip`). The client does not compress the data that it uploads, because compression adds a dependency to the musl workers. A person must make that decision.
- A local cluster accepts all tokens. The lookup of the token file has unit tests.

### Redirects

- A heavy read through a control proxy gets a `307` to a heavy proxy on a different host ([Where a heavy command goes](#where-a-heavy-command-goes)). `ureq` removes `Authorization` on that redirect (`RedirectAuthHeaders::Never`), and the result is `cluster error 111: Client is missing credentials`. `redirect_auth_headers(RedirectAuthHeaders::SameHost)` does not apply to a redirect to a different host.
- `ureq` goes to the target of no redirect (`max_redirects(0)` on each transport). The client makes the decision:
  - Same origin: the client goes to the target and sends the token.
  - Different origin (scheme, host or port), with a token: the client refuses with `ClientError::Redirected`, which gives the target.
  - Different origin, no token, with data: the client refuses with `RedirectRefusal::Payload`.
  - Different origin, no token, no data (also with `Content-Length: 0`): the client goes to the target.
  - A body that the client cannot send again (the reader of `Transport::upload`: `write_table_rows`, `raw_command_upload`): the client refuses for all origins. If the client sends the request to the target, the request writes no rows and returns `Ok(())`.
  - More hops than `MAX_REDIRECTS`: the client refuses the chain as a loop.

- The client keeps the method and the body on each hop, for all statuses. 307 and 308 make this necessary, and the verb of a v4 command is fixed. Thus a `POST create` with no body goes to the target of a `301` from a balancer. A `write_table` to the same origin sends its rows again.
- All hops of the chain use the one deadline of the command. With a new `timeout_global` for each hop, a command can continue for `(MAX_REDIRECTS + 1)×` the requested time. For an `exists` with the default of two minutes, that time is 22 minutes.
- The client resolves `Location` against the address of the request (RFC 3986 §4.2). A reference with no path (`?path=…`, `#frag`) keeps the path of the request (§5.3).
- The tests are in `crates/ytsaurus-client/tests/redirect_credentials.rs` and run offline, because a local cluster redirects nothing. A stub must read the full request (head and body, with `Content-Length` or chunked) before it answers, as `request_shape.rs` does. If the stub does not, `ureq` reports a broken pipe. With a small body, the error does not occur on macOS, but it occurs on a Linux runner.
- The `HEAVY` list in `http.rs` controls two decisions: if a refusal says "go to a heavy proxy", and which commands `BatchRequest::raw` refuses by policy. The list has the commands that the crate sends to a heavy proxy (`Repeatable::Heavy`), and `read_blob_table`, which only `raw_command_streaming` sends. Each command in the list is `isHeavy` in [`driver.cpp`](https://github.com/ytsaurus/ytsaurus/blob/main/yt/yt/client/driver/driver.cpp): `REGISTER_ALL(TLookupRowsCommand, "lookup_rows", Tabular, Tabular, false, true)`, `select_rows` `(Null, Tabular, false, true)`, and the v4 commands `insert_rows` and `delete_rows` `(Tabular, Structured, true, true)`. The list is not the full registry: `get_job_spec` is also `isHeavy`.

  A unit test (`a_command_goes_to_a_heavy_proxy_exactly_when_it_is_on_the_heavy_list`) sends each command that has a model in the client through a stub control proxy. The test does not pass if the routing and `HEAVY` disagree in one of the two directions.

### TLS

- The default trust is the Mozilla bundle, `webpki-roots`, through the `rustls` feature of `ureq`. A host name with no scheme in `YT_PROXY` means `https://`. Behind a corporate CA, the connection gave `invalid peer certificate: UnknownIssuer`, while `curl` (with the trust store of the OS) connected.
- `YT_CA_BUNDLE` gives the path of a PEM file. The `platform-verifier` feature trusts the store of the OS. When the two are set, the bundle has priority. The client refuses a bundle with no certificates, and the error gives the name of the file. Verified on a real installation with a self-signed chain of three certificates ([#29](https://github.com/sshaplygin/ytsaurus-rs/issues/29)). A local cluster uses plain HTTP.
- `ureq::tls::parse_pem` only divides the file into blocks and decodes base64, and it does not validate its `Certificate`. `add_parsable_certificates` of `rustls` discards the blocks that it cannot parse and gives no error. As a result, a PKCS#7 `.p7b` file with a `BEGIN CERTIFICATE` label gave an empty root store and `UnknownIssuer`. `http::is_x509` does a check of the DER skeleton (`SEQUENCE { SEQUENCE, SEQUENCE, BIT STRING }` and the head of the `TBSCertificate`), and the client refuses the file if one block is incorrect. A `ContentInfo` does not pass at its first member, which is an OBJECT IDENTIFIER in the position of the `tbsCertificate` sequence.
- The client calls `stat` on the bundle before it opens the file. A FIFO blocks with no time limit, and `Client::new` cannot return an error.
- A rejected certificate is an `ureq::Error::Io` (`InvalidData`) that wraps a `rustls::Error`. Its text is `invalid peer certificate: <CertificateError>`. When the client tried again as for a transport error, the error used five requests in approximately 15 seconds. `UnknownIssuer` and the name mismatch are a result of only the roots and the URL of this client. The client does not try again for them.
- The code must compare the rendered text, not the name of the variant. `Display for CertificateError` writes a sentence for the variants that have a context, and the `Debug` text for the other variants. Thus `UnknownIssuer` shows as its name, and a hostname mismatch shows as `certificate not valid for name "…"; certificate is only valid for …`. The webpki verifier makes only `NotValidForNameContext`, and thus `NotValidForName` alone agrees with nothing in the default build. The list has the two texts.
- The client tries again for the other certificate errors. `rustls-platform-verifier` maps a revocation lookup with an error, or a trust store that it cannot read, to `Other(…)` with the same prefix. `Expired` or `Revoked` applies to one member of the fleet, and a certificate rotation in progress can renew the certificate of that member.

## The operation lifecycle

Observed:

- `abort_operation` has the parameters `operation_id` and an optional `abort_message`. The cluster adds the message to the error document below `Operation aborted by user request`. The answer is `{}` after approximately 350 ms, and at that time the operation is `aborted`. No request showed the state `aborting`.
- `abort_operation` is not idempotent. The scheduler removes the operation when it accepts the first abort, and then its answer is code 200, `No such operation`. While the scheduler keeps an operation that completed without an abort, a client can abort that operation.
- An abort must not have a mutation ID. The mutation cache of the master does not include scheduler commands, and the answer to a retry with the flag is `No such operation`. The command is `Repeatable::Never`.

### Suspend, resume, complete, update

Observed:

- `suspend_operation` is idempotent (the second answer is also `{}`). Because it is idempotent, the client sends it again without a mutation ID. The state stays `running`. The cluster sets a different attribute, `suspended`, which `Client::operation_suspended` reads. If the caller polls only `operation_state`, it does not find a pause.
- `resume_operation` on an operation that is not suspended: code 201, `Operation is in "running" state`.
- A second `complete_operation`: code 200, `No such operation`. `complete_operation` stops the operation with the state `completed`. Thus the cluster publishes the output, and a launcher that waits gets a result with no error.
- After the scheduler removes the operation, the answer to all four commands is `No such operation`.
- `update_operation_parameters` assigns values, and thus the client can send it again with no condition. Its parameters are in the header: the registry declares its input as `null`, although the command reference says "structured". Its answer has Content-Length: 0. A top-level `{weight=2.5}` goes to each pool tree, at `runtime_parameters/scheduling_options_per_pool_tree/<tree>/weight`. An empty `parameters={}` gets 200 and changes nothing, and the client refuses it.

### Finding an operation again

Observed:

- `get_operation` accepts `operation_alias` only with `include_runtime=%true`. Without it, the error is *"Operation alias cannot be resolved without using runtime information"*. For a stale alias, the cluster then looks in `//sys/operations_archive/operation_aliases`, which a local cluster does not have. The `alias` field of the specification sets an alias, and its value must start with `*`.
- `attributes=[]` gets `{}`. A request without `attributes` gets all attributes: 119 KB for a vanilla operation with one job, most of which is the specification and the progress.
- The answer to `list_operations` is a flat document with many keys: `{operations=[…]; incomplete=%false; pool_tree_counts={}; …; failed_jobs_count=0}`. `progress` has `job_statistics` and also `job_statistics_v2`.
- The answer to `list_operation_events` is a list with no envelope. The list is empty without an operations archive, as on a local cluster. Only the empty list was observed. The parser also reads `{events=[…]}` and refuses other shapes.
- A sorted merge is possible without `merge_by`. A merge with `mode=sorted` of two tables sorted by `host` completes, and the output has `sorted_by=[host]`.
- The answer to `get_job` has no envelope and has `job_id`. The answer to `list_jobs` has the envelope `{jobs=[…]}` and has `id`. One parser reads the two forms.
- `get_job_input` gives no answer for a vanilla job: zero bytes in 30 s.
- A Cypress read below `//sys/operations` returned `has no child with key` for the ID of an operation that the cluster has. `get_operation` finds that operation.

## Appending to a table

Observed:

- `<append=%true>` is an attribute of the path: `{path=<append=%true>"//tmp/t"}`. **When `append` is a sibling parameter, the cluster ignores it and replaces the table, and the answer is 200.** `TablePath` makes the attribute, and a wire-level test does a check of the shape.
- A path with no attribute and a path with `<append=%false>` replace the table.
- The cluster must have the table before the append. If it does not, the error is `Error getting basic attributes of user objects`.
- A sorted table stays sorted: the cluster refuses a key that is smaller than the last key with error 301, `Sort order violation: [0#9] > [0#1]`.
- A client that writes a table again in `k` parts sends `(k+1)/2` times the rows: 6.5× for 12 parts ([benchmarking.md](benchmarking.md)).
- An append gets a shared lock, and a write that replaces the table gets an exclusive lock. Four concurrent appends all write their rows. Of four concurrent writes that replace the table, one writes the table and three get `Cannot take "exclusive" lock`.
- An append of zero rows changes nothing. A write of zero rows truncates the table.
- A reader does not get a part of an append: `@row_count` changes when the upload transaction commits.

## Selecting columns and rows on a path

`columns` and `ranges` are also attributes of the path. All these facts were observed, and `examples/rich_path.rs` does a check of them.

- **The cluster ignores a read selection on a write and replaces the full table, and the answer is 200.** This occurs for the two forms: `write_table_rows("//tmp/t[#0:#2]", rows)`, and `ranges` as a typed attribute (one row replaced three rows). `TablePath::write_refusal` refuses the two forms.
- An unknown name in `columns` gets 200, and no row has the key.
- `columns=[]` gets 200 and one empty map for each row, and it operates together with a range. `<columns=[];ranges=[{lower_limit={row_index=0}; upper_limit={row_index=2}}]>` gave two empty maps, and the same range with `key` bounds gave three. `columns=[]` counts the rows of a range and transfers no column bytes, which `@row_count` cannot do. Thus the client sends it.
- The cluster changes a negative `row_index` to 0. `{lower_limit={row_index=-5}}` returned all five rows of a five-row table, and `-5..2` returned rows 0 and 1. `-5..0` (empty because `upper_limit=0`) and `{upper_limit={row_index=-2}}` returned no rows. The client refuses negative bounds, although the cluster accepts them.
- A range with its lower limit after its upper limit gets 200 and no rows, for the two selectors (`{lower_limit={row_index=5};upper_limit={row_index=3}}`, `{lower_limit={key=[3]};upper_limit={key=[1]}}`). The client refuses the two.
- The client sends `path` as a YSON string node, with the attributes out of the string: `<columns=[n]>"//tmp/t{k}"`. A `curl` request with JSON parameters sends the flat text `<columns=[n]>//tmp/t{k}`, where `{k}` of the string overrides the attribute. `-H 'X-YT-Header-Format: <format=text>yson'` and `{path=<columns=["n"]>"//tmp/t{k}";output_format=json}` give the shape that the client sends.
- When the attribute and the string give the same type of selection, the attribute has priority, with a 200 and no message. Selections of different types apply together. On a table `k,n`, with the YSON shape:

  | Sent | Read |
  | --- | --- |
  | `<columns=["n"]>"//tmp/t{k}"` | column `n` |
  | `<ranges=[…0:2]>"//tmp/t[#3:#5]"` | rows 0–1 |
  | `<columns=["k"]>"<columns=["n"]>//tmp/t"` | column `k` |
  | `<columns=["n"]>"//tmp/t[#3:#5]"` | rows 3–4, only `n` |
  | `<ranges=[…0:2]>"//tmp/t{k}"` | rows 0–1, only `k` |
  | `"<columns=["n"]>//tmp/t"` | column `n` |
  | `<ranges=[…0:2]>"<columns=["n"]>//tmp/t"` | rows 0–1, only `n` |

  No combination in the YSON shape gets a 400. The client refuses a selection type that occurs two times, and it sends a pair of different types. It also refuses a string that starts with `<…>`, because it cannot parse the attribute of that string. Flat text with two `<…>` blocks gets 400, *does not start with a valid root-designator*.
- A `uint64` key column accepts `{exact={key=[42]}}` and `{exact={key=[42u]}}` with the same result. For ranges, the largest value of `Key::from(i64)` is `i64::MAX`: the row with the key `18446744073709551615u` came back only through `yson_build::uint`.
- `key` compares the full key of the row, one component at a time. When all compared components are equal, the shorter tuple is the smaller. `key_bound` truncates the key of the row to the length of the bound, and thus each row with that prefix compares as equal. On a table with the key `(host, path)` and the rows `(a,/x) (a,/y) (b,/x) (b,/y) (c,/x)`:

  | Sent | Rows back |
  | --- | --- |
  | `{key=[a]}` … `{key=[b]}` | `(a,/x) (a,/y)` |
  | `{key=[a]}` … `{key_bound=["<=";[b]]}` | `(a,/x) (a,/y) (b,/x) (b,/y)` |
  | `{key_bound=[">";[a]]}` | `(b,/x) (b,/y) (c,/x)` |
  | `{exact={key=[a]}}` | `(a,/x) (a,/y)` |

  The difference between `a..b` and `a..=b` is a full prefix group, and `>` on a prefix does not include the rows of that prefix.
- The cluster accepts a range with `key` on one side and `key_bound` on the other side. The documentation does not give this. `keys(a..=b)` sends such a range.

## Tracing

The facts in this section were read from the source of the cluster, because the HTTP reference does not give them. They were also observed through `X-YT-Trace-Id` of the response, which contains the adopted trace ID.

- The proxy joins the trace of a caller through the W3C `traceparent` header, `00-<32 hex trace>-<16 hex span>-<2 hex flags>`. `TryParseTraceParent` in `yt/yt/core/http/helpers.cpp` parses the header. The flags are bit 0 for sampled and bit 1 for debug.
- All three official clients send the header: `FormatTraceParentHeader` in C++ (with the fixed value `00-…-01`), `injectTracing` in Go, and `generate_traceparent` in Python (on each request, with its own ID).
- The proxy accepts a header without the version (`4bf92f35…-00f067aa0ba902b7-01`, as the Go SDK sends it), and it accepts uppercase hex. This client parses the two forms, and it sends lowercase hex in four groups.
- The proxy ignores a malformed header (200, with a trace ID that the proxy made). `TraceContext::parse` refuses a malformed header.
- The GUID of the cluster is the four 32-bit groups of the trace ID, with dashes between them and without leading zeros. A group of all zeros keeps one digit. `TraceContext::yt_trace_id` makes the same text. Its test cases are:

  | Sent in `traceparent` | Echoed in `X-YT-Trace-Id` |
  | --- | --- |
  | `4bf92f3577b34da6a3ce929d0e0e4736` | `4bf92f35-77b34da6-a3ce929d-e0e4736` |
  | `00000001000000020000000300000004` | `1-2-3-4` |
  | `00000000000000010000000000000002` | `0-1-0-2` |

- The documented method to find a request in the proxy log is `X-YT-Correlation-Id` (request) and `X-YT-Request-Id` / `X-YT-Proxy` (response). The client does not send the request header and does not read the response headers, because no method returns response headers.

## Where a heavy command goes

Observed on a real installation ([#30](https://github.com/sshaplygin/ytsaurus-rs/issues/30)).

- A control proxy does not serve heavy requests. The rule is `TContext::TryRedirectHeavyRequests` in [`yt/yt/server/http_proxy/context.cpp`](https://github.com/ytsaurus/ytsaurus/blob/main/yt/yt/server/http_proxy/context.cpp):

  | Request | Answer |
  | --- | --- |
  | heavy with input data: `write_table`, `write_file`, `lookup_rows`, `insert_rows`, `delete_rows` | 503 + `Retry-After: 60`, `Control proxy may not serve heavy requests with input data` |
  | heavy without input data: `read_table`, `read_file`, `get_job_input`, `get_job_stderr`, `select_rows` | 307 to a heavy proxy |
  | heavy read, no heavy proxy available | 503, `There are no data proxies available` |
  | each of them with `X-YT-Suppress-Redirect` | The control proxy serves the request. |

  The `inDataType` column of the registry divides the commands into the two groups. For the four commands of dynamic tables, this fact was read from the source, not observed.
- Only the error string was observed, because `ClientError::Cluster` renders `{command}: cluster error {code}: {message}` without the status. The statuses are from the source.
- The documentation gives each half of the rule. The [`/hosts` section](https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference#hosts) says "When you try to execute a heavy command, light proxies return code 503". The [return-code table](https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference#return_codes) says "307 — Redirecting heavy queries from light to heavy proxies".
- Only the role `control` refuses heavy requests: `TCoordinator::CanHandleHeavyRequests` is `Role != "control"`, and thus the role `default` serves heavy commands.
- A balancer is in front of the control proxies, and thus each upload through the balancer goes to a control proxy. With an address from `/hosts` in `YT_PROXY`, the same examples passed.

### `/hosts`

- The answer to `/hosts` is a JSON list of host names with no scheme, `["n0008-sas.cluster-name", …]` ([HTTP proxy guide](https://ytsaurus.tech/docs/en/user-guide/proxy/http#upload)). The list is "ordered by load … the very first proxy in the resulting list is the least loaded" ([reference](https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference#hosts)). `TCoordinator::ListProxies` shuffles the better half. The names have no scheme and usually no port: the scheme and the port are those of the configured address.
- The documentation does not give the default role, `data`. The default is `default_role_filter`, a parameter of the coordinator configuration. `TCoordinatorConfig::Register` sets its default to `NApi::DefaultHttpProxyRole`, which is `"data"` in [`yt/yt/client/api/public.h`](https://github.com/ytsaurus/ytsaurus/blob/main/yt/yt/client/api/public.h). An operator can change the default, and the client validates the answer that it gets. `?role=`, `/hosts/all` (the only form that lists banned and dead proxies) and the plain-text form (only with `Accept: text/plain` and no other value) are known only from the source.
- The [proxy guide](https://ytsaurus.tech/docs/en/user-guide/proxy/http#upload) says: "A good strategy is to re-query the `/hosts` list every minute or every few queries and change the current proxy to which queries are made." The client keeps the answer as a pool (`Transport::base_for`). Each heavy command selects a member of the pool at random. If the age of the answer is more than `with_host_list_refresh_interval` (one minute by default), the command first asks for the list again. `THostManager` of the C++ client does the same. When a refresh gets an error, the client keeps the answer that it has for one more interval. An empty answer also expires after one interval.
- When a heavy command gets an error, the client removes the host of that command from the pool. On a cluster with different roles, a request to the configured address goes to a control proxy ([#30](https://github.com/sshaplygin/ytsaurus-rs/issues/30)). Thus the client uses the configured address only when the pool is empty, for `HOSTS_RETRY_AFTER`. A refresh puts the removed hosts back.

  The removal uses `retry::attributable_to_the_host`, not `worth_asking_again`. The two predicates are different for a rejected certificate, and `NotValidForName` applies to one host (reasoning). When a proxy refuses heavy work because of its role, the host is also the cause, and `is_retriable` cannot show that. Thus there are three predicates.
- An empty list or no list means that the configured address serves all commands. The client does not ask a loopback cluster, because that cluster publishes an address behind the port mapping or the tunnel (reasoning: no `/hosts` answer of a local cluster was recorded).

### Which names from `/hosts` are used

The documentation does not say which hosts can get the token (`Authorization: OAuth`). The default rule accepts a name in the same domain as the configured address, and uses the scheme and the port of that address. The name must have no `://`, `/`, `@` or whitespace, and it can have brackets only around an IPv6 literal (`ureq` 3.3 passes `[not.an.ip]` to the resolver).

- The domain rule is a guard against typing errors. A party that can change the `/hosts` answer can also read the token. Without a public-suffix list, the rule trusts each tenant of a hosting platform. `Client::with_heavy_proxies_in` is a boundary. `Client::with_heavy_proxies_anywhere` removes the rule.
- A configured name with no dot (`YT_PROXY=hume`) must be a label of the discovered name, but not the leftmost label, as in `["n0008-sas.hume.yt.example.net"]`. `YT_PROXY_SUFFIX` is necessary for such a name, because `https://hume` resolves only with a search list of the resolver.
- `with_heavy_proxies_under` adds named domains to the configured domain. The `/hosts` answer of a managed installation had 79 heavy proxies in a different zone, and the default rule refused all of them.
- The Go SDK does not filter `/hosts`: `listHeavyProxies` returns the list with no change, and `proxy_set.go` adds each name. `with_heavy_proxies_anywhere` gives the same behavior.
- The examples use only `Client::from_env`. Thus the settings of one cluster have environment variables, which have no effect when they are not set: `YT_PROXY_SUFFIX`, `YT_HEAVY_PROXY_DOMAINS`, `YT_HEAVY_PROXIES_ANYWHERE`, `YT_FILE_CACHE`.

## Connections

- The client must read each response body. If it does not, `ureq` does not put the connection back in its pool. When the client ignored the answers, some seconds of table writes left 11 623 sockets in `TIME_WAIT`. When the client read and discarded the answers, `write_table_rows` used 23 % less time at a thousand rows ([benchmarking.md](benchmarking.md#a-different-question-what-the-client-costs)).

## Jobs, listed and read

Observed:

- The cluster also keeps the stderr of jobs that completed without an error, and no setting in the specification is necessary.
- The answer to `list_jobs` is an empty list after the controller agent removes the jobs of an operation that completed. A local cluster has no job archive (`get_job_stderr` for such a job says `Job archive is unavailable`). Thus the client must read the jobs immediately after `wait_for_operation`.
- `list_jobs(op, None, limit)` lists the jobs of all states. The error report of an operation sends `Some("failed")`.

## Streaming table I/O

- The proxy accepts a chunked request body for `write_table`, and thus a client can write a table from a `Read`.
- By default, `ureq` 3.3 sets a limit of 10 MB for `read_to_vec` and sets no limit for a reader. The buffered path applies its own limit ([Response size limits](#response-size-limits)), and the streaming path applies no limit.
- `ureq` 3.3 gives no access to trailers (found in its source). Thus the client cannot read the `X-YT-Error` trailer for an error in the middle of a stream. As an alternative, `read_table` makes sure that the data is complete, and a truncated stream gives an error in the decoder.
- Measured: a write of 64 MiB from a generator and a streaming read of the same data used 1.0 MiB of peak RSS. `read_table` on the same table used 70.9 MiB.

## Dynamic tables over HTTP

The commands are `lookup_rows`, `select_rows`, `insert_rows` and `delete_rows`, through `Client::*_rows_dynamic`. Observed on `ghcr.io/ytsaurus/local:stable` 25.4.260522002. The codes are the top-level `X-YT-Error` codes, as `ClientError::Cluster` has them:

| Case | lookup | select | insert | delete |
| --- | --- | --- | --- | --- |
| missing table | 1 | 1 | 1 | 1 |
| static table, `is not dynamic` | 1 | 1 | 1 | 1 |
| unmounted table | 1702 | 1702 | 1 at commit, `Error committing transaction` with `has no mounted tablets` in it | 1, same |
| ordered table | 1, no key column | answered | answered | 1, `is not sorted` |
| `transaction_id` of a non-sticky master transaction | 11000 | 11000 | 11000 | 11000 |
| `transaction_id` of a tablet transaction started with `sticky=%true` on the same proxy | answered | answered | answered | answered |

- The columns come back in the sequence of the schema, or in the sequence of the request. The table had the schema key, z, a. The answer to a lookup and to `select *` was `{key;z;a}`, and the answer to `select z, a, key` was `{z;a;key}`. HTTP and RPC gave the same answers (local cluster, same version). The answer to a lookup with `columns` z, a, key was `{z;a;key}`, and with `columns` a, z it was `{a;z}`, on the two transports (local cluster, `ghcr.io/ytsaurus/local:stable`, version not recorded).
- For a missing table, the answer is `Error getting mount info`, code 1. The 500 (`RESOLVE_ERROR`) is only in `inner_errors`.
- A query that the cluster cannot parse gets code 1, `Error while parsing query`. An `insert_rows` with a value of an incorrect type gets code 1. A lookup key of an incorrect type gets 307.
- The 11000 (`Sticky transaction … is not found, …; consider using RPC API instead`) is from the sticky transaction pool of the proxy. That pool is the only place where `TTabletReadCommandBase::GetClientBase` and `TTabletWriteCommandBase::GetTransaction` (`yt/yt/client/driver/command-inl.h`) look for `transaction_id`. `start_transaction` registers a sticky transaction in the pool of the proxy that answered it, and it detaches a transaction that is not sticky. Each transaction type but master is sticky, and a master transaction is sticky only with `sticky=%true` (`transaction_commands.cpp`). `Client::start_transaction` does not ask for `sticky`, and thus the pool does not have its ID.

  The same 11000 is the answer to `explain_query`, `lock_rows`, `push_queue_producer`, `advance_queue_consumer` and `advance_consumer` in such a transaction (same version, local cluster). A write with a `transaction_id` that the pool holds joins that transaction and does not commit it (`ShouldCommitTransaction`, `command-inl.h`).

### Partial rows, atomicity and the select limit

Observed on a local cluster, 25.4.260522002, through `TableClient` on the two transports, unless a list item says a different thing. The driver sources are at `b335ac71193e69d9e943a4d8d7dc971121331e8c`, in `yt/yt/client/driver`.

- A row of a sorted table can give no value for a column. With no `update` parameter or with `update=%false`, `insert_rows` through HTTP then sets the column to null. With `update=%true`, it keeps the stored value. `ModifyRows` through RPC with `RMT_WRITE` keeps the stored value. An explicit null sets the column to null on the two transports. The driver registers `update` with the default `false` and parses with `SetTreatMissingAsNull(!Update)` (`table_commands.cpp:1145-1146, 1190`).
- On an ordered table, the two transports store null for a column that the row does not give. For an ordered table, HTTP refuses `update=%true` with code 1, `Cannot use "update" mode for ordered tables` (`table_commands.cpp:1174-1176`). RPC accepts the row.
- `output_row_limit` on `select_rows` is an upper limit, not a `LIMIT`. A result with more rows gets code 1710, `Query terminated prematurely due to excessive output`, and returns no rows, on the two transports. A limit of 10 on 10 rows returns the rows. `LIMIT N` in the query text truncates the result.

  With `fail_on_incomplete_result=%false`, the answer is the first N rows, on the two transports. A limit of 3 on 10 rows returned the keys 1, 2, 3, and with `where key > 5` it returned the keys 6, 7, 8. `%true` gives the same error as no value.

  Through raw HTTP, `input_row_limit=3` gives an error in the same manner, with 1709, `Query terminated prematurely due to excessive input`. With `fail_on_incomplete_result=%false`, the answer is 200 with 3 rows. Thus the one flag applies to the two limits (`yt/yt/ytlib/api/native/client_dynamic_tables_impl.cpp:2171-2185`). Upstream gives the codes the names `QueryInputRowCountLimitExceeded` (1709) and `QueryOutputRowCountLimitExceeded` (1710) (`yt/yt/client/tablet_client/public.h:64-65`).
- A limit that is not set has the default of the proxy, `default_input_row_limit` or `default_output_row_limit`. Each default is 1 000 000 in the configuration of upstream (`yt/yt/ytlib/api/native/config.cpp:284-289`, applied at `client_dynamic_tables_impl.cpp:1858-1861`). Read from the source, not observed.
- A select that `fail_on_incomplete_result=%false` truncated shows this only in its query statistics, as `incomplete_input` or `incomplete_output`. HTTP returns the statistics in `X-YT-Response-Parameters` only with `enable_statistics=%true` (`table_commands.cpp:930, 1073-1076`, and `yt/yt/client/query_client/query_statistics.cpp:316`). `output_row_limit=3` on 10 rows returned 200 with `"incomplete_input"=%false;"incomplete_output"=%true` and `"rows_written"=3`, and a limit of 10 returned `"incomplete_output"=%false`. Without `enable_statistics`, the answer did not have the header. RPC fills `TRspSelectRows.statistics` on each answer (`yt/yt/server/lib/rpc_proxy/api_service_impl_dynamic_tables.cpp:1102`, and `yt/yt_proto/yt/client/api/rpc_proxy/proto/api_service.proto:707, 794`). This RPC fact was read from the source, not observed.
- A table with `atomicity=none` accepts writes only from a transaction with the atomicity `none`. A write in a `full` transaction gets an error at the commit with code 1, `Invalid atomicity mode: "full" instead of "none"`. `insert_rows` and `delete_rows` through HTTP have an `atomicity` parameter. The driver uses the parameter for the transaction that it starts when the request has no `transaction_id` (`TTabletWriteCommandBase`, `command-inl.h:331-369`, and `TDeleteRowsOptions`, `command.h:258-272`). It ignores the parameter with a `transaction_id`. A write through RPC has the atomicity of its tablet transaction. The cluster accepted the rows that `TableClient` wrote and deleted with `Atomicity::None` through HTTP, through RPC, and in an RPC transaction that started with `Atomicity::None`.
- Through RPC, a missing table is also code 1, and the 500 is nested deeper. `TableClient` reported the codes `[1, 1, 1, 500, 500]` through HTTP and `[1, 1, 1, 1, 500, 500]` through RPC.

### `any` columns

A column of the type `any` stores only `Any` or `Null` (observed on a local cluster, 25.4.260522002). The sources are at `b335ac71193e69d9e943a4d8d7dc971121331e8c`.

- Through RPC, the cluster refuses a typed scalar (`Int64`, `String`, `Boolean`, `Composite`) in an `any` column with 307. `ModifyRows` of the proxy does not read the schema (`yt/yt/server/lib/rpc_proxy/api_service_impl_dynamic_tables.cpp:1308-1419`). The native transaction does a check of each row against the schema (`yt/yt/ytlib/api/native/transaction.cpp:878`), and in that check an `any` column accepts only `Any` (`yt/yt/client/table_client/unversioned_row.cpp:1088-1091`). The cluster validates `Any` bytes and stores them as the client sent them, and thus text YSON stays text.
- Through HTTP, the cluster stores each value for an `any` column as binary YSON and keeps the sequence of the map keys. The driver wraps the value, and it uses the write schema that `insert_rows` gets from the table mount cache (`yt/yt/client/driver/table_commands.cpp:1168-1188`). The driver wraps with `EncodeUnversionedAnyValue` (`yt/yt/client/table_client/value_consumer.cpp:276-284`), and it writes nested values through a `TBufferedBinaryYsonWriter` (`table_consumer.cpp:190-208`). A top-level `#` becomes `Any("#")`, because the default of `enable_null_to_yson_entity_conversion` is true (`config.cpp:396-397`, same directory).
- Map keys of the form `@x` or `$value` are keys with no special function, and only `<...>` contains attributes. The official Python client reads `{"@type"=x}` back as that map. It reads `[<a=1>{"@a"=2}]` back as the attribute `a` on a map with the key `@a`.
- The nesting limit is 256 nodes, and the count includes the innermost node (`yt/yt/core/yson/parser_detail.h:171-177`, `public.h:72-75`). Through HTTP, a row is a node of its own. Thus `insert_rows` refuses an `any` value with a depth of 256 (`Depth limit exceeded while parsing YSON`). The official Python client also cannot read such a value through HTTP when RPC stored it (`Yson load failed`). RPC writes and reads the full value.
- With binary YSON output, `lookup_rows` and `select_rows` copy a stored `Any` into the answer with no change (`OnRaw`, `yt/yt/library/formats/unversioned_value_yson_writer.cpp:69-71`). Raw writes are on only for binary (`format.cpp:80-84`). A value that the cluster stored as text arrives as text tokens in binary rows.

## Cypress: naming and locks

Observed:

- The result of `list` is not sorted: three tables with dates came back in the sequence second, third, first.
- A truncated list (also when `max_size` truncates it) is `<incomplete=%true>[…]`, not an error. `Client::list` refuses a truncated list.
- `list` on a node that is not a map node gives error 103, `"List" method is not supported`.
- For `copy` and `move`, `force` is necessary to overwrite a node (without it, the result is error 501 `already exists`), and `recursive` is necessary to make the parent nodes. The two commands have the parameters `source_path` and `destination_path`. `link` has the parameters `target_path` and `link_path`.
- A link resolves to its target, and the attributes are those of the target: `latest/@type` is `table`, and `latest&/@type` is `link`.
- `lock` is possible only in a transaction (`A valid master transaction is required`), and the answer is `{lock_id, node_id, revision}`.
- The error for a lock conflict gives the transaction that holds the lock: error 402, `… since "exclusive" lock is taken by concurrent transaction 4-dac2-10001-eb1b`, with a `winner_transaction` attribute.
- `waitable=%true` returns a `pending` lock with `revision=0`. `#<lock_id>/@state` becomes `acquired` when the queue is empty.
- The cluster refuses an exclusive lock for a transaction that holds a snapshot lock on the same node (error 400, `already taken by same transaction`). But the waitable form stays in the queue with no time limit. `lock_waiting` has a deadline.
- The client has no model of `unlock`. The rules of `unlock` after a change of the node were not verified.

## Batched commands

`execute_batch` sends more than one light command in one request (`BatchRequest`, `Client::execute_batch`, and the example `cargo run -p ytsaurus-client --example batch`). Observed:

- Twelve `create` commands in a batch used one request and 9.16 ms. One at a time, they used 140.77 ms (measured through a TCP relay that counts). `tests/batch.rs` does a check of the request count in-process.
- The cluster discards a `transaction_id` of the envelope and gives no error, because `TExecuteBatchOptions : TMutatingOptions` has no transactional half. The cluster made the node out of the transaction, and the node stayed after the abort. The client puts `transaction_id` on each part, and `execute_batch` is on the `NO_TRANSACTION` list.
- A part with an unknown command causes an error for the full batch: HTTP 400, `Unknown command "frobnicate"`, and no results for the parts (`TRequestExecutor::Run` resolves each descriptor first).
- **The cluster ran each other part of that refused batch.** `TExecuteBatchCommand` runs all parts through `CancelableRunWithBoundedConcurrency`, and then calls `.ValueOrThrow()` on the collected list. Nothing aborts the dispatch. The sequence of the parts and `concurrency=1` do not change this:

  | Batch (the answer to each was 400, no results) | Applied |
  | --- | --- |
  | `[create a1, frobnicate]` | `a1` is in Cypress |
  | `[frobnicate, create b1]` | `b1` is in Cypress |
  | `[create c1, frobnicate, create c2]` | the two are in Cypress |
  | `concurrency=1`, `[frobnicate, create d1, create d2]` | the two are in Cypress |
  | `concurrency=1`, 8 `create` commands, then `frobnicate` | all 8 are in Cypress |

  `Client::execute_batch` reports the prefix for which it got an answer. `ClientError::BatchInterrupted` does not say that the prefix is "applied".
- A batch that the cluster refuses while it parses the parameters runs nothing. A batch that gets to execution runs all parts. The message shows which case applies. Each test request that has parts had a `create`:
  - `concurrency=0`: `Validation failed at /concurrency`, nothing applied.
  - A part without `command`, a part in which `parameters` is not a map, or `requests` that is not a list: `Error loading parameter /requests`, nothing applied.
  - No `requests`: `Missing required parameter /requests` (no parts, thus not applicable).

- The parts run in parallel: `create` and `exists` on one node got `%false`. Thus a part that uses the result of a different part must be in a second batch.
- The results come back in the sequence of the parts: the answer to a create·set·get·remove batch was `[error 501, ok, ok, error 500]`.
- When a client sends a batch again with the same mutation ID, the cluster removes duplicates for each part. Part *k* gets the ID of the batch plus *k* (`NRpc::GenerateNextBatchMutationId`, `++id.Parts32[0]`), and each volatile part gets the `retry` flag of the batch. Measured with `BatchRequest::create_table` (no `ignore_existing`):

  ```text
  first  (id)          : ["2-2e82-10191-d4fdeff4", "2-2e83-10191-b0f0b0cd"]
  replay (id, retry)   : ["2-2e82-10191-d4fdeff4", "2-2e83-10191-b0f0b0cd"]   IDENTICAL
  fresh  (new id)      : [501 "already exists", 501 "already exists"]
  ```

  **Do not use `BatchRequest::create` for a test of this behavior.** Its `ignore_existing` also returns the node IDs of the first run with a new mutation ID. The cluster calculates the ID of each part by an increment. Thus the client refuses to divide a batch that has an ID from the caller.
- A batch that the client sends again without the ID from the caller is new work, because each execution makes its own mutation IDs. The answer is the same as for the `fresh` run in the block before this item, and `remove` parts got `500`.
- The data types, not `isHeavy`, control which commands can be a part. A part with the output `tabular` or `binary`, or with the input `binary`, causes an error for the full request: `Command %Qv cannot be part of a batch since it has inappropriate output type %Qlv`. The other parts run. Such commands are 21 of the 190 commands in `GET /api/v4`, and the `HEAVY` list of the crate has 11.

  The cluster accepts `get_job_spec` (`is_heavy: true`). It also accepts `write_table` (`is_heavy: true`, input `tabular`, output `structured`) with rows in `input` of the part, which the crate refuses by policy. The cluster refuses `alter_query` and `push_queue_producer` (`is_heavy: false`), `lookup_rows` and `select_rows`. `[create x1, select_rows]` got 400 `inappropriate output type "tabular"`, and the cluster made `x1`.
- The cluster also refuses the full request for a part with a command that must have input and has no input (`Command %Qv requires input`). This applies to `insert_rows`, `write_table` and seven other commands.
- In API v4, no command that has a model in the client gives `{}` with no envelope: `create` → `{"output":{"node_id":…}}`, `set` and `remove` → `{"output":{}}`, `exists` → `{"output":{"value":false}}`. The `{}` with no envelope that the reference gives for `set` is from v3. `GET /api/v4` lists `remove` and `set` as `output_type: structured`, and `/api/v3` lists them as `null`. The parser does a check of the key: `node_id` for `create`, and `value` for `exists`, `get` and `list`.

## Control records

Control records are entities with attributes, and they are between the data rows: `table_index`, `row_index`, `range_index` (int64) and `key_switch` (boolean). A data row is a map, and thus the runtime can identify a control record and does not decode rows.

YTsaurus writes a trailing `;` in the attribute block:

```text
<\x01\x16table_index=\x02\x00;>#;
```

The operation specification enables control records:

- `job_io.control_attributes.{enable_table_index,enable_row_index,enable_range_index,enable_key_switch}`
- `mapper.enable_input_table_index` overrides `enable_table_index`.
- For a MapReduce operation, the section of the reducer is `reduce_job_io`, not `job_io`: each job type has its own section.

## Cluster gotchas

- `--spec` is YSON: `{mapper={memory_limit=536870912}}`, with `=`, `;` and `%true`. JSON gives `Unexpected token ":"`.
- `map-reduce` uses `--map-local-file` / `--reduce-local-file`, not `--local-file`.
- For binary YSON in Python, the `ytsaurus-client` and `ytsaurus-yson` packages are necessary. Without the second package, the error is `YSON bindings required`. `ytsaurus-yson` includes the compiled `library/cpp/skiff`, which is the C++ reference for `tests/skiff-cpp-interop/`.
- The cluster refuses a duplicate `mutation_id` without `retry=%true`: `Duplicate request is not marked as "retry"`.
- The answer to the commands of the file cache is a string with no envelope, not the `{path=…}` envelope. A miss is an empty string.
- A `cache_path` that the cluster does not have is also a miss. With no `//tmp/yt_wrapper`, the answer to `get_file_from_cache` is 200 and `""` (verified: the tree was removed and `cached_upload` ran again). The lookup in the cache is possible without a `create`. `upload_worker_cached` makes the directory on the miss branch.
- On a managed cache, the cluster refuses that `create` with code 901, `Access denied … "write | modify_children" … not allowed by any matching ACE` (real installation, [#32](https://github.com/sshaplygin/ytsaurus-rs/issues/32)). After a 901 on a write of the cache (the directory, the staging node, `put_file_to_cache`), `upload_worker_cached` uploads below `//tmp` and gives a warning that names `Client::with_file_cache`. Each other error stops the upload with that error. No run of the two branches was against a cluster that denies access. `crates/ytsaurus-client/tests/file_cache.rs` simulates the refusals in-process.
- `CachedFile::cached` tells which node the caller holds. `uploaded` is true for a file that this call put in the shared file cache, and it is also true for the `//tmp` fallback. Thus a caller that removes each node for which `uploaded` is true also removes shared entries of the cache. The fallback has the ACL of `//tmp`, no expiration time, and a name that is unique but that a person can predict. Thus a different tenant that lists `//tmp` can write the worker again before the job starts it. `with_file_cache` on your own directory is the better alternative.
- A managed cache gives a usual user only `read` (`check_permission` on `//tmp/yt_wrapper/file_storage/new_cache`: `read allow`, and `write`, `remove`, `create` deny). As a result, the step of `cached_upload` that clears the cache got 901. The example has its own cache adjacent to `BASE`, and each run removes `BASE`. `YT_FILE_CACHE` overrides the cache of the example.
- The name of a cached file is its hash. `file_paths` must refer to the file as `<file_name="my_job">//tmp/.../ab/cdef…`. If it does not, the command of the job finds nothing to run.
- Two operations that write one output table compete for an exclusive lock. The operation that does not get the lock gets an error during preparation. Thus concurrent operations must have different output tables.
- A column value cannot have attributes: `Table values cannot have top-level attributes`.
- The cluster encodes rows again when it stores them: an upload of 309 676 bytes came back as 309 688 bytes. Thus a test must compare data that it read back with other data that it read back.
- `stderr_size` from `list_jobs` is only a hint: the cluster reported some hundreds of bytes as `1`. The client gets stderr for each value of `stderr_size`.
- The cluster reports a Rust panic as `Process terminated by signal 6` (`panic = "abort"`). The panic message is in the stderr of the job, which `wait_for_operation` gets.
- The outer message of a job error is a category (`User job failed`), and the cause is at the bottom of `inner_errors`. The two `ClientError` paths join the outer message and the innermost message into one text.
- The key of a v4 answer is the name of the item that the command returns. Thus each command of which the client reads the result must have a call site.
- A test must not assert on the rendered text of a generated value. The text YSON writer writes a string without quotation marks in one condition (`ser::is_safe_unquoted`). In that condition, the first byte is a letter or `_`, and the other bytes are alphanumeric or `_-.`. Thus the first hex digit of a mutation ID controls if the ID is unquoted (`ebd6e011-…`) or quoted (`3f2a1b-…`). Of 100 000 IDs, 39.8 % were unquoted, and a test that looked for `mutation_id="…"` did not pass in two runs of five. A test must decode `X-YT-Parameters` and compare the values (`tests::sent_parameters`). A fixed literal, for example `transaction_id="3-5d231-…"`, is safe, and the cluster accepts the two forms.
