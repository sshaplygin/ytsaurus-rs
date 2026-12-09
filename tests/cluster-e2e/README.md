# End-to-end tests

The end-to-end tests have three layers. The fixture check runs in each CI
run. The checks that use Docker run after a push to `main` (a merged pull
request is also a push).

| | Runs in CI | Cluster necessary | Subject of the check |
| --- | --- | --- | --- |
| [`crates/ytsaurus-job/tests/cat_e2e.rs`](../../crates/ytsaurus-job/tests/cat_e2e.rs) | each run | no | The compiled worker processes the byte stream of a cluster correctly. |
| [`run_e2e.sh`](run_e2e.sh) | after a push to `main` | yes | The subject of `cat_e2e.rs`, and the scheduler, the operation specification and re-encoding |
| [`rpc_e2e`](../../crates/ytsaurus-rpc/examples/rpc_e2e.rs) | after a push to `main` | yes | RPC proxy transactions, reads and writes of dynamic tables |

The fixtures of the offline test come from a cluster. `cat_input.bin` is the
stream that a job got on fd 0.

## Offline test (runs automatically)

Run the offline test:

```sh
cargo test -p ytsaurus-job --test cat_e2e
```

The test runs the compiled `cat` binary as the cluster runs it. The input is
on fd 0, output table 0 is on fd 1, and output table 1 is on fd 4. Shell
redirection connects these descriptors. The test compares the output of the
binary with the golden bytes. The test covers these items:

- Descriptor numbers
- Control records
- Table routing
- Byte-exact pass-through of data that is not UTF-8
- Empty input
- A truncated stream, which stops the job with an error.

## Cluster test

Run these commands in sequence:

```sh
uv pip install --system ytsaurus-client ytsaurus-yson   # both: binary YSON needs the bindings
tests/cluster-e2e/run_local_cluster.sh              # HTTP :8000, RPC :8011, UI :8001
tests/cluster-e2e/run_e2e.sh
cargo run -p ytsaurus-rpc --example rpc_e2e
tests/cluster-e2e/run_local_cluster.sh --stop
```

`run_e2e.sh` does three checks:

1. It uploads the table payloads and runs `cat` as a map operation. It makes
   sure that the output table, when read, is identical to the input.
2. It does the first check again with two input tables and two output tables.
   This is a check of table switches.
3. It runs a `wordcount` MapReduce operation and compares the output with a
   result that a person calculated.

The script compares the read output with the read input, because the cluster
encodes rows again when it gets them.

[`examples/client_e2e.rs`](../../crates/ytsaurus-client/examples/client_e2e.rs)
does the same three checks without Python. Run these commands:

```sh
export YT_PROXY=http://localhost:8000
scripts/build-worker.sh cat wordcount
cargo run -p ytsaurus-client --example client_e2e
```

Each command that the script sends has a `Client` method:

- `remove --recursive --force` is `remove_tree`.
- `create --recursive` is `create`.
- `write-table --format '<format=binary>yson'` is `write_table`.

The specification builders have `enable_input_table_index` and
`enable_key_switch` in `reduce_job_io`. `yt map --dst` makes destination
tables, but the client does not. Thus a destination with a typing error is an
error, and the example makes the destination tables. The project keeps the
two tests. `client_e2e` uses no Python. `run_e2e.sh` examines the output of
the worker with a different implementation, the official Python client.

### Dynamic Skiff map

[`crates/ytsaurus-job/tests/skiff_cat_e2e.rs`](../../crates/ytsaurus-job/tests/skiff_cat_e2e.rs)
runs the compiled `skiff_cat` worker offline with `string32` data that is not
UTF-8. When the local cluster is in operation, run the check that uses the
client:

```sh
./scripts/build-worker.sh skiff_cat
YT_PROXY=http://localhost:8000 cargo run -p ytsaurus-client --example skiff_launch
```

The example does these steps:

1. It writes a Skiff stream through `write_table_with_format`.
2. It runs a map that has Skiff as the mapper format.
3. It reads the output through `read_table_with_format`.
4. It compares the two rows element by element (also `[0, 0xff, b'x']`, which
   is not UTF-8).
5. It makes sure that no other rows came.

The example is not in CI and has no captured fixture. This is the output of a
run on a managed multi-node installation on 2026-08-09:

```text
operation f532b7b6-7f7d2064-3f403e8-66d783be: completed (15s)
Skiff map succeeded: 2 rows
```

That run is a check of the dynamic Skiff map path only. The path has one
table and one output descriptor. It has no table indexes, no range indexes,
no row indexes and no key switch. Required test 5 (cluster fixtures) of
[`docs/skiff-compatibility.md`](../../docs/skiff-compatibility.md) must have
all of those items, and this run covers none of them.

### YQL, through the escape hatch

[`examples/yql_smoke.rs`](../../crates/ytsaurus-client/examples/yql_smoke.rs) is
phase 0 of [`docs/format-comparison.md`](../../docs/format-comparison.md). It
uses Query Tracker through `Client::raw_command` (`start_query`, `get_query`,
`list_operations`) and prints the bodies. It does not do a check of the
bodies. Run the example:

```sh
export YT_PROXY=http://localhost:8000
cargo run -p ytsaurus-client --example yql_smoke
YT_YQL_QUERY='SELECT 1;' cargo run -p ytsaurus-client --example yql_smoke  # one query, verbatim
```

This is the output of a run against the local Docker cluster on 2026-08-13:

```text
YQL runs: yes
UDF modules loaded: Re2::FindAndConsume, String::SplitToList, Unicode::SplitToList
table reference: `//tmp/ytsaurus_rs_yql/lines`, no USE
operations per query: 2 — see the paths above for where the ids appear
```

When a query runs a second time, the answer comes from the cache and the
query starts no operations. Thus `PRAGMA yt.QueryCacheMode = "disable"` is
necessary for each time measurement. A YQL job on this cluster uses more than
the default memory limit of YQL, which is 545 MB. 576M is not sufficient, and
640M is sufficient. Thus a `map_reduce` step has
`PRAGMA yt.DefaultMemoryLimit = "640M"`. The two pragmas are in the `PRAGMAS`
of the example.

The example prints the positions of the ID of each started operation in the
`get_query` answer (`progress/yql_progress/<node>/remoteId`,
`…/yql_statistics/…/_id`). The example also reads the operations through
`Client::list_operations` with `OperationFilter::with_substring(query_id)`.
The cluster compares that substring with the title that YQL gives each
operation.

### The format comparison

[`examples/format_compare.rs`](../../crates/ytsaurus-client/examples/format_compare.rs)
is phases 1 and 2 of the same document. It is one task on one input table, as
a maximum of eight legs, and the cluster measures the time. A run gives each
number of [`docs/benchmarking.md`](../../docs/benchmarking.md) §5 again. Build
a worker before you run the example:

```sh
export YT_PROXY=http://localhost:8000

# the comparison the document is about: nine mixed-type columns, no shuffle,
# one output table, three formats and a query
scripts/build-worker.sh sessionize
YT_COMPARE_TASK=project YT_COMPARE_MIB=48 YT_COMPARE_ROUNDS=9 \
    cargo run --release -p ytsaurus-client --example format_compare

# the default task, which shuffles; its numbers are not about formats
scripts/build-worker.sh wordcount
cargo run --release -p ytsaurus-client --example format_compare
```

`yt remove //tmp/ytsaurus_rs_compare --recursive` removes the tables that
stay after the example. The example compares each leg that makes rows with
the first leg before it reads a clock. Thus, if a run reports times, its legs
agreed. On the local cluster at 48 MiB, each leg continues for approximately
one minute for each round. Read the *paired by round* block, not the
`vs first` columns.

A YQL agent is necessary for the `project` task. On a new cluster, run
[the YQL check](#yql-through-the-escape-hatch) first.

### Without the `yt` CLI

These examples use a cluster through `ytsaurus-client` only, with no Python
on `PATH`:

```sh
export YT_PROXY=http://localhost:8000
scripts/build-worker.sh cat boom selfrun wordcount
cargo run -p ytsaurus-client --example client_e2e   # all of run_e2e.sh, no Python
cargo run -p ytsaurus-client --example launch       # the happy path
cargo run -p ytsaurus-client --example diagnose     # the failure path
cargo run -p ytsaurus-client --example sort_reduce  # sort, then reduce over it
cargo run -p ytsaurus-client --example idempotent   # a repeated start is one operation
cargo run -p ytsaurus-client --example cached_upload # the second upload is a cache hit
cargo run -p ytsaurus-client --example statistics   # what the job counted, read back
cargo run -p ytsaurus-client --example vanilla      # three jobs with no input table
cargo run -p ytsaurus-client --example schema       # a derived schema the cluster enforces
cargo run -p ytsaurus-client --example cluster_info # connect, and read a node into a type
cargo run -p ytsaurus-client --example table_usage  # Rust values in, Rust values out
cargo run -p ytsaurus-client --example abort        # stopping an operation, and what it costs
cargo run -p ytsaurus-client --example lifecycle    # pause, reprice, finish early, reattach; merge and erase
cargo run --release -p ytsaurus-client --example append  # adding rows, against rewriting them
cargo run -p ytsaurus-client --example rich_path    # which columns and rows a path names
cargo run -p ytsaurus-client --example transaction  # published all at once, or not at all
cargo run -p ytsaurus-client --example detach       # a transaction handed to a second client
cargo run -p ytsaurus-client --example cypress      # list, copy, move, link and lock
cargo run -p ytsaurus-client --example batch        # a dozen commands, one round trip, answers apiece
cargo run -p ytsaurus-client --example raw          # commands the crate does not model
cargo run -p ytsaurus-client --example yql_smoke    # does this cluster run YQL, and what does it answer
cargo run --release -p ytsaurus-client --example streaming  # a table bigger than the program
cargo run --release -p ytsaurus-client --example profile     # what the pilot spends on decoding
cargo run --release -p ytsaurus-client --example format_compare  # YSON, Skiff and YQL on one task

# One source, two build outputs: `cargo run` makes a host launcher on every
# platform, so point it at the static musl worker built above.
YT_WORKER_BINARY=target/x86_64-unknown-linux-musl/release-worker/selfrun \
    cargo run -p ytsaurus-job --example selfrun

# An https cluster needs the launcher to have TLS, which `examples/` leaves off
# by default:
#   selfrun: https://… needs TLS, and this build has none: the `tls` feature of
#   ytsaurus-client is off. Enable it, or use an http:// proxy.
YT_WORKER_BINARY=target/x86_64-unknown-linux-musl/release-worker/selfrun \
    cargo run -p ytsaurus-job --example selfrun --features example-tls
```

`--features example-tls` changes only the launcher. The `musl` CI job makes
sure that the dependency graph of the worker has no TLS. The client examples
use no flag: the `tls` feature of `ytsaurus-client` is on by default, and only
`examples/` disables it.

`diagnose` runs the `boom` worker, which panics on its first row. `diagnose`
makes sure that the stderr of the failed job is in the error, not only in the
web UI. If the operation completes, `diagnose` exits with a non-zero status.

## Last run

The runs were on `ghcr.io/ytsaurus/local:stable`, unless the text gives a
different cluster. `run_e2e.sh` and `diagnose` ran on 2026-08-04, in Docker on
macOS/arm64 with emulation of the x86_64 image. The text gives the other
dates where they are known.

`run_e2e.sh`:

```text
== Comparing input and output byte-for-byte
   ok identical (309688 bytes)
== Two input tables, two output tables, with table switching
   ok table 0 identical
   ok table 1 identical
== Wordcount map-reduce
   ok wordcount matches the reference (9 words)
```

`diagnose`:

```text
operation 1ba94195-3142e068-103e8-ffe93efc finished as failed: Failed jobs limit exceeded: Process terminated by signal 6
  job 24c164af-a273b7fd-10384-1000001 on localhost:24403: User job failed: Process terminated by signal 6
  stderr:
    boom: started, reading input
    ytsaurus-job: the job panicked and will fail.
    thread 'main' panicked at crates/ytsaurus-job/examples/boom.rs:37:17:
    boom: this job fails on purpose (row 1, 23 bytes)
   ok a failed job was reported
   ok the job's stderr came back
   ok the stderr is the job's own panic
   ok the job error explains the exit
```

`selfrun`, from the two sides. On the macOS host, the launcher is a Mach-O
binary, and the client refuses it before the upload:

```text
/…/target/debug/selfrun cannot run on a cluster node: it is not an ELF binary,
so a Linux node cannot exec it. Build the worker with scripts/build-worker.sh …
```

In the direct-static path, the binary uploads itself. A run of the musl build
as the launcher in Linux was the check of this path:

```sh
docker cp target/x86_64-unknown-linux-musl/release-worker/selfrun yt.backend:/tmp/selfrun
docker exec -e YT_PROXY=http://localhost:80 yt.backend /tmp/selfrun
```

```text
== Uploading the worker
   ok /tmp/selfrun -> //tmp/ytsaurus_rs_selfrun/selfrun
== Waiting for it
   ok completed
== Reading the result back
   ok 3 rows, 104 bytes
```

`sort_reduce` sorts a table by `word` and runs a reduce operation on it. Then
it examines the totals: 4 rows, `alpha = 6`, `beta = 6`, `delta = 1`,
`gamma = 7`, and no other groups. Four groups, and not one group, show that
`key_switch` came to the reducer. `key_switch` is in the simple `job_io`
section, because a reduce operation has one job type.

`idempotent`: two starts of an operation with one mutation ID return the same
operation ID. A new mutation ID starts a second operation. When a client
sends a `mutation_id` again without the `retry` flag, the cluster refuses the
request with `Duplicate request is not marked as "retry"`.
`MutationId::as_retry()` sets the flag.

`cached_upload`, with a 491 KiB worker (the difference increases with the
size of the binary). The first upload continued for 166 ms. The second upload
was a cache hit in 32 ms, and it found the same file in
`//tmp/yt_wrapper/file_storage/new_cache/`. The identity map, from the cached
binary, gave its input as its output. The cached binary kept its `executable`
attribute and the expected name.

`statistics`: the input has seven rows. Three of them have no `key` column,
and the job discards them. The operation completes, and only the statistics
show the discarded rows: `rows/read` 7, `rows/rejected` 3, `bytes/read` 147.
The cluster keeps each statistic as
`{"$"={completed={map={count=1;max=…;min=…;sum=…}}}}`.

`schema` makes a table from `#[derive(TableRow)]` and reads this schema from
the cluster:
`<strict=%true;unique_keys=%false>[{name=host;required=%true;sort_order=ascending;type=utf8};…]`.
The columns are as the struct gives them, and the table is sorted. The
cluster accepts all 26 column types that the crate has a name for. The
cluster refuses a row that does not have a required column, with
`write_table: cluster error 307: Required column "size" cannot have "null" value`.

On a table with 2 rows, a struct with a new optional field adds a column to
the schema. The cluster refuses three changes: the removal of a column (error
316), the addition of a required column, and a change of a type. An empty
table accepts all three changes. The cluster refuses `sort_order=descending`
with error 314, as the documentation says. The run does a check of this
error, thus the run tells you if a cluster accepts `sort_order=descending`.
The messages are in the
[protocol reference](../../docs/protocol-reference.md#table-schemas).

`append`: a write that does not append put 3 rows in the table. A second such
write replaced them with 2 rows, and a write that appends then made 6 rows. An
append to a sorted table kept the table sorted. The cluster refused a key
that is smaller than the last key, with `write_table: cluster error 301: Sort
order violation: [0#15] > [0#0]`. The cluster also refused an append to a
table that is not there. These are the times for 60 000 rows in 12 pieces:

```text
   appending     0.60s       60000 rows sent
   rewriting     1.03s      390000 rows sent   (6.5× the data)
```

`abort`: the scheduler accepted the request in 399 ms. At that time the
operation was `aborted`, after 0.0 s of wait time. Its job stopped 0.0 s after
the operation. The error document contained `Operation aborted by user
request: stopped by the abort example`. The scheduler refused a second abort
with `abort_operation: cluster error 200: No such operation 675da9d0-…`,
because the scheduler did not keep the operation.

`rich_path` ran on 2026-08-09 on a table with the key `(host, path)` and the
rows `(a,/x) (a,/y) (b,/x) (b,/y) (c,/x)`. The example examines which rows the
cluster returns (offline tests pin the wire shapes).

- `keys(a..b)` returned `a/x a/y` (2 rows).
- `keys(a..=b)` added all rows of host `b` (4 rows), and the cluster accepted
  the entry that mixes `key` and `key_bound`.
- `keys((Excluded(a), Unbounded))` removed each row of host `a`.
- `exact_key(a)` returned each row of host `a`, as `keys(a..=a)` does.
- A full key selected its one row.
- The client did not send a write that names a row range, or a write with a
  path string that contains a row range. The table kept 5 rows.

The
[protocol reference](../../docs/protocol-reference.md#selecting-columns-and-rows-on-a-path)
tells why `key` and `key_bound` do not agree on a prefix.

`table_usage` and `cluster_info` (`table-usage` and `cypress-example` of Go):
the example wrote 100 contacts as Rust values. `row_count` was 100, and the
attribute map, read into a one-field struct, agreed. All 100 rows that the
example read were equal to the written rows, in the same sequence. A struct
that names one column reads 100 names (the first is `Some("Gopher 0")`). But
that struct cannot write, because the row does not have three required
columns: `write_table: cluster error 307: Required column "email" cannot have
"null" value`.

The creation time of the cluster was 2026-08-04T16:42:47.385970Z, and the
cluster gave its name as `"locasaurus"`. The cluster gave 48 attributes, and
the struct named 3. A type that does not fit is an error that names the path,
not a panic:
`get: … invalid type: string "2026-08-04T16:42:47.385970Z", expected u64`.

`transaction` runs the map of `launch` so that nothing is there until the
commit.

- The example made a table in transaction `4-29da-10001-6f45`. A read in the
  transaction finds the table, and a read out of the transaction does not.
- After an abort, nothing stays.
- When a launcher stops with an error before its end, its incomplete table
  goes away with no cleanup code, because `?` drops the handle.
- After the operation completes, out of the transaction the previous result
  is the result and the worker is not in Cypress. The commit publishes the
  new result and the worker.
- For a transaction that is not there, the cluster answers `create: cluster
  error 500: Error resolving path //tmp/ytsaurus_rs_transaction/never: No
  such transaction 4-2c2e-10001-6b6e`.
- A 2 s transaction that the example held for 6 s committed. Without the ping
  thread, the cluster aborts the transaction four seconds before that commit.

`profile` measures the part of the time that the pilot uses for decoding. Its
results and the question of Skiff as the default are in
[`docs/benchmarking.md`](../../docs/benchmarking.md). The default is five
rounds. With three rounds, on a production cluster, `profile` gave no answer.

`streaming` did three steps:

1. It wrote approximately 64 MiB from a generator (1 242 757 rows, 53.5 MiB on
   the cluster) at 2.9 MiB peak RSS.
2. It read the table as a stream at 3.8 MiB. The row count and the sum of the
   values agreed with the written data.
3. It read the table into memory, 67.7 MiB of data, at 74.7 MiB.

The streaming read used 1.0 MiB of peak RSS, and the read into memory used
70.9 MiB. `ru_maxrss` is a high-water mark, thus these numbers hide no short
peak.

`cypress`: runs with dates, a `latest` link, and three transactions that try
to get one lock.

- `list` returned `["2026-08-02", "2026-08-03", "2026-08-01"]`, not sorted. A
  `list` of a table returned an error: `list: cluster error 103: "List"
  method is not supported`.
- The cluster refused a second copy: `copy: cluster error 501: Node … already
  exists`. `copy_replacing` replaced the node. A move left nothing at the
  source.
- `latest&/@target_path` was `…/runs/2026-08-01`, and `latest/@type` was
  `table`, the type of the target.
- A transaction moved a staging table to the path of the live table. The
  move had no effect out of the transaction until the commit.
- The cluster refused the second exclusive lock and named the transaction
  that got the lock (`lock: cluster error 402: Cannot take "exclusive" lock …
  since "exclusive" lock is taken by concurrent transaction …`). But it
  was possible for the transaction without the lock to pin the version that
  it read.
- A wait that cannot end stayed pending after 2 s. The cluster gave the waitable
  lock (`4-1d5ab-100c8-57bfbc50`) after 3 s, when the holder went away.

`vanilla`, the `vanilla-example` of the Go SDK: operation
`b528b474-8714f38c-103e8-2ab7da1e` ran 3 jobs with no input and completed.
After that, the cluster listed all 3 jobs, and their stderr (`shards: job 1
of 3`, and so on) stayed available. The jobs wrote 3 rows, one for each job.
Each job identified itself as one of `{0, 1, 2}` by its cookie, and a vanilla
job has only the cookie to divide the work. The sum of their slices is
500500, and the slices contain each of the 1000 numbers one time.

It is necessary to read the stderr without delay (refer to the
[protocol reference](../../docs/protocol-reference.md#jobs-listed-and-read)).

`raw`, on 2026-08-06: four commands that have no method on `Client`, through
`Client::raw_command` and the three related methods.

- `get_supported_features` answered `{features=…}` with the nine keys that the
  [protocol reference](../../docs/protocol-reference.md#commands-and-verbs)
  lists. 71 compression codecs are in the answer.
- The example uploaded a file of 4 000 000 bytes and downloaded it byte for
  byte. The reader counted the same bytes, and no direction kept the file in
  memory. `Client::read_file` and `Client::read_file_streaming` use this wire
  shape. A second check through these two methods used an empty file, a
  `compression_codec=zlib_6` node and a path that is not there.
- A second client did not find a node that a raw command staged, until the
  commit. This check gives an error if the raw command does not go through
  `Transport::in_transaction`.
- A read with the mark "safe to repeat" got 8 keys from the scheduler.
- The client refused a command name that changes the URL, and a payload on a
  GET. The client did not send the command, and it did not discard the
  payload.

`client_e2e`, on 2026-08-06, got the numbers of `run_e2e.sh` without the `yt`
CLI:

- It read fixtures of 309 676 and 175 bytes.
- It uploaded the two workers to `//tmp/ytsaurus_rs_e2e`.
- The output of the `cat` map was identical, at 309 688 bytes.
- The outputs of the table-switch check were identical, at 309 688 and 180
  bytes.
- The wordcount agreed with the reference (9 words).

The upload is 309 676 bytes and the download is 309 688 bytes because the
cluster encodes the rows again. The first two checks upload
`fixtures/table_rows_*.bin` as bytes, as the shell script sends them into
`yt write-table` through a pipe. `generate_fixtures.py` builds those files
from the binary YSON specification, without the encoder of this project. The
wordcount input goes through `write_table_rows`, the encoder of this project,
because that check compares a set of counts, not a byte sequence.

## Refreshing the golden fixtures

Run this command:

```sh
tests/cluster-e2e/capture_fixtures.sh
```

The script runs a map with text YSON as the output format, and the input
stays binary. Thus a one-line shell command can encode the raw job stream as
base64 into one row. Then the script runs the offline test again on the new
bytes. `generate_fixtures.py` builds the table payloads (`table_rows_*.bin`)
from the specification, and a test makes sure that they stay reproducible.
The script captures only the framing of the job input, because the cluster
sets that framing.

YTsaurus writes `<table_index=0;>#` with a `;` at the end of the attribute
block. The reader accepts the block with and without the `;`
(`reader_tests.rs` gives the reader control records without the `;`).
`cat_e2e.rs` makes sure that the captured input has the `;`. A column value
cannot have attributes (`Table values cannot have top-level attributes`),
thus `generate_fixtures.py` builds no attributes.

## Environment notes

- The problems of the `yt` CLI (two Python packages for binary YSON, `--spec`
  in YSON, `--map-local-file` / `--reduce-local-file`) are in the
  [protocol reference](../../docs/protocol-reference.md#cluster-gotchas). The
  `reduce_job_io` of a reducer is in
  [control records](../../docs/protocol-reference.md#control-records).
- YTsaurus publishes x86_64 images only. On Apple Silicon the cluster runs
  with emulation. The YTsaurus documentation says that it is not sure that
  the cluster operates with emulation. The cluster operated here, but a Linux
  x86_64 host is the reliable alternative.

### Against a cluster that is not the local one

A managed installation is different from `ghcr.io/ytsaurus/local:stable` in
four items, and each item stops the suite. On a managed multi-node
installation on 2026-08-09, all 24 examples completed correctly with this
environment. The names are placeholders.

```sh
export YT_PROXY=cluster.example.net

# 1. A private CA. Without this every request, from the very first, fails with
#    `invalid peer certificate: UnknownIssuer` (compiled-in Mozilla roots, not
#    the machine's store). The `yt` CLI reads the same variable; the Go SDK
#    takes the system store.
export YT_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt

# 2. Heavy proxies in another domain. `/hosts` names 79 under *.proxy-zone.net;
#    the default rule refuses all 79, and every upload fails at the control
#    proxy with `Control proxy may not serve heavy requests with input data`.
export YT_HEAVY_PROXY_DOMAINS=proxy-zone.net

# 3. A shared file cache only its owner may write to. Only `cached_upload`
#    cares, and it brings its own at //tmp/ytsaurus_rs_cached_cache. Set this
#    only to point it elsewhere.
# export YT_FILE_CACHE=//tmp/ytsaurus_rs_cache

# 4. https: the launcher needs TLS; the musl worker still must not have it.
cargo run -p ytsaurus-job --example selfrun --features example-tls
```

That run gave these results:

- No pool configuration was necessary. The default `physical` tree and the
  ephemeral pool that the scheduler gives a user ran all 24 examples, and
  `//tmp` was writable.
- `YT_PROXY=hume` becomes `https://hume`. That name resolves only through the
  search list of the resolver of the machine. `YT_PROXY_SUFFIX=.yt.example.net`
  completes a name without a dot, as the Go SDK does. The binary has no
  compiled-in suffix.
- `streaming` moved its 64 MiB in 8 s. The RSS baseline was 50.0 MiB, against
  2.9 MiB locally (the cause is the release build and the host allocator, not
  a regression). The streaming read increased RSS by 0.0 MiB, against 25.7 MiB
  for the buffered read. The production numbers of `profile` are in
  [`docs/benchmarking.md`](../../docs/benchmarking.md).

`Client::from_env` reads `YT_HEAVY_PROXY_DOMAINS`, `YT_FILE_CACHE` and
`YT_PROXY_SUFFIX` for each example. In Rust, the equivalents are
`Client::with_heavy_proxies_under`, `Client::with_file_cache` and a full
address. `YT_HEAVY_PROXIES_ANYWHERE=1` removes the domain rule, as the
official Go SDK does with `/hosts`.
