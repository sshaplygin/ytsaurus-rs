# ytsaurus-rs

[![CI](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/sshaplygin/ytsaurus-rs/graph/badge.svg)](https://codecov.io/gh/sshaplygin/ytsaurus-rs)
[![cluster-e2e](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/cluster-e2e.yml/badge.svg?branch=main)](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/cluster-e2e.yml?query=branch%3Amain)
[![release](https://img.shields.io/github/v/tag/sshaplygin/ytsaurus-rs?label=release&sort=semver)](https://github.com/sshaplygin/ytsaurus-rs/releases)
[![licence](https://img.shields.io/badge/licence-Apache--2.0-blue.svg)](LICENSE)
[![rust](https://img.shields.io/badge/rust-1.94%2B-orange.svg)](rust-toolchain.toml)

This repository contains Rust clients for [YTsaurus](https://ytsaurus.tech).
YTsaurus has no official Rust SDK. `ytsaurus-client` is the client for the
HTTP API. `TableClient` of `ytsaurus-api` is one interface for dynamic tables
through HTTP or through the RPC proxy. `ytsaurus-job` is a runtime for
MapReduce workers in Rust, and it is secondary (refer to
[Writing workers](#writing-workers)).

This is a community project. The YTsaurus team does not maintain it.

All nine crates are on crates.io. A release publishes the nine crates together
with the workspace version, which the badges show. Four crates are
pre-release: `ytsaurus-skiff`, `ytsaurus-format`, `ytsaurus-api` and
`ytsaurus-rpc`. Their version is 0.x, and some of their compatibility gates
are open. Their APIs can change in a patch release.

| Crate | Version | Documentation | What it is |
| --- | --- | --- | --- |
| [`ytsaurus-client`](crates/ytsaurus-client/) | [![crates.io](https://img.shields.io/crates/v/ytsaurus-client.svg)](https://crates.io/crates/ytsaurus-client) | [![docs.rs](https://img.shields.io/docsrs/ytsaurus-client)](https://docs.rs/ytsaurus-client) | HTTP API v4 client: static tables, Cypress, transactions, files, batched commands, operations. Dynamic tables through `ytsaurus-api` |
| [`ytsaurus-api`](crates/ytsaurus-api/) | [![crates.io](https://img.shields.io/crates/v/ytsaurus-api.svg)](https://crates.io/crates/ytsaurus-api) | [![docs.rs](https://img.shields.io/docsrs/ytsaurus-api)](https://docs.rs/ytsaurus-api) | The transport-independent client interface: one API for HTTP and for RPC. **Pre-release**: the interface is not stable |
| [`ytsaurus-rpc`](crates/ytsaurus-rpc/) | [![crates.io](https://img.shields.io/crates/v/ytsaurus-rpc.svg)](https://crates.io/crates/ytsaurus-rpc) | [![docs.rs](https://img.shields.io/docsrs/ytsaurus-rpc)](https://docs.rs/ytsaurus-rpc) | RPC proxy client: bus, the RPC envelope and the wire format of dynamic-table rows. **Pre-release**: [some gates are open](docs/rpc-compatibility.md) |
| [`ytsaurus-proto`](crates/ytsaurus-proto/) | [![crates.io](https://img.shields.io/crates/v/ytsaurus-proto.svg)](https://crates.io/crates/ytsaurus-proto) | [![docs.rs](https://img.shields.io/docsrs/ytsaurus-proto)](https://docs.rs/ytsaurus-proto) | Generated protobuf bindings for the RPC proxy. A tool makes them from the upstream `.proto` files, and they are committed |
| [`ytsaurus-helpers`](crates/ytsaurus-helpers/) | [![crates.io](https://img.shields.io/crates/v/ytsaurus-helpers.svg)](https://crates.io/crates/ytsaurus-helpers) | [![docs.rs](https://img.shields.io/docsrs/ytsaurus-helpers)](https://docs.rs/ytsaurus-helpers) | `#[derive(TableRow)]` for schemas |
| [`ytsaurus-yson`](crates/ytsaurus-yson/) | [![crates.io](https://img.shields.io/crates/v/ytsaurus-yson.svg)](https://crates.io/crates/ytsaurus-yson) | [![docs.rs](https://img.shields.io/docsrs/ytsaurus-yson)](https://docs.rs/ytsaurus-yson) | YSON codec, text and binary |
| [`ytsaurus-skiff`](crates/ytsaurus-skiff/) | [![crates.io](https://img.shields.io/crates/v/ytsaurus-skiff.svg)](https://crates.io/crates/ytsaurus-skiff) | [![docs.rs](https://img.shields.io/docsrs/ytsaurus-skiff)](https://docs.rs/ytsaurus-skiff) | Skiff schema and codec. **Pre-release**: [some gates are open](docs/skiff-compatibility.md) |
| [`ytsaurus-format`](crates/ytsaurus-format/) | [![crates.io](https://img.shields.io/crates/v/ytsaurus-format.svg)](https://crates.io/crates/ytsaurus-format) | [![docs.rs](https://img.shields.io/docsrs/ytsaurus-format)](https://docs.rs/ytsaurus-format) | `DataFormat`, which the launcher and the worker use. Pre-release, as `ytsaurus-skiff` is |
| [`ytsaurus-job`](crates/ytsaurus-job/) | [![crates.io](https://img.shields.io/crates/v/ytsaurus-job.svg)](https://crates.io/crates/ytsaurus-job) | [![docs.rs](https://img.shields.io/docsrs/ytsaurus-job)](https://docs.rs/ytsaurus-job) | Job runtime |

## Quick start

```sh
cargo add ytsaurus-client ytsaurus-helpers serde --features serde/derive
cargo add ytsaurus-client --features rpc   # for the RPC proxy
```

CI makes sure that this code block is the same as
[quickstart.rs](crates/ytsaurus-client/examples/quickstart.rs).

<!-- quickstart.rs -->
```rust
use serde::{Deserialize, Serialize};
use ytsaurus_client::{Client, TableRow};

#[derive(Serialize, Deserialize, Debug, PartialEq, ytsaurus_helpers::TableRow)]
struct Contact {
    name: String,
    age: i64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // A static table through HTTP, as Rust values.
    let client = Client::from_env()?;
    let path = "//tmp/ytsaurus_rs_quickstart";
    client.remove_tree(path)?;
    client.create_table(path, &Contact::table_schema())?;
    let rows = vec![Contact {
        name: "Ann".into(),
        age: 31,
    }];
    client.write_table_rows(path, &rows)?;
    assert_eq!(client.read_table_rows::<Contact>(path)?, rows);
    println!("wrote and read back {path}");

    // A dynamic table.
    let table = std::env::var("YT_DYNAMIC_TABLE").unwrap_or_default();
    if !table.trim().is_empty() {
        let tables = ytsaurus_client::create_client(std::env::var("YT_PROXY")?.trim())?;
        // With the `rpc` feature: ytsaurus_client::create_rpc_client(&address)?
        let found = tables.select_rows(
            &format!("* from [{}] limit 10", table.trim()),
            &Default::default(),
        )?;
        println!("{} rows", found.len());
    }
    Ok(())
}
```

After you clone this repository, run the example:

```sh
export YT_PROXY=http://localhost:8000
cargo run -p ytsaurus-client --example quickstart
```

For the read of the dynamic table, `YT_DYNAMIC_TABLE` must be the name of a
mounted table. `Client::raw_command` mounts a table (refer to
[both_transports.rs](crates/ytsaurus-client/examples/both_transports.rs)).
`create_client` and `create_rpc_client` send no token. They also do not send
the token that `from_env` found. `create_client_with_token` and
`create_rpc_client_with_token` send a token.

## Layout

| Path | What it is |
| --- | --- |
| [crates/](crates/) | The nine crates in the table before this section. [`ytsaurus-yson`](crates/ytsaurus-yson/) is a fork of [ss123she/yson-rs](https://github.com/ss123she/yson-rs) at `ba2044c`. `ytsaurus-job` has a streaming reader of rows, control records and output to more than one table. [Its examples](crates/ytsaurus-job/examples/) are the nine worker binaries that you can run. `ytsaurus-rpc` is for dynamic tables with concurrent requests. It is async on tokio, and the other crates are not. A tool makes `ytsaurus-proto` from the `third_party/ytsaurus` submodule, and the result is committed. |
| [xtask/](xtask/) | `cargo xtask generate-protos`. This is the one task that must be in Rust, because `prost-build` is a Rust library. The project does not publish `xtask`. |
| [scripts/](scripts/) | The other automation, in Python: the CI checks in [Build and test](#build-and-test) and the report that compares benchmarks, which CI publishes on pull requests. |
| [`docs/`](docs/) | Guides: how to write a job, benchmarks, the protocol reference, and documents that compare this client with the official C++ and Go clients. |
| [tests/cluster-e2e/](tests/cluster-e2e/) | End-to-end scripts for a local YTsaurus cluster. |

## Environment

The client reads these variables through
[`Client::from_env`](https://docs.rs/ytsaurus-client). Only `YT_PROXY` is
necessary. Each of the other variables has no effect when it is not set. Thus,
on a machine that sets none of them, the client operates as a client from
`Client::new` operates. A variable that is set to the empty string is not set
(`export YT_FILE_CACHE=` disables that variable). The client trims each value
but not the value of `YT_CA_BUNDLE`, which is a path and stays as it is.

| Variable | Default | What it does |
| --- | --- | --- |
| `YT_PROXY` | none | The cluster address. A host name with no scheme gets `https://`. The address of a local cluster is `http://localhost:8000`. Necessary. |
| `YT_TOKEN` | none | The token. The client looks for the token as the `yt` CLI does, and stops at the first source that has a token. |
| `YT_TOKEN_PATH` | `~/.yt/token` | A file that contains the token. The client tries this file after `YT_TOKEN` and before the default path. The client trims the token. Thus, a newline that `echo` adds at the end does not cause an authentication error. |
| `YT_CA_BUNDLE` | Mozilla roots | A PEM file of root certificates, for a cluster with a certificate chain that ends in a private CA. Without this file, the first request to such a cluster gives the error `invalid peer certificate: UnknownIssuer`. Each client reads this variable, and a client from `Client::new` also reads it. |
| `YT_PROXY_SUFFIX` | off | Completes a short cluster name: `YT_PROXY=hume` with `.yt.example.net` gives the address `hume.yt.example.net`. The client adds the suffix only to a name that has no dot, no colon and no `localhost` in it. The compiled code contains no suffix. |
| `YT_HEAVY_PROXY_DOMAINS` | none | More domains in which `/hosts` can give the name of a heavy proxy. Commas or spaces divide the domains. `Client::with_heavy_proxies_under`. |
| `YT_HEAVY_PROXIES_ANYWHERE` | off | `1`, `true` or `yes` removes the domain rule, as the official Go SDK does with `/hosts`. The client applies this variable after the domains. Thus, the wider rule applies. |
| `YT_FILE_CACHE` | `//tmp/yt_wrapper/file_storage/new_cache` | The location where `upload_worker_cached` keeps its files. It is for an installation where the shared cache is read-only for you. |

The environment can make the rule for heavy proxies wider, but it cannot make
the rule narrower (refer to [the client
README](crates/ytsaurus-client/README.md#where-a-heavy-command-goes)).

[The
procedure](tests/cluster-e2e/README.md#against-a-cluster-that-is-not-the-local-one)
for a cluster that is not a local cluster is in the README of the cluster
tests. Such a cluster can have a private CA, heavy proxies in a different
domain, or a shared file cache.

In a job, YTsaurus sets variables that `ytsaurus-job` reads. `is_inside_job`
looks for `YT_JOB_ID`. The full list is in
[docs/writing-a-job.md](docs/writing-a-job.md#what-the-cluster-puts-in-a-jobs-environment).

The examples and the scripts that measure something read these variables:

| Variable | Default | Used by |
| --- | --- | --- |
| `YT_WORKER_BINARY` | the current executable | `selfrun`: the static musl worker that the launcher uploads when `cargo run` started the launcher |
| `YT_PROFILE_MIB` / `YT_PROFILE_ROUNDS` | 48 / 5 | `profile`. On a busy cluster, increase the number of rounds. 3 rounds were not sufficient to isolate the phases |
| `YT_STREAM_MIB` | 64 | `streaming` |
| `YT_APPEND_ROWS` / `YT_APPEND_CHUNKS` | 60000 / 12 | `append` |
| `YT_LOCAL_DIR` | `~/yt-local` | `tests/cluster-e2e/run_local_cluster.sh` |
| `YT_PILOT_BASE` | `//tmp/ytsaurus_rs_pilot` | `tests/cluster-e2e/run_pilot.sh` |

## Writing workers

A YTsaurus job is an executable that reads input rows from fd 0. The job
writes output tables to fds 1, 4, 7… in binary
[YSON](https://ytsaurus.tech/docs/en/user-guide/storage/yson). `ytsaurus-job`
is the runtime with which you write a job in Rust and not in C++. The build of
its examples gives fully static `x86_64-unknown-linux-musl` binaries that are
ready for upload.

```sh
cargo add ytsaurus-job
```

### A job in full

```rust
use ytsaurus_job::{Event, JobReader, JobWriter};

fn main() {
    ytsaurus_job::run(|| {
        let mut reader = JobReader::from_stdin();
        let mut writer = JobWriter::descriptors(1)?;

        while let Some(event) = reader.next_event()? {
            let Event::Row(row) = event else { continue };
            writer.write_raw(0, row.raw())?;
        }

        writer.finish()
    })
}
```

Then run these commands:

```sh
./scripts/build-worker.sh my_job
yt map './my_job' --src //tmp/in --dst //tmp/out \
    --format '<format=binary>yson' \
    --local-file target/x86_64-unknown-linux-musl/release-worker/my_job
```

### Or let a static binary launch itself

The cluster starts a job with `YT_JOB_ID` in the environment of the job. Thus,
a static Linux x86-64 binary can be the launcher and also the job. The binary
can upload itself, and as a result the cluster does not run a worker that is
out of date:

```rust
fn main() {
    ytsaurus_job::run_if_inside_job(mapper);   // never returns inside a job

    let client = ytsaurus_client::Client::from_env().unwrap();
    client.upload_current_exe("//tmp/my_job").unwrap();
    // ...start the operation and wait for it
}
```

A launcher from `cargo run` is not a static Linux binary. For such a launcher,
build the worker as a different binary. Set `YT_WORKER_BINARY` to the path of
that binary. Build the worker again when its source changes.

The error of a failed job contains the stderr of that job. The example is
[crates/ytsaurus-job/examples/selfrun.rs](crates/ytsaurus-job/examples/selfrun.rs),
and [docs/writing-a-job.md](docs/writing-a-job.md) gives the full procedure.

```sh
# a local cluster is plain HTTP
YT_WORKER_BINARY=target/x86_64-unknown-linux-musl/release-worker/selfrun \
    cargo run -p ytsaurus-job --example selfrun

# an https cluster needs the launcher to have TLS
YT_WORKER_BINARY=target/x86_64-unknown-linux-musl/release-worker/selfrun \
    cargo run -p ytsaurus-job --example selfrun --features example-tls
```

The flag changes only the launcher. `ytsaurus-job` has `ytsaurus-client` as a
dev-dependency with `default-features = false`. Thus, `build-worker.sh`
cross-compiles to musl with only the Rust toolchain. The musl worker has no
TLS with the flag and without the flag. The name of the flag is `example-tls`,
not `tls`, because `ytsaurus-job` has no HTTP.

## Build and test

```sh
cargo test --workspace
./scripts/build-worker.sh       # static musl worker binaries
cargo bench -p ytsaurus-job     # job-path throughput
```

The build does not use the `.proto` submodule, because `ytsaurus-proto`
contains its generated bindings. To make the bindings again, run
`./scripts/init-protos.sh` one time, then run `cargo xtask generate-protos`.
CI makes the bindings again and gives an error if the result is different
from the committed bindings.

You can run the other checks of CI on your machine:

```sh
python3 scripts/check_package_includes.py   # no published file may include_str!
                                            # data from outside its own crate
python3 scripts/check_worker_graph.py       # no tracing, TLS, tokio or prost
                                            # reaches the musl worker build
python3 scripts/check_worker_binaries.py    # after build-worker.sh: every worker
                                            # is statically linked (needs ldd,
                                            # so Linux)
```

`build-worker.sh` makes `target/x86_64-unknown-linux-musl/release-worker/<name>`
on Linux and on macOS. The binary is statically linked and stripped. On macOS,
the script links with the `rust-lld` that comes with the Rust toolchain, and a
cross-toolchain is not necessary. Only the `release-worker` profile sets
`panic = "abort"`. The library crates do not get this setting (refer to the
comment in [Cargo.toml](Cargo.toml)).

## Status

The ranked backlog is complete, from job diagnostics to the full operation
lifecycle. Each item has an example that does a check of its own result on a
cluster. [`tests/cluster-e2e/README.md`](tests/cluster-e2e/README.md) lists
the examples that ran and the results that they reported.

[`docs/sdk-comparison.md`](docs/sdk-comparison.md) compares this client with
the official C++ and Go clients, one area at a time.
[`docs/go-parity.md`](docs/go-parity.md) shows, for each of the twelve
examples of the Go SDK, the related item in this workspace. Six examples have
a Rust equivalent that runs on a cluster. For each of the other six, the
document records the decision not to write an equivalent.

The Skiff implementation is pre-release. Its reference is a pinned baseline of
the Go SDK. [The compatibility contract](docs/skiff-compatibility.md) lists
the parts of Skiff that the implementation can use, and the open gates.
`DataFormat` selects binary YSON, text YSON or dynamic Skiff. Binary YSON
stays the default (refer to
[docs/benchmarking.md](docs/benchmarking.md#the-verdict)).

Open work is in the
[issue tracker](https://github.com/sshaplygin/ytsaurus-rs/issues). The work
for which the decision of a person is necessary is in
[Status in AGENTS.md](AGENTS.md#status). AGENTS.md is the project context for
contributors and coding agents.

Three runs were correct on a local YTsaurus in Docker. The first run is the
identity map: each byte of the output was the same as the input (309 688
bytes). The second run has two inputs and two outputs, with table switches.
The third run is a `wordcount` MapReduce operation, which gave the same result
as a calculation by hand. The golden fixtures of the offline test come from
that cluster. Thus, CI keeps the signal without Docker.

The runs on a cluster found four facts that an offline test cannot find:

- `--spec` is YSON and not JSON.
- `map-reduce` must have `--map-local-file` and `--reduce-local-file`.
- A column value cannot have attributes.
- YTsaurus writes `<table_index=0;>#` with a semicolon at the end, in the
  attribute block.

A stream of 2 GB through the reader does not increase the peak RSS. On Linux
CI, the peak RSS is 46.6 MiB before and after. On macOS, the values are
1.9 → 2.0 MiB (the footprint of the test binary is different on each
platform). A streaming read of a 67.7 MiB table from a cluster uses 1.0 MiB of
peak RSS. A read of that table into memory uses 70.9 MiB.

Fuzzing ran 6.5 M iterations with the two YSON formats and found no crash.
When the project vendored `yson-rs`, it found three defects. One defect is an
input for which the text parser does not return (refer to
[the changelog](crates/ytsaurus-yson/CHANGELOG.md)).

**No subsequent release occurs without the explicit approval of a person**:
this applies to versions, yanks and new crates. The crate name `yson-rs`
belongs to its upstream author, and this project will not claim that name.

Each protocol fact in this repository comes from the official YTsaurus
documentation. Each fact has a citation at the location where the repository
uses it. A run on a cluster made sure that each fact is correct.
[docs/protocol-reference.md](docs/protocol-reference.md) contains these facts.

## Acknowledgements

[@AzazKamaz](https://gist.github.com/AzazKamaz/711234fde6c17cfe04c83702bced19d9)
gave the initial example of Skiff framing at the job level. That example
started this work. The project keeps the example as a reference vector. The
official protocol, the pinned Go SDK and the cluster tests set what
compatibility is.

## License

The license is [Apache-2.0](LICENSE). The attributions for vendored
third-party code are in [NOTICE](NOTICE).

`crates/ytsaurus-yson` comes from
[ss123she/yson-rs](https://github.com/ss123she/yson-rs). Its author gives a
choice of two licenses for it: MIT or Apache-2.0. This project uses it with
the Apache-2.0 license, which that choice permits, and keeps the upstream
notices adjacent to the vendored code.
