# AGENTS.md

This file gives the context for coding agents that work on ytsaurus-rs. Read
this file before you make a change.

## What this is

This repository has Rust clients for [YTsaurus](https://ytsaurus.tech), which
has no official Rust SDK. The primary product is work with tables from Rust.
`ytsaurus-client` uses the HTTP API: static tables, Cypress, transactions,
files, batched commands and operations. Dynamic tables are available through
HTTP and through the RPC proxy (`ytsaurus-rpc`), with one interface: the
`TableClient` of `ytsaurus-api`.

The wire formats of the HTTP client are YSON and Skiff. The RPC client wraps
requests in protobuf and sends rows as attachments in the YTsaurus row wire
format, which is not YSON and not Skiff. `ytsaurus-job` is a runtime to write
MapReduce workers in Rust, and it is secondary to the clients.

## Layout

| Path | What it is |
| --- | --- |
| `crates/ytsaurus-client/` | HTTP API v4 client: static tables, dynamic tables through the `TableClient` of `ytsaurus-api`, Cypress, transactions, files, batched commands, and operations (upload a worker, start it, wait, report the cause of an error). |
| `crates/ytsaurus-api/` | Client interface that is independent of the transport: `TableClient` and the row model that the two transports use. It is the equivalent of `yt/yt/client/api` in the C++ code. It lets `create_client` (HTTP) and `create_rpc_client` (RPC) return the same item. Published from 0.3.0, pre-release. The interface is not stable, and it is the most expensive item in this repository to change. |
| `crates/ytsaurus-rpc/` | RPC proxy client: bus framing, the RPC envelope, the row wire format of dynamic tables. It is async on tokio, and the other crates are not. Published from 0.3.0, pre-release. The gates are in [docs/rpc-compatibility.md](docs/rpc-compatibility.md). |
| `crates/ytsaurus-proto/` | Protobuf bindings for the RPC proxy, generated from the upstream `.proto` files in the `third_party/ytsaurus` submodule. The generated Rust is committed and there is no build script, because `cargo package` does not go into a submodule. To make the bindings again, run `cargo xtask generate-protos`. CI stops with an error if there is a diff. Published from 0.3.0. |
| `crates/ytsaurus-helpers/` | Proc-macro crate: `#[derive(TableRow)]` makes a table schema from a struct. |
| `crates/ytsaurus-yson/` | YSON codec (text + binary). Fork of [ss123she/yson-rs](https://github.com/ss123she/yson-rs) @ `ba2044c`. |
| `crates/ytsaurus-skiff/` | Skiff schema, format and bounded streaming codec. Pre-release, published from 0.2.5 because `ytsaurus-job` and `ytsaurus-client` have it as a dependency. Not all ship gates in [docs/skiff-compatibility.md](docs/skiff-compatibility.md) are green. The API can change in a patch release. |
| `crates/ytsaurus-format/` | `DataFormat`: the one format selection that the launcher and the worker use together. Pre-release, published from 0.2.5 with `ytsaurus-skiff`. |
| `crates/ytsaurus-job/` | Job runtime: streaming reader, control records, output to more than one table. It reads and writes YSON or Skiff. |
| `docs/` | [protocol-reference.md](docs/protocol-reference.md) (protocol and cluster behavior), [writing-a-job.md](docs/writing-a-job.md) (user guide), [benchmarking.md](docs/benchmarking.md) (measurements and the Skiff decision), [skiff-compatibility.md](docs/skiff-compatibility.md) (Go SDK compatibility and each difference), [go-parity.md](docs/go-parity.md) (each Go SDK example with its equivalent in this repository), [sdk-comparison.md](docs/sdk-comparison.md) (the C++ and Go clients compared with this client), [rpc-compatibility.md](docs/rpc-compatibility.md) (what the RPC client implements and where it is different), [format-comparison.md](docs/format-comparison.md) (YSON, Skiff and YQL on one task: plan, three cluster runs of nine rounds each, a pre-registered prediction that the runs refuted, an adversarial review). |
| `tests/cluster-e2e/` | Cluster scripts and captured golden fixtures. |
| `tests/rpc-go-interop/` | Version-pinned Go program that makes byte vectors for the RPC row wire format and CRC-64. The Rust tests use the vectors. It has the same structure as `tests/skiff-go-interop/`. |
| `third_party/ytsaurus` | Submodule: the YTsaurus monorepo, as a sparse checkout for its `.proto` files (`./scripts/init-protos.sh`). It is necessary only to make `ytsaurus-proto` again, never to build it. |
| `xtask/` | Repository tasks, `cargo xtask <task>`. It has `generate-protos`. Never published. |
| `scripts/build-worker.sh` | Static musl worker builds. |

## Fixed decisions: do not revisit without a human

| Decision | Value |
| --- | --- |
| Repository name | ytsaurus-rs |
| Crate names | `ytsaurus-*` prefix for each crate. The crates are in [Layout](#layout). |
| YSON foundation | fork of ss123she/yson-rs pinned to `ba2044c711cefa65259e25122fea21c36f451093` (2026-04-01, v0.1.3), developed independently: this project does not merge changes from upstream |
| License | Apache-2.0 for this project. Upstream yson-rs is MIT OR Apache-2.0. We elect Apache-2.0 and keep the license files and notices of upstream. |
| Job data format | Binary YSON (`<format=binary>yson`) is the default everywhere. Skiff is implemented, `DataFormat` selects it, and it is pre-release. It becomes the default only if new production measurements meet the criteria in [docs/benchmarking.md](docs/benchmarking.md#the-verdict). |
| Worker builds | `x86_64-unknown-linux-musl`, fully static. `lto = "fat"`, `codegen-units = 1`, `strip = "symbols"`, `panic = "abort"`. The last setting is only for worker binaries, never for library crates. |
| Operation launch | `ytsaurus-client` (this repository), or the `yt` CLI. |
| Repository layout | single Cargo workspace |
| Python tooling | ruff lints and formats. ty does the type checks. uv runs Python (all three are from astral). No `venv`, no bare `pip install`, no second formatter. The root `pyproject.toml` configures ruff and ty and declares no package. Pass `--no-project` to `uv run`. |
| Language for automation | Python for all code that calculates, parses or asserts. The exception is the Go producer of benchmark inputs, `scripts/benchmark_report_inputs.go`, and its tests. bash is for glue only: it puts external commands in sequence. A bash script has no embedded source of a different language, and a workflow has no inline source of a different language. Rust (`xtask`) only where it is necessary: `generate-protos`, because `prost-build` is a Rust library API. No other task is in this category. Other Go code is only in `tests/*-go-interop/`, as an oracle that this project did not write. `tests/skiff-cpp-interop/cpp_reference.py` stays Python: `yt_yson_bindings` is a compiled C extension on the Skiff implementation of upstream. No new language without a human. JavaScript does not come back. |

## Hard rules

1. **Publish nothing to crates.io** without explicit human approval. Never claim
   the `yson-rs` crate name. It belongs to the upstream author.
2. `ytsaurus-yson` is vendored, and it is not a git dependency. This project is
   Apache-2.0, and thus the §4 obligations of its license apply to the
   vendored code:
   - Keep the `LICENSE-APACHE` and `LICENSE-MIT` of upstream where they are,
     with no edits. They are notices that came with the code.
   - Keep [`NOTICE`](NOTICE) and
     [`crates/ytsaurus-yson/NOTICE`](crates/ytsaurus-yson/NOTICE) accurate.
     Give credit to the source repository and revision in the README and in
     the Cargo `description`.
   - Record each change in
     [`crates/ytsaurus-yson/CHANGELOG.md`](crates/ytsaurus-yson/CHANGELOG.md).
     That file is the statement of modifications that §4(b) makes mandatory.
3. Do a check of each protocol fact against the official YTsaurus
   documentation and against an actual cluster. If the code and the
   documentation disagree, read the documentation again first, then change the
   code. Cite the documentation at the point of use. The protocol does not set
   some client behavior (retries, routing, proxy selection, banning, refresh).
   Before you design that behavior here, do a check of it against the source
   of the official clients. The official clients are C++
   (`yt/cpp/mapreduce`), Go (`yt/go`), and the Python wrapper where it is the
   reference (the retry list). Where the official clients disagree, say which
   client this project obeys and why. A deviation from the official clients
   is a deliberate decision, and its record is in
   [docs/sdk-comparison.md](docs/sdk-comparison.md). Read
   [docs/go-parity.md](docs/go-parity.md) before you add client API.
4. Each change ends with green CI: `cargo fmt --check`, `cargo clippy
   --all-targets -D warnings`, `cargo test`, `cargo test --doc`, `cargo doc`
   with `-D warnings`.
5. Do not add to the scope. Non-Linux targets are out of scope until a human
   makes a different decision. A human added custom job statistics
   (`JobStatistics`). A human also put the RPC proxy, the protobuf row format
   and dynamic tables into scope. That scope is transactions, `lookup_rows`,
   `select_rows` and `modify_rows` only, and not the other 150 request types
   (refer to [docs/rpc-compatibility.md](docs/rpc-compatibility.md)).
   `ytsaurus-rpc` implements those. HTTP also gives access to dynamic tables.
   The protobuf row format is not implemented.

## Code style

New Rust code and changed Rust code obey these guides. The first guide in the
list has the highest priority:

1. The decisions and the rules in this file.
2. The [Google Rust style guide](https://google.github.io/styleguide/rustguide.html).
   Its rules with the label `[chrome]` or `[Fuchsia]` do not apply.
3. The [Rust style guide](https://doc.rust-lang.org/nightly/style-guide/) and
   the [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/). The
   Google guide names these two guides as its base.

If two guides disagree, obey the guide with the higher priority. Builder
methods keep the `with_` prefix, because a different name changes the public
API. Code that does not obey these guides stays as it is until you change it.

## Writing

These rules are for all text that you commit or publish: documentation,
rustdoc, comments, CHANGELOGs, commit messages, PR bodies, tag messages and
release notes. `scripts/check_prose.py` does a check of the countable part in
CI. A reviewer examines the other rules.

1. One home for each fact. Protocol and cluster behavior:
   [docs/protocol-reference.md](docs/protocol-reference.md). Measurements and
   method: `docs/benchmarking.md` and `docs/format-comparison.md`. What changed
   for a caller: the CHANGELOG of the crate. The contract of an item: its
   rustdoc. History: git. Open work: the issue tracker. The documentation
   cites an issue only as the source of an observation, as a link ("verified
   on a real installation,
   [#NN](https://github.com/sshaplygin/ytsaurus-rs/issues/NN)"). It cites an
   issue of this project only after the issue is closed. It names no issue
   for open work, because the reference becomes incorrect. It names no issue
   for history, because the home of history is git. This file names no issue
   of this project. In all other places, give a link to the home and do not
   write the fact again.
2. Give results as they are. Write a null result or a negative result as one:
   "X did not decide Y. Z stays necessary." Do not show it as a finding, a
   success, or a question that stays "not lost".
3. A reversal is one line: the belief before, what is true, the evidence. Do
   not defend the position that came before.
4. Do not write a narration of the process ("this cost two rounds", "the first
   measurement did not…"). Do not write aphorisms or morals. If a rule is
   important, write the rule.
5. Give evidence one time, with its fact: "observed on a local cluster",
   "measured: 611 522 bytes". Do not use evidence as rhetoric, and never give
   evidence for work that was not done.
6. Code comments tell what the code is at this time. They have no issue
   numbers, no "used to", no history of pull requests and no text for a
   reviewer. A known missing part goes into an issue.
7. Length. A CHANGELOG entry has a maximum of four lines. The rustdoc of an
   item is its contract (what it does, `# Errors`, `# Panics`, an example). If
   the rustdoc is longer than 25 lines, the remaining text belongs in `docs/`.
   Bold marks a warning, not emphasis.
8. A CHANGELOG release section has two subsections. `### Breaking changes`
   contains each entry for which code or data processing that operated with
   the previous release must change. Examples are a changed signature, type or
   name, a removed item, `#[non_exhaustive]`, and input that the previous
   release accepted but this release does not accept. Other examples are input
   for which this release gives a different value, and a change for which the
   caller must do something. `### Other changes` has all other entries. An
   empty subsection is not in the section, and a crate with no changes of its
   own has one line that says so.
9. Write all documentation, rustdoc, Rust comments and release text to the
   rules of ASD-STE100 Simplified Technical English, Issue 9. Comments in
   other languages stay as they are until you change them. Release text is the
   release sections of a CHANGELOG, the descriptions of release pull requests,
   tag messages and release notes. Do not copy text from one place into a
   different place. Give a link to the one home of the fact (rule 1). The
   terms of the project are in [ste-terms.txt](ste-terms.txt). They use the
   names of the YTsaurus documentation.

`scripts/prose_budget.json` has the counts for the files that are more than
the defaults. Budgets only decrease: `--tighten` decreases them after a
cleanup. An increase of a budget, manually or with `--bootstrap`, shows in the
diff of that file, and a reviewer decides if the increase is acceptable.

`scripts/check_ste.py` does a check of rule 9 in CI, for the part of
ASD-STE100 that a script can examine: Markdown files and Rust comments. A
finding of level E stops CI. `scripts/ste_accepted.json` has the findings that
are quoted text, names, or sentences that the checker reads incorrectly. That
list only decreases, as the budgets do. For a new technical term, add the term
to `ste-terms.txt`. Do not add a finding to the list.

## Commands

```sh
./scripts/init-protos.sh          # only to regenerate protos: the submodule, shallow and sparse
cargo xtask generate-protos       # rewrite crates/ytsaurus-proto/src/generated/ from it

python3 scripts/check_package_includes.py   # no published file may include_str!
                                            # data from outside its own crate
python3 scripts/check_prose.py              # the Writing rules' countable part;
                                            # --tighten after a cleanup
python3 scripts/check_ste.py                # ASD-STE100, the part a script can
                                            # check; --tighten after a cleanup
python3 scripts/ste_check.py README.md      # each finding of one file
python3 scripts/check_readme_example.py     # README.md's quick start matches
                                            # crates/ytsaurus-client/examples/quickstart.rs
python3 scripts/check_crate_readmes.py      # crate READMEs have no rustdoc-only
                                            # syntax in their Rust code blocks

cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps \
    --lib --bins --examples --document-private-items --all-features
                                  # CI also runs it without --all-features, and
                                  # for the client without the tls feature

./scripts/build-worker.sh         # static musl workers -> target/x86_64-unknown-linux-musl/release-worker/
./scripts/build-worker.sh cat     # just one

cargo bench -p ytsaurus-yson      # codec microbenchmark
cargo bench -p ytsaurus-job       # job-path throughput

uvx ruff check .                  # the Python scripts
uvx ruff format --check .         # drop --check to rewrite

cd tests/rpc-go-interop && go test ./...   # regenerate the RPC wire-format vectors
cd tests/skiff-cpp-interop && uv run --no-project \
    --with-requirements requirements.txt python cpp_reference.py
                                           # regenerate the C++ Skiff vectors
cargo run -p ytsaurus-rpc --example rpc_e2e # RPC client against a live RPC proxy
cargo run -p ytsaurus-client --features rpc --example both_transports
                                           # the same code over HTTP and over RPC, compared

# 2 GB streaming memory test (ignored by default)
cargo test -p ytsaurus-job --release --test memory_tests -- --ignored --nocapture
```

### Worker builds and features

- `build-worker.sh` operates on Linux and macOS. On macOS it links with the
  `rust-lld` that comes with the toolchain, because the `cc` of Apple cannot
  make Linux ELF. A cross-toolchain or Docker is not necessary.
- `panic = "abort"` is a profile setting for the full graph, and it is not
  possible to set it for one crate only. It is in the `release-worker` profile
  of the workspace, and thus library crates never inherit it.
- The `tls` feature of `ytsaurus-client` is on by default and off in the
  worker builds. TLS brings `rustls` and `ring`, and `ring` must have a C
  cross-compiler for musl. With `tls` off, `build-worker.sh` uses only the
  Rust toolchain. This is true for `selfrun` also, which contains the full
  client. `crates/ytsaurus-job/Cargo.toml` gives the dependency in full,
  because cargo does not let an inherited dependency disable default features.
- Each item in the `[dev-dependencies]` of `ytsaurus-job` goes into the musl
  build. Cargo compiles dev-dependencies when it builds examples, and the
  workers are examples of `ytsaurus-job`. Thus `ytsaurus-client` is there with
  `default-features = false` and a path with no version. A version makes a
  cycle with the client, which has `ytsaurus-job` as a dev-dependency, and the
  cycle is a deadlock for the two releases. The criterion of the throughput
  bench is pinned to a version less than 0.8. Version 0.8 has `alloca` as a
  dependency, and the build script of `alloca` must have a C cross-compiler.
- The `tracing` and `platform-verifier` features are off by default and must
  stay off. `default-features = false` in `crates/ytsaurus-job/Cargo.toml`
  keeps them out of the musl build. `platform-verifier` and `YT_CA_BUNDLE` are
  available only with `tls`. The `traceparent` header uses no dependency, and
  it is always in the compiled code. With `tracing` on and no installed
  subscriber, the retry line continues to go to stderr, because Cargo unifies
  features across the graph. In a job, the retry reporting prints nothing.
- The musl job of CI lists the worker graph with `cargo tree -p ytsaurus-job
  --target x86_64-unknown-linux-musl --prefix none`. The job stops with an
  error if `tracing`, `rustls`, `ring` or `rustls-platform-verifier` is in the
  graph. **Do not change to `cargo tree -i <crate>`.** `-i` exits with a
  non-zero status when the crate is absent, and also when cargo stops with an
  error. Cargo resolves `-i` before `-p`, and thus a package with an incorrect
  name prints the same "did not match any packages". As a result, a run with
  an error looks the same as a pass.

## Protocol reference

The file [docs/protocol-reference.md](docs/protocol-reference.md) records the
YTsaurus protocol and the cluster behavior that this repository uses. Each
fact has its evidence. The topics are: binary YSON markers, descriptors, the
job environment, statistics, schemas, transactions, verbs, authentication,
redirects and TLS. The other topics are: routing to heavy proxies, the
operation lifecycle, rich YPaths, tracing, batches, control records and
cluster gotchas.

Read it before you change the wire protocol. New protocol facts or cluster
facts go there, not here.

## Architecture

### `ytsaurus-yson`

This crate is the vendored upstream code and a `scan` module.
`scan_value(input, format)` returns the byte length of the first complete
value, or `Scan::Incomplete`. It goes through the token stream and allocates
no memory. The API of upstream uses a full slice. `scan` makes the streaming
read of an input that is larger than memory possible.

### `ytsaurus-job`

- `JobReader::next_event()` is a lending iterator, not `Iterator`. Rows borrow
  the read buffer, and thus the borrow must end before the next call. The
  compiler makes sure that it does, and this makes zero-copy decoding safe.
- The reader has one buffer (1 MiB by default). It compacts the buffer, and
  it increases the buffer only when one record does not fit. A streaming read
  of 2 GB does not increase the peak RSS: 46.6 MiB before and after on Linux
  CI, 1.9 -> 2.0 MiB on macOS.
- The reader discards unknown control records and does not give them as rows.
  YTsaurus can add attributes that this version does not know. If the reader
  gives one to the job as a row, the output table becomes corrupt.
- The runtime never closes output descriptors (`ManuallyDrop<File>`). Table 0
  is fd 1, and `std::io::stdout()` also refers to fd 1. If the runtime closes
  fd 1, a subsequent `println!` writes to a closed descriptor or to a
  descriptor that the system uses again.
- `finish()` is explicit. The output is in a buffer, and the table does not
  get the rows that the writer did not flush. `Drop` does a last flush and
  writes a message on stderr, but it cannot stop the job with an error.
  `run()` is there for that cause.
- The reader applies the limit `max_record_bytes` (256 MiB) to a corrupt
  length prefix. It does not try to read that length until an OOM abort
  occurs.
- `Row::raw()` is byte-exact. Decoding and then encoding is not byte-exact,
  because `YsonNode::Map` is a `BTreeMap` and sorts keys. Identity jobs must
  use `raw()`.

## Fork status

This project found three upstream defects when it vendored the code. All
three are corrected here and recorded in the changelog. YTsaurus strings and
attribute names are arbitrary byte strings, not text:

1. An infinite loop on a stray `/` in text input. A `/` before a character
   that is not `/` or `*` went into the comment branch and did not move the
   cursor. Thus `/a` did not return. The loop allocates nothing, and thus no
   memory watchdog finds it.
2. Upstream rejected non-UTF-8 map keys, although `YsonNode::Map` stores
   `Vec<u8>`.
3. Upstream replaced non-UTF-8 attribute names with `""` (a literal
   `unwrap_or("")`). As a result, the name was not kept, and all such
   attributes had the same name.

This fork also added `Serialize` for `YsonValue`/`YsonNode`, `Copy` on
`YsonFormat`, `Serializer::with_buffer`/`into_output` and the `scan` module.
It also added text tokens in binary mode, as the lexer of YTsaurus reads them.

This project [reported the three defects upstream](https://github.com/ss123she/yson-rs/issues/1),
and upstream corrected them in its version 0.2. The known
limitations are in [`crates/ytsaurus-yson/README.md`](crates/ytsaurus-yson/README.md).
These two are the most important. After decoding and then encoding, a map
keeps its value but not its bytes. A non-UTF-8 column does not decode into
`String` (use `serde_bytes`).

## Testing

The tests have three layers:

1. Unit and integration tests. The tests of control records use the same
   stream that the documentation gives. Chunked readers decrease to one byte
   for each `read`. This does a test of each split point, the middle of a
   varint included.
2. Offline e2e. It runs the actual compiled worker with actual redirection of
   fd 1 / fd 4, against golden fixtures captured from a live cluster
   (`tests/cluster-e2e/capture_fixtures.sh`).
3. Cluster e2e, against a local YTsaurus in Docker. Two drivers run the same
   three checks. `cargo run -p ytsaurus-client --example client_e2e` runs them
   through this crate with no Python. `tests/cluster-e2e/run_e2e.sh` runs them
   through the official Python client. That is the only place where code that
   this project did not write reads the output of the worker. Keep the two
   drivers. `run_e2e.sh` runs on each push to `main` through
   `.github/workflows/cluster-e2e.yml`. `run_pilot.sh` is not in CI (it must
   have a multi-GB image). More information is in
   [`tests/cluster-e2e/README.md`](tests/cluster-e2e/README.md).

Fuzzing: run `cargo +nightly fuzz run fuzz_target_{1,2}` from
`crates/ytsaurus-yson/`. `tests/fuzz_smoke_tests.rs` gives CI a deterministic
no-panic signal without nightly.

It is better to capture a fixture from a cluster than to make one manually.
The synthetic fixture was incorrect in two points, and only the cluster showed
them.

## Status

All nine crates are on crates.io and have the workspace version. The current
version is on the badges in [README.md](README.md). Four crates are
pre-release: `ytsaurus-skiff` and `ytsaurus-format` (published since 0.2.5),
`ytsaurus-api` and `ytsaurus-rpc` (since 0.3.0). Not all of their
compatibility gates are green, and their APIs can change in a patch release.
The release history is in the CHANGELOG of each crate. The measurements are in
[docs/benchmarking.md](docs/benchmarking.md) and
[`crates/ytsaurus-yson/BENCHMARKS.md`](crates/ytsaurus-yson/BENCHMARKS.md).

Binary YSON stays the default job format. The readings, the threshold and the
condition for a change are in
[docs/benchmarking.md](docs/benchmarking.md#the-verdict). A local Docker cluster
is sufficient for all other work.

Open work is in the [issue tracker](https://github.com/sshaplygin/ytsaurus-rs/issues).
A public write-up about the project waits for a human decision. It comes after
the RPC client has a connection pool and proxy discovery. **Do not start it
without a decision.**

## Non-goals

Non-Linux targets. Streaming table I/O through RPC, the gRPC proxy,
chaos/replication, queues and Query Tracker. Cluster administration:
maintenance, users and tokens. Hard rule 1 controls each release.

## Reference

[YSON](https://ytsaurus.tech/docs/en/user-guide/storage/yson) ·
[control attributes](https://ytsaurus.tech/docs/en/user-guide/storage/io-configuration) ·
[table switch](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/table-switch) ·
[operation options](https://ytsaurus.tech/docs/en/user-guide/data-processing/operations/operations-options) ·
[Try YTsaurus](https://ytsaurus.tech/docs/en/overview/try-yt) ·
[ss123she/yson-rs](https://github.com/ss123she/yson-rs) ·
[interop-tests](https://github.com/ss123she/yson-interop-tests)
