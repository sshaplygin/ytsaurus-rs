# Changelog

This file records each important change to `ytsaurus-rpc`.

From 0.4.0, the subsections of a release section are `### Breaking changes`
and `### Other changes` ([AGENTS.md](../../AGENTS.md#writing), rule 8). The
0.3.0 section has different subsection names. `### Fixed` and `### Added` are
names from [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). This crate
obeys [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This crate is **pre-release**. Not all the ship gates in
[docs/rpc-compatibility.md](../../docs/rpc-compatibility.md) are green (gate D,
the HTTP `discover_proxies` bootstrap, is open). The API can change in a patch
release. The scope is small by decision: transactions, `lookup_rows`,
`select_rows` and `modify_rows`, and not the other 150 request types.

## Unreleased

### Other changes

- The `Debug` text of `client::ClientBuilder`, `client::Client` and
  `connection::Connection` does not show the token. It shows `has_token`.
  Before, `{:?}` printed the token.
- `blocking::Client` and `blocking::ClientBuilder` implement `Debug`.
- `ClientBuilder::token` and `ClientBuilder::timeout` are `#[must_use]`, in
  `client` and in `blocking`.
- Each public item has rustdoc, and each public function that returns
  `Result` has an `# Errors` section. The crate has `#![warn(missing_docs)]`.

## 0.4.0 - 2026-12-07

### Breaking changes

- `RowModificationType`, `Value`, `ValueType`, `rpc::MessageType` and
  `bus::packet::PacketType` are `#[non_exhaustive]`, and a `match` on one must
  have a `_` arm.
- `UnversionedValue`, `RequestHeaderBuilder`, `bus::Bus` and
  `guid::ParseGuidError` are `#[non_exhaustive]`, and a pattern on one must have
  `..`. You make an `UnversionedValue` or a `RequestHeaderBuilder` with `new`.
  Only this crate can make a `ParseGuidError`.
- `Transaction` has no lifetime. It keeps a clone of the `Client` that started
  it, thus you can move it into a spawned task. `Client` is `Clone`, and the
  clones share the connection.
- `Error`, `WireError`, `PacketError` and their struct variants are
  `#[non_exhaustive]`. A `match` on one of the three must have a `_` arm, and a
  pattern on a struct variant must have `..`. Only this crate can make a struct
  variant. `YtError::codes` is new.
- `YtError` is `#[non_exhaustive]`. You can read its fields, but in a different
  crate only `YtError::from_proto` can make one. `blocking::Client` does not
  send a `Value` variant that it does not know, and gives `Error::Conversion`.
- `StartTransactionOptions`, `LookupOptions` and `SelectOptions` are
  `#[non_exhaustive]` and have `with_*` setters. `LookupOptions::column_filter`
  changed to `columns: Vec<String>`, and `LookupOptions` has no lifetime.
  `Atomicity` is `ytsaurus_api::Atomicity`.
- `blocking::Client` accepts the new write options, but for
  `update = Some(false)` it gives `Unsupported`. Its `Error::Cluster` has all
  the codes of the nested error. Calls from more than one thread are correct and
  occur at the same time on the one connection.
- Through `TableClient`, a rowset that does not encode or decode gives
  `Error::Conversion`. A packet, protobuf or protocol answer with an incorrect
  format gives `Error::Local`. Before, the two gave a retryable
  `Error::Transport`.
- The client sends a `Value::Any` as canonical binary YSON (`Value::to_yson`),
  as HTTP stores it. It gives `Error::Conversion`, and sends nothing, for a
  `Value::Any` that is not one YSON value or that the mapping of
  [`ytsaurus-api`](../ytsaurus-api/CHANGELOG.md) does not accept.
- The client decodes `Any` and `Composite` with `Value::from_yson`, as with
  HTTP. A stored scalar is the scalar (`Int64(2)`, not `Any(b"\x02\x04")`), and
  `#` is `Null`. A list or a map is binary YSON with sorted keys. Bytes that do
  not parse give `Error::Conversion`.
- If you read a scalar from an `any` column and write the row again without a
  change, the client sends the scalar with its type. The proxy gives error 307
  for a typed scalar in an `any` column. For that column, send
  `Value::Any(value.to_yson()?)`.

### Other changes

- `client::SelectOptions::fail_on_incomplete_result` is new, operates as in
  [`ytsaurus-api`](../ytsaurus-api/CHANGELOG.md) and goes in `TReqSelectRows`.
  `codes` has new constants for 1709 and 1710. `blocking::Client` sends the
  value from `ytsaurus_api::SelectOptions`.
- Through `TableClient`, an error names the method that the caller called, as
  with HTTP. Before, if the commit of a write that is not in a transaction gave
  an error, the error named `commit_transaction`. If the client cannot send a
  row, it does not start a transaction first.
- Through `TableClient`, if `ModifyRows` gives an error for a write that is not
  in a transaction, the client aborts its tablet transaction. Before, that
  transaction stayed open on the proxy until its timeout. The caller gets the
  error of `ModifyRows`, and the answer to the abort does not change it.

## 0.3.1 - 2026-08-16

This crate has no changes of its own. Its version is the version of the
workspace.

## 0.3.0 - 2026-08-16

This is the first release, and it is a pre-release.

### Fixed

- Before the rowset encoder allocates memory, it does a check of each row limit
  and of the 1 GiB limit of an RPC attachment. If it cannot allocate the memory,
  it returns an error, and the process does not abort.
- The backpressure of a connection includes the requests that the connection
  sent: each connection has a maximum of 256 calls in flight. A cancellation
  keeps the slot of its call until the writer processes it, thus the connection
  does not discard subsequent cancellations.
- The end-to-end examples have different Cargo target names: `rpc_e2e` for the
  RPC client and `client_e2e` for the HTTP client.

### Added

This release adds a client for the YTsaurus RPC proxy. The client has all four
protocol layers, and the TCP framing is the lowest.

- Bus (layer 1): the crate encodes and decodes packets, makes sure that the
  CRC-64 is correct, and does the handshake. The incremental decoding is
  sans-io, and it reads nothing from the buffer until a full packet is there.
- The crate has the CRC-64 of YTsaurus, which is not one of the CRC-64
  algorithms that have a name. Its polynomial is `0xE543279765927881`. The crate
  calculates the table at compile time. A check compares it with the table and
  the canonical vectors of the Go SDK.
- RPC envelope (layer 2): request messages and response messages. `TError` keeps
  its nested errors and its attributes. The client sends the timeout of each
  request to the server and also applies it locally. The layer has cancellation
  at the protocol level, and token authentication through `TCredentialsExt`.
- Row wire format (layer 4): unversioned rowsets and each value type. It also
  has the rule for 8-byte alignment and padding. It has the null row that a
  lookup returns for a key that is not in the table.
- A connection actor multiplexes concurrent requests. It has a bounded writer
  channel, and a reader task that sends each response to its caller.
- The API subset is `start_transaction`, `ping`, `commit`, `abort`,
  `lookup_rows`, `select_rows`, `modify_rows` and `DiscoverProxies`. A caller
  can call each other method through `Connection::invoke_raw`.
- The golden vectors come from `tests/rpc-go-interop/`, a Go program with yt/go
  at the fixed version v0.0.33. The Rust tests use the vectors in the two
  directions.
- An end-to-end example writes, does a lookup, selects and deletes on a live
  cluster: `cargo run -p ytsaurus-rpc --example rpc_e2e`.

### Deliberate divergences from the reference clients

[docs/rpc-compatibility.md](../../docs/rpc-compatibility.md) records these
divergences.

- Composite values keep their payload, as in the C++ code. The writer of the Go
  SDK does not write the payload. A test in the Go harness makes sure that the
  Go defect is there.
- A zero checksum (`NullChecksum`) means "do not verify", as in the C++ code.
  The Go SDK does a check of each checksum.
- Each service has its own major protocol version: `ApiService` has 1 and
  `DiscoveryService` has 0. A live proxy does not accept a call to
  `DiscoveryService` that sends version 1.

### Found by independent review, before any of this shipped

- The deadline of a call includes the time that the request is in the queue. A
  call that starts after the reader task stopped gives an error, and does not
  wait with no limit. `connection_failure_modes.rs` has tests for the two.
- The rowset encoder applies the three rowset limits that the decoder applies.
  Thus, the encoder does not accept a value that is too large. The length word
  of the value does not overflow into a corrupt stream.
- The client connects and does the handshake with a deadline.
- Four tests that could not fail can fail.
- The four primary methods have tests for their requests. The step that makes a
  request is not the step that calls, and the tests do a check of each field.

### Found by a second review, at the final state

- When a caller that is not in a runtime drops a `Connection`, there is no
  panic. The `Connection` releases its reader task and its socket, also when the
  peer does not close first.
- The packet encoder does not accept a part that is larger than the part-size
  limit. It does not truncate the size of the part to `u32`.
- The number of parts has its own limit, which is much lower than the limit of
  the packet size. Thus, a packet of many empty parts cannot use all the memory.
- Cancellations have their own channel, and the writer reads that channel first.
  Thus, the client does not discard a cancellation when the request queue is
  full.
- Before `init-protos.sh` reports success, it does a check of the working tree,
  not only of the fetched commit.
- The async `Client` has tests that are not in the live-cluster example. Tests
  compare the wire-visible constants (the packet signature, the field number of
  the credentials) with fixed values.

### Added later in the same cycle

- `ytsaurus_rpc::blocking` is a new facade with the shape of
  `reqwest::blocking`: a private current-thread runtime and one call at a time.
  It implements `ytsaurus_api::TableClient`, which `create_rpc_client` and
  `create_client` return. The async `Client`, which multiplexes, did not change.
- `lookup_rows_with_columns` and `select_rows_with_columns` of the transaction
  are new. They also return the column names of the response.

### Not implemented

The crate does not have TLS, compression codecs, versioned rowsets, streaming
reads and writes, retry policies, connection pooling, or HTTP bootstrap
discovery. The compatibility document lists the open gates.
