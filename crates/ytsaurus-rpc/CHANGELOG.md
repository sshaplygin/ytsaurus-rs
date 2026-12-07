# Changelog

All notable changes to `ytsaurus-rpc` are recorded here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this crate follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This crate is **pre-release**. The ship gates in
[docs/rpc-compatibility.md](../../docs/rpc-compatibility.md) are not all green
(gate D, the HTTP `discover_proxies` bootstrap, is open), and the API may change
in a patch release. The scope is deliberately narrow: transactions,
`lookup_rows`, `select_rows` and `modify_rows`, not the other 150 request types.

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
  `codes` has new constants for the two error codes. `blocking::Client` sends
  the value from `ytsaurus_api::SelectOptions`.
- Through `TableClient`, an error names the method that the caller called, as
  with HTTP. Before, if the commit of a write that is not in a transaction gave
  an error, the error named `commit_transaction`. If the client cannot send a
  row, it does not start a transaction first.
- Through `TableClient`, if `ModifyRows` gives an error for a write that is not
  in a transaction, the client aborts its tablet transaction. Before, that
  transaction stayed open on the proxy until its timeout. The caller gets the
  error of `ModifyRows`, and the answer to the abort does not change it.

## 0.3.1 - 2026-08-16

No changes to this crate beyond the version, which tracks the workspace.

## 0.3.0 - 2026-08-16

First release, as pre-release.

### Fixed

- Rowset encoding checks every row limit and the 1 GiB RPC attachment limit
  before reserving memory, and returns an allocation failure as an error
  instead of aborting.
- Connection backpressure counts requests already sent: at most 256 calls in
  flight per connection, and a cancellation keeps its call's slot until the
  writer handles it, so later cancellations are not lost.
- The end-to-end examples have distinct Cargo target names: `rpc_e2e` for the
  RPC client, `client_e2e` for the HTTP client.

### Added

A client for the YTsaurus RPC proxy, covering all four protocol layers from the
TCP framing up.

- Bus (layer 1): packet encode and decode with CRC-64 verification, the
  handshake, and sans-io incremental decoding that consumes nothing until a
  whole packet has arrived.
- YTsaurus's CRC-64, which is none of the named variants: polynomial
  `0xE543279765927881`, table derived at compile time and checked against the
  Go SDK's table and canonical vectors.
- RPC envelope (layer 2): request and response messages, `TError` with nesting
  and attributes preserved, per-request timeouts sent to the server and applied
  locally, protocol-level cancellation, and token authentication through
  `TCredentialsExt`.
- Row wire format (layer 4): unversioned rowsets, every value type, the 8-byte
  alignment and padding rule, and the null row a lookup returns for a missing
  key.
- A connection actor multiplexing concurrent requests, with a bounded writer
  channel and a reader task routing each response to its caller.
- The API subset: `start_transaction`, `ping`, `commit`, `abort`,
  `lookup_rows`, `select_rows`, `modify_rows` and `DiscoverProxies`. Any other
  method is reachable through `Connection::invoke_raw`.
- Golden vectors from `tests/rpc-go-interop/`, a Go program pinned to yt/go
  v0.0.33, consumed by the Rust tests in both directions.
- An end-to-end example that writes, looks up, selects and deletes on a real
  cluster: `cargo run -p ytsaurus-rpc --example rpc_e2e`.

### Deliberate divergences from the reference clients

Recorded in [docs/rpc-compatibility.md](../../docs/rpc-compatibility.md).

- Composite values keep their payload, as in the C++; the Go SDK's writer
  omits it. A test in the Go harness pins the Go defect.
- A zero checksum (`NullChecksum`) means "do not verify", as in the C++; the
  Go SDK verifies every checksum.
- The major protocol version is per service: `ApiService` is at 1 and
  `DiscoveryService` at 0, and a real proxy refuses a call to the latter that
  announces 1.

### Found by independent review, before any of this shipped

- A call's deadline covers queuing the request, and a call made after the
  reader task died fails instead of waiting for ever. Both are tested in
  `connection_failure_modes.rs`.
- The rowset encoder enforces the three rowset limits the decoder checks, so an
  oversized value is refused instead of wrapping its length word into a
  corrupt stream.
- Connect and handshake have a deadline.
- Four tests that could not fail now can.
- The four core methods have request coverage: request building is separate
  from calling, and each field is asserted.

### Found by a second review, at the final state

- Dropping a `Connection` outside a runtime no longer panics, and it releases
  its reader task and socket even when the peer does not close first.
- The packet encoder refuses a part above the part-size limit instead of
  truncating its size to `u32`.
- Part counts have their own ceiling, much lower than the packet size ceiling,
  so a packet of many empty parts cannot exhaust memory.
- Cancellations have their own channel, drained by the writer first, so a full
  request queue no longer swallows them.
- `init-protos.sh` checks the working tree, not only the fetched commit, before
  reporting success.
- The async `Client` is tested outside the live-cluster example, and the
  wire-visible constants (packet signature, credentials field number) are
  asserted against fixed values.

### Added later in the same cycle

- `ytsaurus_rpc::blocking`, a facade in the shape of `reqwest::blocking`: a
  private current-thread runtime, one call at a time, implementing
  `ytsaurus_api::TableClient`, the interface `create_rpc_client` and
  `create_client` both return. The multiplexing async `Client` is unchanged.
- `lookup_rows_with_columns` and the transaction's `select_rows_with_columns`,
  which also return the reply's column names.

### Not implemented

TLS, compression codecs, versioned rowsets, streaming reads and writes, retry
policies, connection pooling, and HTTP bootstrap discovery. The open gates are
listed in the compatibility document.
