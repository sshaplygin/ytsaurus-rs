# RPC proxy compatibility

This document gives each surface of `ytsaurus-rpc`, the state of the surface,
and its ship gate.

Status: pre-release. The project published `ytsaurus-proto` and `ytsaurus-rpc`
at 0.3.0 by human decision (Hard rule 1), before these gates were green. The
gates continue to apply to the claim of compatibility. The version is 0.x, and
the API can change in a patch release. The scope is transactions,
`lookup_rows`, `select_rows` and `modify_rows`, not the other 150 request
types.

## What it is pinned to

| Item | Pin | Where |
| --- | --- | --- |
| `.proto` files | ytsaurus/ytsaurus `stable/25.4` @ `c91fcbe2cd0b9bf8a2fbae078885b9d423f22b62` | `third_party/ytsaurus` submodule |
| Reference implementation for vectors | Go SDK `yt/go` v0.0.33 | `tests/rpc-go-interop/go.mod` |
| Cluster of the verification | `ghcr.io/ytsaurus/local:stable`, server `25.4.260522002` | [`rpc_e2e.rs`](../crates/ytsaurus-rpc/examples/rpc_e2e.rs) runs in the post-merge `Cluster E2E` workflow with the RPC proxy of the local cluster |

The protos are a submodule, not a copy. The submodule is one specified
upstream commit and is byte-identical, and the build fetches nothing. The
local cluster of the verification runs the `stable/25.4` branch. The pin moves
only when a human moves it.

## Layer by layer

### Layer 1: bus framing

| Surface | State | Verified by |
| --- | --- | --- |
| Fixed 36-byte packet header | Implemented | Unit tests pin each field offset |
| Variable header (sizes, checksums, trailing checksum) | Implemented | Round-trip and corruption tests |
| `EPacketType` `Message` / `Ack` / `SslAck` | Decoded. The crate sends only `Message` | Unit tests |
| Null part and empty part | Implemented, and the two stay different | `a_null_part_and_an_empty_part_differ_on_the_wire` |
| CRC-64 | Implemented | 12 canonical vectors + bus-shaped vectors that Go made |
| `NullChecksum` means "do not verify" | Implemented | `a_null_checksum_means_do_not_verify` |
| Handshake | Implemented | Stub tests + live cluster |
| Delivery-tracking acks | Not implemented. The crate does not request them, so it does not wait for them | |
| TLS / `SslAck` | Not implemented. The crate refuses a peer for which encryption is mandatory, and does not downgrade the connection | `a_peer_that_requires_encryption_is_refused_not_downgraded` |
| Multiplexing bands | Not implemented. The crate uses the default band | |

The CRC-64 uses the polynomial `0xE543279765927881` in normal (MSB-first)
form. It has a zero initial value and no xor at the end, and it swaps the
bytes of the register on output. It is not ECMA-182, XZ, ISO or Jones.
`crates/ytsaurus-rpc/src/crc64.rs` calculates its table from that constant,
and compares the table with the table and vectors of the Go SDK.

### Layer 2: RPC envelope

| Surface | State | Verified by |
| --- | --- | --- |
| Request message layout (type word, header, body, attachments) | Implemented | Unit tests + live cluster |
| Response parsing, with error responses | Implemented | Unit tests + live cluster |
| `TError`, with its nesting and attributes kept | Implemented | `nesting_survives_the_conversion` |
| Protocol-level cancellation (`rpcc`) | Implemented. The crate sends it when a call gets to its timeout | `a_timeout_reports_the_method_and_cancels_the_request` |
| Timeouts, in the header and locally | Implemented, and the two agree | Same test |
| In-flight calls and cancellations | A limit of 256 for each connection. A cancellation keeps its slot until the writer processes it | Connection unit tests |
| Token authentication through `TCredentialsExt` (field 110) | Implemented | `the_token_is_appended_as_extension_field_110` |
| Compression codecs | Not implemented. `ECodec::None` only, and the header says so | |
| Streaming payload / feedback messages | Not implemented | |
| Retries and `mutation_id` | The field is connected through the code. No retry policy | |

`prost` does not make code for proto2 extensions. Thus the crate appends the
credentials extension manually as field 110, and the result is wire-identical.
A test decodes the field back to a `TCredentialsExt`.

### Layer 3: API surface and discovery

| Surface | State |
| --- | --- |
| Generated types for the full `api_service.proto` | Available through `ytsaurus-proto` |
| `StartTransaction` / `Ping` / `Commit` / `Abort` | Implemented |
| Sticky tablet transactions | A `Transaction` has a clone of the `Client` that started it, so each call in the transaction goes to that proxy |
| `LookupRows`, `SelectRows`, `ModifyRows` | Implemented |
| `DiscoverProxies` through RPC | Implemented |
| HTTP `discover_proxies` bootstrap | Not implemented (refer to gate D) |
| Connection pool, health of each proxy, bans | Not implemented. One connection for each client |
| Each other method of the 158 | Available through `Connection::invoke_raw`, not wrapped |

### Layer 4: row wire format

| Surface | State | Verified by |
| --- | --- | --- |
| Unversioned rowset encode and decode | Implemented | Golden vectors that Go made, in the two directions |
| `Null`, `Int64`, `Uint64`, `Double`, `Boolean`, `String`, `Any` | Implemented | Golden vectors |
| `Composite` | Implemented. Different from the Go SDK (refer to [Deliberate divergences](#deliberate-divergences)) | Round-trip test + a Go test that pins the defect |
| Null row and empty row | Implemented, and the two stay different | `the_null_row_survives_the_reference_bytes` |
| 8-byte alignment and padding | Implemented | A test goes through each length 0..24 |
| Aggregate flag | Kept | `the_aggregate_flag_survives` |
| Aggregate rowset size | Refused before allocation when it is more than the 1 GiB limit of an RPC attachment | `a_rowset_larger_than_one_rpc_attachment_is_refused_before_allocation` |
| Versioned rowsets | Not implemented. Only when a concrete use makes them necessary | |
| Row-stream block envelope | Not implemented. These methods do not use it (refer to [Deliberate divergences](#deliberate-divergences)) | |

## Deliberate divergences

- Composite values do the same as the C++, in which `IsStringLikeType`
  includes `String`, `Any` and `Composite`. The Go writer
  (`yt/go/wire/writer.go`, `writeValue`) processes `TypeBytes` and `TypeAny`
  but not `TypeComposite`. It does not write the payload, but the length word
  counts the payload, and the Go reader reads the payload back.
  `TestCompositeWriterDropsItsPayload` in `tests/rpc-go-interop/` pins the
  defect, and the test gives an error if the Go SDK corrects the defect.
- `TableClient` uses the mapping of the HTTP client for the values of an `any`
  column. The C++ RPC client is different, because it returns the stored
  `Any`. A read goes through `Value::from_yson`, and a write of a
  `Value::Any` sends `Value::to_yson`, which is canonical binary YSON
  ([sdk-comparison.md](sdk-comparison.md#dynamic-tables-administration-the-rest)).
  Writes continue to be different between the transports. The client sends a
  scalar typed, with no schema lookup, as the C++ and Go RPC clients send it.
  The proxy refuses a typed scalar in an `any` column with 307. Thus the
  caller must write a scalar from an `any` column back as
  `Value::Any(value.to_yson()?)`. HTTP accepts the two forms
  ([`any` columns](protocol-reference.md#any-columns)).
- The client reads a `Composite` value (a `struct` or `variant` column) with
  the same `Value::from_yson`, but the bytes are different. RPC sends the
  positional form (`[7;"x"]`, a variant as `[1;"w"]`). HTTP sends the named
  form (`{a=7;b="x"}`, `["y";"w"]`). Thus the same cell reads as two
  different `Value::Any` values (observed on a local cluster,
  25.4.260522002). A `list` column agrees between the two transports. The
  named form is the default `complex_type_mode` of the YSON format
  (`yt/yt/client/formats/config.cpp:22-23`).
  `yt/yt/library/formats/unversioned_value_yson_writer.cpp:22-39` converts
  each column. The two citations are at
  `b335ac71193e69d9e943a4d8d7dc971121331e8c`. On that cluster,
  `complex_type_mode=positional` in `lookup_rows` or `select_rows` did not
  change the output.
- Through RPC, `TableClient::insert_rows` sends a row as the caller gave it.
  Thus a column of a sorted table that is not in the row keeps its stored
  value. The default of HTTP sets that column to null
  ([observed](protocol-reference.md#partial-rows-atomicity-and-the-select-limit)).
  `InsertOptions::with_update(true)` keeps the stored value on the two
  transports. Through RPC, the client refuses `with_update(false)` with
  `Error::Unsupported` before it sends data. To send the nulls, the table
  schema is necessary, and this client does not fetch the schema. The two
  reference RPC clients do not have the option
  ([sdk-comparison.md](sdk-comparison.md#dynamic-tables-administration-the-rest)).
- Checksums do the same as the C++, which does not do the verification when
  the stored value is `NullChecksum`. `packet.cpp` puts
  `expectedChecksum != NullChecksum` before each of the three checks. Go does
  the verification for each checksum. As a result, this crate can operate
  with a peer that has checksums off, or on for only a small number of its
  first parts. The crate rejects nothing that the reference server accepts.
- Part size: the crate accepts what the C++ accepts (1 GB for each part, and
  Go has a limit of 512 MB). The default limit on the full packet is much
  lower, so that a corrupt length word cannot reserve memory without a limit.
- No row-stream envelope: the C++ `SerializeRowStreamBlockEnvelope` is for the
  streaming table reader and writer. For request/response methods, the two
  reference clients put the descriptor in the protobuf message and the raw
  rowset in the attachments. C++ uses
  `DeserializeRowset(rsp->rowset_descriptor(), MergeRefsToRef(rsp->Attachments()))`,
  and Go uses `decodeFromWire(rsp.Attachments)`. An envelope is incorrect for
  these methods.
- Each service has its own major protocol version, as in the C++, which gets
  the version from the service descriptor (`client.cpp`,
  `serviceDescriptor.ProtocolVersion.Major`). `ApiService` announces 1 (the
  `ProtocolVersionMajor` of `yt/go/yt/internal/rpcclient/rpc_proxy.go`), and
  `DiscoveryService` announces 0. A live proxy refuses a `DiscoveryService`
  call that announces 1. The error is "Server major protocol version differs
  from client major protocol version" (`crates/ytsaurus-rpc/src/rpc.rs`).

## Ship gates

This crate gets a status other than pre-release only when all gates are
green. The project relaxed no gate.

- A, the sans-io layers have a check against a reference: green for two of
  four. Rowset vectors come from the pinned Go SDK, and the tests use them in
  the two directions. The CRC-64 agrees with twelve canonical vectors and with
  bus-shaped vectors. For bus framing and the RPC envelope, the only checks
  are against the encoder of this crate and a live proxy. The Go packet
  encoder is not exported. Thus, to close this gate, it is necessary to
  capture bytes from a live proxy as fixtures.
- B, a live proxy accepts what this crate writes, and this crate reads what
  the proxy sends: green. `rpc_e2e` (refer to
  [What it is pinned to](#what-it-is-pinned-to)) does a write, a lookup, a
  select and a delete.
- C, a differential test against the reference driver: not started. No test
  runs the same operation through `ytsaurus-rpc-driver` and compares each
  row. The agreement with the reference comes from a read of the Go and C++
  sources.
- D, discovery without a known proxy: not started. For `DiscoverProxies`
  through RPC, a known proxy is necessary first. The two reference clients
  use the HTTP `discover_proxies` route. That route adds an HTTP stack to
  this crate. `ytsaurus-client` can do that discovery.
- E, fuzz tests of the parsers: not started. The packet and rowset decoders
  read untrusted bytes. They have only exhaustive truncation tests.
- F2, tests for the failure modes of the connection: green.
  `connection_failure_modes.rs` has tests for the two defects that the project
  corrected before release. In the first defect, the deadline did not include
  the time in the queue. In the second defect, after the reader stopped,
  subsequent calls waited with no end.
- F, a connection continues after a proxy stops: not started. An in-flight
  call returns a clear error on a dropped connection (a test shows this).
  There is no reconnection and no ban for each proxy.
- G, the numbers that show the value of the project: not started. Latency and
  throughput with concurrency are the argument for RPC and against HTTP, and
  there are no measurements of them. Until there are measurements, this crate
  is a protocol implementation, not a recommendation.
- H, publishable: green. `cargo package` does not include submodules. Thus
  `ytsaurus-proto` has its generated bindings in the repository, with no
  build script. CI makes them again and gives an error if there is a diff.

## Running the checks

```sh
./scripts/init-protos.sh                       # only to regenerate ytsaurus-proto
cargo test -p ytsaurus-rpc                     # unit tests + golden vectors
cd tests/rpc-go-interop && go test ./...       # regenerate the vectors
cargo run -p ytsaurus-rpc --example rpc_e2e    # against a live RPC proxy
```
