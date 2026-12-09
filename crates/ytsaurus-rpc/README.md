# ytsaurus-rpc

This crate is a Rust client for the YTsaurus RPC proxy. It has the bus
framing, the RPC envelope, and the row wire format that dynamic tables use.

**This crate is pre-release, published from 0.3.0.** Not all ship gates are
green, and the API can change in a patch release. The list of what operates,
what does not operate, and what ran with an actual cluster is in
[docs/rpc-compatibility.md](../../docs/rpc-compatibility.md).

## Why this exists

HTTP API v4, which [`ytsaurus-client`](../ytsaurus-client) uses, gives access
to `select_rows`, `lookup_rows`, `insert_rows` and `delete_rows`. This crate is
for latency and throughput when many requests occur at the same time. One
connection multiplexes many in-flight requests, but HTTP pays the cost of a
request for each request. Tablet transactions are for RPC only.

If latency and throughput with many requests are not your bottleneck, use the
HTTP client. The HTTP client has none of the gates in the compatibility
document.

## The protocol is four layers

| Layer | What it is | Module |
| --- | --- | --- |
| 1 | Bus: framed packets with a CRC-64 checksum, through TCP | `bus` |
| 2 | RPC envelope: request and response headers, `TError` | `rpc` |
| 3 | API surface: generated protobuf | `ytsaurus-proto` |
| 4 | Row wire format: rows in attachments, not protobuf fields | `wire` |

Rows do not go as protobuf. `api_service.proto` says "actual data is passed
via attachments in the wire protocol", and the request has only a descriptor
that names the columns. That format is not YSON and it is not Skiff. It is a
third format, and it is mandatory for each read and each write of a dynamic
table.

## Shape

The parsers are sans-io. `crc64`, `bus::packet`, `rpc` and `wire` are pure
functions from bytes to values with no `async`, and thus the tests of each one
use no runtime. For the same cause, a fuzzer can use them, but at this time no
fuzzer does (gate E). `async` occurs only at the I/O edges, which are
`bus::Bus` and `connection::Connection`.

A connection is an actor. A writer task empties a bounded channel that has a
maximum of 256 calls in flight, and this limit gives backpressure. A reader
task routes each response to the `oneshot` that waits for it. When a call gets
a timeout, the call sends the cancellation message of the protocol. If the
timeout is on the client side only, the proxy continues its work on a result
that no one reads.

This crate is async, on tokio, and the other crates of this workspace are not.
Multiplexed in-flight requests are the cause to use this protocol.

## Use

```rust
use ytsaurus_rpc::client::{Client, LookupOptions, StartTransactionOptions, TransactionType};
use ytsaurus_rpc::wire::{UnversionedValue, Value};

async fn example() -> ytsaurus_rpc::error::Result<()> {
    let client = Client::connect("localhost:8011").await?;

    let transaction = client
        .start_transaction(TransactionType::Tablet, StartTransactionOptions::default())
        .await?;
    transaction
        .insert_rows("//tmp/table", &["key", "value"], &[vec![
            UnversionedValue::new(0, Value::Int64(1)),
            UnversionedValue::new(1, Value::String("hello".into())),
        ]])
        .await?;
    transaction.commit().await?;

    let key = vec![UnversionedValue::new(0, Value::Int64(1))];
    let rows = client
        .lookup_rows("//tmp/table", &["key"], &[key], LookupOptions::default())
        .await?;
    // One answer per key asked for, in order; `None` where the key had no row.
    assert!(rows[0].is_some());
    Ok(())
}
```

A caller can also call a method that this crate does not wrap.
`client.connection().invoke_raw(..)` accepts each service, method and protobuf
body, and `ytsaurus-proto` has the generated type for all 158 methods.

## Building

The build command is `cargo build`. The protobuf bindings come from
[`ytsaurus-proto`](https://crates.io/crates/ytsaurus-proto), which contains
them as generated code. Thus the build does not use the YTsaurus `.proto`
submodule or `protoc`. To make the bindings again, use a checkout of the
repository. Run `./scripts/init-protos.sh`. Then run
`cargo xtask generate-protos`.

## Tests

```sh
cargo test -p ytsaurus-rpc                     # unit tests + golden vectors
cd tests/rpc-go-interop && go test ./...       # regenerate the vectors
cargo run -p ytsaurus-rpc --example rpc_e2e    # against a live RPC proxy
```

The pinned Go SDK makes the golden vectors, as in `tests/skiff-go-interop/`.
No person writes them. Thus the check of the format does not use only the
interpretation of the specification that this crate has.

`tests/cluster-e2e/run_local_cluster.sh` starts a local cluster with an RPC
proxy on `localhost:8011`. Run this script before `rpc_e2e`. The `Cluster E2E`
workflow, which runs after a merge, also runs the example.
