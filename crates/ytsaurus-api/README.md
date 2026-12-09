# ytsaurus-api

This crate is the YTsaurus client interface that is independent of the
transport: one API for two transports.

**This crate is pre-release, published from 0.3.0.** The interface is not
stable, and it is the part of this workspace that is most expensive to change
after a release. Thus the version is 0.x, and the interface can change in a
patch release. `create_client` and `create_rpc_client` of `ytsaurus-client`
return the `TableClient` of this crate. For RPC,
[`ytsaurus-rpc`](../ytsaurus-rpc) is the implementation behind `TableClient`.

## Why

YTsaurus gives access to its dynamic tables through two transports. The C++
client gives the two transports one interface with two constructors:

```cpp
IClientPtr CreateClient   (const TString& serverName, ...);  // HTTP
IClientPtr CreateRpcClient(const TString& serverName, ...);  // RPC proxy
```

This crate is the Rust equivalent of the item that those constructors return.
It has the same layers as the C++ code:

| C++ | here |
| --- | --- |
| `yt/yt/client/api`: the interface | this crate |
| `yt/yt/client/api/rpc_proxy`: one implementation | [`ytsaurus-rpc`](../ytsaurus-rpc) |
| `yt/cpp/mapreduce`: the wrapper with the two constructors | [`ytsaurus-client`](../ytsaurus-client) |

The constructors are in `ytsaurus-client`, which has this crate and
`ytsaurus-rpc` as dependencies. Thus one line selects a transport:

```rust
use ytsaurus_api::{LookupOptions, Row};

fn main() -> Result<(), ytsaurus_api::Error> {
    let client = ytsaurus_client::create_client("http://localhost:8000")?;   // HTTP
    // or, with the `rpc` feature:
    // let client = ytsaurus_client::create_rpc_client("localhost:8011")?;   // RPC

    let key = Row::new().with("key", 1i64);
    let rows = client.lookup_rows("//tmp/table", &[key], &LookupOptions::default())?;
    println!("{rows:?}");
    Ok(())
}
```

## The interface is synchronous

The C++ wrapper blocks. `ytsaurus-rpc` is async on tokio, and each other crate
in this workspace is synchronous. A MapReduce job is a synchronous process
that has one function. Async callers use `ytsaurus_rpc::Client` directly,
which is the method to keep many requests in flight. This interface lets code
move between transports.

`TableClient` is `Send + Sync`. Calls from more than one thread through the
blocking facade of RPC are correct. These calls overlap on the one connection
of the facade, and only one thread at a time does the I/O of the connection.

## The row model

A row identifies its columns by name, not by ID. The RPC wire format gives
each value a number and resolves the number through a name table. HTTP gives
each value its name directly. It is not necessary for a caller to know which
transport is in use.

```rust
use ytsaurus_api::{Row, Value};

let row = Row::new().with("key", 1i64).with("value", "hello");
assert_eq!(row.get("key"), Some(&Value::Int64(1)));
```

A row keeps its columns in the sequence in which the caller added them. The
cause is that the column sequence of a key row is the key sequence of the
table. A sort of the columns makes a request for a different row. Strings are
bytes, not `String`, because a YTsaurus column can contain a value that is not
UTF-8.

## What it covers, and what it does not

This crate has the API of dynamic tables. The two transports implement
`lookup_rows`, `select_rows`, `insert_rows` and `delete_rows`. Only RPC
implements tablet transactions (refer to [One asymmetry](#one-asymmetry)).

Cypress, operations and file I/O stay in `ytsaurus-client`. The RPC crate does
not implement them. An interface that has half of its methods not available on
one transport is worse than two different APIs.

## One asymmetry

**Tablet transactions are for RPC only.** A tablet transaction is sticky: it
belongs to the proxy that made it. Each subsequent call in the transaction must
go to that proxy, but an HTTP client routes each request independently. When a
client asks for a tablet transaction through HTTP, an actual cluster gives
this answer:

```text
Sticky transaction … is not found, this usually means that you use tablet
transactions within HTTP API; consider using RPC API instead
```

Thus the HTTP implementation returns `Error::Unsupported` immediately, with
that advice as a quotation. It does not wait for an error on the second call.
All other calls (reads, and writes that are not in a transaction) operate on
the two transports.

## Checked against a real cluster

```sh
cargo run -p ytsaurus-client --features rpc --example both_transports
```

This example runs the same code through each transport with one cluster, and
it compares the results row by row. The two transports have no common part on
the wire (YSON through HTTP, the row wire format through the bus). Thus the
example is a differential test between two independent implementations of the
same calls.
