# ytsaurus-yson

[![crates.io](https://img.shields.io/crates/v/ytsaurus-yson.svg)](https://crates.io/crates/ytsaurus-yson)
[![docs.rs](https://img.shields.io/docsrs/ytsaurus-yson)](https://docs.rs/ytsaurus-yson)
[![CI](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/ci.yml)
[![licence](https://img.shields.io/badge/licence-Apache--2.0-blue.svg)](LICENSE)

This crate is a [YSON](https://ytsaurus.tech/docs/en/user-guide/storage/yson)
serializer and deserializer (text and binary) on serde, for communication with
[YTsaurus](https://ytsaurus.tech).

> This crate is a fork of [ss123she/yson-rs](https://github.com/ss123she/yson-rs),
> vendored at revision
> [`ba2044c711cefa65259e25122fea21c36f451093`](https://github.com/ss123she/yson-rs/commit/ba2044c711cefa65259e25122fea21c36f451093)
> (2026-04-01, published upstream as v0.1.3). Nearly all of the code is upstream's
> work. Everything this fork changed is listed in [CHANGELOG.md](CHANGELOG.md).
>
> The fork lets the job runtime evolve the parser (streaming reads, in
> particular) without waiting on upstream. It is published as `ytsaurus-yson`;
> the `yson-rs` name belongs to its upstream author.

Licensed under [Apache-2.0](../../LICENSE).

Upstream offers yson-rs under MIT or Apache-2.0; this fork takes it under
Apache-2.0. The upstream licence texts are retained as received; see
[NOTICE](NOTICE).

## Usage

```rust
use serde::{Deserialize, Serialize};
use ytsaurus_yson::{YsonFormat, from_slice, to_vec};

#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct Row {
    key: String,
    count: u64,
}

fn main() -> Result<(), ytsaurus_yson::YsonError> {
    let row = Row { key: "hello".into(), count: 42 };
    let bytes = to_vec(&row, YsonFormat::Binary)?;
    let decoded: Row = from_slice(&bytes, YsonFormat::Binary)?;
    assert_eq!(row, decoded);
    Ok(())
}
```

Attributes are fields that have the prefix `@`, and `$value` contains the
body of a scalar that has attributes:

```rust
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct ControlRecord {
    #[serde(rename = "@table_index")]
    table_index: i64,
}
// YSON: <table_index=1>#
```

`Option<T>` is `None` for `#` and for `<...>#`. Thus a plain `YsonValue` is
necessary to read the attributes of an entity.
[`de::Deserializer`](src/de.rs) has the other parts of the contract.

For a column that contains arbitrary bytes and not text, use
[`serde_bytes`](https://docs.rs/serde_bytes) (refer to limitation 3 in
[Known limitations](#known-limitations)).

## Binary format reference

These are the markers that this crate implements, from the
[YSON specification](https://ytsaurus.tech/docs/en/user-guide/storage/yson):

| Marker | Type | Payload |
| --- | --- | --- |
| `0x01` | string | zigzag varint length (`sint32`), then that many raw bytes |
| `0x02` | int64 | zigzag varint (`sint64`) |
| `0x03` | double | 8 bytes, little-endian |
| `0x04` / `0x05` | boolean | false / true |
| `0x06` | uint64 | unsigned varint |
| `0x23` `#` | entity | |
| `0x3C` `0x3E` `< >` | attributes | |
| `0x5B` `0x5D` `[ ]` | list | |
| `0x7B` `0x7D` `{ }` | map | |
| `0x3D` `=` | key/value separator | |
| `0x3B` `;` | item separator | |

## Testing

```sh
cargo test -p ytsaurus-yson
cargo bench -p ytsaurus-yson     # see BENCHMARKS.md
```

This fork adds tests to the upstream suite. It adds golden-byte tests for each
YTsaurus control record, and round trips with fixtures that the Go YSON
implementation made. It also adds a deterministic no-panic sweep. The
performance baseline is in [BENCHMARKS.md](BENCHMARKS.md).

For the libFuzzer targets in [`fuzz/`](fuzz/), nightly and one more
installation are necessary:

```sh
cargo install cargo-fuzz
cargo +nightly fuzz run fuzz_target_1 -- -max_total_time=60   # binary
cargo +nightly fuzz run fuzz_target_2 -- -max_total_time=60   # text
```

`tests/fuzz_smoke_tests.rs` does a deterministic test of the same entry
points. Thus CI gets a no-panic signal without the libFuzzer targets.

## Known limitations

This project knows of no limitation in this list that gives an incorrect
result for the YTsaurus job protocol. Some of the limitations are important
for other uses.

1. The API uses a full slice: `from_slice` must have the full document in
   memory. The input of a job can be much larger than RAM.
   [`ytsaurus-job`](../ytsaurus-job/) does the streaming read of that input,
   and it parses again at the record boundaries.
2. A map does not keep the sequence of its keys. `YsonNode::Map` is a
   `BTreeMap`, and thus decoding and then encoding sorts the keys. After
   that, the values are the same, but the bytes are not. YTsaurus gives no
   meaning to the column sequence, and thus this is safe for rows. For a
   byte-exact pass-through, use the raw-bytes path in `ytsaurus-job`.
   [`parse_entries`](src/tree.rs) keeps the key sequence of a top-level map.
3. **Decoding into `String` gives an error on non-UTF-8 columns.** The
   deserializer gives serde a YSON string that is UTF-8 as a `str`. It gives
   serde only a string that is not UTF-8 as bytes. For a byte column, declare
   the field as `#[serde(with = "serde_bytes")] Vec<u8>`, which accepts the
   two forms. `YsonValue` always keeps the raw bytes.
4. Doubles in text mode do not keep their precision. Serialization to text
   uses a shortest-representation formatter, and the YTsaurus documentation
   says that this is lossy in general. Use binary for numbers that must stay
   accurate, as jobs do.
5. The limit of the nesting is 256 nodes, with the innermost node in the
   count, and upstream has the same limit. No setting changes the limit. A
   deeper document gives the error `Recursion limit exceeded`. `from_slice`
   into a typed value recurses one time for each level. At the limit, a
   release build uses less than 512 KiB of stack. A build without
   optimization uses a maximum of 5 MiB, which is more than the default 2 MiB
   of a spawned thread (measured on macOS aarch64). A `YsonValue`, and
   `parse_value`, keep their levels on the heap.
6. **The `Index` impl of `YsonValue` panics** on a key that is not in the map
   or on a value that is not a map. It is better to use `attr()` /
   `as_str()` / `as_i64()`, which return `Option`.
7. **A `YsonValue` in some positions reads a map key that starts with `@`, or
   `$value`, as an attribute or as the body.** These positions are an
   untagged enum, an internally tagged enum, an adjacently tagged enum that
   has its content before the tag, and `#[serde(flatten)]`. For such a value,
   serde uses a buffer in the form that typed structs read, where attributes
   are fields with the name `@name`. In other positions, a `YsonValue` gets
   attributes only from `<...>`, as [`parse_value`](src/tree.rs) does.
   `parse_value` also reports a key that occurs more than one time, and
   top-level attributes.
8. `i128` and `u128` are not available. YSON has no such type. The serializer
   rejects a value that is not in the range of `int64`/`uint64` at
   serialization time.
