# Plan: full Skiff support

This document gives the meaning of "full Skiff support" against the C++
implementation. The items are in the sequence of the work, and each
item has the test that closes it.
[`skiff-compatibility.md`](./skiff-compatibility.md) records the work that is
done. "Full" is the surface that `library/cpp/skiff`,
`yt/yt/library/skiff_ext` and `yt/yt/library/formats/skiff_*` give. A cluster
can give each part of that surface to a job or to a client.

## The audit

On 2026-08-16, an audit compared the crate with the C++ implementation. The
audit used `ytsaurus-yson` 0.4.10. In this PyPI wheel, `load_skiff` and
`dump_skiff` are compiled `library/cpp/skiff`: the C++ writer and parser
themselves, with no Arcadia build. The harness is
[`tests/skiff-cpp-interop/`](../tests/skiff-cpp-interop/), and its Rust part
runs with the workspace suite.

Each item that the audit compared was byte-identical:

- `int64`, `uint64`, `boolean`, `double` and `string32` at their boundaries
  (with `-0.0` and a payload that is not UTF-8)
- `variant8<nothing; T>` optionals on the two tags
- `repeated_variant8` list items and nested `tuple` structs
- `$sparse_columns` as a `repeated_variant16` with no field, one field and
  more than one field set
- `$other_columns` with binary YSON that the C++ code wrote
- The `$row_index`, `$range_index` and `$key_switch` control columns
- Two table schemas that the `Variant16` prefix multiplexes
- A `$name` reference that `skiff_schema_registry` resolves.

Thus no item in Phases 1 to 3 changes the bytes that this crate writes at
this time. Each item adds a type, a rule or a framing tag.

The bindings limit the audit, and the format does not. The limits are in
[its README](../tests/skiff-cpp-interop/README.md#two-doors-because-neither-reaches-everything).
The two layers of the bindings give no access to `int8`, `int16`, `int32` and
their unsigned equivalents, although the C++ converters implement them.
`yt/yt/python/` does not contain `int128`, `uint128`, `int256` or `uint256`,
and a build of the bindings from source does not help. `$remaining_row_bytes`
and the end-of-stream tag are in `yt/yt/library/formats/`, thus the bindings
do not write them. A cluster gives access to all these items.

## Where the work sits

| Layer | Upstream | Here | Effect of an error |
| --- | --- | --- | --- |
| Serialization | `library/cpp/skiff` | `ytsaurus-skiff` `wire.rs` | Bytes. The reader reads a stream incorrectly, or cannot read it. |
| Table schema matching | `yt/yt/library/skiff_ext/schema_match.cpp` | partly `ytsaurus-job` `skiff.rs` | Columns. The crate does not accept a correct schema, or a column goes into an incorrect field. |
| Logical type mapping | `yt/yt/library/formats/skiff_yson_converter.cpp` | absent | Types. The crate has no representation of a `decimal` column or a `list<T>` column. |

An error in each layer has a different effect. Thus each phase has its own
gate.

## Phase 1: serialization parity

These are the differences that the C++ run of 2026-08-16 found. The
difference with the largest cost is first.

1. `uint128` and `uint256`. Add the two types to `WireType`, to `Value` and
   to the two codecs. `uint128` is sixteen little-endian bytes, and `uint256`
   is thirty-two. This agrees with `ParseUint128` and `ParseUint256`, which
   read two and four little-endian `ui64` words, low word first. `uuid`
   columns go on the wire as `uint128`, thus there is no `uuid` path at this
   time.
2. Strict `boolean`. `TUncheckedSkiffParser::ParseBoolean` throws for a value
   of more than 1. Decode `0x02` as an error, not as `true`. The Go SDK is
   also not strict here, thus only the C++ corpus finds a regression.
3. The `0xFFFF` end-of-stream tag. `TSkiffWriter::Close` writes this tag when
   `EnableEndOfStream` is set. `Decoder::next_row` must read the tag as a
   correct end of stream, not as table index 65535. `Encoder` must get an
   opt-in `finish_with_end_of_stream`. The cause is that the upstream tag is
   a control attribute, not part of the framing.
4. Schema validation parity. Do not accept a variant with no children, as
   `CreateVariant8Schema` does not. Keep the child-count limits of this
   crate. C++ has no such limits, and a reader cannot read a `variant8` with
   300 children.
5. Value accessors for `int256` and `uint256`. The crate keeps the bytes as
   they are, which is correct. Add a view of four `u64` values that hides the
   word order.

Gate: Rust round trips and boundary tests for the new types, and a cluster
fixture with a `uuid` column. The Go corpus and the C++ corpus cannot close
these items (refer to Phase 5).

## Phase 2: table schema matching

This phase is the work that `schema_match.cpp` does. Its place is
`ytsaurus-skiff`, as a `TableDescription`, and not `ytsaurus-job`, because
the table I/O of the client uses the same rules.

1. The division into dense, sparse and other columns. `$other_columns` must
   be `yson32` and last. `$sparse_columns` must be `repeated_variant16`. It
   must be second-to-last if `$other_columns` is present, and last if not.
   Each other root child is a dense field and must have a name. Each name is
   unique in the dense and sparse fields together.
2. Control columns at each position in the dense part. The upstream code
   records the positions of `$key_switch`, `$row_index`, `$range_index` and
   `$remaining_row_bytes`. `SkiffJobReader` accepts only a contiguous prefix,
   thus it does not accept a schema that the cluster accepts.
3. `$sparse_columns` as a named map: `name -> value`, without absent and null
   fields, with `0xFFFF` as the terminator. The audit showed that the wire
   shape is correct. The names are missing.
4. `$other_columns` as a YSON map. On a read, divide the map into named
   values. On a write, collect the unnamed columns. Do not accept a row with
   an unnamed column when there is no `$other_columns` field.
5. Modes of `$row_index` and `$range_index`. `variant8<nothing;int64>` is
   `Incremental`. The writer writes the value only when it does not continue
   the previous value, and tag 0 is "one more than the last". The three-child
   `variant8<nothing;int64;nothing>` is `IncrementalWithError`, where tag 2
   shows that the index is not available. At this time, the crate reads only
   the first mode, and only as a simple optional.
6. `$remaining_row_bytes`. The schema declares it as `int32`. The C++ writer
   writes it as a `u32` byte count, then the remaining part of the row
   (`StartBlob` and `FinishBlob` in the C++ writer). This item is last,
   because a two-pass or buffered encoder is necessary for it.

Gate: cluster fixtures from a job that has each shape in its input schema.
`tests/skiff-cpp-interop/` pins the wire shape of items 1, 3 and 4. It does
not pin the incremental form of item 5 or item 6, which
`yt/yt/library/formats/skiff_writer.cpp` writes.

## Phase 3: YT logical types

`skiff_yson_converter.cpp` has the mapping of logical types to Skiff. Without
this mapping, a caller can give only `int64` columns in a schema.

1. Composite types. The mappings are: `optional<T>` → `variant8<nothing; T>`,
   `list<T>` → `repeated_variant8<T>` (tag 0 for each item, then the `0xFF`
   terminator), `struct` and `tuple` → `tuple`, `variant` → `variant8` or
   `variant16`, `dict<K,V>` → `repeated_variant8<tuple<K,V>>`, `tagged<T>` →
   `T`. As an alternative, each type can go on the wire as `yson32`, the
   fallback that each converter accepts. The `composite.hex` vector pins the
   first three mappings against C++ bytes. `variant`, `dict` and `tagged`
   have no vector.
2. `decimal`. The wire type is `int32`, `int64`, `int128` or `int256`, as the
   precision sets. The value is the binary decimal representation of YT.
3. `uuid`. The wire type is `uint128`, with the two halves byte-swapped and
   the high word first. `TUuidParser` writes `HostToInet(High)`, then
   `HostToInet(Low)`. A vector of its own is necessary for `uuid`.
4. Time-zone types. The wire type is `tuple<inner; uint16>`, and the second
   element is the time-zone index.
5. Schema inference. The inference makes a Skiff format from a YT table
   schema, as `InferFormat` of Go does. Then a hand-written Skiff schema is
   not necessary to read a typed table.

Gate: a cluster round trip for each type. Each round trip writes with YSON,
reads as Skiff and compares. A local corpus decides only the shape that a
composite type gets. The mapping has a meaning only with the table schema of
a table on a cluster.

## Phase 4: typed rows

1. Serde `SkiffRow`: typed `Scan` and `Write` on top of the dynamic `Value`.
   Then a job declares a struct and does not get values from a tuple by
   index. This item is last, because it is ergonomics on a codec that must be
   correct first.

## Phase 5: a standing gate against C++

Go stays the reference that is always on: one `go test`, no wheels, and the
surface that most jobs use. Go has these limits:

- No codec for `int128` or `int256`
- No `uint128` or `uint256`
- No repeated-variant path
- No code for `$sparse_columns` or `$other_columns`
- The same boolean that is not strict.

Thus a green Go gate gives only a small quantity of information about
Phases 1 to 3. `tests/skiff-cpp-interop/` covers part of these items at no
build cost, but it gives access to none of those wide types. The Go gate and
`tests/skiff-cpp-interop/` do not cover these two items:

1. Cluster fixtures. This is the open gate 5 in the compatibility document.
   Only cluster fixtures can decide Phases 2 and 3. These phases have a
   meaning only with the table schema of a table on a cluster. A cluster also
   gives access to the narrow and wide integers.
2. A compiled C++ harness. `library/cpp/skiff` is four `.cpp` files, but it
   links the `util` library of Arcadia. Thus the harness is a Docker builder
   on the pinned submodule. The builder writes vectors for the wide types and
   reads the vectors of Rust. This item is last. It is the only item that
   adds an Arcadia build, and it is necessary only if a cluster cannot decide
   the types of Phase 1.

## Order

Phase 1 is first: it is small and byte-level, and each subsequent phase
encodes through it. Phase 2 is second. A cluster can write a schema that this
crate does not accept at this time. The most probable such schema has a
control column in an unusual position. Phase 3 is the largest, and Phases 1
and 2 are necessary for it. A delay of Phase 4 blocks nothing.
