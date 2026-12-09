# Skiff compatibility contract

This document gives the meaning of "compatible with the Go SDK" for
`ytsaurus-skiff`, and it records each item that is not complete.

## Reference baseline

- Go module: `go.ytsaurus.tech/yt/go` v0.0.33 (published 2026-06-04).
- Protocol: the [official Skiff format documentation](https://ytsaurus.tech/docs/en/user-guide/storage/skiff).
- Cluster: the local Docker YTsaurus that `tests/cluster-e2e/` uses.

[`tests/skiff-go-interop/go.mod`](../tests/skiff-go-interop/go.mod) pins the
Go version. A change of the pin must change this document, the Go vectors and the
results of the bidirectional tests at the same time. A newer module is not a
sufficient cause to change the pin.

Go is the executable reference, and C++ is the normative reference. A cluster
links `library/cpp/skiff`, and the job proxy of the cluster writes with it. Go
implements a subset: it has no codec for `int128` or `int256`, no
`$sparse_columns` and no `$other_columns`. A green Go gate is necessary, but
it is not sufficient. Where Go and C++ do not agree, C++ is correct.

[`tests/skiff-cpp-interop/`](../tests/skiff-cpp-interop/) compares this crate
with C++ through a wheel. The limits of `tests/skiff-cpp-interop/` are in its
README and in [the full-support plan](./skiff-full-support-plan.md).

## Compatibility matrix

| Surface in Go v0.0.33 | Current Rust state | Ship gate |
| --- | --- | --- |
| `WireType`: all twenty values | Schema model implemented | Rust enum and YSON tests, and the Go reference test |
| `Schema`, inline table schema and registry reference | Implemented and structurally validated | Only a named-field tuple is permitted as a table root. The format parses and renders against Go-shaped values. |
| Dynamic encoder and decoder for the primitive types that the Go codec has, for variants, repeated variants and tuples | Implemented | Go v0.0.33 vector, Rust round trips, one-byte reads, malformed tag, truncation, blob-limit and row-limit tests. The C++ corpus shows that these bytes are the same as the C++ bytes. The corpus has scalars, optionals, list and struct shapes, sparse columns, other-columns, control columns and multiplexed tables. |
| `int128` and `int256` | Implemented, Rust-only | Go v0.0.33 has no codec for the two types. `decodeStruct` and `decodeSimpleTypeGeneric` answer "unexpected wire type", and the encoder does the same. Thus the shared corpus cannot contain these types. The C++ bindings give access to no 128-bit or 256-bit type. Only Rust tests examine the byte order until a cluster fixture or a newer Go SDK decides it. |
| `uint128` and `uint256` | Missing | C++ `EWireType` has the two types. A `uuid` column goes on the wire as `uint128`, thus this crate cannot write a Skiff schema for a `uuid` column. Go has no such type, thus no Go gate will show this. This is Phase 1 of [the full-support plan](./skiff-full-support-plan.md). |
| Typed rows and schema inference | Planned | Go → Rust and Rust → Go byte vectors. This item also blocks the format decision. [format-comparison.md](format-comparison.md) can compare typed YSON only with dynamic Skiff. A measurement of typed YSON against typed Skiff is not possible until this item is released. |
| `Format`, `InferFormat`, `MustInferFormat` | Format model only. Inference is planned. | A test compares the YSON output structurally. |
| Dynamic decoder, indexes and key switch | Implemented | One-byte reads, Go vector, extraction tests for the row index, the range index and the key switch |
| Typed `Scan` and typed `Write` | Planned | Interoperability with the descriptor and with the Go decoder |
| `SkiffJobReader` | Implemented for dynamic rows | Shared Go control corpus, system-field prefix and reduce-control tests |
| `SkiffJobWriter` | Implemented for dynamic rows | One single-table Skiff stream for each descriptor. The writer does not accept input-only system fields. End-to-end test with the compiled `skiff_cat` worker. |
| Shared format selection of the worker and the client | Implemented | The non-exhaustive `DataFormat` enum controls worker I/O, operation specifications and direct table I/O. YSON and Skiff stay explicit row representations. |
| Skiff operation formats for map, MapReduce, reduce and vanilla operations | Implemented | Tests of the rendered specification for map, mapper, reducer and vanilla task. A format can have an incorrect number of table schemas for the tables of the operation. Then the client does not accept the format and does not send the specification. Binary YSON stays the default. |
| Skiff table client I/O | Implemented. The single-table map path is cluster-verified. A run on the local cluster had nine columns and 412 554 rows. | Mock-proxy tests of request shape and truncation. `skiff_launch` on a managed multi-node cluster, and `format_compare` on the local Docker cluster with arm64 emulation (refer to [Cluster runs](#cluster-runs)). Each of the two runs has one input table and one output descriptor. The multi-table shapes of required test 5 and a run of Go against the cluster are necessary and are not done. |

This document does not say that a typed row codec or an inference API is
compatible until its gate is green. The dynamic APIs stay pre-release until
the cluster gate and the bidirectional Go gate are green (refer to
[Required tests](#required-tests)).

### Cluster runs

`skiff_launch` ran on a managed multi-node cluster on 2026-08-09. It wrote a
Skiff stream, ran a map on the stream and read the output. It compared the two
rows element by element, and the rows had `string32` values that are not
UTF-8. The run is an end-to-end check of the dynamic Skiff map path. Before
this run, only a mock proxy and a local worker gave a check of this path.

A map with one table and one output writes no indexes, no key switches and no
other descriptors. Go ran only against checked-in vectors. Thus the statement
is "the dynamic Skiff map path is cluster-verified", not "Skiff is
cluster-verified".

The `project` task of `format_compare` ran on 2026-08-13/14 on the single-node
local Docker cluster. The cluster ran x86-64 images with arm64 emulation. The
task was a Skiff map of 412 554 rows (48 MiB) in one job, with these
properties:

- Nine mixed-type columns
- A `Variant8` optional column
- `string32` columns that are intentionally not UTF-8
- A hand-written positional schema.

The harness compared the decoded output row for row with a typed-serde YSON
leg, a `YsonValue` leg and a YQL query. It compared them at the start of each
of three nine-round runs, before it read a clock. The four outputs agreed each
time. That check was accurate and order-sensitive, and it is the evidence for
the matrix row. At this time, the harness compares sorted
canonical binary-YSON encodings as a multiset. Thus a new run shows presence,
absence and multiplicity, but not order.

The run also showed that the job I/O of YQL is Skiff (the operation
specification gives this). The YQL schema is different from the hand-written
schema in two items only. It has `$row_index` as `variant8<nothing;int64>`,
and it has the derived boolean as optional. The run showed two costs in this
crate:

- The decoder calls `Box::new()` for the payload of an absent variant on each
  row.
- The reader makes approximately 14 `read_exact` calls for each row through
  `BufReader`, where the YSON path parses in place.

The run adds nothing to required test 5.

## Job-control indexes

`SkiffRow::row_index` and `range_index` are the `TMaybe` values of the C++
reader, and this crate gives them as `Option`. The C++ reader is
`TSkiffTableReader` in `yt/cpp/mapreduce/io/skiff_table_reader.cpp` at
ytsaurus/ytsaurus@b335ac7. These rules apply:

- `row_index` is `None` until the stream sends a `$row_index` value. After
  that value, each `nothing` is the last value plus one.
- `range_index` is `Some(0)` until the stream gives a range. C++ does the
  same: `GetRangeIndex()` returns `RangeIndex_.GetOrElse(0)`.
- If the Skiff schema of a table has no such column, this reader gives `None`
  for that table.

There are two differences between this reader and C++:

- Where this reader gives `None`, the C++ getters return 0. `GetRowIndex()` is
  `RowIndex_.GetOrElse(0ULL)`, for an absent column and for a column for which
  the stream sent no value before that row.
- This reader keeps the indexes for each input table, as Go does. C++ keeps
  one pair for the full stream. Thus, in C++, a `nothing` after a table switch
  continues the count of the previous table. In this reader, the `nothing`
  continues the count of the table of the row.

There are two more differences between Go v0.0.33 and this reader
(`Decoder.Next` in `skiff/decoder.go`):

- Go starts `$row_index` at 0, thus a `nothing` at the start gives 1.
- For a table with no system columns, Go counts the rows and gives the count
  as the row index.

This reader gives `None` in the two cases. The two Go numbers are not the
index of the row in its table.

## Required tests

1. C++ corpus. In CI, `cargo test -p ytsaurus-skiff --test cpp_interop` makes
   sure that this crate agrees with the checked-in C++ bytes in the two
   directions. A person makes the bytes again manually when the pin in
   `requirements.txt` changes (refer to the
   [README](../tests/skiff-cpp-interop/README.md)). This gate is the
   normative gate for the items that it covers. Where this gate and the Go
   corpus do not agree, this gate is correct.
2. Go corpus. `(cd tests/skiff-go-interop && go test ./...)` compiles the
   pinned SDK and makes sure that its reference vectors are correct. The
   vectors are the small framing vector of `Variant16`, `uint64` and
   `string32`, and the shared scalar, optional-field and job-control corpora.
   The framing vector agrees with the example that
   [@AzazKamaz](https://gist.github.com/AzazKamaz/711234fde6c17cfe04c83702bced19d9)
   shared. The scalar corpus also uses a schema-registry reference in the two
   decoders.
3. Rust unit, property and fuzz tests. These tests cover boundaries, malformed
   lengths, malformed tags and truncation at each byte. They cover each wire
   type that the crate implements. They also have a deterministic fuzz smoke
   test of 10,000 streams. The streams contain nested variants and blobs, and
   the test uses the two limits. An input must not cause a panic or an
   allocation of more than the configured row limit. `max_blob_bytes` is the limit of one payload, and
   `max_row_bytes` is the limit of the decoded row. The two limits are
   necessary because a repeated variant uses much more memory than bytes on
   the wire. The first limit alone does not give the second limit.
4. Bidirectional differential tests. Go and Rust independently encode and
   decode the checked-in scalar corpus. The corpus must also get the optional,
   complex and registry forms of Go. The tests must compare bytes when the
   format is canonical, and decoded values when it is not.
5. Cluster fixtures. The fixtures must be raw Skiff streams from jobs on a
   cluster. The streams must contain table indexes, row indexes, range
   indexes, key switches and more than one output descriptor. This gate is
   open: `skiff_launch` (2 rows, 2 columns) and `format_compare` (412 554
   rows, nine columns) each have one input table and one output descriptor.
   `format_compare` has only one output, so that a defect in this open area
   cannot show as a slow run. The next step is a Skiff shape with two inputs
   and two outputs, as `cat --tables 2` is for YSON. That shape does not use
   Go on the cluster.
6. Regression. The binary-YSON unit tests, offline end-to-end tests and
   cluster end-to-end tests stay green. Skiff must not change their byte-exact
   behavior.

## Attribution

[@AzazKamaz](https://gist.github.com/AzazKamaz/711234fde6c17cfe04c83702bced19d9)
gave the initial source-job framing example. Its `u16` table selector and its
little-endian fixed and length-prefixed fields are a useful practical vector.
A complete implementation must also have and validate the protocol schema,
the format attributes and the job system fields.
