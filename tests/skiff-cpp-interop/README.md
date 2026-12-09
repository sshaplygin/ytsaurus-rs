# C++ Skiff reference vectors

The C++ code in `library/cpp/skiff` is the reference implementation of Skiff.
A YTsaurus cluster links this code, the job proxy writes with it, and it reads
the output of a job. The Go SDK is a second implementation. This directory
contains byte vectors that the C++ code made.
[`crates/ytsaurus-skiff/tests/cpp_interop.rs`](../../crates/ytsaurus-skiff/tests/cpp_interop.rs)
makes sure that the crate agrees with these vectors in the two directions.

## How the C++ code is reached, without building it

The `ytsaurus-yson` package on PyPI contains `yt_yson_bindings`.
`yt_yson_bindings` is a compiled extension that has `library/cpp/skiff` and
`yt/yt/python/yson/skiff` as its source. `dump_skiff` runs
`TUncheckedSkiffWriter`. `load_skiff` runs `TCheckedSkiffParser` behind the
same `TSkiffSchema` matcher (`yt/yt/library/skiff_ext/schema_match.cpp`) that
a cluster uses. No part of the format has a second implementation in Python.
No step in this directory builds Arcadia, because the package is a wheel.

Run this command from this directory:

```sh
uv run --no-project --with-requirements requirements.txt python cpp_reference.py
```

`uv` resolves the pinned wheels into a temporary environment for that one
command. `uv` makes no `.venv` directory, and it installs nothing into the
interpreter that is first on `PATH`. `--no-project` is necessary because the
root `pyproject.toml` configures `ruff` and declares no Python package.
Without `--no-project`, `uv` looks for a package and stops.

The command writes each `*.hex` file again. The command stops with an error
if the C++ writer and the C++ parser do not agree about a vector.

CI does not make the vectors again, because CI does not install the bindings.
CI runs `cargo test --workspace --all-targets`, and that command includes the
Rust tests. Thus each pull request makes sure that the crate agrees with these
bytes in the two directions.

When the pin in `requirements.txt` changes, run the script again. Then commit
the files that the script changed.

## Two doors, because neither reaches everything

The bindings give access to the C++ code through two layers, and each layer
gives a different control. The one script makes the two families of vectors.

The record vectors (`scalars`, `optional`, `sparse`, `other_columns`,
`system_columns`, `multi_table`) use `SkiffRecord`. You give `SkiffRecord` a
Skiff schema, thus the wire shape is accurately the schema that you wrote. But
`SkiffRecord` accepts only these field types: `int64`, `uint64`, `boolean`,
`double`, `string32` and `yson32`. For a different type, `record.cpp:163`
calls `YT_ABORT()`, and the process stops. That call is an intended assertion
in the binding. It is not a crash in the format code.

The structured vectors (`composite`) use the typed-dataclass layer. This layer
makes the Skiff schema from Python annotations, and it gives no control of the
leaf types. The inference changes each integer type to `int64`. A Skiff schema
that you write and pass together with the dataclass does not override the
inference. But only this layer writes `repeated_variant8` and a nested
`tuple`. The mapping of the `list` and `struct` types of YT gives these
shapes.

The record layer cannot make `repeated_variant8` or a nested `tuple`. The
codec of the Go SDK has no repeated-variant path for encoding or for decoding.

## Coverage

The Rust tests compare these items byte for byte:

- `int64`, `uint64`, `boolean`, `double`, `string32`, `yson32`
- `variant8` optionals, the two tags
- `tuple` rows and nested `tuple`
- `repeated_variant8` (list items, tag 0 for each item, the `0xFF` terminator)
- `repeated_variant16` below `$sparse_columns`, the `0xFFFF` terminator
- `$other_columns` with binary YSON that the C++ code wrote
- The `$row_index`, `$range_index` and `$key_switch` control columns
- An input stream that multiplexes two tables
- A `$name` reference that `skiff_schema_registry` resolves.

The bindings give no access to these items, and a cluster is necessary for
them:

- `int8`, `int16`, `int32`, `uint8`, `uint16`, `uint32`. The C++ converters
  implement these types (`converter_python_to_skiff.cpp`). But the schema
  inference of the typed layer always changes them to `int64` or `uint64`, and
  the record layer does not accept them.
- `int128`, `uint128`, `int256`, `uint256`. `yt/yt/python/` does not contain
  these types, and the two layers give no access to them. A build of the
  bindings from source does not help, because the limit is in the C++ code of
  the bindings.
- `$remaining_row_bytes` and the `0xFFFF` end-of-stream tag. These items are
  in `yt/yt/library/formats/skiff_writer.cpp`, not in the serialization
  library.
- `decimal`, `uuid`, the time-zone types, `dict` and `variant`. For these
  types, the table schema of a table on a cluster is necessary.

[`docs/skiff-compatibility.md`](../../docs/skiff-compatibility.md) records
these items. Its gate for cluster fixtures applies to them.

## Pinning

`requirements.txt` pins the two packages. As with the version of the Go
module, the pin is part of the contract. A change of the pin is an intended
change to this directory, the Rust tests and the compatibility document.
