# Interop fixtures

These files are an accurate copy of the `data/` directory of
[ss123she/yson-interop-tests](https://github.com/ss123she/yson-interop-tests)
at revision `175fc418d38a60d3b5c45ad71b5244424e43ef2e`.

The Go YSON implementation (`go.ytsaurus.tech/yt/go/yson`) made the
`go_to_rust_*` files. Thus these files are an independent reference for the
YSON that YTsaurus writes. The files contain these values:

- The minimum and the maximum of int64
- The maximum of uint64
- `%nan` and `%inf`
- Escape sequences
- Byte strings that are not UTF-8
- An entity
- Nested lists
- An empty map
- Attributes on a string and attributes on a list.

[`../interop_tests.rs`](../interop_tests.rs) uses these files.
