# Changelog

All notable changes to `ytsaurus-api` are recorded here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this crate follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This crate is **pre-release**: the interface both transports implement has not
settled, the version is 0.x, and the API may change in a patch release.

## 0.4.0 - 2026-12-07

### Breaking changes

- `Transport` is `#[non_exhaustive]`: a `match` on what `TableClient::transport`
  or `Error::Unsupported` reports needs a `_` arm.
- `TableClient` requires `Send + Sync` and `TableTransaction` requires
  `Send`, so the box either constructor returns can be shared across threads;
  an implementation that is not `Send` no longer compiles.
- `insert_rows`, `delete_rows` and `start_transaction` take `&InsertOptions`,
  `&DeleteOptions` and `&StartTransactionOptions`. Added `Atomicity`, which
  `ytsaurus-rpc` re-exports: `atomicity` makes an `atomicity=none` table
  writable, and `update` chooses what an omitted column becomes.
- `LookupOptions` and `SelectOptions` are `#[non_exhaustive]`: build them
  from `Default` and the `with_*` setters. `SelectOptions::limit` is now
  `output_row_limit`. Past it the query fails with code 1710; it does not
  truncate.
- Added `Error::codes` and `Error::has_code`, which search the whole nested
  error, and a constructor for every variant. Each variant is
  `#[non_exhaustive]`; `Conversion` is a struct variant with `operation`,
  `message` and `source`.
- `Error::cluster` and `Error::cluster_from` take the codes as `impl
  IntoIterator<Item = i32>`, where they took `Option<i32>`; `None` and
  `Some(code)` still compile. `Error::Conversion` displays as `{operation}:
  {message}`. Added `BoxError`, the type of every `source`.
- `Value` is `#[non_exhaustive]`, so a later variant is not a breaking change:
  a `match` on it outside this crate needs a `_` arm.
- Added `Error::Local`, a refusal in the caller's process that will repeat,
  and `Error::local_from`. `Error` is now `#[non_exhaustive]`: a `match` on
  it needs a `_` arm.

### Other changes

- Added `SelectOptions::fail_on_incomplete_result`, sent only when set:
  `Some(false)` silently cuts output and input at their limits instead of
  failing with 1710 or 1709. Added `codes::QUERY_INPUT_ROW_COUNT_LIMIT_EXCEEDED`
  (1709) and `QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED` (1710).
- Added `Value::from_yson`, `from_yson_value`, `to_yson` and `to_yson_value`:
  one YSON mapping for both transports. `ytsaurus-api` now depends on
  `ytsaurus-yson`.
- A `Value::Any` with top-level attributes or a repeated map key is refused
  with `Error::Conversion`. On read, top-level attributes are dropped and a
  repeated key keeps its last value.
- Only `<...>` holds attributes: a map key `@x` or `$value` in a `Value::Any` is
  a key. A value may nest 256 levels deep, as upstream allows.

## 0.3.1 - 2026-08-16

No changes to this crate beyond the version, which tracks the workspace.

## 0.3.0 - 2026-08-16

First release, as pre-release: the transport-independent YTsaurus client
interface. Published so that `ytsaurus-rpc` and `ytsaurus-client`'s
`create_client` / `create_rpc_client`, which return its `TableClient`, could be.

- Added `TableClient`, the interface the HTTP and RPC clients both implement,
  mirroring `yt/yt/client/api` in the C++ client.
- Added the row model the two transports share: values, rows and the
  unversioned row representation.
- Added the error type the interface returns, including `Unsupported`: a
  capability the API has and a transport does not, such as tablet transactions
  over HTTP.
