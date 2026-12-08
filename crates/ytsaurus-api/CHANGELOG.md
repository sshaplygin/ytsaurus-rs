# Changelog

All notable changes to `ytsaurus-api` are recorded here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this crate follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This crate is **pre-release**: the interface both transports implement has not
settled, the version is 0.x, and the API may change in a patch release.

## Unreleased

### Other changes

- `Error::with_source` is new. It sets the source of an error and does not
  change the message. Use it with a constructor that gets a message, when the
  text of the source starts with the operation name.

## 0.4.0 - 2026-12-07

### Breaking changes

- `Transport` is `#[non_exhaustive]`. `TableClient::transport` and
  `Error::Unsupported` give a `Transport`, and a `match` on it must have a `_`
  arm.
- `TableClient` must be `Send + Sync`, and `TableTransaction` must be `Send`.
  Thus, threads can share the box that `ytsaurus_client::create_client` or
  `create_rpc_client` returns. An implementation that is not `Send` does not
  compile.
- `insert_rows`, `delete_rows` and `start_transaction` have one more parameter:
  `&InsertOptions`, `&DeleteOptions` and `&StartTransactionOptions`. `atomicity`
  lets you write an `atomicity=none` table, and `update` sets the result for a
  column that is not in the row. `Atomicity` is new.
- `LookupOptions` and `SelectOptions` are `#[non_exhaustive]`. You make them
  with `Default` and the `with_*` setters. `SelectOptions::limit` has the new
  name `output_row_limit`. If the output has more rows than this limit, the
  query gives error 1710, not only the rows up to the limit.
- `Error::codes` and `Error::has_code` are new, and they examine all levels of
  the nested error. Each variant of `Error` has a constructor and is
  `#[non_exhaustive]`. `Conversion` is a struct variant with the fields
  `operation`, `message` and `source`.
- `Error::cluster` and `Error::cluster_from` get the codes as
  `impl IntoIterator<Item = i32>`, not as `Option<i32>`. The arguments `None`
  and `Some(code)` compile as before. The `Display` text of `Error::Conversion`
  is `{operation}: {message}`. The new `BoxError` is the type of each `source`.
- `Value` is `#[non_exhaustive]`, thus a new variant in a subsequent release is
  not a breaking change. A `match` on `Value` in a different crate must have a
  `_` arm.
- `Error::Local` and `Error::local_from` are new. `Error::Local` is an error in
  the process of the caller that occurs again if the caller tries again. `Error`
  is also `#[non_exhaustive]`, with the same result for a `match` as for
  `Transport`.

### Other changes

- `SelectOptions::fail_on_incomplete_result` is new. A transport sends it only
  if you set it. If it is `Some(false)`, the output and the input stop at their
  limits, with no error `codes::QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED` (1710) or
  `QUERY_INPUT_ROW_COUNT_LIMIT_EXCEEDED` (1709). These two constants are new.
- `Value::from_yson`, `from_yson_value`, `to_yson` and `to_yson_value` are new.
  They give one YSON mapping for the two transports. `ytsaurus-api` has a new
  dependency on `ytsaurus-yson`.
- `Value::to_yson_value` and `to_yson` give `Error::Conversion` for a
  `Value::Any` with top-level attributes or with a map key that occurs more than
  one time. When the mapping reads a value, it removes top-level attributes, and
  a key that occurs more than one time keeps its last value.
- In a `Value::Any`, the mapping reads a map key `@x` or `$value` as a key and
  accepts a maximum of 256 levels, as
  [`ytsaurus-yson`](../ytsaurus-yson/CHANGELOG.md) does.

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
