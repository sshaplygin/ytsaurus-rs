# Changelog

This file records each important change to `ytsaurus-api`.

From 0.4.0, the subsections of a release section are `### Breaking changes`
and `### Other changes` ([AGENTS.md](../../AGENTS.md#writing), rule 8). The
sections before 0.4.0 have no subsections. This crate obeys
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This crate is **pre-release**. The interface that the two transports implement
is not stable, the version is 0.x, and the API can change in a patch release.

## Unreleased

### Other changes

- `Error::with_source` is new. It sets the source of an error and does not
  change the message. It is for use with a constructor that gets a message,
  when the text of the source starts with the operation name.
- Each public item has rustdoc, and each public function that returns
  `Result` has an `# Errors` section. The crate has `#![warn(missing_docs)]`.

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

This crate has no changes of its own. Its version is the version of the
workspace.

## 0.3.0 - 2026-08-16

This is the first release, and it is a pre-release. The crate is the
transport-independent interface of a YTsaurus client. It is on crates.io because
`ytsaurus-rpc` and `ytsaurus-client` cannot be there without it: `create_client`
and `create_rpc_client` of `ytsaurus-client` return its `TableClient`.

- `TableClient` is new. It is the interface that the HTTP client and the RPC
  client implement. Its model is `yt/yt/client/api` in the C++ client.
- The row model that the two transports share is new: values, rows and the
  representation of an unversioned row.
- The error type that the interface returns is new. It has `Unsupported`, for
  something that the API can do and a transport cannot do. An example is tablet
  transactions through HTTP.
