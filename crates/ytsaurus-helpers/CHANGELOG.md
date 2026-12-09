# Changelog

## 0.4.0 - 2026-12-07

This crate has no changes of its own.

## 0.3.1 - 2026-08-16

This crate has no changes of its own. Its version is the version of the
workspace.

## 0.3.0 - 2026-08-16

This crate has no changes of its own. Its version is the version of the
workspace.

## 0.2.6

There was no release of this version: no one made its tag. The 0.2.6 changes of
the workspace went to crates.io in 0.3.0. This crate had no changes of its own.

## 0.2.5 - 2026-08-10

This is the first release. The version is the version of the workspace. The
crate is on crates.io because it is a dependency of the optional `derive`
feature of `ytsaurus-client`.

- `#[derive(TableRow)]` is new. It gives the table schema of a struct: one
  column for each field, in the sequence of the declaration. The Rust type sets
  the column type, and only `Option<T>` makes a column optional.
- The types that it uses (`TableSchema`, `Column`, `ColumnType`) are in
  [`ytsaurus-client`](../ytsaurus-client/), which re-exports the derive with its
  `derive` feature.
- For five items, the derive gives a compile error, not error 314 from a
  `create` command. Three are key columns that are not a prefix, `unique_keys`
  with no key, and one column name for two columns. Two are `Option<Option<T>>`
  and a Rust type that does not give one column type.
- The derive does not make an `any`, `null` or `void` column a `required`
  column.
