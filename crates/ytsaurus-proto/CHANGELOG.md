# Changelog

This file records each important change to `ytsaurus-proto`.

From 0.4.0, the subsections of a release section are `### Breaking changes`
and `### Other changes` ([AGENTS.md](../../AGENTS.md#writing), rule 8). The
sections before 0.4.0 have no subsections. This crate obeys
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This crate is **pre-release**, and its contents are generated code. The changes
here are which upstream `.proto` files the generator compiles, and which
submodule commit the files come from.

## Unreleased

### Other changes

- Each module in `src/lib.rs` has rustdoc that gives its protobuf package.

## 0.4.0 - 2026-12-07

This crate has no changes of its own.

## 0.3.1 - 2026-08-16

This crate has no changes of its own. Its version is the version of the
workspace.

## 0.3.0 - 2026-08-16

This is the first release. It has bindings that `prost` made for the API of the
YTsaurus RPC proxy. It also has bindings for all the files that this API
imports, directly or through other files. These are twenty `.proto` files, from
`guid.proto` and `error.proto` to `api_service.proto`, at the submodule commit
`c91fcbe2`.

- The generated modules in `nyt` are new. They are nested as the protobuf
  packages are (`prost` writes references between packages as `super::` paths).
  They have the aliases `api`, `bus`, `misc`, `rpc` and `ytree`.
- The generated Rust is in the repository, and there is no build script. Thus,
  the crate builds from the registry without the submodule and without `protoc`,
  and its only dependency is `prost`. `cargo xtask generate-protos` makes the
  code again, and CI gives an error if there is a diff.
