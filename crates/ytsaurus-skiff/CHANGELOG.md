# Changelog

This file records each important change to `ytsaurus-skiff`.

From 0.4.0, the subsections of a release section are `### Breaking changes`
and `### Other changes` ([AGENTS.md](../../AGENTS.md#writing), rule 8). The
0.3.1 section has the subsection `### Fixed`, which is a name from
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). This crate obeys
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This crate is **pre-release**. It is on crates.io because it is a dependency of
`ytsaurus-job` and `ytsaurus-client`. Not all the ship gates in
[docs/skiff-compatibility.md](../../docs/skiff-compatibility.md) are green, and
the API can change in a patch release.

## Unreleased

### Other changes

- Each public function that returns `Result` has an `# Errors` section.

## 0.4.0 - 2026-12-07

### Breaking changes

- `SchemaError`, `CodecError` and their struct variants are `#[non_exhaustive]`.
  A `match` on one of the two must have a `_` arm, and a pattern on a struct
  variant must have `..`. Only this crate can make a struct variant.
- `WireType` and `Value` are `#[non_exhaustive]`, and a `match` on one of the
  two must have a `_` arm.

## 0.3.1 - 2026-08-16

### Fixed

- `tests/wire.rs` is not in the package. It uses `include_str!` for vectors from
  `tests/skiff-go-interop/`, not in this crate. Thus, `cargo test` in an
  unpacked 0.3.0 gave an error. As a dependency, the crate was correct.
  `scripts/check_package_includes.py` does this check in CI.

## 0.3.0 - 2026-08-16

The bytes that this crate encodes and decodes did not change, and the public API
did not change.

- The new [`tests/cpp_interop.rs`](tests/cpp_interop.rs) and
  [`tests/skiff-cpp-interop/`](../../tests/skiff-cpp-interop/) compare this
  crate with the C++ `library/cpp/skiff` at the byte level. The coverage and the
  findings are in [docs/skiff-full-support-plan.md](../../docs/skiff-full-support-plan.md).
- `benches/codec_throughput.rs` is new. It is a Criterion benchmark of encoding
  and decoding.

## 0.2.6

There was no release of this version: no one made its tag. The 0.2.6 changes of
the workspace went to crates.io in 0.3.0. This crate had no changes of its own.

## 0.2.5 - 2026-08-10

This is the first release, and it is a pre-release. The cause of the release is
that this crate is a dependency of `ytsaurus-job` and `ytsaurus-client`.

The crate has the Skiff schema model, the wire format and a bounded streaming
codec. These have the dense part and the sparse part, `$other_columns`, and the
control columns. They also have table multiplexing with `Variant8` and
`Variant16`, and a schema registry with `$name` references.
