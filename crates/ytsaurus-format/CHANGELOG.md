# Changelog

This file records each important change to `ytsaurus-format`.

From 0.4.0, the subsections of a release section are `### Breaking changes`
and `### Other changes` ([AGENTS.md](../../AGENTS.md#writing), rule 8). The
sections before 0.4.0 have no subsections. This crate obeys
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

This crate is **pre-release**. It gets this status from
[`ytsaurus-skiff`](../ytsaurus-skiff/), which it re-exports.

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

This is the first release, published with `ytsaurus-skiff`. The version is the
version of the workspace.

`DataFormat` is the one selection of the data format (binary YSON, text YSON or
Skiff). `ytsaurus-client` uses it for operation specifications and table I/O,
and `ytsaurus-job` uses it for worker I/O. Thus, the launcher and the worker
cannot use different formats. Binary YSON stays the default in all places.
