# Changelog

## Unreleased

### Other changes

- `WorkerRow` implements `Debug`.
- Each public function of the Skiff reader, the Skiff writer, `WorkerReader`
  and `WorkerWriter` that returns `Result` has an `# Errors` section.

## 0.4.0 - 2026-12-07

### Breaking changes

- `Event`, `WorkerReader`, `WorkerEvent`, `WorkerRow`, `WorkerWriter`,
  `JobError` and its struct variants are `#[non_exhaustive]`. A `match` must
  have a `_` arm. Only this crate can make a struct variant, and a pattern on
  one must have `..`.
- `SkiffRow::row_index` and `range_index` are `Option<i64>`. An index is `None`
  if the schema has no column for it. `row_index` stays `None` until the stream
  sends one for the table of the row. Before, the crate counted the rows itself
  for a schema without system columns.
- `Row::parse` reads a newtype struct and an `Option` with the new rules of
  [`ytsaurus-yson`](../ytsaurus-yson/CHANGELOG.md).
- Between records, `\v` (0x0B) is whitespace, as for the lexer of
  [`ytsaurus-yson`](../ytsaurus-yson/CHANGELOG.md). Before, the job got a
  control record after a `\v` as a row.
- `Row::value` and reduce keys read a map key `@x` or `$value` as a key, as in
  `ytsaurus-yson`. The reader gives `<x=1>{"$value"=#}` and
  `<x=1>{"@key_switch"=%true}` to the job as rows. Before, the reader discarded
  this type of row as a control record, or read it as a key switch.

### Other changes

- If the sink does not accept the table switch of a row, and the job writes the
  row again, the switch comes before the row. Before, the row went without the
  switch into the previous table.
- A `YsonFormat` that this version does not know gives `UnsupportedDataFormat`.

## 0.3.1 - 2026-08-16

### Fixed

- `tests/skiff_reader_tests.rs` is not in the package. It uses `include_str!`
  for a control-row vector from `tests/skiff-go-interop/`, not in this crate.
  Thus, `cargo test` in an unpacked 0.3.0 gave an error. As a dependency, the
  crate was correct. `scripts/check_package_includes.py` does this check in CI.

## 0.3.0 - 2026-08-16

The library did not change after 0.2.5. This release has the 0.2.6 changes
below, a throughput benchmark with new code, and end-to-end tests that run the
example workers.

- `tests/cat_e2e.rs` is not in the package. It uses `include_bytes!` for golden
  fixtures that are not in this crate, and it did not build from the tarball. It
  continues to run in the repository.

## 0.2.6 — never released

No one made the tag. The changes in this section were not on crates.io before
0.3.0.

- Eight example workers are new in this package: `cat`, `wordcount`, `hello`,
  `sessionize`, `boom`, `counted`, `shards` and `skiff_cat`. Before, they were a
  different package in the repository. The ninth, `selfrun`, uses
  `ytsaurus-client`, and is not in the package.
- The `example-tls` feature is new. It gives TLS only to the `selfrun` example,
  and it is off by default. It has an effect only in the repository. On
  crates.io, it is `example-tls = []` and does nothing.
- The criterion dev-dependency changed to `0.7`. Version 0.8 has `alloca` in its
  dependencies. The build script of `alloca` uses a C cross-compiler, and the
  musl worker build does not have one.

## 0.2.5 - 2026-08-10

- Two key switches in sequence are correct: the empty reduce group has no rows,
  and the group after it keeps its rows and its key. Before, the empty group
  gave the rows of the next group. At this time, YTsaurus does not send two key
  switches in sequence.
- A write to `JobWriter` after `finish()` gives `JobError::WriteAfterFinish`.
  Before, `JobWriter` accepted the rows, the output did not have them, and the
  exit code of the job was zero. **Breaking**: an exhaustive `match` on
  `JobError` must have `..` or a `_` arm.
- After each `<row_index=N>#`, `Row::row_index` increases by one for each row,
  as the Go, C++ and Python SDKs count. The count includes the rows that
  `Groups` discards when it drains a group. Before, `Row::row_index` did not
  change between control records.
- After a table switch, `range_index` is not that of the previous table.
  `<table_index=…>#` discards the range index of the previous table together
  with its row index.
- `JobStatistics` is new. It writes custom statistics to fd 5 as a YSON list
  fragment, as `write_statistics` of the Python wrapper does, and only when
  `is_inside_job()`. It keeps the values until `finish`, which sends them one
  time. `Drop` tries one last time and writes a message to stderr.
- `JobError::TooManyStatistics` and `JobError::Statistics` are new. The first is
  for name 129 (the limit is 128 different names for each job). The second is
  for a write to fd 5 that gives an error, and it is not `JobError::Write`.
  **Breaking**: an exhaustive `match` on `JobError` must have `..` or a `_` arm.
- `job_cookie` is new. It is the index of the job in its task (`YT_JOB_COOKIE`),
  starts at zero and stays the same when the job starts again. A vanilla job has
  no input, and uses this index to find its share. A vanilla job uses the same
  `run` (refer to `VanillaSpec` of `ytsaurus-client`).
- `is_inside_job`, `run_if_inside_job` and `job_id` are new. With them, one
  binary can be the launcher and the job (with `Client::upload_current_exe`), as
  with `mapreduce.InsideJob` and `JobMain` of Go. The process is in a job if
  `YT_JOB_ID` is not empty. An empty `YT_JOB_ID` is not a job.

## 0.2.0

These changes came from the work on the
[`sessionize`](../../crates/ytsaurus-job/examples/sessionize.rs) pilot and on a
launcher that uses the API. Each change closes the issue with its number.

### Added

- `JobReader::groups_by`, `Group::key` and `GroupKey` ([#2]) give the reduce key
  from the first row of the group (YTsaurus does not send it). The accessors are
  byte-first (`bytes`, `str`, `i64`, `get`). A key column that is not in the row
  gives no value and no error. `groups()` did not change: `Group::key` is empty.
- `JobError::kind` and `JobError::is_row_local` ([#1]) are new. `kind` gives a
  stable identifier (`invalid_yson`, `truncated_record`, …) and allocates
  nothing. `is_row_local` tells if the job can put the row in quarantine or must
  stop.
- `JobWriter::named` and `TableId` ([#4]) are new. A job gives each output table
  a name and writes to it through a handle. `JobWriter::table_name` and
  `named_writers` (for tests) are also new.

### Changed

- `JobWriter::write` and `write_raw` get `impl Into<TableId>`, not `usize`. The
  change is source-compatible: `write(0, &row)` compiles as before.
- `JobError::UnknownTable` has a new `names` field. Thus, the error for a write
  to a table index that is out of range names the output tables of the job.
  **Breaking**: an exhaustive pattern on the variant must have `..`.

### Documentation

- The guide has the output side ([#3]): an output row can borrow from the input
  row, thus `row.raw().to_vec()` is not necessary for a rejects table.
- The guide tells how to report why the job did not accept a row, with `kind()`
  and `is_row_local()`.

[#1]: https://github.com/sshaplygin/ytsaurus-rs/issues/1
[#2]: https://github.com/sshaplygin/ytsaurus-rs/issues/2
[#3]: https://github.com/sshaplygin/ytsaurus-rs/issues/3
[#4]: https://github.com/sshaplygin/ytsaurus-rs/issues/4

## 0.1.0

This is the first release. It has a streaming reader with control records and
reduce groups. It has multi-table output through descriptors or table switches,
and a wrapper that sends a panic to stderr.
