# ytsaurus-job

[![crates.io](https://img.shields.io/crates/v/ytsaurus-job.svg)](https://crates.io/crates/ytsaurus-job)
[![docs.rs](https://img.shields.io/docsrs/ytsaurus-job)](https://docs.rs/ytsaurus-job)
[![CI](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/ci.yml)
[![licence](https://img.shields.io/badge/licence-Apache--2.0-blue.svg)](LICENSE)

`ytsaurus-job` is a runtime for [YTsaurus](https://ytsaurus.tech) MapReduce
jobs in Rust.

A job is an executable. Rows come on fd 0 as binary
[YSON](https://ytsaurus.tech/docs/en/user-guide/storage/yson), output tables
go to fds 1, 4, 7…, and the exit code decides if the job passed. This crate
changes that protocol into a loop through the rows.

`WorkerReader` and `WorkerWriter` use the shared `DataFormat` enum. The
formats are binary YSON, text YSON, and experimental dynamic Skiff that a
schema controls. Rows stay explicit (`WorkerRow::YsonRaw` or
`WorkerRow::Skiff`). Thus pass-through is byte-exact, and the runtime examines
Skiff rows against the schema. `JobReader` and `JobWriter`, and
`SkiffJobReader` and `SkiffJobWriter`, are the forms for one format. Typed
Skiff rows are not in the public job API at this time (refer to the
[compatibility contract](../../docs/skiff-compatibility.md)).

Start with the guide, [docs/writing-a-job.md](../../docs/writing-a-job.md).

```rust
use ytsaurus_job::{Event, JobReader, JobWriter};

fn main() -> Result<(), ytsaurus_job::JobError> {
    let mut reader = JobReader::from_stdin();
    let mut writer = JobWriter::descriptors(1)?;

    while let Some(event) = reader.next_event()? {
        let Event::Row(row) = event else { continue };
        writer.write_raw(0, row.raw())?;
    }

    writer.finish()
}
```

## What it handles

- Streaming input. The reader holds one buffer (1 MiB by default) for all
  quantities of data. A test streams 2 GB and the peak RSS does not increase
  (measured: 46.6 MiB before and after on Linux CI, 1.9 → 2.0 MiB on macOS).
- Control records. The reader applies `table_index`, `row_index` and
  `range_index` and reports them on each row. `key_switch` becomes
  `Event::KeySwitch`. Through `groups()`, it becomes one iterator for each
  key, for reduce.
- Byte-exact pass-through. `Row::raw()` returns the initial bytes, so the
  output of an identity job is the same as its input, byte for byte. A job
  that decodes the rows and encodes them again does not give that result: YSON
  maps come back with sorted keys.
- Multi-table output. The writer uses one descriptor for each table, or one
  stream with `<table_index=N>#` switch records.
- Useful failures. Truncated input, corrupt records and write errors are all
  fatal. Each one gives its cause on stderr, where the operation UI shows it.
- Custom statistics. `JobStatistics` sends them on the descriptor that
  YTsaurus reserves, and the operation aggregates them for all jobs:

  ```rust
  let mut stats = JobStatistics::new();
  stats.add("rows/rejected", 1)?;
  stats.finish()?;
  ```

  No other signal tells you that a mapper dropped rows: the operation
  completes with no error and the output table is only shorter.
- Job detection. The cluster sets `YT_JOB_ID`. Thus `is_inside_job()` and
  `run_if_inside_job()` let one binary be the launcher and also the job:

  ```rust
  fn main() {
      ytsaurus_job::run_if_inside_job(mapper);   // never returns inside a job
      launch();                                  // only your machine gets here
  }
  ```

  When that launcher is a static Linux x86-64 binary, `upload_current_exe` of
  `ytsaurus-client` uploads it. For a launcher that `cargo run` starts, a
  static worker from a different build is necessary.

## Design notes

Rows borrow the read buffer. `Row::parse::<T>()` can decode into types that
contain `&'a str` and `&'a [u8]`, and the only cost is validation. The borrow
cannot live longer than the row. Code that accumulates data from many rows
must copy the data that it keeps, and the compiler shows the location.

**CAUTION:** Call `finish()` in each job. The writer keeps output in a buffer, and
rows that the writer does not flush are not in the table. `Drop` tries one
last flush and writes a message to stderr, but it cannot make the job fail.
Return `writer.finish()` from the function that you give to `run()`, so that a
flush error makes the job fail.

The writer does not close output descriptors. Table 0 is fd 1, and
`std::io::stdout()` also refers to fd 1. If fd 1 is closed, subsequent
`println!` calls write to a closed descriptor or to a descriptor that the
system uses again. The exit of the process closes the descriptors.

The reader discards unknown control records and does not give them to the job. A
control record is an entity with attributes, and YTsaurus can add attributes
that this version does not know. A control record that goes to the job as a
row corrupts the output table, and no error shows.

A corrupt length prefix cannot use all the memory. The read buffer becomes
larger when necessary, but it stops at `max_record_bytes` (256 MiB by
default). Then the reader returns `RecordTooLarge`. It does not try to read
a length that is not plausible until the process aborts.

## Testing a job without a cluster

A job is a program that reads a pipe:

```sh
./my_job < input.bin > table0.bin 4> table1.bin
```

[`crates/ytsaurus-job/tests/cat_e2e.rs`](../../crates/ytsaurus-job/tests/cat_e2e.rs)
applies that pattern to an actual binary. The cluster test is in
[`tests/cluster-e2e/README.md`](../../tests/cluster-e2e/README.md).

## Benchmarks

```sh
cargo bench -p ytsaurus-job
```

The benchmark measures the job path (streaming, framing and decoding). The
microbenchmark in `ytsaurus-yson` measures a full slice. Refer to
[docs/benchmarking.md](../../docs/benchmarking.md).

## License

Apache-2.0. Refer to [LICENSE](../../LICENSE) and [NOTICE](../../NOTICE).
