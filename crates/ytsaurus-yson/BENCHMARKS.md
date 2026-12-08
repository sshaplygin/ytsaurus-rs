# ytsaurus-yson performance baseline

The measurements of this baseline are from the time immediately after two
steps. The project vendored
[ss123she/yson-rs](https://github.com/ss123she/yson-rs) @ `ba2044c` and applied
the fork changes that [CHANGELOG.md](CHANGELOG.md) lists. The baseline has two
purposes: to show subsequent regressions, and to be an input to the
[Skiff decision](../../docs/benchmarking.md).

## How to reproduce

```sh
cargo bench -p ytsaurus-yson
```

The harness is [`benches/yson_benchmark.rs`](benches/yson_benchmark.rs) (it uses
criterion and comes from upstream). The payload is 10 000 records of a small
struct (`u64`, `&str`, `Vec<&str>`, `HashMap<&str, f64>`). The payload is
approximately 1.2 MB as binary YSON / 1.5 MB as text YSON, and the benchmark
deserializes it into borrowed types.

## Results

The date of the measurement is 2026-08-04. The machine is an Apple M1 Max
(10 cores, macOS 26.2) with rustc 1.94.0. `[profile.bench]` is `opt-level 3`,
`lto = "fat"`, `codegen-units = 1`.

| Format | Operation | Throughput (median) | Time (median) |
| :--- | :--- | ---: | ---: |
| Binary | Serialize | 1.51 GiB/s | 770 µs |
| Binary | Deserialize | 263 MiB/s | 4.53 ms |
| Text | Serialize | 249 MiB/s | 3.44 ms |
| Text | Deserialize | 146 MiB/s | 5.85 ms |

The low/high bounds of Criterion were in ±1 % of the median for all cases but
one. For the case that serializes text, the bounds were in ±3 %.

### Comparison with the upstream README

Upstream reports numbers from an Intel Core i5-11400. The machines are
different, thus it is not correct to compare the columns directly. The shape
is the same, which is a sign that the copy of the code into this repository
did not change the results.

| Case | Upstream (i5-11400) | Here (M1 Max) |
| :--- | ---: | ---: |
| Binary serialize | 1.71 GiB/s | 1.51 GiB/s |
| Binary deserialize | 255 MiB/s | 263 MiB/s |
| Text serialize | 339 MiB/s | 249 MiB/s |
| Text deserialize | 129 MiB/s | 146 MiB/s |

## What these numbers bound

Before user logic runs, a Rust job can read its input at a maximum of
~263 MiB/s for binary YSON. Two conditions apply:

1. The benchmark deserializes into borrowed types (`&str`), which is the best
   case. Owned `String`s will be slower.
2. The benchmark measures a full slice at one time. The streaming reader in
   `ytsaurus-job` parses again at record boundaries and copies across chunk
   edges. Thus the end-to-end throughput of a job will be lower.
   [docs/benchmarking.md](../../docs/benchmarking.md) measures the job path.

A YTsaurus job usually gets a fraction of a core. Thus ~263 MiB/s of parsing
is probably not the bottleneck of I/O-bound work. But it is much less than the
speed that Skiff can have. Skiff is a fixed-layout format with no tag for each
field. This table does not decide the format. Measurements on an actual
workload decide the format.
