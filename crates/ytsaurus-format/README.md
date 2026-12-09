# ytsaurus-format

`DataFormat` is the one public selection of the format that `ytsaurus-client`
and `ytsaurus-job` use together:

```rust
use ytsaurus_format::DataFormat;

let format = DataFormat::binary_yson();
```

At this time, `DataFormat` holds binary YSON, text YSON and validated Skiff
declarations. The enum is non-exhaustive. It is the only item that gets a
variant when this workspace adds a YTsaurus format.
