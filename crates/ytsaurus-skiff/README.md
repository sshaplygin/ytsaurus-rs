# ytsaurus-skiff

The YTsaurus [Skiff](https://ytsaurus.tech/docs/en/user-guide/storage/skiff)
implementation for this workspace. The implementation is not complete.

The implemented part has a validated model of the schema and the format, and
a bounded dynamic wire codec. It also has dynamic job I/O and raw client table
I/O.

Typed rows and schema inference are not implemented, and this is a decision.
They stay in that condition until they have compatibility tests with Go SDK
v0.0.33 and with an actual cluster. The contract is the [compatibility
contract](../../docs/skiff-compatibility.md) of the workspace.

This crate is on crates.io from 0.2.5, but it is **pre-release**. Not all ship
gates in the [compatibility
contract](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/skiff-compatibility.md)
are green, and the API can change in a patch release. The crate is in the
registry because `ytsaurus-job` and `ytsaurus-client` have it as a dependency.
Without this crate in the registry, it is not possible to publish them.

## Acknowledgement

[@AzazKamaz](https://gist.github.com/AzazKamaz/711234fde6c17cfe04c83702bced19d9)
gave the initial reference for the framing at the job level. The test vectors
use that reference. The YTsaurus protocol and the Go SDK are the authority for
compatibility.
