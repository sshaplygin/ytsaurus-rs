# ytsaurus-proto

This crate has the generated protobuf bindings for the YTsaurus RPC proxy.

**This crate is pre-release, published from 0.3.0.** It gives
[`ytsaurus-rpc`](../ytsaurus-rpc) its types. The compatibility contract for
the two crates is [docs/rpc-compatibility.md](../../docs/rpc-compatibility.md).

## The files are not copied

`prost-build` makes the bindings from the upstream `.proto` files in the
`third_party/ytsaurus` submodule, not from a vendored copy. A submodule
records one upstream commit accurately, and protocol work must have this pin.
A submodule also keeps the definitions byte-identical to the upstream
definitions. Thus there is no copy that can become different from upstream.

The pin is `stable/25.4` @ `c91fcbe2cd0b9bf8a2fbae078885b9d423f22b62`. The
project selected this branch and not `main`, because the local cluster that
the verification used runs that branch. The pin moves only when a human moves
it.

## The generated Rust is committed, and there is no build script

`cargo package` does not go into a submodule. Thus generation at build time
made a crate that builds from its repository and does not build from the
registry. The definitions are not in the tarball. They cannot be there without
the vendored copy, which this project does not keep. Because `src/generated/`
is in the repository, it is possible to publish the crate. The build of the
crate does not use the submodule or `protoc`, and its only dependency is
`prost`.

A repository task makes the bindings again:

```sh
./scripts/init-protos.sh          # once: the submodule, shallow and sparse
cargo xtask generate-protos       # rewrite src/generated/ from it
```

CI runs the same task and stops with an error if there is a diff. Thus
committed code that does not agree with the pin gives a red build.

`init-protos.sh` makes a shallow and sparse checkout of the submodule. The
checkout is approximately 23 MB and contains `yt/yt_proto/` and almost no
other files. `git submodule update --init` with no other arguments gets the
full monorepo.

It is also not necessary to have `protoc` on `PATH` to make the bindings
again. The task uses a vendored binary unless `PROTOC` is set. Thus
`cargo xtask generate-protos` operates with only the Rust toolchain, which is
the standard that also applies to `scripts/build-worker.sh`.

## What is generated

The generated code is the transitive import closure of the API of the RPC
proxy: 20 files. `xtask/src/main.rs` lists each file by name and uses no glob
pattern. Thus, when upstream adds a file, the code that this crate compiles
does not become larger without a change to that list.

`prost` gives each module the name of its protobuf package. It writes a
reference to a different package as a path that is relative to `super::`. Thus
the structure of the modules in `lib.rs` must be the same as the package
names, or the generated code does not resolve. `lib.rs` also has short aliases:

| Alias | Package | Holds |
| --- | --- | --- |
| `misc` | `NYT.NProto` | `TGuid`, `TError` |
| `bus` | `NYT.NBus.NProto` | `THandshake` |
| `rpc` | `NYT.NRpc.NProto` | request and response headers |
| `ytree` | `NYT.NYTree.NProto` | the attribute dictionary of an error |
| `api` | `NYT.NApi.NRpcProxy.NProto` | all 158 request types and their responses |

## Using them

The generated types show `required` and `optional`. These are proto2 files.
`prost` renders a `required` field as a plain value and an `optional` field as
an `Option`. The name of a field does not tell which of the two the field is.
To find this, read the generated type.

The generated code has no extensions. `prost` cannot use proto2 extensions.
Thus the generated struct does not have the extension fields of
`TRequestHeader`, which are `credentials_ext` at 110 and the others.
`ytsaurus-rpc` appends the credentials field manually. The result is
wire-identical, because an extension is an ordinary field with a reserved
number.
