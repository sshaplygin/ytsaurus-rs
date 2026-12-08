//! Repository tasks.
//!
//! ```sh
//! cargo xtask generate-protos   # or: cargo run -p xtask -- generate-protos
//! ```

use std::io::Result;
use std::path::{Path, PathBuf};

/// The include root. `.proto` files import each other by paths that start
/// with `yt_proto/`, and those paths are relative to this directory.
const INCLUDE_ROOT: &str = "third_party/ytsaurus/yt";

/// The directory of the generated modules. The modules are committed, and
/// the `lib.rs` of `ytsaurus-proto` includes them.
const OUT_DIR: &str = "crates/ytsaurus-proto/src/generated";

/// The transitive import closure of the API of the RPC proxy.
///
/// The files are in a list and not in a glob pattern. The list is the set
/// that the crate compiles. A new file in upstream must not make the set
/// larger without a change to the list.
const PROTOS: &[&str] = &[
    "yt_proto/yt/core/misc/proto/guid.proto",
    "yt_proto/yt/core/misc/proto/error.proto",
    "yt_proto/yt/core/misc/proto/hyperloglog.proto",
    "yt_proto/yt/core/bus/proto/bus.proto",
    "yt_proto/yt/core/rpc/proto/rpc.proto",
    "yt_proto/yt/core/tracing/proto/tracing_ext.proto",
    "yt_proto/yt/core/ytree/proto/attributes.proto",
    "yt_proto/yt/core/ytree/proto/request_complexity_limits.proto",
    "yt_proto/yt/core/yson/proto/protobuf_interop.proto",
    "yt_proto/yt/client/api/rpc_proxy/proto/api_service.proto",
    "yt_proto/yt/client/api/rpc_proxy/proto/discovery_service.proto",
    "yt_proto/yt/client/chaos_client/proto/replication_card.proto",
    "yt_proto/yt/client/chunk_client/proto/data_statistics.proto",
    "yt_proto/yt/client/hive/proto/timestamp_map.proto",
    "yt_proto/yt/client/node_tracker_client/proto/node.proto",
    "yt_proto/yt/client/scheduler/proto/spec_patch.proto",
    "yt_proto/yt/client/table_chunk_format/proto/chunk_meta.proto",
    "yt_proto/yt/client/table_chunk_format/proto/column_meta.proto",
    "yt_proto/yt/client/table_client/proto/versioned_io_options.proto",
    "yt_proto/yt/client/tablet_client/proto/lock_mask.proto",
];

fn main() -> Result<()> {
    match std::env::args().nth(1).as_deref() {
        Some("generate-protos") => generate_protos(),
        other => {
            eprintln!(
                "unknown task {:?}\n\ntasks:\n    generate-protos    regenerate \
                 ytsaurus-proto/src/generated from the submodule\n",
                other.unwrap_or("<none>")
            );
            std::process::exit(2);
        }
    }
}

/// Makes the committed bindings of `ytsaurus-proto` again from the pinned
/// submodule.
///
/// A `build.rs` in `ytsaurus-proto` cannot do this work for a published
/// crate. `cargo package` does not go into a submodule. Thus a build script
/// that reads `third_party/ytsaurus` makes a crate that builds from this
/// repository and does not build from the registry. The definitions are not
/// in the tarball. They cannot be there without a vendored copy of the
/// `.proto` files, which this project does not keep by design.
///
/// Thus the *generated Rust* is committed, and this tool writes it. The
/// submodule stays the only source of protobuf definitions, and no code
/// reads a copy. A consumer that builds from crates.io does not use the
/// submodule or `protoc`. CI runs this task and stops with an error if
/// there is a diff. Thus committed code that does not agree with the pinned
/// submodule gives a red build immediately.
fn generate_protos() -> Result<()> {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask/ has a parent")
        .to_path_buf();
    let root = repo.join(INCLUDE_ROOT);
    let out = repo.join(OUT_DIR);

    // A submodule that is not initialized is the one error that a contributor
    // gets. Thus the message tells which command to run and does not report
    // a missing file.
    if !root.join(PROTOS[0]).exists() {
        panic!(
            "the YTsaurus protos are missing from {}\n\
             \n\
             They live in the `third_party/ytsaurus` submodule. Run:\n\
             \n    ./scripts/init-protos.sh\n",
            root.display()
        );
    }

    // Stale output is worse than no output. Without this step, a `.proto`
    // that someone removed from the list of `PROTOS` keeps its module. That
    // module compiles, but no source makes it.
    if out.exists() {
        std::fs::remove_dir_all(&out)?;
    }
    std::fs::create_dir_all(&out)?;

    // If the environment has a `PROTOC` variable, its value has priority,
    // thus a contributor can use their own `protoc`. If not, the task uses
    // the vendored binary and operates with only the Rust toolchain
    // installed. This is the standard that this repository also applies to
    // `scripts/build-worker.sh`.
    if std::env::var_os("PROTOC").is_none()
        && let Ok(path) = protoc_bin_vendored::protoc_bin_path()
    {
        // SAFETY: the process has one thread, and no thread starts before
        // this call.
        unsafe { std::env::set_var("PROTOC", path) };
    }

    let paths: Vec<PathBuf> = PROTOS.iter().map(|proto| root.join(proto)).collect();
    // YTsaurus protos are proto2 and use `required` frequently. `prost`
    // renders a `required` field as a plain value and an `optional` field as
    // an `Option`. Thus the two spellings show in the generated types, and
    // callers must use the same form field by field.
    prost_build::Config::new()
        .out_dir(&out)
        .compile_protos(&paths, &[root.as_path() as &Path])?;

    println!("generated into {}", out.display());
    Ok(())
}
