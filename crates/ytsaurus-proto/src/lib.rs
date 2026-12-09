//! Generated protobuf bindings for the YTsaurus RPC proxy.
//!
//! `prost-build` makes the modules in [`nyt`] from the upstream `.proto`
//! files in the `third_party/ytsaurus` submodule, not from a copy of the
//! files. The submodule records one upstream commit accurately. Thus the
//! definitions are pinned, and there is no vendored copy that can become
//! different.
//!
//! **The generated Rust is committed**, in `src/generated/`, and there is no
//! build script. `cargo package` does not go into a submodule. Thus generation
//! at build time makes a crate that builds from its own repository and does
//! not build from crates.io. As a result, the submodule and `protoc` are not
//! necessary to build this crate.
//!
//! `cargo xtask generate-protos` makes the bindings again, after
//! `./scripts/init-protos.sh`. That script makes a shallow and sparse
//! checkout of the submodule. Thus the checkout is approximately 23 MB and
//! not the full monorepo. CI runs the same task and stops with an error if
//! there is a diff. Thus the committed code cannot become different from the
//! pin.
//!
//! `prost` gives a module the name of its protobuf package. It writes a
//! generated reference to a different package as a path that is relative to
//! `super::`. Thus the nesting of the modules must be the same as the package
//! names. If it is not, the generated code does not resolve.
//!
//! All the items in [`nyt`] are generated. The aliases after `nyt` are those
//! of this crate, and the other crates of the workspace use these names.
//!
//! ```
//! use ytsaurus_proto::rpc::TRequestHeader;
//!
//! let header = TRequestHeader {
//!     service: "ApiService".to_owned(),
//!     method: "LookupRows".to_owned(),
//!     ..Default::default()
//! };
//! assert_eq!(header.service, "ApiService");
//! ```

#![allow(clippy::doc_overindented_list_items, clippy::enum_variant_names)]
// The generated code has the comments of upstream, and some of them contain
// C++ types, for example `std::optional<std::vector<int>>`. In such a type,
// rustdoc reads `<int>` as an HTML tag that is not closed. Upstream writes
// the comments and this project does not edit them. Each run of the task
// makes them again.
#![allow(rustdoc::invalid_html_tags)]

/// Generated code, in modules that have the names of the protobuf packages.
pub mod nyt {
    /// The protobuf package `NYT.NProto`.
    /// The crate root exports this module as [`crate::misc`].
    pub mod n_proto {
        include!("generated/nyt.n_proto.rs");
    }

    /// The `NYT.NBus` level of the protobuf package names.
    pub mod n_bus {
        /// The protobuf package `NYT.NBus.NProto`.
        /// The crate root exports this module as [`crate::bus`].
        pub mod n_proto {
            include!("generated/nyt.n_bus.n_proto.rs");
        }
    }

    /// The `NYT.NRpc` level of the protobuf package names.
    pub mod n_rpc {
        /// The protobuf package `NYT.NRpc.NProto`.
        /// The crate root exports this module as [`crate::rpc`].
        pub mod n_proto {
            include!("generated/nyt.n_rpc.n_proto.rs");
        }
    }

    /// The `NYT.NTracing` level of the protobuf package names.
    pub mod n_tracing {
        /// The protobuf package `NYT.NTracing.NProto`.
        pub mod n_proto {
            include!("generated/nyt.n_tracing.n_proto.rs");
        }
    }

    /// The `NYT.NYTree` level of the protobuf package names.
    pub mod ny_tree {
        /// The protobuf package `NYT.NYTree.NProto`.
        /// The crate root exports this module as [`crate::ytree`].
        pub mod n_proto {
            include!("generated/nyt.ny_tree.n_proto.rs");
        }
    }

    /// The `NYT.NYson` level of the protobuf package names.
    pub mod n_yson {
        /// The protobuf package `NYT.NYson.NProto`.
        pub mod n_proto {
            include!("generated/nyt.n_yson.n_proto.rs");
        }
    }

    /// The `NYT.NApi` level of the protobuf package names.
    pub mod n_api {
        /// The `NYT.NApi.NRpcProxy` level of the protobuf package names.
        pub mod n_rpc_proxy {
            /// The protobuf package `NYT.NApi.NRpcProxy.NProto`.
            /// The crate root exports this module as [`crate::api`].
            pub mod n_proto {
                include!("generated/nyt.n_api.n_rpc_proxy.n_proto.rs");
            }
        }
    }

    /// The `NYT.NChaosClient` level of the protobuf package names.
    pub mod n_chaos_client {
        /// The protobuf package `NYT.NChaosClient.NProto`.
        pub mod n_proto {
            include!("generated/nyt.n_chaos_client.n_proto.rs");
        }
    }

    /// The `NYT.NChunkClient` level of the protobuf package names.
    pub mod n_chunk_client {
        /// The protobuf package `NYT.NChunkClient.NProto`.
        pub mod n_proto {
            include!("generated/nyt.n_chunk_client.n_proto.rs");
        }
    }

    /// The `NYT.NHiveClient` level of the protobuf package names.
    pub mod n_hive_client {
        /// The protobuf package `NYT.NHiveClient.NProto`.
        pub mod n_proto {
            include!("generated/nyt.n_hive_client.n_proto.rs");
        }
    }

    /// The `NYT.NNodeTrackerClient` level of the protobuf package names.
    pub mod n_node_tracker_client {
        /// The protobuf package `NYT.NNodeTrackerClient.NProto`.
        pub mod n_proto {
            include!("generated/nyt.n_node_tracker_client.n_proto.rs");
        }
    }

    /// The `NYT.NScheduler` level of the protobuf package names.
    pub mod n_scheduler {
        /// The protobuf package `NYT.NScheduler.NProto`.
        pub mod n_proto {
            include!("generated/nyt.n_scheduler.n_proto.rs");
        }
    }

    /// The `NYT.NTableChunkFormat` level of the protobuf package names.
    pub mod n_table_chunk_format {
        /// The protobuf package `NYT.NTableChunkFormat.NProto`.
        pub mod n_proto {
            include!("generated/nyt.n_table_chunk_format.n_proto.rs");
        }
    }

    /// The `NYT.NTableClient` level of the protobuf package names.
    pub mod n_table_client {
        /// The protobuf package `NYT.NTableClient.NProto`.
        pub mod n_proto {
            include!("generated/nyt.n_table_client.n_proto.rs");
        }
    }

    /// The `NYT.NTabletClient` level of the protobuf package names.
    pub mod n_tablet_client {
        /// The protobuf package `NYT.NTabletClient.NProto`.
        pub mod n_proto {
            include!("generated/nyt.n_tablet_client.n_proto.rs");
        }
    }
}

/// `NYT.NApi.NRpcProxy.NProto`: the API service.
pub use nyt::n_api::n_rpc_proxy::n_proto as api;
/// `NYT.NBus.NProto`: `THandshake`.
pub use nyt::n_bus::n_proto as bus;
/// `NYT.NProto`: `TGuid`, `TError`.
pub use nyt::n_proto as misc;
/// `NYT.NRpc.NProto`: the request and response headers.
pub use nyt::n_rpc::n_proto as rpc;
/// `NYT.NYTree.NProto`: the attribute dictionary that errors contain.
pub use nyt::ny_tree::n_proto as ytree;
