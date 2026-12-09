//! The generated protobuf types, re-exported.
//!
//! The types are in [`ytsaurus_proto`], which is generated from the upstream
//! `.proto` files in the YTsaurus repository. They are a different crate so
//! that the compiler compiles them one time and keeps the result. The API
//! service alone is a quarter of a megabyte of Rust. Without the different
//! crate, each edit of this crate compiles that code again, and that
//! compilation is the largest part of the build.
//!
//! That crate commits its generated code and has no build script. Thus this
//! crate does not use `protoc` or the `.proto` files.

pub use ytsaurus_proto::*;
