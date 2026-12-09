//! A client for the YTsaurus RPC proxy.
//!
//! HTTP API v4, which [`ytsaurus-client`](https://docs.rs/ytsaurus-client)
//! uses, can send each command for dynamic tables. This crate is for latency
//! and throughput when many requests occur at the same time. It is not for
//! more commands. One connection multiplexes many requests that are in
//! progress. With HTTP, each request has its full cost.
//!
//! # The four layers of the protocol
//!
//! | Layer | What it is | Module |
//! | --- | --- | --- |
//! | 1 | Bus: packets with framing and checksums, through TCP | [`bus`] |
//! | 2 | RPC envelope: request and response headers, `TError` | [`rpc`] |
//! | 3 | API surface: generated protobuf | [`proto`] |
//! | 4 | Row wire format: rows in attachments, not protobuf fields | [`wire`] |
//!
//! Layer 4 is different from what most readers think: rows do not go as
//! protobuf. `api_service.proto` says that "actual data is passed via
//! attachments in the wire protocol". That format is not YSON and is not
//! Skiff. It is a third format, and each read and each write of a dynamic
//! table must use it.
//!
//! # Structure of the code
//!
//! The parsers are sans-io. [`crc64`], [`bus::packet`], [`rpc`] and [`wire`]
//! are pure functions from bytes to values and have no `async`. Thus a test
//! of each parser is possible without a runtime. Fuzzing is also possible,
//! but the project does no fuzzing of the parsers at this time (gate E in
//! `docs/rpc-compatibility.md`). `async` occurs only where the I/O is:
//! [`bus::Bus`] and [`connection::Connection`].
//!
//! # Example
//!
//! ```no_run
//! use ytsaurus_rpc::client::{Client, LookupOptions};
//! use ytsaurus_rpc::wire::{UnversionedValue, Value};
//!
//! # async fn example() -> ytsaurus_rpc::error::Result<()> {
//! let client = Client::connect("localhost:8011").await?;
//!
//! let key = vec![UnversionedValue::new(0, Value::Int64(42))];
//! let rows = client
//!     .lookup_rows("//tmp/table", &["key"], &[key], LookupOptions::default())
//!     .await?;
//!
//! // One entry per key asked for, in order; `None` where the key had no row.
//! for row in rows {
//!     println!("{row:?}");
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Status
//!
//! **Pre-release**, and published from 0.3.0. Not all the ship gates are
//! green, and the API can change in a patch release.
//! [`docs/rpc-compatibility.md`][compat] in the repository gives what the
//! crate implements, what it does not implement by decision, and what ran
//! against a cluster.
//!
//! [compat]: https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/rpc-compatibility.md

#![warn(missing_docs)]

pub mod blocking;
pub mod bus;
pub mod client;
pub mod connection;
pub mod crc64;
pub mod error;
pub mod guid;
mod le;
#[cfg(doctest)]
mod non_exhaustive_variants;
pub mod proto;
pub mod rpc;
pub mod wire;

pub use client::{Client, ClientBuilder, Transaction};
pub use error::{Error, Result, YtError};
pub use guid::Guid;
pub use wire::{Row, UnversionedValue, Value, ValueType};
