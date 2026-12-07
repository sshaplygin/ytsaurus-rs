//! The transport-independent YTsaurus client interface.
//!
//! YTsaurus reaches its dynamic tables two ways — HTTP API v4 and the RPC proxy
//! — and the C++ client does not make callers choose an API to go with the
//! transport. It has one interface and two constructors:
//!
//! ```cpp
//! IClientPtr CreateClient   (const TString& serverName, ...);  // HTTP
//! IClientPtr CreateRpcClient(const TString& serverName, ...);  // RPC proxy
//! ```
//!
//! This crate is the Rust equivalent of the interface those return, and the
//! layering mirrors the C++ exactly:
//!
//! | C++ | here |
//! | --- | --- |
//! | `yt/yt/client/api` — the interface | this crate |
//! | `yt/yt/client/api/rpc_proxy` — one implementation | `ytsaurus-rpc` |
//! | `yt/cpp/mapreduce` — the wrapper with both constructors | `ytsaurus-client` |
//!
//! So the two constructors live in `ytsaurus-client`, which depends on both,
//! and switching transport is one line:
//!
//! ```ignore
//! let client = ytsaurus_client::create_client("localhost:8000")?;      // HTTP
//! let client = ytsaurus_client::create_rpc_client("localhost:8011")?;  // RPC
//! // everything below is identical
//! let rows = client.lookup_rows("//tmp/t", &[key], &LookupOptions::default())?;
//! ```
//!
//! # This interface is synchronous
//!
//! Deliberately, and it is the one decision here worth arguing about. The C++
//! wrapper is blocking, every other crate in this workspace is synchronous, and
//! a MapReduce job is a synchronous, single-purpose process. So the shared
//! interface blocks.
//!
//! `ytsaurus-rpc`'s own API stays `async`, and async callers who want many
//! requests in flight on one task should use it directly rather than through
//! this. What this buys is portability between transports.
//!
//! [`TableClient`] is `Send + Sync`, so threads can share one client. Calls
//! from several threads through the RPC blocking facade are correct and
//! overlap on its one connection, with one thread at a time driving its I/O.
//!
//! # What it covers
//!
//! The dynamic-table surface both transports implement: reads, writes and the
//! transactions they run in. Cypress, operations and file I/O stay on
//! `ytsaurus-client`, because the RPC crate deliberately does not implement
//! them and an interface with half its methods unavailable on one transport
//! would be worse than two honest APIs.

pub mod error;
pub mod value;

pub use error::{BoxError, Error, Result};
pub use value::{MaybeRow, Row, Value};

/// A read timestamp.
pub type Timestamp = u64;

/// `EAtomicity`. Exhaustive: the protocol enum has exactly these two values.
///
/// The discriminants are the wire values; `ytsaurus-rpc` re-exports this type.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum Atomicity {
    /// Writes commit atomically across tablets. The server's default.
    #[default]
    Full = 0,
    /// No cross-tablet atomicity; the only mode an `atomicity=none` table
    /// accepts.
    None = 1,
}

/// Options for [`TableClient::lookup_rows`].
///
/// Build it from [`Default`] and the `with_*` setters.
///
/// ```
/// use ytsaurus_api::LookupOptions;
///
/// let options = LookupOptions::default().with_columns(["key", "value"]);
/// assert_eq!(options.columns, ["key", "value"]);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LookupOptions {
    /// The columns to return. Empty means all of them.
    pub columns: Vec<String>,
    /// The timestamp to read at. `None` reads the latest committed data.
    ///
    /// Inside a transaction this is filled in for you; setting it by hand there
    /// would read at a different point than the transaction sees.
    pub timestamp: Option<Timestamp>,
}

impl LookupOptions {
    /// Sets [`columns`](Self::columns).
    #[must_use]
    pub fn with_columns<I>(mut self, columns: I) -> Self
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        self.columns = columns
            .into_iter()
            .map(|column| column.as_ref().to_owned())
            .collect();
        self
    }

    /// Sets [`timestamp`](Self::timestamp).
    #[must_use]
    pub fn with_timestamp(mut self, timestamp: Timestamp) -> Self {
        self.timestamp = Some(timestamp);
        self
    }
}

/// Options for [`TableClient::select_rows`].
///
/// Build it from [`Default`] and the `with_*` setters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SelectOptions {
    /// The timestamp to read at. `None` reads the latest committed data.
    pub timestamp: Option<Timestamp>,
    /// Sent as the request's `output_row_limit`. If the result has more rows,
    /// the query fails with code 1710
    /// ([`QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED`](error::codes::QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED))
    /// on both transports and returns no rows, unless
    /// [`fail_on_incomplete_result`](Self::fail_on_incomplete_result) is
    /// `Some(false)`. To read the first N rows, write `LIMIT N` in the query.
    /// `None` leaves the server's default limit, 1 000 000 rows in upstream's
    /// configuration.
    pub output_row_limit: Option<u64>,
    /// Sent as the request's `fail_on_incomplete_result` when set; `None` is
    /// the server's default, `true`. `Some(false)` turns off both row-limit
    /// failures, including at the server's default limits:
    /// - a result past [`output_row_limit`](Self::output_row_limit) is cut at
    ///   the limit instead of failing with 1710;
    /// - a query that reads past the server's input row limit, which these
    ///   options cannot set, runs on the rows read so far instead of failing
    ///   with 1709, so an aggregate or a filter covers part of the table.
    ///
    /// The caller is not told of either cut: the server reports it only in
    /// the query statistics (`incomplete_input`, `incomplete_output`), which
    /// neither transport returns here.
    pub fail_on_incomplete_result: Option<bool>,
}

impl SelectOptions {
    /// Sets [`timestamp`](Self::timestamp).
    #[must_use]
    pub fn with_timestamp(mut self, timestamp: Timestamp) -> Self {
        self.timestamp = Some(timestamp);
        self
    }

    /// Sets [`output_row_limit`](Self::output_row_limit).
    #[must_use]
    pub fn with_output_row_limit(mut self, limit: u64) -> Self {
        self.output_row_limit = Some(limit);
        self
    }

    /// Sets [`fail_on_incomplete_result`](Self::fail_on_incomplete_result).
    #[must_use]
    pub fn with_fail_on_incomplete_result(mut self, fail: bool) -> Self {
        self.fail_on_incomplete_result = Some(fail);
        self
    }
}

/// Options for [`TableClient::insert_rows`] and
/// [`TableTransaction::insert_rows`].
///
/// Build it from [`Default`] and the `with_*` setters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct InsertOptions {
    /// What a column the row does not name becomes.
    ///
    /// - `None`: the transport's default. On a sorted table HTTP sets it to
    ///   null and RPC keeps the stored value; on an ordered table both store
    ///   null.
    /// - `Some(true)`: keep the stored value (sorted tables). HTTP sends
    ///   `update=%true`, which the server refuses on an ordered table with
    ///   code 1; RPC sends the row as given.
    /// - `Some(false)`: set it to null. HTTP sends `update=%false`; RPC returns
    ///   [`Error::Unsupported`] before sending, because filling nulls needs
    ///   the table schema.
    pub update: Option<bool>,
    /// Atomicity of the write outside a transaction: HTTP's `atomicity`
    /// parameter, or the atomicity of RPC's implicit tablet transaction.
    /// Needed to write an `atomicity=none` table. Must be `None` inside a
    /// [`TableTransaction`], whose atomicity is set by
    /// [`StartTransactionOptions`]; anything else is [`Error::Local`].
    pub atomicity: Option<Atomicity>,
}

impl InsertOptions {
    /// Sets [`update`](Self::update).
    #[must_use]
    pub fn with_update(mut self, update: bool) -> Self {
        self.update = Some(update);
        self
    }

    /// Sets [`atomicity`](Self::atomicity).
    #[must_use]
    pub fn with_atomicity(mut self, atomicity: Atomicity) -> Self {
        self.atomicity = Some(atomicity);
        self
    }
}

/// Options for [`TableClient::delete_rows`] and
/// [`TableTransaction::delete_rows`].
///
/// Build it from [`Default`] and the `with_*` setters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeleteOptions {
    /// As [`InsertOptions::atomicity`].
    pub atomicity: Option<Atomicity>,
}

impl DeleteOptions {
    /// Sets [`atomicity`](Self::atomicity).
    #[must_use]
    pub fn with_atomicity(mut self, atomicity: Atomicity) -> Self {
        self.atomicity = Some(atomicity);
        self
    }
}

/// Options for [`TableClient::start_transaction`].
///
/// Build it from [`Default`] and the `with_*` setters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StartTransactionOptions {
    /// The transaction's atomicity, [`Atomicity::Full`] by default. An
    /// `atomicity=none` table accepts writes only from [`Atomicity::None`].
    pub atomicity: Atomicity,
    /// How long the server waits for a ping before it aborts the transaction.
    /// `None` is the transport's default: 15 s over RPC.
    pub timeout: Option<std::time::Duration>,
}

impl StartTransactionOptions {
    /// Sets [`atomicity`](Self::atomicity).
    #[must_use]
    pub fn with_atomicity(mut self, atomicity: Atomicity) -> Self {
        self.atomicity = atomicity;
        self
    }

    /// Sets [`timeout`](Self::timeout).
    #[must_use]
    pub fn with_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

/// What a dynamic table can be asked to do, whatever the transport.
///
/// Implemented by the HTTP client and by the RPC client's blocking facade. The
/// two are wire-level different and behave the same, except where a method
/// says otherwise. `Send + Sync`, so one client can be shared across threads,
/// for example as an `Arc<dyn TableClient>`.
pub trait TableClient: Send + Sync {
    /// Which transport this client speaks, for diagnostics and for tests that
    /// want to run the same checks against both.
    fn transport(&self) -> Transport;

    /// Looks rows up by key.
    ///
    /// `keys` holds one row per key, carrying only the key columns. The result
    /// has **one entry per key, in the order asked**, and a key with no row
    /// comes back as `None`.
    ///
    /// Columns come in the order the server sends them, on both transports:
    /// that of [`LookupOptions::columns`], or the schema's without it. A
    /// `struct` column's bytes differ by transport; see the
    /// [divergences](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/rpc-compatibility.md#deliberate-divergences).
    fn lookup_rows(
        &self,
        path: &str,
        keys: &[Row],
        options: &LookupOptions,
    ) -> Result<Vec<MaybeRow>>;

    /// Runs a query and returns its rows.
    ///
    /// Columns come in the order of the select list, or the schema's for
    /// `*`, on both transports. `struct` bytes differ by transport, as for
    /// [`lookup_rows`](Self::lookup_rows).
    fn select_rows(&self, query: &str, options: &SelectOptions) -> Result<Vec<Row>>;

    /// Writes rows outside a transaction, in one tablet transaction: atomic
    /// across tablets unless `options.atomicity` is [`Atomicity::None`].
    ///
    /// The transports differ underneath (HTTP has a standalone `insert_rows`
    /// command, RPC has none and opens a tablet transaction), and this hides
    /// that. They differ on a row that leaves a column out of a sorted table:
    /// with [`InsertOptions::update`] unset, HTTP sets the column to null and
    /// RPC keeps the stored value. `with_update(true)` keeps it on both; on an
    /// ordered table a left-out column is stored as null either way.
    ///
    /// # Errors
    ///
    /// [`Error::Unsupported`] over RPC for `with_update(false)`, before
    /// anything is sent. A write to an `atomicity=none` table without
    /// `with_atomicity(Atomicity::None)` fails at commit with code 1.
    fn insert_rows(&self, path: &str, rows: &[Row], options: &InsertOptions) -> Result<()>;

    /// Deletes rows by key outside a transaction, in one tablet transaction:
    /// atomic across tablets unless `options.atomicity` is [`Atomicity::None`].
    fn delete_rows(&self, path: &str, keys: &[Row], options: &DeleteOptions) -> Result<()>;

    /// Starts a tablet transaction.
    ///
    /// Boxed because the transaction types differ per transport and a caller
    /// holding a `dyn TableClient` cannot name either.
    fn start_transaction(
        &self,
        options: &StartTransactionOptions,
    ) -> Result<Box<dyn TableTransaction + '_>>;
}

/// A transaction over a dynamic table.
///
/// `Send`, so a transaction can be handed to another thread to finish.
/// Dropping one does **not** abort it: neither transport can abort reliably
/// from `Drop`, and a silent best-effort attempt would be a lie. An unfinished
/// transaction expires on the server after its timeout.
pub trait TableTransaction: Send {
    /// The transaction id, as the cluster shows it.
    fn id(&self) -> String;

    /// Looks rows up as of this transaction.
    fn lookup_rows(
        &self,
        path: &str,
        keys: &[Row],
        options: &LookupOptions,
    ) -> Result<Vec<MaybeRow>>;

    /// Runs a query as of this transaction.
    fn select_rows(&self, query: &str, options: &SelectOptions) -> Result<Vec<Row>>;

    /// Writes rows in this transaction.
    ///
    /// # Errors
    ///
    /// [`Error::Local`] if `options.atomicity` is set: the transaction's own,
    /// from [`StartTransactionOptions`], applies. Otherwise as
    /// [`TableClient::insert_rows`].
    fn insert_rows(&self, path: &str, rows: &[Row], options: &InsertOptions) -> Result<()>;

    /// Deletes rows by key in this transaction.
    ///
    /// # Errors
    ///
    /// [`Error::Local`] if `options.atomicity` is set, as for
    /// [`insert_rows`](Self::insert_rows).
    fn delete_rows(&self, path: &str, keys: &[Row], options: &DeleteOptions) -> Result<()>;

    /// Tells the server the transaction is still wanted.
    fn ping(&self) -> Result<()>;

    /// Commits. Takes the transaction by box because it consumes it.
    fn commit(self: Box<Self>) -> Result<()>;

    /// Aborts.
    fn abort(self: Box<Self>) -> Result<()>;
}

/// Which wire a client speaks, as [`TableClient::transport`] and
/// [`Error::Unsupported`] report it.
///
/// A `match` on it needs a `_` arm: a later version may speak another wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Transport {
    /// HTTP API v4.
    Http,
    /// The RPC proxy, over bus.
    Rpc,
}

impl std::fmt::Display for Transport {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Http => "HTTP",
            Self::Rpc => "RPC",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The interface has to be usable behind a `dyn`, or the two constructors
    /// cannot return the same thing — which is the entire point of it — and
    /// the box has to cross threads.
    #[test]
    fn the_interface_is_object_safe_and_crosses_threads() {
        struct Nothing;

        impl TableClient for Nothing {
            fn transport(&self) -> Transport {
                Transport::Http
            }
            fn lookup_rows(&self, _: &str, _: &[Row], _: &LookupOptions) -> Result<Vec<MaybeRow>> {
                Ok(Vec::new())
            }
            fn select_rows(&self, _: &str, _: &SelectOptions) -> Result<Vec<Row>> {
                Ok(Vec::new())
            }
            fn insert_rows(&self, _: &str, _: &[Row], _: &InsertOptions) -> Result<()> {
                Ok(())
            }
            fn delete_rows(&self, _: &str, _: &[Row], _: &DeleteOptions) -> Result<()> {
                Ok(())
            }
            fn start_transaction(
                &self,
                _: &StartTransactionOptions,
            ) -> Result<Box<dyn TableTransaction + '_>> {
                Err(Error::unsupported(
                    Transport::Http,
                    "transactions in this stub",
                ))
            }
        }

        let client: Box<dyn TableClient> = Box::new(Nothing);
        let transport = std::thread::spawn(move || {
            assert!(
                client
                    .lookup_rows("//tmp/t", &[], &LookupOptions::default())
                    .is_ok()
            );
            assert!(matches!(
                client.start_transaction(&StartTransactionOptions::default()),
                Err(Error::Unsupported { .. })
            ));
            client.transport()
        })
        .join()
        .unwrap();
        assert_eq!(transport, Transport::Http);
    }

    #[test]
    fn transport_names_itself() {
        assert_eq!(Transport::Http.to_string(), "HTTP");
        assert_eq!(Transport::Rpc.to_string(), "RPC");
    }
}
