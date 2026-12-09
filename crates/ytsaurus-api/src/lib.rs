//! The YTsaurus client interface that is independent of the transport.
//!
//! A client gets access to the dynamic tables of YTsaurus through HTTP API v4
//! or through the RPC proxy. The C++ client does not give callers a different
//! API for each transport. It has one interface and two constructors:
//!
//! ```cpp
//! IClientPtr CreateClient   (const TString& serverName, ...);  // HTTP
//! IClientPtr CreateRpcClient(const TString& serverName, ...);  // RPC proxy
//! ```
//!
//! This crate is the Rust equivalent of the interface that those constructors
//! return. The layers are the same as the layers of the C++:
//!
//! | C++ | This repository |
//! | --- | --- |
//! | `yt/yt/client/api`, the interface | this crate |
//! | `yt/yt/client/api/rpc_proxy`, one implementation | `ytsaurus-rpc` |
//! | `yt/cpp/mapreduce`, the wrapper with two constructors | `ytsaurus-client` |
//!
//! Thus the two constructors are in `ytsaurus-client`, which uses this crate
//! and `ytsaurus-rpc`. A change of transport is a change of one line:
//!
//! ```ignore
//! let client = ytsaurus_client::create_client("localhost:8000")?;      // HTTP
//! let client = ytsaurus_client::create_rpc_client("localhost:8011")?;  // RPC
//! // everything below is identical
//! let rows = client.lookup_rows("//tmp/t", &[key], &LookupOptions::default())?;
//! ```
//!
//! # Synchronous interface
//!
//! The interface is synchronous by design. This is the one decision in this
//! crate that it is useful to discuss. The C++ wrapper blocks. All the other
//! crates in this workspace are synchronous. A MapReduce job is a synchronous
//! process with one function. Thus the shared interface blocks.
//!
//! The API of `ytsaurus-rpc` itself stays `async`. For an async caller that
//! must have many requests open at the same time on one task, that API is the
//! correct one. With this interface, the same code operates with each transport.
//!
//! [`TableClient`] is `Send + Sync`, thus threads can share one client. Calls
//! from more than one thread through the RPC blocking facade are correct. The
//! calls overlap on the one connection of the facade, and one thread at a
//! time does its I/O.
//!
//! # Scope
//!
//! The interface has the dynamic-table functions that the two transports
//! implement. These functions read rows, write rows and control the
//! transactions for those calls. Cypress, operations and file I/O stay in
//! `ytsaurus-client`, because the RPC crate does not implement them by
//! design. An interface with half of its methods not available on one
//! transport is worse than two APIs that show what they implement.

#![warn(missing_docs)]

pub mod error;
pub mod value;

pub use error::{BoxError, Error, Result};
pub use value::{MaybeRow, Row, Value};

/// A read timestamp.
pub type Timestamp = u64;

/// `EAtomicity`. The enum is exhaustive: the protocol enum has only these two
/// values.
///
/// The discriminants are the wire values. `ytsaurus-rpc` re-exports this type.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum Atomicity {
    /// A write commits atomically across tablets. This is the default of the
    /// server.
    #[default]
    Full = 0,
    /// No atomicity across tablets. An `atomicity=none` table accepts only
    /// this mode.
    None = 1,
}

/// Options for [`TableClient::lookup_rows`].
///
/// A caller makes a value from [`Default`] and the `with_*` setters.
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
    /// The columns to return. An empty list means all the columns.
    pub columns: Vec<String>,
    /// The timestamp of the read. `None` reads the latest committed data.
    ///
    /// In a transaction, the client sets this field. A value that the caller
    /// sets there reads at a point different from the point that the
    /// transaction reads at.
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
/// A caller makes a value from [`Default`] and the `with_*` setters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SelectOptions {
    /// The timestamp of the read. `None` reads the latest committed data.
    pub timestamp: Option<Timestamp>,
    /// The client sends this value as `output_row_limit` of the request. If
    /// the result has more rows, the query gives code 1710
    /// ([`QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED`](error::codes::QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED))
    /// on the two transports and returns no rows, unless
    /// [`fail_on_incomplete_result`](Self::fail_on_incomplete_result) is
    /// `Some(false)`. To read the first N rows, the query must have
    /// `LIMIT N`. `None` keeps the default limit of the server, which is
    /// 1 000 000 rows in the upstream configuration.
    pub output_row_limit: Option<u64>,
    /// When this field is set, the client sends it as
    /// `fail_on_incomplete_result` of the request. `None` is the default of
    /// the server, `true`. `Some(false)` disables the two row-limit errors,
    /// also at the default limits of the server:
    /// - A result with more rows than
    ///   [`output_row_limit`](Self::output_row_limit) stops at the limit and
    ///   does not give code 1710.
    /// - A query that reads more rows than the input row limit of the server
    ///   uses the rows that it read before the limit and does not give code
    ///   1709. These options cannot set that limit. Thus an aggregate or a
    ///   filter applies to a part of the table.
    ///
    /// The caller gets no report of the two cuts. The server reports a cut
    /// only in the query statistics (`incomplete_input`, `incomplete_output`),
    /// and the two transports do not return these statistics here.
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
/// A caller makes a value from [`Default`] and the `with_*` setters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct InsertOptions {
    /// The value of a column that the row does not name.
    ///
    /// - `None`: the default of the transport. On a sorted table, HTTP sets
    ///   the column to null and RPC keeps the stored value. On an ordered
    ///   table, the two transports store null.
    /// - `Some(true)`: the stored value stays (sorted tables). HTTP sends
    ///   `update=%true`, which the server does not accept on an ordered table
    ///   (code 1). RPC sends the row as it is.
    /// - `Some(false)`: the column becomes null. HTTP sends `update=%false`.
    ///   RPC returns [`Error::Unsupported`] before it sends the request,
    ///   because the table schema is necessary to fill the nulls.
    pub update: Option<bool>,
    /// The atomicity of a write that is not in a transaction. It is the
    /// `atomicity` parameter of HTTP, or the atomicity of the implicit tablet
    /// transaction of RPC. It is necessary for a write to an
    /// `atomicity=none` table. In a [`TableTransaction`], the value must be
    /// `None`, because [`StartTransactionOptions`] sets the atomicity of the
    /// transaction. A different value gives [`Error::Local`].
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
/// A caller makes a value from [`Default`] and the `with_*` setters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeleteOptions {
    /// The same as [`InsertOptions::atomicity`].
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
/// A caller makes a value from [`Default`] and the `with_*` setters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StartTransactionOptions {
    /// The atomicity of the transaction. The default is [`Atomicity::Full`].
    /// An `atomicity=none` table accepts writes only from [`Atomicity::None`].
    pub atomicity: Atomicity,
    /// The time that the server waits for a ping before it aborts the
    /// transaction. `None` is the default of the transport: 15 s through RPC.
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

/// The functions of a dynamic table, the same for each transport.
///
/// The HTTP client and the blocking facade of the RPC client implement this
/// trait. The two are different on the wire and have the same behavior,
/// unless a method tells a difference. The trait is `Send + Sync`, thus
/// threads can share one client, for example as an `Arc<dyn TableClient>`.
pub trait TableClient: Send + Sync {
    /// The transport that this client uses. It is for diagnostics, and for
    /// tests that run the same checks with the two transports.
    fn transport(&self) -> Transport;

    /// Does a lookup of rows by key.
    ///
    /// `keys` has one row for each key, with only the key columns. The result
    /// has **one entry for each key, in the sequence of `keys`**. A key with
    /// no row gives `None`.
    ///
    /// The columns are in the sequence in which the server sends them, on the
    /// two transports. That is the sequence of [`LookupOptions::columns`], or
    /// of the schema without it. The bytes of a `struct` column are different
    /// for each transport. The cause is in the
    /// [divergences](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/rpc-compatibility.md#deliberate-divergences).
    ///
    /// # Errors
    ///
    /// - [`Error::Conversion`] if a key has a value that the client cannot
    ///   send (refer to [`Value::to_yson_value`]). The client then sends no
    ///   request. Also if the answer does not decode.
    /// - [`Error::Cluster`] if the cluster does not accept the request.
    /// - [`Error::Timeout`] if the request is not complete at its deadline.
    /// - [`Error::Transport`] if the connection gives an error.
    /// - [`Error::Local`] for a cause in this process, for example an answer
    ///   that the client does not accept.
    /// - [`Error::Unsupported`] if the transport does not implement the call.
    fn lookup_rows(
        &self,
        path: &str,
        keys: &[Row],
        options: &LookupOptions,
    ) -> Result<Vec<MaybeRow>>;

    /// Runs a query and returns its rows.
    ///
    /// The columns are in the sequence of the select list, or of the schema
    /// for `*`, on the two transports. The bytes of a `struct` column are
    /// different for each transport, as for [`lookup_rows`](Self::lookup_rows).
    ///
    /// # Errors
    ///
    /// The errors of [`lookup_rows`](Self::lookup_rows). The method sends no
    /// rows, thus [`Error::Conversion`] is only for an answer that does not
    /// decode. [`Error::Cluster`] is also for a query that the cluster cannot
    /// parse, and for the row limits of [`SelectOptions`].
    fn select_rows(&self, query: &str, options: &SelectOptions) -> Result<Vec<Row>>;

    /// Writes rows in one tablet transaction, without a transaction of the
    /// caller. The write is atomic across tablets unless `options.atomicity`
    /// is [`Atomicity::None`].
    ///
    /// The transports do the write differently, and this method hides the
    /// difference. HTTP has a standalone `insert_rows` command. RPC has none
    /// and opens a tablet transaction.
    ///
    /// The results are different for a row that does not name a column of a
    /// sorted table. With [`InsertOptions::update`] not set, HTTP sets the
    /// column to null and RPC keeps the stored value. `with_update(true)`
    /// keeps the stored value on the two transports. On an ordered table, the
    /// two transports store null for that column.
    ///
    /// # Errors
    ///
    /// [`Error::Unsupported`] through RPC for `with_update(false)`, before
    /// the client sends data. A write to an `atomicity=none` table without
    /// `with_atomicity(Atomicity::None)` gives code 1 at commit.
    fn insert_rows(&self, path: &str, rows: &[Row], options: &InsertOptions) -> Result<()>;

    /// Deletes rows by key in one tablet transaction, without a transaction
    /// of the caller. The delete is atomic across tablets unless
    /// `options.atomicity` is [`Atomicity::None`].
    ///
    /// # Errors
    ///
    /// The errors of [`lookup_rows`](Self::lookup_rows). The answer has no
    /// rows, thus [`Error::Conversion`] is only for a key that the client
    /// cannot send.
    fn delete_rows(&self, path: &str, keys: &[Row], options: &DeleteOptions) -> Result<()>;

    /// Starts a tablet transaction.
    ///
    /// The result is in a box because each transport has a different
    /// transaction type. A caller that has a `dyn TableClient` cannot name
    /// one of these types.
    ///
    /// # Errors
    ///
    /// [`Error::Unsupported`] if the transport has no tablet transactions. A
    /// transport that has them gives [`Error::Cluster`], [`Error::Timeout`],
    /// [`Error::Transport`] and [`Error::Local`], with the conditions of
    /// [`lookup_rows`](Self::lookup_rows).
    fn start_transaction(
        &self,
        options: &StartTransactionOptions,
    ) -> Result<Box<dyn TableTransaction + '_>>;
}

/// A transaction on a dynamic table.
///
/// The trait is `Send`, thus a different thread can complete the transaction.
/// A drop does **not** abort the transaction. The two transports cannot abort
/// reliably from `Drop`, and a silent attempt that can have no effect gives
/// incorrect information. A transaction that the caller did not commit or
/// abort expires on the server after its timeout.
pub trait TableTransaction: Send {
    /// The transaction ID, as the cluster shows it.
    fn id(&self) -> String;

    /// Does a lookup of rows at the timestamp of this transaction.
    ///
    /// # Errors
    ///
    /// The errors of [`TableClient::lookup_rows`].
    fn lookup_rows(
        &self,
        path: &str,
        keys: &[Row],
        options: &LookupOptions,
    ) -> Result<Vec<MaybeRow>>;

    /// Runs a query at the timestamp of this transaction.
    ///
    /// # Errors
    ///
    /// The errors of [`TableClient::select_rows`].
    fn select_rows(&self, query: &str, options: &SelectOptions) -> Result<Vec<Row>>;

    /// Writes rows in this transaction.
    ///
    /// # Errors
    ///
    /// [`Error::Local`] if `options.atomicity` is set, because the atomicity
    /// of the transaction, from [`StartTransactionOptions`], applies. The
    /// other errors are those of [`TableClient::insert_rows`].
    fn insert_rows(&self, path: &str, rows: &[Row], options: &InsertOptions) -> Result<()>;

    /// Deletes rows by key in this transaction.
    ///
    /// # Errors
    ///
    /// [`Error::Local`] if `options.atomicity` is set, as for
    /// [`insert_rows`](Self::insert_rows).
    fn delete_rows(&self, path: &str, keys: &[Row], options: &DeleteOptions) -> Result<()>;

    /// Tells the server to keep the transaction.
    ///
    /// # Errors
    ///
    /// [`Error::Cluster`], [`Error::Timeout`], [`Error::Transport`] and
    /// [`Error::Local`], with the conditions of [`TableClient::lookup_rows`].
    fn ping(&self) -> Result<()>;

    /// Commits the transaction. The method gets the transaction in a box
    /// because it consumes the transaction.
    ///
    /// # Errors
    ///
    /// [`Error::Cluster`], [`Error::Timeout`], [`Error::Transport`] and
    /// [`Error::Local`], with the conditions of [`TableClient::lookup_rows`].
    fn commit(self: Box<Self>) -> Result<()>;

    /// Aborts the transaction.
    ///
    /// # Errors
    ///
    /// [`Error::Cluster`], [`Error::Timeout`], [`Error::Transport`] and
    /// [`Error::Local`], with the conditions of [`TableClient::lookup_rows`].
    fn abort(self: Box<Self>) -> Result<()>;
}

/// The transport that a client uses, as [`TableClient::transport`] and
/// [`Error::Unsupported`] report it.
///
/// A `match` on it must have a `_` arm, because a subsequent version can use
/// a different transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Transport {
    /// HTTP API v4.
    Http,
    /// The RPC proxy, through bus.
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

    /// The interface must operate behind a `dyn`. If it does not, the two
    /// constructors cannot return the same type, which is the function of the
    /// interface. The box must also go between threads.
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
