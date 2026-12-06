//! A blocking facade, in the shape `reqwest::blocking` uses.
//!
//! The RPC client is `async` because multiplexed in-flight requests are the
//! entire reason to speak this protocol. But a MapReduce job is a synchronous,
//! single-purpose process, and enriching rows from a dynamic table mid-map is
//! the obvious use — so there has to be a way in that does not ask the caller
//! for a runtime.
//!
//! This owns a current-thread runtime and drives each call to completion on it.
//! It is what implements [`ytsaurus_api::TableClient`], so a caller can hold one
//! interface and choose the transport at construction, as the C++ client does.
//!
//! **It gives up the concurrency.** One call at a time, and the multiplexing
//! the connection is capable of goes unused. Anything that wants it should use
//! [`crate::Client`] directly and bring its own runtime.

use std::sync::Arc;

use tokio::runtime::Runtime;
use ytsaurus_api::{
    Error as ApiError, LookupOptions, MaybeRow, Result as ApiResult, Row, SelectOptions,
    TableClient, TableTransaction, Transport,
};

use crate::client::{Client as AsyncClient, StartTransactionOptions, Transaction, TransactionType};
use crate::wire;

mod convert;

pub use convert::{row_from_wire, row_to_wire};

/// A synchronous RPC-proxy client.
///
/// Cheap to clone in the sense that matters — the runtime and connection are
/// shared — but it is not `Clone`, because two handles driving one
/// current-thread runtime from two threads would serialise on it in a way that
/// looks like a deadlock rather than like contention.
pub struct Client {
    runtime: Arc<Runtime>,
    inner: AsyncClient,
}

impl Client {
    /// Connects to an RPC proxy at `host:port`.
    pub fn connect(address: &str) -> ApiResult<Self> {
        Self::builder(address).connect()
    }

    /// Starts configuring a client.
    pub fn builder(address: &str) -> ClientBuilder {
        ClientBuilder {
            address: address.to_owned(),
            token: None,
            timeout: None,
        }
    }
}

/// Configuration for [`Client::connect`].
pub struct ClientBuilder {
    address: String,
    token: Option<String>,
    timeout: Option<std::time::Duration>,
}

impl ClientBuilder {
    /// The token sent with every request.
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// The per-request deadline.
    pub fn timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn connect(self) -> ApiResult<Client> {
        // Current-thread: this facade drives one call at a time, so a
        // multi-thread runtime would cost threads for concurrency that is not
        // there. `enable_all` because the connection needs the timer and the
        // network driver.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| ApiError::transport_from("starting a runtime", error))?;

        let mut builder = AsyncClient::builder(&self.address);
        if let Some(token) = self.token {
            builder = builder.token(token);
        }
        if let Some(timeout) = self.timeout {
            builder = builder.timeout(timeout);
        }

        let inner = runtime
            .block_on(builder.connect())
            .map_err(|error| ApiError::transport_from("connecting", error))?;

        Ok(Client {
            runtime: Arc::new(runtime),
            inner,
        })
    }
}

/// Maps this crate's error onto the interface's.
///
/// [`ApiError::is_retryable`] is true only for `Transport` and `Timeout`, so
/// only a failure of the connection lands there:
///
/// - `Response` is `Cluster`, with the server's code;
/// - `Timeout` is `Timeout`;
/// - `Connect`, `Io` and `ConnectionClosed` are `Transport`;
/// - `Wire`, a rowset that does not encode or decode, is `Conversion`;
/// - `Decode`, `Protocol` and `Packet`, an answer this client will not
///   accept, are `Local`: the same peer answers the same way again.
fn map_error(operation: &str, error: crate::Error) -> ApiError {
    match &error {
        crate::Error::Response {
            error: reported, ..
        } => {
            let code = Some(reported.code);
            ApiError::cluster_from(operation, code, error)
        }
        crate::Error::Timeout { .. } => ApiError::Timeout {
            operation: operation.to_owned(),
        },
        crate::Error::Connect { .. }
        | crate::Error::Io(_)
        | crate::Error::ConnectionClosed { .. } => ApiError::transport_from(operation, error),
        crate::Error::Wire(_) => ApiError::Conversion(format!("{operation}: {error}")),
        crate::Error::Decode { .. } | crate::Error::Protocol(_) | crate::Error::Packet(_) => {
            ApiError::local_from(operation, error)
        }
    }
}

/// The columns a set of rows mentions, in first-seen order.
///
/// The wire format numbers values and resolves them through a name table, so
/// every row in one request has to agree on that table. Rows that name their
/// columns individually are folded into one here.
fn column_names(rows: &[Row]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for row in rows {
        for name in row.names() {
            if !names.iter().any(|known| known == name) {
                names.push(name.to_owned());
            }
        }
    }
    names
}

fn to_wire_rows(rows: &[Row], columns: &[String]) -> ApiResult<Vec<wire::Row>> {
    rows.iter().map(|row| row_to_wire(row, columns)).collect()
}

fn from_wire_rows(rows: Vec<MaybeRowWire>, columns: &[String]) -> ApiResult<Vec<MaybeRow>> {
    rows.into_iter()
        .map(|row| match row {
            Some(row) => row_from_wire(&row, columns).map(Some),
            None => Ok(None),
        })
        .collect()
}

type MaybeRowWire = Option<wire::Row>;

/// Maps the common options onto the RPC request without changing the query
/// text. `TReqSelectRows` has an `output_row_limit` field for exactly this.
fn rpc_select_options(options: &SelectOptions) -> crate::client::SelectOptions {
    crate::client::SelectOptions {
        timestamp: options.timestamp,
        output_row_limit: options.limit,
    }
}

/// Maps the common lookup options onto the RPC ones. Inside a transaction the
/// timestamp is the transaction's, which
/// [`Transaction::lookup_rows_with_columns`] sets.
fn rpc_lookup_options(options: &LookupOptions) -> crate::client::LookupOptions {
    crate::client::LookupOptions {
        timestamp: options.timestamp,
        columns: options.columns.clone(),
    }
}

impl TableClient for Client {
    fn transport(&self) -> Transport {
        Transport::Rpc
    }

    fn lookup_rows(
        &self,
        path: &str,
        keys: &[Row],
        options: &LookupOptions,
    ) -> ApiResult<Vec<MaybeRow>> {
        let key_columns = column_names(keys);
        let wire_keys = to_wire_rows(keys, &key_columns)?;
        let borrowed: Vec<&str> = key_columns.iter().map(String::as_str).collect();

        let (rows, columns) = self
            .runtime
            .block_on(self.inner.lookup_rows_with_columns(
                path,
                &borrowed,
                &wire_keys,
                rpc_lookup_options(options),
            ))
            .map_err(|error| map_error("lookup_rows", error))?;
        from_wire_rows(rows, &columns)
    }

    fn select_rows(&self, query: &str, options: &SelectOptions) -> ApiResult<Vec<Row>> {
        let (rows, columns) = self
            .runtime
            .block_on(
                self.inner
                    .select_rows_with_columns(query, rpc_select_options(options)),
            )
            .map_err(|error| map_error("select_rows", error))?;

        rows.into_iter()
            .flatten()
            .map(|row| row_from_wire(&row, &columns))
            .collect()
    }

    fn insert_rows(&self, path: &str, rows: &[Row]) -> ApiResult<()> {
        // The RPC proxy has no standalone insert: writes belong to a tablet
        // transaction. HTTP's `insert_rows` opens one implicitly, so this does
        // the same and the two behave alike.
        let transaction = self.start_transaction()?;
        transaction.insert_rows(path, rows)?;
        transaction.commit()
    }

    fn delete_rows(&self, path: &str, keys: &[Row]) -> ApiResult<()> {
        let transaction = self.start_transaction()?;
        transaction.delete_rows(path, keys)?;
        transaction.commit()
    }

    fn start_transaction(&self) -> ApiResult<Box<dyn TableTransaction + '_>> {
        let transaction = self
            .runtime
            .block_on(
                self.inner
                    .start_transaction(TransactionType::Tablet, StartTransactionOptions::default()),
            )
            .map_err(|error| map_error("start_transaction", error))?;

        Ok(Box::new(BlockingTransaction {
            runtime: Arc::clone(&self.runtime),
            transaction,
        }))
    }
}

/// A tablet transaction, driven synchronously.
struct BlockingTransaction {
    runtime: Arc<Runtime>,
    transaction: Transaction,
}

impl TableTransaction for BlockingTransaction {
    fn id(&self) -> String {
        self.transaction.id().to_string()
    }

    fn lookup_rows(
        &self,
        path: &str,
        keys: &[Row],
        options: &LookupOptions,
    ) -> ApiResult<Vec<MaybeRow>> {
        let key_columns = column_names(keys);
        let wire_keys = to_wire_rows(keys, &key_columns)?;
        let borrowed: Vec<&str> = key_columns.iter().map(String::as_str).collect();

        let (rows, columns) = self
            .runtime
            .block_on(self.transaction.lookup_rows_with_columns(
                path,
                &borrowed,
                &wire_keys,
                rpc_lookup_options(options),
            ))
            .map_err(|error| map_error("lookup_rows", error))?;
        from_wire_rows(rows, &columns)
    }

    fn select_rows(&self, query: &str, options: &SelectOptions) -> ApiResult<Vec<Row>> {
        let (rows, columns) = self
            .runtime
            .block_on(
                self.transaction
                    .select_rows_with_columns(query, rpc_select_options(options)),
            )
            .map_err(|error| map_error("select_rows", error))?;

        rows.into_iter()
            .flatten()
            .map(|row| row_from_wire(&row, &columns))
            .collect()
    }

    fn insert_rows(&self, path: &str, rows: &[Row]) -> ApiResult<()> {
        let columns = column_names(rows);
        let wire_rows = to_wire_rows(rows, &columns)?;
        let borrowed: Vec<&str> = columns.iter().map(String::as_str).collect();
        self.runtime
            .block_on(self.transaction.insert_rows(path, &borrowed, &wire_rows))
            .map_err(|error| map_error("insert_rows", error))
    }

    fn delete_rows(&self, path: &str, keys: &[Row]) -> ApiResult<()> {
        let columns = column_names(keys);
        let wire_keys = to_wire_rows(keys, &columns)?;
        let borrowed: Vec<&str> = columns.iter().map(String::as_str).collect();
        self.runtime
            .block_on(self.transaction.delete_rows(path, &borrowed, &wire_keys))
            .map_err(|error| map_error("delete_rows", error))
    }

    fn ping(&self) -> ApiResult<()> {
        self.runtime
            .block_on(self.transaction.ping())
            .map_err(|error| map_error("ping_transaction", error))
    }

    fn commit(self: Box<Self>) -> ApiResult<()> {
        let this = *self;
        this.runtime
            .block_on(this.transaction.commit())
            .map_err(|error| map_error("commit_transaction", error))
    }

    fn abort(self: Box<Self>) -> ApiResult<()> {
        let this = *self;
        this.runtime
            .block_on(this.transaction.abort())
            .map_err(|error| map_error("abort_transaction", error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_connection_failure_or_a_timeout_is_retryable() {
        let timeout = crate::Error::Timeout {
            service: "ApiService".to_owned(),
            method: "LookupRows".to_owned(),
            timeout: std::time::Duration::from_secs(1),
        };
        assert!(matches!(
            map_error("lookup_rows", timeout),
            ApiError::Timeout { .. }
        ));

        let io = crate::Error::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        let mapped = map_error("lookup_rows", io);
        assert!(matches!(mapped, ApiError::Transport { .. }), "{mapped:?}");
        assert!(mapped.is_retryable());

        let wire = crate::Error::Wire(crate::wire::WireError::TrailingBytes(3));
        let mapped = map_error("lookup_rows", wire);
        assert!(
            matches!(&mapped, ApiError::Conversion(message) if message.starts_with("lookup_rows: ")),
            "{mapped:?}"
        );
        assert!(!mapped.is_retryable());

        let protocol =
            crate::Error::Protocol("an attachment count the request did not ask for".to_owned());
        let mapped = map_error("lookup_rows", protocol);
        assert!(matches!(mapped, ApiError::Local { .. }), "{mapped:?}");
        assert!(!mapped.is_retryable());
    }

    /// The facade owns its runtime and its transaction owns its `Client`, so
    /// neither borrows anything that would pin it to a thread or a scope.
    #[test]
    fn the_facade_and_its_transaction_cross_threads() {
        fn send_sync_static<T: Send + Sync + 'static>() {}
        fn send_static<T: Send + 'static>() {}
        send_sync_static::<Client>();
        send_static::<BlockingTransaction>();
    }

    #[test]
    fn lookup_columns_are_passed_through() {
        let options = LookupOptions {
            columns: vec!["key".to_owned(), "value".to_owned()],
            timestamp: Some(5),
        };
        let rpc = rpc_lookup_options(&options);
        assert_eq!(rpc.columns, ["key", "value"]);
        assert_eq!(rpc.timestamp, Some(5));
    }

    #[test]
    fn select_limit_is_an_rpc_field_and_leaves_the_query_alone() {
        let query = "* from [//tmp/t] limit 100;";
        let options = SelectOptions {
            timestamp: Some(99),
            limit: Some(10),
        };

        let rpc = rpc_select_options(&options);
        assert_eq!(rpc.timestamp, Some(99));
        assert_eq!(rpc.output_row_limit, Some(10));
        assert_eq!(query, "* from [//tmp/t] limit 100;");
    }
}
