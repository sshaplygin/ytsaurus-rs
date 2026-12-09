//! A blocking facade, with the structure that `reqwest::blocking` uses.
//!
//! The RPC client is `async` because multiplexed requests in progress are the
//! full cause to use this protocol. But a MapReduce job is a synchronous
//! process with one function. Its usual use of a dynamic table is to add data
//! to rows during the map. Thus the crate must have an entry point that does
//! not ask the caller for a runtime.
//!
//! This module owns a current-thread runtime and runs each call on it until
//! the call is complete. It implements [`ytsaurus_api::TableClient`]. Thus a
//! caller can have one interface and select the transport when it makes the
//! client, as the C++ client does.
//!
//! Calls from more than one thread are correct and occur together on the one
//! connection. Each thread blocks on its call. The reader task and the writer
//! task of the connection run on the thread that has the runtime at that
//! time. One thread at a time does the I/O of the runtime. For many requests
//! in progress, [`crate::Client`] with a runtime of the caller is the
//! alternative.

use std::sync::Arc;

use tokio::runtime::Runtime;
use ytsaurus_api::{
    DeleteOptions, Error as ApiError, InsertOptions, LookupOptions, MaybeRow, Result as ApiResult,
    Row, SelectOptions, StartTransactionOptions as ApiStartTransactionOptions, TableClient,
    TableTransaction, Transport,
};

use crate::client::{Client as AsyncClient, StartTransactionOptions, Transaction, TransactionType};
use crate::wire;

mod convert;

pub use convert::{row_from_wire, row_to_wire};

/// A synchronous client for one RPC proxy. It does no discovery.
///
/// `Send + Sync`: threads can share one client in an `Arc`. Calls at the same
/// time occur together on its connection (refer to the
/// [module documentation](self)).
#[derive(Debug)]
pub struct Client {
    runtime: Arc<Runtime>,
    inner: AsyncClient,
}

impl Client {
    /// Connects to an RPC proxy at `host:port`.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`ClientBuilder::connect`].
    pub fn connect(address: &str) -> ApiResult<Self> {
        Self::builder(address).connect()
    }

    /// Starts the configuration of a client.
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

/// Shows if a token is set. It does not show the token.
impl std::fmt::Debug for ClientBuilder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClientBuilder")
            .field("address", &self.address)
            .field("has_token", &self.token.is_some())
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl ClientBuilder {
    /// The token that the client sends with each request.
    #[must_use]
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// The deadline for each request.
    #[must_use]
    pub fn timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Makes the runtime of the client and connects to the RPC proxy.
    /// # Errors
    ///
    /// Returns [`ApiError::Transport`] if the runtime does not start, or if
    /// [`crate::client::ClientBuilder::connect`] gives an error. The source of
    /// the error is the cause.
    pub fn connect(self) -> ApiResult<Client> {
        // Current-thread: the threads that call the client run the runtime,
        // one at a time, and the runtime starts no threads. `enable_all` is
        // necessary because the connection uses the timer and the network
        // driver.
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

/// Changes the error of this crate into the error of the interface.
///
/// [`ApiError::is_retryable`] is true only for `Transport` and `Timeout`.
/// Only a timeout of a request and a failure of the connection become one of
/// those:
///
/// - `Response` is `Cluster`, with each code of the nested error of the
///   server.
/// - `Timeout` is `Timeout`.
/// - `Connect`, `Io` and `ConnectionClosed` are `Transport`.
/// - `Wire`, a rowset that does not encode or decode, is `Conversion`.
/// - `Decode`, `Protocol` and `Packet`, an answer that this client does not
///   accept, are `Local`: the same peer gives the same answer again.
fn map_error(operation: &str, error: crate::Error) -> ApiError {
    match &error {
        crate::Error::Response {
            error: reported, ..
        } => {
            let codes = reported.codes();
            ApiError::cluster_from(operation, codes, error)
        }
        crate::Error::Timeout { .. } => ApiError::timeout(operation),
        crate::Error::Connect { .. }
        | crate::Error::Io(_)
        | crate::Error::ConnectionClosed { .. } => ApiError::transport_from(operation, error),
        crate::Error::Wire(_) => ApiError::conversion_from(operation, error),
        crate::Error::Decode { .. } | crate::Error::Protocol(_) | crate::Error::Packet(_) => {
            ApiError::local_from(operation, error)
        }
    }
}

/// The columns that a set of rows contains, in the sequence of first
/// occurrence.
///
/// The wire format gives numbers to values and resolves them through a name
/// table, so all rows in one request must use the same table. This function
/// makes one table from rows that name their columns independently.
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

/// Puts the `operation` of the interface into a conversion error from
/// [`row_to_wire`] or [`row_from_wire`], which give their own names.
fn in_call(operation: &str) -> impl Fn(ApiError) -> ApiError + '_ {
    move |error| match error {
        ApiError::Conversion {
            message,
            source: None,
            ..
        } => ApiError::conversion(operation, message),
        other => other,
    }
}

/// Rows after conversion for the wire, with the name table that gives them
/// numbers.
struct WireRows {
    columns: Vec<String>,
    rows: Vec<wire::Row>,
}

impl WireRows {
    fn new(operation: &str, rows: &[Row]) -> ApiResult<Self> {
        let columns = column_names(rows);
        let rows = rows
            .iter()
            .map(|row| row_to_wire(row, &columns).map_err(in_call(operation)))
            .collect::<ApiResult<_>>()?;
        Ok(Self { columns, rows })
    }

    fn names(&self) -> Vec<&str> {
        self.columns.iter().map(String::as_str).collect()
    }
}

fn from_wire_rows(
    operation: &str,
    rows: Vec<MaybeRowWire>,
    columns: &[String],
) -> ApiResult<Vec<MaybeRow>> {
    rows.into_iter()
        .map(|row| match row {
            Some(row) => row_from_wire(&row, columns)
                .map(Some)
                .map_err(in_call(operation)),
            None => Ok(None),
        })
        .collect()
}

/// A rowset that has no null rows, which is the answer of `select_rows`.
fn present_rows_from_wire(
    operation: &str,
    rows: Vec<MaybeRowWire>,
    columns: &[String],
) -> ApiResult<Vec<Row>> {
    rows.into_iter()
        .flatten()
        .map(|row| row_from_wire(&row, columns).map_err(in_call(operation)))
        .collect()
}

type MaybeRowWire = Option<wire::Row>;

/// Changes the common options into the options of the RPC request and does
/// not change the query text. `TReqSelectRows` has the fields
/// `output_row_limit` and `fail_on_incomplete_result` for this function.
fn rpc_select_options(options: &SelectOptions) -> crate::client::SelectOptions {
    crate::client::SelectOptions {
        timestamp: options.timestamp,
        output_row_limit: options.output_row_limit,
        fail_on_incomplete_result: options.fail_on_incomplete_result,
    }
}

/// Changes the common lookup options into the RPC options. In a transaction,
/// the timestamp is that of the transaction, and
/// [`Transaction::lookup_rows_with_columns`] sets it.
fn rpc_lookup_options(options: &LookupOptions) -> crate::client::LookupOptions {
    crate::client::LookupOptions {
        timestamp: options.timestamp,
        columns: options.columns.clone(),
    }
}

/// The RPC options that a transaction starts with.
fn rpc_start_options(options: &ApiStartTransactionOptions) -> StartTransactionOptions {
    let rpc = StartTransactionOptions::default().with_atomicity(options.atomicity);
    match options.timeout {
        Some(timeout) => rpc.with_timeout(timeout),
        None => rpc,
    }
}

/// `update = Some(false)` asks that a column that the row does not have
/// becomes null. Through RPC, the client must send the nulls for that. To
/// name them, the table schema is necessary, and this client does not get
/// the schema.
fn refuse_null_filling(options: &InsertOptions) -> ApiResult<()> {
    if options.update == Some(false) {
        return Err(ApiError::unsupported(
            Transport::Rpc,
            "insert_rows with update=false, which needs the table schema",
        ));
    }
    Ok(())
}

/// In a transaction, the atomicity is that of the transaction.
fn refuse_atomicity_in_a_transaction(
    operation: &str,
    atomicity: Option<ytsaurus_api::Atomicity>,
) -> ApiResult<()> {
    if atomicity.is_some() {
        return Err(ApiError::local(
            operation,
            "atomicity is the transaction's; set it in StartTransactionOptions",
        ));
    }
    Ok(())
}

impl Client {
    /// Starts a tablet transaction with synchronous calls. An error names
    /// `operation`.
    fn begin(
        &self,
        operation: &str,
        options: StartTransactionOptions,
    ) -> ApiResult<BlockingTransaction> {
        let transaction = self
            .runtime
            .block_on(
                self.inner
                    .start_transaction(TransactionType::Tablet, options),
            )
            .map_err(|error| map_error(operation, error))?;
        Ok(BlockingTransaction {
            runtime: Arc::clone(&self.runtime),
            transaction,
        })
    }

    /// One write that is not in a transaction: a tablet transaction with
    /// `atomicity`, `send` in it, then the commit. Each error names
    /// `operation`, as the standalone command of HTTP does. If `send` gives
    /// an error, the function aborts the transaction, so that it does not
    /// stay open on the proxy until its timeout. The function drops the
    /// result of the abort and returns the error of `send`.
    fn write_alone(
        &self,
        operation: &str,
        atomicity: Option<ytsaurus_api::Atomicity>,
        send: impl FnOnce(&BlockingTransaction) -> ApiResult<()>,
    ) -> ApiResult<()> {
        let options =
            StartTransactionOptions::default().with_atomicity(atomicity.unwrap_or_default());
        let transaction = self.begin(operation, options)?;
        if let Err(error) = send(&transaction) {
            let _ = Box::new(transaction).abort();
            return Err(error);
        }
        transaction.finish(operation)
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
        let keys = WireRows::new("lookup_rows", keys)?;
        let (rows, columns) = self
            .runtime
            .block_on(self.inner.lookup_rows_with_columns(
                path,
                &keys.names(),
                &keys.rows,
                rpc_lookup_options(options),
            ))
            .map_err(|error| map_error("lookup_rows", error))?;
        from_wire_rows("lookup_rows", rows, &columns)
    }

    fn select_rows(&self, query: &str, options: &SelectOptions) -> ApiResult<Vec<Row>> {
        let (rows, columns) = self
            .runtime
            .block_on(
                self.inner
                    .select_rows_with_columns(query, rpc_select_options(options)),
            )
            .map_err(|error| map_error("select_rows", error))?;
        present_rows_from_wire("select_rows", rows, &columns)
    }

    fn insert_rows(&self, path: &str, rows: &[Row], options: &InsertOptions) -> ApiResult<()> {
        // The RPC proxy has no standalone insert: a write is part of a tablet
        // transaction. The `insert_rows` of HTTP opens one implicitly, with
        // the atomicity of the request, so this function does the same. The
        // conversion of the rows comes first, so that a row that the client
        // cannot send starts no transaction.
        refuse_null_filling(options)?;
        let rows = WireRows::new("insert_rows", rows)?;
        self.write_alone("insert_rows", options.atomicity, |transaction| {
            transaction.write_rows(path, &rows)
        })
    }

    fn delete_rows(&self, path: &str, keys: &[Row], options: &DeleteOptions) -> ApiResult<()> {
        let keys = WireRows::new("delete_rows", keys)?;
        self.write_alone("delete_rows", options.atomicity, |transaction| {
            transaction.remove_rows(path, &keys)
        })
    }

    fn start_transaction(
        &self,
        options: &ApiStartTransactionOptions,
    ) -> ApiResult<Box<dyn TableTransaction + '_>> {
        Ok(Box::new(
            self.begin("start_transaction", rpc_start_options(options))?,
        ))
    }
}

/// A tablet transaction with synchronous calls.
struct BlockingTransaction {
    runtime: Arc<Runtime>,
    transaction: Transaction,
}

impl BlockingTransaction {
    fn write_rows(&self, path: &str, rows: &WireRows) -> ApiResult<()> {
        self.runtime
            .block_on(
                self.transaction
                    .insert_rows(path, &rows.names(), &rows.rows),
            )
            .map_err(|error| map_error("insert_rows", error))
    }

    fn remove_rows(&self, path: &str, keys: &WireRows) -> ApiResult<()> {
        self.runtime
            .block_on(
                self.transaction
                    .delete_rows(path, &keys.names(), &keys.rows),
            )
            .map_err(|error| map_error("delete_rows", error))
    }

    /// Commits. An error names `operation`.
    fn finish(self, operation: &str) -> ApiResult<()> {
        self.runtime
            .block_on(self.transaction.commit())
            .map_err(|error| map_error(operation, error))
    }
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
        let keys = WireRows::new("lookup_rows", keys)?;
        let (rows, columns) = self
            .runtime
            .block_on(self.transaction.lookup_rows_with_columns(
                path,
                &keys.names(),
                &keys.rows,
                rpc_lookup_options(options),
            ))
            .map_err(|error| map_error("lookup_rows", error))?;
        from_wire_rows("lookup_rows", rows, &columns)
    }

    fn select_rows(&self, query: &str, options: &SelectOptions) -> ApiResult<Vec<Row>> {
        let (rows, columns) = self
            .runtime
            .block_on(
                self.transaction
                    .select_rows_with_columns(query, rpc_select_options(options)),
            )
            .map_err(|error| map_error("select_rows", error))?;
        present_rows_from_wire("select_rows", rows, &columns)
    }

    fn insert_rows(&self, path: &str, rows: &[Row], options: &InsertOptions) -> ApiResult<()> {
        refuse_atomicity_in_a_transaction("insert_rows", options.atomicity)?;
        refuse_null_filling(options)?;
        self.write_rows(path, &WireRows::new("insert_rows", rows)?)
    }

    fn delete_rows(&self, path: &str, keys: &[Row], options: &DeleteOptions) -> ApiResult<()> {
        refuse_atomicity_in_a_transaction("delete_rows", options.atomicity)?;
        self.remove_rows(path, &WireRows::new("delete_rows", keys)?)
    }

    fn ping(&self) -> ApiResult<()> {
        self.runtime
            .block_on(self.transaction.ping())
            .map_err(|error| map_error("ping_transaction", error))
    }

    fn commit(self: Box<Self>) -> ApiResult<()> {
        self.finish("commit_transaction")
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
    fn the_debug_text_of_a_builder_does_not_show_the_token() {
        let builder = Client::builder("localhost:9013").token("secret-token");
        let text = format!("{builder:?}");
        assert!(!text.contains("secret-token"), "{text}");
        assert!(text.contains("has_token: true"), "{text}");
    }

    #[test]
    fn only_a_connection_failure_or_a_timeout_is_retryable() {
        let timeout = crate::Error::Timeout {
            service: "ApiService".to_owned(),
            method: "LookupRows".to_owned(),
            timeout: std::time::Duration::from_secs(1),
        };
        assert!(matches!(
            map_error("lookup_rows", timeout),
            ApiError::Timeout { operation, .. } if operation == "lookup_rows"
        ));

        let io = crate::Error::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        let mapped = map_error("lookup_rows", io);
        assert!(matches!(mapped, ApiError::Transport { .. }), "{mapped:?}");
        assert!(mapped.is_retryable());

        let wire = crate::Error::Wire(crate::wire::WireError::TrailingBytes(3));
        let mapped = map_error("lookup_rows", wire);
        assert!(
            matches!(&mapped, ApiError::Conversion { operation, .. } if operation == "lookup_rows"),
            "{mapped:?}"
        );
        assert!(mapped.to_string().starts_with("lookup_rows: "), "{mapped}");
        assert!(!mapped.is_retryable());

        let protocol =
            crate::Error::Protocol("an attachment count the request did not ask for".to_owned());
        let mapped = map_error("lookup_rows", protocol);
        assert!(matches!(mapped, ApiError::Local { .. }), "{mapped:?}");
        assert!(!mapped.is_retryable());
    }

    /// The facade owns its runtime and its transaction owns its `Client`.
    /// Thus they borrow nothing that keeps them on one thread or in one
    /// scope.
    #[test]
    fn the_facade_and_its_transaction_cross_threads() {
        fn send_sync_static<T: Send + Sync + 'static>() {}
        fn send_static<T: Send + 'static>() {}
        send_sync_static::<Client>();
        send_static::<BlockingTransaction>();
    }

    #[test]
    fn a_code_nested_in_the_answer_is_found_through_the_interface() {
        let reported = crate::error::YtError {
            code: ytsaurus_api::error::codes::GENERIC,
            message: "Error getting mount info".to_owned(),
            attributes: Vec::new(),
            inner_errors: vec![crate::error::YtError {
                code: ytsaurus_api::error::codes::RESOLVE_ERROR,
                message: "Node //tmp/t has no child".to_owned(),
                attributes: Vec::new(),
                inner_errors: Vec::new(),
            }],
        };
        let response = crate::Error::Response {
            service: "ApiService".to_owned(),
            method: "LookupRows".to_owned(),
            error: Box::new(reported),
        };
        let mapped = map_error("lookup_rows", response);
        assert_eq!(mapped.code(), Some(ytsaurus_api::error::codes::GENERIC));
        assert!(mapped.has_code(ytsaurus_api::error::codes::RESOLVE_ERROR));
        assert_eq!(mapped.codes(), [1, 500]);
    }

    #[test]
    fn the_start_options_reach_the_rpc_request() {
        let defaults = rpc_start_options(&ApiStartTransactionOptions::default());
        assert_eq!(defaults.atomicity, ytsaurus_api::Atomicity::Full);
        assert_eq!(defaults.timeout, crate::client::DEFAULT_TRANSACTION_TIMEOUT);

        let set = rpc_start_options(
            &ApiStartTransactionOptions::default()
                .with_atomicity(ytsaurus_api::Atomicity::None)
                .with_timeout(std::time::Duration::from_secs(40)),
        );
        assert_eq!(set.atomicity, ytsaurus_api::Atomicity::None);
        assert_eq!(set.timeout, std::time::Duration::from_secs(40));
    }

    #[test]
    fn lookup_columns_are_passed_through() {
        let options = LookupOptions::default()
            .with_columns(["key", "value"])
            .with_timestamp(5);
        let rpc = rpc_lookup_options(&options);
        assert_eq!(rpc.columns, ["key", "value"]);
        assert_eq!(rpc.timestamp, Some(5));
    }

    #[test]
    fn select_limit_is_an_rpc_field_and_leaves_the_query_alone() {
        let query = "* from [//tmp/t] limit 100;";
        let options = SelectOptions::default()
            .with_timestamp(99)
            .with_output_row_limit(10);

        let rpc = rpc_select_options(&options);
        assert_eq!(rpc.timestamp, Some(99));
        assert_eq!(rpc.output_row_limit, Some(10));
        assert_eq!(rpc.fail_on_incomplete_result, None);
        assert_eq!(query, "* from [//tmp/t] limit 100;");

        let cut = rpc_select_options(&options.with_fail_on_incomplete_result(false));
        assert_eq!(cut.fail_on_incomplete_result, Some(false));
    }
}
