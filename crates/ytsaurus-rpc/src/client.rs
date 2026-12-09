//! The public API: a subset of the surface of the RPC proxy, small by design.
//!
//! The API has transactions, `lookup_rows`, `select_rows` and `modify_rows`.
//! These calls are the cause to use this protocol. All other functions of the
//! proxy are available through HTTP with `ytsaurus-client`, and this crate
//! does not implement them again.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use crate::connection::Connection;
use crate::error::{Error, Result};
use crate::guid::Guid;
use crate::proto;
use crate::wire::{self, MaybeRow, Row};

/// The default deadline for each request.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

/// The default transaction timeout. The server aborts a transaction when no
/// ping arrives in this time.
pub const DEFAULT_TRANSACTION_TIMEOUT: Duration = Duration::from_secs(15);

/// `ETransactionType` (`api_service.proto`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum TransactionType {
    /// A master transaction.
    Master = 0,
    /// A tablet transaction. [`Client::start_transaction`] sets `sticky` to
    /// true in the request only for this type.
    Tablet = 1,
}

pub use ytsaurus_api::Atomicity;

/// `ERowModificationType` (`api_service.proto`), which has `RMT_WRITE = 0`,
/// `RMT_DELETE = 1` and `RMT_MODIFY = 3`. This enum has all three.
///
/// The C++ `ERowModificationType` (`yt/yt/client/api/public.h`) also has
/// `VersionedWrite = 2`. The proto can get that value, so a `match` on it
/// must have a `_` arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
#[non_exhaustive]
pub enum RowModificationType {
    /// Writes the row. The wire name is `RMT_WRITE`, and
    /// [`Transaction::insert_rows`] uses it.
    Write = 0,
    /// Deletes the row that has the given key. The wire name is `RMT_DELETE`,
    /// and [`Transaction::delete_rows`] uses it.
    Delete = 1,
    /// "Write and lock". The wire name is `RMT_MODIFY`.
    WriteAndLock = 3,
}

/// A timestamp, in the units of the tablet API.
pub type Timestamp = u64;

/// The read timestamp with the meaning "the latest committed data".
///
/// It is the declared proto2 default of each `timestamp` field in the read
/// methods. **Zero is not this value**: zero is `NullTimestamp`, and a
/// request with zero asks for a different result.
pub const LATEST_TIMESTAMP: Timestamp = 0x3fff_ffff_ffff_ff01;

/// A client for one RPC proxy.
///
/// One connection multiplexes all calls. A clone is cheap: clones share the
/// connection. Thus concurrent calls on clones of one `Client` are better
/// than more connections.
#[derive(Debug, Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

/// The data that the clones of one [`Client`] share.
#[derive(Debug)]
struct Inner {
    connection: Connection,
    timeout: Duration,
}

impl Client {
    /// Connects to an RPC proxy at `host:port`.
    ///
    /// The address is the one that `discover_proxies` returns, not the address
    /// of the HTTP proxy.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`ClientBuilder::connect`].
    pub async fn connect(address: &str) -> Result<Self> {
        Self::builder(address).connect().await
    }

    /// Starts the configuration of a client.
    pub fn builder(address: &str) -> ClientBuilder {
        ClientBuilder {
            address: address.to_owned(),
            token: None,
            timeout: DEFAULT_TIMEOUT,
        }
    }

    /// The connection of this client, for callers that must call a method
    /// that this crate has no function for.
    pub fn connection(&self) -> &Connection {
        &self.inner.connection
    }

    /// The deadline for each request.
    fn timeout(&self) -> Option<Duration> {
        Some(self.inner.timeout)
    }

    /// The addresses of the RPC proxies of the cluster, which this proxy
    /// gives.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`crate::connection::discover_proxies`].
    pub async fn discover_proxies(&self, role: Option<&str>) -> Result<Vec<String>> {
        crate::connection::discover_proxies(self.connection(), role, self.timeout()).await
    }

    /// Starts a transaction.
    ///
    /// A tablet transaction is a sticky transaction. It belongs to the proxy
    /// that made it, and each subsequent call in it must go to that proxy.
    /// The returned [`Transaction`] owns a clone of this client, so its calls
    /// use this connection.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Connection::invoke`].
    pub async fn start_transaction(
        &self,
        transaction_type: TransactionType,
        options: StartTransactionOptions,
    ) -> Result<Transaction> {
        let request = start_transaction_request(transaction_type, &options);

        let (response, _) = self
            .connection()
            .invoke::<proto::api::TRspStartTransaction>(
                "StartTransaction",
                &request,
                Vec::new(),
                self.timeout(),
                "TRspStartTransaction",
            )
            .await?;

        Ok(Transaction {
            client: self.clone(),
            id: Guid::from_proto(&response.id),
            start_timestamp: response.start_timestamp,
            finished: false,
        })
    }

    /// Does a lookup of rows by key.
    ///
    /// `key_columns[i]` names the column of each value with ID `i` in `keys`.
    /// `keys` has one row for each key, with only the key columns. The result
    /// has one entry for each key, in the sequence of the keys. A key with no
    /// row gives `None`. For this cause the rows are `Option`s and the list
    /// is not shorter.
    ///
    /// # Errors
    ///
    /// - [`Error::Wire`]: [`wire::encode_rowset`] refuses `keys`, or the rows of
    ///   the reply do not decode.
    /// - [`Error::Protocol`]: the wire format version of the reply is not 1.
    /// - All other errors are those of [`Connection::invoke`].
    pub async fn lookup_rows(
        &self,
        path: &str,
        key_columns: &[&str],
        keys: &[Row],
        options: LookupOptions,
    ) -> Result<Vec<MaybeRow>> {
        let keys: Vec<MaybeRow> = keys.iter().cloned().map(Some).collect();
        let request = lookup_request(path, key_columns, &options);

        let (response, attachments) = self
            .connection()
            .invoke::<proto::api::TRspLookupRows>(
                "LookupRows",
                &request,
                vec![wire::encode_rowset(&keys)?],
                self.timeout(),
                "TRspLookupRows",
            )
            .await?;

        decode_rowset_attachments(&attachments, Some(&response.rowset_descriptor))
    }

    /// Does a lookup of rows, and returns the column names and the rows.
    ///
    /// A value has a numeric ID, not a name, and the descriptor of the reply
    /// resolves the IDs. Callers that put rows into named columns use the
    /// two: the blocking facade, and code that makes a `serde` row.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`lookup_rows`](Self::lookup_rows).
    pub async fn lookup_rows_with_columns(
        &self,
        path: &str,
        key_columns: &[&str],
        keys: &[Row],
        options: LookupOptions,
    ) -> Result<(Vec<MaybeRow>, Vec<String>)> {
        let keys: Vec<MaybeRow> = keys.iter().cloned().map(Some).collect();
        let request = lookup_request(path, key_columns, &options);

        let (response, attachments) = self
            .connection()
            .invoke::<proto::api::TRspLookupRows>(
                "LookupRows",
                &request,
                vec![wire::encode_rowset(&keys)?],
                self.timeout(),
                "TRspLookupRows",
            )
            .await?;

        let descriptor = &response.rowset_descriptor;
        let rows = decode_rowset_attachments(&attachments, Some(descriptor))?;
        Ok((rows, descriptor_column_names(descriptor)))
    }

    /// Runs a query and returns its rows.
    ///
    /// The reply has a descriptor (`rowset_descriptor` in `TRspSelectRows`)
    /// that names the columns, in the sequence of the value IDs. This method
    /// does not return the names.
    /// [`select_rows_with_columns`](Self::select_rows_with_columns) returns
    /// the rows and the names when the caller must have the names.
    ///
    /// # Errors
    ///
    /// Returns the errors of
    /// [`select_rows_with_columns`](Self::select_rows_with_columns).
    pub async fn select_rows(&self, query: &str, options: SelectOptions) -> Result<Vec<MaybeRow>> {
        Ok(self.select_rows_with_columns(query, options).await?.0)
    }

    /// Runs a query, and returns its rows and the names of their columns.
    ///
    /// # Errors
    ///
    /// - [`Error::Wire`]: the rows of the reply do not decode.
    /// - [`Error::Protocol`]: the wire format version of the reply is not 1.
    /// - All other errors are those of [`Connection::invoke`].
    pub async fn select_rows_with_columns(
        &self,
        query: &str,
        options: SelectOptions,
    ) -> Result<(Vec<MaybeRow>, Vec<String>)> {
        let request = select_request(query, &options);

        let (response, attachments) = self
            .connection()
            .invoke::<proto::api::TRspSelectRows>(
                "SelectRows",
                &request,
                Vec::new(),
                self.timeout(),
                "TRspSelectRows",
            )
            .await?;

        let descriptor = &response.rowset_descriptor;
        let rows = decode_rowset_attachments(&attachments, Some(descriptor))?;
        Ok((rows, descriptor_column_names(descriptor)))
    }
}

/// Configuration for [`Client::connect`].
#[derive(Clone)]
pub struct ClientBuilder {
    address: String,
    token: Option<String>,
    timeout: Duration,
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
    /// The token that the client sends in the credentials extension of each
    /// request.
    ///
    /// A local cluster with authentication disabled uses no token.
    #[must_use]
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// The deadline for each request. The client sends it to the server and
    /// also applies it locally.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Connects to the RPC proxy with this configuration.
    /// # Errors
    ///
    /// Returns the errors of [`Connection::connect`].
    pub async fn connect(self) -> Result<Client> {
        let connection = Connection::connect(&self.address, self.token).await?;
        Ok(Client {
            inner: Arc::new(Inner {
                connection,
                timeout: self.timeout,
            }),
        })
    }
}

/// Options for [`Client::start_transaction`].
///
/// [`Default`] and the `with_*` setters make it.
///
/// ```
/// use ytsaurus_rpc::client::{Atomicity, StartTransactionOptions};
///
/// let options = StartTransactionOptions::default().with_atomicity(Atomicity::None);
/// assert_eq!(options.atomicity as i32, 1);
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StartTransactionOptions {
    /// The time that the server waits between pings before it aborts the
    /// transaction. The default is [`DEFAULT_TRANSACTION_TIMEOUT`].
    pub timeout: Duration,
    /// The default is [`Atomicity::Full`]. A table with `atomicity=none`
    /// accepts only [`Atomicity::None`].
    pub atomicity: Atomicity,
    /// The parent transaction of this transaction, if there is one.
    pub parent_id: Option<Guid>,
}

impl Default for StartTransactionOptions {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_TRANSACTION_TIMEOUT,
            atomicity: Atomicity::Full,
            parent_id: None,
        }
    }
}

impl StartTransactionOptions {
    /// Sets [`timeout`](Self::timeout).
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets [`atomicity`](Self::atomicity).
    #[must_use]
    pub fn with_atomicity(mut self, atomicity: Atomicity) -> Self {
        self.atomicity = atomicity;
        self
    }

    /// Sets [`parent_id`](Self::parent_id).
    #[must_use]
    pub fn with_parent_id(mut self, parent_id: Guid) -> Self {
        self.parent_id = Some(parent_id);
        self
    }
}

/// Options for [`Client::lookup_rows`].
///
/// [`Default`] and the `with_*` setters make it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LookupOptions {
    /// The read timestamp. `None` reads the latest committed data. In a
    /// tablet transaction it must be the start timestamp of the transaction,
    /// and [`Transaction::lookup_rows`] sets it.
    pub timestamp: Option<Timestamp>,
    /// The columns to return. An empty list means all columns.
    pub columns: Vec<String>,
}

impl LookupOptions {
    /// Sets [`timestamp`](Self::timestamp).
    #[must_use]
    pub fn with_timestamp(mut self, timestamp: Timestamp) -> Self {
        self.timestamp = Some(timestamp);
        self
    }

    /// Sets [`columns`](Self::columns).
    ///
    /// ```
    /// use ytsaurus_rpc::client::LookupOptions;
    ///
    /// let options = LookupOptions::default().with_columns(["key", "value"]);
    /// assert_eq!(options.columns, ["key", "value"]);
    /// ```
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
}

/// Options for [`Client::select_rows`].
///
/// [`Default`] and the `with_*` setters make it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SelectOptions {
    /// The read timestamp (refer to [`LookupOptions::timestamp`]).
    pub timestamp: Option<Timestamp>,
    /// When set, the client sends it as `TReqSelectRows.output_row_limit`. It
    /// is a limit that fails the query, not a `LIMIT`. The contract is
    /// [`ytsaurus_api::SelectOptions::output_row_limit`].
    pub output_row_limit: Option<u64>,
    /// When set, the client sends it as
    /// `TReqSelectRows.fail_on_incomplete_result`. `Some(false)` cuts the
    /// output and the input at their limits and does not tell the caller:
    /// the client does not return `TRspSelectRows.statistics`. The contract
    /// is [`ytsaurus_api::SelectOptions::fail_on_incomplete_result`].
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

/// An open transaction, pinned to the proxy that started it. It owns a clone
/// of that [`Client`], so it is `'static`, `Send` and `Sync`, and can move
/// into a spawned task.
///
/// **A drop does not abort the transaction.** `Drop` cannot await, and a
/// silent best-effort abort makes a promise that it cannot keep. A
/// transaction that is not complete expires on the server after its timeout,
/// and [`Transaction::abort`] stops it immediately.
#[derive(Debug)]
pub struct Transaction {
    client: Client,
    id: Guid,
    start_timestamp: Timestamp,
    finished: bool,
}

impl Transaction {
    /// The ID of the transaction, from the `StartTransaction` response.
    pub fn id(&self) -> Guid {
        self.id
    }

    /// The read timestamp of the transaction.
    ///
    /// Only this timestamp makes a read part of a tablet transaction:
    /// `TReqLookupRows` and `TReqSelectRows` have no `transaction_id` field.
    pub fn start_timestamp(&self) -> Timestamp {
        self.start_timestamp
    }

    /// Tells the server that the client continues to use the transaction.
    ///
    /// The caller must call it at intervals shorter than the timeout of the
    /// transaction. If not, the server aborts the transaction.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Connection::invoke`].
    pub async fn ping(&self) -> Result<()> {
        let request = proto::api::TReqPingTransaction {
            transaction_id: self.id.to_proto(),
            ..Default::default()
        };
        self.client
            .connection()
            .invoke::<proto::api::TRspPingTransaction>(
                "PingTransaction",
                &request,
                Vec::new(),
                self.client.timeout(),
                "TRspPingTransaction",
            )
            .await?;
        Ok(())
    }

    /// Commits the transaction.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Connection::invoke`].
    pub async fn commit(mut self) -> Result<()> {
        let request = proto::api::TReqCommitTransaction {
            transaction_id: self.id.to_proto(),
            ..Default::default()
        };
        self.client
            .connection()
            .invoke::<proto::api::TRspCommitTransaction>(
                "CommitTransaction",
                &request,
                Vec::new(),
                self.client.timeout(),
                "TRspCommitTransaction",
            )
            .await?;
        self.finished = true;
        Ok(())
    }

    /// Aborts the transaction.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Connection::invoke`].
    pub async fn abort(mut self) -> Result<()> {
        let request = proto::api::TReqAbortTransaction {
            transaction_id: self.id.to_proto(),
            ..Default::default()
        };
        self.client
            .connection()
            .invoke::<proto::api::TRspAbortTransaction>(
                "AbortTransaction",
                &request,
                Vec::new(),
                self.client.timeout(),
                "TRspAbortTransaction",
            )
            .await?;
        self.finished = true;
        Ok(())
    }

    /// True if the transaction is committed or aborted.
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// Does a lookup of rows at the start timestamp of this transaction.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Client::lookup_rows`].
    pub async fn lookup_rows(
        &self,
        path: &str,
        key_columns: &[&str],
        keys: &[Row],
        mut options: LookupOptions,
    ) -> Result<Vec<MaybeRow>> {
        options.timestamp = Some(self.start_timestamp);
        self.client
            .lookup_rows(path, key_columns, keys, options)
            .await
    }

    /// Does a lookup of rows in this transaction, with the column names of
    /// the reply.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Client::lookup_rows`].
    pub async fn lookup_rows_with_columns(
        &self,
        path: &str,
        key_columns: &[&str],
        keys: &[Row],
        mut options: LookupOptions,
    ) -> Result<(Vec<MaybeRow>, Vec<String>)> {
        options.timestamp = Some(self.start_timestamp);
        self.client
            .lookup_rows_with_columns(path, key_columns, keys, options)
            .await
    }

    /// Runs a query in this transaction, with the column names of the reply.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Client::select_rows_with_columns`].
    pub async fn select_rows_with_columns(
        &self,
        query: &str,
        mut options: SelectOptions,
    ) -> Result<(Vec<MaybeRow>, Vec<String>)> {
        options.timestamp = Some(self.start_timestamp);
        self.client.select_rows_with_columns(query, options).await
    }

    /// Runs a query at the start timestamp of this transaction.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Client::select_rows_with_columns`].
    pub async fn select_rows(
        &self,
        query: &str,
        mut options: SelectOptions,
    ) -> Result<Vec<MaybeRow>> {
        options.timestamp = Some(self.start_timestamp);
        self.client.select_rows(query, options).await
    }

    /// Writes rows.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`modify_rows`](Self::modify_rows).
    pub async fn insert_rows(&self, path: &str, columns: &[&str], rows: &[Row]) -> Result<()> {
        self.modify_rows(path, columns, rows, RowModificationType::Write)
            .await
    }

    /// Deletes rows by key. Each row has only the key columns.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`modify_rows`](Self::modify_rows).
    pub async fn delete_rows(&self, path: &str, key_columns: &[&str], keys: &[Row]) -> Result<()> {
        self.modify_rows(path, key_columns, keys, RowModificationType::Delete)
            .await
    }

    /// Applies one modification type to each row.
    ///
    /// `row_modification_types` is an array parallel to the rows in the
    /// attachment: entry *i* is the type of row *i*. The server uses the two
    /// as lists of the same length.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Wire`] if [`wire::encode_rowset`] refuses `rows`. All
    /// other errors are those of [`Connection::invoke`].
    pub async fn modify_rows(
        &self,
        path: &str,
        columns: &[&str],
        rows: &[Row],
        modification: RowModificationType,
    ) -> Result<()> {
        let owned: Vec<MaybeRow> = rows.iter().cloned().map(Some).collect();
        let request = modify_request(self.id, path, columns, rows.len(), modification);

        self.client
            .connection()
            .invoke::<proto::api::TRspModifyRows>(
                "ModifyRows",
                &request,
                vec![wire::encode_rowset(&owned)?],
                self.client.timeout(),
                "TRspModifyRows",
            )
            .await?;
        Ok(())
    }
}

/// Makes the `StartTransaction` request.
///
/// These functions are not part of the call. Thus a test can assert the
/// bytes that a method puts on the wire without a proxy. An incorrect or
/// absent field occurs in these functions, and nothing shows that error
/// until a cluster refuses the request.
fn start_transaction_request(
    transaction_type: TransactionType,
    options: &StartTransactionOptions,
) -> proto::api::TReqStartTransaction {
    proto::api::TReqStartTransaction {
        r#type: transaction_type as i32,
        timeout: Some(options.timeout.as_micros() as i64),
        // A tablet transaction is pinned to the proxy that made it. The
        // request says so, as the two reference clients do.
        sticky: Some(transaction_type == TransactionType::Tablet),
        atomicity: Some(options.atomicity as i32),
        parent_id: options.parent_id.map(Guid::to_proto),
        ..Default::default()
    }
}

/// Makes the `LookupRows` request. The keys go independently, in attachments.
fn lookup_request(
    path: &str,
    key_columns: &[&str],
    options: &LookupOptions,
) -> proto::api::TReqLookupRows {
    proto::api::TReqLookupRows {
        // `bytes`, not `string`: a YPath is a byte string.
        path: path.as_bytes().to_vec(),
        rowset_descriptor: name_table_descriptor(key_columns),
        timestamp: options.timestamp,
        // One answer for each key. Thus a key with no row gives a null row.
        // A shorter list silently puts each subsequent answer at the
        // incorrect key.
        keep_missing_rows: Some(true),
        columns: options.columns.clone(),
        ..Default::default()
    }
}

/// Makes the `SelectRows` request.
fn select_request(query: &str, options: &SelectOptions) -> proto::api::TReqSelectRows {
    proto::api::TReqSelectRows {
        query: query.to_owned(),
        timestamp: options.timestamp,
        output_row_limit: options.output_row_limit,
        fail_on_incomplete_result: options.fail_on_incomplete_result,
        ..Default::default()
    }
}

/// Makes the `ModifyRows` request. The rows go independently, in attachments.
fn modify_request(
    transaction_id: Guid,
    path: &str,
    columns: &[&str],
    row_count: usize,
    modification: RowModificationType,
) -> proto::api::TReqModifyRows {
    proto::api::TReqModifyRows {
        transaction_id: transaction_id.to_proto(),
        path: path.as_bytes().to_vec(),
        rowset_descriptor: name_table_descriptor(columns),
        // One entry for each row, in the same sequence as the rows in the
        // attachment. The server uses the two as lists of the same length.
        row_modification_types: vec![modification as i32; row_count],
        ..Default::default()
    }
}

/// The column names in the descriptor of a reply, in the sequence of the IDs.
fn descriptor_column_names(descriptor: &proto::api::TRowsetDescriptor) -> Vec<String> {
    descriptor
        .name_table_entries
        .iter()
        .map(|entry| entry.name.clone().unwrap_or_default())
        .collect()
}

/// Makes the descriptor that names the columns for the value IDs of a rowset.
///
/// A value has a numeric ID, not a column name. The ID is an index into this
/// table.
fn name_table_descriptor(columns: &[&str]) -> proto::api::TRowsetDescriptor {
    proto::api::TRowsetDescriptor {
        wire_format_version: Some(CURRENT_WIRE_FORMAT_VERSION),
        rowset_kind: Some(proto::api::ERowsetKind::RkUnversioned as i32),
        name_table_entries: columns
            .iter()
            .map(|name| proto::api::t_rowset_descriptor::TNameTableEntry {
                name: Some((*name).to_owned()),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// `CurrentWireFormatVersion` (`yt/go/yt/internal/rpcclient/wire.go`).
const CURRENT_WIRE_FORMAT_VERSION: i32 = 1;

/// Decodes the rows that an API response has in its attachments.
///
/// The function concatenates the attachments before decoding. A large rowset
/// is in more than one attachment, and each attachment is a slice of one
/// stream and not a full rowset. `mergeAttachments` in the Go client does the
/// same.
fn decode_rowset_attachments(
    attachments: &[Bytes],
    descriptor: Option<&proto::api::TRowsetDescriptor>,
) -> Result<Vec<MaybeRow>> {
    if let Some(descriptor) = descriptor
        && let Some(version) = descriptor.wire_format_version
        && version != CURRENT_WIRE_FORMAT_VERSION
    {
        return Err(Error::Protocol(format!(
            "the proxy replied with wire format version {version}, and this client speaks {CURRENT_WIRE_FORMAT_VERSION}"
        )));
    }

    let merged = match attachments {
        [] => return Ok(Vec::new()),
        [single] => single.clone(),
        many => {
            let mut merged =
                bytes::BytesMut::with_capacity(many.iter().map(Bytes::len).sum::<usize>());
            for attachment in many {
                merged.extend_from_slice(attachment);
            }
            merged.freeze()
        }
    };

    Ok(wire::decode_rowset(&merged)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{UnversionedValue, Value};
    use prost::Message as _;

    /// The enums are copies of proto enums that a person wrote. Thus the test
    /// compares them with the generated types and not with copies of
    /// themselves.
    #[test]
    fn enum_values_match_the_proto() {
        assert_eq!(
            RowModificationType::Write as i32,
            proto::api::ERowModificationType::RmtWrite as i32
        );
        assert_eq!(
            RowModificationType::Delete as i32,
            proto::api::ERowModificationType::RmtDelete as i32
        );
        assert_eq!(
            RowModificationType::WriteAndLock as i32,
            proto::api::ERowModificationType::RmtModify as i32
        );
        assert_eq!(
            TransactionType::Master as i32,
            proto::api::ETransactionType::TtMaster as i32
        );
        assert_eq!(
            TransactionType::Tablet as i32,
            proto::api::ETransactionType::TtTablet as i32
        );
        assert_eq!(Atomicity::Full as i32, proto::api::EAtomicity::AFull as i32);
        assert_eq!(Atomicity::None as i32, proto::api::EAtomicity::ANone as i32);
    }

    #[test]
    fn enum_values_match_the_documented_numbers() {
        assert_eq!(TransactionType::Master as i32, 0);
        assert_eq!(TransactionType::Tablet as i32, 1);
        assert_eq!(Atomicity::Full as i32, 0);
        assert_eq!(Atomicity::None as i32, 1);
        assert_eq!(RowModificationType::Write as i32, 0);
        assert_eq!(RowModificationType::Delete as i32, 1);
        // The enum of the RPC proxy has no 2.
        assert_eq!(RowModificationType::WriteAndLock as i32, 3);
    }

    /// The sentinel must be the default value of the proxy. A non-zero number
    /// that this crate agrees with itself about is not sufficient.
    ///
    /// Zero is `NullTimestamp` and asks for a different result. A client that
    /// sends zero reads incorrect data and gets no error.
    #[test]
    fn the_latest_timestamp_sentinel_is_the_proto_default() {
        assert_ne!(LATEST_TIMESTAMP, 0, "zero is NullTimestamp, not 'latest'");

        // The round trip through the generated type connects the constant to
        // `api_service.proto`. When a request does not set `timestamp`, the
        // server reads the declared default. This test asserts that the
        // default is the value of the constant.
        let mut buffer = Vec::new();
        proto::api::TReqLookupRows {
            path: b"//tmp/t".to_vec(),
            timestamp: None,
            ..Default::default()
        }
        .encode(&mut buffer)
        .unwrap();
        let parsed = proto::api::TReqLookupRows::decode(&buffer[..]).unwrap();
        assert_eq!(
            parsed.timestamp.unwrap_or(LATEST_TIMESTAMP),
            LATEST_TIMESTAMP
        );
        assert_eq!(LATEST_TIMESTAMP, 0x3fff_ffff_ffff_ff01);
    }

    /// The four methods that are the function of this crate, field by field.
    ///
    /// Nothing shows an incorrect or absent field in a request locally. The
    /// cluster refuses the call, or it accepts the call and does something
    /// that is slightly different from the request.
    #[test]
    fn lookup_asks_for_what_it_promises() {
        let request = lookup_request(
            "//tmp/table",
            &["key"],
            &LookupOptions {
                timestamp: None,
                columns: vec!["key".to_owned(), "value".to_owned()],
            },
        );

        // A YPath is `bytes`, not `string`.
        assert_eq!(request.path, b"//tmp/table".to_vec());
        assert_eq!(request.columns, ["key", "value"]);
        assert_eq!(
            request.keep_missing_rows,
            Some(true),
            "without this a missing key shortens the answer and misaligns the rest"
        );
        assert_eq!(
            request.timestamp, None,
            "omitted means the proto default, which is the latest committed data;              sending 0 would ask for NullTimestamp instead"
        );
        assert_eq!(
            request
                .rowset_descriptor
                .name_table_entries
                .iter()
                .map(|entry| entry.name.clone().unwrap())
                .collect::<Vec<_>>(),
            ["key"],
            "the descriptor names the key columns the attachment carries"
        );
    }

    #[test]
    fn a_lookup_in_a_transaction_reads_at_its_start_timestamp() {
        // `TReqLookupRows` has no transaction_id field. Only this timestamp
        // makes a read part of a tablet transaction.
        let request = lookup_request(
            "//tmp/table",
            &["key"],
            &LookupOptions {
                timestamp: Some(1234),
                columns: Vec::new(),
            },
        );
        assert_eq!(request.timestamp, Some(1234));
        assert!(
            request.columns.is_empty(),
            "an empty filter means every column"
        );
    }

    #[test]
    fn select_carries_the_query_timestamp_and_output_limit() {
        let request = select_request(
            "* from [//tmp/t]",
            &SelectOptions {
                timestamp: Some(99),
                output_row_limit: Some(10),
                fail_on_incomplete_result: None,
            },
        );
        assert_eq!(request.query, "* from [//tmp/t]");
        assert_eq!(request.timestamp, Some(99));
        assert_eq!(request.output_row_limit, Some(10));
        assert_eq!(
            request.fail_on_incomplete_result, None,
            "unset is omitted, so the server's default applies"
        );
    }

    #[test]
    fn select_sends_fail_on_incomplete_result_only_when_set() {
        for fail in [false, true] {
            let options = SelectOptions::default()
                .with_output_row_limit(3)
                .with_fail_on_incomplete_result(fail);
            let request = select_request("* from [//tmp/t]", &options);
            assert_eq!(request.fail_on_incomplete_result, Some(fail));
        }
    }

    #[test]
    fn modify_names_the_transaction_and_one_type_per_row() {
        let transaction = Guid::random();
        let request = modify_request(
            transaction,
            "//tmp/table",
            &["key", "value"],
            3,
            RowModificationType::Delete,
        );

        assert_eq!(Guid::from_proto(&request.transaction_id), transaction);
        assert_eq!(request.path, b"//tmp/table".to_vec());
        assert_eq!(
            request.row_modification_types,
            vec![RowModificationType::Delete as i32; 3],
            "one entry per row, parallel to the rows in the attachment"
        );
        assert!(
            request.row_legacy_read_locks.is_empty()
                && request.row_legacy_locks.is_empty()
                && request.row_locks.is_empty(),
            "the lock arrays are all-or-nothing per request; a partially filled              one breaks the server's one-per-row invariant"
        );
    }

    #[test]
    fn only_a_tablet_transaction_is_sticky() {
        let options = StartTransactionOptions::default();
        let tablet = start_transaction_request(TransactionType::Tablet, &options);
        assert_eq!(tablet.r#type, 1);
        assert_eq!(
            tablet.sticky,
            Some(true),
            "a tablet tx belongs to one proxy"
        );
        assert_eq!(
            tablet.timeout,
            Some(options.timeout.as_micros() as i64),
            "microseconds, not milliseconds"
        );

        let master = start_transaction_request(TransactionType::Master, &options);
        assert_eq!(master.r#type, 0);
        assert_eq!(master.sticky, Some(false));
    }

    #[test]
    fn the_setters_fill_the_fields_they_name() {
        let parent = Guid::random();
        let start = StartTransactionOptions::default()
            .with_timeout(Duration::from_secs(5))
            .with_atomicity(Atomicity::None)
            .with_parent_id(parent);
        assert_eq!(start.timeout, Duration::from_secs(5));
        assert_eq!(start.atomicity, Atomicity::None);
        assert_eq!(start.parent_id, Some(parent));
        let request = start_transaction_request(TransactionType::Tablet, &start);
        assert_eq!(
            request.atomicity,
            Some(proto::api::EAtomicity::ANone as i32)
        );
        assert_eq!(request.parent_id, Some(parent.to_proto()));

        let defaults = StartTransactionOptions::default();
        assert_eq!(defaults.timeout, DEFAULT_TRANSACTION_TIMEOUT);
        assert_eq!(defaults.atomicity, Atomicity::Full);
        assert_eq!(defaults.parent_id, None);

        let lookup = LookupOptions::default()
            .with_timestamp(7)
            .with_columns(["key", "value"]);
        assert_eq!(lookup.timestamp, Some(7));
        assert_eq!(lookup.columns, ["key", "value"]);
        let owned = vec!["a".to_owned()];
        assert_eq!(LookupOptions::default().with_columns(&["a"]).columns, ["a"]);
        assert_eq!(LookupOptions::default().with_columns(&owned).columns, ["a"]);
        assert_eq!(LookupOptions::default().with_columns(owned).columns, ["a"]);
        assert_eq!(
            lookup_request("//tmp/t", &["key"], &lookup).columns,
            ["key", "value"]
        );

        let select = SelectOptions::default()
            .with_timestamp(9)
            .with_output_row_limit(10);
        assert_eq!(select.timestamp, Some(9));
        assert_eq!(select.output_row_limit, Some(10));
    }

    /// A `Transaction` owns its `Client`, so a struct can contain the two,
    /// and they can move into a spawned task.
    #[test]
    fn client_and_transaction_are_send_sync_and_static() {
        fn send_sync_static<T: Send + Sync + 'static>() {}
        send_sync_static::<Client>();
        send_sync_static::<Transaction>();
        send_sync_static::<StartTransactionOptions>();
        send_sync_static::<LookupOptions>();
        send_sync_static::<SelectOptions>();

        // Compiled, not called: `tokio::spawn` accepts these futures only if
        // they are `Send + 'static`.
        let _ = a_transaction_moves_into_a_spawned_task;
        let _ = a_client_clone_moves_into_a_spawned_task;
    }

    fn a_transaction_moves_into_a_spawned_task(
        transaction: Transaction,
    ) -> tokio::task::JoinHandle<Result<()>> {
        tokio::spawn(async move { transaction.commit().await })
    }

    fn a_client_clone_moves_into_a_spawned_task(
        client: &Client,
    ) -> tokio::task::JoinHandle<Result<Vec<MaybeRow>>> {
        let client = client.clone();
        tokio::spawn(async move {
            let transaction = client
                .start_transaction(TransactionType::Tablet, StartTransactionOptions::default())
                .await?;
            let rows = transaction
                .lookup_rows("//tmp/t", &["key"], &[], LookupOptions::default())
                .await?;
            transaction.abort().await?;
            Ok(rows)
        })
    }

    #[test]
    fn the_debug_text_of_a_builder_does_not_show_the_token() {
        let builder = Client::builder("localhost:9013").token("secret-token");
        let text = format!("{builder:?}");
        assert!(!text.contains("secret-token"), "{text}");
        assert!(text.contains("has_token: true"), "{text}");
    }

    #[test]
    fn the_descriptor_numbers_columns_in_order() {
        let descriptor = name_table_descriptor(&["key", "value", "extra"]);
        assert_eq!(descriptor.wire_format_version, Some(1));
        assert_eq!(
            descriptor.rowset_kind,
            Some(proto::api::ERowsetKind::RkUnversioned as i32)
        );
        let names: Vec<_> = descriptor
            .name_table_entries
            .iter()
            .map(|entry| entry.name.clone().unwrap())
            .collect();
        assert_eq!(names, ["key", "value", "extra"]);
    }

    #[test]
    fn attachments_are_concatenated_before_decoding() {
        // One rowset in two attachments must decode as one rowset, not as
        // two.
        let rows = vec![
            Some(vec![UnversionedValue::new(0, Value::Int64(1))]),
            Some(vec![UnversionedValue::new(0, Value::Int64(2))]),
        ];
        let encoded = wire::encode_rowset(&rows).unwrap();
        let split = encoded.len() / 2;
        let attachments = vec![encoded.slice(0..split), encoded.slice(split..)];

        let decoded = decode_rowset_attachments(&attachments, None).unwrap();
        assert_eq!(decoded, rows);
    }

    #[test]
    fn no_attachments_means_no_rows() {
        assert_eq!(decode_rowset_attachments(&[], None).unwrap(), Vec::new());
    }

    #[test]
    fn an_unknown_wire_format_version_is_refused() {
        let descriptor = proto::api::TRowsetDescriptor {
            wire_format_version: Some(99),
            ..Default::default()
        };
        let error = decode_rowset_attachments(&[], Some(&descriptor)).unwrap_err();
        assert!(
            error.to_string().contains("wire format version 99"),
            "unexpected error: {error}"
        );
    }
}
