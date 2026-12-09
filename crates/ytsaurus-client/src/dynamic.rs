//! Dynamic tables through HTTP API v4: `insert_rows`, `delete_rows`,
//! `select_rows` and `lookup_rows`. With these commands [`Client`]
//! implements [`ytsaurus_api::TableClient`]. Thus the caller selects the
//! transport at construction, as with `CreateClient` and `CreateRpcClient`
//! of the C++ client.
//!
//! All four are heavy in the registration table of the driver
//! (`yt/yt/client/driver/driver.cpp`). Only `select_rows` has no input, and
//! only `insert_rows` and `delete_rows` mutate. All four go to a heavy proxy
//! and the client sends them one time, as `THttpRawClient` in
//! `yt/cpp/mapreduce/http_client/raw_client.cpp` sends them
//! (`IsHeavy = true`, `RequestWithoutRetry`). Rows go as a binary YSON list
//! fragment, one map for each row, as in [`Client::write_table_rows`]. Each
//! request names the format.

use ytsaurus_api::{
    Atomicity, DeleteOptions, InsertOptions, LookupOptions, MaybeRow, Row, SelectOptions, Value,
};
use ytsaurus_yson::{Entries, YsonNode, YsonValue};

use crate::retry::Repeatable;
use crate::{Client, ClientError, Method, Result, yson_build};

/// Encodes rows as the YSON list fragment that a tabular input stream uses.
/// `command` names the request in a refusal.
fn rows_to_fragment(command: &str, rows: &[Row]) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    for row in rows {
        let value = row_to_yson(command, row)?;
        let mut serializer = ytsaurus_yson::ser::Serializer::with_buffer(buffer, true);
        // Cannot give an error: the serializer writes a `YsonValue` into a
        // `Vec`.
        serde::Serialize::serialize(&value, &mut serializer)
            .expect("a YsonValue always serializes into a Vec");
        buffer = serializer.into_output();
        buffer.push(b';');
    }
    Ok(buffer)
}

fn row_to_yson(command: &str, row: &Row) -> Result<YsonValue> {
    let entries = row
        .columns()
        .iter()
        .map(|(name, value)| {
            value_to_yson(command, name, value).map(|value| (name.as_str(), value))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(yson_build::map(entries))
}

/// Changes a column value with [`Value::to_yson_value`]. A refusal names
/// `command` and the column.
fn value_to_yson(command: &str, column: &str, value: &Value) -> Result<YsonValue> {
    value.to_yson_value().map_err(|error| ClientError::Encode {
        command: command.to_owned(),
        reason: format!("column {column:?}: {}", api_message(error)),
    })
}

/// The text of an interface error, without its operation.
fn api_message(error: ytsaurus_api::Error) -> String {
    match error {
        ytsaurus_api::Error::Conversion { message, .. } => message,
        other => other.to_string(),
    }
}

/// Decodes a YSON list fragment of maps into rows. A `#` entity is a null
/// row, and `lookup_rows` gives it for a key that it did not find. Columns
/// keep the sequence in which the proxy sends them. `command` names the
/// request in an error.
///
/// The fragment is binary YSON. But the proxy copies a value that is stored
/// as text in an `any` column into the fragment as stored. Thus text tokens
/// occur in binary rows, and the binary lexer reads the two.
fn fragment_to_rows(command: &str, body: &[u8]) -> Result<Vec<MaybeRow>> {
    let mut rows = Vec::new();
    let mut rest = body;

    loop {
        // Moves after the separators and whitespace between values.
        while let Some((first, tail)) = rest.split_first() {
            if ytsaurus_yson::is_space(*first) || *first == b';' {
                rest = tail;
            } else {
                break;
            }
        }
        if rest.is_empty() {
            break;
        }

        let scanned = ytsaurus_yson::scan::scan_value(rest, ytsaurus_yson::YsonFormat::Binary)
            .map_err(|error| ClientError::Decode {
                command: command.to_owned(),
                reason: format!("malformed row: {error}"),
            })?;
        let length = match scanned {
            ytsaurus_yson::scan::Scan::Complete { len } => len,
            ytsaurus_yson::scan::Scan::Incomplete => {
                return Err(ClientError::Decode {
                    command: command.to_owned(),
                    reason: "the row stream ended mid-value".to_owned(),
                });
            }
        };

        let parsed =
            ytsaurus_yson::parse_entries(&rest[..length], ytsaurus_yson::YsonFormat::Binary)
                .map_err(|error| ClientError::Decode {
                    command: command.to_owned(),
                    reason: format!("malformed row: {error}"),
                })?;
        rows.push(entries_to_row(parsed));
        rest = &rest[length..];
    }

    Ok(rows)
}

/// Keeps a column that occurs more than one time as one column, in its first
/// position, with its last value. Drops the attributes of the row.
fn entries_to_row(parsed: Entries) -> MaybeRow {
    match parsed {
        Entries::Map { entries, .. } => {
            let mut row = Row::new();
            for (name, value) in entries {
                let name = String::from_utf8(name)
                    .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned());
                row.set(name, Value::from_yson_value(&value));
            }
            Some(row)
        }
        Entries::Other(YsonValue {
            node: YsonNode::Entity,
            ..
        }) => None,
        // All other values are not a row. The function gives an empty row
        // and does not drop the value, so that a caller that counts answers
        // can align them with keys.
        _ => Some(Row::new()),
    }
}

impl Client {
    /// Gets rows by key through HTTP: one answer for each key, in sequence,
    /// and `None` for a key with no row.
    ///
    /// # Errors
    ///
    /// - [`ClientError::BoundTransaction`] before a request, if the client is
    ///   bound to a transaction. The proxy answers such a request with 11000.
    /// - [`ClientError::Encode`] before a request, if a key holds a
    ///   [`Value::Any`] that is not one YSON value. [`ClientError::Decode`]
    ///   if the answer is not a binary YSON list fragment.
    /// - [`ClientError::Cluster`] if the cluster refuses. The table is absent
    ///   or static (code 1) or not mounted (1702, `TABLET_NOT_MOUNTED`), or a
    ///   key does not fit the key columns
    ///   ([observed codes](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#dynamic-tables-over-http)).
    /// - [`ClientError::Transport`] if the connection gives an error or
    ///   [`Client::with_timeout`] expires. [`ClientError::Http`] for an error
    ///   that the client cannot read. [`ClientError::Config`] for `https://`
    ///   without `tls` or after a refused `YT_CA_BUNDLE`.
    ///   [`ClientError::Redirected`] for a redirect away from the origin with
    ///   a token or keys, or for more than 10 redirects.
    ///   [`ClientError::ResponseTooLarge`] for more than 512 MiB.
    ///
    /// Through [`TableClient`](ytsaurus_api::TableClient), only the errors
    /// that this client tries again are retryable. `Encode` and `Decode` are
    /// `Error::Conversion`. A refusal that will occur again is `Error::Local`.
    pub fn lookup_rows_dynamic(
        &self,
        path: &str,
        keys: &[Row],
        options: &LookupOptions,
    ) -> Result<Vec<MaybeRow>> {
        let mut params = vec![
            ("path", yson_build::string(path)),
            ("input_format", yson_build::binary_yson_format()),
            ("output_format", yson_build::binary_yson_format()),
            ("keep_missing_rows", yson_build::boolean(true)),
        ];
        if !options.columns.is_empty() {
            params.push((
                "column_names",
                yson_build::list(options.columns.iter().map(yson_build::string)),
            ));
        }
        if let Some(timestamp) = options.timestamp {
            params.push(("timestamp", yson_build::uint(timestamp)));
        }

        let keys = rows_to_fragment("lookup_rows", keys)?;
        let body = self.raw_command_with(
            Method::Put,
            "lookup_rows",
            &yson_build::map(params),
            Some(&keys),
            Repeatable::Heavy,
            None,
        )?;
        fragment_to_rows("lookup_rows", &body)
    }

    /// Runs a query through HTTP. When they are set, the client sends
    /// `options.output_row_limit` and `options.fail_on_incomplete_result` as
    /// the parameters of those names.
    ///
    /// # Errors
    ///
    /// As [`Client::lookup_rows_dynamic`], with these differences. There are
    /// no keys, so the client does no check of a [`Value::Any`] before the
    /// request and the cluster can refuse no key. The client refuses a
    /// redirect away from the origin only when a token is set.
    /// [`ClientError::Cluster`] is also for a query that does not parse, and
    /// for the two row-limit errors that the documentation of
    /// [`SelectOptions::fail_on_incomplete_result`] gives.
    pub fn select_rows_dynamic(&self, query: &str, options: &SelectOptions) -> Result<Vec<Row>> {
        let mut params = vec![
            ("query", yson_build::string(query)),
            ("output_format", yson_build::binary_yson_format()),
        ];
        if let Some(timestamp) = options.timestamp {
            params.push(("timestamp", yson_build::uint(timestamp)));
        }
        if let Some(limit) = options.output_row_limit {
            params.push(("output_row_limit", yson_build::uint(limit)));
        }
        if let Some(fail) = options.fail_on_incomplete_result {
            params.push(("fail_on_incomplete_result", yson_build::boolean(fail)));
        }

        let body = self.raw_command_with(
            Method::Get,
            "select_rows",
            &yson_build::map(params),
            None,
            Repeatable::Heavy,
            None,
        )?;
        Ok(fragment_to_rows("select_rows", &body)?
            .into_iter()
            .flatten()
            .collect())
    }

    /// Writes rows through HTTP. The client sends the request to a heavy
    /// proxy one time. The mutation cache of the master does not include a
    /// tablet write, so a retry can write two times. Each call is its own
    /// tablet transaction. Through HTTP,
    /// [`TableClient::start_transaction`](ytsaurus_api::TableClient::start_transaction)
    /// returns [`Error::Unsupported`](ytsaurus_api::Error::Unsupported).
    /// When they are set, the client sends `options.update` and
    /// `options.atomicity` as `update` and `atomicity`.
    ///
    /// # Errors
    ///
    /// As [`Client::lookup_rows_dynamic`] with `rows` in the place of keys,
    /// but the client does not decode the answer. [`ClientError::Cluster`]
    /// is also for these conditions:
    ///
    /// - A row that the schema refuses.
    /// - A table that is not mounted (code 1 at
    ///   commit, `has no mounted tablets`).
    /// - `update` on an ordered table (code
    ///   1, `Cannot use "update" mode for ordered tables`).
    /// - A write to an `atomicity=none` table without `Atomicity::None`
    ///   (code 1 at commit, `Invalid atomicity mode`).
    ///
    /// After a [`ClientError::Transport`], it is possible that the cluster
    /// applied the write.
    pub fn insert_rows_dynamic(
        &self,
        path: &str,
        rows: &[Row],
        options: &InsertOptions,
    ) -> Result<()> {
        self.modify_rows_dynamic("insert_rows", path, rows, options.update, options.atomicity)
    }

    /// Deletes rows by key through HTTP. When it is set, the client sends
    /// `options.atomicity` as `atomicity`.
    ///
    /// # Errors
    ///
    /// As [`Client::insert_rows_dynamic`], for keys. [`ClientError::Cluster`]
    /// is also for an ordered table, which has no key for a delete.
    pub fn delete_rows_dynamic(
        &self,
        path: &str,
        keys: &[Row],
        options: &DeleteOptions,
    ) -> Result<()> {
        self.modify_rows_dynamic("delete_rows", path, keys, None, options.atomicity)
    }

    /// `update` and `atomicity` are the parameters of `TInsertRowsCommand`
    /// and `TTabletWriteCommandBase` of the driver (`yt/yt/client/driver`).
    /// The client sends them only when they are set, so that the defaults of
    /// the server apply when they are not set.
    fn modify_rows_dynamic(
        &self,
        command: &str,
        path: &str,
        rows: &[Row],
        update: Option<bool>,
        atomicity: Option<Atomicity>,
    ) -> Result<()> {
        let mut params = vec![
            ("path", yson_build::string(path)),
            ("input_format", yson_build::binary_yson_format()),
        ];
        if let Some(update) = update {
            params.push(("update", yson_build::boolean(update)));
        }
        if let Some(atomicity) = atomicity {
            params.push(("atomicity", yson_build::string(atomicity_name(atomicity))));
        }
        let body = rows_to_fragment(command, rows)?;
        self.raw_command_with(
            Method::Put,
            command,
            &yson_build::map(params),
            Some(&body),
            Repeatable::Heavy,
            None,
        )?;
        Ok(())
    }
}

/// `EAtomicity` in the form of the HTTP API.
fn atomicity_name(atomicity: Atomicity) -> &'static str {
    match atomicity {
        Atomicity::Full => "full",
        Atomicity::None => "none",
    }
}

// The shared interface.

/// Changes the error of this crate into the error of the interface.
///
/// [`Error::is_retryable`](ytsaurus_api::Error::is_retryable) is true only for
/// `Transport` and `Timeout`. Thus an error goes there only when the retry
/// rules of this client ([`crate::retry::is_retriable`]) try it again:
///
/// - `Cluster` is `Cluster`, with each code of the error document when the
///   outer code fits in `i32`. An `Http` answer with no readable error is
///   `Cluster` without a code, or `Transport` for a status that this client
///   tries again.
/// - `BoundTransaction` is `Unsupported`.
/// - `Encode` (a row that the client refused before the request) and
///   `Decode` (an answer that does not decode) are `Conversion`.
/// - A `Transport` that had no time left is `Timeout`.
/// - Each other error is `Transport` when this client tries it again and
///   `Local` when it does not: `Config`, `Redirected`, `ResponseTooLarge`, a
///   refused certificate.
fn map_error(operation: &str, error: ClientError) -> ytsaurus_api::Error {
    let retriable = crate::retry::is_retriable(&error);
    // The interface's Display shows the operation, and the Display of most
    // `ClientError`s starts with `command: `. Thus each arm that keeps the
    // `ClientError` as its source removes that prefix from the message, and
    // the operation shows one time.
    match &error {
        // Callers of the interface compare YTsaurus codes for each
        // transport. The i64 of HTTP narrows to the int32 of RPC, which
        // holds the same codes.
        ClientError::Cluster { code, raw, .. } => {
            let outer = i32::try_from(*code).ok();
            let codes = crate::retry::raw_codes(raw);
            // The `code` of the interface is the first of `codes`. The
            // function uses the codes of the document only when they start
            // with the outer code.
            let codes = match (outer, codes.first()) {
                (Some(outer), Some(first)) if outer == *first => codes,
                _ => outer.into_iter().collect(),
            };
            let message = without_operation(operation, &error);
            ytsaurus_api::Error::cluster(operation, message, codes).with_source(error)
        }
        ClientError::Http { .. } if !retriable => {
            let message = without_operation(operation, &error);
            ytsaurus_api::Error::cluster(operation, message, None).with_source(error)
        }
        ClientError::BoundTransaction { .. } => ytsaurus_api::Error::unsupported(
            ytsaurus_api::Transport::Http,
            "dynamic-table calls from a client bound to a transaction; \
             use a client with none bound",
        ),
        ClientError::Encode { reason, .. } => {
            ytsaurus_api::Error::conversion(operation, format!("refused before sending: {reason}"))
        }
        ClientError::Decode { reason, .. } => ytsaurus_api::Error::conversion(
            operation,
            format!("could not decode the response: {reason}"),
        ),
        ClientError::Transport { source, .. } if matches!(**source, ureq::Error::Timeout(_)) => {
            ytsaurus_api::Error::timeout(operation)
        }
        _ if retriable => {
            let message = without_operation(operation, &error);
            ytsaurus_api::Error::transport(operation, message).with_source(error)
        }
        _ => {
            let message = without_operation(operation, &error);
            ytsaurus_api::Error::local(operation, message).with_source(error)
        }
    }
}

/// The `Display` text of `error`. If the text starts with `{operation}: `,
/// this function removes that prefix.
///
/// This function does not read the command in `error`. It is correct only
/// when the command and `operation` have the same name. Each `TableClient`
/// method in this file sends the command that has the name of its operation.
fn without_operation(operation: &str, error: &ClientError) -> String {
    let text = error.to_string();
    match text
        .strip_prefix(operation)
        .and_then(|rest| rest.strip_prefix(": "))
    {
        Some(rest) => rest.to_owned(),
        None => text,
    }
}

impl ytsaurus_api::TableClient for Client {
    fn transport(&self) -> ytsaurus_api::Transport {
        ytsaurus_api::Transport::Http
    }

    fn lookup_rows(
        &self,
        path: &str,
        keys: &[Row],
        options: &LookupOptions,
    ) -> ytsaurus_api::Result<Vec<MaybeRow>> {
        self.lookup_rows_dynamic(path, keys, options)
            .map_err(|error| map_error("lookup_rows", error))
    }

    fn select_rows(&self, query: &str, options: &SelectOptions) -> ytsaurus_api::Result<Vec<Row>> {
        self.select_rows_dynamic(query, options)
            .map_err(|error| map_error("select_rows", error))
    }

    fn insert_rows(
        &self,
        path: &str,
        rows: &[Row],
        options: &InsertOptions,
    ) -> ytsaurus_api::Result<()> {
        self.insert_rows_dynamic(path, rows, options)
            .map_err(|error| map_error("insert_rows", error))
    }

    fn delete_rows(
        &self,
        path: &str,
        keys: &[Row],
        options: &DeleteOptions,
    ) -> ytsaurus_api::Result<()> {
        self.delete_rows_dynamic(path, keys, options)
            .map_err(|error| map_error("delete_rows", error))
    }

    /// **Not available through HTTP.** A tablet transaction is sticky to the
    /// proxy that made it, and HTTP requests go to different proxies.
    /// Thus a cluster answers
    /// `Sticky transaction … is not found, this usually means
    /// that you use tablet transactions within HTTP API`. This method refuses
    /// before a request. The RPC transport is the alternative.
    /// [`insert_rows`](ytsaurus_api::TableClient::insert_rows) and
    /// [`delete_rows`](ytsaurus_api::TableClient::delete_rows) operate, each
    /// in a tablet transaction of its own.
    fn start_transaction(
        &self,
        _options: &ytsaurus_api::StartTransactionOptions,
    ) -> ytsaurus_api::Result<Box<dyn ytsaurus_api::TableTransaction + '_>> {
        Err(ytsaurus_api::Error::unsupported(
            ytsaurus_api::Transport::Http,
            "tablet transactions, which are sticky to one proxy — use the RPC transport",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ytsaurus_yson::YsonFormat;

    #[test]
    fn rows_encode_as_a_yson_list_fragment() {
        let rows = vec![
            Row::new().with("key", 1i64).with("value", "one"),
            Row::new().with("key", 2i64),
        ];
        let fragment = rows_to_fragment("insert_rows", &rows).unwrap();

        // A list fragment ends each value with a separator. Without the last
        // separator, the cluster reads the last row as not terminated. A
        // count of separators does not show this, because binary YSON also
        // uses `;` in a map. Thus the check is on the terminator and on the
        // decoded result.
        assert_eq!(fragment.last(), Some(&b';'));

        let decoded = fragment_to_rows("lookup_rows", &fragment).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(
            decoded[0].as_ref().unwrap().get("key"),
            Some(&Value::Int64(1))
        );
        assert_eq!(
            decoded[0]
                .as_ref()
                .unwrap()
                .get("value")
                .and_then(Value::as_str),
            Some("one")
        );
        assert_eq!(decoded[1].as_ref().unwrap().len(), 1);
    }

    #[test]
    fn a_null_row_survives_the_fragment() {
        // `lookup_rows` gives an entity for a key that it did not find. The
        // position must stay, or each subsequent answer aligns with an
        // incorrect key.
        let fragment = b"{key=1};#;{key=3};".to_vec();
        let rows = fragment_to_rows("lookup_rows", &fragment).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].as_ref().unwrap().get("key"), Some(&Value::Int64(1)));
        assert!(rows[1].is_none());
        assert_eq!(rows[2].as_ref().unwrap().get("key"), Some(&Value::Int64(3)));
    }

    #[test]
    fn a_text_stored_any_inside_a_binary_answer_decodes() {
        // The proxy copies an `any` value that is stored as text into its
        // binary answer with no change: binary keys, text values.
        let mut fragment = b"{\x01\x06key=\x02\x02;".to_vec();
        fragment.extend_from_slice(b"\x01\x0avalue=2;");
        fragment.extend_from_slice(b"\x01\x06doc={b=1;a=2}};");

        let rows = fragment_to_rows("lookup_rows", &fragment).unwrap();
        let row = rows[0].as_ref().unwrap();
        assert_eq!(row.get("key"), Some(&Value::Int64(1)));
        assert_eq!(row.get("value"), Some(&Value::Int64(2)));
        assert_eq!(
            row.get("doc"),
            Some(&Value::Any(
                b"{\x01\x02a=\x02\x04;\x01\x02b=\x02\x02}".to_vec()
            ))
        );
    }

    #[test]
    fn an_any_map_key_that_looks_like_an_attribute_survives_the_fragment() {
        let rows = fragment_to_rows("lookup_rows", b"{key=1;doc={\"@type\"=x;v=1}};").unwrap();
        let row = rows[0].as_ref().unwrap();
        assert_eq!(
            row.get("doc"),
            Some(&Value::Any(
                b"{\x01\x0a@type=\x01\x02x;\x01\x02v=\x02\x02}".to_vec()
            ))
        );
    }

    fn names(row: &MaybeRow) -> Vec<&str> {
        row.as_ref().unwrap().names().collect()
    }

    #[test]
    fn columns_keep_the_order_the_server_sends() {
        // As the proxy answered on a table with the schema key, z, a. A
        // lookup and `select *` give the schema sequence. `select z, a, key`
        // and a lookup with `columns` z, a, key give the requested sequence.
        let schema_order = b"{\x01\x06key=\x02\x02;\x01\x02z=\x01\x02Z;\x01\x02a=\x01\x02A};";
        let select_order = b"{\x01\x02z=\x01\x02Z;\x01\x02a=\x01\x02A;\x01\x06key=\x02\x02};";
        for (command, fragment, expected) in [
            ("lookup_rows", &schema_order[..], ["key", "z", "a"]),
            ("lookup_rows", &select_order[..], ["z", "a", "key"]),
            ("select_rows", &schema_order[..], ["key", "z", "a"]),
            ("select_rows", &select_order[..], ["z", "a", "key"]),
        ] {
            let rows = fragment_to_rows(command, fragment).unwrap();
            assert_eq!(names(&rows[0]), expected, "{command}");
            assert_eq!(
                rows[0].as_ref().unwrap().get("z").and_then(Value::as_str),
                Some("Z")
            );
        }

        let text = fragment_to_rows("select_rows", b"{z=1;a=2;key=3};#;{b=1;a=2}").unwrap();
        assert_eq!(names(&text[0]), ["z", "a", "key"]);
        assert!(text[1].is_none());
        assert_eq!(names(&text[2]), ["b", "a"]);
    }

    #[test]
    fn a_repeated_column_is_read_once_with_its_last_value() {
        let rows = fragment_to_rows("lookup_rows", b"{key=1;a=2;key=3};").unwrap();
        let row = rows[0].as_ref().unwrap();
        assert_eq!(row.len(), 2);
        assert_eq!(row.get("key"), Some(&Value::Int64(3)));
        assert_eq!(names(&rows[0]), ["key", "a"]);
    }

    #[test]
    fn a_rows_own_attributes_are_dropped_and_a_scalar_is_an_empty_row() {
        let rows = fragment_to_rows("lookup_rows", b"<x=1>{key=1;a=<y=2>3};<x=1>#;5;").unwrap();
        assert_eq!(rows.len(), 3);
        // The value of a column goes through `Value::from_yson_value`, which
        // reads a scalar with attributes as the scalar.
        assert_eq!(rows[0].as_ref().unwrap().get("a"), Some(&Value::Int64(3)));
        assert!(rows[1].is_none());
        assert!(rows[2].as_ref().unwrap().is_empty());
        assert_eq!(names(&rows[0]), ["key", "a"]);
    }

    #[test]
    fn a_column_name_that_is_not_utf8_is_replaced_not_refused() {
        let rows = fragment_to_rows("lookup_rows", b"{\x01\x02\xff=1}").unwrap();
        assert_eq!(names(&rows[0]), ["\u{fffd}"]);
    }

    #[test]
    fn a_row_nested_past_the_limit_is_refused_and_names_the_command() {
        let mut deep = b"{a=".to_vec();
        deep.extend(std::iter::repeat_n(b'[', 255));
        deep.extend(std::iter::repeat_n(b']', 255));
        deep.push(b'}');
        assert!(
            fragment_to_rows("select_rows", &deep).is_ok(),
            "256 nodes, the row's map counted"
        );

        deep.insert(3, b'[');
        deep.insert(deep.len() - 1, b']');
        let error = fragment_to_rows("select_rows", &deep).unwrap_err();
        assert!(
            matches!(&error, ClientError::Decode { command, .. } if command == "select_rows"),
            "{error:?}"
        );
    }

    #[test]
    fn a_vertical_tab_between_rows_is_whitespace() {
        let rows = fragment_to_rows("lookup_rows", b"{key=1}\x0b;{key=3}\x0b").unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].as_ref().unwrap().get("key"), Some(&Value::Int64(3)));
    }

    #[test]
    fn a_malformed_select_answer_names_select_rows() {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let served = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut head = Vec::new();
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") && stream.read(&mut byte).unwrap() == 1 {
                head.push(byte[0]);
            }
            let body = b"{\x01\x06key=\x02\x02};}";
            let mut reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\
                 Content-Type: application/x-yt-yson-binary\r\n\r\n",
                body.len()
            )
            .into_bytes();
            reply.extend_from_slice(body);
            stream.write_all(&reply).unwrap();
        });

        let client = Client::new(&format!("http://{address}"))
            .with_retries(crate::RetryPolicy::none())
            .with_timeout(std::time::Duration::from_secs(5));
        let error = client
            .select_rows_dynamic("* from [//t]", &SelectOptions::default())
            .unwrap_err();
        served.join().unwrap();
        assert!(
            matches!(&error, ClientError::Decode { command, .. } if command == "select_rows"),
            "{error:?}"
        );
        assert!(error.to_string().starts_with("select_rows: "), "{error}");
    }

    #[test]
    fn every_value_type_round_trips_through_yson() {
        let row = Row::new()
            .with("i", 1i64)
            .with("u", 2u64)
            .with("d", 1.5f64)
            .with("b", true)
            .with("s", "text")
            .with("raw", vec![0xffu8, 0x00])
            .with("n", None::<i64>);

        let fragment = rows_to_fragment("insert_rows", std::slice::from_ref(&row)).unwrap();
        let decoded = fragment_to_rows("lookup_rows", &fragment).unwrap();
        let back = decoded[0].as_ref().unwrap();

        assert_eq!(back.get("i"), Some(&Value::Int64(1)));
        assert_eq!(back.get("u"), Some(&Value::Uint64(2)));
        assert_eq!(back.get("d").and_then(Value::as_f64), Some(1.5));
        assert_eq!(back.get("b"), Some(&Value::Boolean(true)));
        assert_eq!(back.get("s").and_then(Value::as_str), Some("text"));
        assert_eq!(
            back.get("raw").and_then(Value::as_bytes),
            Some(&[0xff, 0x00][..])
        );
        assert!(back.get("n").unwrap().is_null());
    }

    #[test]
    fn an_empty_row_set_encodes_to_nothing() {
        assert!(rows_to_fragment("insert_rows", &[]).unwrap().is_empty());
        assert!(fragment_to_rows("lookup_rows", &[]).unwrap().is_empty());
    }

    #[test]
    fn any_values_are_embedded_as_yson_not_strings() {
        let any = yson_build::list([yson_build::int(1), yson_build::int(2)]);
        let bytes = ytsaurus_yson::to_vec(&any, YsonFormat::Binary).unwrap();
        let row = Row::new().with("value", Value::Any(bytes));

        let fragment = rows_to_fragment("insert_rows", &[row]).unwrap();
        let decoded = fragment_to_rows("lookup_rows", &fragment).unwrap();
        let value = decoded[0].as_ref().unwrap().get("value");

        match value {
            Some(Value::Any(bytes)) => {
                let value: YsonValue =
                    ytsaurus_yson::from_slice(bytes, YsonFormat::Binary).unwrap();
                assert!(matches!(value.node, YsonNode::List(_)));
            }
            other => panic!("the list was encoded as {other:?}, not as YSON"),
        }
    }

    #[test]
    fn any_values_accept_text_yson_too() {
        let row = Row::new().with("value", Value::Any(b"[1;2]".to_vec()));

        let fragment = rows_to_fragment("insert_rows", &[row]).unwrap();
        let decoded = fragment_to_rows("lookup_rows", &fragment).unwrap();
        assert!(matches!(
            decoded[0].as_ref().unwrap().get("value"),
            Some(Value::Any(_))
        ));
    }

    #[test]
    fn an_invalid_any_value_fails_before_the_request_is_sent() {
        let row = Row::new().with("value", Value::Any(b"not a yson value".to_vec()));
        let error = rows_to_fragment("insert_rows", &[row]).unwrap_err();
        assert!(error.to_string().contains("Value::Any"), "{error}");
    }

    #[test]
    fn a_bad_any_value_fails_lookup_insert_and_delete_before_connecting() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        // Short, so that a request that goes out stops here and not after
        // the default timeout: nothing answers on this listener.
        let client = Client::new(&format!("http://{}", listener.local_addr().unwrap()))
            .with_timeout(std::time::Duration::from_secs(1));
        let rows = [Row::new().with("key", Value::Any(b"not a yson value".to_vec()))];

        let results = [
            (
                "lookup_rows",
                client
                    .lookup_rows_dynamic("//t", &rows, &LookupOptions::default())
                    .err(),
            ),
            (
                "insert_rows",
                client
                    .insert_rows_dynamic("//t", &rows, &Default::default())
                    .err(),
            ),
            (
                "delete_rows",
                client
                    .delete_rows_dynamic("//t", &rows, &Default::default())
                    .err(),
            ),
        ];
        for (command, error) in results {
            let Some(error @ ClientError::Encode { command: named, .. }) = &error else {
                panic!("{command}: {error:?}");
            };
            assert_eq!(named, command);
            // The message says that the client refused the argument, not
            // that it read a response incorrectly.
            let message = error.to_string();
            assert!(
                message.starts_with(&format!(
                    "{command}: refused before sending: column \"key\""
                )),
                "{message}"
            );
            assert!(!message.contains("response"), "{message}");
        }

        let accepted = listener.accept().map(|_| ());
        assert!(
            matches!(&accepted, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
            "a request reached the listener: {accepted:?}"
        );
    }

    #[test]
    fn an_any_with_top_level_attributes_is_refused_before_sending() {
        for bytes in [&b"<a=1>{}"[..], b"<>[1]"] {
            let row = Row::new().with("v", Value::Any(bytes.to_vec()));
            let error = rows_to_fragment("insert_rows", &[row]).unwrap_err();
            assert!(
                matches!(&error, ClientError::Encode { command, reason }
                if command == "insert_rows"
                    && reason.starts_with(
                        "column \"v\": Value::Any has top-level attributes"
                    )),
                "{error:?}"
            );
        }
    }

    #[test]
    fn an_any_with_a_repeated_map_key_is_refused_before_sending() {
        let row = Row::new().with("v", Value::Any(b"{a=1;a=2}".to_vec()));
        let error = rows_to_fragment("insert_rows", &[row]).unwrap_err();
        assert!(
            matches!(&error, ClientError::Encode { command, reason }
                if command == "insert_rows"
                    && reason.starts_with("column \"v\": Value::Any repeats the key \"a\"")),
            "{error:?}"
        );
    }

    #[test]
    fn a_client_bound_to_a_transaction_refuses_all_four_before_connecting() {
        use ytsaurus_api::TableClient;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let client = Client::new(&format!("http://{}", listener.local_addr().unwrap()))
            .with_timeout(std::time::Duration::from_secs(1))
            .with_transaction("1-2-10001-4");
        let rows = [Row::new().with("key", 1i64)];

        let results = [
            (
                "lookup_rows",
                client
                    .lookup_rows_dynamic("//t", &rows, &LookupOptions::default())
                    .err(),
            ),
            (
                "select_rows",
                client
                    .select_rows_dynamic("* from [//t]", &SelectOptions::default())
                    .err(),
            ),
            (
                "insert_rows",
                client
                    .insert_rows_dynamic("//t", &rows, &Default::default())
                    .err(),
            ),
            (
                "delete_rows",
                client
                    .delete_rows_dynamic("//t", &rows, &Default::default())
                    .err(),
            ),
        ];
        for (command, error) in results {
            assert!(
                matches!(
                    &error,
                    Some(ClientError::BoundTransaction { command: refused, transaction })
                        if refused == command && transaction == "1-2-10001-4"
                ),
                "{command}: {error:?}"
            );
        }

        let interface: &dyn TableClient = &client;
        let results = [
            interface
                .lookup_rows("//t", &rows, &LookupOptions::default())
                .err(),
            interface
                .select_rows("* from [//t]", &SelectOptions::default())
                .err(),
            interface
                .insert_rows("//t", &rows, &Default::default())
                .err(),
            interface
                .delete_rows("//t", &rows, &Default::default())
                .err(),
        ];
        for error in results {
            assert!(
                matches!(
                    error,
                    Some(ytsaurus_api::Error::Unsupported {
                        transport: ytsaurus_api::Transport::Http,
                        ..
                    })
                ),
                "{error:?}"
            );
        }

        let accepted = listener.accept().map(|_| ());
        assert!(
            matches!(&accepted, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
            "a request reached the listener: {accepted:?}"
        );
    }

    #[test]
    fn the_interface_calls_retryable_only_what_this_client_would_retry() {
        use ytsaurus_api::Error as Api;

        let cluster = |code| ClientError::Cluster {
            command: "lookup_rows".to_owned(),
            code,
            message: "refused".to_owned(),
            raw: String::new(),
        };
        let http = |status| ClientError::Http {
            command: "lookup_rows".to_owned(),
            status,
            body: "<html>".to_owned(),
        };
        let transport = |error| ClientError::Transport {
            command: "lookup_rows".to_owned(),
            source: Box::new(error),
        };

        let mapped = map_error("lookup_rows", cluster(1702));
        assert!(matches!(mapped, Api::Cluster { .. }), "{mapped:?}");
        assert_eq!(mapped.code(), Some(1702));
        let mapped = map_error("lookup_rows", cluster(i64::from(i32::MAX) + 1));
        assert!(matches!(mapped, Api::Cluster { .. }), "{mapped:?}");
        assert_eq!(mapped.code(), None);
        assert!(mapped.codes().is_empty());

        // (error, the result of the mapping, if the interface says that the
        // error is retryable)
        let cases: Vec<(ClientError, &str, bool)> = vec![
            (http(400), "Cluster", false),
            (http(503), "Transport", true),
            (
                ClientError::Encode {
                    command: "lookup_rows".to_owned(),
                    reason: "not one YSON value".to_owned(),
                },
                "Conversion",
                false,
            ),
            (
                ClientError::Decode {
                    command: "lookup_rows".to_owned(),
                    reason: "malformed row".to_owned(),
                },
                "Conversion",
                false,
            ),
            (
                transport(ureq::Error::Timeout(ureq::Timeout::Global)),
                "Timeout",
                true,
            ),
            (
                transport(ureq::Error::Io(std::io::Error::from(
                    std::io::ErrorKind::ConnectionReset,
                ))),
                "Transport",
                true,
            ),
            (
                ClientError::Config("no tls in this build".to_owned()),
                "Local",
                false,
            ),
            (
                ClientError::ResponseTooLarge {
                    command: "lookup_rows".to_owned(),
                    limit: 1,
                },
                "Local",
                false,
            ),
            (
                ClientError::Redirected {
                    command: "lookup_rows".to_owned(),
                    status: 307,
                    location: "http://elsewhere.invalid/".to_owned(),
                    refusal: crate::error::RedirectRefusal::Credentials,
                    heavy: false,
                },
                "Local",
                false,
            ),
            (
                ClientError::BoundTransaction {
                    command: "lookup_rows".to_owned(),
                    transaction: "1-2-3-4".to_owned(),
                },
                "Unsupported",
                false,
            ),
        ];
        for (error, expected, retryable) in cases {
            let shown = format!("{error:?}");
            let mapped = map_error("lookup_rows", error);
            let variant = match &mapped {
                Api::Cluster { .. } => "Cluster",
                Api::Transport { .. } => "Transport",
                Api::Timeout { .. } => "Timeout",
                Api::Conversion { .. } => "Conversion",
                Api::Unsupported { .. } => "Unsupported",
                Api::Local { .. } => "Local",
                _ => "other",
            };
            assert_eq!(variant, expected, "{shown} -> {mapped:?}");
            assert_eq!(mapped.is_retryable(), retryable, "{shown} -> {mapped:?}");
            if expected != "Unsupported" {
                let text = mapped.to_string();
                assert_eq!(text.matches("lookup_rows").count(), 1, "{shown} -> {text}");
            }
        }
    }

    #[test]
    fn a_code_nested_in_the_error_document_is_found_through_the_interface() {
        let cluster = |code, raw: &str| ClientError::Cluster {
            command: "lookup_rows".to_owned(),
            code,
            message: "Error getting mount info".to_owned(),
            raw: raw.to_owned(),
        };
        let nested = r#"{"code":1,"message":"Error getting mount info",
            "inner_errors":[{"code":500,"message":"Node //t has no child"}]}"#;

        let mapped = map_error("lookup_rows", cluster(1, nested));
        assert_eq!(mapped.code(), Some(1));
        assert_eq!(mapped.codes(), [1, 500]);
        assert!(mapped.has_code(ytsaurus_api::error::codes::RESOLVE_ERROR));

        // A document that is not JSON does not change the outer code.
        let mapped = map_error("lookup_rows", cluster(1702, "not json"));
        assert_eq!(mapped.codes(), [1702]);

        // An outer code that does not fit stays absent, with or without
        // nested codes.
        let mapped = map_error(
            "lookup_rows",
            cluster(
                i64::from(i32::MAX) + 1,
                r#"{"code":2147483648,"inner_errors":[{"code":500}]}"#,
            ),
        );
        assert_eq!(mapped.code(), None);
        assert!(mapped.codes().is_empty());
    }

    #[test]
    fn a_conversion_failure_names_the_operation_once() {
        let error = ClientError::Encode {
            command: "insert_rows".to_owned(),
            reason: "column \"v\": Value::Any is not one YSON value".to_owned(),
        };
        let mapped = map_error("insert_rows", error);
        assert!(
            matches!(&mapped, ytsaurus_api::Error::Conversion { operation, .. } if operation == "insert_rows"),
            "{mapped:?}"
        );
        assert_eq!(
            mapped.to_string(),
            "insert_rows: refused before sending: column \"v\": Value::Any is not one YSON value"
        );
    }

    #[test]
    fn atomicity_is_spelled_as_the_http_api_spells_it() {
        assert_eq!(atomicity_name(Atomicity::Full), "full");
        assert_eq!(atomicity_name(Atomicity::None), "none");
    }
}
