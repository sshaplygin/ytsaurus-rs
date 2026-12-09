//! One error type for the two transports.
//!
//! Each implementation has its own error type. `ytsaurus_client::Error` has
//! HTTP status codes, and `ytsaurus_rpc::Error` has a nested `TError`. An
//! interface that the two transports implement cannot contain one of these
//! types. This type keeps the data that a caller can use to make a decision.
//! The initial error is the source of this error, and thus the caller gets
//! all the data.

/// The error of a transport, which an interface error keeps as its source.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// An error from one of the two transports.
///
/// The enum and each variant are non-exhaustive. Thus a `match` must have a
/// `_` arm, and a variant pattern must have `..`. As a result, a transport
/// can report a type of error, or a field, that this version does not name.
/// The constructors make the values.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The cluster did not accept the request.
    ///
    /// The two transports get the codes from the same table. Thus a caller
    /// can use the codes in a `match`, and it is not necessary to know the
    /// transport.
    #[error("{operation} failed: {message}")]
    #[non_exhaustive]
    Cluster {
        /// The operation that the cluster did not accept, for example
        /// `lookup_rows`. The `Display` text starts with it.
        operation: String,
        /// The text of the error. The `Display` text shows it after the
        /// operation.
        message: String,
        /// The code at the top level. This crate makes it equal to
        /// `codes.first()`.
        code: Option<i32>,
        /// Each code in the nested error, depth first from the top level.
        codes: Vec<i32>,
        /// The error of the transport, if the error keeps one.
        #[source]
        source: Option<BoxError>,
    },

    /// No connection to the cluster was possible, or the connection had an
    /// error during the request.
    #[error("{operation}: {message}")]
    #[non_exhaustive]
    Transport {
        /// The operation that had the connection error.
        operation: String,
        /// The text of the error. The `Display` text shows it after the
        /// operation.
        message: String,
        /// The error of the transport, if the error keeps one.
        #[source]
        source: Option<BoxError>,
    },

    /// The request was not complete at its deadline.
    #[error("{operation} timed out")]
    #[non_exhaustive]
    Timeout {
        /// The operation that was not complete at its deadline.
        operation: String,
    },

    /// A value or a row did not convert between the model of this interface
    /// and the model of the transport.
    #[error("{operation}: {message}")]
    #[non_exhaustive]
    Conversion {
        /// The operation that had the value or the row.
        operation: String,
        /// The text of the error. The `Display` text shows it after the
        /// operation.
        message: String,
        /// The initial error, if the error keeps one.
        #[source]
        source: Option<BoxError>,
    },

    /// The transport does not implement this operation. The transport gives
    /// this error and does not simulate the operation.
    #[error("{transport} does not support {what}")]
    #[non_exhaustive]
    Unsupported {
        /// The transport that gave the error.
        transport: crate::Transport,
        /// The function that the transport does not implement, as text. The
        /// `Display` text ends with it.
        what: &'static str,
    },

    /// This process did not accept the request. The cause is a local check,
    /// the configuration of the client, or an answer that the client does
    /// not accept. The cause is not the cluster and not the network. The
    /// same call gives the same error again.
    #[error("{operation}: {message}")]
    #[non_exhaustive]
    Local {
        /// The operation that this process did not accept.
        operation: String,
        /// The text of the error. The `Display` text shows it after the
        /// operation.
        message: String,
        /// The error of the transport, if the error keeps one.
        #[source]
        source: Option<BoxError>,
    },
}

impl Error {
    /// The YTsaurus error code at the top level, if the cluster reported one.
    pub fn code(&self) -> Option<i32> {
        match self {
            Self::Cluster { code, .. } => *code,
            _ => None,
        }
    }

    /// Each YTsaurus error code in the nested error, depth first from the top
    /// level. The list is empty unless the error is [`Error::Cluster`].
    pub fn codes(&self) -> &[i32] {
        match self {
            Self::Cluster { codes, .. } => codes,
            _ => &[],
        }
    }

    /// Returns `true` if `code` is at a level of the nested error.
    ///
    /// A missing table gives code 1, and `RESOLVE_ERROR` (500) is nested in
    /// that error. Thus [`Error::code`] alone does not find `RESOLVE_ERROR`:
    ///
    /// ```
    /// use ytsaurus_api::{Error, error::codes};
    ///
    /// let error = Error::cluster("lookup_rows", "Error getting mount info", [1, 500]);
    /// assert_eq!(error.code(), Some(codes::GENERIC));
    /// assert!(error.has_code(codes::RESOLVE_ERROR));
    /// ```
    pub fn has_code(&self, code: i32) -> bool {
        self.codes().contains(&code)
    }

    /// Returns `true` if a second attempt can give a result.
    ///
    /// The rule is approximate by design. After a transport error or a
    /// timeout, a second attempt can give a result. After an error from the
    /// cluster, a second attempt usually gives the same error. After a
    /// conversion error or a local error, it always gives the same error. A
    /// caller for which the real retry rules are necessary can use the client
    /// of the transport, which has them.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Transport { .. } | Self::Timeout { .. })
    }

    /// Makes a cluster error. `codes` has each code of the nested error, from
    /// the top level down. `None` and `Some(code)` are also permitted.
    pub fn cluster(
        operation: impl Into<String>,
        message: impl Into<String>,
        codes: impl IntoIterator<Item = i32>,
    ) -> Self {
        let codes: Vec<i32> = codes.into_iter().collect();
        Self::Cluster {
            operation: operation.into(),
            message: message.into(),
            code: codes.first().copied(),
            codes,
            source: None,
        }
    }

    /// Makes a cluster error that keeps the error of the transport as its
    /// source.
    pub fn cluster_from(
        operation: impl Into<String>,
        codes: impl IntoIterator<Item = i32>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        let codes: Vec<i32> = codes.into_iter().collect();
        Self::Cluster {
            operation: operation.into(),
            message: source.to_string(),
            code: codes.first().copied(),
            codes,
            source: Some(Box::new(source)),
        }
    }

    /// Makes a transport error.
    pub fn transport(operation: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Transport {
            operation: operation.into(),
            message: message.into(),
            source: None,
        }
    }

    /// Makes a transport error that keeps the error of the transport as its
    /// source.
    pub fn transport_from(
        operation: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Transport {
            operation: operation.into(),
            message: source.to_string(),
            source: Some(Box::new(source)),
        }
    }

    /// Makes a timeout error.
    pub fn timeout(operation: impl Into<String>) -> Self {
        Self::Timeout {
            operation: operation.into(),
        }
    }

    /// Makes a conversion error.
    pub fn conversion(operation: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Conversion {
            operation: operation.into(),
            message: message.into(),
            source: None,
        }
    }

    /// Makes a conversion error that keeps the initial error as its source.
    pub fn conversion_from(
        operation: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Conversion {
            operation: operation.into(),
            message: source.to_string(),
            source: Some(Box::new(source)),
        }
    }

    /// Makes the error of a transport that does not implement `what`.
    pub fn unsupported(transport: crate::Transport, what: &'static str) -> Self {
        Self::Unsupported { transport, what }
    }

    /// Makes a local error.
    pub fn local(operation: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Local {
            operation: operation.into(),
            message: message.into(),
            source: None,
        }
    }

    /// Makes a local error that keeps the error of the transport as its
    /// source.
    pub fn local_from(
        operation: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Local {
            operation: operation.into(),
            message: source.to_string(),
            source: Some(Box::new(source)),
        }
    }

    /// Sets `source` as the source of this error. The message does not change.
    /// If the error has a source, this method replaces it.
    ///
    /// Use this method when the text of `source` starts with the name of the
    /// operation. Make the error with a constructor that gets a message, for
    /// example [`Error::transport`]. Then the `Display` text shows the
    /// operation one time. A constructor that ends in `_from` sets the
    /// message to the text of `source`.
    ///
    /// [`Error::Timeout`] and [`Error::Unsupported`] have no source. This
    /// method does not change them.
    ///
    /// ```
    /// use std::error::Error as _;
    /// use ytsaurus_api::Error;
    ///
    /// let source = std::io::Error::other("select_rows: connection refused");
    /// let error = Error::transport("select_rows", "connection refused").with_source(source);
    /// assert_eq!(error.to_string(), "select_rows: connection refused");
    /// assert_eq!(error.source().unwrap().to_string(), "select_rows: connection refused");
    /// ```
    #[must_use]
    pub fn with_source(mut self, source: impl std::error::Error + Send + Sync + 'static) -> Self {
        match &mut self {
            Self::Cluster { source: slot, .. }
            | Self::Transport { source: slot, .. }
            | Self::Conversion { source: slot, .. }
            | Self::Local { source: slot, .. } => *slot = Some(Box::new(source)),
            Self::Timeout { .. } | Self::Unsupported { .. } => {}
        }
        self
    }
}

/// The result type of the interface.
pub type Result<T> = std::result::Result<T, Error>;

/// Error codes that the two transports report, for callers that compare
/// them.
///
/// The values are those of YTsaurus, from the table that the C++ and Go
/// clients use. They are the same for each transport.
pub mod codes {
    /// No error.
    pub const OK: i32 = 0;
    /// An error without a code of its own. The cluster gives it for many
    /// causes, and [`Error::has_code`](crate::Error::has_code) finds a
    /// nested code that tells the cause.
    pub const GENERIC: i32 = 1;
    /// A timeout that the cluster reports, in an
    /// [`Error::Cluster`](crate::Error::Cluster).
    /// [`Error::Timeout`](crate::Error::Timeout) is for the deadline of the
    /// client and has no code.
    pub const TIMEOUT: i32 = 3;
    /// A path did not resolve. For a missing table, this code is nested in
    /// an error with code 1.
    pub const RESOLVE_ERROR: i32 = 500;
    /// An authentication error.
    pub const AUTHENTICATION_ERROR: i32 = 900;
    /// The cluster did not find the transaction of the request.
    pub const NO_SUCH_TRANSACTION: i32 = 11000;
    /// The table is not mounted. This is the first item to examine when a
    /// dynamic-table call gives an error on a new cluster.
    pub const TABLET_NOT_MOUNTED: i32 = 1702;
    /// A query read more rows than the input row limit of the server, which
    /// [`SelectOptions`](crate::SelectOptions) cannot set.
    pub const QUERY_INPUT_ROW_COUNT_LIMIT_EXCEEDED: i32 = 1709;
    /// A query returned more rows than
    /// [`SelectOptions::output_row_limit`](crate::SelectOptions::output_row_limit).
    pub const QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED: i32 = 1710;
}

/// Writes an error and its chain of sources as text. The data of the
/// transport is in the sources.
pub fn describe(error: &dyn std::error::Error) -> String {
    let mut description = error.to_string();
    let mut current = error.source();
    while let Some(cause) = current {
        description.push_str("\n  caused by: ");
        description.push_str(&cause.to_string());
        current = cause.source();
    }
    description
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("the underlying thing broke")]
    struct Underlying;

    #[test]
    fn a_cluster_refusal_keeps_its_code() {
        let error = Error::cluster("lookup_rows", "no such table", Some(codes::RESOLVE_ERROR));
        assert_eq!(error.code(), Some(codes::RESOLVE_ERROR));
        assert!(!error.is_retryable(), "a refusal will refuse again");
        assert!(error.to_string().contains("lookup_rows failed"));
    }

    #[test]
    fn a_transport_failure_is_worth_retrying() {
        let error = Error::transport_from("select_rows", Underlying);
        assert!(error.is_retryable());
        assert_eq!(error.code(), None);
    }

    #[test]
    fn a_local_refusal_is_not_worth_retrying_and_keeps_its_source() {
        let error = Error::local_from("lookup_rows", Underlying);
        assert!(!error.is_retryable(), "a local refusal will refuse again");
        assert_eq!(error.code(), None);
        assert!(
            describe(&error).contains("the underlying thing broke"),
            "{error}"
        );
    }

    #[test]
    fn the_original_error_survives_underneath() {
        let error = Error::cluster_from("insert_rows", Some(1), Underlying);
        let described = describe(&error);
        assert!(
            described.contains("the underlying thing broke"),
            "the transport's own error must not be thrown away: {described}"
        );
    }

    #[test]
    fn with_source_keeps_the_message_and_the_codes() {
        let error =
            Error::cluster("lookup_rows", "cluster error 1", [1, 500]).with_source(Underlying);
        assert_eq!(error.to_string(), "lookup_rows failed: cluster error 1");
        assert_eq!(error.code(), Some(codes::GENERIC));
        assert_eq!(error.codes(), [1, 500]);
        assert!(!error.is_retryable());
        assert!(
            describe(&error).contains("caused by: the underlying thing broke"),
            "{}",
            describe(&error)
        );

        for (error, retryable) in [
            (Error::transport("select_rows", "refused"), true),
            (Error::conversion("select_rows", "refused"), false),
            (Error::local("select_rows", "refused"), false),
        ] {
            let error = error.with_source(Underlying);
            assert_eq!(error.to_string(), "select_rows: refused");
            assert_eq!(error.is_retryable(), retryable, "{error:?}");
            let source = std::error::Error::source(&error).map(ToString::to_string);
            assert_eq!(source.as_deref(), Some("the underlying thing broke"));
        }
    }

    #[test]
    fn with_source_does_not_change_a_variant_with_no_source() {
        for error in [
            Error::timeout("select_rows"),
            Error::unsupported(crate::Transport::Http, "operations"),
        ] {
            let shown = error.to_string();
            let error = error.with_source(Underlying);
            assert_eq!(error.to_string(), shown);
            assert!(std::error::Error::source(&error).is_none(), "{error:?}");
        }
    }

    #[test]
    fn an_unsupported_operation_names_the_transport() {
        let error = Error::unsupported(crate::Transport::Rpc, "operations");
        assert_eq!(error.to_string(), "RPC does not support operations");
    }

    #[test]
    fn a_nested_code_is_found_and_the_outer_one_is_the_code() {
        let error = Error::cluster("lookup_rows", "x", [1, 1, 500]);
        assert_eq!(error.code(), Some(1));
        assert_eq!(error.codes(), [1, 1, 500]);
        assert!(error.has_code(codes::RESOLVE_ERROR));
        assert!(!error.has_code(codes::TIMEOUT));
    }

    #[test]
    fn a_cluster_refusal_without_a_code_has_none() {
        let error = Error::cluster("lookup_rows", "x", None);
        assert_eq!(error.code(), None);
        assert!(error.codes().is_empty());
        assert!(!error.has_code(codes::GENERIC));

        let error = Error::cluster_from("lookup_rows", Some(1702), Underlying);
        assert_eq!(error.codes(), [codes::TABLET_NOT_MOUNTED]);
    }

    #[test]
    fn only_a_cluster_refusal_has_codes() {
        let error = Error::transport("select_rows", "connection reset");
        assert!(error.codes().is_empty());
        assert!(error.is_retryable());
        assert!(Error::timeout("select_rows").is_retryable());
    }

    #[test]
    fn a_conversion_failure_names_its_operation() {
        let error = Error::conversion("row_to_wire", "column \"k\" is not in the name table");
        assert_eq!(
            error.to_string(),
            "row_to_wire: column \"k\" is not in the name table"
        );
        assert!(!error.is_retryable());

        let error = Error::conversion_from("Value::to_yson", Underlying);
        assert_eq!(
            error.to_string(),
            "Value::to_yson: the underlying thing broke"
        );
        assert!(describe(&error).contains("caused by: the underlying thing broke"));
    }

    #[test]
    fn a_local_refusal_can_be_built_from_a_message() {
        let error = Error::local("insert_rows", "atomicity is the transaction's");
        assert_eq!(
            error.to_string(),
            "insert_rows: atomicity is the transaction's"
        );
        assert!(!error.is_retryable());
    }
}
