//! One error type for both transports.
//!
//! The implementations have their own — `ytsaurus_client::Error` carries HTTP
//! status codes, `ytsaurus_rpc::Error` carries a nested `TError` — and neither
//! belongs in an interface the other implements. This keeps what a caller can
//! actually act on and carries the original underneath, so nothing is lost.

/// A transport's own error, kept underneath an interface error.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// A failure from either transport.
///
/// Non-exhaustive, and so is each variant: a `match` needs a `_` arm and a
/// variant pattern needs `..`, so that a transport can report a kind of
/// failure, or a field, this version does not name. Build one with the
/// constructors.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The cluster refused the request.
    ///
    /// Both transports produce the codes from the same table, so a caller can
    /// match on them without knowing which wire it is on.
    #[error("{operation} failed: {message}")]
    #[non_exhaustive]
    Cluster {
        operation: String,
        message: String,
        /// The outermost code; equal to `codes.first()` as this crate builds
        /// it.
        code: Option<i32>,
        /// Every code in the nested error, outermost first, depth first.
        codes: Vec<i32>,
        #[source]
        source: Option<BoxError>,
    },

    /// The cluster could not be reached, or the connection failed mid-request.
    #[error("{operation}: {message}")]
    #[non_exhaustive]
    Transport {
        operation: String,
        message: String,
        #[source]
        source: Option<BoxError>,
    },

    /// The request did not complete inside its deadline.
    #[error("{operation} timed out")]
    #[non_exhaustive]
    Timeout { operation: String },

    /// A value or row could not be converted between this interface's model and
    /// the transport's.
    #[error("{operation}: {message}")]
    #[non_exhaustive]
    Conversion {
        operation: String,
        message: String,
        #[source]
        source: Option<BoxError>,
    },

    /// The transport does not implement this, and says so rather than pretending.
    #[error("{transport} does not support {what}")]
    #[non_exhaustive]
    Unsupported {
        transport: crate::Transport,
        what: &'static str,
    },

    /// Refused in this process, by a local check, the client's configuration or
    /// an answer the client will not accept, rather than by the cluster or the
    /// network. The same call fails the same way again.
    #[error("{operation}: {message}")]
    #[non_exhaustive]
    Local {
        operation: String,
        message: String,
        #[source]
        source: Option<BoxError>,
    },
}

impl Error {
    /// The outermost YTsaurus error code, if the cluster reported one.
    pub fn code(&self) -> Option<i32> {
        match self {
            Self::Cluster { code, .. } => *code,
            _ => None,
        }
    }

    /// Every YTsaurus error code in the nested error, outermost first, depth
    /// first. Empty unless this is [`Error::Cluster`].
    pub fn codes(&self) -> &[i32] {
        match self {
            Self::Cluster { codes, .. } => codes,
            _ => &[],
        }
    }

    /// Whether `code` appears anywhere in the nested error.
    ///
    /// A missing table is code 1 with `RESOLVE_ERROR` (500) nested under it,
    /// so [`Error::code`] alone does not find it:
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

    /// Whether this is worth trying again.
    ///
    /// Deliberately coarse: a transport failure or a timeout may succeed on a
    /// second attempt; a refusal from the cluster generally will not, and a
    /// conversion failure or a local refusal never does. A
    /// caller that needs the real retry rules should use the transport's own
    /// client, which has them.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Transport { .. } | Self::Timeout { .. })
    }

    /// Builds a cluster refusal. `codes` is every code of the nested error,
    /// outermost first; `None` and `Some(code)` work too.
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

    /// Builds a cluster refusal that keeps the transport's own error.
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

    /// Builds a transport failure.
    pub fn transport(operation: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Transport {
            operation: operation.into(),
            message: message.into(),
            source: None,
        }
    }

    /// Builds a transport failure that keeps the transport's own error.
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

    /// Builds a timeout.
    pub fn timeout(operation: impl Into<String>) -> Self {
        Self::Timeout {
            operation: operation.into(),
        }
    }

    /// Builds a conversion failure.
    pub fn conversion(operation: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Conversion {
            operation: operation.into(),
            message: message.into(),
            source: None,
        }
    }

    /// Builds a conversion failure that keeps the underlying error.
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

    /// Builds a refusal by a transport that does not implement `what`.
    pub fn unsupported(transport: crate::Transport, what: &'static str) -> Self {
        Self::Unsupported { transport, what }
    }

    /// Builds a local refusal.
    pub fn local(operation: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Local {
            operation: operation.into(),
            message: message.into(),
            source: None,
        }
    }

    /// Builds a local refusal that keeps the transport's own error.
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
    /// operation one time.
    /// A constructor that ends in `_from` sets the message to the text of
    /// `source`.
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

/// The interface's result type.
pub type Result<T> = std::result::Result<T, Error>;

/// Error codes both transports report, for callers that match on them.
///
/// The values are YTsaurus's own, from the same table the C++ and Go clients
/// use; they do not depend on the transport.
pub mod codes {
    pub const OK: i32 = 0;
    pub const GENERIC: i32 = 1;
    pub const TIMEOUT: i32 = 3;
    pub const RESOLVE_ERROR: i32 = 500;
    pub const AUTHENTICATION_ERROR: i32 = 900;
    pub const NO_SUCH_TRANSACTION: i32 = 11000;
    /// The table is not mounted, which is the first thing to check when a
    /// dynamic-table call fails on a cluster that was just set up.
    pub const TABLET_NOT_MOUNTED: i32 = 1702;
    /// A query read more rows than the server's input row limit, which
    /// [`SelectOptions`](crate::SelectOptions) cannot set.
    pub const QUERY_INPUT_ROW_COUNT_LIMIT_EXCEEDED: i32 = 1709;
    /// A query returned more rows than
    /// [`SelectOptions::output_row_limit`](crate::SelectOptions::output_row_limit).
    pub const QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED: i32 = 1710;
}

/// Renders a chain of sources, which is where the transport's own detail lives.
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
