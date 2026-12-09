//! The error model.
//!
//! An error from the server arrives as `TError`
//! (`yt_proto/yt/core/misc/proto/error.proto`). `TError` has a code, a
//! message, an attribute dictionary and a list of inner errors. The list of
//! inner errors is the important part.
//!
//! YTsaurus nests errors deeply, and usually only the innermost error tells
//! what the cause was. The outer layers say "lookup failed" and "tablet
//! request failed", and the innermost error says "no such table". A
//! conversion of the tree to one string does not keep the diagnosis. Thus
//! [`YtError`] keeps the tree and [`YtError::find`] searches it.

use std::fmt;

use crate::guid::Guid;

/// Error codes that have a name in this crate. The values are from
/// `yt/go/yterrors/error_code.go`, which is generated from the same C++
/// headers that the proxy uses.
pub mod codes {
    /// No error. [`ResponseMessage::error`](crate::rpc::ResponseMessage::error)
    /// gives `None` for a response with this code.
    pub const OK: i32 = 0;
    /// A general error.
    pub const GENERIC: i32 = 1;
    /// The code of a cancellation.
    pub const CANCELED: i32 = 2;
    /// The work was not complete before its timeout. This is a code from the
    /// server. A deadline of this client gives
    /// [`Error::Timeout`](super::Error::Timeout).
    pub const TIMEOUT: i32 = 3;
    /// A transport error that the server reported.
    pub const TRANSPORT_ERROR: i32 = 100;
    /// The service is not available.
    pub const UNAVAILABLE: i32 = 105;
    /// The request queue is larger than its size limit.
    pub const REQUEST_QUEUE_SIZE_LIMIT_EXCEEDED: i32 = 108;
    /// An authentication error with code 109. [`AUTHENTICATION_ERROR`] is a
    /// different code.
    pub const RPC_AUTHENTICATION_ERROR: i32 = 109;
    /// A resolve error.
    pub const RESOLVE_ERROR: i32 = 500;
    /// An authentication error with code 900. [`RPC_AUTHENTICATION_ERROR`] is
    /// a different code.
    pub const AUTHENTICATION_ERROR: i32 = 900;
    /// `QueryInputRowCountLimitExceeded` in
    /// `yt/yt/client/tablet_client/public.h`: a query read more rows than the
    /// input row limit of the server.
    /// [`SelectOptions`](crate::client::SelectOptions) cannot set that limit.
    pub const QUERY_INPUT_ROW_COUNT_LIMIT_EXCEEDED: i32 = 1709;
    /// `QueryOutputRowCountLimitExceeded`: a result with more rows than
    /// [`SelectOptions::output_row_limit`](crate::client::SelectOptions::output_row_limit).
    pub const QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED: i32 = 1710;
    /// The server has no transaction with the given ID.
    pub const NO_SUCH_TRANSACTION: i32 = 11000;
}

/// An error that the server reported, with its nesting.
///
/// [`YtError::from_proto`] makes it. It is `#[non_exhaustive]`: code in a
/// different crate can read the fields, but a struct literal or an exhaustive
/// pattern there does not compile. Thus a new field is not a breaking change.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct YtError {
    /// The `code` of `TError`. The names of some codes are in [`codes`].
    pub code: i32,
    /// The `message` of `TError`. It is empty when `TError` has no message.
    pub message: String,
    /// Attribute values are YSON, as they are on the wire. The crate keeps
    /// them as bytes and does not decode them, so the values stay complete.
    pub attributes: Vec<(String, Vec<u8>)>,
    /// The `inner_errors` of `TError`, in the sequence of the wire.
    pub inner_errors: Vec<YtError>,
}

impl YtError {
    /// Reads the protobuf form and keeps the full tree.
    pub fn from_proto(proto: &crate::proto::misc::TError) -> Self {
        Self {
            code: proto.code,
            message: proto.message.clone().unwrap_or_default(),
            attributes: proto
                .attributes
                .as_ref()
                .map(|dictionary| {
                    dictionary
                        .attributes
                        .iter()
                        .map(|attribute| (attribute.key.clone(), attribute.value.clone()))
                        .collect()
                })
                .unwrap_or_default(),
            inner_errors: proto.inner_errors.iter().map(Self::from_proto).collect(),
        }
    }

    /// The first error in the tree that has this code, outermost first.
    ///
    /// The important question is usually not "what is the outer code". It is
    /// "does this error contain a `NoSuchTransaction` at some level", because
    /// the decisions about retries and reports use the inner code.
    pub fn find(&self, code: i32) -> Option<&YtError> {
        if self.code == code {
            return Some(self);
        }
        self.inner_errors.iter().find_map(|inner| inner.find(code))
    }

    /// Each code in the tree, outermost first, depth first:
    /// [`find`](Self::find) searches in this sequence.
    pub fn codes(&self) -> Vec<i32> {
        let mut codes = Vec::new();
        self.collect_codes(&mut codes);
        codes
    }

    fn collect_codes(&self, codes: &mut Vec<i32>) {
        codes.push(self.code);
        for inner in &self.inner_errors {
            inner.collect_codes(codes);
        }
    }

    /// True if this error, or an inner error at some level, has this code.
    pub fn has_code(&self, code: i32) -> bool {
        self.find(code).is_some()
    }

    /// The innermost error of the first chain of inner errors. Usually this
    /// error names the actual cause.
    pub fn innermost(&self) -> &YtError {
        let mut current = self;
        while let Some(first) = current.inner_errors.first() {
            current = first;
        }
        current
    }

    /// The value of an attribute, as raw YSON bytes.
    pub fn attribute(&self, key: &str) -> Option<&[u8]> {
        self.attributes
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.as_slice())
    }
}

impl fmt::Display for YtError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} (code {})", self.message, self.code)?;
        // The output shows the nesting as an indented tree. A reader cannot
        // read a YTsaurus error of four levels on one line, and the depth is
        // the diagnosis.
        for inner in &self.inner_errors {
            let rendered = inner.to_string();
            for line in rendered.lines() {
                write!(formatter, "\n    {line}")?;
            }
        }
        Ok(())
    }
}

impl std::error::Error for YtError {}

/// Each error that this crate can give.
///
/// A `match` on it must have a `_` arm, and a pattern on a struct variant
/// must have `..`. A subsequent version can add variants and fields.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The server sent a response, and the response was an error.
    ///
    /// Boxed: a `YtError` contains a full error tree with its attributes. An
    /// inline `YtError` makes each `Result` in the crate as large as the
    /// largest error that the crate can report.
    #[error("{service}.{method} failed: {error}")]
    #[non_exhaustive]
    Response {
        /// The RPC service of the call.
        service: String,
        /// The method of the call.
        method: String,
        /// The error tree from the header of the response.
        #[source]
        error: Box<YtError>,
    },

    /// The bytes on the connection were not a packet with a correct structure.
    #[error("bus protocol error: {0}")]
    Packet(#[from] crate::bus::packet::PacketError),

    /// The connection failed, or did not open.
    #[error("connection to {address} failed: {source}")]
    #[non_exhaustive]
    Connect {
        /// The address that the caller gave to the connect function.
        address: String,
        /// The error of the socket. Its `ErrorKind` is `TimedOut` when the
        /// handshake is not complete before the connect deadline.
        #[source]
        source: std::io::Error,
    },

    /// I/O on an open connection failed.
    #[error("connection lost: {0}")]
    Io(#[from] std::io::Error),

    /// The peer sent data with a correct structure that the protocol does not
    /// permit at this point.
    #[error("protocol violation: {0}")]
    Protocol(String),

    /// The parser could not parse a protobuf message.
    #[error("could not decode {message}: {source}")]
    #[non_exhaustive]
    Decode {
        /// The name of the protobuf message type.
        message: &'static str,
        /// The error from `prost`.
        #[source]
        source: prost::DecodeError,
    },

    /// The request was not complete before its deadline.
    #[error("{service}.{method} timed out after {timeout:?}")]
    #[non_exhaustive]
    Timeout {
        /// The RPC service of the call.
        service: String,
        /// The method of the call.
        method: String,
        /// The timeout that the caller gave for the call.
        timeout: std::time::Duration,
    },

    /// The connection closed while this request was in progress.
    #[error("connection closed with request {request_id} in flight")]
    #[non_exhaustive]
    ConnectionClosed {
        /// The request ID of the call that got this error.
        request_id: Guid,
    },

    /// The decoder could not decode a rowset.
    #[error("row wire format: {0}")]
    Wire(#[from] crate::wire::WireError),
}

impl Error {
    /// The error that the server reported, if this error came from the server.
    pub fn yt_error(&self) -> Option<&YtError> {
        match self {
            Self::Response { error, .. } => Some(error),
            _ => None,
        }
    }

    /// Makes a response error.
    pub(crate) fn response(service: &str, method: &str, error: YtError) -> Self {
        Self::Response {
            service: service.to_owned(),
            method: method.to_owned(),
            error: Box::new(error),
        }
    }

    /// True if this error contains the given YTsaurus error code at some level
    /// of its nesting.
    pub fn has_code(&self, code: i32) -> bool {
        self.yt_error().is_some_and(|error| error.has_code(code))
    }
}

/// The result type of the crate.
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto;

    /// `yt/yt/client/tablet_client/public.h:64-65` of upstream at
    /// ytsaurus/ytsaurus@b335ac7, and the same as the codes of the interface.
    #[test]
    fn the_query_limit_codes_are_upstreams() {
        assert_eq!(codes::QUERY_INPUT_ROW_COUNT_LIMIT_EXCEEDED, 1709);
        assert_eq!(codes::QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED, 1710);
        assert_eq!(
            codes::QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED,
            ytsaurus_api::error::codes::QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED
        );
        assert_eq!(
            codes::QUERY_INPUT_ROW_COUNT_LIMIT_EXCEEDED,
            ytsaurus_api::error::codes::QUERY_INPUT_ROW_COUNT_LIMIT_EXCEEDED
        );
    }

    fn proto_error(
        code: i32,
        message: &str,
        inner: Vec<proto::misc::TError>,
    ) -> proto::misc::TError {
        proto::misc::TError {
            code,
            message: Some(message.to_owned()),
            attributes: None,
            inner_errors: inner,
        }
    }

    #[test]
    fn nesting_survives_the_conversion() {
        let wire = proto_error(
            1,
            "lookup failed",
            vec![proto_error(
                1,
                "tablet request failed",
                vec![proto_error(codes::RESOLVE_ERROR, "no such table", vec![])],
            )],
        );

        let error = YtError::from_proto(&wire);
        assert_eq!(error.message, "lookup failed");
        assert_eq!(error.inner_errors.len(), 1);
        assert_eq!(error.innermost().message, "no such table");
        assert_eq!(error.innermost().code, codes::RESOLVE_ERROR);
    }

    #[test]
    fn find_reaches_an_inner_code() {
        let wire = proto_error(
            1,
            "outer",
            vec![proto_error(
                codes::NO_SUCH_TRANSACTION,
                "no such transaction",
                vec![],
            )],
        );
        let error = YtError::from_proto(&wire);

        assert!(error.has_code(codes::NO_SUCH_TRANSACTION));
        assert_eq!(
            error.find(codes::NO_SUCH_TRANSACTION).unwrap().message,
            "no such transaction"
        );
        assert!(!error.has_code(codes::TIMEOUT));
        assert!(error.find(codes::TIMEOUT).is_none());
    }

    #[test]
    fn codes_lists_the_tree_in_preorder() {
        let wire = proto_error(
            1,
            "outer",
            vec![
                proto_error(
                    2,
                    "first",
                    vec![proto_error(codes::RESOLVE_ERROR, "deepest", vec![])],
                ),
                proto_error(codes::TIMEOUT, "second", vec![]),
            ],
        );
        let error = YtError::from_proto(&wire);
        assert_eq!(error.codes(), [1, 2, codes::RESOLVE_ERROR, codes::TIMEOUT]);
        assert_eq!(
            YtError::from_proto(&proto_error(codes::GENERIC, "alone", vec![])).codes(),
            [codes::GENERIC]
        );
    }

    #[test]
    fn display_indents_the_tree() {
        let wire = proto_error(1, "outer", vec![proto_error(500, "inner", vec![])]);
        let rendered = YtError::from_proto(&wire).to_string();
        assert_eq!(rendered, "outer (code 1)\n    inner (code 500)");
    }

    #[test]
    fn attributes_are_kept_as_yson_bytes() {
        let wire = proto::misc::TError {
            code: 500,
            message: Some("no such node".to_owned()),
            attributes: Some(proto::ytree::TAttributeDictionary {
                attributes: vec![proto::ytree::TAttribute {
                    key: "path".to_owned(),
                    value: b"\x01\x0c//tmp/nope".to_vec(),
                }],
            }),
            inner_errors: vec![],
        };
        let error = YtError::from_proto(&wire);
        assert_eq!(error.attribute("path"), Some(&b"\x01\x0c//tmp/nope"[..]));
        assert_eq!(error.attribute("missing"), None);
    }

    #[test]
    fn a_missing_message_reads_as_empty() {
        let wire = proto::misc::TError {
            code: codes::GENERIC,
            message: None,
            attributes: None,
            inner_errors: vec![],
        };
        let error = YtError::from_proto(&wire);
        assert_eq!(error.code, codes::GENERIC);
        assert_eq!(error.message, "");
    }

    #[test]
    fn has_code_reaches_through_the_crate_error() {
        let error = Error::response(
            "ApiService",
            "LookupRows",
            YtError::from_proto(&proto_error(
                1,
                "outer",
                vec![proto_error(codes::NO_SUCH_TRANSACTION, "gone", vec![])],
            )),
        );
        assert!(error.has_code(codes::NO_SUCH_TRANSACTION));
        assert!(!error.has_code(codes::TIMEOUT));
        assert!(error.yt_error().is_some());
        assert!(error.to_string().contains("ApiService.LookupRows failed"));
    }
}
