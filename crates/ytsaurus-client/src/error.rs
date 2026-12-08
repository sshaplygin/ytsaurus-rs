//! The errors that the client returns.

use thiserror::Error;

use crate::jobs::JobFailure;

/// The short form of a client result.
pub type Result<T, E = ClientError> = std::result::Result<T, E>;

/// A problem in the communication with the cluster. Each variant says when
/// the client returns it.
///
/// The enum is non-exhaustive, and so is each struct variant. A `match` must
/// have a `_` arm, and a pattern of a struct variant must have `..`. The
/// cause is that the cluster can add refusals and the data that they give.
/// In a different crate, [`ClientError::decode`], [`ClientError::io`] and
/// [`ClientError::Config`] make an error.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ClientError {
    /// The client cannot make the request, or the connection gave an error.
    #[error("{command}: transport error: {source}{}", certificate_advice(.source))]
    #[non_exhaustive]
    Transport {
        /// The API command that the client tried.
        command: String,
        /// The HTTP error that caused this error.
        #[source]
        source: Box<ureq::Error>,
    },

    /// The cluster answered with an error document: the `X-YT-Error` header,
    /// or the `error` of a batch part. `code` and `message` come from the
    /// document. The message also has the innermost message of
    /// `inner_errors`. `raw` keeps the full document.
    #[error("{command}: cluster error {code}: {message}")]
    #[non_exhaustive]
    Cluster {
        /// The API command that gave the error.
        command: String,
        /// YTsaurus error code.
        code: i64,
        /// Top-level error message.
        message: String,
        /// The full error document, as the cluster returned it.
        raw: String,
    },

    /// The cluster answered with an unexpected HTTP status and with no error
    /// that the client can use.
    #[error("{command}: unexpected HTTP {status}{}", body_hint(.body))]
    #[non_exhaustive]
    Http {
        /// The API command that gave the error.
        command: String,
        /// The HTTP status of the answer.
        status: u16,
        /// The body of the answer, truncated.
        body: String,
    },

    /// The client did not accept a redirect. `refusal` says which rule
    /// applied.
    ///
    /// A control proxy answers a heavy read with a `307` to a heavy proxy on
    /// a different host
    /// ([HTTP proxy reference](https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference#return_codes)).
    /// Without `Authorization`, the result of that redirect is `Client is
    /// missing credentials` for a token that is possibly good. Thus this
    /// client goes to no host and gives the address from the proxy. The
    /// client accepts a redirect that stays on the origin of the request,
    /// and sends the credentials (refer to
    /// [Redirects](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#redirects)).
    #[error(
        "{command}: the proxy answered HTTP {status} and redirected to {location}, \
         which this client did not follow: {refusal}{}",
        redirect_advice(.heavy)
    )]
    #[non_exhaustive]
    Redirected {
        /// The API command that got the redirect.
        command: String,
        /// The redirect status of the proxy answer: `307` in practice.
        status: u16,
        /// The address of the redirect, resolved against the address of the
        /// request, so a relative `Location` also names a host. Usually a
        /// heavy proxy on a different host.
        location: String,
        /// The rule that applied to the redirect.
        refusal: RedirectRefusal,
        /// Tells if the command reads or writes a data stream. Only then
        /// does the message recommend a heavy proxy.
        heavy: bool,
    },

    /// The client refused a value of the caller before it sent a request,
    /// because it cannot encode the value into the request. Examples are a
    /// `Value::Any` that is not one YSON value, and a Skiff stream that ends
    /// in the middle of a row.
    #[error("{command}: refused before sending: {reason}")]
    #[non_exhaustive]
    Encode {
        /// The API command that the value was for.
        command: String,
        /// The problem with the value.
        reason: String,
    },

    /// The client cannot decode a response.
    #[error("{command}: could not decode the response: {reason}")]
    #[non_exhaustive]
    Decode {
        /// The API command with the response that the client cannot read.
        command: String,
        /// The cause of the error.
        reason: String,
    },

    /// A buffered response was larger than the quantity that this client
    /// holds in memory: `limit` bytes after decompression. The client
    /// refuses the response and does not truncate it. The client does not
    /// try again and does not put the cause on the host. The message names
    /// the streaming method where the command has one.
    ///
    /// This is not a [`ClientError::Decode`], which means that the client
    /// read bytes and they had an incorrect structure. `limit` is the
    /// quantity that the client holds, not the memory that the process
    /// uses. The buffer doubles as it grows, so the peak memory is more than
    /// `limit`
    /// ([Response size limits](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#response-size-limits)).
    #[error(
        "{command}: the response ran past the {} this client will hold in \
         memory{}",
        cap_size(.limit),
        streaming_advice(.command)
    )]
    #[non_exhaustive]
    ResponseTooLarge {
        /// The API command with the response that was too large.
        command: String,
        /// The limit that the response was larger than, in decoded bytes.
        limit: u64,
    },

    /// A split batch stopped before its end, and the requests before the
    /// error ran on the cluster.
    ///
    /// Returned only when [`Client::execute_batch`](crate::Client::execute_batch)
    /// split a batch that was larger than
    /// [`BatchRequest::with_max_part_size`](crate::BatchRequest::with_max_part_size)
    /// and a subsequent request gave an error for all its parts. A batch
    /// that is not split gives the error that caused this one. There is no
    /// rollback. A second run of the [`BatchRequest`](crate::BatchRequest)
    /// applies the completed parts again with new mutation IDs.
    ///
    /// `answered` holds the result of each part of each completed request,
    /// in part order. Thus the parts that the client did not try are
    /// `batch[answered.len()..]`. The answers stop there, but the effects do
    /// not: the request with the error ran its parts, and an `Err` in the
    /// answers applied nothing. Where partial application is important, a
    /// transaction or one request is the correct tool.
    #[error(
        "execute_batch: {} of {parts} parts were answered for before the batch stopped — \
         that is where the answers stop, not where the effects do: the request that failed \
         still ran its parts, and an Err among the answers applied nothing: {cause}",
        .answered.len()
    )]
    #[non_exhaustive]
    BatchInterrupted {
        /// The parts that have an answer, in part order: each part of each
        /// completed request, `Ok` and `Err` the same.
        answered: Vec<Result<ytsaurus_yson::YsonValue>>,
        /// The total number of parts in the batch.
        parts: usize,
        /// The cause that the other parts did not go.
        #[source]
        cause: Box<ClientError>,
    },

    /// A read of a local file gave an error.
    #[error("reading {path}: {source}")]
    #[non_exhaustive]
    Io {
        /// The path that the client cannot read.
        path: String,
        /// The I/O error that caused this error.
        #[source]
        source: std::io::Error,
    },

    /// An operation ended in a state that is not `completed`.
    #[error("operation {id} finished as {state}{}{}", failure_hint(.error), jobs_hint(.jobs))]
    #[non_exhaustive]
    OperationFailed {
        /// The ID of the operation.
        id: String,
        /// Its last state: `failed`, `aborted`, …
        state: String,
        /// The error document of the operation, when it has one.
        error: Option<String>,
        /// The failed jobs, with the text that they wrote. Empty if the
        /// cluster gave none, if
        /// [`Client::with_job_diagnostics`](crate::Client::with_job_diagnostics)
        /// is off, or if the client did not get them because of an error.
        jobs: Vec<JobFailure>,
    },

    /// The client stopped the upload of a binary that a cluster node cannot
    /// run.
    #[error("{path} cannot run on a cluster node: {reason}")]
    #[non_exhaustive]
    NotAWorker {
        /// The binary that the client refused.
        path: String,
        /// The problem with the binary, and the alternative.
        reason: String,
    },

    /// This client refused the command before it sent a request. The client
    /// is bound to a transaction
    /// ([`Client::with_transaction`](crate::Client::with_transaction), the
    /// client of a [`Transaction`](crate::Transaction)). The command is a
    /// dynamic-table or queue command, which cannot run in that transaction
    /// through HTTP.
    ///
    /// The proxy finds the `transaction_id` of such a command only in its
    /// sticky transactions. A master transaction from
    /// [`Client::start_transaction`](crate::Client::start_transaction) is
    /// not in them, and the proxy answers 11000
    /// ([dynamic tables through HTTP](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#dynamic-tables-over-http)).
    /// A client with no bound transaction can send the command, and each
    /// call is then its own tablet transaction. As an alternative, the
    /// parameters of [`Client::raw_command`](crate::Client::raw_command) can
    /// name a transaction.
    #[error(
        "{command}: this client is bound to transaction {transaction}, and over \
         HTTP a dynamic-table or queue command cannot run inside it: the proxy \
         looks the id up only among its sticky transactions and answers 11000. \
         Send it from a client with no transaction bound, where each call is \
         its own tablet transaction, or use the RPC transport for a tablet \
         transaction."
    )]
    #[non_exhaustive]
    BoundTransaction {
        /// The API command that the client refused.
        command: String,
        /// The transaction that the client is bound to.
        transaction: String,
    },

    /// This client refused the call. There are three causes. The environment
    /// did not give a cluster. A call or its arguments did not pass a local
    /// check before the client sent the request.
    /// [`Client::lock_waiting`](crate::Client::lock_waiting) had no time
    /// left.
    #[error("{0}")]
    Config(String),
}

/// The cause of a redirect refusal. Each variant gives the clause that is in
/// the error message.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RedirectRefusal {
    /// The request has credentials, and the redirect goes away from the
    /// origin that the credentials were for.
    #[error(
        "the request carries credentials and the redirect leaves the host they \
         were addressed to. Following it drops the `Authorization` header — \
         `ureq` does that by default — and the cluster then answers with a \
         credentials failure about a token that may be perfectly good. The \
         token was not sent to the host that answered, so start with the \
         redirect rather than with the token."
    )]
    Credentials,

    /// The request body is a stream, and the client sent a part of it
    /// (`write_table` from an iterator, `raw_command_upload`). Thus the
    /// client cannot send it again, to each address of a redirect. The
    /// client sends a body that is in memory again.
    #[error(
        "the request body is read as it is sent, so this client cannot send it \
         to the address the redirect named — a reader that has already begun \
         to drain cannot be rewound. A write that arrived carrying no rows is \
         answered much like one that succeeded, which is worse than failing. \
         Send the body from memory, or address the host you meant to reach."
    )]
    Body,

    /// The request has data, and the redirect goes away from the origin that
    /// the data was for, with or without a token. A body of zero length is
    /// not data.
    #[error(
        "the request carries data and the redirect leaves the host it was \
         addressed to. Sending it on would hand the body to a host the caller \
         never named, on the say-so of a header that arrived mid-flight. A \
         redirect that stays on the same host is followed, body and all; to \
         reach another one on purpose, ask the cluster for it and address it \
         yourself."
    )]
    Payload,

    /// The redirects did not end: more than a set number of hops is a loop.
    #[error(
        "the redirects did not end. This client follows a bounded number of \
         them and that bound was reached, which is a loop rather than a route."
    )]
    TooMany,
}

/// The advice for an `UnknownIssuer` rejection. This client trusts the
/// Mozilla bundle that is compiled in, not the store of the machine. Thus
/// the advice names `YT_CA_BUNDLE` and the `platform-verifier` feature.
///
/// [`crate::retry::settled_certificate_verdict`] finds the class, not a
/// substring: `rustls-platform-verifier` can give a retriable
/// `Other(… "UnknownIssuer …")`. `NotValidForName` gets no advice, because
/// no root store corrects a certificate for a different host.
fn certificate_advice(source: &ureq::Error) -> &'static str {
    if crate::retry::settled_certificate_verdict(source) == Some("UnknownIssuer") {
        " The chain does not end in a root this client trusts, which is the \
         Mozilla bundle compiled in and not what the machine trusts: point \
         YT_CA_BUNDLE at a PEM file of roots (the `yt` CLI reads the same \
         variable; on Linux the system bundle is usually \
         /etc/ssl/certs/ca-certificates.crt), or build with the \
         `platform-verifier` feature to trust whatever the operating system \
         does."
    } else {
        ""
    }
}

/// The sentence that only a heavy command can use (refer to
/// [`ClientError::Redirected`]).
fn redirect_advice(heavy: &bool) -> &'static str {
    if *heavy {
        " Heavy commands belong on a heavy proxy: ask the cluster for one \
         (`Client::heavy_proxy`) and address it directly."
    } else {
        ""
    }
}

/// The limit as `512 MiB (536870912 bytes)` when it is an integer number of
/// mebibytes. If not, the limit in bytes.
fn cap_size(limit: &u64) -> String {
    const MIB: u64 = 1024 * 1024;

    if *limit >= MIB && limit.is_multiple_of(MIB) {
        format!("{} MiB ({limit} bytes)", limit / MIB)
    } else {
        format!("{limit} bytes")
    }
}

/// The streaming method that has no limit, for a command that has such a
/// method (refer to [`ClientError::ResponseTooLarge`]).
fn streaming_advice(command: &str) -> &'static str {
    match command {
        // Each variant of `read_table` sends this command name.
        "read_table" => " — Client::read_table_streaming moves the same bytes without holding them",
        "read_file" => " — Client::read_file_streaming moves the same bytes without holding them",
        _ => "",
    }
}

fn body_hint(body: &str) -> String {
    if body.trim().is_empty() {
        String::new()
    } else {
        format!(": {}", body.trim())
    }
}

fn failure_hint(error: &Option<String>) -> String {
    match error {
        Some(e) if !e.trim().is_empty() => format!(": {}", e.trim()),
        _ => String::new(),
    }
}

/// Gives the failed jobs below the line of the operation. The text has more
/// than one line, so that the stderr of a job stays easy to read.
fn jobs_hint(jobs: &[JobFailure]) -> String {
    let mut out = String::new();

    for job in jobs {
        out.push_str("\n  job ");
        out.push_str(&job.id);
        if let Some(address) = &job.address {
            out.push_str(&format!(" on {address}"));
        }
        if let Some(error) = &job.error {
            out.push_str(&format!(": {}", error.trim()));
        }

        if let Some(stderr) = &job.stderr
            && !stderr.trim().is_empty()
        {
            out.push_str("\n  stderr:");
            for line in stderr.lines() {
                out.push_str("\n    ");
                out.push_str(line);
            }
        }
    }

    out
}

impl ClientError {
    /// Makes a [`ClientError::Decode`]. It is for a caller that decodes a
    /// body which this client returned without decoding (for example, the
    /// answer of [`Client::raw_command`](crate::Client::raw_command)).
    ///
    /// ```
    /// use ytsaurus_client::ClientError;
    ///
    /// let error = ClientError::decode("get_supported_features", "no \"features\" key");
    /// assert!(matches!(error, ClientError::Decode { .. }));
    /// ```
    pub fn decode(command: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::Decode {
            command: command.into(),
            reason: reason.into(),
        }
    }

    /// Makes a [`ClientError::Io`]. It is for a caller that reads a local
    /// file before a call (for example, for the MD5 that
    /// [`Client::file_from_cache`](crate::Client::file_from_cache) gets).
    pub fn io(path: impl Into<String>, source: std::io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }

    /// Makes a [`ClientError::Cluster`] from an `X-YT-Error` document, or a
    /// [`ClientError::Http`] if the document does not have the documented
    /// structure.
    pub(crate) fn from_yt_error(command: &str, status: u16, raw: &str) -> Self {
        let parsed: Option<serde_json::Value> = serde_json::from_str(raw).ok();

        match parsed {
            Some(value) => {
                let code = value
                    .get("code")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(-1);
                let message = value
                    .get("message")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("(no message)")
                    .to_owned();

                // The useful data is usually one level down.
                let message = match innermost_message(&value) {
                    Some(inner) if inner != message => format!("{message}: {inner}"),
                    _ => message,
                };

                ClientError::Cluster {
                    command: command.to_owned(),
                    code,
                    message,
                    raw: raw.to_owned(),
                }
            }
            None => ClientError::Http {
                command: command.to_owned(),
                status,
                body: truncate(raw, 400),
            },
        }
    }
}

/// Goes through `inner_errors` to the deepest message. YTsaurus usually puts
/// the real cause there.
fn innermost_message(value: &serde_json::Value) -> Option<String> {
    let inner = value.get("inner_errors")?.as_array()?;
    let first = inner.first()?;
    innermost_message(first).or_else(|| {
        first
            .get("message")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
    })
}

pub(crate) fn truncate(s: &str, limit: usize) -> String {
    if s.len() <= limit {
        return s.to_owned();
    }
    format!("{}… ({} bytes total)", prefix(s, limit), s.len())
}

/// [`truncate`] for a body that is possibly not UTF-8. The total in the text
/// is `bytes.len()`, not the length of its text.
///
/// The function changes to text only the bytes that it can show ([`head`]).
/// Thus it does not copy a large body into a `String` to show 400 bytes of
/// it. A byte that is not UTF-8 becomes the three bytes of U+FFFD and does
/// not increase the total.
pub(crate) fn truncate_bytes(bytes: &[u8], limit: usize) -> String {
    let shown = head(bytes, limit);
    if shown.whole {
        return shown.text;
    }
    format!("{}… ({} bytes total)", shown.text, bytes.len())
}

/// The start of a body as text, with a maximum of `limit` bytes.
pub(crate) struct Head {
    pub(crate) text: String,
    /// Tells if `text` is all of the body.
    pub(crate) whole: bool,
}

/// The start of `bytes` as text, with a maximum of `limit` bytes. A sequence
/// that is not UTF-8 becomes U+FFFD, and the cut is on a character boundary.
/// The function changes only the start of `bytes` to text.
pub(crate) fn head(bytes: &[u8], limit: usize) -> Head {
    // A character has a maximum of four bytes. Thus a character that starts
    // before `limit` ends in three more bytes. The function removes it fully
    // and does not change it into U+FFFD.
    let window = &bytes[..bytes.len().min(limit.saturating_add(3))];
    let text = String::from_utf8_lossy(window);
    let shown = prefix(&text, limit);

    Head {
        whole: window.len() == bytes.len() && shown.len() == text.len(),
        text: shown.to_owned(),
    }
}

/// The longest start of `s` that has a maximum of `limit` bytes and ends on
/// a character boundary.
fn prefix(s: &str, limit: usize) -> &str {
    let mut end = limit.min(s.len());
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Keeps the last `limit` bytes of `s` and says what it removed. The stderr
/// of a job puts the cause last.
pub(crate) fn tail(s: &str, limit: usize) -> String {
    if s.len() <= limit {
        return s.to_owned();
    }
    let mut start = s.len() - limit;
    while start < s.len() && !s.is_char_boundary(start) {
        start += 1;
    }
    format!(
        "… ({} bytes total, last {} shown)\n{}",
        s.len(),
        s.len() - start,
        &s[start..]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failure(jobs: Vec<JobFailure>) -> ClientError {
        ClientError::OperationFailed {
            id: "1-2-3-4".to_owned(),
            state: "failed".to_owned(),
            error: Some("Operation failed: User job failed".to_owned()),
            jobs,
        }
    }

    #[test]
    fn a_failed_operation_reports_what_the_job_printed() {
        let message = failure(vec![JobFailure {
            id: "a-b-c-d".to_owned(),
            address: Some("node.local:9012".to_owned()),
            error: Some("User job failed: Process exited with code 101".to_owned()),
            stderr: Some("boom: refusing row 7\nthread 'main' panicked".to_owned()),
        }])
        .to_string();

        assert!(
            message.contains("operation 1-2-3-4 finished as failed"),
            "{message}"
        );
        assert!(
            message.contains("job a-b-c-d on node.local:9012"),
            "{message}"
        );
        assert!(
            message.contains("Process exited with code 101"),
            "{message}"
        );
        // The function of the full feature: the text of the job itself,
        // indented below it.
        assert!(
            message.contains("\n    thread 'main' panicked"),
            "{message}"
        );
    }

    #[test]
    fn a_failure_with_no_job_information_stays_one_line() {
        let message = failure(Vec::new()).to_string();
        assert_eq!(
            message,
            "operation 1-2-3-4 finished as failed: Operation failed: User job failed"
        );
    }

    #[test]
    fn a_job_with_empty_stderr_gets_no_stderr_block() {
        let message = failure(vec![JobFailure {
            id: "a-b-c-d".to_owned(),
            address: None,
            error: None,
            stderr: Some("   \n".to_owned()),
        }])
        .to_string();

        assert!(message.ends_with("job a-b-c-d"), "{message}");
    }

    #[test]
    fn tail_keeps_the_end_and_says_how_much_it_dropped() {
        let long = format!("{}the panic", "chatter\n".repeat(100));
        let kept = tail(&long, 20);

        assert!(kept.ends_with("the panic"), "{kept}");
        assert!(
            kept.contains(&format!("{} bytes total", long.len())),
            "{kept}"
        );
        assert_eq!(tail("short", 20), "short");
    }

    #[test]
    fn tail_does_not_cut_a_character_in_half() {
        // The test cuts at each byte offset, so the cut goes through the
        // middle of multi-byte characters. The stderr of a job can contain
        // all byte values. This must not panic, and the kept text must be
        // the end of the text.
        let text = "ошибка в джобе";
        for limit in 0..=text.len() {
            let kept = tail(text, limit);
            // All the text after the "…" header, or the full text if it
            // fits.
            let suffix = kept.rsplit_once('\n').map_or(kept.as_str(), |(_, s)| s);

            assert!(text.ends_with(suffix), "limit {limit}: {kept:?}");
            assert!(suffix.len() <= limit.max(text.len()), "limit {limit}");
        }
    }

    #[test]
    fn truncate_bytes_converts_only_what_it_shows_and_quotes_the_bytes() {
        // 0xFF is not UTF-8. Each one becomes U+FFFD, which is three bytes
        // of text.
        let invalid = vec![0xFF; 4096];
        let quoted = truncate_bytes(&invalid, 400);
        let (shown, note) = quoted.split_once('…').unwrap();

        assert_eq!(shown, "\u{FFFD}".repeat(133), "{quoted}");
        assert_eq!(note, " (4096 bytes total)");

        // The function quotes in full a body that fits, with no note.
        assert_eq!(truncate_bytes(b"short", 400), "short");
        assert_eq!(truncate_bytes(&[b'a', 0xFF], 400), "a\u{FFFD}");
        // The body fits as bytes but not as text: 200 bytes that are not
        // UTF-8 are 600 bytes of text.
        assert!(truncate_bytes(&[0xFF; 200], 400).ends_with("… (200 bytes total)"));
    }

    #[test]
    fn head_cuts_a_character_whole_rather_than_replacing_it() {
        // A four-byte character at each offset across the cut.
        for pad in 0..8 {
            let mut bytes = vec![b'a'; 396 + pad];
            bytes.extend_from_slice("🦀".as_bytes());
            bytes.extend_from_slice(&[b'b'; 10]);
            let shown = head(&bytes, 400);

            assert!(!shown.whole);
            assert!(shown.text.len() <= 400, "pad {pad}");
            assert!(!shown.text.contains('\u{FFFD}'), "pad {pad}");
            let text = String::from_utf8(bytes).unwrap();
            assert!(text.starts_with(&shown.text), "pad {pad}");
        }
    }

    /// A transport error that contains the `io::Error` that `ureq` gives.
    fn transport(message: &str) -> ClientError {
        ClientError::Transport {
            command: "get".to_owned(),
            source: Box::new(ureq::Error::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                message.to_owned(),
            ))),
        }
    }

    #[test]
    fn an_untrusted_root_names_the_two_things_that_change_it() {
        // The accurate text that a cluster behind a private CA answers on
        // the first request, before YTsaurus logic runs. Alone, the text
        // does not say which roots the client used or how to change them.
        // The machine on which it occurs is usually one where `curl`
        // operates.
        let message = transport("invalid peer certificate: UnknownIssuer").to_string();

        assert!(message.contains("UnknownIssuer"), "{message}");
        assert!(message.contains("YT_CA_BUNDLE"), "{message}");
        assert!(message.contains("platform-verifier"), "{message}");
    }

    #[test]
    fn other_transport_failures_are_left_alone() {
        // A certificate that does not include the requested host is not a
        // problem of the root store. A refused connection is not a TLS
        // problem. Advice about a CA bundle for one of the two makes the
        // reader change the one part of the configuration that operates
        // correctly.
        for message in [
            "invalid peer certificate: certificate not valid for name \
             \"cluster.example.net\"",
            "connection refused",
            // A `contains` gets this case incorrect. For this cause the code
            // uses the classifier of `retry` and does not look for the word.
            // `Other(..)` is `rustls-platform-verifier`, which reports a
            // temporary condition of this machine. Examples are a revocation
            // lookup with a timeout, and a trust store that is not readable
            // for a short time. `retry` tries again for it. Only that
            // verifier gives this error, so advice to enable
            // `platform-verifier` here is advice to enable a feature that
            // is on.
            "invalid peer certificate: Other(OtherError(\"UnknownIssuer lookup failed\"))",
        ] {
            let rendered = transport(message).to_string();
            // `ureq` shows an `Error::Io` with its own `io: `, so this is
            // the full message and the client added nothing to it.
            assert_eq!(rendered, format!("get: transport error: io: {message}"));
        }
    }
}
