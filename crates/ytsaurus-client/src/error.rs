//! Errors the client can fail with.

use thiserror::Error;

use crate::jobs::JobFailure;

/// Shorthand for a client result.
pub type Result<T, E = ClientError> = std::result::Result<T, E>;

/// Something went wrong talking to the cluster. Each variant says when it is
/// returned.
///
/// Non-exhaustive, and so is each struct variant: a `match` needs a `_` arm and
/// a struct-variant pattern needs `..`, since the ways a cluster can refuse,
/// and what they report, are the cluster's to add. Outside this crate, build
/// one with [`ClientError::decode`], [`ClientError::io`] or
/// [`ClientError::Config`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ClientError {
    /// The request could not be made, or the connection failed.
    #[error("{command}: transport error: {source}{}", certificate_advice(.source))]
    #[non_exhaustive]
    Transport {
        /// The API command being attempted.
        command: String,
        /// The underlying HTTP error.
        #[source]
        source: Box<ureq::Error>,
    },

    /// The cluster answered with an error document: the `X-YT-Error` header,
    /// or a batch part's `error`. `code` and `message` are lifted out of it,
    /// the message joined with the innermost of `inner_errors`; `raw` keeps it
    /// whole.
    #[error("{command}: cluster error {code}: {message}")]
    #[non_exhaustive]
    Cluster {
        /// The API command that failed.
        command: String,
        /// YTsaurus error code.
        code: i64,
        /// Top-level error message.
        message: String,
        /// The full error document, as returned.
        raw: String,
    },

    /// The cluster answered with an unexpected HTTP status and no usable error.
    #[error("{command}: unexpected HTTP {status}{}", body_hint(.body))]
    #[non_exhaustive]
    Http {
        /// The API command that failed.
        command: String,
        /// The HTTP status returned.
        status: u16,
        /// Whatever body came back, truncated.
        body: String,
    },

    /// A redirect was refused rather than followed; `refusal` says which rule
    /// it met.
    ///
    /// A control proxy answers a heavy read with a cross-host `307` to a data
    /// proxy ([HTTP proxy reference](https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference#return_codes)).
    /// Followed without `Authorization`, it ends in `Client is missing
    /// credentials` about a token that may be fine, so this client goes nowhere
    /// and says where the proxy pointed. A redirect that stays on the request's
    /// origin is followed, credentials and all. See [Redirects](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#redirects).
    #[error(
        "{command}: the proxy answered HTTP {status} and redirected to {location}, \
         which this client did not follow: {refusal}{}",
        redirect_advice(.heavy)
    )]
    #[non_exhaustive]
    Redirected {
        /// The API command that was redirected.
        command: String,
        /// The redirect status the proxy answered with — `307` in practice.
        status: u16,
        /// Where it pointed, resolved against the address the request went to,
        /// so a relative `Location` still names a host. Usually a data proxy on
        /// a different one.
        location: String,
        /// Which rule the redirect met.
        refusal: RedirectRefusal,
        /// Whether the command reads or writes a data stream; only then does the
        /// message advise a heavy proxy.
        heavy: bool,
    },

    /// A caller's value was refused before anything was sent: it cannot be
    /// encoded into the request, such as a `Value::Any` that is not one YSON
    /// value or a Skiff stream that ends mid-row.
    #[error("{command}: refused before sending: {reason}")]
    #[non_exhaustive]
    Encode {
        /// The API command the value was meant for.
        command: String,
        /// What is wrong with the value.
        reason: String,
    },

    /// A response could not be decoded.
    #[error("{command}: could not decode the response: {reason}")]
    #[non_exhaustive]
    Decode {
        /// The API command whose response was unreadable.
        command: String,
        /// What went wrong.
        reason: String,
    },

    /// A buffered response ran past what this client will hold in memory,
    /// `limit` bytes after decompression. Refused rather than truncated, and
    /// never retried or blamed on the host; the message names the streaming
    /// method where the command has one.
    ///
    /// Not a [`ClientError::Decode`], which means bytes were read and had the
    /// wrong shape. `limit` is what is held, not what the process needs: the
    /// buffer grows by doubling, so peak residency runs above it
    /// ([Response size limits](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#response-size-limits)).
    #[error(
        "{command}: the response ran past the {} this client will hold in \
         memory{}",
        cap_size(.limit),
        streaming_advice(.command)
    )]
    #[non_exhaustive]
    ResponseTooLarge {
        /// The API command whose response was too large.
        command: String,
        /// The ceiling it ran past, in decoded bytes.
        limit: u64,
    },

    /// A split batch stopped part of the way through, and the requests before
    /// the failure have already run on the cluster.
    ///
    /// Returned only when [`Client::execute_batch`](crate::Client::execute_batch)
    /// split a batch larger than
    /// [`BatchRequest::with_max_part_size`](crate::BatchRequest::with_max_part_size)
    /// and a later request failed wholesale; an unsplit batch fails with the
    /// underlying error. There is no rollback, and re-running the
    /// [`BatchRequest`](crate::BatchRequest) applies the landed parts again
    /// under fresh mutation ids.
    ///
    /// `answered` holds the per-part results of every completed request, in
    /// part order, so the parts never attempted are `batch[answered.len()..]`.
    /// That is where the answers stop, not the effects: the failed request
    /// still ran its parts, and an `Err` among the answers applied nothing. Use
    /// a transaction, or one request, where partial application matters.
    #[error(
        "execute_batch: {} of {parts} parts were answered for before the batch stopped — \
         that is where the answers stop, not where the effects do: the request that failed \
         still ran its parts, and an Err among the answers applied nothing: {cause}",
        .answered.len()
    )]
    #[non_exhaustive]
    BatchInterrupted {
        /// The parts already answered, in part order — every part of every
        /// request that completed, `Ok` and `Err` alike.
        answered: Vec<Result<ytsaurus_yson::YsonValue>>,
        /// How many parts the batch held in all.
        parts: usize,
        /// Why the rest never went.
        #[source]
        cause: Box<ClientError>,
    },

    /// Reading a local file failed.
    #[error("reading {path}: {source}")]
    #[non_exhaustive]
    Io {
        /// The path that could not be read.
        path: String,
        /// The underlying I/O error.
        #[source]
        source: std::io::Error,
    },

    /// An operation finished in a state other than `completed`.
    #[error("operation {id} finished as {state}{}{}", failure_hint(.error), jobs_hint(.jobs))]
    #[non_exhaustive]
    OperationFailed {
        /// The operation's ID.
        id: String,
        /// Its terminal state — `failed`, `aborted`, …
        state: String,
        /// The operation's error document, when it has one.
        error: Option<String>,
        /// The failed jobs, with what they printed. Empty if none were reported,
        /// if [`Client::with_job_diagnostics`](crate::Client::with_job_diagnostics)
        /// is off, or if fetching them failed.
        jobs: Vec<JobFailure>,
    },

    /// A binary that a cluster node could not run was about to be uploaded.
    #[error("{path} cannot run on a cluster node: {reason}")]
    #[non_exhaustive]
    NotAWorker {
        /// The binary that was refused.
        path: String,
        /// What is wrong with it, and what to do instead.
        reason: String,
    },

    /// Refused by this client before anything was sent: the client is bound to
    /// a transaction ([`Client::with_transaction`](crate::Client::with_transaction),
    /// a [`Transaction`](crate::Transaction)'s client), and the command is a
    /// dynamic-table or queue command, which cannot run inside it over HTTP.
    ///
    /// The proxy looks such a command's `transaction_id` up only among its
    /// sticky transactions, which a master transaction from
    /// [`Client::start_transaction`](crate::Client::start_transaction) is never
    /// in, and answers 11000
    /// ([dynamic tables over HTTP](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#dynamic-tables-over-http)).
    /// Send it from a client with no transaction bound, where each call is its
    /// own tablet transaction, or name a transaction in the parameters of
    /// [`Client::raw_command`](crate::Client::raw_command).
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
        /// The API command that was refused.
        command: String,
        /// The transaction the client is bound to.
        transaction: String,
    },

    /// Refused by this client: the environment did not describe a cluster, a
    /// call or its arguments failed a local check before the request was sent,
    /// or [`Client::lock_waiting`](crate::Client::lock_waiting) ran out of time.
    #[error("{0}")]
    Config(String),
}

/// Why a redirect was refused. Each variant renders the clause the error
/// message carries.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RedirectRefusal {
    /// The request carries credentials, and the redirect leaves the origin they
    /// were addressed to.
    #[error(
        "the request carries credentials and the redirect leaves the host they \
         were addressed to. Following it drops the `Authorization` header — \
         `ureq` does that by default — and the cluster then answers with a \
         credentials failure about a token that may be perfectly good. The \
         token was not sent to the host that answered, so start with the \
         redirect rather than with the token."
    )]
    Credentials,

    /// The request body is a stream already partly sent (`write_table` from an
    /// iterator, `raw_command_upload`), so it cannot be sent again, wherever the
    /// redirect points. A body held in memory is resent.
    #[error(
        "the request body is read as it is sent, so this client cannot send it \
         to the address the redirect named — a reader that has already begun \
         to drain cannot be rewound. A write that arrived carrying no rows is \
         answered much like one that succeeded, which is worse than failing. \
         Send the body from memory, or address the host you meant to reach."
    )]
    Body,

    /// The request carries data, and the redirect leaves the origin it was
    /// addressed to, token or not. A zero-length body is not data.
    #[error(
        "the request carries data and the redirect leaves the host it was \
         addressed to. Sending it on would hand the body to a host the caller \
         never named, on the say-so of a header that arrived mid-flight. A \
         redirect that stays on the same host is followed, body and all; to \
         reach another one on purpose, ask the cluster for it and address it \
         yourself."
    )]
    Payload,

    /// The redirects did not end: past a bounded number of hops it is a loop.
    #[error(
        "the redirects did not end. This client follows a bounded number of \
         them and that bound was reached, which is a loop rather than a route."
    )]
    TooMany,
}

/// The advice an `UnknownIssuer` rejection needs: this client trusts the
/// compiled-in Mozilla bundle, not the machine's store, so it names
/// `YT_CA_BUNDLE` and the `platform-verifier` feature.
///
/// Classified by [`crate::retry::settled_certificate_verdict`], not by a
/// substring: `rustls-platform-verifier` can report a retriable
/// `Other(… "UnknownIssuer …")`. `NotValidForName` gets no advice, since no
/// root store mends a certificate for another host.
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

/// The sentence only a heavy command can act on. See [`ClientError::Redirected`].
fn redirect_advice(heavy: &bool) -> &'static str {
    if *heavy {
        " Heavy commands belong on a heavy proxy: ask the cluster for one \
         (`Client::heavy_proxy`) and address it directly."
    } else {
        ""
    }
}

/// The cap as `512 MiB (536870912 bytes)` when it is a whole number of
/// mebibytes, else in bytes.
fn cap_size(limit: &u64) -> String {
    const MIB: u64 = 1024 * 1024;

    if *limit >= MIB && limit.is_multiple_of(MIB) {
        format!("{} MiB ({limit} bytes)", limit / MIB)
    } else {
        format!("{limit} bytes")
    }
}

/// The streaming method that avoids the cap, for a command that has one. See
/// [`ClientError::ResponseTooLarge`].
fn streaming_advice(command: &str) -> &'static str {
    match command {
        // Every `read_table` variant sends this command name.
        "read_table" => " — Client::read_table_streaming moves the same bytes without holding them",
        "read_file" => " — Client::read_file_streaming moves the same bytes without holding them",
        _ => "",
    }
}

pub(crate) fn body_hint(body: &str) -> String {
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

/// Renders the failed jobs under the operation's line, multi-line so that a
/// job's stderr stays readable.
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
    /// Builds a [`ClientError::Decode`]: for a caller that decodes a body this
    /// client handed back undecoded, such as the answer of
    /// [`Client::raw_command`](crate::Client::raw_command).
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

    /// Builds a [`ClientError::Io`]: for a caller that reads a local file on
    /// the way to a call, such as the MD5 that
    /// [`Client::file_from_cache`](crate::Client::file_from_cache) takes.
    pub fn io(path: impl Into<String>, source: std::io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }

    /// Builds a [`ClientError::Cluster`] from an `X-YT-Error` document, or a
    /// [`ClientError::Http`] if it is not the documented shape.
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

                // The useful detail is usually one level down.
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

/// Walks `inner_errors` to the deepest message, which is where YTsaurus tends
/// to put the actual cause.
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

/// [`truncate`] for a body that may not be UTF-8: the total quoted is
/// `bytes.len()`, not the length of its text.
///
/// Only the bytes that can be shown are converted ([`head`]), so a large body
/// is not copied into a `String` to show 400 bytes of it, and an invalid byte,
/// which becomes the three bytes of U+FFFD, does not inflate the total.
pub(crate) fn truncate_bytes(bytes: &[u8], limit: usize) -> String {
    let shown = head(bytes, limit);
    if shown.whole {
        return shown.text;
    }
    format!("{}… ({} bytes total)", shown.text, bytes.len())
}

/// The start of a body as text, at most `limit` bytes of it.
pub(crate) struct Head {
    pub(crate) text: String,
    /// Whether `text` is all of the body.
    pub(crate) whole: bool,
}

/// The start of `bytes` as text, at most `limit` bytes of it: invalid UTF-8
/// becomes U+FFFD and the cut falls on a character boundary. Only the start of
/// `bytes` is converted.
pub(crate) fn head(bytes: &[u8], limit: usize) -> Head {
    // A character is at most four bytes, so one that starts before `limit`
    // ends within three more and is cut whole, not turned into U+FFFD.
    let window = &bytes[..bytes.len().min(limit.saturating_add(3))];
    let text = String::from_utf8_lossy(window);
    let shown = prefix(&text, limit);

    Head {
        whole: window.len() == bytes.len() && shown.len() == text.len(),
        text: shown.to_owned(),
    }
}

/// The longest start of `s` that is at most `limit` bytes and ends on a
/// character boundary.
fn prefix(s: &str, limit: usize) -> &str {
    let mut end = limit.min(s.len());
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Keeps the last `limit` bytes of `s`, saying what was dropped: a job's
/// stderr puts the reason last.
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
        // The point of the whole feature: the job's own words, indented under it.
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
        // Cut at every byte offset, so multi-byte characters are crossed
        // mid-character. A job's stderr is arbitrary bytes; this must not
        // panic, and what it keeps must still be the end of the text.
        let text = "ошибка в джобе";
        for limit in 0..=text.len() {
            let kept = tail(text, limit);
            // Everything after the "…" header, or the whole thing if it fits.
            let suffix = kept.rsplit_once('\n').map_or(kept.as_str(), |(_, s)| s);

            assert!(text.ends_with(suffix), "limit {limit}: {kept:?}");
            assert!(suffix.len() <= limit.max(text.len()), "limit {limit}");
        }
    }

    #[test]
    fn truncate_bytes_converts_only_what_it_shows_and_quotes_the_bytes() {
        // 0xFF is never UTF-8: each one becomes U+FFFD, three bytes of text.
        let invalid = vec![0xFF; 4096];
        let quoted = truncate_bytes(&invalid, 400);
        let (shown, note) = quoted.split_once('…').unwrap();

        assert_eq!(shown, "\u{FFFD}".repeat(133), "{quoted}");
        assert_eq!(note, " (4096 bytes total)");

        // A body that fits is quoted whole, with no note.
        assert_eq!(truncate_bytes(b"short", 400), "short");
        assert_eq!(truncate_bytes(&[b'a', 0xFF], 400), "a\u{FFFD}");
        // Fits as bytes but not as text: 200 invalid bytes are 600 of text.
        assert!(truncate_bytes(&[0xFF; 200], 400).ends_with("… (200 bytes total)"));
    }

    #[test]
    fn head_cuts_a_character_whole_rather_than_replacing_it() {
        // A four-byte character at every offset across the cut.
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

    /// A transport failure carrying the `io::Error` `ureq` would have carried.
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
        // Verbatim what a cluster behind a private CA answers on the very first
        // request, before any YTsaurus logic runs. On its own it says nothing
        // about whose roots were consulted or how to change them, and the
        // machine it fails on is usually one where `curl` works.
        let message = transport("invalid peer certificate: UnknownIssuer").to_string();

        assert!(message.contains("UnknownIssuer"), "{message}");
        assert!(message.contains("YT_CA_BUNDLE"), "{message}");
        assert!(message.contains("platform-verifier"), "{message}");
    }

    #[test]
    fn other_transport_failures_are_left_alone() {
        // A certificate that does not cover the host asked for is not a root
        // store problem, and a connection refused is not a TLS problem at all.
        // Advising a CA bundle for either sends the reader to rewrite the one
        // part of the configuration that is working.
        for message in [
            "invalid peer certificate: certificate not valid for name \
             \"cluster.example.net\"",
            "connection refused",
            // The one that a `contains` would get wrong, and the reason this
            // goes through `retry`'s classifier rather than looking for the
            // word: `Other(..)` is `rustls-platform-verifier` reporting a
            // passing condition of this machine — a revocation lookup that
            // timed out, a trust store briefly unreadable — which `retry`
            // treats as worth another attempt. Only that verifier produces it,
            // so advising `platform-verifier` here would be advice to enable
            // what is already on.
            "invalid peer certificate: Other(OtherError(\"UnknownIssuer lookup failed\"))",
        ] {
            let rendered = transport(message).to_string();
            // `ureq` renders an `Error::Io` with an `io: ` of its own, so this
            // is the whole message and nothing has been appended to it.
            assert_eq!(rendered, format!("get: transport error: io: {message}"));
        }
    }
}
